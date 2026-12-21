from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import stat
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath

import pytest

from stockagent.data_sync.desync_snapshots import SnapshotError, scan_tree
import stockagent.data_sync.packed_snapshots as packed_snapshots
from scripts.packed_snapshot import main as packed_snapshot_main
from stockagent.data_sync.packed_snapshots import (
    audit_packed_store,
    fetch_packed_snapshot,
    fetch_packed_subtree,
    initialize_packed_layout,
    publish_packed_snapshot,
    resolve_latest_packed,
    resolve_packed_snapshot_id,
    resolve_packed_pin,
    stage_packed_root_files,
    verify_packed_snapshot,
    write_packed_pin,
)


def _presence_manifest(root, count):
    references = []
    for index in range(count):
        path = root / f"object-{index:04d}"
        path.write_bytes(bytes([index % 256]) * (index + 1))
        references.append({"relpath": path.name, "bytes": index + 1})
    return {"archive": {"inventory": references[0], "objects": references[1:]}}


@pytest.mark.parametrize("count", [1, 127, 128, 385])
def test_object_presence_checks_every_fixed_reference_once(tmp_path, monkeypatch, count):
    import collections
    import threading

    manifest = _presence_manifest(tmp_path, count)
    original = Path.stat
    observed = collections.Counter()
    lock = threading.Lock()

    def stat_path(path, *args, **kwargs):
        with lock:
            observed[path.name] += 1
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat_path)
    packed_snapshots._validate_object_presence(tmp_path, manifest)
    assert observed == {f"object-{index:04d}": 1 for index in range(count)}


def test_parallel_object_presence_is_bounded_and_reports_first_manifest_error(tmp_path, monkeypatch):
    import threading

    manifest = _presence_manifest(tmp_path, 385)
    original = Path.stat
    first_started = threading.Event()
    second_started = threading.Event()
    lock = threading.Lock()
    active = peak = 0
    checked = []

    def stat_path(path, *args, **kwargs):
        nonlocal active, peak
        index = int(path.name.removeprefix("object-"))
        with lock:
            active += 1
            peak = max(peak, active)
            checked.append(index)
        try:
            if index == 0:
                first_started.set()
                assert second_started.wait(10), "presence checks did not overlap"
                raise FileNotFoundError("the first reference is absent")
            if index == 1:
                assert first_started.wait(10)
                second_started.set()
                raise PermissionError("the second reference is unreadable")
            return original(path, *args, **kwargs)
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(Path, "stat", stat_path)
    with pytest.raises(SnapshotError, match="object-0000") as error:
        packed_snapshots._validate_object_presence(tmp_path, manifest)
    assert isinstance(error.value.__cause__, FileNotFoundError)
    assert 2 <= peak <= packed_snapshots.OBJECT_PRESENCE_WORKERS
    assert max(checked) < packed_snapshots.OBJECT_PRESENCE_BATCH_REFERENCES
    assert active == 0  # No background metadata work escapes a failed preflight.


@pytest.mark.parametrize("count", [2, 129])
@pytest.mark.parametrize("defect", ["missing", "size", "traversal"])
def test_object_presence_rejects_bad_reference_in_serial_and_parallel_scope(tmp_path, count, defect):
    manifest = _presence_manifest(tmp_path, count)
    item = manifest["archive"]["objects"][-1]
    if defect == "missing":
        (tmp_path / item["relpath"]).unlink()
        expected = "not locally complete"
    elif defect == "size":
        (tmp_path / item["relpath"]).write_bytes(b"a different original")
        expected = "size mismatch"
    else:
        item["relpath"] = "../outside-authority"
        expected = "object relpath"
    with pytest.raises(SnapshotError, match=expected):
        packed_snapshots._validate_object_presence(tmp_path, manifest)


@pytest.mark.parametrize('prefix', ['stockagent-completed-benchmark-scratch', 'stockagent-completed-offline-scratch'])
@pytest.mark.parametrize('outcome', ['normal', 'checksum', 'native_error', 'replace', 'append', 'mode', 'link'])
def test_native_materialized_full_hash_keeps_generation_and_closes_fd(tmp_path, monkeypatch, prefix, outcome):
    from stockagent.data_sync import windows_cold_io as native
    root = tmp_path / 'materialized'
    root.mkdir()
    path = root / 'payload.bin'
    payload = b'complete original bytes\x00\xff'
    path.write_bytes(payload)
    expected = hashlib.sha256(payload).hexdigest()
    manifest = {'source': scan_tree(root)}
    entries = [{'path': path.name, 'kind': 'file', 'size': len(payload), 'sha256': expected}]
    monkeypatch.setattr(packed_snapshots, 'MIN_NATIVE_MATERIALIZED_STAGE_BYTES', 1)
    monkeypatch.setattr(native, 'windows_path', lambda p: 'D:\\' + prefix + '\\case\\payload.bin')
    calls, held = [], []
    original_open = os.open

    def opened(p, flags, *args, **kwargs):
        fd = original_open(p, flags, *args, **kwargs)
        if Path(p) == path:
            held.append(fd)
            assert flags & os.O_NOFOLLOW and flags & os.O_NONBLOCK
        return fd

    def full_hash(p):
        calls.append(Path(p))
        assert held and os.fstat(held[-1]).st_size == len(payload)
        digest = hashlib.sha256(Path(p).read_bytes()).hexdigest()
        if outcome == 'native_error':
            raise OSError('native reader failed')
        if outcome == 'checksum':
            return '0' * 64
        if outcome == 'replace':
            replacement = tmp_path / 'replacement'
            replacement.write_bytes(payload)
            os.replace(replacement, p)
        elif outcome == 'append':
            with Path(p).open('ab') as stream:
                stream.write(b'changed')
        elif outcome == 'mode':
            Path(p).chmod(0o600 if stat.S_IMODE(Path(p).stat().st_mode) != 0o600 else 0o640)
        elif outcome == 'link':
            os.link(p, tmp_path / 'other-name')
        return digest

    monkeypatch.setattr(os, 'open', opened)
    monkeypatch.setattr(native, 'hash_file', full_hash)
    monkeypatch.setattr(packed_snapshots, 'sha256_file', lambda p: pytest.fail('no slow fallback after native selection'))
    if outcome == 'normal':
        packed_snapshots._verify_materialized(root, manifest, entries)
    elif outcome == 'native_error':
        with pytest.raises(OSError, match='native reader failed'):
            packed_snapshots._verify_materialized(root, manifest, entries)
    else:
        with pytest.raises(SnapshotError, match='checksum mismatch|generation changed'):
            packed_snapshots._verify_materialized(root, manifest, entries)
    assert calls == [path] and len(held) == 1
    with pytest.raises(OSError):
        os.fstat(held[0])


@pytest.mark.parametrize('size,native_path', [
    (64 * 1024**2 - 1, 'D:\\stockagent-completed-benchmark-scratch\\case\\file'),
    (8 * 1024**3 + 1, 'D:\\stockagent-completed-offline-scratch\\case\\file'),
    (64 * 1024**2, None),
    (64 * 1024**2, 'D:\\stockagent-cold-primary\\packed\\file'),
    (64 * 1024**2, 'D:\\stockagent-backup-ingress-lab203\\file'),
])
def test_native_materialized_non_enrolled_paths_and_sizes_keep_reader(tmp_path, monkeypatch, size, native_path):
    from stockagent.data_sync import windows_cold_io as native
    path = tmp_path / 'file'
    path.write_bytes(b'complete local input')
    expected = hashlib.sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(native, 'windows_path', lambda p: native_path)
    monkeypatch.setattr(native, 'hash_file', lambda p: pytest.fail('unreviewed native path'))
    assert packed_snapshots._materialized_file_sha256(path, size) == expected


@pytest.mark.parametrize('kind', ['fifo', 'symlink', 'size'])
def test_native_materialized_bad_opened_input_fails_without_native_read(tmp_path, monkeypatch, kind):
    from stockagent.data_sync import windows_cold_io as native
    path = tmp_path / 'input'
    if kind == 'fifo':
        os.mkfifo(path)
    elif kind == 'symlink':
        target = tmp_path / 'target'
        target.write_bytes(b'old')
        path.symlink_to(target)
    else:
        path.write_bytes(b'old')
    monkeypatch.setattr(packed_snapshots, 'MIN_NATIVE_MATERIALIZED_STAGE_BYTES', 0)
    monkeypatch.setattr(native, 'windows_path', lambda p: 'D:\\stockagent-completed-offline-scratch\\case\\file')
    monkeypatch.setattr(native, 'hash_file', lambda p: pytest.fail('invalid input entered native read'))
    with pytest.raises((OSError, SnapshotError)):
        packed_snapshots._materialized_file_sha256(path, 0 if kind == 'fifo' else 4)


def test_native_materialized_checksum_still_requires_full_tree_inventory(tmp_path, monkeypatch):
    from stockagent.data_sync import windows_cold_io as native
    path = tmp_path / 'input'
    path.write_bytes(b'complete file')
    manifest = {'source': scan_tree(tmp_path)}
    entries = [{'path': path.name, 'kind': 'file', 'size': path.stat().st_size,
                'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}]
    (tmp_path / 'unexpected').touch()
    monkeypatch.setattr(packed_snapshots, 'MIN_NATIVE_MATERIALIZED_STAGE_BYTES', 1)
    monkeypatch.setattr(native, 'windows_path', lambda p: 'D:\\stockagent-completed-benchmark-scratch\\case\\file')
    monkeypatch.setattr(native, 'hash_file', lambda p: hashlib.sha256(Path(p).read_bytes()).hexdigest())
    with pytest.raises(SnapshotError, match='fingerprint mismatch'):
        packed_snapshots._verify_materialized(tmp_path, manifest, entries)


@pytest.mark.parametrize('damage', [None, 'checksum', 'missing', 'extra-entry'])
def test_parallel_materialized_verification_keeps_full_proof_and_bounded_work(tmp_path, monkeypatch, damage):
    import threading

    root = tmp_path / 'retained'
    root.mkdir()
    entries = []
    for index in range(75):
        data = f'original-{index:03d}'.encode()
        path = root / f'{index:03d}'
        path.write_bytes(data)
        entries.append({'path': path.name, 'kind': 'file', 'size': len(data),
                        'sha256': hashlib.sha256(data).hexdigest()})
    source = scan_tree(root)
    if damage == 'checksum':
        (root / '010').write_bytes(b'x' * entries[10]['size'])
    elif damage == 'missing':
        (root / '010').unlink()
    elif damage == 'extra-entry':
        (root / 'unexpected').write_bytes(b'x')

    original_hash = packed_snapshots._materialized_file_sha256
    lock = threading.Lock()
    simultaneous = threading.Event()
    active = peak = completed = yielded = max_pending = 0

    def checked_hash(path, expected):
        nonlocal active, peak, completed
        with lock:
            active += 1
            peak = max(peak, active)
            if peak >= 4:
                simultaneous.set()
        if not simultaneous.wait(timeout=5):
            raise AssertionError('bounded verifier did not start four reads')
        try:
            return original_hash(path, expected)
        finally:
            with lock:
                active -= 1
                completed += 1

    def rows():
        nonlocal yielded, max_pending
        for row in entries:
            with lock:
                yielded += 1
                max_pending = max(max_pending, yielded - completed)
            yield row

    monkeypatch.setattr(packed_snapshots, '_materialized_file_sha256', checked_hash)
    events = []
    if damage:
        with pytest.raises(SnapshotError, match='checksum mismatch|file differs|fingerprint mismatch'):
            packed_snapshots._verify_materialized(root, {'source': source}, rows(),
                                                  file_workers=4, progress=events.append)
        assert not any(event.get('fingerprint_matched') for event in events)
    else:
        packed_snapshots._verify_materialized(root, {'source': source}, rows(),
                                              file_workers=4, progress=events.append)
        assert any(event.get('fingerprint_matched') for event in events)
        assert completed == len(entries)
    assert peak == 4
    assert max_pending <= packed_snapshots.MATERIALIZED_VERIFY_BATCH_ROWS
    assert all(not event['acceptance_proof'] for event in events)


@pytest.mark.parametrize('workers', [True, 0, 5])
def test_materialized_verification_rejects_unbounded_workers(tmp_path, workers):
    with pytest.raises(ValueError, match='workers'):
        packed_snapshots._verify_materialized(tmp_path, {'source': {}}, [], file_workers=workers)


@pytest.mark.parametrize('damage', [None, 'checksum', 'extra-entry'])
def test_materialized_progress_counts_checked_bytes_and_preserves_fail_closed(tmp_path, monkeypatch, damage):
    from itertools import count
    from types import SimpleNamespace
    import stockagent.data_sync.desync_snapshots as desync

    root = tmp_path / 'retained'
    (root / 'nested').mkdir(parents=True)
    (root / 'a').write_bytes(b'abc')
    (root / 'nested/b').write_bytes(b'defg')
    (root / 'link').symlink_to('a')
    source = scan_tree(root)
    entries = [
        {'path': 'a', 'kind': 'file', 'size': 3, 'sha256': hashlib.sha256(b'abc').hexdigest()},
        {'path': 'link', 'kind': 'symlink', 'target': 'a'},
        {'path': 'nested', 'kind': 'directory'},
        {'path': 'nested/b', 'kind': 'file', 'size': 4, 'sha256': hashlib.sha256(b'defg').hexdigest()},
    ]
    if damage == 'checksum':
        (root / 'nested/b').write_bytes(b'FAIL')
    elif damage == 'extra-entry':
        (root / 'unexpected').write_bytes(b'x')
    clock = count(start=0, step=6)
    time_source = SimpleNamespace(monotonic=lambda: next(clock))
    monkeypatch.setattr(packed_snapshots, 'time', time_source)
    monkeypatch.setattr(desync, 'time', time_source)
    events = []
    if damage:
        with pytest.raises(SnapshotError, match='checksum mismatch|fingerprint mismatch'):
            packed_snapshots._verify_materialized(root, {'source': source}, entries, progress=events.append)
    else:
        packed_snapshots._verify_materialized(root, {'source': source}, entries, progress=events.append)

    file_events = [e for e in events if e['stage'] == 'verify-materialized-files']
    tree_events = [e for e in events if e['stage'] == 'verify-materialized-tree']
    assert file_events[0]['completed_items'] == file_events[0]['completed_bytes'] == 0
    assert all(e['total_items'] == 2 and e['total_bytes'] == 7 for e in file_events)
    assert all(e['item_scope'] == 'regular_files_hashed' and not e['acceptance_proof'] for e in file_events)
    assert any(e['completed_items'] == 1 and e['completed_bytes'] == 3 for e in file_events)
    if damage == 'checksum':
        assert max(e['completed_items'] for e in file_events) == 1
        assert not tree_events
    else:
        assert file_events[-1]['completed_items'] == 2 and file_events[-1]['completed_bytes'] == 7
        assert tree_events[0]['completed_items'] == 0
        assert all(e['metadata_only'] and not e['acceptance_proof'] for e in tree_events)
        if damage == 'extra-entry':
            assert any(e['completed_items'] > 4 and e['total_items'] is None for e in tree_events)
            assert not any(e['fingerprint_matched'] for e in tree_events)
        else:
            assert tree_events[-1]['completed_items'] == tree_events[-1]['total_items'] == 4
            assert tree_events[-1]['fingerprint_matched']


def test_full_pack_recovery_reports_member_progress_before_counting_verified_object(tmp_path, monkeypatch):
    monkeypatch.setattr(packed_snapshots, 'MAX_PACK_MEMBERS', 5000)
    source, cold = tmp_path / 'source', tmp_path / 'cold'
    source.mkdir()
    for number in range(4100):
        (source / f'{number:06}.json').touch()
    initialize_packed_layout(cold, node_id='test')
    selected = publish_packed_snapshot(cold, 'example', source, node_id='test', pack_buckets=1)
    observed = []
    proof = verify_packed_snapshot(cold, selected, reconstruct_all=True, progress=observed.append)
    members = [row for row in observed if row['stage'] == 'reconstruct-original-pack-files']
    assert len(members) == 1
    assert members[0]['completed_items'] == members[0]['pack_members_completed'] == 4096
    assert members[0]['total_items'] == members[0]['pack_members_total'] == 4100
    assert members[0]['verified_objects'] == members[0]['verified_object_bytes'] == 0
    assert proof['objects'] == 1 and proof['independently_reconstructed_files'] == 4100
    assert proof['independently_reconstructed_bytes'] == 0


def _source_tree(root: Path) -> Path:
    source = root / "source"
    (source / "empty").mkdir(parents=True)
    (source / "text").mkdir()
    (source / "text" / "first.json").write_text('{"first": 1}\n', encoding="utf-8")
    (source / "text" / "second.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    large = b"large-content\n" * 512
    (source / "large-a.bin").write_bytes(large)
    (source / "large-b.bin").write_bytes(large)
    (source / "current").symlink_to("text/first.json")
    return source


def _atomic_control_fixture(tmp_path, raw=b'{"value":-7,"missing":null,"unit":"shares"}'):
    source = tmp_path / 'data_finmind'
    path = source / 'receipts/market/observation.json'
    path.parent.mkdir(parents=True)
    path.write_bytes(raw)
    entry = packed_snapshots._SourceEntry(path='receipts/market/observation.json',
        kind='file', mode=0o600, atomic_json_control=True)
    return source, path, entry


@pytest.mark.parametrize('logical', [
    'raw/record.json', '目錄/原始 值.json', 'a//b', './a/b', 'a/../b',
    '../outside', '/absolute', '//server/path', 'ending/', '.', '',
])
def test_entry_read_path_matches_component_reference(tmp_path, logical):
    entry = packed_snapshots._SourceEntry(path=logical, kind='file', mode=0o600)
    # Path construction never supplied containment validation, even in the
    # reference. Admission remains the census/manifest reader's responsibility.
    assert packed_snapshots._entry_read_path(tmp_path, entry) == tmp_path.joinpath(*PurePosixPath(logical).parts)
    entry.read_path = tmp_path / 'frozen original'
    assert packed_snapshots._entry_read_path(tmp_path, entry) is entry.read_path


def test_sealed_atomic_cohort_needs_no_unused_path_resolution(tmp_path, monkeypatch):
    source, _, entry = _atomic_control_fixture(tmp_path)
    entry.sha256, entry.storage = 'sealed', {'object': 'fixed'}
    def unused(*_args):
        pytest.fail('sealed JSON controls do not use a live path during the final guard')
    monkeypatch.setattr(packed_snapshots, '_entry_read_path', unused)
    progress = []
    identity = packed_snapshots._source_stat(source.lstat())[:2]
    packed_snapshots._guard_observation_cohort(source, [entry] * 4100, identity, progress=progress.append)
    assert progress == [4096, 4100]
    entry.storage = None
    with pytest.raises(SnapshotError, match='no sealed storage'):
        packed_snapshots._guard_observation_cohort(source, [entry], identity)


@pytest.mark.parametrize('changed', ['payload', 'directory', 'symlink', 'override'])
def test_cohort_lazy_paths_still_reject_selected_mutations(tmp_path, changed):
    source = _source_tree(tmp_path)
    options = {}
    if changed == 'override':
        frozen = tmp_path / 'frozen.bin'
        frozen.write_bytes(b'frozen original')
        options['file_overrides'] = {'large-a.bin': frozen}
    entries, _ = packed_snapshots._collect_entries(source, **options)
    identity = packed_snapshots._source_stat(source.lstat())[:2]
    packed_snapshots._guard_observation_cohort(source, entries, identity)
    if changed == 'payload':
        (source / 'large-a.bin').write_bytes(b'changed')
    elif changed == 'directory':
        (source / 'empty').chmod(0o500)
    elif changed == 'symlink':
        (source / 'current').unlink()
        (source / 'current').symlink_to('text/second.csv')
    else:
        frozen.write_bytes(b'changed frozen original')
    with pytest.raises(SnapshotError, match='changed'):
        packed_snapshots._guard_observation_cohort(source, entries, identity)


def test_cohort_empty_progress_and_replaced_root_remain_checked(tmp_path):
    identity = packed_snapshots._source_stat(tmp_path.lstat())[:2]
    progress = []
    packed_snapshots._guard_observation_cohort(tmp_path, [], identity, progress=progress.append)
    assert progress == [0]
    with pytest.raises(SnapshotError, match='root was replaced'):
        packed_snapshots._guard_observation_cohort(tmp_path, [], (identity[0], identity[1] + 1))


def _record_control_reads(monkeypatch, on_read=None):
    native = packed_snapshots.os.fdopen
    reads, streams = [], []
    class ObservedStream:
        def __init__(self, stream):
            self.stream = stream
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return self.stream.__exit__(*args)
        def fileno(self):
            return self.stream.fileno()
        def read(self, bound):
            reads.append(bound)
            raw = self.stream.read(bound)
            if on_read is not None:
                on_read(len(reads))
            return raw
    def observed(*args, **kwargs):
        stream = native(*args, **kwargs)
        streams.append(stream)
        return ObservedStream(stream)
    monkeypatch.setattr(packed_snapshots.os, 'fdopen', observed)
    return reads, streams


def test_atomic_control_requests_observed_size_not_64_mib(tmp_path, monkeypatch):
    source, path, entry = _atomic_control_fixture(tmp_path)
    expected = path.read_bytes()
    reads, streams = _record_control_reads(monkeypatch)
    assert packed_snapshots._read_atomic_json_control(source, entry) == expected
    assert reads == [len(expected) + 1]
    assert entry.size == len(expected) and json.loads(expected)['missing'] is None
    assert all(stream.closed for stream in streams)


def test_atomic_control_benchmark_reference_changes_only_read_bound(tmp_path, monkeypatch):
    from scripts.benchmark_cold_blob_read import atomic_control_reference_reader
    source, path, entry = _atomic_control_fixture(tmp_path)
    expected = path.read_bytes()
    reference = atomic_control_reference_reader()
    reads, streams = _record_control_reads(monkeypatch)
    assert reference(source, entry) == expected
    assert reads == [64 * 1024**2 + 1] and entry.size == len(expected)
    assert all(stream.closed for stream in streams)


@pytest.mark.parametrize('changed', [b'{"value":0}', b'{"value":-999,"new":"longer complete observation"}'])
def test_atomic_control_size_change_retries_complete_observation(tmp_path, monkeypatch, changed):
    source, path, entry = _atomic_control_fixture(tmp_path)
    old_size = path.stat().st_size
    reads, streams = _record_control_reads(monkeypatch,
        lambda number: path.write_bytes(changed) if number == 1 else None)
    assert packed_snapshots._read_atomic_json_control(source, entry) == changed
    assert reads == [old_size + 1, len(changed) + 1]
    assert entry.size == len(changed) and all(stream.closed for stream in streams)


def test_atomic_control_continuous_mutation_rejects_after_three_closed_reads(tmp_path, monkeypatch):
    source, path, entry = _atomic_control_fixture(tmp_path)
    reads, streams = _record_control_reads(monkeypatch,
        lambda number: path.write_bytes(json.dumps({'revision': number}).encode() + b' ' * number))
    with pytest.raises(SnapshotError, match='changed during bounded observation'):
        packed_snapshots._read_atomic_json_control(source, entry)
    assert len(reads) == 3 and all(stream.closed for stream in streams)
    assert entry.sha256 is None and entry.storage is None


def test_atomic_control_atomic_replacement_preserves_held_observation(tmp_path, monkeypatch):
    source, path, entry = _atomic_control_fixture(tmp_path)
    expected = path.read_bytes()
    replacement = path.with_suffix('.new')
    replacement.write_bytes(b'{"next":true}')
    reads, streams = _record_control_reads(monkeypatch, lambda _number: replacement.replace(path))
    assert packed_snapshots._read_atomic_json_control(source, entry) == expected
    assert reads == [len(expected) + 1] and path.read_bytes() == b'{"next":true}'
    assert all(stream.closed for stream in streams)


@pytest.mark.parametrize('native', [True, False])
def test_atomic_control_fifo_is_nonblocking_and_rejected(tmp_path, monkeypatch, native):
    from stockagent.data_sync import immutable_replication as immutable
    source, path, entry = _atomic_control_fixture(tmp_path)
    path.unlink()
    os.mkfifo(path)
    if not native:
        monkeypatch.setattr(immutable, '_OPENAT2', None)
    original, descriptors = packed_snapshots.open_readonly_no_symlinks, []
    def observed_open(target):
        descriptor = original(target)
        descriptors.append(descriptor)
        assert not os.get_blocking(descriptor)
        return descriptor
    monkeypatch.setattr(packed_snapshots, 'open_readonly_no_symlinks', observed_open)
    with pytest.raises(SnapshotError, match='bounded regular-file scope'):
        packed_snapshots._read_atomic_json_control(source, entry)
    assert len(descriptors) == 1
    for descriptor in descriptors:
        with pytest.raises(OSError):
            os.fstat(descriptor)


def test_atomic_control_fdopen_failure_closes_owned_descriptor(tmp_path, monkeypatch):
    source, _path, entry = _atomic_control_fixture(tmp_path)
    descriptors = []
    def failed_fdopen(descriptor, *_args, **_kwargs):
        descriptors.append(descriptor)
        raise OSError('deliberate stream construction failure')
    monkeypatch.setattr(packed_snapshots.os, 'fdopen', failed_fdopen)
    with pytest.raises(OSError, match='deliberate stream construction failure'):
        packed_snapshots._read_atomic_json_control(source, entry)
    assert len(descriptors) == 1
    with pytest.raises(OSError):
        os.fstat(descriptors[0])


@pytest.mark.parametrize('kind', ['oversized', 'invalid-json', 'unknown-scope', 'symlink', 'redirected-parent'])
def test_atomic_control_bounded_reader_does_not_relax_validation(tmp_path, kind):
    source, path, entry = _atomic_control_fixture(tmp_path)
    if kind == 'oversized':
        with path.open('r+b') as stream:
            stream.truncate(64 * 1024**2 + 1)
    elif kind == 'invalid-json':
        path.write_bytes(b'{"incomplete":')
    elif kind == 'unknown-scope':
        entry.path = 'raw/observation.json'
    elif kind == 'symlink':
        target = tmp_path / 'other.json'
        target.write_bytes(path.read_bytes())
        path.unlink()
        path.symlink_to(target)
    else:
        target = tmp_path / 'other'
        path.parent.rename(target)
        path.parent.symlink_to(target, target_is_directory=True)
    with pytest.raises((SnapshotError, OSError, ValueError)):
        packed_snapshots._read_atomic_json_control(source, entry)
    assert entry.sha256 is None and entry.storage is None


def test_pack_window_digest_uses_final_patched_bytes_and_complete_short_writes():
    class ShortWriter(io.BytesIO):
        def write(self, block):
            return super().write(block[:3])
    target = ShortWriter()
    buffered = packed_snapshots._SeekablePackBuffer(target, capacity=32)
    buffered.write(b'header payload trailer')
    buffered.seek(0)
    buffered.write(b'HEADER')
    assert buffered.complete_sha256() is None  # Not drained, not a full digest.
    buffered.seek(22)
    buffered.flush()
    expected = b'HEADER payload trailer'
    assert target.getvalue() == expected
    assert buffered.complete_sha256() == hashlib.sha256(expected).hexdigest()


@pytest.mark.parametrize('returned', [0, None, True, -1, 1000])
def test_pack_window_digest_rejects_invalid_writes_without_success(returned):
    from types import SimpleNamespace
    target = SimpleNamespace(tell=lambda: 0, seek=lambda _n: None, write=lambda _raw: returned)
    buffered = packed_snapshots._SeekablePackBuffer(target, capacity=8)
    buffered.write(b'original')
    with pytest.raises(OSError, match='short pack write'):
        buffered.flush()
    assert buffered.complete_sha256() is None


@pytest.mark.parametrize('kind', ['backpatch', 'hole', 'nonzero_start', 'disabled'])
def test_pack_window_digest_never_returns_superseded_partial_or_nonzero_prefix(kind):
    target = io.BytesIO()
    if kind == 'nonzero_start':
        target.write(b'earlier bytes')
    buffered = packed_snapshots._SeekablePackBuffer(target, capacity=8, digest_writes=kind != 'disabled')
    buffered.write(b'original payload')
    buffered.flush()
    if kind == 'backpatch':
        buffered.seek(0)
        buffered.write(b'REVISED!')
        buffered.seek(16)
    elif kind == 'hole':
        buffered.seek(32)
        buffered.write(b'not a continuous prefix')
    buffered.flush()
    assert buffered.complete_sha256() is None


@pytest.mark.parametrize('capacity,expected_fused', [(1024**2, True), (32, False)])
def test_pack_producer_digest_preserves_exact_zip_bytes_and_large_backpatch_fallback(
        tmp_path, monkeypatch, capacity, expected_fused):
    source = tmp_path / 'source'
    source.mkdir()
    for name, payload in [('中文.json', b'{"raw":-123.75,"missing":null}'),
                          ('stored.parquet', bytes(range(256)) * 8), ('empty.csv', b'')]:
        (source / name).write_bytes(payload)
    native = packed_snapshots._SeekablePackBuffer
    monkeypatch.setattr(packed_snapshots, '_SeekablePackBuffer',
                        lambda stream: native(stream, capacity=capacity))
    entries, _ = packed_snapshots._collect_entries(source)
    target = tmp_path / 'candidate.zip'
    digest = packed_snapshots._write_pack(source, entries, target, compression_level=6)
    reference = tmp_path / 'reference.zip'
    with reference.open('xb', buffering=0) as stream, zipfile.ZipFile(
            native(stream, capacity=capacity, digest_writes=False), 'x',
            compression=zipfile.ZIP_DEFLATED, compresslevel=6, allowZip64=True) as archive:
        for entry in entries:
            with archive.open(packed_snapshots._zip_info(entry), 'w', force_zip64=True) as member:
                member.write((source / entry.path).read_bytes())
    assert target.read_bytes() == reference.read_bytes()
    assert (digest is not None) is expected_fused
    if digest is not None:
        assert digest == hashlib.sha256(target.read_bytes()).hexdigest()
    with zipfile.ZipFile(target) as archive:
        assert archive.testzip() is None
        for name in archive.namelist():
            assert archive.read(name) == (source / name).read_bytes()


@pytest.mark.parametrize('source_workers', [1, 4])
@pytest.mark.parametrize('compression_level', [0, 6, 9])
def test_pack_member_boundaries_keep_fused_hash_across_many_windows(
        tmp_path, monkeypatch, source_workers, compression_level):
    source = tmp_path / 'source'
    source.mkdir()
    for index in range(61):
        suffix = '.parquet' if index % 2 else '.json'
        payload = (hashlib.sha256(str(index).encode()).digest() * 23
                   if index % 3 else b'compressible raw -0.75, null\n' * 23)
        (source / f'{index:03d}-原值{suffix}').write_bytes(payload)
    native = packed_snapshots._SeekablePackBuffer
    monkeypatch.setattr(packed_snapshots, '_SeekablePackBuffer',
                        lambda stream: native(stream, capacity=4096))
    entries, _ = packed_snapshots._collect_entries(source)
    target = tmp_path / 'candidate.zip'
    digest = packed_snapshots._write_pack(source, entries, target,
        compression_level=compression_level, source_workers=source_workers)
    reference = io.BytesIO()
    with zipfile.ZipFile(reference, 'w', compression=zipfile.ZIP_DEFLATED,
                         compresslevel=compression_level, allowZip64=True) as archive:
        for entry in entries:
            info = packed_snapshots._zip_info(entry)
            info._compresslevel = compression_level
            with archive.open(info, 'w', force_zip64=True) as member:
                member.write((source / entry.path).read_bytes())
    assert target.read_bytes() == reference.getvalue()
    assert digest == hashlib.sha256(reference.getvalue()).hexdigest()
    with zipfile.ZipFile(target) as archive:
        assert archive.testzip() is None
        for name in archive.namelist():
            assert archive.read(name) == (source / name).read_bytes()


def test_pack_honors_requested_compression_level(tmp_path):
    source = tmp_path / 'source'
    source.mkdir()
    payload = b'{"ticker":"2330","quantity":1274,"price":742.5}\n' * 20000
    (source / 'market.json').write_bytes(payload)
    sizes = {}
    for level in (0, 1, 6, 9):
        entries, _ = packed_snapshots._collect_entries(source)
        output = tmp_path / f'level-{level}.zip'
        packed_snapshots._write_pack(source, entries, output, compression_level=level)
        with zipfile.ZipFile(output) as archive:
            assert archive.read('market.json') == payload
            sizes[level] = archive.getinfo('market.json').compress_size
    assert sizes[0] > sizes[1] > sizes[6]
    assert sizes[9] <= sizes[6]


@pytest.mark.parametrize('capacity,rehashes', [(1024**2, 0), (32, 1)])
def test_publisher_fuses_sequential_pack_hash_but_falls_back_after_out_of_window_patch(
        tmp_path, monkeypatch, capacity, rehashes):
    source = tmp_path / 'source'
    source.mkdir()
    (source / 'stored.parquet').write_bytes(bytes(range(256)) * 8)
    native = packed_snapshots._SeekablePackBuffer
    monkeypatch.setattr(packed_snapshots, '_SeekablePackBuffer',
                        lambda stream: native(stream, capacity=capacity))
    original = packed_snapshots.sha256_file
    reads = []
    def hashed(path):
        if path.name.startswith('pack-') and path.suffix == '.partial':
            reads.append(path)
        return original(path)
    monkeypatch.setattr(packed_snapshots, 'sha256_file', hashed)
    cold = tmp_path / 'cold'
    release = publish_packed_snapshot(cold, 'example', source, node_id='test', pack_buckets=1)
    assert len(reads) == rehashes
    proof = verify_packed_snapshot(cold, release, reconstruct_all=True)
    assert proof['independently_reconstructed_files'] == 1
    assert proof['independently_reconstructed_bytes'] == 2048
    target = fetch_packed_snapshot(cold, tmp_path / 'restored', release)
    assert (target / 'stored.parquet').read_bytes() == (source / 'stored.parquet').read_bytes()


@pytest.mark.parametrize('count,padding', [(0, 0), (1, 0), (4096, 0), (1, 1024**2 + 17)])
def test_inventory_buffer_preserves_every_compressed_byte_and_does_not_reread(tmp_path, monkeypatch, count, padding):
    from types import SimpleNamespace
    def rows():
        for index in range(count):
            yield SimpleNamespace(inventory_row=lambda index=index: {
                'path': f'原始/{index:08}.json', 'value': -index, 'missing': None,
                'padding': 'x' * padding})
    reference, candidate = tmp_path / 'reference.gz', tmp_path / 'candidate.gz'
    with reference.open('xb') as raw:
        with gzip.GzipFile(filename='', mode='wb', compresslevel=6, fileobj=raw, mtime=0) as stream:
            for entry in rows():
                stream.write(packed_snapshots._canonical_json_bytes(entry.inventory_row()))
        raw.flush()
        os.fsync(raw.fileno())
    original_open = Path.open
    opened = []
    def observed(path, mode='r', *args, **kwargs):
        if path == candidate:
            opened.append(mode)
            assert mode == 'xb', 'inventory was reopened instead of hashing its one write'
        return original_open(path, mode, *args, **kwargs)
    with monkeypatch.context() as scoped:
        scoped.setattr(Path, 'open', observed)
        digest = packed_snapshots._write_inventory(candidate, rows())
    assert opened == ['xb']
    assert candidate.read_bytes() == reference.read_bytes()
    assert digest == hashlib.sha256(candidate.read_bytes()).hexdigest()
    assert gzip.decompress(candidate.read_bytes()) == b''.join(
        packed_snapshots._canonical_json_bytes(entry.inventory_row()) for entry in rows())


def test_inventory_digest_writer_handles_partial_writes_and_empty_blocks():
    class ShortWriter(io.BytesIO):
        def write(self, block):
            return super().write(block[:3])
    target = ShortWriter()
    observed = packed_snapshots._InventoryDigestWriter(target)
    payload = b'full compressed header body and trailer'
    assert observed.write(b'') == 0
    assert observed.write(payload) == len(payload)
    observed.flush()
    assert observed.digest.hexdigest() == hashlib.sha256(target.getvalue()).hexdigest()
    assert target.getvalue() == payload


def test_ram_inventory_stops_at_the_encoded_byte_limit():
    target = io.BytesIO()
    observed = packed_snapshots._InventoryDigestWriter(target, maximum_bytes=8)
    assert observed.write(b'first') == 5
    with pytest.raises(SnapshotError, match='admitted RAM staging size'):
        observed.write(b'overflow')
    assert observed.write(b'end') == 3
    assert target.getvalue() == b'firstend'


def test_finmind_sqlite_memory_budget_uses_host_headroom(monkeypatch):
    from stockagent.data_sync import packed_sqlite_delta

    minimum = 2 * packed_snapshots.FINMIND_METADATA_RAM_BYTES
    monkeypatch.setattr(packed_sqlite_delta, 'resident_memory_headroom', lambda: minimum - 1)
    assert not packed_snapshots.finmind_metadata_ram_ready()
    census = packed_snapshots.FINMIND_CENSUS_RAM_BYTES
    assert packed_snapshots._finmind_index_budgets() == (census, 0)
    monkeypatch.setattr(packed_sqlite_delta, 'resident_memory_headroom', lambda: 2 * census - 1)
    assert packed_snapshots._finmind_index_budgets() == (0, 0)
    monkeypatch.setattr(packed_sqlite_delta, 'resident_memory_headroom', lambda: minimum)
    assert packed_snapshots.finmind_metadata_ram_ready()
    assert packed_snapshots._finmind_index_budgets() == (census, packed_snapshots.FINMIND_PREVIOUS_INVENTORY_RAM_BYTES)


def test_frozen_history_spool_fails_closed_at_encoded_limit():
    from io import BytesIO

    row = packed_snapshots._SourceEntry(path='old', kind='directory', mode=0o755, size=0)
    spool = packed_snapshots._FrozenHistorySpool(BytesIO(), 16)
    spool.extend([row])
    with pytest.raises(packed_snapshots._InventoryStagingLimit, match='admitted RAM'):
        list(spool)


@pytest.mark.parametrize('returned', [0, None, True, -1, 1000])
def test_inventory_digest_writer_rejects_incomplete_or_invalid_writes(returned):
    from types import SimpleNamespace
    observed = packed_snapshots._InventoryDigestWriter(SimpleNamespace(write=lambda _block: returned))
    with pytest.raises(OSError, match='short inventory write'):
        observed.write(b'original')


def test_inventory_digest_is_not_returned_before_durable_fsync(tmp_path, monkeypatch):
    target = tmp_path / 'unsealed.gz'
    def no_space(_fd):
        raise OSError('durability failed')
    monkeypatch.setattr(os, 'fsync', no_space)
    with pytest.raises(OSError, match='durability failed'):
        packed_snapshots._write_inventory(target, iter(()))
    assert target.exists(), 'a failed write remains uncommitted staging, not a successful inventory'


def test_inventory_progress_is_bounded_and_completion_follows_fsync(tmp_path, monkeypatch):
    from types import SimpleNamespace
    rows = (SimpleNamespace(inventory_row=lambda: {'kind': 'directory', 'path': 'scope', 'mode': 0o700})
            for _ in range(8200))
    events = []
    fsync = os.fsync
    def durable(fd):
        fsync(fd)
        events.append('fsync')
    monkeypatch.setattr(os, 'fsync', durable)
    packed_snapshots._write_inventory(tmp_path / 'inventory.gz', rows, progress=events.append)
    assert events == [4096, 8192, 'fsync', 8200]


@pytest.mark.parametrize('limit', [1, 4*1024**2])
def test_publisher_reuses_inventory_codec_with_bounded_ram_or_disk(tmp_path, monkeypatch, limit):
    from contextlib import contextmanager
    from stockagent.data_sync import packed_metadata, packed_sqlite_delta

    source = _source_tree(tmp_path)
    baseline = publish_packed_snapshot(tmp_path/'baseline-D', 'prices', source, node_id='test')
    ram = tmp_path/'ram'
    ram.mkdir()
    monkeypatch.setattr(packed_snapshots, 'METADATA_MEMORY_ROWS', 1)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    monkeypatch.setattr(packed_snapshots, 'FINMIND_ENCODED_INVENTORY_RAM_BYTES', limit)
    monkeypatch.setattr(packed_sqlite_delta, 'tmpfs_stage', lambda _limit: ram)
    write_inventory = packed_snapshots._write_inventory
    destinations = []

    def observe(path, entries, **options):
        destinations.append(path.is_relative_to(ram))
        return write_inventory(path, entries, **options)

    @contextmanager
    def admit(_path, size):
        yield size

    monkeypatch.setattr(packed_snapshots, '_write_inventory', observe)
    result = publish_packed_snapshot(tmp_path/'D', 'prices', source, node_id='test', staging_admission=admit)
    assert result.manifest['archive']['inventory']['sha256'] == baseline.manifest['archive']['inventory']['sha256']
    assert destinations == ([True, False] if limit == 1 else [True])
    assert not list(ram.iterdir())


def test_private_observation_stability_reports_its_own_stage_without_early_acceptance(tmp_path):
    from stockagent.data_sync.dataset_migration import private_history_root
    source = _source_tree(tmp_path)
    parent = tmp_path / 'cold'
    initialize_packed_layout(parent, node_id='test')
    cold = private_history_root(parent, {'private_history': {
        'enabled': True, 'relative_root': '.local-state/private-history',
        'shared_export': False, 'nas_export': False, 'source_retirement': False}})
    events = []
    selected = publish_packed_snapshot(cold, 'observation', source, node_id='test',
        private_observation_cohort=True, progress=events.append)
    stages = [event['stage'] for event in events]
    assert stages.index('committing_complete_inventory') < stages.index('verifying_observation_cohort_stability')
    assert stages.index('verifying_observation_cohort_stability') < stages.index('source_fences_verified')
    cohort = next(event for event in events if event['stage'] == 'verifying_observation_cohort_stability')
    assert cohort['phase_completed_items'] == 0 and cohort['phase_total_items'] > 0
    assert all(event['acceptance'] is False for event in events)
    assert verify_packed_snapshot(cold, selected, reconstruct_all=True)['independently_reconstructed_files'] == 4


@pytest.mark.parametrize('source_name, relative', [
    ('data_tw_public', 'state/mof_original_release_archive.json'),
    ('data_tw_futures', 'shioaji_history/XIFR2/receipts/trading_date=2026-10-29.json'),
    ('data_tw_index_futures', 'shioaji_history/TXFR1/receipts/trading_date=2026-10-29.json'),
    ('data_tw_minute', 'shioaji_1m/download_summary.json'),
    ('data_tw_minute', 'shioaji_1m/latest_run_summary.json'),
])
def test_catalog_observes_exact_tw_writer_state_during_atomic_replacement(tmp_path, monkeypatch, source_name, relative):
    from stockagent.data_sync.dataset_migration import private_history_root

    source = tmp_path / source_name
    receipt = source / relative
    receipt.parent.mkdir(parents=True)
    receipt.write_bytes(b'{"attempts":1}')
    (source / 'raw.json').write_bytes(b'{"source":5}')
    cold = tmp_path / 'cold'
    initialize_packed_layout(cold, node_id='test')
    private = private_history_root(cold, {'private_history': {
        'enabled': True, 'relative_root': '.local-state/private-history',
        'shared_export': False, 'nas_export': False, 'source_retirement': False}})
    entries, _ = packed_snapshots._collect_entries(source)
    routed = {entry.path: entry for entry in packed_snapshots._reclassify_resumed_atomic_json(source, entries)}
    assert routed[relative].atomic_json_control
    assert not routed['raw.json'].atomic_json_control
    replacement = b'{"attempts":100,"completed":true}'
    original_pack = packed_snapshots._write_pack
    def write_pack(*args, **kwargs):
        temp = tmp_path / 'atomic-replacement'
        temp.write_bytes(replacement)
        temp.replace(receipt)
        return original_pack(*args, **kwargs)
    monkeypatch.setattr(packed_snapshots, '_write_pack', write_pack)
    release = publish_packed_snapshot(private, 'reviewed-observations', source, node_id='test',
        pack_buckets=1, private_observation_cohort=True, private_atomic_json_controls=True)
    restored = fetch_packed_snapshot(private, tmp_path / 'restore', release)
    assert (restored / relative).read_bytes() == replacement
    assert (restored / 'raw.json').read_bytes() == b'{"source":5}'


def test_shioaji_minute_staging_rule_only_matches_its_two_summary_siblings():
    rule = ('shioaji_minute_summary_sibling_v1',)
    assert packed_snapshots._is_private_writer_staging('shioaji_1m/download_summary.json.tmp', rule)
    assert packed_snapshots._is_private_writer_staging('shioaji_1m/latest_run_summary.json.tmp', rule)
    assert not packed_snapshots._is_private_writer_staging('shioaji_1m/download_summary.json', rule)
    assert not packed_snapshots._is_private_writer_staging('shioaji_1m/receipts/download_summary.json.tmp', rule)
    assert not packed_snapshots._is_private_writer_staging('shioaji_1m/minute.parquet.tmp', rule)


def test_native_public_publishers_join_the_existing_retirement_admission(tmp_path, monkeypatch):
    from stockagent.data_sync import retirement_turn, workspace_volume

    source = _source_tree(tmp_path)
    cold, workspace = tmp_path / 'cold', tmp_path / 'E'
    queue = workspace / 'migration/source-local-exact-repack'
    queue.mkdir(parents=True)
    initialize_packed_layout(cold, node_id='test')
    monkeypatch.setattr(packed_snapshots, '_PUBLIC_CEX_AUTHORITY', cold)
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path / 'absent-workspace-enrollment.json')
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {'mount_point': str(workspace)})
    monkeypatch.setattr(workspace_volume, 'path', lambda kind: workspace / kind)
    options = dict(publication_lock_nonblocking=True, node_id='test')
    with retirement_turn.reservation(queue):
        with pytest.raises(packed_snapshots.PackedPublicationBusy) as busy:
            publish_packed_snapshot(cold, 'daily', source, **options)
        assert busy.value.lock_path == queue / retirement_turn.INTENT_LOCK_NAME
        assert not (cold / 'heads/daily').exists()
    release = publish_packed_snapshot(cold, 'daily', source, **options)
    assert verify_packed_snapshot(cold, release, reconstruct_all=True)['independently_reconstructed_files'] == 4


def test_portable_observation_fingerprint_reports_a_distinct_phase(tmp_path):
    from stockagent.data_sync.dataset_migration import private_history_root
    source = _source_tree(tmp_path)
    parent = tmp_path/'cold'
    initialize_packed_layout(parent, node_id='test')
    cold = private_history_root(parent, {'private_history': {
        'enabled': True, 'relative_root': '.local-state/private-history',
        'shared_export': False, 'nas_export': False, 'source_retirement': False}})
    events = []
    publish_packed_snapshot(cold, 'observation', source, node_id='test',
        private_observation_cohort=True, private_atomic_json_controls=True, progress=events.append)
    stages = [event['stage'] for event in events]
    assert (stages.index('verifying_complete_file_storage')
            < stages.index('computing_portable_cohort_fingerprint')
            < stages.index('committing_complete_inventory'))
    fingerprint = [event for event in events if event['stage'] == 'computing_portable_cohort_fingerprint']
    assert fingerprint[0]['phase_completed_items'] == 0
    assert fingerprint[-1]['phase_completed_items'] == fingerprint[-1]['phase_total_items'] > 0
    assert all(event['acceptance'] is False for event in fingerprint)
    assert stages.index('source_fences_verified') < stages.index('counting_inventory_object_references')
    references = [event for event in events if event['stage'] == 'counting_inventory_object_references']
    assert references[0]['phase_completed_items'] == 0
    assert references[-1]['phase_completed_items'] == references[-1]['phase_total_items'] > 0
    assert all(event['acceptance'] is False for event in references)


def test_single_large_source_reports_chunk_bytes_before_file_completion(tmp_path):
    source = tmp_path/'source'
    source.mkdir()
    (source/'large.bin').write_bytes(bytes(range(256)) * 1024)
    events = []
    publish_packed_snapshot(tmp_path/'cold', 'large-source', source, node_id='test',
        loose_file_threshold_bytes=1, file_chunk_bytes=65536, progress=events.append)
    during = [event for event in events if event['stage'] == 'routing_and_hashing'
              and event['files_completed'] == 0 and event['logical_bytes_processed'] > 0]
    assert during and during[-1]['logical_bytes_processed'] == during[-1]['logical_bytes_total']
    assert all(event['acceptance'] is False for event in during)


@pytest.mark.parametrize("selection", ["all", "excluded", "maximum", "selected", "override", "staging"])
def test_summary_only_census_keeps_every_fingerprint_without_allocating_entries(tmp_path, monkeypatch, selection):
    source = _source_tree(tmp_path)
    options = {}
    if selection == "excluded":
        options["excluded_subtrees"] = ("text",)
    elif selection == "maximum":
        options["maximum_file_bytes"] = 1024
    elif selection == "selected":
        options["included_root_files"] = ("large-a.bin",)
    elif selection == "override":
        frozen = tmp_path / "frozen-control.json"
        frozen.write_bytes(b"fixed control bytes")
        options["file_overrides"] = {"text/first.json": frozen}
    elif selection == "staging":
        (source / "text" / ".unfinished.123.456.tmp").write_bytes(b"not committed")
        options["private_staging_file_rules"] = ("artifact_io_atomic_sibling_v1",)
    entries, expected = packed_snapshots._collect_entries(source, **options)
    assert entries

    def forbid_entry_allocation(*args, **kwargs):
        pytest.fail("summary-only census must not build a second inventory")

    monkeypatch.setattr(packed_snapshots, "_SourceEntry", forbid_entry_allocation)
    events = []
    actual_entries, actual = packed_snapshots._collect_entries(
        source, **options, retain_entries=False, progress=events.append)
    assert actual_entries == [] and actual == expected
    assert events and all(event["acceptance"] is False for event in events)


def test_census_relative_paths_preserve_names_and_link_identities(tmp_path, monkeypatch):
    root = tmp_path / "source"
    nested = root / "nested" / "資料"
    nested.mkdir(parents=True)
    (root / "root.txt").write_bytes(b"root")
    (nested / "value.txt").write_bytes(b"value")
    odd_name = os.fsdecode(b"bad-\xff.bin")
    (nested / odd_name).write_bytes(b"non utf8 name")
    (root / "file-link").symlink_to("nested/資料/value.txt")
    (root / "directory-link").symlink_to("nested", target_is_directory=True)

    absolute_entries, absolute_summary = packed_snapshots._collect_entries(root)
    monkeypatch.chdir(tmp_path)
    relative_entries, relative_summary = packed_snapshots._collect_entries(Path("source"))

    assert relative_summary == absolute_summary
    assert relative_entries == absolute_entries
    by_path = {entry.path: entry for entry in relative_entries}
    assert set(by_path) == {
        "directory-link", "file-link", "nested", "nested/資料", "root.txt",
        "nested/資料/value.txt", "nested/資料/" + odd_name,
    }
    assert by_path["directory-link"].target == "nested"
    assert by_path["file-link"].target == "nested/資料/value.txt"
    for name in ("root.txt", "nested/資料/value.txt", "nested/資料/" + odd_name):
        assert by_path[name].source_stat == packed_snapshots._source_stat(os.lstat(root / name))
    assert absolute_summary["files"] == 3 and absolute_summary["symlinks"] == 2


@pytest.mark.parametrize("invalid", ["symlink", "fifo", "selected-directory"])
def test_summary_only_census_preserves_path_type_and_symlink_guards(tmp_path, invalid):
    source = _source_tree(tmp_path)
    options = {}
    if invalid == "symlink":
        (source / "unsafe").symlink_to("../outside")
    elif invalid == "fifo":
        os.mkfifo(source / "unsupported-pipe")
    else:
        options["included_root_files"] = ("empty",)
    with pytest.raises(SnapshotError):
        packed_snapshots._collect_entries(source, retain_entries=False, **options)


def test_publication_streams_final_census_but_still_rejects_a_changed_tree(tmp_path, monkeypatch):
    source, cold = _source_tree(tmp_path), tmp_path / "cold"
    events = []
    first = publish_packed_snapshot(cold, "memory-test", source, node_id="node-a", progress=events.append)
    stages = [event["stage"] for event in events]
    assert stages.index("verifying_complete_file_storage") < stages.index("committing_complete_inventory")
    assert stages.index("verifying_source_stability") < stages.index("source_fences_verified")
    assert all(event["acceptance"] is False for event in events)
    head = first.head_path.read_bytes()
    census = packed_snapshots._collect_entries

    def race_before_final_census(path, **options):
        if options.get("retain_entries") is False:
            (path / "text" / "first.json").write_bytes(b"changed after the complete payload hash")
        return census(path, **options)

    monkeypatch.setattr(packed_snapshots, "_collect_entries", race_before_final_census)
    with pytest.raises(SnapshotError, match="source tree changed"):
        publish_packed_snapshot(cold, "memory-test", source)
    assert first.head_path.read_bytes() == head


def test_publication_releases_consumed_previous_file_rows_during_hashing(tmp_path, monkeypatch):
    import weakref

    source, cold = _source_tree(tmp_path), tmp_path / "cold"
    first = publish_packed_snapshot(cold, "memory-test", source, node_id="node-a")
    load, hash_entry = packed_snapshots._iter_inventory, packed_snapshots._hash_source_entry
    live, observed = weakref.WeakValueDictionary(), []

    class TrackedFile(dict):
        pass

    def tracked_inventory(*args, **kwargs):
        for row in load(*args, **kwargs):
            if row.get("kind") == "file":
                tracked = TrackedFile(row)
                live[row["path"]] = tracked
                row = tracked
            yield row

    def observe_hash(*args, **kwargs):
        observed.append(len(live))
        return hash_entry(*args, **kwargs)

    monkeypatch.setattr(packed_snapshots, "_iter_inventory", tracked_inventory)
    monkeypatch.setattr(packed_snapshots, "_hash_source_entry", observe_hash)
    second = publish_packed_snapshot(cold, "memory-test", source)
    assert observed == [4, 3, 2, 1]
    assert not live and second.manifest_sha256 == first.manifest_sha256


@pytest.mark.parametrize('check_source_coverage', [False, True])
def test_publication_validates_previous_inventory_in_one_index_pass_without_claiming_acceptance(
        tmp_path, check_source_coverage):
    source, cold = _source_tree(tmp_path), tmp_path / "cold"
    first = publish_packed_snapshot(cold, "inventory-progress", source, node_id="node-a")
    events = []
    second = publish_packed_snapshot(cold, "inventory-progress", source, progress=events.append,
                                    require_previous_files_present=check_source_coverage)
    name = "loading_previous_inventory"
    stages = [event["stage"] for event in events]
    assert stages.index(name) < stages.index("routing_and_hashing")
    comparison = 'validating_previous_inventory'
    assert (comparison in stages) == check_source_coverage
    expected = sum(first.manifest["source"][key] for key in ("files", "directories", "symlinks"))
    observed = [event for event in events if event["stage"] == name]
    assert [observed[0]["phase_completed_items"], observed[-1]["phase_completed_items"]] == [0, expected]
    assert all(event["phase_total_items"] == expected and event["phase_unit"] == "previous_inventory_entries"
               and event["files_completed"] == 0 and event["acceptance"] is False for event in observed)
    if check_source_coverage:
        checks = [event for event in events if event['stage'] == comparison]
        assert stages.index(name) < stages.index(comparison) < stages.index('routing_and_hashing')
        assert [(event['phase_completed_items'], event['phase_total_items']) for event in checks] == [
            (0, expected), (expected, expected)]
        assert all(event['acceptance'] is False for event in checks)
    assert second.manifest_sha256 == first.manifest_sha256


@pytest.mark.parametrize("paths, expected, error", [
    (["a", "資料/原值"], ["a", "資料/原值"], None),
    (["./a", "b//c/"], ["a", "b/c"], None),
    (["./a", "a"], None, "paths are duplicated"),
    (["a/../b"], None, "unsafe inventory row"),
    (["/absolute"], None, "unsafe inventory row"),
    ([""], None, "unsafe inventory row"),
])
def test_inventory_path_fast_path_retains_normalization_and_order(tmp_path, paths, expected, error):
    raw = gzip.compress("".join(json.dumps({"path": path}) + "\n" for path in paths).encode())
    (tmp_path / "inventory.jsonl.gz").write_bytes(raw)
    manifest = {"archive": {"inventory": {"relpath": "inventory.jsonl.gz",
        "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}}
    values = packed_snapshots._iter_inventory(tmp_path, manifest)
    if error is None:
        assert [row["path"] for row in values] == expected
    else:
        with pytest.raises(SnapshotError, match=error):
            list(values)


@pytest.mark.parametrize("replace_source", [False, True])
def test_finmind_local_routing_hashes_the_same_originals_before_reuse(tmp_path, replace_source):
    entries = []
    original = {}
    for index in range(70):
        filename = f"part-{index:02}.parquet"
        path = tmp_path / filename
        raw = f"original-{index}".encode()
        path.write_bytes(raw)
        info = path.stat()
        entries.append(packed_snapshots._SourceEntry(path=filename, kind="file",
            size=info.st_size, mode=stat.S_IMODE(info.st_mode), source_stat=packed_snapshots._source_stat(info)))
        if index != 65:
            original[filename] = {"size": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                "storage": {"kind": "pack", "member": filename}}
    if replace_source:
        (tmp_path / entries[10].path).write_bytes(b"replacement after census")
    with ThreadPoolExecutor(max_workers=4) as pool:
        routes = packed_snapshots._publication_file_routes(tmp_path, entries, None, previous=None,
            file_chunk_bytes=None, file_chunking="fixed-v1", loose_file_threshold_bytes=1024,
            native_d_io=False, previous_hint_lookup=original.get, local_hash_pool=pool)
        if replace_source:
            with pytest.raises(SnapshotError, match="changed while packing"):
                next(routes)
        else:
            results = list(routes)
            assert [row[0].path for row in results] == [entry.path for entry in entries]
            for entry, prior, new_small, _one_pass, source_hashed, _retry in results:
                if prior is None:
                    assert new_small and not source_hashed and entry.sha256 is None
                else:
                    assert source_hashed and not new_small and entry.sha256 == prior["sha256"]


def test_bounded_census_benchmark_is_readonly_and_checks_every_summary_field(tmp_path):
    from scripts.benchmark_packed_census import main

    source = _source_tree(tmp_path)
    _, before = packed_snapshots._collect_entries(source, retain_entries=False)
    output = tmp_path / "benchmark.json"
    assert main(["--source", str(source), "--maximum-files", "4", "--output", str(output)]) == 0
    result = json.loads(output.read_text())
    assert result["state"] == "verified_metadata_census_parity"
    assert result["summary"] == before
    assert [trial["retained_records"] for trial in result["trials"]] == [7, 0, 0, 7]
    assert result["source_payload_writes"] == result["production_cold_writes"] == result["provider_calls"] == 0
    assert packed_snapshots._collect_entries(source, retain_entries=False)[1] == before
    with pytest.raises(ValueError, match="file bound"):
        main(["--source", str(source), "--maximum-files", "3", "--output", str(tmp_path / "too-large.json")])
    assert not (tmp_path / "too-large.json").exists()


def _flat_release(tmp_path, *, threshold=1024):
    source = _source_tree(tmp_path)
    names = ["large-a.bin", "large-b.bin"]
    (source / names[0]).chmod(0o400)
    (source / names[1]).chmod(0o600)
    cold, destination = tmp_path / "cold", tmp_path / "flat"
    release = publish_packed_snapshot(cold, "flat-results", source, node_id="node-a",
        loose_file_threshold_bytes=threshold, included_root_files=names)
    destination.mkdir(mode=0o700)
    return source, cold, destination, release, names


@pytest.mark.parametrize("durable", [True, False])
def test_member_copy_sets_verified_mode_before_its_single_optional_durability_barrier(tmp_path, monkeypatch, durable):
    import hashlib
    import io

    content, mode, events = b"complete verified member", 0o400, []
    path = tmp_path / "member"
    fchmod, fsync = os.fchmod, os.fsync

    def set_mode(descriptor, wanted):
        fchmod(descriptor, wanted)
        events.append("mode")

    def durable_once(descriptor):
        assert events == ["mode"]
        assert stat.S_IMODE(os.fstat(descriptor).st_mode) == mode
        events.append("durable")
        return fsync(descriptor)

    monkeypatch.setattr(os, "fchmod", set_mode)
    monkeypatch.setattr(os, "fsync", durable_once)
    packed_snapshots._copy_member_and_verify(io.BytesIO(content), path,
        expected_size=len(content), expected_sha256=hashlib.sha256(content).hexdigest(),
        mode=mode, durable=durable)
    assert path.read_bytes() == content and stat.S_IMODE(path.stat().st_mode) == mode
    assert events == (["mode", "durable"] if durable else ["mode"])


def test_member_copy_never_writes_past_its_admitted_complete_file_size(tmp_path):
    import hashlib
    import io

    expected, requests = b"complete admitted member", []
    class GrewAfterVerification(io.BytesIO):
        def read(self, size=-1):
            requests.append(size)
            return super().read(size)

    path = tmp_path / "uncommitted-grown-member"
    with pytest.raises(SnapshotError, match="checksum|size"):
        packed_snapshots._copy_member_and_verify(
            GrewAfterVerification(expected + b"unexpected growth" * 128), path,
            expected_size=len(expected), expected_sha256=hashlib.sha256(expected).hexdigest(), mode=0o400)
    assert path.exists() and path.stat().st_size <= len(expected)
    assert requests == [len(expected) + 1]


@pytest.mark.parametrize("threshold", [1, 1024**2])
def test_flat_root_restore_reuses_full_copy_engine_without_another_hot_tree(tmp_path, monkeypatch, threshold):
    source, cold, destination, release, names = _flat_release(tmp_path, threshold=threshold)
    sentinel = destination / "unrelated-owner.data"
    sentinel.write_bytes(b"retain this unrelated original")
    before = packed_snapshots._source_stat(sentinel.stat())
    scan = packed_snapshots.scan_tree
    copies = []
    copy = packed_snapshots._copy_member_and_verify

    def no_whole_namespace_scan(path):
        assert Path(path) != destination
        return scan(path)

    def durable_copy(*args, **kwargs):
        copies.append(kwargs["durable"])
        return copy(*args, **kwargs)

    monkeypatch.setattr(packed_snapshots, "scan_tree", no_whole_namespace_scan)
    monkeypatch.setattr(packed_snapshots, "_copy_member_and_verify", durable_copy)
    staged = stage_packed_root_files(cold, destination, release,
                                    expected_names=reversed(names), maximum_bytes=1024**2)
    assert staged["snapshot_id"] == release.manifest["snapshot_id"]
    assert staged["manifest_sha256"] == release.manifest_sha256
    assert not staged["managed_materialization_created"] and not staged["consumer_commit"]
    assert staged["logical_bytes"] == sum((source / name).stat().st_size for name in names)
    assert copies == [True, True]
    assert sorted(staged["files"]) == names
    for name, path in staged["files"].items():
        assert path.parent == destination and path.name.startswith(".packed-stage-")
        assert path.read_bytes() == (source / name).read_bytes()
        assert stat.S_IMODE(path.stat().st_mode) == stat.S_IMODE((source / name).stat().st_mode)
        assert path.stat().st_nlink == 1
        assert not (destination / name).exists()  # no premature consumer commit
    assert len({path.stat().st_ino for path in staged["files"].values()}) == 2
    assert sorted(destination.iterdir()) == sorted([sentinel, *staged["files"].values()])
    assert packed_snapshots._source_stat(sentinel.stat()) == before
    assert sentinel.read_bytes() == b"retain this unrelated original"


@pytest.mark.parametrize("names", [None, [], "large-a.bin", ["large-a.bin"],
                                    ["large-a.bin", "absent"], ["../escape"]])
def test_flat_restore_refuses_implicit_or_incomplete_scope_before_cold_reads(tmp_path, monkeypatch, names):
    _source, cold, destination, release, _names = _flat_release(tmp_path)
    monkeypatch.setattr(packed_snapshots, "verify_packed_snapshot", lambda *a, **kw: pytest.fail("invalid scope read cold data"))
    with pytest.raises(SnapshotError):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert not list(destination.iterdir())


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, 1])
def test_flat_restore_requires_an_explicit_sufficient_byte_bound(tmp_path, monkeypatch, limit):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    monkeypatch.setattr(packed_snapshots, "verify_packed_snapshot", lambda *a, **kw: pytest.fail("unadmitted cold read"))
    with pytest.raises(SnapshotError):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=limit)
    assert not list(destination.iterdir())


@pytest.mark.parametrize("change", ["whole-tree", "large-objects", "root-symlink", "writable-root"])
def test_flat_restore_refuses_ambiguous_release_or_unsafe_destination(tmp_path, monkeypatch, change):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    if change == "whole-tree":
        release.manifest["source"]["selection"].pop("included_root_files")
    elif change == "large-objects":
        release.manifest["archive"]["objects"][0]["bytes"] = 8 * 1024**2
    elif change == "root-symlink":
        other = tmp_path / "other"
        destination.rename(other)
        destination.symlink_to(other, target_is_directory=True)
    else:
        destination.chmod(0o777)
    monkeypatch.setattr(packed_snapshots, "verify_packed_snapshot", lambda *a, **kw: pytest.fail("unsafe restore read cold data"))
    with pytest.raises(SnapshotError):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert not list(destination.iterdir())


def test_flat_restore_rechecks_root_after_cold_verification_before_creating_files(tmp_path, monkeypatch):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    verify = packed_snapshots.verify_packed_snapshot
    displaced = tmp_path / "original-flat"

    def replace_root(*args, **kwargs):
        proof = verify(*args, **kwargs)
        destination.rename(displaced)
        destination.mkdir(mode=0o700)
        (destination / "foreign.data").write_bytes(b"not our namespace")
        return proof

    monkeypatch.setattr(packed_snapshots, "verify_packed_snapshot", replace_root)
    with pytest.raises(SnapshotError, match="directory changed"):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert not list(displaced.iterdir())
    assert [path.name for path in destination.iterdir()] == ["foreign.data"]


@pytest.mark.parametrize("failure", ["copy-interruption", "after-copy-mutation"])
def test_flat_restore_failures_retain_counted_private_stages_and_never_commit(tmp_path, monkeypatch, failure):
    from stockagent.data_sync.completed_forward_capacity import capacity_status

    _source, cold, destination, release, names = _flat_release(tmp_path, threshold=1)
    if failure == "copy-interruption":
        copy = packed_snapshots._copy_member_and_verify
        def interrupt(*args, **kwargs):
            copy(*args, **kwargs)
            raise OSError("interrupted copy")
        monkeypatch.setattr(packed_snapshots, "_copy_member_and_verify", interrupt)
        expected = OSError
    else:
        materialize = packed_snapshots._materialize_regular_files
        def mutate(*args, **kwargs):
            materialize(*args, **kwargs)
            path = next(destination.glob(".packed-stage-*"))
            path.chmod(0o600)
            path.write_bytes(b"changed after streamed verification")
        monkeypatch.setattr(packed_snapshots, "_materialize_regular_files", mutate)
        expected = SnapshotError
    with pytest.raises(expected):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    stages = list(destination.glob(".packed-stage-*"))
    assert stages and all(not (destination / name).exists() for name in names)
    status = capacity_status(destination)
    assert status["namespace_allocated_bytes"] >= sum(path.stat().st_blocks * 512 for path in stages)
    assert status["data_paths_removed"] == 0


def test_flat_restore_holds_canonical_retention_owner_across_verify_and_copy(tmp_path, monkeypatch):
    import fcntl

    _source, cold, destination, release, names = _flat_release(tmp_path)
    verify, materialize = packed_snapshots.verify_packed_snapshot, packed_snapshots._materialize_regular_files
    observations = []
    def held():
        with (cold / ".local-state/locks/publish-retention-global.lock").open("a") as owner:
            with pytest.raises(BlockingIOError):
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
    def verify_held(*args, **kwargs):
        held()
        observations.append("verify")
        return verify(*args, **kwargs)
    def copy_held(*args, **kwargs):
        held()
        observations.append("copy")
        return materialize(*args, **kwargs)
    monkeypatch.setattr(packed_snapshots, "verify_packed_snapshot", verify_held)
    monkeypatch.setattr(packed_snapshots, "_materialize_regular_files", copy_held)
    stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert observations == ["verify", "copy"]


@pytest.mark.parametrize("missing", ["owner", "mount"])
def test_flat_restore_never_recreates_a_missing_cold_authority_or_owner(tmp_path, missing):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    owner = cold / ".local-state/locks/publish-retention-global.lock"
    owner.unlink()
    if missing == "mount":
        (cold / ".stockagent-d-mount-required").write_text("not mounted")
    with pytest.raises(SnapshotError, match="owner|not mounted"):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert not owner.exists() and not list(destination.iterdir())


@pytest.mark.parametrize("replacement", ["missing", "regular", "symlink"])
def test_flat_restore_rechecks_the_existing_owner_after_waiting_for_its_lock(tmp_path, monkeypatch, replacement):
    import fcntl

    _source, cold, destination, release, names = _flat_release(tmp_path)
    owner = cold / ".local-state/locks/publish-retention-global.lock"
    identity, flock, changed = owner.stat(), fcntl.flock, []

    def replace_while_waiting(descriptor, operation):
        held = os.fstat(descriptor)
        if (operation & fcntl.LOCK_EX and not changed
                and (held.st_dev, held.st_ino) == (identity.st_dev, identity.st_ino)):
            owner.rename(owner.with_name("original-owner-retained.lock"))
            if replacement == "regular":
                owner.write_bytes(b"new unrelated owner")
            elif replacement == "symlink":
                owner.symlink_to("original-owner-retained.lock")
            changed.append(True)
        return flock(descriptor, operation)

    monkeypatch.setattr(fcntl, "flock", replace_while_waiting)
    with pytest.raises(SnapshotError, match="owner"):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert changed and not list(destination.iterdir())
    assert (owner.with_name("original-owner-retained.lock")).is_file()
    if replacement == "missing":
        assert not owner.exists()


def test_flat_restore_owner_replacement_during_copy_retains_exact_uncommitted_stages(tmp_path, monkeypatch):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    owner = cold / ".local-state/locks/publish-retention-global.lock"
    copy, changed = packed_snapshots._copy_member_and_verify, []

    def replace_after_copy(*args, **kwargs):
        result = copy(*args, **kwargs)
        if not changed:
            owner.rename(owner.with_name("original-owner-retained.lock"))
            owner.write_bytes(b"new unrelated owner")
            changed.append(True)
        return result

    monkeypatch.setattr(packed_snapshots, "_copy_member_and_verify", replace_after_copy)
    with pytest.raises(SnapshotError, match="owner"):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert changed and list(destination.glob(".packed-stage-*"))
    assert not any((destination / name).exists() for name in names)
    assert owner.read_bytes() == b"new unrelated owner"


@pytest.mark.parametrize("replacement", ["missing", "symlink", "fifo"])
def test_flat_restore_open_cannot_create_or_follow_a_changed_owner(tmp_path, monkeypatch, replacement):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    owner = cold / ".local-state/locks/publish-retention-global.lock"
    original_open, observations = os.open, []

    def replace_before_open(path, flags, *args, **kwargs):
        if Path(path) == owner and not observations:
            assert not flags & (os.O_CREAT | os.O_TRUNC)
            assert flags & os.O_NOFOLLOW and flags & os.O_NONBLOCK
            observations.append(True)
            owner.rename(owner.with_name("original-owner-retained.lock"))
            if replacement == "symlink":
                owner.symlink_to("original-owner-retained.lock")
            elif replacement == "fifo":
                os.mkfifo(owner)
        return original_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", replace_before_open)
    with pytest.raises(SnapshotError, match="owner"):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert observations and not list(destination.iterdir())
    if replacement == "missing":
        assert not owner.exists()


def test_flat_restore_never_borrows_a_hardlinked_publication_owner(tmp_path):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    owner = cold / ".local-state/locks/publish-retention-global.lock"
    os.link(owner, tmp_path / "unrelated-owner-alias")
    with pytest.raises(SnapshotError, match="owner"):
        stage_packed_root_files(cold, destination, release, expected_names=names, maximum_bytes=1024**2)
    assert owner.stat().st_nlink == 2 and not list(destination.iterdir())


@pytest.mark.parametrize("operation", ["stage", "pin"])
def test_fixed_cold_read_admits_the_requested_authority_before_resolving_an_alias(tmp_path, monkeypatch, operation):
    _source, cold, destination, release, names = _flat_release(tmp_path)
    pin = tmp_path / "fixed.pin.json"
    write_packed_pin(pin, release)
    alias = tmp_path / "redirected-authority"
    alias.symlink_to(cold, target_is_directory=True)
    original, observations = packed_snapshots._check_packed_read_authority, []

    def admit_original_path(path):
        observations.append(path)
        if path == alias:
            raise SnapshotError("requested authority was redirected")
        original(path)

    monkeypatch.setattr(packed_snapshots, "_check_packed_read_authority", admit_original_path)
    with pytest.raises(SnapshotError, match="authority.*redirected"):
        if operation == "stage":
            stage_packed_root_files(alias, destination, release, expected_names=names, maximum_bytes=1024**2)
        else:
            resolve_packed_pin(alias, pin)
    assert observations == [alias] and not list(destination.iterdir())


def test_standard_pin_resolves_and_restores_the_exact_old_release_not_moving_head(tmp_path, monkeypatch):
    source, cold, destination, original, names = _flat_release(tmp_path)
    pin = tmp_path / "fixed.pin.json"
    write_packed_pin(pin, original)
    before = (source / names[0]).read_bytes()
    (source / names[0]).chmod(0o600)
    (source / names[0]).write_bytes(before + b"new source version")
    newer = publish_packed_snapshot(cold, "flat-results", source, included_root_files=names)
    assert newer.manifest["snapshot_id"] != original.manifest["snapshot_id"]
    monkeypatch.setattr(packed_snapshots, "resolve_latest_packed", lambda *a, **kw: pytest.fail("moving head consulted"))
    fixed = resolve_packed_pin(cold, pin, expected_dataset="flat-results")
    assert fixed.manifest_sha256 == original.manifest_sha256
    staged = stage_packed_root_files(cold, destination, fixed, expected_names=names, maximum_bytes=1024**2)
    assert staged["files"][names[0]].read_bytes() == before


@pytest.mark.parametrize("defect", ["schema", "boolean-schema", "extra-field", "missing-field",
                                    "manifest-sha", "embedded-manifest", "duplicate-field", "json"])
def test_packed_pin_rejects_invalid_binding_without_falling_back(tmp_path, monkeypatch, defect):
    _source, cold, _destination, original, _names = _flat_release(tmp_path)
    pin = tmp_path / "fixed.pin.json"
    write_packed_pin(pin, original)
    record = json.loads(pin.read_bytes())
    if defect == "schema": record["schema_version"] = 2
    elif defect == "boolean-schema": record["schema_version"] = True
    elif defect == "extra-field": record["implicit_latest"] = True
    elif defect == "missing-field": record.pop("manifest_sha256")
    elif defect == "manifest-sha": record["manifest_sha256"] = "0" * 64
    elif defect == "embedded-manifest": record["manifest"]["metadata"]["unverified"] = "changed"
    if defect == "json":
        pin.write_bytes(b"invalid JSON")
    elif defect == "duplicate-field":
        pin.write_text('{"schema_version":1,' + json.dumps(record)[1:])
    else:
        pin.write_text(json.dumps(record))
    monkeypatch.setattr(packed_snapshots, "resolve_latest_packed", lambda *a, **kw: pytest.fail("fallback consulted"))
    with pytest.raises(SnapshotError):
        resolve_packed_pin(cold, pin, expected_dataset="flat-results")


@pytest.mark.parametrize("defect", ["symlink", "fifo", "hardlink", "oversized"])
def test_packed_pin_metadata_is_bounded_regular_and_not_redirected(tmp_path, defect):
    _source, cold, _destination, original, _names = _flat_release(tmp_path)
    pin = tmp_path / "fixed.pin.json"
    write_packed_pin(pin, original)
    if defect == "symlink":
        target = tmp_path / "original.pin.json"
        pin.rename(target)
        pin.symlink_to(target)
    elif defect == "fifo":
        pin.unlink()
        os.mkfifo(pin)
    elif defect == "hardlink":
        os.link(pin, tmp_path / "another.pin.json")
    with pytest.raises(SnapshotError):
        resolve_packed_pin(cold, pin, maximum_pin_bytes=1 if defect == "oversized" else 1024**2)


def test_packed_pin_rechecks_control_generation_after_fixed_resolution(tmp_path, monkeypatch):
    _source, cold, _destination, original, _names = _flat_release(tmp_path)
    pin = tmp_path / "fixed.pin.json"
    write_packed_pin(pin, original)
    resolve = packed_snapshots.resolve_packed_snapshot_id
    def replace_pin(*args, **kwargs):
        fixed = resolve(*args, **kwargs)
        write_packed_pin(pin, fixed)
        return fixed
    monkeypatch.setattr(packed_snapshots, "resolve_packed_snapshot_id", replace_pin)
    with pytest.raises(SnapshotError, match="changed during fixed resolution"):
        resolve_packed_pin(cold, pin)


@pytest.mark.parametrize("defect", ["dataset", "missing-release", "missing-object", "missing-mount"])
def test_packed_pin_missing_or_wrong_cold_identity_is_not_an_implicit_cache_miss(tmp_path, monkeypatch, defect):
    _source, cold, _destination, original, _names = _flat_release(tmp_path)
    pin = tmp_path / "fixed.pin.json"
    write_packed_pin(pin, original)
    if defect == "missing-release":
        original.manifest_path.rename(original.manifest_path.with_name("retained-manifest.json"))
    elif defect == "missing-object":
        member = cold / original.manifest["archive"]["objects"][0]["relpath"]
        member.rename(member.with_name("retained-object"))
    elif defect == "missing-mount":
        (cold / ".stockagent-d-mount-required").write_text("not mounted")
    monkeypatch.setattr(packed_snapshots, "resolve_latest_packed", lambda *a, **kw: pytest.fail("missing fixed release fell back"))
    with pytest.raises(SnapshotError):
        resolve_packed_pin(cold, pin, expected_dataset="other" if defect == "dataset" else "flat-results")


def test_unmounted_d_cold_fallback_refuses_layout_and_publication(tmp_path: Path) -> None:
    sync_root = tmp_path / "cold"
    sync_root.mkdir()
    (sync_root / ".stockagent-d-mount-required").write_text("mount required\n")
    source = _source_tree(tmp_path)

    with pytest.raises(SnapshotError, match="not mounted"):
        initialize_packed_layout(sync_root, node_id="node-a")
    with pytest.raises(SnapshotError, match="not mounted"):
        publish_packed_snapshot(sync_root, "prices", source, node_id="node-a")
    assert not (sync_root / "objects").exists()


def test_packed_snapshot_round_trip_and_content_dedup(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")

    resolved = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=4,
    )
    archive = resolved.manifest["archive"]
    blobs = [item for item in archive["objects"] if item["kind"] == "blob"]
    packs = [item for item in archive["objects"] if item["kind"] == "pack"]

    assert len(blobs) == 1
    assert blobs[0]["file_count"] == 2
    assert 1 <= len(packs) <= 4
    assert archive["object_count"] == len(blobs) + len(packs)
    verification = verify_packed_snapshot(sync_root, resolved)
    assert verification["objects"] == archive["object_count"]

    target = fetch_packed_snapshot(sync_root, tmp_path / "materialized", resolved)
    assert (
        scan_tree(target)["portable_fingerprint_sha256"]
        == scan_tree(source)["portable_fingerprint_sha256"]
    )
    assert (target / "large-a.bin").read_bytes() == (
        source / "large-a.bin"
    ).read_bytes()
    assert (target / "text" / "first.json").read_text(encoding="utf-8") == (
        source / "text" / "first.json"
    ).read_text(encoding="utf-8")
    assert (target / "current").is_symlink()
    assert os.readlink(target / "current") == "text/first.json"
    assert verify_packed_snapshot(sync_root, resolved, materialized_path=target)[
        "materialized_verified"
    ]


def test_verification_reconstruction_preserves_all_bytes_without_ready_or_hot_exposure(tmp_path):
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    resolved = publish_packed_snapshot(sync_root, "prices", source, loose_file_threshold_bytes=1024)
    scratch = tmp_path / "private-recovery"
    scratch.mkdir(mode=0o700)
    target = fetch_packed_snapshot(sync_root, scratch, resolved, verification_only=True)
    assert target.name.startswith("." + resolved.manifest["snapshot_id"] + ".partial.")
    assert not (scratch / "prices" / resolved.manifest["snapshot_id"]).exists()
    assert not list(scratch.rglob("*.READY.json"))
    assert scan_tree(target)["portable_fingerprint_sha256"] == scan_tree(source)["portable_fingerprint_sha256"]
    assert verify_packed_snapshot(sync_root, resolved, materialized_path=target)["materialized_verified"]
    hot = fetch_packed_snapshot(sync_root, tmp_path / "managed", resolved)
    assert hot.name == resolved.manifest["snapshot_id"]
    assert list((tmp_path / "managed").rglob("*.READY.json"))


def test_recovery_progress_counts_verified_objects_and_materialized_bytes(tmp_path):
    source = _source_tree(tmp_path)
    cold = tmp_path / 'cold'
    initialize_packed_layout(cold, node_id='node-a')
    resolved = publish_packed_snapshot(cold, 'prices', source, loose_file_threshold_bytes=1024)
    scratch = tmp_path / 'private-recovery'
    scratch.mkdir(mode=0o700)
    events = []
    target = fetch_packed_snapshot(cold, scratch, resolved, verification_only=True, progress=events.append)
    objects = [event for event in events if event['stage'] == 'verify-cold-objects']
    copies = [event for event in events if event['stage'] == 'materialize-cold-archive']
    expected_objects = resolved.manifest['archive']['objects']
    assert objects[0]['completed_items'] == objects[0]['completed_bytes'] == 0
    assert objects[-1]['completed_items'] == objects[-1]['total_items'] == len(expected_objects)
    assert objects[-1]['completed_bytes'] == objects[-1]['total_bytes'] == sum(
        item['bytes'] for item in expected_objects)
    assert copies[0]['completed_items'] == copies[0]['completed_bytes'] == 0
    assert copies[-1]['completed_items'] == copies[-1]['total_items'] == resolved.manifest['source']['files']
    assert copies[-1]['completed_bytes'] == copies[-1]['total_bytes'] == resolved.manifest['source']['logical_bytes']
    # Independent E readback is real work after copying, not a stalled copy
    # counter. Its callback must reach the original migration observer too.
    readback = [event for event in events if event['stage'] == 'verify-materialized-files']
    tree = [event for event in events if event['stage'] == 'verify-materialized-tree']
    assert readback[0]['completed_items'] == readback[0]['completed_bytes'] == 0
    assert readback[-1]['completed_items'] == resolved.manifest['source']['files']
    assert readback[-1]['completed_bytes'] == resolved.manifest['source']['logical_bytes']
    assert tree[-1]['fingerprint_matched'] is True
    assert scan_tree(target)['portable_fingerprint_sha256'] == scan_tree(source)['portable_fingerprint_sha256']
    assert not list(scratch.rglob('*.READY.json'))


def test_failed_object_hash_cannot_report_completed_verification(tmp_path):
    source = _source_tree(tmp_path)
    cold = tmp_path / 'cold'
    initialize_packed_layout(cold, node_id='node-a')
    resolved = publish_packed_snapshot(cold, 'prices', source, loose_file_threshold_bytes=1024)
    item = resolved.manifest['archive']['objects'][0]
    path = cold / item['relpath']
    value = path.read_bytes()
    path.write_bytes(bytes([value[0] ^ 1]) + value[1:])
    events = []
    with pytest.raises(SnapshotError, match='checksum mismatch'):
        verify_packed_snapshot(cold, resolved, progress=events.append)
    metadata = [event for event in events if event['stage'] in {
        'load-packed-inventory', 'validate-packed-inventory'}]
    assert metadata and all(event['acceptance'] is False for event in metadata)
    assert metadata[0]['completed_items'] == 0
    assert any(event['completed_items'] == event['total_items'] for event in metadata)
    verification = [event for event in events if event not in metadata]
    assert verification and all(event['completed_items'] == 0 for event in verification)
    assert source.is_dir() and path.exists()


@pytest.mark.parametrize("problem", ["non-private", "not-empty", "redirected"])
def test_verification_reconstruction_cannot_reuse_or_redirect_a_consumer_root(tmp_path, problem):
    parent = tmp_path / "scratch"
    parent.mkdir(mode=0o700)
    if problem == "non-private":
        parent.chmod(0o755)
    elif problem == "not-empty":
        (parent / "important").write_text("preserve")
    else:
        redirected = tmp_path / "alias"
        redirected.symlink_to(parent, target_is_directory=True)
        parent = redirected
    with pytest.raises(SnapshotError, match="fresh private"):
        fetch_packed_snapshot(tmp_path / "cold", parent, None, verification_only=True)
    assert parent.exists()


@pytest.mark.parametrize("value", [1, "true", None])
def test_verification_reconstruction_flag_rejects_ambiguous_values(tmp_path, value):
    with pytest.raises(SnapshotError, match="explicit boolean"):
        fetch_packed_snapshot(tmp_path / "cold", tmp_path / "unused", None, verification_only=value)


def test_blob_alias_reconstruction_reuses_verified_copy_and_preserves_each_mode(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    (source / "large-a.bin").chmod(0o600)
    (source / "large-b.bin").chmod(0o640)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    resolved = publish_packed_snapshot(sync_root, "prices", source, loose_file_threshold_bytes=1024)
    calls = []
    original = packed_snapshots._copy_member_and_verify

    def traced(reader, path, **kwargs):
        if path.name in {"large-a.bin", "large-b.bin"}:
            calls.append((path.name, Path(reader.name)))
        return original(reader, path, **kwargs)

    monkeypatch.setattr(packed_snapshots, "_copy_member_and_verify", traced)
    target = fetch_packed_snapshot(sync_root, tmp_path / "materialized", resolved)
    assert [name for name, _ in calls] == ["large-a.bin", "large-b.bin"]
    assert sync_root in calls[0][1].parents
    assert calls[1][1].name == "large-a.bin" and sync_root not in calls[1][1].parents
    assert (target / "large-a.bin").read_bytes() == (target / "large-b.bin").read_bytes()
    assert (target / "large-a.bin").stat().st_ino != (target / "large-b.bin").stat().st_ino
    assert stat.S_IMODE((target / "large-a.bin").stat().st_mode) == 0o600
    assert stat.S_IMODE((target / "large-b.bin").stat().st_mode) == 0o640
    assert scan_tree(target)["portable_fingerprint_sha256"] == scan_tree(source)["portable_fingerprint_sha256"]


def test_batch_object_directory_barrier_precedes_manifest_and_head(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    flushed = []
    flush = packed_snapshots._flush_object_directories
    write_manifest = packed_snapshots.write_immutable_json

    def record_flush(directories):
        assert not list((cold / "manifests").rglob("*.json"))
        assert not list((cold / "heads").rglob("*.json"))
        assert directories and cold in directories
        flush(directories)
        flushed.append(set(directories))

    def guarded_manifest(*args, **kwargs):
        assert len(flushed) == 1
        return write_manifest(*args, **kwargs)

    monkeypatch.setattr(packed_snapshots, "_flush_object_directories", record_flush)
    monkeypatch.setattr(packed_snapshots, "write_immutable_json", guarded_manifest)
    result = publish_packed_snapshot(cold, "prices", source, loose_file_threshold_bytes=1024,
                                     batch_directory_fsync=True)
    target = fetch_packed_snapshot(cold, tmp_path / "restore", result)
    assert scan_tree(target)["portable_fingerprint_sha256"] == scan_tree(source)["portable_fingerprint_sha256"]


def test_batch_directory_fsync_error_never_advances_head(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initial = publish_packed_snapshot(cold, "prices", source)
    head = initial.head_path.read_bytes()
    (source / "new.bin").write_bytes(b"new-data" * 256)

    def reject_flush(directories):
        raise OSError("simulated cold directory durability failure")

    monkeypatch.setattr(packed_snapshots, "_flush_object_directories", reject_flush)
    with pytest.raises(OSError, match="durability failure"):
        publish_packed_snapshot(cold, "prices", source, batch_directory_fsync=True)
    assert initial.head_path.read_bytes() == head
    assert len(list(initial.manifest_path.parent.glob("*.json"))) == 1


def test_batched_object_install_fsyncs_payload_and_defers_directory(tmp_path, monkeypatch):
    cold = tmp_path / "cold"
    cold.mkdir()
    temporary = cold / "new.partial"
    temporary.write_bytes(b"durable payload")
    digest = packed_snapshots.sha256_file(temporary)
    destination = cold / f"objects/blobs/{digest[:2]}/{digest}.blob"
    events = []
    real_fsync = os.fsync

    def record_sync(fd):
        assert not destination.exists()  # file fsync before rename
        events.append(os.fstat(fd).st_mode)
        real_fsync(fd)

    monkeypatch.setattr(packed_snapshots.os, "fsync", record_sync)
    monkeypatch.setattr(packed_snapshots, "_fsync_directory", lambda *_: pytest.fail("per-object directory flush"))
    pending = set()
    packed_snapshots._install_immutable_object(cold, temporary, destination,
        expected_sha256=digest, pending_directories=pending)
    assert len(events) == 1 and stat.S_ISREG(events[0])
    assert destination.parent in pending and cold in pending


def test_metadata_only_resolver_allows_edge_to_hydrate_missing_objects(
    tmp_path: Path,
) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    published = publish_packed_snapshot(sync_root, "prices", source)
    for item in published.manifest["archive"]["objects"]:
        (sync_root / item["relpath"]).unlink()

    with pytest.raises(SnapshotError, match="not locally complete"):
        resolve_latest_packed(sync_root, "prices")

    resolved = resolve_latest_packed(sync_root, "prices", require_objects=False)
    by_id = resolve_packed_snapshot_id(
        sync_root,
        "prices",
        str(published.manifest["snapshot_id"]),
        require_objects=False,
    )
    assert resolved.manifest["snapshot_id"] == published.manifest["snapshot_id"]
    assert by_id.manifest["snapshot_id"] == published.manifest["snapshot_id"]


def test_shared_blob_reuse_does_not_write_duplicate_scratch(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    copy_and_hash = packed_snapshots._copy_and_hash
    copied = []

    def record_copy(path, temporary):
        copied.append(path)
        return copy_and_hash(path, temporary)

    monkeypatch.setattr(packed_snapshots, "_copy_and_hash", record_copy)
    first = publish_packed_snapshot(cold, "first", source, loose_file_threshold_bytes=1024)
    assert len(copied) == 1  # two equal source files, one physical blob write
    copied.clear()
    second = publish_packed_snapshot(cold, "second", source, loose_file_threshold_bytes=1024)
    assert copied == []  # cross-dataset reuse still hashes the existing cold blob
    assert first.manifest["archive"]["stored_bytes"] == second.manifest["archive"]["stored_bytes"]
    assert second.manifest["archive"]["new_object_count"] == 0
    result = verify_packed_snapshot(cold, second, reconstruct_paths=["large-a.bin", "large-b.bin"])
    assert result["independently_reconstructed_files"] == 2


def test_shared_corrupt_blob_is_not_overwritten_or_published(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    first = publish_packed_snapshot(cold, "first", source, loose_file_threshold_bytes=1024)
    blob = next(item for item in first.manifest["archive"]["objects"] if item["kind"] == "blob")
    path = cold / blob["relpath"]
    corrupt = b"X" * path.stat().st_size
    path.write_bytes(corrupt)
    monkeypatch.setattr(packed_snapshots, "_copy_and_hash", lambda *_: pytest.fail("duplicate scratch write"))
    with pytest.raises(SnapshotError, match="object is corrupt"):
        publish_packed_snapshot(cold, "second", source, loose_file_threshold_bytes=1024)
    assert path.read_bytes() == corrupt
    assert not (cold / "heads/second/test-node.json").exists()


def test_shared_blob_reuse_rechecks_source_signature(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    first = publish_packed_snapshot(cold, "first", source, loose_file_threshold_bytes=1024)
    blob = next(item for item in first.manifest["archive"]["objects"] if item["kind"] == "blob")
    path = cold / blob["relpath"]
    hash_file = packed_snapshots.sha256_file

    def mutate_source_during_cold_hash(target):
        digest = hash_file(target)
        if target == path:
            original = source / "large-a.bin"
            original.write_bytes(b"Y" * original.stat().st_size)
        return digest

    monkeypatch.setattr(packed_snapshots, "sha256_file", mutate_source_during_cold_hash)
    with pytest.raises(SnapshotError, match="source file changed"):
        publish_packed_snapshot(cold, "second", source, loose_file_threshold_bytes=1024)
    assert not (cold / "heads/second/test-node.json").exists()


def test_shared_blob_reuse_rejects_cold_path_redirection(tmp_path):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    first = publish_packed_snapshot(cold, "first", source, loose_file_threshold_bytes=1024)
    blob = next(item for item in first.manifest["archive"]["objects"] if item["kind"] == "blob")
    path = cold / blob["relpath"]
    path.unlink()
    path.symlink_to(source / "large-a.bin")
    with pytest.raises(SnapshotError, match="object is redirected"):
        publish_packed_snapshot(cold, "second", source, loose_file_threshold_bytes=1024)
    assert not (cold / "heads/second/test-node.json").exists()


def test_selected_reconstruction_checks_pack_and_shared_blob_paths(tmp_path):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    resolved = publish_packed_snapshot(
        cold, "prices", source, loose_file_threshold_bytes=1024
    )
    result = verify_packed_snapshot(
        cold,
        resolved,
        reconstruct_paths=["text/first.json", "large-a.bin", "large-b.bin", "large-a.bin"],
    )
    assert result["independently_reconstructed_files"] == 3
    assert result["objects"] == resolved.manifest["archive"]["object_count"]
    assert not result["materialized_verified"]


@pytest.mark.parametrize("requested", ["current", "empty", "missing", "../escape"])
def test_selected_reconstruction_rejects_non_file_inventory_paths(tmp_path, requested):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    resolved = publish_packed_snapshot(cold, "prices", source)
    with pytest.raises(SnapshotError, match="non-file or unknown"):
        verify_packed_snapshot(cold, resolved, reconstruct_paths=[requested])


def test_selected_reconstruction_checks_file_hash_independent_of_zip_crc(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    resolved = publish_packed_snapshot(cold, "prices", source)
    load_inventory = packed_snapshots._iter_inventory

    def wrong_file_hash(*args):
        for row in load_inventory(*args):
            if row["path"] == "text/first.json":
                row["sha256"] = "0" * 64
            yield row

    monkeypatch.setattr(packed_snapshots, "_iter_inventory", wrong_file_hash)
    with pytest.raises(SnapshotError, match="exact cold reconstruction failed"):
        verify_packed_snapshot(cold, resolved, reconstruct_paths=["text/first.json"])


def test_empty_reconstruction_request_still_hashes_all_cold_objects(tmp_path):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test-node")
    resolved = publish_packed_snapshot(cold, "prices", source)
    obj = cold / resolved.manifest["archive"]["objects"][0]["relpath"]
    payload = bytearray(obj.read_bytes())
    payload[0] ^= 1
    obj.write_bytes(payload)
    with pytest.raises(SnapshotError, match="checksum mismatch"):
        verify_packed_snapshot(cold, resolved, reconstruct_paths=[])


def test_explicit_missing_object_recovery_publishes_current_bytes_under_new_identity(tmp_path):
    source = _source_tree(tmp_path)
    root = tmp_path / "cold"
    initialize_packed_layout(root, node_id="node-a")
    original = publish_packed_snapshot(root, "prices", source, pack_buckets=1)
    original_manifest = original.manifest_path.read_bytes()
    old = original.manifest["archive"]["objects"][0]
    (root / old["relpath"]).unlink()
    (source / "text/first.json").write_text('{"first": 2}\n')
    with pytest.raises(SnapshotError):
        publish_packed_snapshot(root, "prices", source)
    repaired = publish_packed_snapshot(root, "prices", source, pack_buckets=1,
                                      recover_missing_base_objects=True)
    assert repaired.manifest["snapshot_id"] != original.manifest["snapshot_id"]
    assert original.manifest_path.read_bytes() == original_manifest
    assert not (root / old["relpath"]).exists()  # newer bytes never pretend to be the lost old version
    assert repaired.manifest["archive"]["base_missing_objects_repacked_from_current_source"][0]["sha256"] == old["sha256"]
    verify_packed_snapshot(root, repaired)
    assert resolve_latest_packed(root, "prices").manifest["snapshot_id"] == repaired.manifest["snapshot_id"]


def test_recovery_checks_corrupt_reused_objects_before_head_update(tmp_path):
    source = _source_tree(tmp_path)
    root = tmp_path / "cold"
    initialize_packed_layout(root, node_id="node-a")
    original = publish_packed_snapshot(root, "prices", source, loose_file_threshold_bytes=1024)
    head = original.head_path.read_bytes()
    blob = next(o for o in original.manifest["archive"]["objects"] if o["kind"] == "blob")
    original_size = (root / blob["relpath"]).stat().st_size
    (root / blob["relpath"]).write_bytes(b"X" * original_size)
    (source / "text/first.json").write_text('{"first": 2}\n')
    with pytest.raises(SnapshotError, match="checksum mismatch"):
        publish_packed_snapshot(root, "prices", source, loose_file_threshold_bytes=1024,
                                recover_missing_base_objects=True)
    assert original.head_path.read_bytes() == head


def test_full_store_audit_hashes_all_objects_without_deleting(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    published = publish_packed_snapshot(sync_root, "prices", source)

    result = audit_packed_store(sync_root)

    assert result["valid_manifests"] == 1
    assert result["resolved_datasets"] == 1
    assert result["stored_objects"] == published.manifest["archive"]["object_count"] + 1
    assert result["all_stored_object_sha256_valid"] is True
    assert result["deleted"] == 0


def test_group_writable_packed_root_repairs_public_directory_modes(
    tmp_path: Path,
) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    sync_root.mkdir()
    sync_root.chmod(0o2770)
    stale_bucket = sync_root / "objects" / "inventories" / "ff"
    stale_bucket.mkdir(parents=True)
    stale_bucket.chmod(0o2755)

    initialize_packed_layout(sync_root, node_id="node-a")
    resolved = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=4,
    )

    public_directories = [
        path
        for top in ("heads", "manifests", "objects")
        for path in (sync_root / top).rglob("*")
        if path.is_dir()
    ]
    public_directories.extend(
        sync_root / top for top in ("heads", "manifests", "objects")
    )
    assert stale_bucket in public_directories
    assert all(path.stat().st_mode & stat.S_IWGRP for path in public_directories)
    assert all(path.stat().st_mode & stat.S_ISGID for path in public_directories)
    assert resolved.manifest_path.parent.stat().st_mode & stat.S_IWGRP


def test_packed_snapshot_fetch_subtree_is_atomic_and_verified(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    resolved = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=4,
    )

    target = fetch_packed_subtree(
        sync_root, tmp_path / "materialized-subtree", resolved, "text"
    )

    assert target.name == "text"
    assert (target / "first.json").read_bytes() == (
        source / "text" / "first.json"
    ).read_bytes()
    assert (target / "second.csv").read_bytes() == (
        source / "text" / "second.csv"
    ).read_bytes()
    assert not (target / "large-a.bin").exists()
    assert (
        fetch_packed_subtree(
            sync_root, tmp_path / "materialized-subtree", resolved, "text"
        )
        == target
    )


def test_packed_snapshot_fetch_subtree_rejects_missing_directory(
    tmp_path: Path,
) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    resolved = publish_packed_snapshot(sync_root, "prices", source)

    with pytest.raises(SnapshotError, match="subtree is missing"):
        fetch_packed_subtree(
            sync_root, tmp_path / "materialized-subtree", resolved, "missing"
        )


def test_subtree_demand_streams_full_inventory_and_releases_E_on_consumer_exit(tmp_path, monkeypatch):
    import sys
    from stockagent.data_sync import packed_metadata, workspace_volume

    cold, work = tmp_path/'D', tmp_path/'E'
    work.mkdir()
    source = _source_tree(tmp_path)
    (source/'text'/'inside').symlink_to('first.json')
    fixed = publish_packed_snapshot(cold, 'prices', source, node_id='test')
    pin = tmp_path/'research.pin.json'
    write_packed_pin(pin, fixed)
    original_bytes = (source/'text'/'first.json').read_bytes()
    (source/'text'/'first.json').write_text('new daily observation')
    newest = publish_packed_snapshot(cold, 'prices', source, node_id='test')
    assert newest.manifest_sha256 != fixed.manifest_sha256
    monkeypatch.setattr(workspace_volume, 'demand_archive_root', lambda root, create: work if root == cold else None)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    monkeypatch.setattr(packed_snapshots, 'METADATA_MEMORY_ROWS', 2)
    monkeypatch.setattr(packed_snapshots, '_load_inventory', lambda *_: pytest.fail('loaded all rows into a list'))
    original = packed_snapshots._iter_inventory
    visited = []

    def observe(*args):
        for row in original(*args):
            visited.append(row['path'])
            yield row

    monkeypatch.setattr(packed_snapshots, '_iter_inventory', observe)
    result = packed_snapshot_main(['fetch-subtree', '--sync-root', str(cold), '--from-pin', str(pin),
        'prices', 'text', '--run', sys.executable, '-c',
        f'from pathlib import Path; assert Path("inside").read_bytes()=={original_bytes!r}; raise SystemExit(7)'])
    assert result == 7 and not list(work.iterdir())
    assert 'large-a.bin' in visited and 'text/first.json' in visited


def test_subtree_demand_refuses_links_outside_selected_directory_and_cached_mode_drift(tmp_path):
    source = _source_tree(tmp_path)
    cold, hot = tmp_path/'D', tmp_path/'work'
    (source/'text'/'outside').symlink_to('../large-a.bin')
    release = publish_packed_snapshot(cold, 'prices', source, node_id='test')
    with pytest.raises(SnapshotError, match='escapes the snapshot root'):
        fetch_packed_subtree(cold, hot, release, 'text')
    (source/'text'/'outside').unlink()
    release = publish_packed_snapshot(cold, 'prices', source, node_id='test')
    view = fetch_packed_subtree(cold, hot, release, 'text')
    original = view/'first.json'
    original.chmod(original.stat().st_mode ^ stat.S_IXUSR)
    with pytest.raises(SnapshotError, match='file differs'):
        fetch_packed_subtree(cold, hot, release, 'text')


def test_packed_snapshot_excludes_reproducible_subtree(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    cache = source / "text" / "cache"
    cache.mkdir()
    (cache / "derived.npy").write_bytes(b"reproducible-cache")
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")

    resolved = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        excluded_subtrees=["text/cache"],
    )
    target = fetch_packed_snapshot(sync_root, tmp_path / "materialized", resolved)

    assert resolved.manifest["source"]["excluded_subtrees"] == ["text/cache"]
    assert not (target / "text" / "cache").exists()
    assert (target / "text" / "first.json").is_file()
    assert verify_packed_snapshot(sync_root, resolved, materialized_path=target)[
        "materialized_verified"
    ]


def test_packed_snapshot_can_select_only_small_files(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")

    resolved = publish_packed_snapshot(
        sync_root,
        "small-prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=4,
        maximum_file_bytes=1023,
    )
    target = fetch_packed_snapshot(sync_root, tmp_path / "materialized", resolved)

    assert resolved.manifest["source"]["selection"] == {
        "maximum_file_bytes": 1023,
        "symlinks": "included",
    }
    assert resolved.manifest["source"]["files"] == 2
    assert resolved.manifest["source"]["omitted_files_above_maximum"] == 2
    assert all(
        item["kind"] == "pack" for item in resolved.manifest["archive"]["objects"]
    )
    assert (target / "text" / "first.json").is_file()
    assert not (target / "large-a.bin").exists()
    assert not (target / "large-b.bin").exists()
    assert verify_packed_snapshot(sync_root, resolved, materialized_path=target)[
        "materialized_verified"
    ]


def test_explicit_root_files_publish_without_copies_or_unrelated_traversal(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    os.mkfifo(source / "unrelated-fifo")
    cold = tmp_path / "cold"
    names = ["large-a.bin", "large-b.bin"]

    def source_generations():
        return {name: (packed_snapshots._source_stat((source / name).stat()),
                       stat.S_IMODE((source / name).stat().st_mode)) for name in names}

    before = source_generations()
    walk = os.walk

    def no_source_walk(path, *args, **kwargs):
        assert Path(path).resolve() != source.resolve(), "selected publication traversed the whole namespace"
        return walk(path, *args, **kwargs)

    monkeypatch.setattr(os, "walk", no_source_walk)
    resolved = publish_packed_snapshot(cold, "one-forward", source, node_id="node-a",
        loose_file_threshold_bytes=1024, included_root_files=reversed(names),
        metadata={"scope": "two exact regular files only"})
    assert resolved.manifest["source"]["selection"] == {
        "maximum_file_bytes": None, "symlinks": "excluded", "included_root_files": names}
    assert resolved.manifest["source"]["files"] == 2
    assert resolved.manifest["source"]["directories"] == resolved.manifest["source"]["symlinks"] == 0
    assert source_generations() == before  # reading may advance atime, never mutation clocks
    fixed = resolve_packed_snapshot_id(cold, "one-forward", resolved.manifest["snapshot_id"])
    target = fetch_packed_snapshot(cold, tmp_path / "materialized", fixed)
    assert sorted(p.name for p in target.iterdir()) == names
    assert all((target / name).read_bytes() == (source / name).read_bytes() for name in names)
    assert verify_packed_snapshot(cold, fixed, materialized_path=target)["materialized_verified"]


@pytest.mark.parametrize("selection", [
    [], "large-a.bin", b"large-a.bin", {"large-a.bin": True}, 123, False,
    ["large-a.bin", "large-a.bin"], ["."], [".."], [".git"], [""],
    ["/etc/passwd"], ["text/first.json"], ["text/../large-a.bin"], ["./large-a.bin"],
    ["large-a.bin/"], ["text\\first.json"], ["line\nname"], ["nul\0name"], [None],
])
def test_invalid_root_selection_is_refused_before_cold_layout(tmp_path, selection):
    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    with pytest.raises(SnapshotError, match="root file"):
        publish_packed_snapshot(cold, "one-forward", source, node_id="node-a",
                                included_root_files=selection)
    assert not cold.exists()


def test_root_selection_generator_is_bounded_before_cold_layout(tmp_path, monkeypatch):
    source = _source_tree(tmp_path)
    monkeypatch.setattr(packed_snapshots, "MAX_INCLUDED_ROOT_FILES", 2)
    observed = []

    def selections():
        for index in range(1000000):
            observed.append(index)
            yield f"file-{index}"

    with pytest.raises(SnapshotError, match="bound"):
        publish_packed_snapshot(tmp_path / "cold", "one-forward", source,
                                included_root_files=selections())
    assert observed == [0, 1, 2] and not (tmp_path / "cold").exists()


@pytest.mark.parametrize("filters", [{"maximum_file_bytes": 1}, {"excluded_subtrees": ["large-a.bin"]}])
def test_exact_root_selection_cannot_silently_omit_requested_members(tmp_path, filters):
    source = _source_tree(tmp_path)
    with pytest.raises(SnapshotError, match="omission filters"):
        publish_packed_snapshot(tmp_path / "cold", "one-forward", source,
                                included_root_files=["large-a.bin"], **filters)
    assert not (tmp_path / "cold").exists()


@pytest.mark.parametrize("kind", ["directory", "symlink", "fifo", "missing"])
def test_explicit_root_member_must_be_a_present_regular_file(tmp_path, kind):
    source = _source_tree(tmp_path)
    if kind == "directory":
        name = "text"
    elif kind == "symlink":
        name = "current"
    elif kind == "fifo":
        name = "fifo"
        os.mkfifo(source / name)
    else:
        name = "absent"
    with pytest.raises((SnapshotError, FileNotFoundError)):
        publish_packed_snapshot(tmp_path / "cold", "one-forward", source, node_id="node-a",
                                included_root_files=[name])
    assert not list((tmp_path / "cold" / "heads").rglob("*.json"))


def test_selection_does_not_reuse_a_full_tree_or_different_provenance_head(tmp_path):
    source, cold = tmp_path / "source", tmp_path / "cold"
    source.mkdir()
    (source / "result.forward").write_bytes(b"exact original bytes")
    full = publish_packed_snapshot(cold, "one-forward", source, node_id="node-a")
    selected = publish_packed_snapshot(cold, "one-forward", source,
        included_root_files=["result.forward"], metadata={"commit": "accepted-v1"})
    assert full.manifest["snapshot_id"] != selected.manifest["snapshot_id"]
    same = publish_packed_snapshot(cold, "one-forward", source,
        included_root_files=["result.forward"], metadata={"commit": "accepted-v1"})
    assert same.manifest_sha256 == selected.manifest_sha256
    revised = publish_packed_snapshot(cold, "one-forward", source,
        included_root_files=["result.forward"], metadata={"commit": "accepted-v2"})
    assert revised.manifest["snapshot_id"] != selected.manifest["snapshot_id"]
    restored_full = publish_packed_snapshot(cold, "one-forward", source)
    assert "included_root_files" not in restored_full.manifest["source"]["selection"]
    # A fixed release never silently follows a newer head.
    fixed = resolve_packed_snapshot_id(cold, "one-forward", selected.manifest["snapshot_id"])
    assert fixed.manifest_sha256 == selected.manifest_sha256


def test_unrelated_writer_does_not_invalidate_an_explicit_file_release(tmp_path):
    source = _source_tree(tmp_path)
    calls = 0

    def unrelated_writer():
        nonlocal calls
        calls += 1
        (source / f"unrelated-{calls}").write_bytes(b"different completed key")

    resolved = publish_packed_snapshot(tmp_path / "cold", "one-forward", source,
        node_id="node-a", included_root_files=["large-a.bin"], source_guard=unrelated_writer)
    assert calls == 3 and resolved.manifest["source"]["files"] == 1
    assert resolved.manifest["source"]["logical_bytes"] == (source / "large-a.bin").stat().st_size


def test_selected_file_mutation_retains_existing_head(tmp_path, monkeypatch):
    source, cold = _source_tree(tmp_path), tmp_path / "cold"
    first = publish_packed_snapshot(cold, "one-forward", source, node_id="node-a",
                                   loose_file_threshold_bytes=1, included_root_files=["large-a.bin"])
    head_before = first.head_path.read_bytes()
    (source / "large-a.bin").write_bytes(b"changed bytes before new publication")
    original = packed_snapshots._copy_and_hash

    def mutate_after_copy(path, target):
        digest = original(path, target)
        path.write_bytes(b"racing changed bytes after copy")
        return digest

    monkeypatch.setattr(packed_snapshots, "_copy_and_hash", mutate_after_copy)
    with pytest.raises(SnapshotError, match="source file changed"):
        publish_packed_snapshot(cold, "one-forward", source,
                                loose_file_threshold_bytes=1, included_root_files=["large-a.bin"])
    assert first.head_path.read_bytes() == head_before


def test_replaced_selected_source_directory_cannot_commit_a_head(tmp_path, monkeypatch):
    import shutil

    source, cold = _source_tree(tmp_path), tmp_path / "cold"
    first = publish_packed_snapshot(cold, "one-forward", source, node_id="node-a",
                                   included_root_files=["large-a.bin"])
    before = first.head_path.read_bytes()
    original = packed_snapshots._collect_entries
    calls = 0

    def replace_after_first_census(path, **options):
        nonlocal calls
        result = original(path, **options)
        calls += 1
        if calls == 1:
            path.rename(tmp_path / "original-source")
            shutil.copytree(tmp_path / "original-source", path, symlinks=True)
        return result

    monkeypatch.setattr(packed_snapshots, "_collect_entries", replace_after_first_census)
    with pytest.raises(SnapshotError, match="source directory was replaced"):
        publish_packed_snapshot(cold, "one-forward", source, included_root_files=["large-a.bin"])
    assert first.head_path.read_bytes() == before and (tmp_path / "original-source").is_dir()


@pytest.mark.parametrize("change", ["missing", "extra", "nested", "duplicate", "null", "directory", "symlink-policy", "filter"])
def test_selected_inventory_cannot_claim_a_different_scope(tmp_path, change):
    import copy

    source, cold = _source_tree(tmp_path), tmp_path / "cold"
    resolved = publish_packed_snapshot(cold, "one-forward", source, node_id="node-a",
                                      included_root_files=["large-a.bin", "large-b.bin"])
    manifest = copy.deepcopy(resolved.manifest)
    selection = manifest["source"]["selection"]
    entries = packed_snapshots._load_inventory(cold, manifest)
    if change == "missing": selection["included_root_files"].pop()
    elif change == "extra": selection["included_root_files"].append("unrelated")
    elif change == "nested": selection["included_root_files"][0] = "nested/file"
    elif change == "duplicate": selection["included_root_files"][1] = "large-a.bin"
    elif change == "null": selection["included_root_files"] = None
    elif change == "directory": entries[0]["kind"] = "directory"
    elif change == "symlink-policy": selection["symlinks"] = "included"
    else: selection["maximum_file_bytes"] = 5
    with pytest.raises(SnapshotError):
        packed_snapshots._validate_inventory(manifest, entries)


def test_unchanged_publish_is_a_semantic_noop(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    first = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=4,
    )
    second = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=4,
    )

    assert second.manifest["snapshot_id"] == first.manifest["snapshot_id"]
    assert second.manifest_sha256 == first.manifest_sha256
    assert second.head_path == first.head_path
    assert len(list((sync_root / "manifests" / "prices").glob("*.json"))) == 1


def test_source_guard_vetoes_semantic_noop_without_changing_existing_head(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    first = publish_packed_snapshot(sync_root, "prices", source, pack_buckets=2)
    head_before = first.head_path.read_bytes()
    calls = 0

    def guard() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise SnapshotError("producer proof changed")

    with pytest.raises(SnapshotError, match="producer proof changed"):
        publish_packed_snapshot(sync_root, "prices", source, pack_buckets=2, source_guard=guard)
    assert calls == 2
    assert first.head_path.read_bytes() == head_before
    assert len(list((sync_root / "manifests/prices").glob("*.json"))) == 1


@pytest.mark.parametrize("defer", [False, True])
def test_transport_notification_releases_global_publish_locks_even_for_noop(tmp_path, monkeypatch, defer):
    import fcntl
    from stockagent.data_sync import syncthing_scan

    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="node-a")
    observed = []

    def notify(sync_root, dataset, **kwargs):
        assert (sync_root / "heads" / dataset / "node-a.json").is_file()
        for name in ("publish-retention-global.lock", "publish-prices.lock"):
            with (sync_root / ".local-state/locks" / name).open("a+b") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        observed.append(kwargs)
        return True

    monkeypatch.setattr(syncthing_scan, "queue_after_publish" if defer else "scan_after_publish", notify)
    if defer:
        monkeypatch.setattr(syncthing_scan, "scan_after_publish", lambda *_a, **_k: pytest.fail("deferred commit cannot do network scan"))
    first = publish_packed_snapshot(cold, "prices", source, defer_scan=defer)
    second = publish_packed_snapshot(cold, "prices", source, defer_scan=defer)
    assert first.manifest["snapshot_id"] == second.manifest["snapshot_id"]
    assert len(observed) == 2
    assert observed[0]["new_object_paths"]
    assert observed[0]["new_manifest_paths"] == (first.manifest_path.relative_to(cold).as_posix(),)


def test_independent_publishers_share_retention_but_same_dataset_stays_exclusive(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import fcntl
    import threading
    from stockagent.data_sync import packed_snapshots as packed

    cold, source = tmp_path / 'cold', _source_tree(tmp_path)
    initialize_packed_layout(cold, node_id='node-a')
    entered, release = threading.Event(), threading.Event()
    original = packed._write_pack
    def pause_first(root, entries, temporary, **options):
        if threading.current_thread().name.startswith('paused-publisher'):
            entered.set()
            assert release.wait(15)
        return original(root, entries, temporary, **options)
    monkeypatch.setattr(packed, '_write_pack', pause_first)
    with ThreadPoolExecutor(1, thread_name_prefix='paused-publisher') as executor:
        future = executor.submit(publish_packed_snapshot, cold, 'first', source)
        try:
            assert entered.wait(10)
            with (cold / '.local-state/locks/publish-retention-global.lock').open('a+b') as owner:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(packed.PackedPublicationBusy):
                publish_packed_snapshot(cold, 'first', source, publication_lock_nonblocking=True)
            second = publish_packed_snapshot(cold, 'second', source, publication_lock_nonblocking=True)
        finally:
            release.set()
        first = future.result(timeout=15)
    assert first.manifest['dataset'] == 'first' and second.manifest['dataset'] == 'second'
    verify_packed_snapshot(cold, first)
    verify_packed_snapshot(cold, second)


def test_blocking_publisher_waits_for_its_dataset_without_holding_shared_retention(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    p = packed_snapshots
    retention, dataset = tmp_path/'retention', tmp_path/'dataset'
    lock = p._try_publication_lock
    waiting = Event()
    def observed(path, *, shared=False, blocking=False):
        if blocking and path == dataset:
            waiting.set()
        return lock(path, shared=shared, blocking=blocking)
    monkeypatch.setattr(p, '_try_publication_lock', observed)
    def publish():
        with p._source_publication_boundary(retention, dataset, nonblocking=False):
            return 'published'
    with ThreadPoolExecutor(max_workers=1) as pool:
        with lock(dataset):
            task = pool.submit(publish)
            assert waiting.wait(3)
            with lock(retention):
                assert not task.done()
        assert task.result(timeout=3)=='published'


@pytest.mark.parametrize('busy_owner', ['retention', 'dataset'])
def test_prepared_publication_wait_releases_partial_locks(tmp_path, monkeypatch, busy_owner):
    from contextlib import ExitStack

    packed = packed_snapshots
    retention, dataset = (tmp_path/name for name in ('retention', 'dataset'))
    blocked = retention if busy_owner == 'retention' else dataset
    events = []
    monkeypatch.setattr(packed.time, 'sleep', lambda _: None)
    with ExitStack() as existing:
        existing.enter_context(packed._try_publication_lock(blocked))

        def waiting():
            assert events == ['yield']
            existing.close()
            # A failed dataset acquisition must have released the partial
            # retention lease before a competing transaction can finish.
            with packed._try_publication_lock(retention):
                events.append('wait')

        with packed._source_publication_boundary(retention, dataset, nonblocking=True,
                waiting=waiting, yield_turn=lambda: events.append('yield')):
            events.append('publish')
            with pytest.raises(packed.PackedPublicationBusy), packed._try_publication_lock(dataset):
                pytest.fail('same dataset write slot was not held')
    assert events == ['yield', 'wait', 'publish']


@pytest.mark.parametrize('batched', [False, True])
def test_racing_cas_install_never_replaces_the_winners_inode(tmp_path, monkeypatch, batched):
    import hashlib
    import os
    from stockagent.data_sync import packed_snapshots as packed
    cold = tmp_path / 'cold'
    initialize_packed_layout(cold, node_id='node-a')
    temporary = cold / '.local-state/staging/ours'
    temporary.write_bytes(b'exact source')
    destination = cold / 'objects/blobs/aa/winner'
    destination.parent.mkdir()
    winner = cold / '.local-state/staging/theirs'
    winner.write_bytes(temporary.read_bytes())
    native, observed, flushed = os.link, [], []
    def competing_link(source, target, **options):
        native(winner, target)
        observed.append(target.stat().st_ino)
        return native(source, target, **options)
    monkeypatch.setattr(packed.os, 'link', competing_link)
    monkeypatch.setattr(packed, '_fsync_directory', flushed.append)
    pending = set() if batched else None
    assert packed._install_immutable_object(cold, temporary, destination,
        expected_sha256=hashlib.sha256(b'exact source').hexdigest(),
        pending_directories=pending) is True
    assert destination.stat().st_ino == observed[0] and not temporary.exists()
    if batched:
        assert destination.parent in pending and cold in pending and not flushed
    else:
        assert flushed == [destination.parent]


@pytest.mark.parametrize('batched', [False, True])
def test_reused_cas_installer_durability_does_not_depend_on_its_peers(tmp_path, monkeypatch, batched):
    cold = tmp_path / 'cold'
    initialize_packed_layout(cold, node_id='node-a')
    temporary = cold / '.local-state/staging/ours'
    temporary.write_bytes(b'exact source')
    destination = cold / 'objects/blobs/aa/winner'
    destination.parent.mkdir()
    destination.write_bytes(temporary.read_bytes())
    inode = destination.stat().st_ino
    flushed = []
    monkeypatch.setattr(packed_snapshots, '_fsync_directory', flushed.append)
    pending = set() if batched else None
    assert packed_snapshots._install_immutable_object(cold, temporary, destination,
        expected_sha256=packed_snapshots.sha256_file(destination),
        pending_directories=pending) is True
    assert destination.stat().st_ino == inode and not temporary.exists()
    if batched:
        assert destination.parent in pending and cold in pending and not flushed
    else:
        assert flushed == [destination.parent]


def test_bucket_completes_after_all_its_bounded_packs(tmp_path, monkeypatch):
    import itertools
    source = tmp_path / 'source'
    source.mkdir()
    for name in ('one', 'two', 'three'):
        (source / name).write_bytes(('original-' + name).encode())
    monkeypatch.setattr(packed_snapshots, 'MAX_PACK_MEMBERS', 1)
    # Make each progress callback observable without wall-clock sleeps. This
    # changes reporting cadence only; source clocks and byte hashes stay real.
    ticks = itertools.count(step=10)
    monkeypatch.setattr(packed_snapshots.time, 'monotonic', lambda: next(ticks))
    observed = []
    cold = tmp_path / 'cold'
    result = publish_packed_snapshot(cold, 'fixture', source, pack_buckets=1,
        loose_file_threshold_bytes=1024, progress=observed.append)
    packing = [row for row in observed if row['stage'] == 'packing_changed_small_files']
    assert len([row for row in packing if row['files_completed'] < 3]) >= 3
    assert all(row['phase_completed_items'] == 0 for row in packing if row['files_completed'] < 3)
    assert packing[-1]['phase_completed_items'] == packing[-1]['phase_total_items'] == 1
    assert packing[-1]['files_completed'] == 3
    work = [row['small_pack_work'] for row in packing]
    assert [v['completed_items'] for v in work] == sorted(v['completed_items'] for v in work)
    assert work[0]['completed_items'] == 0 and work[-1]['completed_items'] == work[-1]['total_items'] == 3
    assert work[-1]['completed_bytes'] == work[-1]['total_bytes'] > 0
    verify_packed_snapshot(cold, result)


@pytest.mark.parametrize('outcome', ['valid', 'corrupt', 'missing_member', 'guard_failed'])
def test_native_reused_cas_hash_keeps_complete_checksum_and_original_bytes(tmp_path, monkeypatch, outcome):
    from stockagent.data_sync import windows_cold_io
    cold = tmp_path / 'cold'
    initialize_packed_layout(cold, node_id='fixture')
    temporary = cold / '.local-state/staging/ours'
    temporary.write_bytes(b'preserved exact source')
    destination = cold / 'objects/blobs/aa/winner'
    destination.parent.mkdir()
    destination.write_bytes(temporary.read_bytes())
    expected = packed_snapshots.sha256_file(destination)
    inode = destination.stat().st_ino
    calls = []
    monkeypatch.setattr(packed_snapshots, '_NATIVE_IMMUTABLE_ROOTS', {cold})
    monkeypatch.setattr(packed_snapshots, 'MIN_NATIVE_IMMUTABLE_HASH_BYTES', 1)
    def guard(root):
        calls.append(('guard', root))
        if outcome == 'guard_failed':
            raise SnapshotError('changed native authority')
    def full_hash(paths):
        calls.append(('hash', paths))
        return {} if outcome == 'missing_member' else {
            destination: '0' * 64 if outcome == 'corrupt' else packed_snapshots.sha256_file(destination)}
    monkeypatch.setattr(packed_snapshots, '_check_native_pack_read_authority', guard)
    monkeypatch.setattr(windows_cold_io, 'hash_many', full_hash)
    if outcome == 'valid':
        assert packed_snapshots._install_immutable_object(cold, temporary, destination,
            expected_sha256=expected) is True
        assert not temporary.exists()
    else:
        with pytest.raises(SnapshotError):
            packed_snapshots._install_immutable_object(cold, temporary, destination,
                expected_sha256=expected)
        assert temporary.read_bytes() == b'preserved exact source'
    assert destination.stat().st_ino == inode
    assert destination.read_bytes() == b'preserved exact source'
    assert calls[0] == ('guard', cold)
    if outcome != 'guard_failed':
        assert calls[1] == ('hash', [destination])


def test_small_and_portable_cas_hash_does_not_start_native_IO(tmp_path, monkeypatch):
    from stockagent.data_sync import windows_cold_io
    cold = tmp_path / 'cold'
    destination = cold / 'objects/blob'
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b'exact small bytes')
    def reject_native(*args, **kwargs):
        raise AssertionError('portable/small CAS object started native I/O')
    monkeypatch.setattr(windows_cold_io, 'hash_many', reject_native)
    monkeypatch.setattr(packed_snapshots, '_NATIVE_IMMUTABLE_ROOTS', {cold})
    expected = packed_snapshots.sha256_file(destination)
    assert packed_snapshots._installed_object_sha256(cold, destination) == expected
    monkeypatch.setattr(packed_snapshots, 'MIN_NATIVE_IMMUTABLE_HASH_BYTES', 1)
    assert packed_snapshots._installed_object_sha256(tmp_path, destination) == expected


@pytest.mark.parametrize('rules', ['finmind_parquet_promote_v1', False, [None], [{}], ['unknown']])
def test_private_staging_rules_fail_closed_before_source_publication(tmp_path, rules):
    source = _source_tree(tmp_path)
    cold = tmp_path / 'cold'
    with pytest.raises(SnapshotError, match='staging rules'):
        publish_packed_snapshot(cold, 'first', source, private_staging_file_rules=rules)
    assert not cold.exists()


def test_e_workspace_stages_public_and_private_d_builds_fail_closed(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_volume
    enrollment = tmp_path / 'enrollment.json'
    enrollment.touch()
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(workspace_volume, 'admit', lambda *_: {})
    monkeypatch.setattr(workspace_volume, 'path', lambda *_a, **_k: tmp_path / 'e-build')
    primary = Path('/srv/stockagent-packed')
    assert packed_snapshots._publication_staging_root(primary) == tmp_path / 'e-build/packed'
    assert packed_snapshots._publication_staging_root(primary / '.local-state/private-history') == tmp_path / 'e-build/private-packed'
    assert packed_snapshots._publication_staging_root(tmp_path / 'other') == tmp_path / 'other/.local-state/staging'
    def reject(*_args, **_kwargs):
        raise SnapshotError('enrolled E is unavailable')
    monkeypatch.setattr(workspace_volume, 'admit', reject)
    with pytest.raises(SnapshotError, match='E is unavailable'):
        packed_snapshots._publication_staging_root(primary)


def test_low_E_headroom_can_only_resolve_an_existing_approved_staging_directory(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_volume

    enrollment = tmp_path / 'enrollment.json'
    enrollment.touch()
    build = tmp_path / 'build'
    build.mkdir()
    private = build / 'private-packed'
    private.mkdir()
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    def reject(_growth):
        raise workspace_volume.WorkspaceHeadroom(physical=20, guest=1, minimum=10, guest_minimum=10, growth=0)
    def existing(kind, *, create=False):
        assert kind == 'build' and not create
        return build
    monkeypatch.setattr(workspace_volume, 'admit', reject)
    monkeypatch.setattr(workspace_volume, 'path', existing)
    authority = Path('/srv/stockagent-packed/.local-state/private-history')
    with pytest.raises(workspace_volume.WorkspaceHeadroom):
        packed_snapshots._publication_staging_root(authority)
    assert packed_snapshots._publication_staging_root(authority, allow_existing=True) == private
    private.rmdir()
    private.symlink_to(build, target_is_directory=True)
    with pytest.raises(SnapshotError, match='staging directory is unavailable'):
        packed_snapshots._publication_staging_root(authority, allow_existing=True)


def test_large_blob_uses_linux_io_for_e_staging_and_native_only_for_d(monkeypatch):
    calls = []
    monkeypatch.setattr(packed_snapshots, '_copy_and_hash', lambda *_: calls.append('linux') or 'sha')
    monkeypatch.setattr(packed_snapshots, '_native_copy_and_hash', lambda *_: calls.append('native') or 'sha')
    source = Path('/source')
    size = 512 * 1024**2
    packed_snapshots._copy_publication_blob(source, Path('/srv/stockagent-workspace/build/packed/blob'),
                                            size=size, native_d=True)
    packed_snapshots._copy_publication_blob(source, Path('/srv/stockagent-packed/.local-state/staging/blob'),
                                            size=size, native_d=True)
    assert calls == ['linux', 'native']


def test_cross_volume_build_reconstructs_original_bytes(tmp_path, monkeypatch):
    import tempfile
    if not Path('/dev/shm').is_dir() or Path('/dev/shm').stat().st_dev == tmp_path.stat().st_dev:
        pytest.skip('requires separate temporary filesystems')
    source = tmp_path / 'source'
    source.mkdir()
    (source / 'original.txt').write_bytes(b'original values and source bytes' * 1024)
    cold = tmp_path / 'cold'
    with tempfile.TemporaryDirectory(dir='/dev/shm', prefix='stockagent-pack-test-') as workspace:
        monkeypatch.setattr(packed_snapshots, '_publication_staging_root', lambda *_: Path(workspace) / 'build')
        selected = publish_packed_snapshot(cold, 'original', source, node_id='test', pack_buckets=1)
        restored = fetch_packed_snapshot(cold, tmp_path / 'restore', selected)
        assert (restored / 'original.txt').read_bytes() == (source / 'original.txt').read_bytes()


@pytest.mark.parametrize('source_races', [False, True])
def test_ssd_source_blob_is_its_own_landing_and_survives_failed_cold_copy(tmp_path, monkeypatch, source_races):
    import tempfile
    if not Path('/dev/shm').is_dir() or Path('/dev/shm').stat().st_dev == tmp_path.stat().st_dev:
        pytest.skip('requires separate temporary filesystems')
    cold = tmp_path/'cold'
    with tempfile.TemporaryDirectory(dir='/dev/shm') as directory:
        workspace = Path(directory)
        source = workspace/'source'
        source.mkdir()
        original = source/'new.parquet'
        data = b'finite service increment' * 4096
        original.write_bytes(data)
        monkeypatch.setattr(packed_snapshots, '_publication_staging_root', lambda *_: workspace/'build')
        monkeypatch.setattr(packed_snapshots, '_copy_publication_blob',
                            lambda *_a, **_k: pytest.fail('duplicate SSD blob staging'))
        install = packed_snapshots._install_immutable_object
        def fail(cold, candidate, target, **kwargs):
            if target.suffix == '.blob':
                assert candidate == original and kwargs['retain_source'] is True
                if source_races:
                    result = install(cold, candidate, target, **kwargs)
                    original.write_bytes(data + b'late source revision')
                    return result
                raise OSError('cold write interrupted')
            return install(cold, candidate, target, **kwargs)
        monkeypatch.setattr(packed_snapshots, '_install_immutable_object', fail)
        options = dict(node_id='test', pack_buckets=1, loose_file_threshold_bytes=32)
        error = SnapshotError if source_races else OSError
        with pytest.raises(error, match='changed' if source_races else 'cold write interrupted'):
            publish_packed_snapshot(cold, 'service', source, **options)
        expected = data + b'late source revision' if source_races else data
        assert original.read_bytes() == expected and not list((cold/'heads/service').glob('*.json'))
        monkeypatch.setattr(packed_snapshots, '_install_immutable_object', install)
        release = publish_packed_snapshot(cold, 'service', source, **options)
        restored = fetch_packed_snapshot(cold, tmp_path/'restore', release)
        assert original.read_bytes() == (restored/'new.parquet').read_bytes() == expected
        assert publish_packed_snapshot(cold, 'service', source, **options).manifest_sha256 == release.manifest_sha256


def test_small_inventory_validates_before_yielding_without_preliminary_disk_pass(tmp_path, monkeypatch):
    source = tmp_path/'source'
    source.mkdir()
    (source/'part').write_text('accepted bytes')
    cold = tmp_path/'cold'
    release = publish_packed_snapshot(cold, 'service', source, node_id='test')
    item = release.manifest['archive']['inventory']
    path = cold/item['relpath']
    monkeypatch.setattr(packed_snapshots, 'sha256_file', lambda *_: pytest.fail('second disk pass'))
    assert next(packed_snapshots._iter_inventory(cold, release.manifest))['path'] == 'part'
    body = bytearray(path.read_bytes())
    body[-1] ^= 1
    path.write_bytes(body)
    with pytest.raises(SnapshotError, match='inventory checksum mismatch'):
        next(packed_snapshots._iter_inventory(cold, release.manifest))


def test_c_source_retains_one_verified_ssd_seal_between_failed_d_installs(tmp_path, monkeypatch):
    import tempfile
    if not Path('/dev/shm').is_dir() or Path('/dev/shm').stat().st_dev == tmp_path.stat().st_dev:
        pytest.skip('requires separate temporary filesystems')
    source = tmp_path/'source'
    source.mkdir()
    data = b'closed original service facts' * 2048
    original = source/'history'
    original.write_bytes(data)
    with tempfile.TemporaryDirectory(dir='/dev/shm') as directory:
        staging = Path(directory)/'build'
        monkeypatch.setattr(packed_snapshots, '_publication_staging_root', lambda *_: staging)
        cold = tmp_path/'D'
        install = packed_snapshots._install_immutable_object
        def no_room(sync_root, candidate, target, **options):
            if target.suffix == '.blob':
                assert candidate.parent == staging and candidate.name.endswith('.sealed-blob')
                raise OSError('D capacity wait')
            return install(sync_root, candidate, target, **options)
        monkeypatch.setattr(packed_snapshots, '_install_immutable_object', no_room)
        def attempt():
            return publish_packed_snapshot(cold, 'service', source, node_id='test', loose_file_threshold_bytes=16)
        with pytest.raises(OSError, match='D capacity wait'):
            attempt()
        seal, = staging.glob('*.sealed-blob')
        assert seal.read_bytes() == data and not list(staging.glob('*.partial'))
        monkeypatch.setattr(packed_snapshots, '_copy_publication_blob', lambda *_a, **_k: pytest.fail('duplicate landing'))
        with pytest.raises(OSError, match='D capacity wait'):
            attempt()
        monkeypatch.setattr(packed_snapshots, '_install_immutable_object', install)
        release = attempt()
        assert original.read_bytes() == (fetch_packed_snapshot(cold,tmp_path/'restore',release)/'history').read_bytes()
        assert not seal.exists()


def test_daily_source_delta_reports_changed_member_sizes_and_avoids_recounting_the_base(tmp_path):
    src, cold = tmp_path/'source', tmp_path/'cold'
    src.mkdir()
    (src/'fixed').write_text('large stable history'*200)
    (src/'tail').write_text('old')
    opts = dict(node_id='test', pack_buckets=1)
    base = publish_packed_snapshot(cold, 'feed', src, **opts)
    assert 'daily_source_delta' not in base.manifest['archive']
    (src/'tail').write_bytes(b'revision')
    (src/'added').write_bytes(b'new')
    refreshed = publish_packed_snapshot(cold,'feed',src, **opts, require_previous_files_present=True,
        expected_incremental_base=(base.manifest['snapshot_id'],base.manifest_sha256))
    assert refreshed.manifest['archive']['daily_source_delta'] == {
        'contract':'stockagent.published_working_delta.v1', 'changed_file_logical_bytes':11,
        'base_manifest_sha256':base.manifest_sha256}
    same = publish_packed_snapshot(cold,'feed',src, **opts, require_previous_files_present=True,
        expected_incremental_base=(refreshed.manifest['snapshot_id'],refreshed.manifest_sha256))
    assert same.manifest_sha256 == refreshed.manifest_sha256


def test_known_private_staging_rules_cannot_change_shared_publication_scope(tmp_path):
    source = _source_tree(tmp_path)
    cold = tmp_path / 'cold'
    with pytest.raises(SnapshotError, match='private observation cohort'):
        publish_packed_snapshot(cold, 'first', source,
                               private_staging_file_rules=['finmind_parquet_promote_v1'])
    assert not cold.exists()


@pytest.mark.parametrize('name,expected', [
    ('.openbb_l1.duckdb.1234.tmp', True),
    ('_state/.l1_compaction_latest.json.1234.tmp', True),
    ('catalog/.l1_compaction_status.parquet.1234.tmp', True),
    ('raw/.openbb_l1.duckdb.1234.tmp', False),
    ('.observation.parquet.1234.tmp', False),
    ('_state/.observation.parquet.1234.tmp', False),
    ('catalog/notes.tmp', False),
])
def test_openbb_uncommitted_sibling_rule_is_explicit_and_not_a_generic_tmp_filter(name, expected):
    assert packed_snapshots._is_private_writer_staging(name, ('openbb_l1_atomic_sibling_v1',)) is expected
    assert not packed_snapshots._is_private_writer_staging(name, ())


@pytest.mark.parametrize('name,expected', [
    ('logs/supervisor.log.1.tmp', True),
    ('catalog/.provider_eta.parquet.1234.tmp', True),
    ('catalog/.category_eta.parquet.1234.tmp', True),
    ('catalog/.provider_endpoint_eta.parquet.1234.tmp', True),
    ('catalog/.coverage.parquet.1234.tmp', True),
    ('catalog/.compaction_summary.parquet.1234.tmp', True),
    ('_state/archive_end_date.txt.tmp.1234', True),
    ('raw/logs/supervisor.log.1.tmp', False),
    ('logs/supervisor.log', False),
    ('logs/supervisor.log.1', False),
    ('logs/other.log.1.tmp', False),
    ('raw/.provider_eta.parquet.1234.tmp', False),
    ('catalog/.unreviewed.parquet.1234.tmp', False),
    ('catalog/.provider_eta.parquet.x.tmp', False),
    ('raw/archive_end_date.txt.tmp.1234', False),
    ('_state/archive_end_date.txt.tmp.x', False),
    ('_state/archive_end_date.txt', False),
])
def test_openbb_operational_staging_rule_is_explicit_and_keeps_final_logs(name, expected):
    assert packed_snapshots._is_private_writer_staging(name, ('openbb_operational_atomic_sibling_v1',)) is expected
    assert not packed_snapshots._is_private_writer_staging(name, ())


@pytest.mark.parametrize('name,expected', [
    ('datasets/.finlab-2c3a7_3z.parquet.tmp', True),
    ('intraday/objects/.finlab-intraday-abcdefgh.parquet.tmp', True),
    ('intraday/objects/.finlab-unit-abcdefgh.parquet.tmp', True),
    ('intraday/objects/.finlab-derived-abcdefgh.parquet.tmp', True),
    ('.finlab-abcdefgh.json.tmp', True),
    ('runs/.finlab-abcdefgh.json.tmp', True),
    ('catalog/.finlab-abcdefgh.json.tmp', True),
    ('attempts/.finlab-abcdefgh.json.tmp', True),
    ('receipts/.finlab-abcdefgh.json.tmp', True),
    ('versions/symbol/.finlab-abcdefgh.json.tmp', True),
    ('intraday/.finlab-abcdefgh.json.tmp', True),
    ('intraday/batch_receipts/.finlab-abcdefgh.json.tmp', True),
    ('intraday/receipts/symbol/.finlab-abcdefgh.json.tmp', True),
    ('intraday/attempts/symbol/.finlab-abcdefgh.json.tmp', True),
    ('intraday/versions/symbol/2026-10-22/.finlab-abcdefgh.json.tmp', True),
    ('intraday/derived_minute/receipts/symbol/.finlab-abcdefgh.json.tmp', True),
    ('intraday/derived_minute/versions/symbol/2026-10-22/.finlab-abcdefgh.json.tmp', True),
    ('raw/tmpabcdefgh.feather.tmp', True),
    ('empty_evidence/tmpabcdefgh.tmp', True),
    ('raw_receipts/.raw-abcdefgh', True),
    ('empty_evidence/.raw-abcdefgh', True),
    ('datasets/final.parquet', False),
    ('intraday/objects/symbol-day-sha.parquet', False),
    ('receipts/final.json', False),
    ('raw/final.feather', False),
    ('raw_receipts/final.json', False),
    ('datasets/.finlab-too-short.parquet.tmp', False),
    ('datasets/.finlab-ABCDEFGH.parquet.tmp', False),
    ('raw/.finlab-abcdefgh.parquet.tmp', False),
    ('datasets/.finlab-intraday-abcdefgh.parquet.tmp', False),
    ('foreign/datasets/.finlab-abcdefgh.parquet.tmp', False),
    ('raw/.finlab-abcdefgh.json.tmp', False),
    ('intraday/raw/.finlab-abcdefgh.json.tmp', False),
    ('raw/.raw-abcdefgh', False),
    ('raw_receipts/tmpabcdefgh.feather.tmp', False),
    ('raw/arbitrary.feather.tmp', False),
    ('empty_evidence/arbitrary.tmp', False),
])
def test_finlab_staging_rule_matches_only_reviewed_directories_names_and_tempfile_tokens(name, expected):
    assert packed_snapshots._is_private_writer_staging(name, ('finlab_atomic_sibling_v1',)) is expected


@pytest.mark.parametrize('name,expected', [
    ('normalized/' + 'a' * 24 + '.parquet.tmp', True),
    ('normalized/builds/' + 'b' * 24 + '/part-2026.parquet.tmp', True),
    ('normalized/' + 'a' * 24 + '.parquet', False),
    ('normalized/builds/' + 'b' * 24 + '/part-2026.parquet', False),
    ('normalized/unknown.parquet.tmp', False),
    ('raw/' + 'a' * 24 + '.parquet.tmp', False),
    ('normalized/builds/not-a-token/part-2026.parquet.tmp', False),
    ('normalized/builds/' + 'b' * 24 + '/part-future.parquet.tmp', False),
])
def test_finlab_research_staging_matches_only_original_overlay_siblings(name, expected):
    assert packed_snapshots._is_private_writer_staging(name, ('finlab_research_atomic_sibling_v1',)) is expected
    assert not packed_snapshots._is_private_writer_staging(name, ())


def test_frozen_observation_cannot_silently_disappear_before_census(tmp_path):
    source = tmp_path / 'source'
    source.mkdir()
    frozen = tmp_path / 'frozen'
    frozen.write_bytes(b'original observation')
    with pytest.raises(SnapshotError, match='frozen observation paths disappeared'):
        packed_snapshots._collect_entries(source, file_overrides={'missing.parquet': frozen})


def test_queue_failure_after_head_commit_is_not_an_unpublished_release(tmp_path, monkeypatch):
    from stockagent.data_sync import syncthing_scan

    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="node-a")
    monkeypatch.setattr(syncthing_scan, "queue_after_publish", lambda *_a, **_k: (_ for _ in ()).throw(SnapshotError("queue fsync failed")))
    with pytest.raises(SnapshotError, match="queue fsync failed"):
        publish_packed_snapshot(cold, "prices", source, defer_scan=True)
    assert (cold / "heads/prices/node-a.json").is_file()


def test_deferred_scan_cannot_claim_queue_when_d_primary_disappears(tmp_path, monkeypatch):
    from stockagent.data_sync import syncthing_scan

    source = _source_tree(tmp_path)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="node-a")
    monkeypatch.setattr(syncthing_scan, "queue_after_publish", lambda *_a, **_k: False)
    with pytest.raises(SnapshotError, match="durable scan intent was not queued"):
        publish_packed_snapshot(cold, "prices", source, defer_scan=True)
    assert (cold / "heads/prices/node-a.json").is_file()


def test_tiny_unchanged_member_releases_large_zip_from_new_head_and_both_versions_restore(tmp_path):
    import random
    source, cold = tmp_path/'source', tmp_path/'cold'
    source.mkdir()
    payload = random.Random(104).randbytes(9*1024**2)
    (source/'backup-intent.json').write_bytes(b'fixed small receipt')
    (source/'observation').write_bytes(payload)
    opts = dict(node_id='test', pack_layout='source-dataset-v1', pack_target_bytes=0,
                loose_file_threshold_bytes=32*1024**2, compression_level=1)
    old = publish_packed_snapshot(cold, 'test-feed', source, **opts)
    assert publish_packed_snapshot(cold, 'test-feed', source, **opts).manifest_sha256 == old.manifest_sha256
    (source/'observation').write_bytes(b'corrected source content')
    new = publish_packed_snapshot(cold, 'test-feed', source, **opts)
    assert new.manifest['archive']['unchanged_files_repacked'] == new.manifest['archive']['changed_files'] == 1
    assert sum(o['bytes'] for o in new.manifest['archive']['objects']) < 1024
    for version, data in [(old, payload), (new, b'corrected source content')]:
        restored = fetch_packed_snapshot(cold,tmp_path/'restored',version)
        assert (restored/'observation').read_bytes() == data
        assert (restored/'backup-intent.json').read_bytes() == b'fixed small receipt'


def test_whole_blob_appends_reuse_verified_prefix_coalesce_tail_and_reject_rewritten_prefix(tmp_path):
    src, cold = tmp_path/'source', tmp_path/'cold'
    src.mkdir()
    path = src/'series'
    base = b'a'*(2*1024**2)
    versions = []
    opts = dict(node_id='test', pack_layout='source-dataset-v1', pack_target_bytes=0,
                loose_file_threshold_bytes=1, large_file_layout='whole-file-v1', file_chunk_bytes=1024**2)
    for value in (base, base+b'first', base+b'firstsecond', b'b'+base[1:]+b'firstsecondrevision'):
        path.write_bytes(value)
        versions.append((publish_packed_snapshot(cold,'source',src,**opts),value))
    first, second, third, revised = (v.manifest['archive'] for v, _ in versions)
    digest = first['objects'][0]['sha256']
    assert first['new_stored_bytes'] - first['inventory']['bytes'] == len(base)
    assert second['verified_append_prefix_bytes'] == third['verified_append_prefix_bytes'] == len(base)
    assert second['new_stored_bytes'] - second['inventory']['bytes'] == 5
    assert third['new_stored_bytes'] - third['inventory']['bytes'] == 11
    assert digest in {o['sha256'] for o in third['objects']} and len(third['objects']) == 2
    assert 'verified_append_prefix_bytes' not in revised
    assert revised['new_stored_bytes'] - revised['inventory']['bytes'] == len(versions[-1][1])
    for version, value in versions:
        target = fetch_packed_snapshot(cold, tmp_path/'restored',version)
        assert (target/'series').read_bytes() == value
    assert publish_packed_snapshot(cold,'source',src,**opts).manifest_sha256 == versions[-1][0].manifest_sha256


def test_exact_sparse_compaction_rebinds_only_tiny_members_of_a_legacy_head(tmp_path, monkeypatch):
    import random
    src, cold = tmp_path/'source', tmp_path/'cold'
    src.mkdir()
    (src/'receipt').write_text('retained')
    data = src/'observation'
    data.write_bytes(random.Random(39).randbytes(9*1024**2))
    opts = dict(node_id='test', pack_layout='source-dataset-v1', pack_target_bytes=0,
                loose_file_threshold_bytes=20*1024**2, compression_level=1)
    original = publish_packed_snapshot(cold,'source',src,**opts)
    replacement = random.Random(40).randbytes(1024**2)
    data.write_bytes(replacement)
    with monkeypatch.context() as previous_writer:
        previous_writer.setattr(packed_snapshots._SparsePackMembers,'reroute',lambda *_:0)
        bloated = publish_packed_snapshot(cold,'source',src,**opts)
    assert any(packed_snapshots.sparse_pack_reference(o) for o in bloated.manifest['archive']['objects'])
    compact = publish_packed_snapshot(cold,'source',src,**opts,repack_exact_manifest_sha256=bloated.manifest_sha256,
                                      repack_sparse_members_only=True)
    assert compact.manifest['archive']['unchanged_files_repacked'] == 1
    assert compact.manifest['archive']['new_stored_bytes'] < 4096
    assert not any(packed_snapshots.sparse_pack_reference(o) for o in compact.manifest['archive']['objects'])
    for release in (bloated,compact):
        hot = fetch_packed_snapshot(cold,tmp_path/'recovery',release)
        assert (hot/'receipt').read_text() == 'retained' and (hot/'observation').read_bytes() == replacement
    assert len((fetch_packed_snapshot(cold,tmp_path/'recovery',original)/'observation').read_bytes()) == 9*1024**2


def test_whole_file_policy_reuses_real_legacy_extents_after_in_place_edits(tmp_path):
    src, cold = tmp_path/'source', tmp_path/'cold'
    src.mkdir()
    extent = 1024**2
    old_bytes = b'a'*extent + b'b'*extent + b'c'*extent
    new_bytes = b'd'*extent + b'b'*extent + b'c'*extent
    path = src/'observations.bin'
    opts = dict(node_id='test',file_chunk_bytes=extent,loose_file_threshold_bytes=1)
    path.write_bytes(old_bytes)
    old = publish_packed_snapshot(cold,'source',src,large_file_layout='chunked-v1',**opts)
    path.write_bytes(new_bytes)
    new = publish_packed_snapshot(cold,'source',src,large_file_layout='whole-file-v1',**opts)
    archive = new.manifest['archive']
    assert len(archive['objects'])==3 and archive['new_stored_bytes']-archive['inventory']['bytes']==extent
    for release, original in ((old,old_bytes),(new,new_bytes)):
        assert (fetch_packed_snapshot(cold,tmp_path/'restore',release)/path.name).read_bytes()==original


def test_changed_small_file_uses_delta_pack_and_reuses_old_members(
    tmp_path: Path,
) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    first = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=1,
    )
    (source / "text" / "first.json").write_text(
        '{"first": 2}\n', encoding="utf-8"
    )

    second = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=1,
    )
    archive = second.manifest["archive"]

    assert archive["base_snapshot_id"] == first.manifest["snapshot_id"]
    assert archive["reused_files"] == 3
    assert archive["changed_files"] == 1
    assert archive["new_stored_bytes"] < archive["stored_bytes"]
    assert any(
        item.get("member_selection") == "subset"
        for item in archive["objects"]
    )
    target = fetch_packed_snapshot(sync_root, tmp_path / "materialized", second)
    assert (target / "text" / "first.json").read_text(encoding="utf-8") == (
        '{"first": 2}\n'
    )
    assert (target / "text" / "second.csv").is_file()
    assert verify_packed_snapshot(sync_root, second, materialized_path=target)[
        "materialized_verified"
    ]


def test_latest_packed_snapshot_uses_per_node_heads(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    publish_packed_snapshot(sync_root, "prices", source, pack_buckets=2)
    initialize_packed_layout(
        sync_root,
        node_id="node-b",
        replace_node_id=True,
    )
    (source / "text" / "first.json").write_text(
        '{"publisher": "node-b"}\n', encoding="utf-8"
    )
    expected = publish_packed_snapshot(sync_root, "prices", source, pack_buckets=2)

    actual = resolve_latest_packed(sync_root, "prices")

    assert actual.manifest["snapshot_id"] == expected.manifest["snapshot_id"]
    assert actual.manifest["publisher"]["node_id"] == "node-b"


def test_corrupt_object_is_rejected(tmp_path: Path) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    resolved = publish_packed_snapshot(
        sync_root,
        "prices",
        source,
        loose_file_threshold_bytes=1024,
        pack_buckets=2,
    )
    pack = next(
        item
        for item in resolved.manifest["archive"]["objects"]
        if item["kind"] == "pack"
    )
    pack_path = sync_root.joinpath(*Path(pack["relpath"]).parts)
    with pack_path.open("r+b") as stream:
        stream.seek(max(0, pack_path.stat().st_size // 2))
        original = stream.read(1)
        stream.seek(-1, os.SEEK_CUR)
        stream.write(bytes([original[0] ^ 0xFF]))

    with pytest.raises(SnapshotError, match="checksum mismatch"):
        verify_packed_snapshot(sync_root, resolved)


def test_small_pack_verification_reuses_one_bounded_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    resolved = publish_packed_snapshot(
        sync_root, "prices", source, loose_file_threshold_bytes=1024,
        pack_buckets=2,
    )
    packs = {
        sync_root / item["relpath"]
        for item in resolved.manifest["archive"]["objects"]
        if item["kind"] == "pack"
    }
    blobs = {
        sync_root / item["relpath"]
        for item in resolved.manifest["archive"]["objects"]
        if item["kind"] == "blob"
    }
    original_sha256_file = packed_snapshots.sha256_file
    hashed_paths: list[Path] = []

    def traced_sha256_file(path: Path) -> str:
        hashed_paths.append(path)
        return original_sha256_file(path)

    monkeypatch.setattr(packed_snapshots, "sha256_file", traced_sha256_file)
    bounded = verify_packed_snapshot(sync_root, resolved)
    assert not packs.intersection(hashed_paths)
    assert blobs.issubset(hashed_paths)

    hashed_paths.clear()
    monkeypatch.setattr(packed_snapshots, "MAX_IN_MEMORY_PACK_VERIFY_BYTES", 0)
    streamed = verify_packed_snapshot(sync_root, resolved)
    assert packs.issubset(hashed_paths)
    assert streamed == bounded


def test_verify_cli_profile_keeps_complete_verification_result(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")
    published = publish_packed_snapshot(sync_root, "prices", source)

    assert packed_snapshot_main([
        "verify", "prices", "--snapshot-id", published.manifest["snapshot_id"],
        "--sync-root", str(sync_root), "--profile",
    ]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["snapshot_id"] == published.manifest["snapshot_id"]
    assert payload["objects"] == published.manifest["archive"]["object_count"]
    assert payload["profile"]["scope"] == (
        "local_process_resolution_and_full_verify_only"
    )
    assert payload["profile"]["elapsed_seconds"] >= 0
    assert payload["profile"]["rchar_bytes"] is None or (
        payload["profile"]["rchar_bytes"] > 0
    )


@pytest.mark.parametrize("chunked", [False, True])
def test_verify_cli_reconstructs_every_original_without_materialization(tmp_path, capsys, chunked):
    source = _source_tree(tmp_path)
    (source / "large.bin").write_bytes(bytes(range(256)) * 17)
    sync_root = tmp_path / "sync"
    published = publish_packed_snapshot(sync_root, "prices", source, node_id="node-a",
        loose_file_threshold_bytes=1000, **({"file_chunk_bytes": 1024} if chunked else {}))
    receipt, progress = tmp_path / "result.json", tmp_path / "progress.json"
    assert packed_snapshot_main([
        "verify", "prices", "--snapshot-id", published.manifest["snapshot_id"],
        "--sync-root", str(sync_root), "--reconstruct-all-files", "--profile",
        "--result-receipt", str(receipt), "--progress-receipt", str(progress),
    ]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result == json.loads(receipt.read_text())
    assert result["full_original_file_reconstruction_verified"] is True
    assert result["independently_reconstructed_files"] == result["source_files"] == published.manifest["source"]["files"]
    if chunked:
        # Full CLI recovery must select the canonical all-original verifier,
        # not load another path list and hash chunk-only objects twice.
        assert result['chunk_object_hash_fusion']['objects'] > 0
        assert result['chunk_object_hash_fusion']['redundant_cold_read_bytes_avoided'] > 0
    assert result["materialized_verified"] is False
    assert result["proof_scope"] == "selected_fixed_packed_release_not_NAS_or_full_history"
    telemetry = json.loads(progress.read_text())
    assert telemetry["stage"] == "finished" and telemetry["acceptance_proof"] is False
    assert telemetry["snapshot_id"] == published.manifest["snapshot_id"]
    assert not (tmp_path / "materialized").exists()


@pytest.mark.parametrize("option", ["--result-receipt", "--progress-receipt"])
def test_verify_cli_preserves_prior_evidence_before_resolving(tmp_path, capsys, option):
    receipt = tmp_path / "prior.json"
    receipt.write_bytes(b"original receipt")
    assert packed_snapshot_main(["verify", "absent", "--sync-root", str(tmp_path / "missing"),
                                 option, str(receipt)]) == 2
    assert "must be new paths" in capsys.readouterr().err
    assert receipt.read_bytes() == b"original receipt"


def test_verify_cli_refuses_shared_result_progress_path(tmp_path, capsys):
    assert packed_snapshot_main(["verify", "absent", "--sync-root", str(tmp_path / "missing"),
                                 "--result-receipt", str(tmp_path / "new.json"),
                                 "--progress-receipt", str(tmp_path / "new.json")]) == 2
    assert "paths must differ" in capsys.readouterr().err
    assert not (tmp_path / "new.json").exists()


def test_verify_cli_damaged_object_never_creates_acceptance_receipt(tmp_path, capsys):
    source = _source_tree(tmp_path)
    sync_root = tmp_path / "sync"
    release = publish_packed_snapshot(sync_root, "prices", source, node_id="node-a")
    obj = release.manifest["archive"]["objects"][0]
    target = sync_root / obj["relpath"]
    original = target.read_bytes()
    target.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    result, progress = tmp_path / "result.json", tmp_path / "progress.json"
    assert packed_snapshot_main(["verify", "prices", "--sync-root", str(sync_root),
                                 "--reconstruct-all-files", "--result-receipt", str(result),
                                 "--progress-receipt", str(progress)]) == 2
    assert "checksum mismatch" in capsys.readouterr().err
    assert not result.exists()
    assert json.loads(progress.read_text())["acceptance_proof"] is False


def test_symlink_that_escapes_source_is_rejected(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    (source / "unsafe").symlink_to("../outside")
    sync_root = tmp_path / "sync"
    initialize_packed_layout(sync_root, node_id="node-a")

    with pytest.raises(SnapshotError, match="escapes the snapshot root"):
        publish_packed_snapshot(sync_root, "prices", source)


@pytest.mark.parametrize("fault", ["ok", "changed_result", "wrong_query", "wrong_url", "wrong_endpoint",
    "wrong_provider", "pending", "empty", "inactive", "no_result", "no_db", "old_result", "non_canonical_task",
    "redirected", "other_request", "unmatched_folder", "raw_missing", "corrupt_file", "different_base", "wal"])
def test_openbb_consumed_bill_checkpoint(tmp_path, monkeypatch, fault):
    import sqlite3
    from datetime import datetime, timedelta, timezone
    import pyarrow as pa
    import pyarrow.parquet as pq
    from stockagent.data_sync.dataset_migration import private_history_root

    src = tmp_path/'data_openBB'
    authority = tmp_path/'primary'
    initialize_packed_layout(authority, node_id='test')
    cold = private_history_root(authority, {'private_history': {
        'enabled': True, 'relative_root': '.local-state/private-history',
        'shared_export': False, 'nas_export': False, 'source_retirement': False}})
    monkeypatch.setattr(packed_snapshots, '_OPENBB_RESUME_ROOT', src)
    monkeypatch.setattr(packed_snapshots, '_OPENBB_RESUME_COLD', cold)
    endpoint = 'uscongress.bill_info'
    scope = 'https://api.congress.gov/v3/bill/107/s/11?format=json'
    query = {'bill_url': scope}
    key = json.dumps(dict(schema=1, endpoint=endpoint, scope=scope, kwargs=query),
                     sort_keys=True, separators=(',', ':'))
    task = hashlib.sha256(key.encode()).hexdigest() if fault != 'non_canonical_task' else 'a'*64
    folder = src/'_state/request_checkpoints/congress_gov'/task
    folder.mkdir(parents=True)
    label = hashlib.sha256(scope.encode()).hexdigest()
    checkpoint = folder / (label + '.json')
    if fault != 'unmatched_folder':
        checkpoint.write_bytes(b'{"test":true}')
    if fault == 'other_request':
        (folder / ('c'*64+'.json')).write_bytes(b'{}')
    if fault == 'corrupt_file':
        (folder / (label+'.json.corrupt.4')).write_bytes(b'{}')
    raw = src/'unrelated.json'
    raw.write_bytes(b'{}')
    dbpath = src/'_state/openbb_archive.sqlite3'
    opts = dict(private_observation_cohort=True, node_id='test',
                excluded_subtrees=['_state/openbb_archive.sqlite3', '_state/openbb_archive.sqlite3-wal'])
    ds = 'local-openbb'
    prev = publish_packed_snapshot(cold, ds, src, **opts)
    base = (prev.manifest['snapshot_id'], prev.manifest_sha256)
    for file in folder.iterdir():
        file.unlink()
    folder.rmdir()
    out = src/'data/uscongress/bill_info'/task[:2]/('https_api.congress.gov_v3_bill_107_s_11_format=json-'+task[:16]+'.parquet')
    out.parent.mkdir(parents=True)
    if fault == 'raw_missing':
        raw.unlink()
    ts = datetime.now(timezone.utc)
    then = ts - timedelta(days=1) if fault == 'old_result' else ts
    row = dict(_openbb_endpoint=endpoint, _scope_key=scope, source_url=scope, _provider='congress_gov',
               _retrieved_at=then.isoformat(), _query_json=json.dumps(query), congress='107', type='S', number='11')
    if fault == 'wrong_query':
        row['_query_json'] = '{}'
    if fault == 'wrong_url':
        row['number'] = '42'
    if fault == 'wrong_endpoint':
        row['_openbb_endpoint'] = 'other'
    if fault == 'wrong_provider':
        row['_provider'] = 'other'
    if fault != 'no_result':
        pq.write_table(pa.Table.from_pylist([row]), out)
    if fault == 'redirected':
        other = out.with_suffix('.other')
        out.rename(other)
        out.symlink_to(other.name)
    if fault != 'no_db':
        db = sqlite3.connect(dbpath)
        db.execute('CREATE TABLE tasks(task_id PRIMARY KEY, scope_key, kwargs_json, output_path, '
                   'updated_at, endpoint, selected_provider, active, status, rows)')
        db.execute('INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?,?,?)',
            (task, scope, json.dumps(query), str(out), ts.isoformat(), endpoint, 'congress_gov',
             int(fault != 'inactive'), fault if fault in ('pending','empty') else 'success', 1))
        db.commit()
        db.close()
    if fault == 'wal':
        dbpath.with_suffix('.sqlite3-wal').write_bytes(b'wal')
    if fault == 'different_base':
        base = (base[0], 'c'*64)
    if fault == 'changed_result':
        original = packed_snapshots._guard_openbb_requests
        def change(source, proofs, entries=None):
            if entries is None:
                out.write_bytes(b'replaced')
            return original(source, proofs, entries)
        monkeypatch.setattr(packed_snapshots, '_guard_openbb_requests', change)
    opts.update(require_previous_files_present=True, expected_incremental_base=base)
    if fault != 'ok':
        with pytest.raises(SnapshotError):
            publish_packed_snapshot(cold, ds, src, **opts)
        assert resolve_latest_packed(cold, ds).manifest_sha256 == prev.manifest_sha256
        return
    hint = packed_snapshots._openbb_finished_request
    name = checkpoint.relative_to(src).as_posix()
    assert hint(cold, src, ds, base, name, 'file')
    assert hint(cold, src, ds, base, name.rpartition('/')[0], 'directory')
    assert not hint(cold, src, ds, base, name, 'directory')
    assert not hint(cold, src, ds, base, name.replace(label, 'd'*64), 'file')
    assert not hint(cold, src, ds, None, name, 'file')
    assert not hint(cold, src, 'other', base, name, 'file')
    assert not hint(authority, src, ds, base, name, 'file')
    new = publish_packed_snapshot(cold, ds, src, **opts)
    status = json.loads(new.manifest['metadata']['openbb_completed_bill_requests_v1'])
    assert status['requests'] == 1 and status['previous'] == prev.manifest_sha256
    assert (fetch_packed_snapshot(cold,tmp_path/'old',prev)/name).read_bytes() == b'{"test":true}'
    current = fetch_packed_snapshot(cold,tmp_path/'current',new)
    assert not (current/name).exists()
    assert (current/out.relative_to(src)).read_bytes() == out.read_bytes()
