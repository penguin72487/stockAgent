from contextlib import ExitStack, closing, contextmanager
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import json
import os
import sqlite3

import polars as pl
import pyarrow.parquet as pq
import pytest

from downloader import stream_shioaji_tw_microstructure as tw
from downloader.artifact_io import atomic_write_parquet
from downloader.stream_shioaji_taifex_bidask import _capture_part_counts
from stockagent.data_sync import dataset_version_layout, packed_snapshots as packed, source_seals as seals, workspace_volume


@pytest.fixture
def enrolled(tmp_path, monkeypatch):
    repo = tmp_path / 'repo'
    root = repo / 'data_tw_index_derivatives_ticks'
    directory = root / 'shioaji_fop_captures'
    directory.mkdir(parents=True)
    with TemporaryDirectory(dir='/dev/shm') as mounted:
        workspace = Path(mounted)
        (workspace / 'migration').mkdir(mode=0o700)
        cfg = {'mount_point': str(workspace), 'minimum_free_bytes': 0}
        monkeypatch.setattr(seals, '_REPO', repo)
        monkeypatch.setattr(dataset_version_layout, 'version_policy', lambda repo: {'roots': {root.name: {}}})
        monkeypatch.setattr(workspace_volume, 'configuration', lambda: cfg)
        monkeypatch.setattr(workspace_volume, 'check', lambda **options: {'state': 'mounted'})
        monkeypatch.setattr(workspace_volume, 'native_identity',
                            lambda c: {'registration': True, 'free_bytes': 2 * 1024**3})
        yield directory, workspace / 'migration/producer-source-seals-v1/data_tw_index_derivatives_ticks.sqlite'


def new_sink(directory, capture='a' * 32):
    return tw.EventSink(directory, worker_index=1, capture_id=capture, queue_size=64,
                        flush_rows=1, flush_seconds=10, stale_ms=1000)


ROW = {'trade_date': date(2026, 8, 20), 'exchange_ts_ns': 1787186855959371549, 'code': 'TXF'}


def fill(sink, count=1):
    for writer in (sink.tick_writer, sink.book_writer, sink.snapshot_writer):
        for i in range(count):
            writer.append({**ROW, 'event_seq': i, 'snapshot_ts_ns': ROW['exchange_ts_ns']})
            writer.maybe_flush(force=True)
    sink.stop_event.set()
    sink._run()


def test_producer_seals_use_exact_bytes_and_real_prior_d_head(tmp_path, enrolled, monkeypatch):
    directory, index = enrolled
    cold, root = tmp_path / 'D', directory.parent
    monkeypatch.setattr(packed, '_NATIVE_IMMUTABLE_ROOTS', frozenset({cold}))
    sink = new_sink(directory)
    fill(sink, 7)
    assert sink.indexed_parts == 21
    assert _capture_part_counts(sink) == dict(
        tick_parts=7, book_parts=7, book_1s_parts=7, producer_seal_indexed_parts=21)
    old = sorted(directory.rglob('*.parquet'))
    payload = {}
    with closing(sqlite3.connect(index.as_uri() + '?mode=ro', uri=True)) as db:
        assert db.execute('select count(*) from batches').fetchone() == (1,)
        hashes = dict(db.execute('select path,sha from members'))
        for p in old:
            rel = p.relative_to(root).as_posix()
            payload[rel] = p.read_bytes()
            assert p.stat().st_mode & 0o222 == 0
            assert hashes[os.fsencode(rel)] == hashlib.sha256(payload[rel]).hexdigest()
            writer = dict(ticks=sink.tick_writer, book_events=sink.book_writer,
                          book_1s=sink.snapshot_writer)[p.relative_to(directory).parts[0]]
            i = int(p.name.split('part=')[1].split('-')[0]) - 1
            reference = tmp_path / 'baseline.parquet'
            atomic_write_parquet(reference, pl.from_dicts([
                {**ROW, 'event_seq': i, 'snapshot_ts_ns': ROW['exchange_ts_ns']}],
                schema=writer.schema, strict=False), row_group_size=128_000)
            assert reference.read_bytes() == payload[rel]
    first = packed.publish_packed_snapshot(cold, 'feed', root, node_id='test', pack_layout='source-dataset-v1')
    fill(new_sink(directory, 'b' * 32))
    observed, opened = [], []
    open_entry = packed._open_source_entry

    def opening(source, entry):
        opened.append(entry.path)
        return open_entry(source, entry)

    monkeypatch.setattr(packed, '_open_source_entry', opening)
    original = packed._hash_source_entry

    def trace(source, entry, **options):
        observed.append(entry.path)
        return original(source, entry, **options)

    monkeypatch.setattr(packed, '_hash_source_entry', trace)
    second = packed.publish_packed_snapshot(cold, 'feed', root, pack_layout='source-dataset-v1',
        require_previous_files_present=True,
        expected_incremental_base=(first.manifest['snapshot_id'], first.manifest_sha256))
    assert not set(observed) & payload.keys()
    assert not set(opened) & payload.keys()
    assert len(set(opened)) == 3
    expected = {'files': 21, 'logical_bytes': sum(map(len,payload.values()))}
    assert second.manifest['archive']['producer_seal_reuse'] == expected
    for release, n in [(first, 21), (second, 24)]:
        restored = packed.fetch_packed_snapshot(cold, tmp_path / 'restored', release)
        assert len(list(restored.rglob('*.parquet'))) == n
        assert {p: (restored / p).read_bytes() for p in payload} == payload
    print('PRODUCER', json.dumps({**expected, 'different_devices': directory.stat().st_dev != index.stat().st_dev,
          'previous_files_rehashed': len(set(observed) & payload.keys()), 'new_source_hash_calls': len(observed),
          'old_restored': 21, 'new_restored': 24,
          'old_payloads_opened': len(set(opened) & payload.keys()), 'new_payloads_opened': len(set(opened))}))


@pytest.mark.parametrize('damage', ['previous', 'missing', 'hardlink', 'boot', 'ctime', 'writable', 'rebound'])
def test_skip_proofs_on_drift(enrolled, damage):
    directory, index = enrolled
    sink = new_sink(directory)
    sink.enqueue('tick', ROW)
    sink.start()
    sink.stop()
    assert sink.indexed_parts == 1
    path, = directory.rglob('*.parquet')
    info = path.lstat()
    data = path.read_bytes()
    previous = {'size': len(data), 'sha256': hashlib.sha256(data).hexdigest()}
    rel = path.relative_to(directory.parent).as_posix()

    def entry():
        current = path.lstat()
        return packed._SourceEntry(rel, 'file', current.st_mode & 0o777, current.st_size,
                                   source_stat=seals.generation(current))

    with ExitStack() as resources:
        reader = seals.open_source_seals(resources, directory.parent)
        assert reader.match(entry(), previous)
        original = entry()
        if damage == 'previous':
            previous['sha256'] = 'f' * 64
        if damage == 'missing':
            previous = None
        if damage == 'hardlink':
            os.link(path, directory / 'alias')
        if damage == 'boot':
            reader.boot = 'stale'
        if damage in ('ctime', 'writable', 'rebound'):
            path.chmod(0o600)
            if damage != 'writable':
                if damage == 'rebound':
                    path.rename(directory / 'old')
                path.write_bytes(data[:-1] + b'!')
                path.chmod(info.st_mode & 0o777)
                os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
                assert path.stat().st_mtime_ns == info.st_mtime_ns
        assert not reader.match(original, previous)
        assert not reader.match(entry(), previous)


def test_index_failure_and_ineligible_capture_never_block_authoritative_data(enrolled, monkeypatch):
    directory, index = enrolled
    assert new_sink(directory, 'single-123')._batch is None
    assert new_sink(directory.parent)._batch is None
    assert new_sink(directory.parent / 'unrelated')._batch is None
    calls = []

    @contextmanager
    def decline(size, **kw):
        calls.append(size)
        raise seals.SnapshotError('headroom')
        yield

    monkeypatch.setattr(workspace_volume, 'reserve_write', decline)
    sink = new_sink(directory)
    fill(sink, 2)
    assert sink.indexed_parts == 0 and len(calls) == 1 and not index.exists()
    assert _capture_part_counts(sink) == dict(
        tick_parts=2, book_parts=2, book_1s_parts=2, producer_seal_indexed_parts=0)
    assert len(list(directory.rglob('*.parquet'))) == 6
    assert all(pq.ParquetFile(p).metadata.num_rows == 1 for p in directory.rglob('*.parquet'))


def test_abort_and_collision_do_not_clobber(enrolled, monkeypatch):
    directory, index = enrolled
    batch = new_sink(directory)._batch
    path = (directory / 'ticks/trade_date=2026-08-20/hour=09' /
            ('capture=' + 'a' * 32 + '-worker=01-part=000001-1787186855959371549.parquet'))
    path.parent.mkdir(parents=True)
    path.write_bytes(b'original')
    frame = pl.DataFrame({'a': [1,2]})
    with pytest.raises(FileExistsError):
        batch.write(path, frame)
    assert path.read_bytes() == b'original' and not batch.commit()
    other = path.with_name(path.name.replace('000001-', '000002-'))

    def fail(table, sink, **kwargs):
        sink.write(b'partial')
        raise OSError('encoding interrupted')

    monkeypatch.setattr(pq, 'write_table', fail)
    with pytest.raises(OSError, match='encoding interrupted'):
        batch.write(other, frame)
    assert not other.exists() and not list(directory.rglob('*.tmp')) and not index.exists()


def test_capture_strict_scope_and_batch_abort(enrolled):
    directory, index = enrolled
    sink = new_sink(directory)
    (directory / 'ticks').mkdir()
    with pytest.raises(seals.SnapshotError):
        sink._batch.write(directory / 'ticks' / 'scratch.parquet', pl.DataFrame({'a': [1]}))
    sink.fatal_event.set()
    fill(sink)
    assert sink.indexed_parts == 0 and not index.exists()
    changed = next(directory.rglob('*.parquet'))
    changed.chmod(0o600)
    assert not sink._batch.commit()
    assert not index.exists()


@pytest.fixture
def routed(enrolled):
    from downloader.stream_shioaji_taifex_bidask import _capture_day_receipt
    directory, index = enrolled
    capture_id = 'f' * 32
    day = ROW['trade_date']
    sink = tw.EventSink(directory, worker_index=0, capture_id=capture_id, queue_size=64,
                        flush_rows=1, flush_seconds=10, stale_ms=1000, accepted_trade_date=day)
    for writer in (sink.tick_writer, sink.book_writer, sink.snapshot_writer):
        for i, hour in enumerate((0, 4, 1, 4)):
            ts = ROW['exchange_ts_ns'] + hour * 3600_000_000_000
            writer.append({**ROW, 'event_seq': i, 'exchange_ts_ns': ts, 'snapshot_ts_ns': ts})
            writer.maybe_flush(force=True)
    sink.stop_event.set()
    sink._run()
    assert sink.indexed_parts == 12 and index.is_file()
    payload = dict(schema_version=3, status='complete', worker_index=0, capture_id=capture_id,
                   source='shioaji_taifex_tick_bidask_v1', dropped_events=0, trade_date=str(day),
                   **_capture_part_counts(sink), **_capture_day_receipt(sink, 'complete'))
    return sink, directory, json.loads(json.dumps(payload))


def _select_route(root, payload, kind='ticks', **kwargs):
    from stockagent.data.shioaji_capture_parts import select_capture_part_paths
    return select_capture_part_paths(capture_root=root, kind=kind,
                                     trade_date=payload['trade_date'], manifests=[payload], **kwargs)


def test_indexed_parts_use_only_one_trade_date_and_preserve_order(routed, monkeypatch):
    sink, root, m = routed
    old = {k: v for k, v in m.items() if k != 'capture_day_index_v1'}
    for kind in ('ticks', 'book_events', 'book_1s'):
        forbidden = root / kind / 'trade_date=2026-07-01' / 'hour=09'
        forbidden.mkdir(parents=True)
        (forbidden / 'capture=before-worker=00-part=000001-1.parquet').touch()
        prior = _select_route(root, old, kind)
        assert sorted(row['parts'] for row in m['capture_day_index_v1'][kind].values()) == [1, 1, 2]
        original = os.scandir
        def guarded(path):
            assert 'trade_date=2026-07-01' not in str(path)
            return original(path)
        with monkeypatch.context() as mp:
            mp.setattr(os, 'scandir', guarded)
            assert _select_route(root, m, kind) == prior
    from downloader.stream_shioaji_taifex_bidask import _capture_day_receipt
    assert not _capture_day_receipt(sink, 'failed_logout')
    sink.indexed_parts -= 1
    assert not _capture_day_receipt(sink, 'complete')
    sink.indexed_parts += 1
    sink.stats.dropped_events = 1
    assert not _capture_day_receipt(sink, 'complete')
    sink.stats.dropped_events = 0
    sink.fatal_event.set()
    assert not _capture_day_receipt(sink, 'complete')


@pytest.mark.parametrize('case', ['missing', 'extra', 'renamed', 'hour', 'redirect', 'bad_count', 'false',
                                  'digest', 'invalid_hour', 'bad_id', 'bad_day', 'schema', 'wrong_source'])
def test_indexed_parts_fail_closed(routed, case):
    sink, root, payload = routed
    paths = _select_route(root, payload)
    path = paths[0]
    table = payload['capture_day_index_v1']['ticks']
    row = next(iter(table.values()))
    if case == 'missing':
        path.unlink()
    elif case == 'extra':
        extra = path.parent.parent / 'hour=20'
        extra.mkdir()
        (extra / path.name).touch()
    elif case == 'renamed':
        path.rename(path.with_name(path.stem + '1.parquet'))
    elif case == 'hour':
        path.rename(paths[-1].parent / path.name)
    elif case == 'redirect':
        path.unlink()
        path.symlink_to(paths[1])
    elif case == 'bad_count':
        payload['producer_seal_indexed_parts'] += 1
    elif case == 'false':
        row['parts'] = True
    elif case == 'digest':
        row['names_sha256'] = '0' * 64
    elif case == 'invalid_hour':
        table['31'] = row
    elif case == 'bad_id':
        payload['capture_id'] = '*'
    elif case == 'bad_day':
        payload['trade_date'] = '../../outside'
    elif case == 'schema':
        payload['schema_version'] = 4
    elif case == 'wrong_source':
        payload['source'] = 'other'
    with pytest.raises(RuntimeError):
        _select_route(root, payload, verify_part_counts=False)


def test_partial_group_preserves_cross_date_check(routed):
    from stockagent.data.shioaji_capture_parts import select_capture_part_paths
    _, root, payload = routed
    other = dict(schema_version=3, worker_index=1, capture_id=payload['capture_id'],
                 trade_date=payload['trade_date'], tick_parts=2)
    part = _select_route(root, payload)[0]
    old_hour = root / 'ticks' / 'trade_date=2026-07-20' / 'hour=12'
    old_hour.mkdir(parents=True)
    name = part.name.replace('worker=00', 'worker=01')
    (old_hour / name).touch()
    (part.parent / name).touch()
    def choose():
        return select_capture_part_paths(capture_root=root, kind='ticks', trade_date=payload['trade_date'],
                                         manifests=[payload, other])
    assert len(choose()) == 5 and all(old_hour != p.parent for p in choose())
    other['tick_parts'] = 1
    with pytest.raises(RuntimeError, match='part count mismatch'):
        choose()


def test_incremental_address_guard_rejects_nonmonotone_names():
    from stockagent.data.shioaji_capture_parts import CaptureDayIndex
    table = CaptureDayIndex('2026-07-21')
    assert table.receipt(0) is None
    table.add('ticks', '2026-07-21', '08', 'a')
    table.add('ticks', '2026-07-21', '08', 'a')
    assert table.receipt(2) is None
    table = CaptureDayIndex('2026-07-21')
    table.add('ticks', '2026-07-22', '08', 'a')
    assert table.receipt(1) is None


def test_no_redirected_hours_on_indexed_day(routed):
    _, root, payload = routed
    path = _select_route(root, payload)[0]
    alias = path.parent.parent / 'hour=22'
    alias.symlink_to(path.parent, target_is_directory=True)
    with pytest.raises(RuntimeError, match='hour directory'):
        _select_route(root, payload)


def test_misdeclared_worker_stamps_rejected(routed):
    _, root, payload = routed
    for changes in [
        {'schema_version': 3.0}, {'dropped_events': False}, {'dropped_events': 1},
        {'status': 'stopped_by_signal'}, {'capture_day_index_v1': None},
        {'worker_index': 1}, {'tick_parts': True}, {'producer_seal_indexed_parts': 0},
    ]:
        with pytest.raises(RuntimeError):
            _select_route(root, payload | changes)
