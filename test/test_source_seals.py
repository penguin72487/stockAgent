from contextlib import ExitStack, closing
from pathlib import Path
import json
import os
import sqlite3

import pyarrow as pa
import pytest

from stockagent.data import working_parquet
from stockagent.data.ordered_parquet_stream import write_ordered_stream
from stockagent.data.partitioned_parquet import ParquetSource, write_partitioned_table
from stockagent.data_sync import dataset_version_layout, packed_snapshots as packed, source_seals, workspace_volume
from stockagent.data_sync.cache_capacity import GenerationWriteBudget


@pytest.fixture
def enrolled_source(tmp_path, monkeypatch):
    repo = tmp_path / 'repo'
    root = repo / 'data_finmind'
    root.mkdir(parents=True)
    workspace = tmp_path / 'E'
    (workspace / 'migration').mkdir(mode=0o700, parents=True)
    cfg = {'mount_point': str(workspace), 'minimum_free_bytes': 1024**3}
    monkeypatch.setattr(source_seals, '_REPO', repo)
    monkeypatch.setattr(dataset_version_layout, 'version_policy', lambda repo: {'roots': {'data_finmind': {}}})
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: cfg)
    monkeypatch.setattr(workspace_volume, 'check', lambda **options: {'state': 'mounted'})
    monkeypatch.setattr(workspace_volume, 'native_identity',
                        lambda c: {'registration': True, 'free_bytes': 2 * 1024**3})

    def admit(selected, size, *, wait_for_sample):
        assert selected == root and size > 0 and wait_for_sample is False
        return {'state': 'admitted', 'available_bytes': 2 * 1024**3, 'physical_free_bytes': 2 * 1024**3}

    monkeypatch.setattr(working_parquet, 'admit_source_growth', admit)
    return root, workspace / 'migration/producer-source-seals-v1/data_finmind.sqlite'


def _write_stream(root, values, *, before_commit=None):
    table = pa.table({'value': values})
    with GenerationWriteBudget(16 * 1024**2) as budget:
        return write_ordered_stream(table.to_batches(), table.schema, root / 'series.parquet',
            partition_rows=3, source_identity={'dataset': 'test'}, write_budget=budget,
            before_commit=before_commit)


def test_producer_seals_reuse_unchanged_bytes_and_restore_both_fixed_versions(tmp_path, enrolled_source, monkeypatch):
    root, _ = enrolled_source
    cold = tmp_path / 'D'
    monkeypatch.setattr(packed, '_NATIVE_IMMUTABLE_ROOTS', frozenset({cold}))
    first = _write_stream(root, [1, 2, 3, 4, 5, 6])
    old = packed.publish_packed_snapshot(cold, 'feed', root, node_id='test', pack_layout='source-dataset-v1')
    old_parts = json.loads(Path(first['immutable_manifest']).read_bytes())['members']
    archived = Path(first['immutable_manifest'])
    old_paths = {part['path'] for part in old_parts} | {archived.relative_to(root).as_posix()}
    second = _write_stream(root, [1, 2, 3, 4, 5, 9, 10, 11])
    assert second['reused_rows'] == 3

    reads = []
    hash_source = packed._hash_source_entry

    def observe(source, entry, **options):
        reads.append(entry.path)
        return hash_source(source, entry, **options)

    monkeypatch.setattr(packed, '_hash_source_entry', observe)
    events = []
    new = packed.publish_packed_snapshot(cold, 'feed', root, pack_layout='source-dataset-v1',
        require_previous_files_present=True,
        expected_incremental_base=(old.manifest['snapshot_id'], old.manifest_sha256), progress=events.append)
    assert not set(reads) & old_paths
    assert new.manifest['archive']['producer_seal_reuse'] == {
        'files': 3, 'logical_bytes': archived.stat().st_size + sum(part['bytes'] for part in old_parts)}
    assert any(event.get('producer_seal_reused_files') == 3 for event in events)
    for expected, release in (([1, 2, 3, 4, 5, 6], old), ([1, 2, 3, 4, 5, 9, 10, 11], new)):
        assert packed.verify_packed_snapshot(cold, release, reconstruct_all=True)['independently_reconstructed_files'] > 0
        restored = packed.fetch_packed_snapshot(cold, tmp_path / 'restored', release)
        with ParquetSource(restored / 'series.parquet.manifest.json') as selected:
            assert selected.read()['value'].to_pylist() == expected


def test_incomplete_batch_is_not_reusable_until_committed(enrolled_source):
    root, index = enrolled_source
    first = _write_stream(root, [1, 2, 3])

    def stop_before_commit():
        raise OSError('simulated stop after sealing the new part')

    with pytest.raises(OSError, match='simulated stop'):
        _write_stream(root, [1, 2, 3, 4], before_commit=stop_before_commit)
    with closing(sqlite3.connect(index)) as db:
        assert db.execute('SELECT COUNT(*) FROM batches').fetchone() == (1,)
        assert db.execute('SELECT COUNT(*) FROM members').fetchone() == (2,)
    assert (root / 'series.parquet.manifest.json').read_bytes() == Path(first['immutable_manifest']).read_bytes()
    retry = _write_stream(root, [1, 2, 3, 4])
    assert retry['written_payload_bytes'] == 0
    with closing(sqlite3.connect(index)) as db:
        assert db.execute('SELECT COUNT(*) FROM batches').fetchone() == (2,)
        assert db.execute('SELECT COUNT(*) FROM members').fetchone() == (4,)


def test_seal_requires_same_generation_prior_digest_and_boot(enrolled_source, monkeypatch):
    root, index = enrolled_source
    with GenerationWriteBudget(32 * 1024**2) as budget:
        value = write_partitioned_table(pa.table({'value': [1, 2, 3]}), root / 'facts.parquet',
            period='rows', date_column=None, partition_rows=2,
            source_identity={'dataset': 'test'}, write_budget=budget)
    member = json.loads(Path(value['immutable_manifest']).read_bytes())['members'][0]
    prior = {'sha256': member['sha256'], 'size': member['bytes']}
    path = root / member['path']
    entry = packed._SourceEntry(member['path'], 'file', 0o444, path.stat().st_size,
                                source_stat=source_seals.generation(path.stat()))
    with ExitStack() as stack:
        proof = source_seals.open_source_seals(stack, root)
        assert not proof.match(entry, {**prior, 'sha256': 'f' * 64})
        assert proof.match(entry, prior)
        def attempt(committed, sealed_retry):
            return list(packed._publication_file_routes(root,[entry],None,previous=None,
                file_chunk_bytes=None,file_chunking='fixed-v1',loose_file_threshold_bytes=2**20,
                native_d_io=False,previous_hint_lookup=lambda _:committed,
                retry_hint_lookup=lambda _:sealed_retry,source_seals=proof))
        assert attempt(None,prior)[0][4] is True
        assert attempt({**prior,'sha256':'f'*64},prior)[0][4] is True
        old = path.stat()
        path.chmod(0o644)
        with path.open('r+b') as fd:
            fd.write(b'BAD!')
        path.chmod(0o444)
        os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
        entry.source_stat = source_seals.generation(path.stat())
        assert not proof.match(entry, prior)
        assert attempt(None,prior)[0][4] is False
        entry.source_stat = source_seals.generation(old)
        monkeypatch.setattr(proof, 'boot', 'other-boot')
        assert not proof.match(entry, prior)
    with closing(sqlite3.connect(index)) as db, db:
        db.execute('PRAGMA application_id=0')
    with ExitStack() as stack:
        assert source_seals.open_source_seals(stack, root) is None
    outsider = root / 'other.parquet'
    outsider.write_bytes(b'unlisted')
    outsider.chmod(0o444)
    assert not source_seals.commit_batch(Path(value['immutable_manifest']), [source_seals.hash_sealed_member(outsider)])


def test_finmind_incremental_workspace_only_excludes_the_original_writer_staging(tmp_path):
    head = 'complement/working_incremental_v1/'
    source = tmp_path / 'data_finmind'
    rules = ('finmind_parquet_promote_v1', 'artifact_io_atomic_sibling_v1')
    assert packed._is_private_writer_staging(head + 'parquet/USStockPriceMinute/all/latest/latest.parquet', rules)
    assert not packed._is_private_writer_staging(head + 'parquet/OtherSet/all/latest/latest.parquet', rules)
    assert not packed._is_private_writer_staging(head + 'parquet/USStockPriceMinute/all/latest/original.parquet', rules)
    assert packed._is_atomic_json_control(source, head + 'receipts/USStockPriceMinute/all/latest.json')
    assert not packed._is_atomic_json_control(source, head + 'receipt_history/USStockPriceMinute/all/latest.json')
    assert not packed._is_atomic_json_control(source, head + 'receipts/OtherSet/all/latest.json')


def test_all_finmind_writer_receipts_keep_fixed_correction_members(enrolled_source):
    from downloader.artifact_io import atomic_write_json, sha256_file

    root, index = enrolled_source
    for namespace, writer in (('', 'free'), ('complement', 'complement'), ('sponsor', 'sponsor')):
        owner = root / namespace
        payload = owner / 'payload.parquet'
        payload.parent.mkdir(parents=True, exist_ok=True)
        payload.write_bytes(writer.encode())
        archived = owner / 'receipt_history/original.json'
        atomic_write_json(archived, {'old': True})
        path = owner / 'receipts/data/2026.json'
        receipt = {'parquet_path': 'payload.parquet', 'sha256': sha256_file(payload),
                   'parquet_size_bytes': payload.stat().st_size}
        atomic_write_json(path, receipt)
        proof = ((archived, sha256_file(archived)),)
        assert source_seals.index_finmind_receipt(owner, path, receipt, archived=proof)
        assert source_seals.index_finmind_receipt(owner, path, receipt, archived=proof)
        assert not source_seals.index_finmind_receipt(owner, path, {**receipt, 'changed': True})
    with closing(sqlite3.connect(index)) as db:
        records = db.execute('SELECT writer,manifest FROM writer_commits ORDER BY sequence').fetchall()
    assert [name for name, _ in records] == ['free', 'complement', 'sponsor']
    for writer, manifest in records:
        row = json.loads(manifest)
        assert row['writer'] == writer
        assert len(row['members']) == 3
        assert any(item['path'].endswith('/original.json') for item in row['members'])


def test_optional_finmind_index_obeys_the_shared_lease(enrolled_source, monkeypatch):
    from downloader.artifact_io import atomic_write_json
    from stockagent.data_sync.completed_forward_capacity import capacity_status

    root, index = enrolled_source
    path = root / 'receipts/data/2026.json'
    receipt = {'status': 'complete'}
    atomic_write_json(path, receipt)
    original = path.read_bytes()
    controls = index.parents[2] / workspace_volume.CAPACITY_LEASE_DIRECTORY
    open_index = source_seals._open

    def check_lease(*args, **kwargs):
        assert capacity_status(controls)['reserved_growth_bytes'] > 0
        return open_index(*args, **kwargs)

    monkeypatch.setattr(source_seals, '_open', check_lease)
    monkeypatch.setattr(workspace_volume, 'native_identity',
                        lambda c: {'registration': True, 'free_bytes': c['minimum_free_bytes']})
    assert not source_seals.index_finmind_receipt(root, path, receipt)
    assert not index.exists() and path.read_bytes() == original
    assert capacity_status(controls)['reserved_growth_bytes'] == 0

    monkeypatch.setattr(workspace_volume, 'native_identity',
                        lambda c: {'registration': True, 'free_bytes': 2 * c['minimum_free_bytes']})
    assert source_seals.index_finmind_receipt(root, path, receipt)
    assert capacity_status(controls)['reserved_growth_bytes'] == 0


def test_finmind_indexed_cold_demand_is_scoped_and_reads_fixed_bytes(tmp_path):
    from stockagent.data_sync import finmind_history_reader as reader

    source = tmp_path/'source'
    cold, state = tmp_path/'D', tmp_path/'E'
    state.mkdir(mode=0o700)
    expected = {}
    for prefix in reader.SCOPES:
        name = f'{prefix}/all/leaf'
        path = source/name
        path.parent.mkdir(parents=True)
        expected[name] = prefix.encode()
        path.write_bytes(expected[name])
    (source/'unrelated').write_text('out of frozen scope')
    fixed = packed.publish_packed_snapshot(cold, reader.DATASET, source, node_id='test')
    binding = reader.build_index(cold, fixed, state)
    assert all(row['files'] == 1 for row in binding['counts'].values())
    document = state/(fixed.manifest_sha256+'.json')
    with reader.materialize(cold, fixed, document, expected, state) as output:
        with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock'):
            assert {path: (output/path).read_bytes() for path in expected} == expected
    assert not output.exists()
    with pytest.raises(packed.SnapshotError, match='outside the frozen scope'):
        with reader.materialize(cold, fixed, document, ['unrelated'], state):
            pass
    with pytest.raises(FileNotFoundError):
        with reader.materialize(cold, fixed, document, [reader.SCOPES[0]+'/missing'], state):
            pass


def test_finmind_cold_reader_refuses_an_index_replaced_after_sealing(tmp_path):
    from stockagent.data_sync import finmind_history_reader as reader

    source, cold, state = (tmp_path/name for name in ('source', 'D', 'E'))
    state.mkdir(mode=0o700)
    for prefix in reader.SCOPES:
        leaf = source/prefix/'a'
        leaf.parent.mkdir(parents=True)
        leaf.write_bytes(b'original')
    fixed = packed.publish_packed_snapshot(cold, reader.DATASET, source, node_id='test')
    reader.build_index(cold, fixed, state)
    document = state/(fixed.manifest_sha256+'.json')
    document.with_suffix('.sqlite').chmod(0o600)
    with pytest.raises(packed.SnapshotError, match='index generation differs'):
        with reader.open_index(cold, fixed, document):
            pass


def test_finmind_abandoned_stage_selects_only_fixed_regular_single_link_copies(tmp_path):
    from scripts.stage_finmind_e_subtrees import _matching_stage_names
    from stockagent.data_sync import finmind_history_reader as reader

    source, cold, state, destination = (tmp_path/name for name in ('source','D','state','E'))
    state.mkdir(mode=0o700)
    for prefix in reader.SCOPES:
        shard = source/prefix/'stock'
        shard.mkdir(parents=True)
        for name in ('verified','changed','linked'):
            (shard/name).write_bytes(b'exact')
    fixed = packed.publish_packed_snapshot(cold, reader.DATASET, source, node_id='test')
    reader.build_index(cold, fixed, state)
    destination.joinpath('stock').mkdir(parents=True)
    for name, value in [('verified',b'exact'),('changed',b'other'),('linked',b'exact'),('unknown',b'exact')]:
        (destination/'stock'/name).write_bytes(value)
    os.link(destination/'stock/linked', tmp_path/'external')
    (destination/'stock/symlink').symlink_to('verified')
    matching, unknown = _matching_stage_names(state/(fixed.manifest_sha256+'.sqlite'),
                                               destination, reader.SCOPES[1], 'stock')
    assert [name for name, _, _ in matching] == [str(destination/'stock/verified')]
    assert unknown == 4


def test_finmind_recovers_only_its_derived_index_after_volume_remount_or_cache_loss(tmp_path):
    from contextlib import nullcontext
    from stockagent.data_sync import finmind_history_reader as reader
    source, cold, state = (tmp_path/name for name in ('source','D','E'))
    state.mkdir(mode=0o700)
    for prefix in reader.SCOPES:
        file = source/prefix/'leaf'
        file.parent.mkdir(parents=True)
        file.write_bytes(b'fixed content')
    fixed = packed.publish_packed_snapshot(cold,reader.DATASET,source,node_id='test')
    original = reader.build_index(cold,fixed,state)
    document = state/(fixed.manifest_sha256+'.json')
    observed = json.loads(document.read_bytes())
    observed['index_generation'][0] += 1
    document.write_text(json.dumps(observed))
    before_index = document.with_suffix('.sqlite').stat()
    reservations = []
    def reserve(size):
        reservations.append(size)
        return nullcontext()
    refreshed = reader.build_index(cold,fixed,state,reserve=reserve)
    assert refreshed == observed and reservations == [64*1024]
    assert document.with_suffix('.sqlite').stat().st_ino == before_index.st_ino
    assert json.loads(document.read_bytes()) == observed
    assert document.with_suffix('.mount-proof.json').is_file()
    assert reader.build_index(cold,fixed,state,reserve=reserve) == refreshed and len(reservations) == 1
    document.with_suffix('.sqlite').unlink()
    assert reader.build_index(cold,fixed,state,reserve=reserve)['counts'] == original['counts']
    assert len(reservations) == 2
    document.unlink()
    assert reader.build_index(cold,fixed,state,reserve=reserve)['counts'] == original['counts']
    assert len(reservations) == 3


def test_finmind_remount_rejects_changed_rows_even_if_index_identity_matches(tmp_path):
    from stockagent.data_sync import finmind_history_reader as reader
    from stockagent.data_sync.desync_snapshots import SnapshotError

    source, cold, state = (tmp_path / name for name in ('source', 'D', 'E'))
    state.mkdir(mode=0o700)
    for prefix in reader.SCOPES:
        file = source / prefix / 'leaf'
        file.parent.mkdir(parents=True)
        file.write_bytes(b'fixed content')
    fixed = packed.publish_packed_snapshot(cold, reader.DATASET, source, node_id='test')
    original = reader.build_index(cold, fixed, state)
    document = state / (fixed.manifest_sha256 + '.json')
    index = document.with_suffix('.sqlite')
    index.chmod(0o600)
    with closing(sqlite3.connect(index)) as connection, connection:
        connection.execute('UPDATE entries SET body=? WHERE path=?', (b'{}', reader.SCOPES[0] + '/leaf'))
    index.chmod(0o400)
    forged_generation = list(reader._signature(index))
    forged_generation[0] += 1
    document.write_text(json.dumps({**original, 'index_generation': forged_generation}))
    with pytest.raises(SnapshotError, match='index row differs'):
        reader.build_index(cold, fixed, state)
    assert not document.with_suffix('.mount-proof.json').exists()


def test_C_history_resumes_verified_shards_and_rechecks_D_at_handoff(tmp_path, monkeypatch):
    from stockagent.data_sync import finmind_history_reader as reader
    from stockagent.data_sync import workspace_relocation

    cold, state, source = (tmp_path/name for name in ('D', 'E', 'source'))
    state.mkdir(mode=0o700)
    for prefix in reader.SCOPES:
        leaf = source/prefix/'symbol'/'nested'/'file'
        leaf.parent.mkdir(parents=True)
        leaf.write_bytes(prefix.encode())
    fixed = packed.publish_packed_snapshot(cold, reader.DATASET, source, node_id='test')
    reader.build_index(cold, fixed, state)
    document = state/(fixed.manifest_sha256+'.json')
    with pytest.raises(packed.SnapshotError, match='readonly bind'):
        reader.compare_C(cold, fixed, document, source, workers=1)
    monkeypatch.setattr(reader, '_readonly_tree', lambda p: p in [source/item for item in reader.SCOPES])
    events = []
    def progress(event):
        # An unrelated D writer can acquire its original exclusive fence while C is scanning.
        with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock'):
            events.append(event)

    first = reader.compare_C(cold, fixed, document, source, workers=2, progress=progress)
    assert all(row['files'] == 1 and row['directories'] == 2 for row in first.values())
    assert events[-1]['checkpoint_reused_files'] == 0
    with monkeypatch.context() as warm:
        warm.setattr(workspace_relocation, 'digest', lambda *_a, **_kw: pytest.fail('reread unchanged payload'))
        assert reader.compare_C(cold, fixed, document, source, workers=1, progress=progress) == first
        assert events[-1]['checkpoint_reused_files'] == 3
    file = source/reader.SCOPES[0]/'symbol'/'nested'/'file'
    file.write_bytes(b'x' * file.stat().st_size)
    with pytest.raises(packed.SnapshotError, match='differs from its fixed D SHA'):
        reader.compare_C(cold, fixed, document, source, workers=1)
    file.write_bytes(reader.SCOPES[0].encode())
    original = fixed.manifest['archive']['objects'][0]
    def touch_object(_):
        os.utime(cold/original['relpath'], None)
    with pytest.raises(packed.SnapshotError, match='fixed D generation changed'):
        reader.compare_C(cold, fixed, document, source, workers=1, progress=touch_object)


def test_finmind_complement_reads_pinned_old_receipts_through_E_and_preserves_new_head(tmp_path, monkeypatch):
    import hashlib
    from contextlib import nullcontext
    from types import SimpleNamespace
    from downloader import download_finmind_complement as complement
    from stockagent.data_sync import finmind_history_reader as reader, provider_workspace, packed_retention

    repo, workspace, primary = (tmp_path/name for name in ('repo','E','D'))
    cold = primary/'.local-state/private-history'
    state = workspace/'migration'/reader.STATE
    state.mkdir(parents=True, mode=0o700)
    registry = tmp_path/'retention'
    (registry/'research-pins').mkdir(parents=True, mode=0o700)
    (registry/packed_retention.RESEARCH_PIN_MARKER).write_text(json.dumps(
        {'contract':packed_retention.RESEARCH_PIN_CONTRACT,'schema_version':1}))
    monkeypatch.setattr(reader, 'RETENTION', registry)
    monkeypatch.setattr(provider_workspace, 'ROOT', repo)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda:{'mount_point':str(workspace),'cold_root':str(primary)})
    monkeypatch.setattr(workspace_volume, 'check', lambda **_: True)
    monkeypatch.setattr(reader, 'reserve_E', lambda *_, **__: nullcontext())
    task = SimpleNamespace(dataset='USStockPriceMinute', data_id='AAPL', partition='2024-01-02')
    symbol = hashlib.sha256(b'AAPL').hexdigest()[:12]
    archived = tmp_path/'archived'
    raw = b'{"rows":42}\n'
    for prefix in reader.SCOPES:
        file = archived/prefix/symbol/'2024-01-02.json'
        file.parent.mkdir(parents=True)
        file.write_bytes(raw)
    fixed = packed.publish_packed_snapshot(cold, reader.DATASET, archived, node_id='test')
    reader.build_index(cold, fixed, state)
    reader.retain_reader_version(cold, fixed)
    owner = repo/'data_finmind/complement'
    owner.mkdir(parents=True)
    assert complement._prior_receipt_bytes(owner, task) == raw
    scope = owner/'receipts/USStockPriceMinute'
    scope.mkdir(parents=True)
    with monkeypatch.context() as mounted:
        mounted.setattr(reader, '_readonly_tree', lambda _: True)
        mounted.setattr(provider_workspace, 'load', lambda:{'providers':{'finmind':{'backup':str(tmp_path/'old-C')}}})
        assert complement._prior_receipt_bytes(owner, task) == raw
        mounted.setattr(provider_workspace, 'load', lambda:{'providers':{'finmind':{'backup':str(owner.parent)}}})
        assert complement._prior_receipt_bytes(owner, task) is None
    assert not list(state.glob('finmind-history-read-*'))
    task.partition = '2024-01-03'
    assert complement._prior_receipt_bytes(owner, task) is None
    task.partition = '2024-01-02'
    current = complement._task_receipt_path(owner,task,writing=True)
    current.parent.mkdir(parents=True)
    current.write_bytes(b'{"rows":43}')
    assert complement._prior_receipt_bytes(owner,task) == current.read_bytes()
    current.unlink()
    current.symlink_to('missing')
    with pytest.raises(complement.SourceError, match='receipt_history_corrupt'):
        complement._prior_receipt_bytes(owner,task)
    current.unlink()
    name = f'{reader.SCOPES[1]}/{symbol}/2024-01-02.json'
    original = next(row for row in packed._iter_inventory(cold, fixed.manifest) if row['path'] == name)
    obj = next(item for item in fixed.manifest['archive']['objects']
               if item['sha256'] == original['storage']['object_sha256'])
    (cold/obj['relpath']).unlink()
    with pytest.raises((OSError, packed.SnapshotError)):
        complement._prior_receipt_bytes(owner,task)


def test_scheduled_finmind_publication_reuses_owner_sample_with_its_own_byte_guard(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from stockagent.data_sync import acquisition_capacity_sampler, provider_workspace

    root = tmp_path / 'data_finmind'
    owner = root / 'complement'
    owner.mkdir(parents=True)
    monkeypatch.setattr(provider_workspace, 'check_path', lambda _root: {'state': 'active'})
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {'mount_point': str(tmp_path)})
    monkeypatch.setattr(acquisition_capacity_sampler, 'AcquisitionCapacitySampler',
                        lambda *_a, **_kw: pytest.fail('owner sample needs no second probe'))
    sample = {'state': 'admitted', 'physical_free_bytes': 300, 'minimum_free_bytes': 100}
    sampler = SimpleNamespace(root=owner, sample=lambda: sample)
    with working_parquet.use_source_owner_capacity(owner, sampler):
        assert working_parquet.admit_source_growth(root, 199, wait_for_sample=False)['state'] == 'admitted'
        deferred = working_parquet.admit_source_growth(root, 201, wait_for_sample=False)
        assert deferred['state'] == 'deferred' and deferred['reason'] == 'physical_backing_reserve'
        sample.update(state='deferred', reason='capacity_sample_expired')
        assert working_parquet.admit_source_growth(root, 1, wait_for_sample=False)['reason'] == 'capacity_sample_expired'


def _free_day(root, day, value):
    from datetime import datetime, UTC
    from downloader import download_finmind_free as free

    rows = [{'date': f'{day} {s // 3600:02}:{s // 60 % 60:02}:{s % 60:02}', 'TAIEX': value}
            for s in range(9 * 3600, 13 * 3600 + 30 * 60 + 1, 5)]
    return free._record_session(root, 'TaiwanVariousIndicators5Seconds', day, rows,
                                now=datetime(2026, 10, 20, 12, value, tzinfo=UTC))


def _proof_entry(path, root):
    import hashlib
    info = path.lstat()
    entry = packed._SourceEntry(path.relative_to(root).as_posix(), 'file', info.st_mode & 0o777, info.st_size,
                                source_stat=source_seals.generation(info))
    return entry, {'size': info.st_size, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def test_free_published_days_reuse_only_unchanged_and_restore_both_versions(tmp_path, enrolled_source, monkeypatch):
    from datetime import date
    import pyarrow.parquet as pq

    root, index = enrolled_source
    cold = tmp_path / 'D'
    monkeypatch.setattr(packed, '_NATIVE_IMMUTABLE_ROOTS', frozenset({cold}))
    kept = _free_day(root, date(2026, 10, 15), 1)
    prior = _free_day(root, date(2026, 10, 16), 2)
    source = root / 'market_intraday'
    changed = root / prior['parquet_path']
    before = changed.lstat()
    first = packed.publish_packed_snapshot(cold, 'feed', source, node_id='test', pack_layout='source-dataset-v1')
    now = _free_day(root, date(2026, 10, 16), 3)
    assert now['parquet_path'] == prior['parquet_path'] and now['sha256'] != prior['sha256']
    assert not before.st_mode & 0o222 and changed.lstat().st_ino != before.st_ino
    with closing(sqlite3.connect(index)) as db:
        assert db.execute('SELECT count(*) FROM writer_commits').fetchone() == (3,)
        assert db.execute('SELECT count(*) FROM free_stamps').fetchone() == (2,)
        assert db.execute('SELECT sha FROM free_stamps WHERE path=?',
                          (os.fsencode(now['parquet_path']),)).fetchone() == (now['sha256'],)
        assert not db.execute('PRAGMA foreign_key_check').fetchall()
    events = []
    second = packed.publish_packed_snapshot(cold, 'feed', source, pack_layout='source-dataset-v1',
        require_previous_files_present=True, expected_incremental_base=(first.manifest['snapshot_id'],
        first.manifest_sha256), progress=events.append)
    assert second.manifest['archive']['producer_seal_reuse'] == {
        'files': 1, 'logical_bytes': kept['parquet_size_bytes']}
    assert any(event.get('producer_seal_reused_files') == 1 for event in events)
    for release, expected in ((first, 2), (second, 3)):
        assert packed.verify_packed_snapshot(cold, release, reconstruct_all=True)['independently_reconstructed_files'] == 2
        restored = packed.fetch_packed_snapshot(cold, tmp_path / 'restore', release)
        rows = pq.ParquetFile(restored / changed.relative_to(source)).read()
        assert set(rows['TAIEX'].to_pylist()) == {expected}


def test_free_master_sealed_retry_idempotent_replay_and_old_writer(enrolled_source):
    from datetime import datetime, UTC
    from downloader import download_finmind_free as free
    from downloader.artifact_io import atomic_write_json

    root, index = enrolled_source
    value = free._record_master(root, [{'stock_id': '2330'}], now=datetime(2026, 10, 20, tzinfo=UTC))
    path = root / value['parquet_path']
    receipt = root / 'receipts' / free.MASTER_DATASET / '2026-10-20.json'
    seal = source_seals.hash_sealed_member(path)
    entry, hint = _proof_entry(path, root)
    original = index.read_bytes()
    assert source_seals.index_finmind_receipt(root, receipt, value, sealed=seal)
    assert original == index.read_bytes()
    with ExitStack() as stack:
        reader = source_seals.open_source_seals(stack, root)
        rows = list(packed._publication_file_routes(root, [entry], None, previous=None,
            file_chunk_bytes=None, file_chunking='fixed-v1', loose_file_threshold_bytes=2**20,
            native_d_io=False, previous_hint_lookup=lambda _: None, retry_hint_lookup=lambda _: hint,
            source_seals=reader))
        assert rows[0][4] and reader.reused_members == 1
    changed = {**value, 'rows': 9}
    atomic_write_json(receipt, changed)
    assert source_seals.index_finmind_receipt(root, receipt, changed)
    with closing(sqlite3.connect(index)) as db:
        assert db.execute('SELECT count(*) FROM writer_commits').fetchone() == (2,)
        assert db.execute('SELECT count(*) FROM free_stamps').fetchone() == (1,)


@pytest.mark.parametrize('damage', ['same_size', 'same_bytes_new_inode', 'hardlink', 'symlink',
                                    'writable', 'prior', 'missing', 'bad_boot', 'control', 'override'])
def test_free_reject_stale_or_ineligible_stamp(enrolled_source, damage):
    from datetime import date

    root, index = enrolled_source
    value = _free_day(root, date(2026, 10, 15), 1)
    path = root / value['parquet_path']
    entry, hint = _proof_entry(path, root)
    old = path.stat()
    if damage == 'same_size':
        path.chmod(0o600)
        with path.open('r+b') as out:
            out.write(b'BAD!')
        path.chmod(old.st_mode & 0o777)
        os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
    elif damage == 'same_bytes_new_inode':
        other = root / 'other'
        other.write_bytes(path.read_bytes())
        other.chmod(old.st_mode & 0o777)
        os.utime(other, ns=(old.st_atime_ns, old.st_mtime_ns))
        os.replace(other, path)
    elif damage == 'hardlink':
        os.link(path, root / 'another')
    elif damage == 'symlink':
        other = root / 'other'
        os.replace(path, other)
        path.symlink_to(other)
    elif damage == 'writable':
        path.chmod(0o600)
    elif damage == 'prior':
        hint['sha256'] = '0' * 64
    elif damage == 'missing':
        with closing(sqlite3.connect(index)) as db, db:
            db.execute('DELETE FROM writer_commits')
    elif damage == 'control':
        entry.atomic_json_control = True
    elif damage == 'override':
        entry.read_path = path
    with ExitStack() as stack:
        reader = source_seals.open_source_seals(stack, root)
        if damage == 'bad_boot':
            reader.boot = 'other'
        assert not reader.match(entry, hint)  # old census
        entry.source_stat = source_seals.generation(path.lstat())
        assert not reader.match(entry, hint)
        assert reader.reused_members == 0


def test_free_optional_stamp_failure_rolls_back_whole_delta(enrolled_source):
    from datetime import date
    from downloader.artifact_io import atomic_write_json

    root, index = enrolled_source
    value = _free_day(root, date(2026, 10, 15), 1)
    receipt = root / 'receipts' / value['dataset'] / '2026-10-15.json'
    path = root / value['parquet_path']
    stale = source_seals.hash_sealed_member(path)
    changed = {**value, 'rows': 9}
    atomic_write_json(receipt, changed)
    assert not source_seals.index_finmind_receipt(root, receipt, value, sealed=stale)
    os.link(path, root / 'another')
    assert not source_seals.index_finmind_receipt(root, receipt, changed, sealed=stale)
    with closing(sqlite3.connect(index)) as db, db:
        assert db.execute('SELECT count(*) FROM writer_commits').fetchone() == (1,)
        db.execute("CREATE TRIGGER stop BEFORE INSERT ON free_stamps BEGIN SELECT RAISE(ABORT,'stop'); END")
    day = _free_day(root, date(2026, 10, 16), 2)
    assert (root / day['parquet_path']).is_file()
    with closing(sqlite3.connect(index)) as db:
        assert db.execute('SELECT count(*) FROM writer_commits').fetchone() == (1,)
        assert db.execute('SELECT count(*) FROM free_stamps').fetchone() == (1,)


def test_only_exact_declared_immutable_generation_can_match(enrolled_source):
    root, index = enrolled_source
    result = _write_stream(root, [1, 2, 3, 4])
    path = Path(result['immutable_manifest'])
    entry, hint = _proof_entry(path, root)
    pointer, _ = _proof_entry(root / 'series.parquet.manifest.json', root)
    with ExitStack() as stack:
        reader = source_seals.open_source_seals(stack, root)
        assert reader.match(entry, hint)
        assert not reader.match(pointer, hint)
        assert not reader.match(entry, {**hint, 'sha256': '0' * 64})
        entry.atomic_json_control = True
        assert not reader.match(entry, hint)
    with closing(sqlite3.connect(index)) as db, db:
        db.execute('UPDATE batches SET manifest_sha=?', ('f' * 64,))
    entry.atomic_json_control = False
    with ExitStack() as stack:
        assert not source_seals.open_source_seals(stack, root).match(entry, hint)
