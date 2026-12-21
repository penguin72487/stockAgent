"""An abandoned pack is a routing hint, never a source/recovery acceptance."""
from contextlib import nullcontext
import hashlib
import os
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from stockagent.data_sync import dataset_migration as migration
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packing_checkpoint import (
    CATALOG_SEAL_CONTRACT, SealedPackHints, SourceCensusCheckpoint, installed_catalog_seal,
    retire_abandoned_pack_work,
)


def test_sealed_member_index_round_trips_the_exact_pack_identity():
    with SealedPackHints.member_index(1024**2) as index:
        index._spill()
        for name in ('parquet/date=2026-12-07/part.parquet', '研究/帶有"引號".json'):
            original = {'path': name, 'kind': 'file', 'size': 42, 'mode': 0o644, 'sha256': 'a'*64,
                        'storage': {'kind': 'pack', 'member': name, 'object_sha256': 'b'*64}}
            index.upsert(original)
            assert index.take_file_hint(name) == original
            replacement = {**original, 'storage': {**original['storage'], 'object_sha256': 'c'*64}}
            index.upsert(replacement)
            assert index.take_file_hint(name) == replacement
        assert len(index) == 2


def test_pack_scratch_retirement_preserves_seals_and_active_owners(tmp_path, monkeypatch):
    from stockagent.data_sync import materialized_cache, packing_checkpoint

    cold, workspace = tmp_path/'D', tmp_path/'E'
    public, private = (workspace/'build'/name for name in ('packed', 'private-packed'))
    for root in (public, private):
        root.mkdir(parents=True)
    old = public/('pack-0000-'+'a'*32+'.partial')
    inventory = public/('inventory-'+'c'*32+'.partial')
    pending = private/('blob-'+'b'*32+'.partial')
    closed = public/('x-'+'a'*64+'.sealed-pack')
    ordinary = public/'unknown.partial'
    for path in (old, inventory, pending, closed, ordinary):
        path.write_bytes(b'payload')
    alias = public/('blob-'+'a'*32+'.partial')
    alias.symlink_to(closed)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_a, **_kw: [])
    guard = lambda: None
    dry = retire_abandoned_pack_work(workspace, cold, apply=False, guard=guard)
    assert dry['files_eligible'] == 3 and dry['files_removed'] == 0
    lock = cold/'.local-state/private-history/.local-state/locks/publish-retention-global.lock'
    with packed._try_publication_lock(lock, shared=True):
        result = retire_abandoned_pack_work(workspace, cold, apply=True, guard=guard)
    assert result['files_removed'] == 2 and result['deferred_scopes'] == 1
    assert not old.exists() and not inventory.exists()
    assert all(path.exists() for path in (pending, closed, ordinary, alias))

    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_a, **_kw: ['active'])
    result = retire_abandoned_pack_work(workspace, cold, apply=True, guard=guard)
    assert result['files_removed'] == 0 and result['deferred_scopes'] == 1 and pending.exists()
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_a, **_kw: [])
    monkeypatch.setattr(packing_checkpoint, '_boot_time_ns', lambda: pending.stat().st_ctime_ns+1)
    with packed._try_publication_lock(lock, shared=True):
        result = retire_abandoned_pack_work(workspace, cold, apply=True, guard=guard)
    assert result['files_removed'] == 1 and not pending.exists()


def test_installed_catalog_seal_releases_only_the_exact_attempt_allocation(tmp_path):
    from stockagent.data_sync.stream_repack import _signature

    operation, cold = tmp_path/'operation', tmp_path/'cold'
    receipts = operation/'sealed-installs'
    receipts.mkdir(parents=True)
    dataset = 'finmind-free'
    attempt = 'a'*32
    digest = 'b'*64
    pack = cold/packed._object_relpath('packs', digest, '.zip')
    pack.parent.mkdir(parents=True)
    pack.write_bytes(b'encoded')
    proof = {'dataset':dataset, 'encoded_sha256':digest, 'hint_sha256':'c'*64,
             'bytes':7, 'D_signature':_signature(pack), 'attempt_id':attempt}
    status_path = receipts/(dataset+'.json')
    proof_path = receipts/(digest+'.json')
    status = {**proof, 'contract':CATALOG_SEAL_CONTRACT, 'state':'installed', 'total_bytes':7,
              'independently_verified_D':True}
    status_path.write_text(json.dumps(status))
    assert installed_catalog_seal(operation, cold, dataset, attempt, 7) is None
    proof_path.write_text(json.dumps({**proof, 'contract':CATALOG_SEAL_CONTRACT+'.object'}))
    assert installed_catalog_seal(operation, cold, dataset, 'd'*32, 7) is None
    assert installed_catalog_seal(operation, cold, dataset, attempt, 8) is None
    assert installed_catalog_seal(operation, cold, dataset, attempt, 7) == {
        'encoded_sha256':digest, 'bytes':7, 'attempt_id':attempt,
    }
    status_path.unlink()
    assert installed_catalog_seal(operation, cold, dataset, attempt, 7) is None
    assert installed_catalog_seal(operation, cold, dataset, attempt, 7, expected_sha256=digest) == {
        'encoded_sha256':digest, 'bytes':7, 'attempt_id':attempt,
    }
    assert installed_catalog_seal(operation, cold, dataset, 'e'*32, 7, expected_sha256=digest) is None
    modern = receipts/f'{dataset}-{attempt}-{digest}.json'
    modern.write_bytes(proof_path.read_bytes())
    proof_path.write_text(json.dumps({**proof, 'attempt_id':'e'*32,
                                      'contract':CATALOG_SEAL_CONTRACT+'.object'}))
    assert installed_catalog_seal(operation, cold, dataset, attempt, 7, expected_sha256=digest) is not None
    assert installed_catalog_seal(operation, cold, dataset, 'e'*32, 7, expected_sha256=digest) is not None
    pack.unlink()
    pack.write_bytes(b'different')
    assert installed_catalog_seal(operation, cold, dataset, attempt, 7, expected_sha256=digest) is None


@pytest.fixture(params=['private', 'shared'])
def fixture(tmp_path, monkeypatch, request):
    source, primary = tmp_path / 'source', tmp_path / 'cold'
    source.mkdir()
    for index in range(13):
        (source / f'{index:03}.txt').write_bytes(f'{index},-2.5,NULL,股\n'.encode())
    packed.initialize_packed_layout(primary, node_id='test')
    policy = {'private_history': {'enabled': True, 'relative_root': '.local-state/private-history',
              'shared_export': False, 'nas_export': False, 'source_retirement': False}}
    private = request.param == 'private'
    cold = migration.private_history_root(primary, policy) if private else primary
    root = tmp_path / 'journal/sealed-pack-checkpoints/example'
    monkeypatch.setattr(packed, 'MAX_PACK_MEMBERS', 4)
    def hints():
        return SealedPackHints(root, cold, source, 'example')
    def publish(index):
        return packed.publish_packed_snapshot(cold, 'example', source, node_id='test',
            pack_buckets=1, file_chunk_bytes=1024, private_observation_cohort=private,
            sealed_pack_hints=index, batch_directory_fsync=True)
    return source, cold, root, hints, publish


def abort_after_first_pack(fixture, monkeypatch):
    source, cold, root, hints, publish = fixture
    original = packed._write_pack
    calls = []
    def crash(*args, **options):
        if calls:
            raise SystemExit('simulated process interruption')
        calls.append(True)
        return original(*args, **options)
    with monkeypatch.context() as patch:
        patch.setattr(packed, '_write_pack', crash)
        with pytest.raises(SystemExit, match='process interruption'):
            publish(hints())
    records = list(root.glob('*.json'))
    assert len(records) == 1
    assert not list((cold / 'heads/example').glob('*.json'))
    return records[0]


@pytest.mark.parametrize('change', [None, 'revise', 'delete', 'add', 'mode'])
def test_retry_rehashes_originals_reuses_only_exact_sealed_members_and_restores_all(
        fixture, monkeypatch, tmp_path, change):
    source, cold, root, hints, publish = fixture
    record = abort_after_first_pack(fixture, monkeypatch)
    document = json.loads(record.read_bytes())
    first = source / document['files'][0]['path']
    if change == 'revise':
        first.write_bytes(b'revised source value, not the cached value')
    elif change == 'delete':
        first.unlink()
    elif change == 'add':
        (source / 'new.txt').write_bytes(b'new observation')
    elif change == 'mode':
        first.chmod(0o640)
    hashed, written = [], []
    original_hash, original_write = packed._hash_source_entry, packed._write_pack
    def full_hash(root, entry, **options):
        hashed.append(entry.path)
        return original_hash(root, entry, **options)
    def writer(root, entries, target, **options):
        written.extend(row.path for row in entries)
        return original_write(root, entries, target, **options)
    monkeypatch.setattr(packed, '_hash_source_entry', full_hash)
    monkeypatch.setattr(packed, '_write_pack', writer)
    index = hints()
    selected = publish(index)
    expected = {row['path'] for row in document['files'] if (source / row['path']).exists()}
    assert set(hashed) == expected  # Including a same-size/mode/stale hint.
    reused = expected - ({first.name} if change == 'revise' else set())
    assert not (set(written) & reused)
    assert selected.manifest['archive']['reused_files'] == len(reused)
    proof = packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)
    assert proof['independently_reconstructed_files'] == len(list(source.iterdir()))
    restored = packed.fetch_packed_snapshot(cold, tmp_path / 'restored', selected)
    assert {p.name: p.read_bytes() for p in source.iterdir()} == {
        p.name: p.read_bytes() for p in restored.iterdir()}
    assert first.exists() is (change != 'delete')
    if change == 'mode':
        assert (restored / first.name).stat().st_mode & 0o777 == 0o640


@pytest.mark.parametrize('problem', ['corrupt-json', 'deep-json', 'wrong-binding', 'missing-object', 'fifo'])
def test_bad_or_missing_hint_is_preserved_but_never_blocks_fresh_raw_publication(
        fixture, monkeypatch, problem):
    import os
    source, cold, root, hints, publish = fixture
    record = abort_after_first_pack(fixture, monkeypatch)
    document = json.loads(record.read_bytes())
    if problem == 'corrupt-json':
        record.write_bytes(b'broken JSON retained as evidence')
    elif problem == 'deep-json':
        record.unlink()
        raw = b'[' * 2000 + b'0' + b']' * 2000
        record = root / (hashlib.sha256(raw).hexdigest() + '.json')
        record.write_bytes(raw)
    elif problem == 'wrong-binding':
        document['binding']['source'] = '/another/source'
        record.unlink()  # Only generated fixture metadata, never production.
        raw = packed._canonical_json_bytes(document)
        record = root / (hashlib.sha256(raw).hexdigest() + '.json')
        record.write_bytes(raw)
    elif problem == 'missing-object':
        (cold / document['object']['relpath']).unlink()
    else:
        record.unlink()
        os.mkfifo(record)
    index = hints()
    selected = publish(index)
    assert record.exists()
    assert index.statistics['missing_objects' if problem == 'missing-object' else 'rejected'] > 0
    assert index.statistics['objects_loaded'] == 0
    assert selected.manifest['archive']['reused_files'] == 0
    assert packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)['independently_reconstructed_files'] == 13


def test_corrupt_cas_object_is_not_blessed_by_hint_or_current_source_hash(fixture, monkeypatch):
    source, cold, root, hints, publish = fixture
    record = abort_after_first_pack(fixture, monkeypatch)
    item = json.loads(record.read_bytes())['object']
    path = cold / item['relpath']
    path.write_bytes(b'X' * path.stat().st_size)
    selected = publish(hints())
    with pytest.raises(SnapshotError, match='checksum'):
        packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)
    assert len(list(source.iterdir())) == 13


def test_hint_cannot_be_enabled_for_other_source_or_dataset_authority(fixture, tmp_path):
    source, cold, root, hints, publish = fixture
    with pytest.raises(SnapshotError, match='original source/authority'):
        packed.publish_packed_snapshot(cold, 'different', source, sealed_pack_hints=hints())
    wrong = SealedPackHints(tmp_path / 'other-journal', cold, tmp_path / 'another-source', 'example')
    with pytest.raises(SnapshotError, match='original source/authority'):
        publish(wrong)


def test_hint_member_names_require_the_canonical_spelling_even_if_zip_member_agrees(fixture, monkeypatch):
    _, _, _, hints, _ = fixture
    doc = json.loads(abort_after_first_pack(fixture, monkeypatch).read_bytes())
    member = doc['files'][0]
    for name in ('', '/absolute', 'a//b', 'a/', './b', 'a/../b', 'a\0b'):
        member['path'] = member['storage']['member'] = name
        with pytest.raises(SnapshotError,match='member/order/storage'):
            hints()._validate(doc)


def test_hint_root_cannot_redirect_or_become_shared(fixture, tmp_path):
    source, cold, root, hints, publish = fixture
    index = hints()
    root.chmod(0o755)
    with pytest.raises(SnapshotError, match='authority changed'):
        index.load_into(None, {})
    with pytest.raises(SnapshotError, match='owner/permissions'):
        hints()
    alias = tmp_path / 'alias'
    alias.symlink_to(root, target_is_directory=True)
    with pytest.raises(SnapshotError, match='real private journal'):
        SealedPackHints(alias, cold, source, 'example')


def test_hint_progress_and_capacity_failures_keep_valid_evidence(fixture):
    from stockagent.data_sync.packed_metadata import MetadataWorkspaceCapacity

    _, _, _, hints, publish = fixture
    publish(hints())
    observer = hints()
    events = []
    observer.load_into(None, {}, progress=lambda done, total: events.append((done, total)))
    assert events[0] == (0, 4) and events[-1] == (4, 4)

    def no_space(_row):
        raise MetadataWorkspaceCapacity(1, 2, 3)

    with pytest.raises(MetadataWorkspaceCapacity):
        observer.load_into(SimpleNamespace(upsert=no_space), {})
    assert observer.statistics['rejected'] == 0


@pytest.mark.parametrize(('dataset','root_name','partitioned'), [
    ('local-bybit','data_bybit',True), ('finlab-research','data_finlab',False),
    ('local-openbb','data_openBB',False), ('news-fulltext-local','data_news_fulltext',False),
    ('local-tw-index-futures','data_tw_index_futures',False), ('local-tw-futures','data_tw_futures',False),
    ('local-tw-index-derivatives-ticks','data_tw_index_derivatives_ticks',False), ('local-tw-minute','data_tw_minute',False),
    ('local-tw-public','data_tw_public',False), ('local-free-public','data_free_public',False),
    ('taifex-rule-history','rules',False), ('tej-research','data_tej',False)])
def test_incremental_retry_reopens_E_census_and_installs_exact_seal(tmp_path, monkeypatch, dataset, root_name, partitioned):
    from stockagent.data_sync import packed_metadata

    source, primary = tmp_path/root_name, tmp_path/'cold'
    source.mkdir()
    (source/'original.txt').write_bytes(b'previous authoritative data')
    packed.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled':True, 'relative_root':'.local-state/private-history', 'shared_export':False,
        'nas_export':False, 'source_retirement':False}})
    kwargs = dict(node_id='test', private_partitioned_heads=partitioned, private_observation_cohort=True,
                  private_atomic_json_controls=partitioned or dataset=='finlab-research', pack_buckets=1)
    original = packed.publish_packed_snapshot(cold, dataset, source, **kwargs)
    for index in range(4):
        (source/f'{index}.txt').write_bytes(f'new observation {index}'.encode())
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 2)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))

    def publish():
        with SourceCensusCheckpoint(tmp_path/'checkpoint', lambda _, size: nullcontext(size)) as census:
            result = packed.publish_packed_snapshot(cold, dataset, source, **kwargs,
                local_census_turn=lambda _:nullcontext(), census_checkpoint=census,
                sealed_pack_hints=SealedPackHints(tmp_path/'hints', cold, source, dataset),
                write_admission=lambda size:nullcontext(size))
            assert len(census.retirement_targets()) == 2
            return result

    install = packed._install_immutable_object
    def interrupted(root, temporary, final, **options):
        if final.suffix == '.zip':
            assert temporary.name.endswith('.sealed-pack')
            raise migration._PublicationObjectCapacity(temporary.stat().st_size, 0, 0)
        return install(root, temporary, final, **options)

    with monkeypatch.context() as patch:
        patch.setattr(packed, '_install_immutable_object', interrupted)
        with pytest.raises(migration._PublicationObjectCapacity):
            publish()
    assert packed.resolve_latest_packed(cold, dataset).manifest_sha256 == original.manifest_sha256
    assert len(list((tmp_path/'hints').glob('*.json'))) == 1
    assert len(list(cold.glob('**/*.sealed-pack'))) == 1

    with monkeypatch.context() as patch:
        patch.setattr(packed, '_collect_entries', lambda *a, **k: pytest.fail('retry repeated the entire census'))
        patch.setattr(packed, '_write_pack', lambda *a, **k: pytest.fail('retry re-encoded the exact E seal'))
        result = publish()
    assert not list(cold.glob('**/*.sealed-pack'))
    assert result.manifest_sha256 != original.manifest_sha256
    assert packed.verify_packed_snapshot(cold, result, reconstruct_all=True)['independently_reconstructed_files'] == 5


def test_finmind_volatile_retry_reuses_only_matching_stable_json_descriptors(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_metadata

    source, primary = tmp_path/'data_finmind', tmp_path/'cold'
    receipts = source/'complement/receipts'
    receipts.mkdir(parents=True)
    stable, replaced = receipts/'stable.json', receipts/'replaced.json'
    stable.write_bytes(b'{"rows":1}')
    replaced.write_bytes(b'{"rows":2}')
    packed.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled':True, 'relative_root':'.local-state/private-history', 'shared_export':False,
        'nas_export':False, 'source_retirement':False}})
    kwargs = dict(node_id='test', private_observation_cohort=True, private_atomic_json_controls=True,
                  private_partitioned_heads=True, pack_buckets=1)
    packed.publish_packed_snapshot(cold, 'finmind-free', source, **kwargs)
    (source/'added').write_bytes(b'new data')
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    monkeypatch.setattr(packed, 'local_migration_metadata_ram_ready', lambda _: True)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    events = []
    monkeypatch.setattr(packed, '_finmind_index_budgets', lambda: (2*1024**2, 2*1024**2))
    def publish():
        with SourceCensusCheckpoint(tmp_path/'memory', lambda _, size: nullcontext(size),
                                    volatile_scope='same-operation') as memory:
            with SourceCensusCheckpoint(tmp_path/'checkpoint', lambda _, size: nullcontext(size),
                                        memory_checkpoint=memory) as checkpoint:
                return packed.publish_packed_snapshot(cold, 'finmind-free', source, **kwargs,
                    local_census_turn=lambda _: nullcontext(), census_checkpoint=checkpoint,
                    volatile_finmind_metadata=True, progress=events.append)

    def interrupt(*args, **kwargs):
        raise SnapshotError('interrupted after routing')
    with monkeypatch.context() as patch:
        patch.setattr(packed, '_install_immutable_object', interrupt)
        with pytest.raises(SnapshotError, match='interrupted after routing'):
            publish()
    assert any(event['stage'] == 'saving_cached_source_hashes' for event in events)
    info = replaced.stat()
    replacement = source/'tmp'
    replacement.write_bytes(b'{"rows":3}')
    os.utime(replacement, ns=(info.st_atime_ns, info.st_mtime_ns))
    replacement.replace(replaced)
    original = packed._read_atomic_json_control
    def observe(root, entry):
        assert not entry.path.endswith('stable.json')
        return original(root, entry)
    with monkeypatch.context() as patch:
        patch.setattr(packed, '_read_atomic_json_control', observe)
        publish()
    assert max(event.get('routed_receipts_reused', 0) for event in events) == 1
    restored = packed.fetch_packed_snapshot(cold, tmp_path/'restored', packed.resolve_latest_packed(cold, 'finmind-free'))
    assert (restored/'complement/receipts/stable.json').read_bytes() == stable.read_bytes()
    assert (restored/'complement/receipts/replaced.json').read_bytes() == replaced.read_bytes()


def test_finlab_volatile_checkpoint_reuses_source_sha_and_rejects_changed_generation(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_metadata

    source, primary = tmp_path/'data_finlab', tmp_path/'cold'
    source.mkdir()
    packed.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled':True, 'relative_root':'.local-state/private-history', 'shared_export':False,
        'nas_export':False, 'source_retirement':False}})
    original = source/'original.txt'
    original.write_bytes(b'original observation')
    kwargs = dict(node_id='test', private_observation_cohort=True, private_atomic_json_controls=True, pack_buckets=1)
    packed.publish_packed_snapshot(cold, 'finlab-research', source, **kwargs)
    for index in range(8):
        (source/f'{index}.txt').write_bytes(f'new observation {index}'.encode())
    (source/'control.json').write_bytes(b'{"current":2}')
    capture_root = tmp_path/'controls'
    capture_root.mkdir()
    capture = capture_root/'control.json'
    capture.write_bytes(b'{"current":1}')
    prepared = {'controls_staging':str(capture_root), 'controls':{capture.name: {
        'path':str(capture), 'bytes':capture.stat().st_size, 'sha256':packed.sha256_file(capture)}}}
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 2)
    monkeypatch.setattr(packed, 'local_migration_metadata_ram_ready', lambda _: True)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    events = []

    def publish(*, scope='original-operation'):
        migration._validate_prepared_controls(tmp_path/'preparation.json', prepared, reuse_generations=True)
        with SourceCensusCheckpoint(tmp_path/'checkpoint', lambda _, size: nullcontext(0),
                                    volatile_scope=scope) as census:
            return packed.publish_packed_snapshot(cold, 'finlab-research', source, **kwargs,
                local_census_turn=lambda _: nullcontext(), census_checkpoint=census,
                file_overrides={capture.name:capture},
                verified_file_overrides=prepared['validated_control_generations']['files'],
                sealed_pack_hints=SealedPackHints(tmp_path/'hints', cold, source, 'finlab-research'),
                write_admission=lambda size: nullcontext(size), progress=events.append)

    install = packed._install_immutable_object
    def D_full(root, temporary, final, **options):
        if final.suffix == '.zip':
            raise migration._PublicationObjectCapacity(temporary.stat().st_size, 0, 0)
        return install(root, temporary, final, **options)

    with monkeypatch.context() as patch:
        patch.setattr(packed, '_install_immutable_object', D_full)
        with pytest.raises(migration._PublicationObjectCapacity):
            publish()
    assert any(event['stage'] == 'saving_cached_source_hashes' for event in events)
    assert json.loads((tmp_path/'checkpoint/census.json').read_bytes())['summary']['routed_source_hashes'] is True
    replacement = capture_root/'replacement'
    replacement.write_bytes(capture.read_bytes())
    replacement.replace(capture)

    hash_original = packed._hash_source_entry
    def no_old_read(root, entry, **options):
        assert entry.path not in {original.name, capture.name}
        return hash_original(root, entry, **options)

    events.clear()
    with monkeypatch.context() as patch:
        patch.setattr(packed, '_collect_entries', lambda *a, **k: pytest.fail('retry repeated the source census'))
        patch.setattr(packed, '_hash_source_entry', no_old_read)
        patch.setattr(packed, '_write_pack', lambda *a, **k: pytest.fail('retry re-encoded a closed pack'))
        result = publish()
    assert any(event['stage'] == 'reading_cached_source_census' for event in events)
    assert max(event.get('source_hash_reused_files', 0) for event in events) == 2
    assert packed.verify_packed_snapshot(cold, result, reconstruct_all=True)['independently_reconstructed_files'] == 10

    changed = source/'new-original.txt'
    changed.write_bytes(b'a different observation')
    changed.replace(original)
    with pytest.raises(SnapshotError, match='source file changed'):
        publish()
    assert packed.resolve_latest_packed(cold, 'finlab-research').manifest_sha256 == result.manifest_sha256
    events.clear()
    newer = publish()
    assert any(event['stage'] == 'censusing_source' for event in events)
    assert newer.manifest_sha256 != result.manifest_sha256
    assert packed.verify_packed_snapshot(cold, newer, reconstruct_all=True)['independently_reconstructed_files'] == 10


@pytest.mark.parametrize('case', ('same', 'invalid', 'growth', 'shrink', 'redirect', 'replace_parquet', 'new'))
def test_finlab_intraday_ordered_hashing_retains_observation_fences(tmp_path, case):
    from concurrent.futures import ThreadPoolExecutor
    root = tmp_path / 'data_finlab'
    rows, prior = [], {}
    for i in range(70):
        is_json = i >= 32
        path = root / (f'intraday/receipts/tw_tick/{i}.json' if is_json
                       else f'intraday/objects/p-{i}.parquet')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'{"i":1}' if is_json else b'partition')
        rel = path.relative_to(root).as_posix()
        rows.append(packed._SourceEntry(path=rel, kind='file', size=path.stat().st_size, mode=0o600,
                    source_stat=packed._source_stat(path.stat()), atomic_json_control=is_json))
        prior[rel] = dict(sha256=packed.sha256_file(path), size=path.stat().st_size)
    summary = {'logical_bytes':sum(e.size for e in rows)}
    initial = dict(summary)
    if case in ('invalid', 'growth', 'shrink'):
        other = root / 'replacement'
        other.write_bytes(dict(invalid=b'{', growth=b'{"i":99999}', shrink=b'{}')[case])
        other.replace(path)
    if case == 'redirect':
        other = root / 'target'
        path.rename(other)
        path.symlink_to(other)
    if case == 'replace_parquet':
        other = root / 'replacement'
        other.write_bytes(b'partition')
        other.replace(root / rows[0].path)
    if case == 'new':
        prior.pop(rows[-1].path)
    with ThreadPoolExecutor(max_workers=4) as pool:
        reader = packed._AdaptiveHashReader(pool)
        reader.parallel_batches = 2
        routes = packed._publication_file_routes(root, rows, None, previous=object(),
            file_chunk_bytes=None, file_chunking='fixed-v1', loose_file_threshold_bytes=1024**2,
            native_d_io=False, previous_hint_lookup=prior.get, local_hash_pool=reader,
            finlab_summary=summary)
        if case in ('invalid', 'redirect', 'replace_parquet'):
            with pytest.raises((SnapshotError, OSError, ValueError)):
                list(routes)
            assert initial == summary
            return
        result = list(routes)
    assert [r[0].path for r in result] == [r.path for r in rows]
    assert all(r[4] and r[0].sha256 == packed.sha256_file(root/r[0].path) for r in result
               if r[0].path in prior)
    assert sum((root/r.path).stat().st_size for r in rows) == summary['logical_bytes']
    assert reader.overlapped_members == len(prior)
    if case == 'new':
        assert result[-1][2] and not result[-1][4] and not rows[-1].sha256


def test_finlab_prepared_control_sha_reuse_keeps_exact_generation(tmp_path, monkeypatch):
    stage = tmp_path/'stage'
    stage.mkdir()
    capture = stage/'part.parquet'
    capture.write_bytes(b'original frozen bytes')
    receipt = tmp_path/'preparation.json'
    prepared = {'controls_staging':str(stage), 'controls':{capture.name: {
        'path':str(capture), 'bytes':capture.stat().st_size, 'sha256':packed.sha256_file(capture)}}}
    migration._validate_prepared_controls(receipt, prepared, reuse_generations=True)
    old_info = capture.stat()
    events = []
    with monkeypatch.context() as patch:
        patch.setattr(hashlib, 'file_digest', lambda *a, **k: pytest.fail('already verified and unchanged'))
        migration._validate_prepared_controls(receipt, prepared, reuse_generations=True, progress=events.append)
    assert events[-1]['prepared_control_reused_bytes'] == old_info.st_size
    capture.write_bytes(b'x' * old_info.st_size)
    os.utime(capture, ns=(old_info.st_atime_ns, old_info.st_mtime_ns))
    with pytest.raises(SnapshotError, match='prepared private control bytes changed'):
        migration._validate_prepared_controls(receipt, prepared, reuse_generations=True)


def test_finmind_frozen_control_retry_preserves_preparation_sha_and_only_hashes_changed_files(tmp_path, monkeypatch):
    staging = tmp_path/'frozen'
    staging.mkdir()
    frozen = staging/'event.json'
    frozen.write_bytes(b'fixed event')
    frozen_stat = frozen.stat()
    prepared = {'controls_staging': str(staging), 'controls': {frozen.name: {
        'path': str(frozen), 'bytes': frozen_stat.st_size, 'sha256': packed.sha256_file(frozen)}}}
    manifest = tmp_path/'prepared.json'
    migration.atomic_write_json(manifest, prepared)
    original = manifest.read_bytes()
    index = SourceCensusCheckpoint(tmp_path/'volatile', lambda *_: nullcontext(), volatile_scope='operation-1')
    events = []
    def validate():
        migration._validate_prepared_controls(manifest, prepared, reuse_generations=False,
                                             volatile_proofs=index, progress=events.append)

    validate()
    assert events[-1]['prepared_control_reused_files'] == 0
    with monkeypatch.context() as patch:
        patch.setattr(hashlib, 'file_digest', lambda *_: pytest.fail('identical control reread'))
        validate()
    assert events[-1]['prepared_control_reused_files'] == 1
    index.volatile_scope = 'another-checkpoint'
    validate()
    assert events[-1]['prepared_control_reused_files'] == 0
    (index.root/'frozen-controls.proof').write_bytes(b'corrupt')
    validate()
    assert events[-1]['prepared_control_reused_files'] == 0
    frozen.write_bytes(b'false event')
    os.utime(frozen, ns=(frozen_stat.st_atime_ns, frozen_stat.st_mtime_ns))
    with pytest.raises(SnapshotError, match='bytes changed'):
        validate()
    assert manifest.read_bytes() == original and 'validated_control_generations' not in prepared


def test_empty_frozen_controls_do_not_publish_progress_for_every_zero_byte_file(tmp_path, monkeypatch):
    controls = {}
    for n in range(16):
        path = tmp_path/f'control-{n}'
        path.touch()
        controls[path.name] = {'path': str(path), 'bytes': 0, 'sha256': hashlib.sha256(b'').hexdigest()}
    monkeypatch.setattr(migration.time, 'monotonic', lambda: 100.)
    events = []
    migration._validate_prepared_controls(tmp_path/'preparation.json', {'controls': controls},
                                         reuse_generations=False, progress=events.append)
    assert [x['phase_completed_items'] for x in events] == [1, len(controls)]


@pytest.mark.parametrize('prior_namespace_version', [False, True])
def test_finmind_retry_observes_updated_storage_cursor_without_repeating_census(
        tmp_path, monkeypatch, prior_namespace_version):
    from stockagent.data_sync import packed_metadata

    source, primary = tmp_path/'data_finmind', tmp_path/'cold'
    status = source/packed.FINMIND_WORKING_STORAGE_STATUS
    status.parent.mkdir(parents=True)
    status.write_text('{"cursor":1}')
    receipt = source/'complement/working_incremental_v1/receipts/USStockPriceMinute/all/one.json'
    receipt.parent.mkdir(parents=True)
    receipt.write_text('{"rows":12}')
    (source/'original.txt').write_bytes(b'authoritative provider data')
    packed.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled':True, 'relative_root':'.local-state/private-history', 'shared_export':False,
        'nas_export':False, 'source_retirement':False}})
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 2)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))

    def publish():
        with SourceCensusCheckpoint(tmp_path/'checkpoint', lambda _, size: nullcontext(size)) as census:
            return packed.publish_packed_snapshot(cold, 'finmind-free', source, node_id='test', pack_buckets=1,
                private_partitioned_heads=True, private_observation_cohort=True, private_atomic_json_controls=True,
                local_census_turn=lambda _:nullcontext(), census_checkpoint=census)

    def interrupted(*args, **kwargs):
        raise SnapshotError('pause after legacy census')

    original = packed._is_atomic_json_control
    canonical = packed._canonical_json_bytes

    def legacy_binding(value):
        if isinstance(value, dict) and value.get('contract') == 'source_census_checkpoint_v1':
            value = dict(value)
            value.pop('finmind_incremental_namespace_observation', None)
        return canonical(value)

    with monkeypatch.context() as old:
        old_scopes = {packed.FINMIND_WORKING_STORAGE_STATUS}
        if not prior_namespace_version:
            old_scopes.add(receipt.relative_to(source).as_posix())
            old.setattr(packed, '_canonical_json_bytes', legacy_binding)
        old.setattr(packed, '_is_atomic_json_control', lambda _, name: name not in old_scopes and original(source, name))
        old.setattr(packed, '_install_immutable_object', interrupted)
        with pytest.raises(SnapshotError, match='legacy census'):
            publish()
    replacement = source/'new-status.json'
    replacement.write_text('{"cursor":79100}')
    replacement.replace(status)
    replacement.write_text('{"rows":17986}')
    replacement.replace(receipt)
    with monkeypatch.context() as resumed:
        resumed.setattr(packed, '_collect_entries', lambda *a, **k: pytest.fail('retry repeated the entire census'))
        release = publish()
    output = packed.fetch_packed_snapshot(cold, tmp_path/'restore', release)
    assert (output/packed.FINMIND_WORKING_STORAGE_STATUS).read_text() == '{"cursor":79100}'
    assert (output/receipt.relative_to(source)).read_text() == '{"rows":17986}'
    assert (output/'original.txt').read_bytes() == b'authoritative provider data'


@pytest.mark.parametrize('temporary', [False, True])
def test_finmind_older_census_refuses_an_unavailable_sealed_generation_or_staging(tmp_path, monkeypatch, temporary):
    from stockagent.data_sync import partitioned_publication_heads as heads
    from stockagent.data_sync.packed_metadata import MetadataRows

    prefix = 'complement/working_incremental_v1/parquet/USStockPriceMinute/all/2026'
    name = prefix + ('/latest.parquet' if temporary else '/latest.parquet.manifest.json')
    entry = packed._SourceEntry(path=name, kind='file', mode=0o400, size=9)
    invalidations = []
    checkpoint = SimpleNamespace(invalidate=lambda:invalidations.append(True))
    monkeypatch.setattr(heads, 'matches', lambda *_: not temporary)
    monkeypatch.setattr(heads, 'capture', lambda *_a, **_kw: (tmp_path/'absent-generation', tmp_path.stat()))
    with MetadataRows(packed._entry_record, packed._entry_from_record) as rows:
        with pytest.raises(SnapshotError, match='newly excluded writer staging' if temporary else 'lacks the current sealed'):
            list(packed._resume_finmind_census_entries(tmp_path, [entry], rows, ('finmind_parquet_promote_v1',),
                 heads.CONTRACT, checkpoint, lambda _n: pytest.fail('an unbound file was counted')))
    assert invalidations == [True]


@pytest.mark.parametrize('reason', ['filesystem_headroom_exhausted',
    'source_workspace_backing_headroom_exhausted', 'untrusted_namespace'])
def test_census_checkpoint_capacity_deferral_keeps_completed_live_census(tmp_path, monkeypatch, reason):
    from stockagent.data_sync import packed_metadata
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    source, primary = tmp_path/'data_finmind', tmp_path/'cold'
    source.mkdir()
    for index in range(3):
        (source/f'{index}.txt').write_text(f'original value {index}')
    packed.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled':True, 'relative_root':'.local-state/private-history', 'shared_export':False,
        'nas_export':False, 'source_retirement':False}})
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    def admit(_directory, _size):
        raise CapacityDeferred(reason)
    def publish(checkpoint):
        return packed.publish_packed_snapshot(cold, 'finmind-free', source, node_id='test', pack_buckets=1,
            private_partitioned_heads=True, private_observation_cohort=True, private_atomic_json_controls=True,
            local_census_turn=lambda _:nullcontext(), census_checkpoint=checkpoint)
    with SourceCensusCheckpoint(tmp_path/'checkpoint', admit) as checkpoint:
        if reason == 'untrusted_namespace':
            with pytest.raises(CapacityDeferred, match=reason):
                publish(checkpoint)
        else:
            result = publish(checkpoint)
            assert packed.verify_packed_snapshot(cold, result, reconstruct_all=True)['independently_reconstructed_files'] == 3
        assert not checkpoint.index.exists() and not checkpoint.record.exists() and not checkpoint.retirement_targets()


@pytest.mark.parametrize('case', ['covered', 'unrelated', 'reader_open', 'still_short', 'bad_sha'])
def test_completed_finmind_census_replaces_covered_checkpoint_under_capacity_pressure(tmp_path, monkeypatch, case):
    from types import SimpleNamespace
    from stockagent.data_sync import materialized_cache
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    admitted = []
    def admit(_root, size):
        admitted.append(size)
        if checkpoint.index.exists() or case == 'still_short':
            raise CapacityDeferred('filesystem_headroom_exhausted')
        return nullcontext(size)
    checkpoint = SourceCensusCheckpoint(tmp_path/'checkpoint', admit)
    old = b'old frozen census'
    checkpoint.index.write_bytes(old)
    old_sha = hashlib.sha256(old).hexdigest()
    old_binding = 'a'*64
    checkpoint.record.write_text(json.dumps({'state':'sealed', 'binding':old_binding,
        'sha256':'d'*64 if case=='bad_sha' else old_sha, 'bytes':len(old)}))
    source = tmp_path/'current-census'
    source.write_bytes(b'narrowed current census')
    rows = SimpleNamespace(census_index=lambda:source)
    monkeypatch.setattr(materialized_cache, 'process_references_many',
                        lambda *_a, **_kw: ['reader'] if case=='reader_open' else [])
    def save():
        checkpoint.save(rows, 'b'*64, {'files':12}, None,
                        covered_predecessor=lambda binding: binding==old_binding and case!='unrelated')
    if case == 'bad_sha':
        with pytest.raises(SnapshotError, match='SHA differs'):
            save()
    else:
        save()
    assert source.read_bytes() == b'narrowed current census'
    if case == 'covered':
        assert checkpoint.index.read_bytes() == source.read_bytes()
        assert checkpoint._read_record()['binding'] == 'b'*64 and len(admitted)==2
    elif case == 'still_short':
        assert not checkpoint.index.exists() and len(admitted)==2
    else:
        assert checkpoint.index.read_bytes() == old and len(admitted)==1
    if case in {'covered', 'still_short'}:
        receipt = json.loads((checkpoint.root/f'census-retirement-{old_sha}.json').read_bytes())
        assert receipt['state']=='retired' and receipt['allocated_bytes_reclaimed'] > 0


@pytest.mark.parametrize('initially_present, superseded', [(True,False), (False,False), (True,True)])
def test_bybit_new_fixed_catalog_reuses_existing_census_only_for_known_names(
        tmp_path, monkeypatch, initially_present, superseded):
    from stockagent.data_sync import packed_metadata
    source, cold = tmp_path/'data_bybit', tmp_path/'cold/.local-state/private-history'
    cold.mkdir(parents=True)
    (cold/'private-history.json').write_text('{"shared_export":false,"nas_export":false,"source_retirement":false}')
    fund = source/'funding/instruments.csv'
    fund.parent.mkdir(parents=True)
    (source/'other').write_bytes(b'fixed raw prices')
    if initially_present:
        fund.write_bytes(b'symbol\nBTCUSDT\n')
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    checkpoint = SourceCensusCheckpoint(tmp_path/'checkpoint',lambda _,size:nullcontext(size))
    args = dict(node_id='test',private_partitioned_heads=True,private_observation_cohort=True,
                private_atomic_json_controls=True,local_census_turn=lambda _:nullcontext(),census_checkpoint=checkpoint)
    packed.publish_packed_snapshot(cold,'local-bybit',source,**args)
    old_binding = checkpoint.receipt['binding']
    if superseded:
        checkpoint.invalidate()
    frozen = tmp_path/'fixed-instruments'
    frozen.write_bytes(b'symbol\nETHUSDT\nXRPUSDT\n')
    fund.write_bytes(b'symbol\nSOLUSDT\n')
    seen = []
    result = packed.publish_packed_snapshot(cold,'local-bybit',source,**args,
        file_overrides={'funding/instruments.csv':frozen},progress=lambda p:seen.append(p['stage']),
        bybit_census_replaced_control='funding/instruments.csv' if superseded else None)
    assert ('censusing_source' in seen) is (not initially_present)
    assert checkpoint.receipt['binding'] != old_binding
    assert checkpoint.receipt['state'] == 'sealed'
    restored = packed.fetch_packed_snapshot(cold,tmp_path/'restored',result)
    assert (restored/'funding/instruments.csv').read_bytes()==frozen.read_bytes()
    assert (restored/'other').read_bytes()==b'fixed raw prices'


@pytest.mark.parametrize('use_spool', [False, True])
def test_frozen_finmind_publication_seals_narrower_checkpoint_and_keeps_both_D_versions(tmp_path, monkeypatch, use_spool):
    from stockagent.data_sync import packed_metadata
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    from stockagent.data_sync.finmind_history_reader import SCOPES

    cold = tmp_path/'cold/.local-state/private-history'
    cold.mkdir(parents=True)
    (cold/'private-history.json').write_text('{"shared_export":false,"nas_export":false,"source_retirement":false}')
    source = tmp_path/'data_finmind'
    for scope in SCOPES:
        directory = source/scope
        directory.mkdir(parents=True)
        (directory/'fixed').write_bytes(scope.encode())
    (source/'other').write_bytes(b'before')
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda:(tmp_path,0,False))
    def admit(_root, size):
        if checkpoint.index.exists():
            raise CapacityDeferred('filesystem_headroom_exhausted')
        return nullcontext(size)
    checkpoint = SourceCensusCheckpoint(tmp_path/'checkpoint',admit)
    args = dict(node_id='test',private_partitioned_heads=True,private_observation_cohort=True,
                private_atomic_json_controls=True,local_census_turn=lambda _:nullcontext(),census_checkpoint=checkpoint)
    first = packed.publish_packed_snapshot(cold,'finmind-free',source,**args)
    baseline = checkpoint._read_record()
    if use_spool:
        args['volatile_finmind_metadata'] = True
        monkeypatch.setattr(packed, 'FINMIND_RETAINED_INVENTORY_RAM_BYTES', 1024**2)
        monkeypatch.setattr(packed, '_finmind_index_budgets', lambda: (2*1024**2, 2*1024**2))
        monkeypatch.setattr(packed, '_finmind_retained_stage', lambda: tmp_path)
    (source/'other').write_bytes(b'after')
    stages = []
    second = packed.publish_packed_snapshot(cold,'finmind-free',source,**args,
        finmind_history_anchor_sha256=first.manifest_sha256, progress=lambda e:stages.append(e['stage']))
    current = checkpoint._read_record()
    assert current['state']=='sealed' and current['binding'] != baseline['binding']
    assert current['summary']['files']==1 and baseline['summary']['files']==4
    assert 'reclaiming_superseded_source_census' in stages
    for n, (release, expected) in enumerate(((first,b'before'),(second,b'after'))):
        restored = packed.fetch_packed_snapshot(cold,tmp_path/f'restore-{n}',release)
        assert (restored/'other').read_bytes()==expected
        assert all((restored/scope/'fixed').read_bytes()==scope.encode() for scope in SCOPES)


@pytest.mark.parametrize('state, defect', [
    ('superseded', None), ('sealed', None), ('superseded', 'changed'), ('superseded', 'referenced'),
])
def test_census_space_recovery_preserves_identity_and_active_readers(tmp_path, monkeypatch, state, defect):
    from stockagent.data_sync import materialized_cache

    def admission(*_):
        pytest.fail('retirement must start even when E cannot admit another write lease')

    with SourceCensusCheckpoint(tmp_path/'checkpoint', admission) as checkpoint:
        raw = b'closed metadata index'
        digest = hashlib.sha256(raw).hexdigest()
        value = {'state':state, 'sha256':digest, 'binding':'a'*64, 'bytes':len(raw)}
        checkpoint.record.write_text(json.dumps(value))
        checkpoint.index.write_bytes(b'x' * len(raw) if defect == 'changed' else raw)
        allocated = checkpoint.index.stat().st_blocks * 512
        if defect == 'referenced':
            with checkpoint.index.open('rb'), pytest.raises(BlockingIOError, match='still referenced'):
                checkpoint.retire_superseded()
        elif defect == 'changed':
            with pytest.raises(SnapshotError, match='SHA differs'):
                checkpoint.retire_superseded()
        else:
            monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_a, **_kw: [])
            checkpoint.retire_superseded()
            checkpoint.retire_superseded()
        assert json.loads(checkpoint.record.read_bytes()) == value
        removed = state == 'superseded' and not defect
        assert checkpoint.index.exists() is not removed
        receipt = checkpoint.root/f'census-retirement-{digest}.json'
        if removed:
            assert json.loads(receipt.read_bytes())['allocated_bytes_reclaimed'] == allocated
        else:
            assert not receipt.exists()


def test_volatile_census_is_sealed_and_resumes_without_a_second_E_copy(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_metadata

    values = [{'path': f'part/{index:02d}', 'kind': 'file', 'size': index} for index in range(12)]
    summary = {'files': len(values), 'directories': 0, 'symlinks': 0, 'logical_bytes': 66}
    bound = 256 * 1024
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location',
                        lambda: pytest.fail('a RAM resume must not allocate another E index'))
    with SourceCensusCheckpoint(tmp_path/'checkpoint', lambda _, size: nullcontext(size)) as checkpoint:
        with packed_metadata.MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=bound) as rows:
            rows.extend(values)
            checkpoint.save(rows, 'a'*64, summary, None)
            assert checkpoint.index.stat().st_size == rows.volatile_census_bytes()
        raw = checkpoint.index.read_bytes()
        assert checkpoint.retirement_targets()[str(checkpoint.index)] == hashlib.sha256(raw).hexdigest()
        with packed_metadata.MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=bound) as resumed:
            assert checkpoint.load(resumed, 'a'*64, None) == summary
            assert list(resumed) == values
            assert (resumed._db.execute('PRAGMA max_page_count').fetchone()[0]
                    * resumed._db.execute('PRAGMA page_size').fetchone()[0]) == bound
        assert checkpoint.index.read_bytes() == raw
        checkpoint.index.write_bytes(b'x' + raw[1:])
        with packed_metadata.MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=bound) as corrupt:
            with pytest.raises(SnapshotError, match='index SHA differs'):
                checkpoint.load(corrupt, 'a'*64, None)
        assert json.loads(checkpoint.record.read_bytes())['state'] == 'superseded'


def test_volatile_resume_reports_hash_work_and_reuses_only_the_exact_verified_generation(tmp_path, monkeypatch):
    from stockagent.data_sync import immutable_cache_files, packed_metadata
    summary = {'files':2, 'directories':0,'symlinks':0,'logical_bytes':2}
    scope = 'test-private-operation'
    limit = 256*1024
    with SourceCensusCheckpoint(tmp_path/'ram', lambda *_: nullcontext(), volatile_scope=scope) as checkpoint:
        with packed_metadata.MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=limit) as rows:
            rows.extend([{'path':k,'kind':'file','size':1} for k in ('one','two')])
            checkpoint.save(rows,'a'*64,summary,None)
        size = checkpoint.index.stat().st_size
        seen = []
        hash_file = immutable_cache_files.stable_payload_hash
        def counted(*args, **kwargs):
            seen.append(args[0])
            return hash_file(*args, **kwargs)
        monkeypatch.setattr(immutable_cache_files, 'stable_payload_hash', counted)
        for total in (2*size, size):
            events = []
            with packed_metadata.MetadataRows(dict,dict,memory_rows=1,volatile_index_bytes=limit) as resumed:
                assert checkpoint.load(resumed,'a'*64,lambda *ev:events.append(ev)) == summary
                assert len(list(resumed)) == 2
            assert events[0][:2] == (0,total) and events[-1][:2] == (total,total)
        assert seen == [checkpoint.index]
        changed = checkpoint.index.read_bytes()
        checkpoint.index.write_bytes(b'x'+changed[1:])
        with packed_metadata.MetadataRows(dict,dict,memory_rows=1,volatile_index_bytes=limit) as resumed:
            with pytest.raises(SnapshotError, match='index SHA differs'):
                checkpoint.load(resumed,'a'*64,None)
        assert len(seen)==2


def test_openbb_hash_reader_uses_actual_wait_and_does_not_repeat_samples(monkeypatch):
    class Pool:
        calls = 0

        def map(self, read, members):
            self.calls += 1
            return map(read, members)

    pool = Pool()
    times = iter([0.0, 0.01, 0.02, 0.0201, 0.03, 0.0301])
    monkeypatch.setattr(packed, 'time', SimpleNamespace(
        monotonic=lambda: next(times), thread_time=lambda: 0.0))
    reader = packed._AdaptiveHashReader(pool)
    observed = []

    def read(item):
        observed.append(item)
        return item

    for n in range(34):
        chunk = list(range(16*n, 16*n+16))
        assert list(reader.map(read, chunk)) == chunk
    assert observed == list(range(34*16))
    assert pool.calls == 31 and reader.parallel_batches == 0


@pytest.mark.parametrize('dataset', ['finmind-free', 'local-openbb'])
def test_reuses_closed_census_and_source_hashes_after_capacity_wait(tmp_path, monkeypatch, dataset):
    from stockagent.data_sync import dataset_migration, packed_metadata

    openbb = dataset == 'local-openbb'
    source = tmp_path/('data_openBB' if openbb else 'data_finmind')
    cold = tmp_path/'cold/.local-state/private-history'
    source.mkdir()
    cold.mkdir(parents=True)
    (cold/'private-history.json').write_text('{"shared_export":false,"nas_export":false,"source_retirement":false}')
    for number in range(16):
        (source/f'{number:02d}.parquet').write_bytes(f'history {number}'.encode())

    options = dict(node_id='test', pack_buckets=1, private_partitioned_heads=not openbb,
                   private_observation_cohort=True, private_atomic_json_controls=not openbb,
                   local_census_turn=lambda _: nullcontext(), volatile_finmind_metadata=not openbb)
    if openbb:
        assert packed.local_migration_metadata_plan(dataset) == (12 * 1024**3, 8 * 1024**3)
        monkeypatch.setattr(packed, '_NATIVE_IMMUTABLE_ROOTS', frozenset({cold}))
        monkeypatch.setattr(packed, 'local_migration_metadata_ram_ready', lambda _: True)
        monkeypatch.setattr(packed, 'local_migration_metadata_plan', lambda _: (2*1024**2, 2*1024**2))
        monkeypatch.setattr(packed, '_publication_staging_root', lambda *_a, **_kw: tmp_path/'staging')
        def local_copy(source, destination, *, reserve_bytes=None, **kwargs):
            return packed._copy_and_hash(source, destination, **kwargs)
        monkeypatch.setattr(packed, '_native_copy_and_hash', local_copy)
        options.update(volatile_migration_metadata=True, write_admission=lambda size: nullcontext(size),
                       staging_admission=lambda directory, size: nullcontext(size))
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 2)
    monkeypatch.setattr(packed, '_finmind_index_budgets', lambda: (2*1024**2, 2*1024**2))
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    baseline = packed.publish_packed_snapshot(cold, dataset, source, **options)
    (source/'new.parquet').write_bytes(b'additional observed bytes')
    events = []

    def publish():
        def deny_E(*_):
            pytest.fail('a census fitting the admitted RAM must not write E')

        with SourceCensusCheckpoint(tmp_path/'memory', lambda _, size: nullcontext(0),
                                    volatile_scope='operation') as memory:
            admit = (lambda directory, size: nullcontext(size)) if openbb else deny_E
            with SourceCensusCheckpoint(tmp_path/'E', admit, memory_checkpoint=memory,
                                        durable_census=openbb) as checkpoint:
                return packed.publish_packed_snapshot(cold, dataset, source, **options,
                    census_checkpoint=checkpoint, progress=events.append)

    install = packed._install_immutable_object

    def defer_D(root, temporary, destination, **kwargs):
        if destination.suffix == '.zip':
            raise dataset_migration._PublicationObjectCapacity(temporary.stat().st_size, 0, 0)
        return install(root, temporary, destination, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(packed, '_install_immutable_object', defer_D)
        with pytest.raises(dataset_migration._PublicationObjectCapacity):
            publish()
    assert packed.resolve_latest_packed(cold, dataset).manifest_sha256 == baseline.manifest_sha256
    if openbb:
        assert json.loads((tmp_path/'E/census.json').read_bytes())['state'] == 'sealed'
    assert json.loads((tmp_path/'memory/census.json').read_bytes())['summary']['routed_source_hashes'] is True

    with monkeypatch.context() as patch:
        patch.setattr(packed, '_collect_entries', lambda *_a, **_kw: pytest.fail('repeated source census'))
        patch.setattr(packed, '_hash_source_entry', lambda *_a, **_kw: pytest.fail('repeated source byte hash'))
        version = publish()
    assert max(event.get('source_hash_reused_files', 0) for event in events) == 16
    assert packed.verify_packed_snapshot(cold, version, reconstruct_all=True)['independently_reconstructed_files'] == 17

    (source/'00.parquet').write_bytes(b'changed 0')
    with pytest.raises(SnapshotError, match='source file changed'):
        publish()
    assert packed.resolve_latest_packed(cold, dataset).manifest_sha256 == version.manifest_sha256
    assert json.loads((tmp_path/'memory/census.json').read_bytes())['state'] == 'superseded'


@pytest.mark.parametrize('workspace_available', [True, False])
def test_historical_finmind_clean_checkpoint_survives_restart_when_E_is_admitted(tmp_path, workspace_available):
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    from stockagent.data_sync.packed_metadata import MetadataRows

    summary = {'files':2, 'directories':0, 'symlinks':0, 'logical_bytes':2}
    key = 'a'*64
    def admit_E(path, size):
        if not workspace_available:
            raise CapacityDeferred('filesystem_headroom_exhausted')
        return nullcontext(size)

    with SourceCensusCheckpoint(tmp_path/'RAM', lambda _d,s:nullcontext(s), volatile_scope='run') as ram:
        with SourceCensusCheckpoint(tmp_path/'E', admit_E, memory_checkpoint=ram, durable_census=True) as disk:
            with MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=2*1024**2) as rows:
                rows.extend({'path':str(i), 'kind':'file', 'size':1} for i in range(2))
                assert disk.save(rows, key, summary, None)
                assert disk.index.exists() == workspace_available
                assert ram.index.exists() != workspace_available
                assert disk.save(rows, key, {**summary,'routed_source_hashes':True}, None)
                assert ram._read_record()['summary']['routed_source_hashes'] is True
            with MetadataRows(dict, dict, volatile_index_bytes=2*1024**2) as warm:
                assert disk.load(warm, key, None)['routed_source_hashes']
                assert bool(disk.retirement_targets()) == workspace_available
        # Another boot has a fresh tmpfs. Only the sealed, unmodified E census
        # may resume; transient hashes never become a persistent source proof.
        with SourceCensusCheckpoint(tmp_path/'E', admit_E) as resumed:
            with MetadataRows(dict, dict, volatile_index_bytes=2*1024**2) as rows:
                assert resumed.load(rows, key, None) == (summary if workspace_available else None)
                assert len(rows) == (2 if workspace_available else 0)


def test_full_volatile_checkpoint_preserves_E_fallback_for_census_only(tmp_path):
    import errno
    from stockagent.data_sync.packed_metadata import MetadataRows

    def exhausted(*_):
        raise OSError(errno.ENOSPC, 'tmpfs exhausted after admission')

    with SourceCensusCheckpoint(tmp_path/'memory', exhausted, volatile_scope='operation') as memory:
        with SourceCensusCheckpoint(tmp_path/'E', lambda _, size: nullcontext(size),
                                    memory_checkpoint=memory) as checkpoint:
            with MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=2*1024**2) as rows:
                rows.extend({'path': str(index), 'kind': 'file', 'size': 1} for index in range(2))
                summary = {'files': 2, 'directories': 0, 'symlinks': 0, 'logical_bytes': 2}
                assert checkpoint.save(rows, 'a'*64, summary, None)
                assert not memory.index.exists()
                digest = checkpoint._read_record()['sha256']
                assert not checkpoint.save(rows, 'a'*64, {**summary, 'routed_source_hashes': True}, None)
                assert checkpoint._read_record()['sha256'] == digest
            with MetadataRows(dict, dict, volatile_index_bytes=2*1024**2) as resumed:
                assert checkpoint.load(resumed, 'a'*64, None) == summary
                assert len(resumed) == 2


def test_sealed_census_retains_exact_size_when_E_denies_the_initial_scratch(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_metadata

    denied = packed_metadata.MetadataWorkspaceCapacity(1024, 8192, 0)
    def reject():
        raise denied
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', reject)
    with SourceCensusCheckpoint(tmp_path/'checkpoint', lambda _, size: nullcontext(size)) as checkpoint:
        summary = {'files': 2, 'directories': 0, 'symlinks': 0, 'logical_bytes': 0}
        with packed_metadata.MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=256*1024) as rows:
            rows.extend({'path': name, 'kind': 'file', 'size': 0} for name in ('a', 'b'))
            checkpoint.save(rows, 'a'*64, summary, None)
        with packed_metadata.MetadataRows(dict, dict, memory_rows=1) as rows:
            with pytest.raises(packed_metadata.MetadataWorkspaceCapacity) as exc:
                checkpoint.load(rows, 'a'*64, None)
        assert exc.value.checkpoint_bytes == checkpoint.index.stat().st_size > exc.value.requested_growth_bytes
        assert exc.value.available_bytes == denied.available_bytes
        assert json.loads(checkpoint.record.read_bytes())['state'] == 'sealed'


def test_resumable_private_source_releases_schedule_turn_but_keeps_actual_locks(tmp_path, monkeypatch):
    from stockagent.data_sync import retirement_turn, workspace_volume

    source, primary = tmp_path/'data_finmind', tmp_path/'cold'
    source.mkdir()
    (source/'values.txt').write_text('original data')
    packed.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled': True, 'relative_root': '.local-state/private-history', 'shared_export': False,
        'nas_export': False, 'source_retirement': False}})
    turn = tmp_path/'source-local-exact-repack'
    turn.mkdir()
    monkeypatch.setattr(packed, '_NATIVE_PARTITIONED_AUTHORITY', cold)
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path/'absent-workspace-enrollment.json')
    monkeypatch.setattr(workspace_volume, 'path', lambda _: tmp_path)
    observed = []
    root = tmp_path/'catalog'
    operation = root/'one'
    root.mkdir()
    pointer = root/'current.json'
    pointer.write_text(json.dumps({'operation_directory': str(operation), 'plan_sha256': 'fixed'}))

    def during_routing(event):
        if event['stage'] != 'routing_and_hashing' or observed:
            return
        with retirement_turn.turn(turn, retirement=True):
            observed.append(event['stage'])
        with migration._operation_owner(root):
            with pytest.raises(migration.PackedPublicationBusy), migration._operation_owner(operation):
                pytest.fail('original dataset journal was exposed')
        for name in ('publish-retention-global.lock', 'publish-finmind-free.lock'):
            with pytest.raises(packed.PackedPublicationBusy), packed._try_publication_lock(cold/'.local-state/locks'/name):
                pytest.fail('same-domain protection was released during routing')

    with migration._operation_owner(root) as fd, migration._operation_owner(operation):
        snapshot = packed.publish_packed_snapshot(cold, 'finmind-free', source, node_id='test', pack_buckets=1,
            private_partitioned_heads=True, private_observation_cohort=True, private_atomic_json_controls=True,
            local_census_turn=lambda wait: migration._local_census_turn(fd, pointer, (str(operation), 'fixed'),
                stopped=lambda: False, waiting=wait), write_admission=lambda _: nullcontext(0), progress=during_routing)
        with pytest.raises(migration.PackedPublicationBusy), migration._operation_owner(root):
            pytest.fail('catalog turn did not return before journal commit')
    assert observed == ['routing_and_hashing']
    assert packed.verify_packed_snapshot(cold, snapshot, reconstruct_all=True)['independently_reconstructed_files'] == 1


def test_native_startup_fallback_requires_absent_incoming_and_full_D_hash(tmp_path, monkeypatch):
    from stockagent.data_sync import cold_primary
    from stockagent.data_sync.windows_cold_io import NativeWriterNotStarted

    cold = tmp_path/'cold'
    packed.initialize_packed_layout(cold, node_id='test')
    source = tmp_path/'sealed'
    source.write_bytes(b'the exact immutable object')
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    first = cold/'objects/blobs/a1/first.blob'
    second = cold/'objects/blobs/a2/second.blob'
    monkeypatch.setattr(packed, '_NATIVE_IMMUTABLE_ROOTS', {cold})
    monkeypatch.setattr(cold_primary, 'd_primary_incoming_alias', lambda path:path)
    from types import SimpleNamespace
    monkeypatch.setattr(packed.shutil, 'disk_usage', lambda _:SimpleNamespace(free=64*1024**3))

    def preinput_failure(*_args, **_options):
        raise NativeWriterNotStarted('interop startup failed before input')

    options = dict(expected_sha256=digest, retain_source=True,
                   write_admission=lambda _:nullcontext(32*1024**3))
    monkeypatch.setattr(packed, '_native_copy_and_hash', preinput_failure)
    assert not packed._install_immutable_object(cold, source, first, **options)
    assert first.read_bytes() == source.read_bytes()

    def unknown_after_create(_source, incoming, **_options):
        incoming.write_bytes(b'part already owned by original writer')
        raise NativeWriterNotStarted('destination name already exists')

    monkeypatch.setattr(packed, '_native_copy_and_hash', unknown_after_create)
    with pytest.raises(NativeWriterNotStarted, match='already exists'):
        packed._install_immutable_object(cold, source, second, **options)
    assert not second.exists()
    assert len(list((cold/'.local-state/incoming').glob('*.partial'))) == 1


@pytest.mark.parametrize(('retained','changed'), [(True,None), (False,None), (True,'reader'),
    (True,'replaced_inode'), (True,'different_D_content'), (True,'different_E_content'), (False,'D_sync_error')])
def test_catalog_install_resumes_the_owned_complete_D_inode_without_a_second_payload_write(tmp_path,monkeypatch,retained,changed):
    import errno
    import os
    from stockagent.data_sync import cold_primary, materialized_cache, packed_object_placement, workspace_volume

    cold, source, stage = (tmp_path/name for name in ('cold','source','build/packed'))
    packed.initialize_packed_layout(cold,node_id='test')
    source.mkdir();stage.mkdir(parents=True)
    data = b'a sealed archive from the original producer'
    sha = hashlib.sha256(data).hexdigest()
    seal = stage/('sample-'+sha+'.sealed-pack')
    seal.write_bytes(data)
    relative = packed._object_relpath('packs',sha,'.zip')
    item = {'kind':'pack','sha256':sha,'bytes':len(data),'relpath':relative.as_posix()}
    hints = SealedPackHints(tmp_path/'checkpoint',cold,source,'sample')
    monkeypatch.setattr(packed,'_NATIVE_IMMUTABLE_ROOTS',{cold})
    monkeypatch.setattr(packed_object_placement,'WORKSPACE',tmp_path)
    monkeypatch.setattr(cold_primary,'d_primary_incoming_alias',lambda p:p)
    monkeypatch.setattr(materialized_cache,'process_references_many',lambda *a,**k:[])
    monkeypatch.setattr(workspace_volume,'path',lambda name:tmp_path/name)
    writes, admissions = [], []
    def interrupt(src, new, **options):
        with new.open('xb') as out:
            options['on_created'](new)
            out.write(src.read_bytes())
        writes.append(new)
        raise OSError(errno.ENOMEM,'native readback refused')
    monkeypatch.setattr(packed,'_native_copy_and_hash',interrupt)
    def admit(size):
        admissions.append(size)
        return nullcontext(32*1024**3)
    with pytest.raises(OSError) as error:
        hints.install(seal,item,retain_source=True,write_admission=admit)
    assert error.value.errno == errno.ENOMEM
    inode = writes[0].stat().st_ino
    assert seal.exists() and not (cold/relative).exists()
    hints = SealedPackHints(tmp_path/'checkpoint',cold,source,'sample')
    if changed == 'D_sync_error':
        (tmp_path/'migration').mkdir(exist_ok=True)
        def fail_sync(directories):
            assert cold in directories and (cold/relative).parent in directories
            raise OSError(errno.EIO,'D directory sync failed')
        with monkeypatch.context() as m:
            m.setattr(packed,'_flush_object_directories',fail_sync)
            with pytest.raises(OSError,match='directory sync failed'):
                hints.install(seal,item,retain_source=False,write_admission=admit)
        assert seal.read_bytes()==data and (cold/relative).exists()
        assert (hints.root/'D-incoming'/(sha+'.json')).exists()
        assert hints.install(seal,item,retain_source=False,write_admission=admit)
        assert (cold/relative).read_bytes()==data and not seal.exists() and len(writes)==1
        return
    if changed:
        (tmp_path/'migration').mkdir(exist_ok=True)
        if changed == 'reader':
            monkeypatch.setattr(materialized_cache,'process_references_many',lambda *a,**kw:[123])
        elif changed == 'replaced_inode':
            writes[0].rename(tmp_path/'original-inode')
            writes[0].write_bytes(data)
        else:
            (seal if changed=='different_E_content' else writes[0]).write_bytes(b'X'*len(data))
        with pytest.raises((packed.SnapshotError,BlockingIOError)):
            hints.install(seal,item,retain_source=retained,write_admission=admit)
        assert seal.exists() and writes[0].exists() and not (cold/relative).exists()
        assert len(writes)==1
        return
    assert not hints.install(seal,item,retain_source=retained,write_admission=admit)
    assert len(writes)==1 and not writes[0].exists() and (cold/relative).stat().st_ino==inode
    assert (cold/relative).read_bytes()==data and seal.exists()==retained
    assert not list((hints.root/'D-incoming').glob('*.json'))
    assert admissions == [len(data),os.statvfs(cold).f_frsize]


@pytest.mark.parametrize(('dataset', 'source_name'), [
    ('finmind-free', 'data_finmind'), ('finlab-research', 'data_finlab'),
])
@pytest.mark.parametrize('interrupt_pack', [False, True])
def test_private_packs_at_the_E_floor_and_can_resume_a_D_incoming_inode(
        tmp_path, monkeypatch, dataset, source_name, interrupt_pack):
    import os
    from stockagent.data_sync import cold_primary, materialized_cache, workspace_volume
    from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage

    if tmpfs_stage(packed.VOLATILE_SOURCE_PACK_BYTES) is None:
        pytest.skip('requires a bounded tmpfs scratch')
    source = tmp_path/source_name
    source.mkdir()
    raw = b'closed provider increment' * 4096
    (source/'part.parquet').write_bytes(raw)
    primary = tmp_path/'cold'
    packed.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled': True, 'relative_root': '.local-state/private-history', 'shared_export': False,
        'nas_export': False, 'source_retirement': False}})
    build = tmp_path/'build'
    (build/'private-packed').mkdir(parents=True)
    monkeypatch.setattr(packed, '_NATIVE_IMMUTABLE_ROOTS', {cold})
    monkeypatch.setattr(packed, '_NATIVE_PARTITIONED_AUTHORITY', cold)
    monkeypatch.setattr(workspace_volume, 'check', lambda: {})
    monkeypatch.setattr(workspace_volume, 'path', lambda name: tmp_path/name)
    monkeypatch.setattr(cold_primary, 'd_primary_incoming_alias', lambda path: path)
    monkeypatch.setattr(cold_primary, 'hash_mounted_d_file', lambda path, *_a, **_k: packed.sha256_file(path))
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_a, **_k: [])
    enrollment = tmp_path/'workspace-enrollment.json'
    enrollment.touch()
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    def full_E(_):
        raise workspace_volume.WorkspaceHeadroom(physical=0, guest=0, minimum=1, guest_minimum=1, growth=0)
    monkeypatch.setattr(workspace_volume, 'admit', full_E)
    encodes, writes, E_writes = [], [], []
    encode = packed._write_pack
    def write_pack(root, bucket, path, **options):
        encodes.append(path)
        assert path.parent.parent == Path('/dev/shm')
        return encode(root, bucket, path, **options)
    monkeypatch.setattr(packed, '_write_pack', write_pack)
    def copy(original, incoming, *, on_created=None, **_options):
        payload = original.read_bytes()
        with incoming.open('xb') as out:
            if on_created:
                on_created(incoming)
            out.write(payload)
        if original.name.startswith('pack-'):
            writes.append(incoming.stat().st_ino)
            if interrupt_pack:
                raise OSError('D commit response lost after the complete write')
        return hashlib.sha256(payload).hexdigest()
    monkeypatch.setattr(packed, '_native_copy_and_hash', copy)
    def admit_E(path, size):
        E_writes.append((path, size))
        return nullcontext(size)
    journal = tmp_path/'journal'
    options = dict(node_id='test', pack_buckets=1, private_partitioned_heads=dataset=='finmind-free',
        private_observation_cohort=True, private_atomic_json_controls=True,
        local_census_turn=lambda _: nullcontext(), write_admission=lambda size: nullcontext(size),
        staging_admission=admit_E, staging_pack_budget=lambda: 1)
    def publish():
        return packed.publish_packed_snapshot(cold, dataset, source,
            sealed_pack_hints=SealedPackHints(journal, cold, source, dataset), **options)
    if interrupt_pack:
        with pytest.raises(OSError, match='D commit response lost'):
            publish()
        assert not encodes[0].exists()
        assert not list((cold/'heads'/dataset).glob('*.json'))
    release = publish()
    packs = release.manifest['archive']['objects']
    assert len(packs) == len(writes) == len(E_writes) == 1
    assert (cold/packs[0]['relpath']).stat().st_ino == writes[0]
    assert not list((journal/'D-incoming').glob('*.json'))
    assert len(list(journal.glob('*.json'))) == 1
    assert all(not os.path.lexists(path) for path in encodes)
    restored = packed.fetch_packed_snapshot(cold, tmp_path/'restored', release)
    assert (restored/'part.parquet').read_bytes() == raw


@pytest.mark.parametrize('space_available',[True,False])
def test_original_SSD_blob_is_staged_once_only_after_D_turn_refusal(tmp_path, monkeypatch, space_available):
    import tempfile
    if not Path('/dev/shm').is_dir() or Path('/dev/shm').stat().st_dev == tmp_path.stat().st_dev:
        pytest.skip('requires separate temporary filesystems')
    with tempfile.TemporaryDirectory(dir='/dev/shm') as area:
        source,stage = Path(area)/'data_finlab',Path(area)/'build'
        source.mkdir()
        original = source/'new.parquet'
        raw = b'finite provider increment'*4096
        original.write_bytes(raw)
        generation = packed._source_stat(original.lstat())
        cold = tmp_path/'cold'
        monkeypatch.setattr(packed,'_publication_staging_root',lambda _:stage)
        hints = SealedPackHints(tmp_path/'routing',cold,source,'finlab-research')
        actual = packed._install_immutable_object
        def refuse(root, temporary, destination, **options):
            if destination.suffix=='.blob':
                assert temporary==original and options['retain_source'] and options['source_reader']
                raise packed.PackedPublicationBusy('writer busy',lock_path=tmp_path/'cold-install-write-owner.lock')
            return actual(root,temporary,destination,**options)
        monkeypatch.setattr(packed,'_install_immutable_object',refuse)
        calls = []
        def admit(directory, size):
            assert directory == stage
            calls.append(size)
            if not space_available:
                from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
                raise CapacityDeferred('filesystem_headroom_exhausted')
            return nullcontext(size)
        with pytest.raises(packed.PackedPublicationBusy):
            packed.publish_packed_snapshot(cold,'finlab-research',source,node_id='test',pack_buckets=1,
                loose_file_threshold_bytes=32, sealed_pack_hints=hints,
                write_admission=lambda size:nullcontext(size), staging_admission=admit)
        digest = hashlib.sha256(raw).hexdigest()
        assert calls == [len(raw)]
        seal = stage/f'finlab-research-{digest}.sealed-blob'
        if space_available:
            assert seal.read_bytes()==raw
        else:
            assert not seal.exists()
        assert packed._source_stat(original.lstat())==generation and original.read_bytes()==raw


def test_committed_inventory_has_priority_over_abandoned_hints(fixture, monkeypatch):
    source, cold, root, hints, publish = fixture
    abort_after_first_pack(fixture, monkeypatch)
    selected = publish(hints())
    next_index = hints()
    assert publish(next_index).manifest_sha256 == selected.manifest_sha256
    assert next_index.statistics['files_loaded'] == 0
    assert next_index.receipts


@pytest.mark.parametrize('referenced', [False, True])
def test_owned_hint_retirement_scans_processes_once_and_holds_whole_referenced_batch(
        fixture, monkeypatch, referenced):
    from stockagent.data_sync import materialized_cache
    source, cold, root, hints, publish = fixture
    index = hints()
    selected = publish(index)
    packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)
    calls = []
    def references(paths):
        calls.append(paths)
        return ['pid=123:fd=9:owned-hint'] if referenced else []
    monkeypatch.setattr(materialized_cache, 'process_references_many', references)
    result = migration._retire_owned_scratch(root.parents[1], 'example', {
        'sealed_pack_hint_files': list(index.receipts.values())})
    assert len(calls) == 1 and len(calls[0]) == 4
    assert result['state'] == ('waiting' if referenced else 'retired')
    assert all(Path(name).exists() is referenced for name in index.receipts)
    assert len(list(source.iterdir())) == 13
    assert packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)['independently_reconstructed_files'] == 13


def test_owned_hint_retirement_rejects_cross_operation_before_any_deletion(fixture, tmp_path):
    source, cold, root, hints, publish = fixture
    index = hints()
    publish(index)
    with pytest.raises(SnapshotError, match='original operation'):
        migration._retire_owned_scratch(tmp_path / 'other-operation', 'example', {
            'sealed_pack_hint_files': list(index.receipts.values())})
    assert all(Path(name).exists() for name in index.receipts)


def test_owned_hint_retirement_rechecks_after_fresh_process_scan(fixture, monkeypatch):
    from stockagent.data_sync import materialized_cache
    source, cold, root, hints, publish = fixture
    index = hints()
    publish(index)
    first = Path(next(iter(index.receipts)))
    def race(paths):
        first.write_bytes(b'changed after the full checksum')
        return []
    monkeypatch.setattr(materialized_cache, 'process_references_many', race)
    with pytest.raises(SnapshotError, match='final retirement check'):
        migration._retire_owned_scratch(root.parents[1], 'example', {
            'sealed_pack_hint_files': list(index.receipts.values())})
    assert all(Path(name).exists() for name in index.receipts)


def test_owned_hint_retirement_reconciles_interruption_without_counting_unproved_reclaim(
        fixture, monkeypatch):
    from stockagent.data_sync import materialized_cache
    source, cold, root, hints, publish = fixture
    index = hints()
    selected = publish(index)
    packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_: [])
    original_unlink = Path.unlink
    attempted = []
    def crash(path, *args, **options):
        if path.parent == root:
            attempted.append(path)
            if len(attempted) == 2:
                raise OSError('injected interrupted owned metadata unlink')
        return original_unlink(path, *args, **options)
    publication = {'sealed_pack_hint_files': list(index.receipts.values())}
    with monkeypatch.context() as patch:
        patch.setattr(Path, 'unlink', crash)
        with pytest.raises(OSError, match='interrupted owned metadata'):
            migration._retire_owned_scratch(root.parents[1], 'example', publication)
    journal = root.parents[1] / 'scratch-retirement/example.json'
    assert all(row['state'] == 'unlink_planned' for row in json.loads(journal.read_bytes())['files'].values())
    result = migration._retire_owned_scratch(root.parents[1], 'example', publication)
    assert result['state'] == 'retired'
    assert result['files'][str(attempted[0])]['state'] == 'already_absent'
    assert result['files'][str(attempted[0])]['allocated_bytes_reclaimed'] == 0
    assert not any(Path(name).exists() for name in index.receipts)
    assert packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)['independently_reconstructed_files'] == 13
