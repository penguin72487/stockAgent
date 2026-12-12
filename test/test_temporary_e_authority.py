import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from stockagent.data_sync import packed_snapshots as packed, retained_source_layout, sealed_history_retirement, stream_repack, temporary_e_authority as temporary
from stockagent.data_sync.desync_snapshots import SnapshotError
from scripts import run_stream_packed_repack as stream_cli
from scripts import run_prepared_stream_install_queue as queue


def test_D_only_layout_verification_uses_the_existing_sealed_control_lease(tmp_path, monkeypatch):
    cold, workspace = tmp_path/'D', tmp_path/'E'
    name, digest = 'tw-shioaji-history', 'e'*64
    stage = retained_source_layout.stage_path(workspace, name, digest)
    config = {'mount_point': str(workspace)}
    admitted = []

    @contextmanager
    def reserve(_controls, *, key, maximum_growth_bytes, capacity_bytes, minimum_free_bytes):
        assert key == digest and minimum_free_bytes == 60*1024**3
        assert maximum_growth_bytes == retained_source_layout.CONTROL_BYTES
        yield {'other_reserved_growth_bytes': 37}

    def guest_reserve(c, *, sealed_drain):
        assert c == config and sealed_drain
        return 60*1024**3

    def admit(size, *, c, sealed_drain):
        assert c == config and sealed_drain
        admitted.append(size)

    def verify(*_args, **_kwargs):
        assert admitted == [retained_source_layout.CONTROL_BYTES+37]
        assert not (stage/'prepared.json').exists()
        stage.mkdir(parents=True)
        return {'prepared_sha256': None, 'snapshot_id': 'fixed', 'identity_sha256': 'a'*64}

    monkeypatch.setattr(stream_cli, 'reserve_capacity', reserve)
    monkeypatch.setattr(stream_cli.workspace_volume, 'guest_write_reserve', guest_reserve)
    monkeypatch.setattr(stream_cli.workspace_volume, 'admit', admit)
    monkeypatch.setattr(retained_source_layout, 'prepare', verify)
    result = stream_cli.retain_layout(cold, workspace, stage, name, digest, config,
                                      guard=lambda: None, report=lambda _e: None)
    assert result['new_D_payload_bytes'] == 0 and result['new_manifest_sha256'] == digest


def sealed(tmp_path, monkeypatch):
    source, cold, stage = tmp_path/'source', tmp_path/'cold', tmp_path/'stage'
    (source/'one').mkdir(parents=True)
    (source/'one/a.txt').write_bytes(b'first source bytes')
    (source/'b.parquet').write_bytes(b'raw parquet fixture')
    (source/'one/link').symlink_to('../b.parquet')
    old = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='test', pack_buckets=2)
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_args, **_kwargs: None)
    def wait_for_capacity(*_args):
        raise SnapshotError('simulated D capacity wait')
    with pytest.raises(SnapshotError, match='capacity wait'):
        stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, admit_install=wait_for_capacity)
    return source, cold, stage, old


@pytest.mark.parametrize('dataset', ['openbb-task-shards-local', 'local-bybit',
    'keyed-public-catalogs', 'local-public-economic', 'local-taifex-public-history',
    'tw-index-options-daily', 'training-dataset-recipes', 'tw-shioaji-history'])
def test_retained_D_layout_preserves_head_and_retires_only_the_sealed_E_copy(tmp_path, monkeypatch, dataset):
    public_source = retained_source_layout.PUBLIC_SOURCES.get(dataset)
    source_name = public_source[0] if public_source else 'source'
    source, cold, workspace = (tmp_path/name for name in (source_name, 'cold', 'E'))
    source.mkdir()
    (source/'old.txt').write_text('old value')
    policy = {'role': public_source[1]} if public_source else {'shared_export': 'false', 'nas_export': 'false'}
    packed.initialize_packed_layout(cold, node_id='test')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    original = packed.publish_packed_snapshot(cold, dataset, source, node_id='test', pack_buckets=8,
                                              file_chunk_bytes=64, metadata=policy)
    first_stage = retained_source_layout.stage_path(workspace, dataset, original.manifest_sha256)
    initial = stream_repack.repack(cold, first_stage, dataset, original.manifest_sha256, node_id='test')
    anchor = {'contract': 'stockagent.source_local_exact_repack.v1', 'private': public_source is None,
              'state': 'new_D_head_committed_from_exact_E_source', 'dataset': dataset,
              'source_mode': 'D_streamed_to_E_dataset_pack', 'pack_layout': 'source-dataset-v1',
              'old_manifest_sha256': original.manifest_sha256, 'new_manifest_sha256': initial['new_manifest_sha256'],
              'new_snapshot_id': initial['snapshot_id'], 'files': initial['files'], 'logical_bytes': initial['logical_bytes']}
    directory = workspace/'migration/source-local-exact-repack'/dataset
    directory.mkdir(parents=True)
    (directory/(initial['new_manifest_sha256']+'.json')).write_text(json.dumps(anchor))
    stream_repack.cleanup_stage(cold, first_stage, anchor)

    names = [f'new-{n}.txt' for n in range(8)]
    first = names[0]
    second = next(n for n in names[1:] if packed._bucket_for_path(n, 8) != packed._bucket_for_path(first, 8))
    for name in (first, second):
        (source/name).write_text(name)
    current = packed.publish_packed_snapshot(cold, dataset, source, node_id='test', pack_buckets=8,
        file_chunk_bytes=64, pack_layout=packed.SOURCE_DATASET_PACK_LAYOUT, pack_target_bytes=0, metadata=policy)
    expected = current.manifest_sha256
    stage = retained_source_layout.stage_path(workspace, dataset, expected)
    def wait_for_capacity(*_args):
        raise SnapshotError('simulated D capacity wait')
    with pytest.raises(SnapshotError, match='capacity wait'):
        stream_repack.repack(cold, stage, dataset, expected, node_id='test', admit_install=wait_for_capacity)
    temporary.expose(cold, stage, dataset, expected)

    changed_anchor_generation = dataset == 'local-bybit'
    if changed_anchor_generation:
        anchor_object = packed._object_relpath('packs', json.loads(
            (first_stage/'prepared.json').read_text())['packages'][0]['sha256'], '.zip')
        (cold/anchor_object).touch()

    batch_limit = max(row['bytes'] for row in [*current.manifest['archive']['objects'],
                                                current.manifest['archive']['inventory']])
    monkeypatch.setattr(packed, 'MAX_NATIVE_HASH_BATCH_BYTES', batch_limit)
    hashed = []
    def hash_batch(paths):
        assert sum(path.stat().st_size for path in paths) <= batch_limit
        locks = cold/'.local-state/locks'
        with packed._try_publication_lock(locks/'publish-retention-global.lock'), \
                packed._try_publication_lock(locks/f'publish-{dataset}.lock'):
            result = {path: packed.sha256_file(path) for path in paths}
        hashed.extend(paths)
        return result

    def touch_while_checking(paths):
        result = hash_batch(paths)
        paths[-1].touch()
        return result

    with pytest.raises(SnapshotError, match='object changed during validation'):
        retained_source_layout.prepare(cold, workspace, dataset, expected, guard=lambda: None,
                                       progress=lambda _event: None, hash_batch=touch_while_checking)
    assert not (stage/retained_source_layout.PROOF).exists()
    assert (stage/'prepared.json').is_file()
    hashed.clear()
    progress = []
    proof = retained_source_layout.prepare(cold, workspace, dataset, expected, guard=lambda: None,
                                           progress=progress.append, hash_batch=hash_batch)
    assert proof['original_install_pack_count'] == proof['ordered_delta_pack_count'] == 1
    assert (proof['previous_full_SHA_bytes'] == 0) is changed_anchor_generation
    assert len(hashed) == (3 if changed_anchor_generation else 2)
    assert progress[0]['objects_completed'] == 0 and progress[0]['objects_total'] == 2
    assert any(event.get('objects_completed') == 2 for event in progress)
    receipt = {'contract': retained_source_layout.CONTRACT, 'state': retained_source_layout.STATE,
               'dataset': dataset, 'old_manifest_sha256': expected, 'new_manifest_sha256': expected,
               'new_snapshot_id': current.manifest['snapshot_id'], 'D_layout_sha256': proof['identity_sha256']}
    with temporary.borrow(stage, dataset, expected):
        with pytest.raises(packed.PackedPublicationBusy):
            stream_cli.cleanup_completed_stage(cold, stage, receipt)
    stale = {**receipt, 'D_layout_sha256': 'a'*64}
    with pytest.raises(SnapshotError, match='does not prove'):
        stream_cli.cleanup_completed_stage(cold, stage, stale)
    with temporary.borrow(stage, dataset, expected) as visible:
        assert visible.manifest['dataset'] == dataset
    assert stream_cli.cleanup_completed_stage(cold, stage, receipt)['state'] == 'completed'
    assert stream_cli.cleanup_completed_stage(cold, stage, receipt)['state'] == 'completed'
    assert not (stage/'install.json').exists()
    assert packed.resolve_latest_packed(cold, dataset).manifest_sha256 == expected


@pytest.mark.parametrize('exposed', [False, True])
def test_advanced_head_can_retire_its_duplicate_only_after_exact_fixed_D_readback(tmp_path, monkeypatch, exposed):
    source, cold, workspace, materialized = (tmp_path/name for name in ('source','cold','E','pins'))
    source.mkdir()
    materialized.mkdir()
    (source/'saved.txt').write_text('original history')
    dataset = 'training-dataset-recipes'
    packed.initialize_packed_layout(cold, node_id='test')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    old = packed.publish_packed_snapshot(cold, dataset, source, node_id='test')
    expected = old.manifest_sha256
    stage = retained_source_layout.stage_path(workspace, dataset, expected)
    def stop_before_install(*_args):
        raise SnapshotError('synthetic D capacity wait')
    with pytest.raises(SnapshotError, match='capacity wait'):
        stream_repack.repack(cold, stage, dataset, expected, node_id='test',
                             materialized_pin_root=materialized, admit_install=stop_before_install)
    if exposed:
        temporary.expose(cold, stage, dataset, expected)
    (source/'saved.txt').write_text('later version')
    current = packed.publish_packed_snapshot(cold, dataset, source, node_id='test')
    assert old.manifest_sha256 != current.manifest_sha256
    plan = sealed_history_retirement.plan(cold, stage, dataset, expected)
    assert plan['D_peak_growth_bytes'] == 0 and plan['E_reclaimable_bytes'] > 0
    def run(hash_batch):
        return sealed_history_retirement.retire(cold, workspace, materialized, dataset, expected,
            guard=lambda: None, progress=lambda _event: None, hash_batch=hash_batch)
    with pytest.raises(SnapshotError, match='readback SHA differs'):
        run(lambda paths: {path: 'a'*64 for path in paths})
    assert not (stage/'cleanup.json').exists()
    def hash_batch(paths):
        return {path: packed.sha256_file(path) for path in paths}
    if exposed:
        with temporary.borrow(stage, dataset, expected):
            with pytest.raises(packed.PackedPublicationBusy):
                run(hash_batch)
        assert (stage/temporary.MARKER).exists() and not (stage/'cleanup.json').exists()
        with monkeypatch.context() as simulation:
            def interrupt(*_args):
                raise OSError('interrupted after view retirement')
            simulation.setattr(stream_repack, '_retire_prepared_members', interrupt)
            with pytest.raises(OSError, match='interrupted after view retirement'):
                run(hash_batch)
        assert not (stage/temporary.MARKER).exists()
        assert (stage/temporary.RETIREMENT_RECEIPT).is_file() and not (stage/'cleanup.json').exists()
    result = run(hash_batch)
    assert result['state'] == 'completed' and result['E_cleanup']['files_removed'] == 3
    if exposed:
        assert result['temporary_E_authority_retirement']['new_manifest_sha256'] == expected
        assert result['D_independent_SHA_bytes'] == 0
    assert run(None) == result
    assert packed.resolve_latest_packed(cold, dataset).manifest_sha256 == current.manifest_sha256
    assert packed.resolve_packed_snapshot_id(cold, dataset, old.manifest['snapshot_id']).manifest_sha256 == expected
    assert (materialized/'.stream-repack-pins'/dataset/(expected+'.pin.json')).is_file()


@pytest.mark.parametrize(('publisher_interrupted', 'original_parked'), [(False, False), (True, False), (False, True)])
def test_advanced_head_retires_an_interrupted_install_using_its_exact_D_generation(
        tmp_path, monkeypatch, publisher_interrupted, original_parked):
    source, cold, workspace, pins = (tmp_path/name for name in ('source','cold','E','pins'))
    source.mkdir()
    pins.mkdir()
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    packed.initialize_packed_layout(cold, node_id='test')
    dataset = 'training-dataset-recipes'
    (source/'recipe.txt').write_text('original recipe')
    (source/'settings.json').write_text('{"window": 8}')
    original = packed.publish_packed_snapshot(cold, dataset, source, node_id='test')
    expected = original.manifest_sha256
    stage = retained_source_layout.stage_path(workspace, dataset, expected)

    def interrupted(*_a, **_kw):
        raise OSError('interrupted after fixed manifest commit')

    if publisher_interrupted:
        with monkeypatch.context() as context:
            context.setattr(stream_repack, '_notify_committed_repack', interrupted)
            with pytest.raises(OSError, match='after fixed manifest commit'):
                stream_repack.repack(cold, stage, dataset, expected, node_id='test', materialized_pin_root=pins)
    else:
        stream_repack.repack(cold, stage, dataset, expected, node_id='test', materialized_pin_root=pins)
    journal_path = stage/'install.json'
    journal = json.loads(journal_path.read_bytes())
    assert journal['state'] == 'head_pending'
    successor = packed.resolve_latest_packed(cold, dataset)
    assert successor.manifest_sha256 == journal['new_manifest_sha256']
    (source/'recipe.txt').write_text('later recipe')
    latest = packed.publish_packed_snapshot(cold, dataset, source, node_id='test')

    journal_path.write_text(json.dumps({**journal, 'new_manifest_sha256':'a'*64}))
    with pytest.raises(SnapshotError, match='successor differs'):
        sealed_history_retirement.plan(cold, stage, dataset, expected)
    assert not (stage/'cleanup.json').exists()
    journal_path.write_text(json.dumps(journal))
    assert sealed_history_retirement.plan(cold, stage, dataset, expected)['E_reclaimable_bytes'] > 0

    if original_parked:
        from stockagent.data_sync import drive_direct_packs as drive, drive_migration_spool as spool, local_migration_window

        new_objects = {row['relpath'] for row in successor.manifest['archive']['objects']}
        old_only = [item for item in original.manifest['archive']['objects'] if item['relpath'] not in new_objects]
        assert old_only
        (cold/old_only[0]['relpath']).unlink()
        monkeypatch.setattr(local_migration_window, 'restore_waiver', lambda: 'a'*64)
        monkeypatch.setattr(drive, '_completed_history_plan', lambda *_a: {'members':[]})
        with pytest.raises(SnapshotError, match='does not cover the exact original'):
            sealed_history_retirement.retire(cold, workspace, pins, dataset, expected,
                guard=lambda: None, progress=lambda _event: None, hash_batch=None)
        assert not (stage/'cleanup.json').exists()
        members = sorted(spool.encoded_members(cold, original), key=lambda item: (item['bytes'], item['relative']))
        monkeypatch.setattr(drive, '_completed_history_plan', lambda *_a: {'members':members})

    checked = set()

    def hash_batch(paths):
        checked.update(path.name.split('.')[0] for path in paths)
        return {path: packed.sha256_file(path) for path in paths}

    result = sealed_history_retirement.retire(cold, workspace, pins, dataset, expected,
        guard=lambda: None, progress=lambda _event: None, hash_batch=hash_batch)
    assert result['state'] == 'completed' and result['D_reused_install_objects'] == len(journal['installed'])
    assert not checked.intersection(row['sha256'] for row in journal['installed'])
    assert packed.resolve_latest_packed(cold, dataset).manifest_sha256 == latest.manifest_sha256
    assert bool(result.get('original_encoded_members_in_Drive')) is original_parked
    assert packed.resolve_packed_snapshot_id(cold, dataset, original.manifest['snapshot_id'],
                                             require_objects=not original_parked).manifest_sha256 == expected


def test_sealed_stage_is_a_real_local_packed_root_without_payload_copy(tmp_path, monkeypatch):
    source, cold, stage, old = sealed(tmp_path, monkeypatch)
    prepared = stream_repack._read_prepared(stage, 'fixture', old.manifest_sha256)
    before = {item['name']: (stage/item['name']).stat().st_ino
              for item in [*prepared['packages'], prepared['inventory']]}
    marker = temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    assert marker['state'] == 'ready' and marker['local_only'] and not marker['D_retirement_authorized']
    resolved = packed.resolve_latest_packed(stage, 'fixture')
    assert resolved.manifest_sha256 == marker['manifest_sha256']
    assert resolved.manifest['metadata']['physical_repack_original_manifest_sha256'] == old.manifest_sha256
    assert {item['name']: (stage/item['name']).stat().st_ino
            for item in [*prepared['packages'], prepared['inventory']]} == before
    assert all((stage/name).stat().st_nlink == 1 for name in before)
    assert temporary.expose(cold, stage, 'fixture', old.manifest_sha256) == marker
    restored = packed.fetch_packed_snapshot(stage, tmp_path/'restore', resolved)
    assert (restored/'one/a.txt').read_bytes() == (source/'one/a.txt').read_bytes()
    assert (restored/'b.parquet').read_bytes() == (source/'b.parquet').read_bytes()
    assert (restored/'one/link').readlink().as_posix() == '../b.parquet'
    assert packed.resolve_latest_packed(cold, 'fixture').manifest_sha256 == old.manifest_sha256


def test_interrupted_metadata_publication_resumes_same_fixed_generation(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    original = packed.write_immutable_json
    def interrupted(path, value):
        original(path, value)
        raise OSError('interrupted after manifest')
    monkeypatch.setattr(packed, 'write_immutable_json', interrupted)
    with pytest.raises(OSError, match='interrupted after manifest'):
        temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    assert json.loads((stage/temporary.MARKER).read_text())['state'] == 'preparing'
    monkeypatch.setattr(packed, 'write_immutable_json', original)
    assert temporary.expose(cold, stage, 'fixture', old.manifest_sha256)['state'] == 'ready'


def test_modified_sealed_member_or_changed_head_is_not_exposed(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    prepared = stream_repack._read_prepared(stage, 'fixture', old.manifest_sha256)
    pack = stage/prepared['packages'][0]['name']
    pack.write_bytes(b'changed')
    with pytest.raises(SnapshotError, match='generation changed'):
        temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    assert not (stage/temporary.MARKER).exists()


def test_stage_cleanup_waits_for_temporary_authority_retirement(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, node_id='test')
    receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
               'state': 'new_D_head_committed_from_exact_E_source', 'dataset': 'fixture',
               'old_manifest_sha256': old.manifest_sha256, 'new_manifest_sha256': result['new_manifest_sha256'],
               'new_snapshot_id': result['snapshot_id']}
    with pytest.raises(SnapshotError, match='authority must be retired'):
        stream_repack.cleanup_stage(cold, stage, receipt)
    assert packed.resolve_latest_packed(stage, 'fixture').manifest_sha256


def test_active_temporary_reader_blocks_retirement_until_D_commit_and_release(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, node_id='test')
    receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
               'state': 'new_D_head_committed_from_exact_E_source', 'dataset': 'fixture',
               'old_manifest_sha256': old.manifest_sha256, 'new_manifest_sha256': result['new_manifest_sha256'],
               'new_snapshot_id': result['snapshot_id']}
    with temporary.borrow(stage, 'fixture', old.manifest_sha256) as resolved:
        assert resolved.manifest_sha256
        with pytest.raises(packed.PackedPublicationBusy):
            temporary.retire(cold, stage, receipt)
    assert stream_cli.cleanup_completed_stage(cold, stage, receipt)['state'] == 'completed'
    assert receipt['E_temporary_authority_retirement']['state'] == 'retired'
    assert not (stage/temporary.MARKER).exists()
    with pytest.raises(SnapshotError, match='marker is missing'):
        with temporary.borrow(stage, 'fixture', old.manifest_sha256):
            pass


def test_retirement_resumes_after_head_unlink_without_touching_payload(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, node_id='test')
    receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
               'state': 'new_D_head_committed_from_exact_E_source', 'dataset': 'fixture',
               'old_manifest_sha256': old.manifest_sha256, 'new_manifest_sha256': result['new_manifest_sha256'],
               'new_snapshot_id': result['snapshot_id']}
    original = packed._fsync_directory
    failed = False
    def interrupted(path):
        nonlocal failed
        if path == stage/'heads/fixture' and not failed:
            failed = True
            raise OSError('interrupted after temporary head unlink')
        return original(path)
    monkeypatch.setattr(packed, '_fsync_directory', interrupted)
    with pytest.raises(OSError, match='interrupted after temporary head unlink'):
        temporary.retire(cold, stage, receipt)
    assert json.loads((stage/temporary.MARKER).read_text())['pending'] == 'head'
    monkeypatch.setattr(packed, '_fsync_directory', original)
    assert temporary.retire(cold, stage, receipt)['state'] == 'retired'
    assert stream_repack.cleanup_stage(cold, stage, receipt)['state'] == 'completed'


def test_retirement_does_not_discard_E_when_D_generation_changes(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, node_id='test')
    receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
               'state': 'new_D_head_committed_from_exact_E_source', 'dataset': 'fixture',
               'old_manifest_sha256': old.manifest_sha256, 'new_manifest_sha256': result['new_manifest_sha256'],
               'new_snapshot_id': result['snapshot_id']}
    resolved = packed.resolve_latest_packed(cold, 'fixture')
    obj = cold/resolved.manifest['archive']['objects'][0]['relpath']
    obj.write_bytes(b'changed')
    with pytest.raises(SnapshotError, match='generation changed'):
        temporary.retire(cold, stage, receipt)
    assert (stage/temporary.MARKER).exists()


def test_incomplete_E_metadata_can_be_retired_after_D_commit(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    original = packed.write_immutable_json
    def interrupted(path, value):
        original(path, value)
        raise OSError('interrupted after manifest')
    monkeypatch.setattr(packed, 'write_immutable_json', interrupted)
    with pytest.raises(OSError, match='interrupted after manifest'):
        temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    monkeypatch.setattr(packed, 'write_immutable_json', original)
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, node_id='test')
    receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
               'state': 'new_D_head_committed_from_exact_E_source', 'dataset': 'fixture',
               'old_manifest_sha256': old.manifest_sha256, 'new_manifest_sha256': result['new_manifest_sha256'],
               'new_snapshot_id': result['snapshot_id']}
    assert stream_cli.cleanup_completed_stage(cold, stage, receipt)['state'] == 'completed'
    assert receipt['E_temporary_authority_retirement']['state'] == 'retired'


def test_cleanup_retry_retains_the_prior_authority_retirement_receipt(tmp_path, monkeypatch):
    _source, cold, stage, old = sealed(tmp_path, monkeypatch)
    temporary.expose(cold, stage, 'fixture', old.manifest_sha256)
    result = stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256, node_id='test')
    receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
               'state': 'new_D_head_committed_from_exact_E_source', 'dataset': 'fixture',
               'old_manifest_sha256': old.manifest_sha256, 'new_manifest_sha256': result['new_manifest_sha256'],
               'new_snapshot_id': result['snapshot_id']}
    cleanup = stream_repack.cleanup_stage
    monkeypatch.setattr(stream_repack, 'cleanup_stage',
                        lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError('cleanup interrupted')))
    with pytest.raises(OSError, match='cleanup interrupted'):
        stream_cli.cleanup_completed_stage(cold, stage, receipt)
    assert not (stage/temporary.MARKER).exists()
    monkeypatch.setattr(stream_repack, 'cleanup_stage', cleanup)
    resumed = {key: value for key, value in receipt.items() if key != 'E_temporary_authority_retirement'}
    assert stream_cli.cleanup_completed_stage(cold, stage, resumed)['state'] == 'completed'
    assert resumed['E_temporary_authority_retirement']['state'] == 'retired'


def test_prepared_scheduler_creates_and_reuses_real_E_view_when_D_is_full(tmp_path, monkeypatch):
    source, cold = tmp_path/'source', tmp_path/'cold'
    workspace = tmp_path/'workspace'
    source.mkdir()
    (source/'sample.txt').write_bytes(b'full-source fixture')
    old = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_args, **_kwargs: None)
    stage = workspace/'migration/stream-source-repack-v1/fixture'/old.manifest_sha256
    with pytest.raises(SnapshotError, match='capacity wait'):
        stream_repack.repack(cold, stage, 'fixture', old.manifest_sha256,
            admit_install=lambda *_args: (_ for _ in ()).throw(SnapshotError('capacity wait')))
    root = workspace/'migration/source-local-exact-repack'
    root.mkdir(parents=True)
    (root/'queue-status.json').write_text(json.dumps({
        'contract': queue.q.CONTRACT+'.status', 'entries': [{'dataset': 'fixture',
        'expected_manifest_sha256': old.manifest_sha256, 'origin': 'cold', 'state': 'retrying',
        'E_prepared': True}]}))
    def no_writer(*_args, **_kwargs):
        pytest.fail('capacity wait must not start a D writer')
    first, = queue.run_once(workspace, cold, free_bytes=0, runner=no_writer, now=lambda: 1000, code_sha='test')
    second, = queue.run_once(workspace, cold, free_bytes=0, runner=no_writer, now=lambda: 1060, code_sha='test')
    assert first['state'] == second['state'] == 'waiting_capacity'
    assert first['E_temporary_authority_ready'] and second['E_temporary_authority_ready']
    with temporary.borrow(stage, 'fixture', old.manifest_sha256) as resolved:
        assert resolved.manifest['source']['files'] == 1
    assert packed.resolve_latest_packed(cold, 'fixture').manifest_sha256 == old.manifest_sha256
