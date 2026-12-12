import hashlib
import json
import os
import sqlite3
from pathlib import Path

import pytest

from scripts import run_offline_replay_pair_migration as runner
from stockagent.data_sync import offline_candidate as candidate, offline_replay_policy as policy
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError


def setup(tmp_path, monkeypatch, *, dataset='fixture-single-candidate'):
    source_root = tmp_path/'C/live'
    source = source_root/'closed-candidate'
    source.mkdir(parents=True)
    (source/'receipt.json').write_text('{"state":"completed"}')
    (source/'data').write_bytes(b'original raw values\n'*301)
    monkeypatch.setitem(policy.SINGLE_SOURCES, dataset, (source.stat().st_ino, 'receipt.json',
        hashlib.sha256((source/'receipt.json').read_bytes()).hexdigest()))
    monkeypatch.setattr(runner, 'ENROLLED', {dataset: source.name})
    monkeypatch.setattr(runner, 'SOURCE_ROOT', source_root)
    workspace, private = tmp_path/'E', tmp_path/'D'
    workspace.mkdir()
    packed.initialize_packed_layout(private, node_id='test')
    owner = tmp_path/'owner.lock'; owner.touch(mode=0o600)
    monkeypatch.setattr(runner, 'COLD', private)
    monkeypatch.setattr(runner, 'COMMON_OWNER', owner)
    monkeypatch.setattr(runner, '_consumer_guard', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runner, '_check_d_primary_mount', lambda *_args: None)
    monkeypatch.setattr(runner, 'private_history_root', lambda *_args, **_kwargs: private)
    monkeypatch.setattr(runner, 'version_policy', lambda *_args: {})
    monkeypatch.setattr(runner.workspace_volume, 'check', lambda **_kwargs: None)
    monkeypatch.setattr(runner.workspace_volume, 'admit', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(runner.workspace_volume, 'native_identity', lambda _: {
        'registration': True, 'free_bytes': 1024**4})
    monkeypatch.setattr(runner.workspace_volume, 'configuration', lambda: {
        'mount_point': str(workspace), 'minimum_free_bytes': 0})
    retention = tmp_path/'retention'; retention.mkdir()
    monkeypatch.setattr(candidate, 'RETENTION', retention)
    (retention/candidate.RESEARCH_PIN_MARKER).write_text(json.dumps({
        'contract': candidate.RESEARCH_PIN_CONTRACT, 'schema_version': 1}))
    return dataset, source, workspace, private


@pytest.mark.parametrize('damage', [None, 'sealed-pack', 'fixed-index', 'index-WAL', 'unsealed-source'])
def test_sdk_sealed_retry_uses_exact_E_proof_without_repeating_unused_C_summaries(
        tmp_path, monkeypatch, damage):
    from stockagent.data_sync import archived_working_sets as working, workspace_relocation as relocation
    from stockagent.data_sync import handoff_index_archive as archive, shioaji_sdk_migration as sdk
    dataset, source, workspace, private = setup(tmp_path, monkeypatch,
                                               dataset='offline-workset-shioaji-sdk')
    monkeypatch.setattr(runner, 'SOURCE_OVERRIDES', {dataset: source})
    monkeypatch.setattr(working, 'ensure_source_view', lambda _name: source)
    monkeypatch.setattr(working, 'source_summary',
                        lambda *_a, **_kw: pytest.fail('unused C summary repeated on SDK retry'))
    (source/'.download.lock').touch(mode=0o600)
    queue = workspace/'migration/offline-replay-pairs-v1'/dataset
    destination, evidence = queue/'empty-destination', queue/'source-index'
    copy = relocation.copy(source, destination, evidence)
    index = evidence/'files.sqlite'
    identity = 'a'*64
    stage = queue/'archive'/identity
    options = {'original_inode': source.stat().st_ino,
               'original_lock_inode': (source/'.download.lock').stat().st_ino,
               'preserved_paths': ['.download.lock', '.stockagent-working-set.json']}
    if damage != 'unsealed-source':
        prepared = archive.prepare(source, stage, dataset, identity, index, **options)
        if damage == 'sealed-pack':
            (stage/prepared['packages'][0]['name']).unlink()
    status = {'contract': runner.CONTRACT, 'dataset': dataset, 'source': str(source), 'mirror': None,
              'source_root': [source.stat().st_dev, source.stat().st_ino], 'mirror_root': None,
              'source_lock_inode': options['original_lock_inode'], 'source_identity': identity,
              'index_sha256': relocation.digest(index), 'files': copy['files']-1,
              'logical_bytes': copy['logical_bytes'], 'SDK_writer_handoff': {'state': 'retained-test-placement'}}
    if damage in {'fixed-index', 'index-WAL'}:
        import sqlite3
        with sqlite3.connect(index) as db:
            db.execute("UPDATE files SET bytes=bytes+1 WHERE path='data'")
        if damage == 'fixed-index':
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            db.close()
    if damage == 'unsealed-source':
        (source/'data').write_bytes(b'new unique value must be retained')
    (queue/'status.json').write_text(json.dumps(status))
    monkeypatch.setattr(sdk, 'require_writer', lambda: {'target': str(destination)})
    class PublicationReached(Exception):
        pass
    calls = []
    def publish(*_a, **_kw):
        calls.append(True)
        raise PublicationReached('exact E accepted; D publication boundary reached')
    monkeypatch.setattr(runner.index_archive_publish, 'publish', publish)
    if damage is None:
        with pytest.raises(PublicationReached):
            runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
        assert calls == [True]
        saved = runner._load(queue/'status.json')
        assert saved['prepared_sha256'] == prepared['identity_sha256']
        assert saved['progress']['stage'] == 'installing_D_objects'
        assert saved['progress']['objects_completed'] == 0
        assert saved['progress']['objects_total'] == len(prepared['packages'])+1
    else:
        with pytest.raises((SnapshotError, FileNotFoundError)):
            runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
        assert not calls
    assert (source/'data').is_file() and (source/'.download.lock').is_file()
    assert not runner._load(queue/'status.json').get('C_payload_retired')
    if damage == 'index-WAL':
        db.close()


def test_single_candidate_round_trip_and_cleanup_resume(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    expected = (source/'data').read_bytes()
    original = runner.stream_repack.cleanup_stage
    def interrupted(*args, **kwargs):
        original(*args, **kwargs)
        raise OSError('crash after E cleanup')
    monkeypatch.setattr(runner.stream_repack, 'cleanup_stage', interrupted)
    with pytest.raises(OSError, match='crash after E cleanup'):
        runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert not (source/'data').exists()
    assert (source/'.download.lock').is_file() and (source/'COLD_SOURCE.json').is_file()
    monkeypatch.setattr(runner.stream_repack, 'cleanup_stage', original)
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert policy.completed(result, dataset)
    restored = candidate.restore(private, workspace, dataset, result['reader_handoff'])
    assert restored['verification'] == 'full'
    assert (Path(restored['target'])/'data').read_bytes() == expected
    assert not (source/'data').exists()
    hit = candidate.restore(private, workspace, dataset, result['reader_handoff'])
    assert hit['verification'] == 'ready-marker' and hit['target'] == restored['target']
    assert runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0}) == result


def test_reviewed_paper_candidate_requires_its_own_full_D_readback(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    monkeypatch.setattr(runner, 'ROOT', tmp_path)
    monkeypatch.setattr(runner, 'D_INSTALL_RESERVE', 0)
    route = '2026-11-25/attempt-fixture'
    receipt = tmp_path/'artifacts/operations/tw_day_trade_minute_curves/postclose_recovery'/route/'application.json'
    receipt.parent.mkdir(parents=True)
    receipt.write_text(json.dumps({
        'successor':str(source), 'status':'blocked_not_applied', 'simulation_only':True,
        'production_order_possible':False, 'broker_orders':0,
        'live_ledger_replaced':False, 'rollback_directory':None,
    }))
    logical = sum(path.stat().st_size for path in source.iterdir())
    monkeypatch.setitem(policy.APPROVED_PAPER_REPAIR_CANDIDATES, dataset, (
        'fixture',source.stat().st_ino,route,hashlib.sha256(receipt.read_bytes()).hexdigest(),2,logical,
    ))
    real_verify = packed.verify_packed_snapshot
    calls = []

    def incorrect_generation(cold, fixed, **kwargs):
        assert cold == private and kwargs['reconstruct_all'] is True
        result = real_verify(cold, fixed, **kwargs)
        assert result['independently_reconstructed_files'] == 3
        calls.append(result['manifest_sha256'])
        return {**result,'snapshot_id':'unrelated-candidate'}

    monkeypatch.setattr(packed, 'verify_packed_snapshot', incorrect_generation)
    with pytest.raises(SnapshotError, match='independent D readback differs'):
        runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert (source/'data').is_file() and len(calls) == 1
    monkeypatch.setattr(packed, 'verify_packed_snapshot', real_verify)
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert policy.completed(result, dataset) and not (source/'data').exists()
    assert not policy.completed({**result,'independent_D_readback':False},dataset)


def test_sdk_resume_after_E_cleanup_keeps_committed_C_progress(tmp_path, monkeypatch):
    from stockagent.data_sync import archived_working_sets as working, workspace_relocation as relocation
    from stockagent.data_sync import shioaji_sdk_migration, working_set_policy

    dataset, source, workspace, private = setup(tmp_path, monkeypatch, dataset='offline-workset-shioaji-sdk')
    monkeypatch.setattr(runner, 'SOURCE_OVERRIDES', {dataset: source})
    for name in ('LOGIN', 'MINUTE'):
        path = tmp_path/(name.lower()+'.lock')
        path.touch(mode=0o600)
        monkeypatch.setattr(shioaji_sdk_migration, name, path)
    monkeypatch.setattr(working, 'ensure_source_view', lambda _dataset: source)
    monkeypatch.setattr(working_set_policy,'enrollments',lambda: {dataset:{'root_inode':source.stat().st_ino}})
    monkeypatch.setattr(working_set_policy,'source_view',lambda _dataset: source)
    lock = source/'.download.lock'
    lock.touch(mode=0o600)
    for n in range(512):
        (source/f'member-{n:04}').write_bytes(b'cached original')
    queue = workspace/'migration/offline-replay-pairs-v1'/dataset
    evidence = queue/'source-index'
    copy = relocation.copy(source, queue/'empty-destination', evidence)
    index = evidence/'files.sqlite'
    identity = 'a'*64
    stage = queue/'archive'/identity
    options = {'original_inode':source.stat().st_ino, 'original_lock_inode':lock.stat().st_ino}
    prepared = runner.handoff_index_archive.prepare(source, stage, dataset, identity, index,
        preserved_paths=['.download.lock'], **options)
    installed = runner.index_archive_publish.publish(private, stage, dataset, identity, index, source.name)
    archived = {'contract':'stockagent.source_local_exact_repack.v1',
        'state':'new_D_head_committed_from_exact_E_source','dataset':dataset,'old_manifest_sha256':identity,
        'new_manifest_sha256':installed['new_manifest_sha256'],'new_snapshot_id':installed['snapshot_id']}
    cleanup = runner.stream_repack.cleanup_stage(private, stage, archived)
    binding = candidate.bind_reader(private, dataset, installed['new_manifest_sha256'], source)
    status = {'contract':runner.CONTRACT,'dataset':dataset,'source':str(source),'mirror':None,
        'source_root':[source.stat().st_dev,source.stat().st_ino],'mirror_root':None,
        'source_lock_inode':lock.stat().st_ino,'source_identity':identity,'index_sha256':relocation.digest(index),
        'files':copy['files']-1,'logical_bytes':copy['logical_bytes'],'D_archive_committed':True,
        'D_manifest_sha256':installed['new_manifest_sha256'],'D_snapshot_id':installed['snapshot_id'],
        'prepared_sha256':prepared['identity_sha256'],'reader_handoff':binding,
        'working_set_handoff':{'state':'original_path_reads_E','dataset':dataset,
                               'manifest_sha256':installed['new_manifest_sha256']},'E_archive_cleanup':cleanup,
        'E_archive_cleanup_before_C_retirement':True}
    (queue/'status.json').write_text(json.dumps(status))
    real_unlink = Path.unlink

    def interrupted(path, *args, **kwargs):
        real_unlink(path, *args, **kwargs)
        if path == source/'data':
            raise OSError('interrupted in the C journal batch')

    monkeypatch.setattr(Path,'unlink',interrupted)
    with pytest.raises(OSError, match='interrupted in the C journal batch'):
        runner.migrate(dataset, workspace, private, {'minimum_free_bytes':0})
    journal = stage/'C-payload-retirement.sqlite'
    assert journal.is_file() and not (source/'data').exists()
    with sqlite3.connect(journal) as db:
        assert db.execute("SELECT state FROM files WHERE path='data'").fetchone() == (1,)
    clock = [0.0]
    unlinks = ['data']
    consumer_checks = []
    monkeypatch.setattr(runner.handoff_source_repack.time,'monotonic',lambda: clock[0])

    def advance_clock(path, *args, **kwargs):
        real_unlink(path, *args, **kwargs)
        if path.parent == source:
            unlinks.append(path.name)
            clock[0] += 1.0

    def check_live_references(_source, _mirror, *, resolved, check_references):
        if check_references:
            with sqlite3.connect(journal) as db:
                for name in unlinks:
                    assert db.execute('SELECT state FROM files WHERE path=?',(name,)).fetchone() == (2,)
            consumer_checks.append(len(unlinks))

    monkeypatch.setattr(Path,'unlink',advance_clock)
    monkeypatch.setattr(runner,'_consumer_guard',check_live_references)
    real_cleanup = runner.stream_repack.cleanup_stage
    cleanup_calls = []

    def verify_final_cleanup(*args, **kwargs):
        assert runner._load(queue/'status.json')['C_payload_retired'] is True
        cleanup_calls.append(True)
        return real_cleanup(*args, **kwargs)

    monkeypatch.setattr(runner.stream_repack,'cleanup_stage',verify_final_cleanup)
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes':0})
    assert result['C_retirement']['files_removed'] == 514
    assert result['C_retirement_progress']['files_total'] == 514
    assert result['C_retirement_worker']['batch_files'] == runner.handoff_source_repack.SDK_RETIREMENT_BATCH_FILES
    assert cleanup_calls == [True]
    assert any(1 < checked < 514 for checked in consumer_checks)
    assert policy.completed(result,dataset)
    assert lock.is_file() and (queue/'empty-destination/data').is_file()


def test_current_call_D_proof_reuses_presence_but_rechecks_exact_pin(tmp_path,monkeypatch):
    from dataclasses import replace
    dataset,_source,workspace,private=setup(tmp_path,monkeypatch)
    result=runner.migrate(dataset,workspace,private,{'minimum_free_bytes':0})
    fixed=packed.resolve_latest_packed(private,dataset)
    checked=[];original=packed._validate_object_presence
    def presence(*args,**kwargs):
        checked.append(True);return original(*args,**kwargs)
    monkeypatch.setattr(packed,'_validate_object_presence',presence)
    candidate.require_reader(private,dataset,result['reader_handoff'])
    assert checked
    monkeypatch.setattr(packed,'_validate_object_presence',lambda *_:pytest.fail('same-call D objects checked twice'))
    candidate.require_reader(private,dataset,result['reader_handoff'],resolved=fixed)
    with pytest.raises(SnapshotError,match='current-call publication proof differs'):
        candidate.require_reader(private,dataset,result['reader_handoff'],resolved=replace(fixed,manifest_sha256='0'*64))
    pin=candidate._pin_path(dataset);value=json.loads(pin.read_text());value['manifest_sha256']='0'*64
    pin.write_text(json.dumps(value))
    with pytest.raises(SnapshotError,match='pin differs'):
        candidate.require_reader(private,dataset,result['reader_handoff'],resolved=fixed)


def test_original_timer_expires_only_unused_E_materialization(tmp_path, monkeypatch):
    from scripts import check_offline_replay_pair_pending as pending
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    monkeypatch.setattr(pending, 'ENROLLED', {dataset: source.name})
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    restored = candidate.restore(private, workspace, dataset, result['reader_handoff'])
    lease = workspace/'restore/offline-candidates/.cache-state/leases'/dataset/(restored['snapshot_id']+'.json')
    body = json.loads(lease.read_bytes()); body['expires_ns'] = 1
    lease.write_text(json.dumps(body))
    assert pending.expired_restore_hint(workspace/'migration/offline-replay-pairs-v1')
    candidate.expire_restore(private, workspace, dataset, result['reader_handoff'])
    assert not Path(restored['target']).exists()
    assert packed.resolve_packed_pin(private, candidate._pin_path(dataset)).manifest_sha256 == result['D_manifest_sha256']
    assert not pending.expired_restore_hint(workspace/'migration/offline-replay-pairs-v1')


@pytest.mark.parametrize('lease_state', ['absent', 'hot', 'cold-only'])
def test_expiry_skips_D_lookup_when_no_lease_can_expire(tmp_path, monkeypatch, lease_state):
    workspace=tmp_path/'E'
    target=workspace/'restore/offline-candidates'
    target.mkdir(parents=True)
    dataset='offline-cache'
    binding={'dataset':dataset,'snapshot_id':'fixed-snapshot'}
    lease=target/'.cache-state/leases'/dataset/'fixed-snapshot.json'
    if lease_state!='absent':
        lease.parent.mkdir(parents=True)
        lease.write_text(json.dumps({'dataset':dataset,'snapshot_id':'fixed-snapshot',
            'state':lease_state,'expires_ns':candidate.time.time_ns()+10**12}))
    def unexpected(*args,**kwargs):
        raise AssertionError('a fresh/nonexistent lease cannot require a D lookup')
    monkeypatch.setattr(candidate,'require_reader',unexpected)
    result=candidate.expire_restore(tmp_path/'D',workspace,dataset,binding)
    assert result['payloads_removed']==0
    assert result['state'] in {'no_materialized_lease','no_expired_materialization'}


def test_expiry_unknown_metadata_still_uses_original_fail_closed_reader(tmp_path, monkeypatch):
    target=tmp_path/'E/restore/offline-candidates'
    lease=target/'.cache-state/leases/offline-cache/fixed-snapshot.json'
    lease.parent.mkdir(parents=True)
    lease.write_text('{invalid')
    def original_guard(*args):
        raise candidate.SnapshotError('original D pin is invalid')
    monkeypatch.setattr(candidate,'require_reader',original_guard)
    with pytest.raises(candidate.SnapshotError,match='original D pin'):
        candidate.expire_restore(tmp_path/'D',tmp_path/'E','offline-cache',{'snapshot_id':'fixed-snapshot'})


def test_shared_live_hardlinks_block_before_hashing(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    live = tmp_path/'live-ledger'; os.link(source/'data', live)
    with pytest.raises(SnapshotError, match='external hardlinks'):
        runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert live.exists() and (source/'data').exists()
    assert not (workspace/'migration/offline-replay-pairs-v1'/dataset/'source-index').exists()


def test_known_shared_inode_skips_full_tree_but_cannot_grant_admission(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    live = source.parent/'live-signals'; os.link(source/'data', live)
    monkeypatch.setitem(policy.SHARED_LIVE_HINTS, dataset, ('data', 'live-signals'))
    original = candidate.offline_replay_pairs._namespace
    monkeypatch.setattr(candidate.offline_replay_pairs, '_namespace', lambda *_: pytest.fail('unnecessary full scan'))
    with pytest.raises(SnapshotError, match='external hardlinks'):
        candidate.check_source(source, dataset)
    live.unlink()
    with pytest.raises(pytest.fail.Exception, match='unnecessary full scan'):
        candidate.check_source(source, dataset)
    monkeypatch.setattr(candidate.offline_replay_pairs, '_namespace', original)
    assert candidate.check_source(source, dataset)['files'] == 2


def test_internal_hardlinks_archive_all_names_but_count_allocation_once(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    os.link(source/'data', source/'another-name')
    allocated = sum((source/n).stat().st_blocks*512 for n in ('receipt.json', 'data'))
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert result['C_retirement']['estimated_allocated_bytes_reclaimed'] == allocated
    restored = candidate.restore(private, workspace, dataset, result['reader_handoff'])
    root = Path(restored['target'])
    assert (root/'data').read_bytes() == (root/'another-name').read_bytes()


def test_changed_receipt_and_reader_pin_protect_source(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    raw = (source/'receipt.json').read_bytes()
    (source/'receipt.json').write_bytes(b'changed')
    with pytest.raises(SnapshotError, match='completion receipt'):
        runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    (source/'receipt.json').write_bytes(raw)
    def refuse(*args):
        raise SnapshotError('reader pin missing')
    monkeypatch.setattr(candidate, 'bind_reader', refuse)
    with pytest.raises(SnapshotError, match='reader pin missing'):
        runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert (source/'data').exists()


def test_fixed_reader_can_pin_the_validated_snapshot_after_latest_moves(tmp_path, monkeypatch):
    dataset, source, _, private = setup(tmp_path, monkeypatch)
    first = packed.publish_packed_snapshot(private, dataset, source)
    (source/'data').write_bytes(b'a different latest observation\n')
    newest = packed.publish_packed_snapshot(private, dataset, source)
    assert newest.manifest_sha256 != first.manifest_sha256
    with pytest.raises(SnapshotError, match='does not bind'):
        candidate.bind_reader(private, dataset, first.manifest_sha256, source)
    pinned = candidate.bind_reader(private, dataset, first.manifest_sha256, source,
                                   fixed_snapshot_id=first.manifest['snapshot_id'])
    candidate.require_reader(private, dataset, pinned)
    assert pinned['snapshot_id'] == first.manifest['snapshot_id']
    with pytest.raises(SnapshotError, match='does not bind'):
        candidate.bind_reader(private, dataset, first.manifest_sha256, source,
                              fixed_snapshot_id=newest.manifest['snapshot_id'])


def test_single_completion_requires_reader_handoff(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    assert policy.completed(result, dataset)
    result['reader_handoff']['manifest_sha256'] = 'b'*64
    assert not policy.completed(result, dataset)
    with pytest.raises(SnapshotError, match='pin changed'):
        candidate.restore(private, workspace, dataset, result['reader_handoff'])


def test_E_capacity_checked_for_fetch_but_not_a_verified_cache_hit(tmp_path, monkeypatch):
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    identity = runner.workspace_volume.native_identity
    monkeypatch.setattr(runner.workspace_volume, 'native_identity', lambda _: {'registration': True, 'free_bytes': 0})
    with pytest.raises(SnapshotError, match='source_workspace_backing_headroom_exhausted'):
        candidate.restore(private, workspace, dataset, result['reader_handoff'])
    assert not (workspace/'restore/offline-candidates'/dataset/result['D_snapshot_id']).exists()
    monkeypatch.setattr(runner.workspace_volume, 'native_identity', identity)
    first = candidate.restore(private, workspace, dataset, result['reader_handoff'])
    monkeypatch.setattr(runner.workspace_volume, 'native_identity', lambda _: pytest.fail('verified hit requested space'))
    hit = candidate.restore(private, workspace, dataset, result['reader_handoff'])
    assert hit['verification'] == 'ready-marker' and hit['target'] == first['target']


def test_materialized_reader_forwards_explicit_native_pack_option(tmp_path, monkeypatch):
    from stockagent.data_sync import materialized_cache
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes': 0})
    original = materialized_cache.fetch_packed_snapshot
    options = []
    def fetch(*args, **kwargs):
        options.append(kwargs)
        return original(*args)
    monkeypatch.setattr(materialized_cache, 'fetch_packed_snapshot', fetch)
    materialized_cache.use_materialized_snapshot(private, workspace/'restore/test-native', dataset,
        snapshot_id=result['D_snapshot_id'], d_primary_native_pack_reads=True)
    assert options == [{'d_primary_native_pack_reads': True}]


def test_reviewed_reader_reclaims_interrupted_copies_before_capacity_admission(tmp_path, monkeypatch):
    from stockagent.data_sync import materialized_cache, working_set_policy
    dataset, source, workspace, private = setup(tmp_path, monkeypatch)
    expected = (source/'data').read_bytes()
    result = runner.migrate(dataset, workspace, private, {'minimum_free_bytes':0})
    binding = result['reader_handoff']
    sid = binding['snapshot_id']
    partial = workspace/'restore/offline-candidates'/dataset/(f'.{sid}.partial.'+'a'*32)
    partial.mkdir(parents=True)
    (partial/'data').write_bytes(expected)
    (partial/'unknown').write_bytes(b'preserved evidence')
    unrelated = partial.parent/'.another-release.partial.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
    unrelated.mkdir()
    (unrelated/'original').write_bytes(b'other generation')
    monkeypatch.setattr(working_set_policy, 'enrollments', lambda:{dataset:{'source':str(source)}})
    admitted=[]
    def measure_backing(_config):
        assert not (partial/'data').exists()
        assert (partial/'unknown').read_bytes()==b'preserved evidence'
        admitted.append(True)
        return {'registration': True, 'free_bytes': 1024**4}
    monkeypatch.setattr(runner.workspace_volume, 'native_identity', measure_backing)
    restored = candidate.restore(private, workspace, dataset, binding, prune_interrupted=True)
    assert admitted and (Path(restored['target'])/'data').read_bytes()==expected
    assert (unrelated/'original').read_bytes()==b'other generation'
    record=workspace/'migration/offline-replay-pairs-v1'/dataset/'abandoned-copy-cleanup.json'
    audit=json.loads(record.read_bytes())
    assert audit['state']=='completed' and audit['deleted_files']==1
    monkeypatch.setattr(materialized_cache,'prune_partial_materializations',
        lambda *_a,**_kw:pytest.fail('unchanged retained unknowns were repeatedly decoded'))
    candidate._prune_interrupted_working_reader(private,workspace,dataset,binding)
    assert (partial/'unknown').exists()


def test_automatic_reader_cleanup_rejects_unreviewed_dataset(tmp_path, monkeypatch):
    from stockagent.data_sync import working_set_policy
    dataset, source, workspace, private = setup(tmp_path,monkeypatch)
    result=runner.migrate(dataset,workspace,private,{'minimum_free_bytes':0})
    monkeypatch.setattr(working_set_policy,'enrollments',lambda:{})
    with pytest.raises(SnapshotError,match='reviewed working set'):
        candidate.restore(private,workspace,dataset,result['reader_handoff'],prune_interrupted=True)
    assert not (workspace/'restore/offline-candidates'/dataset/result['D_snapshot_id']).exists()
