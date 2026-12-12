import os
import json
import sqlite3
import subprocess
from contextlib import ExitStack
from pathlib import Path

import pytest

from stockagent.data_sync import handoff_index_archive, index_archive_publish, offline_replay_pairs as pairs
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from scripts import run_offline_replay_pair_migration as runner


def test_common_owner_initializes_after_boot_and_never_replaces_busy_lock(tmp_path):
    path = tmp_path/'canonical-owner.lock'
    with ExitStack() as first:
        runner._owner(first, path)
        inode = path.stat().st_ino
        with ExitStack() as second:
            with pytest.raises(BlockingIOError):
                runner._owner(second, path)
        assert path.stat().st_ino == inode
    with ExitStack() as resumed:
        runner._owner(resumed, path)
        assert path.stat().st_ino == inode


@pytest.mark.parametrize('error', [
    SnapshotError('offline candidate external hardlinks retain live source names'),
    SnapshotError('publication owner busy: publish-retention-global.lock'),
    SnapshotError('native E workspace operation failed: WSL UtilAcceptVsock: accept4 failed 110'),
    runner.CapacityDeferred('filesystem_headroom_exhausted',available_bytes=10,
        reserved_and_requested_growth_bytes=20,minimum_free_bytes=5),
    subprocess.TimeoutExpired([runner.workspace_volume.POWERSHELL, '-NonInteractive'], 60),
])
def test_protected_or_transient_work_is_a_deferral_not_a_worker_failure(tmp_path, monkeypatch, error):
    workspace = tmp_path/'E'; workspace.mkdir()
    monkeypatch.setattr(runner, 'ENROLLED', {'fixture': 'fixture'})
    monkeypatch.setattr(runner.workspace_volume, 'configuration', lambda: {'mount_point': str(workspace)})
    monkeypatch.setattr(runner.workspace_volume, 'check', lambda **kw: None)
    monkeypatch.setattr(runner, '_check_d_primary_mount', lambda *_: None)
    monkeypatch.setattr(runner, 'private_history_root', lambda *a, **kw: tmp_path/'D')
    monkeypatch.setattr(runner, 'version_policy', lambda *_: {})
    def blocked(*_):
        raise error
    monkeypatch.setattr(runner, 'migrate', blocked)
    assert runner.main() == 75
    value = json.loads((workspace/'migration/offline-replay-pairs-v1/fixture/status.json').read_bytes())
    assert value['state'] == 'waiting_retry' and value['next_retry_at_epoch'] > value['observed_at_epoch']
    if isinstance(error,runner.CapacityDeferred):
        assert value['capacity_deferred']==error.details


def test_D_committed_then_E_sealed_work_precedes_new_source_hashing(tmp_path, monkeypatch):
    workspace = tmp_path/'E'; workspace.mkdir()
    monkeypatch.setattr(runner, 'ENROLLED', {name: name for name in ('new', 'sealed', 'published')})
    monkeypatch.setattr(runner.workspace_volume, 'configuration', lambda: {'mount_point': str(workspace)})
    monkeypatch.setattr(runner.workspace_volume, 'check', lambda **kw: None)
    monkeypatch.setattr(runner, '_check_d_primary_mount', lambda *_: None)
    monkeypatch.setattr(runner, 'private_history_root', lambda *a, **kw: tmp_path/'D')
    monkeypatch.setattr(runner, 'version_policy', lambda *_: {})
    for name, fields in [('sealed', {'prepared_sha256': 'a'*64}), ('published', {'D_archive_committed': True})]:
        path = workspace/'migration/offline-replay-pairs-v1'/name/'status.json'
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({'contract': runner.CONTRACT, 'dataset': name, **fields}))
    attempted = []
    def migrate(dataset, *_):
        attempted.append(dataset)
        return {'state': 'completed'}
    monkeypatch.setattr(runner, 'migrate', migrate)
    assert runner.main() == 0
    assert attempted == ['published', 'sealed', 'new']


def fixture(tmp_path):
    source, mirror = tmp_path/'C/source', tmp_path/'C/mirror'
    for root in (source, mirror):
        (root/'nested').mkdir(parents=True)
    (source/'.download.lock').touch()
    for name, data in [('nested/a', b'a'*123), ('nested/b', b'b'*456)]:
        (source/name).write_bytes(data)
        os.link(source/name, mirror/name)
    work = tmp_path/'E'
    work.mkdir()
    evidence, destination, stage = work/'evidence', work/'empty-destination', work/'stage'
    assert pairs.check_pair(source, mirror)['files'] == 2
    index = pairs.hash_index(source, destination, evidence)
    prepared = handoff_index_archive.prepare(source, stage, 'replay-fixture', 'a'*64, index,
        original_inode=source.stat().st_ino, original_lock_inode=(source/'.download.lock').stat().st_ino,
        preserved_paths=['.download.lock'])
    private = tmp_path/'D'
    packed.initialize_packed_layout(private, node_id='test')
    result = index_archive_publish.publish(private, stage, 'replay-fixture', 'a'*64, index, 'source')
    binding = {'source_root': [source.stat().st_dev, source.stat().st_ino],
               'mirror_root': [mirror.stat().st_dev, mirror.stat().st_ino],
               'prepared_sha256': prepared['identity_sha256'], 'manifest_sha256': result['new_manifest_sha256']}
    def guard():
        if packed.resolve_latest_packed(private, 'replay-fixture').manifest_sha256 != binding['manifest_sha256']:
            raise SnapshotError('D head changed')
    return source, mirror, index, stage, private, binding, guard


def test_paired_retirement_keeps_a_real_dataset_archive(tmp_path):
    source, mirror, index, stage, private, binding, guard = fixture(tmp_path)
    result = pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard)
    assert result['state'] == 'paired_payload_retired' and result['files_removed'] == 2
    assert not (source/'nested/a').exists() and not (mirror/'nested/a').exists()
    assert (source/'.download.lock').exists()
    current = packed.resolve_latest_packed(private, 'replay-fixture')
    restored = packed.fetch_packed_snapshot(private, tmp_path/'restored', current)
    assert (restored/'nested/a').read_bytes() == b'a'*123
    assert (restored/'nested/b').read_bytes() == b'b'*456
    assert pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard) == result


def test_retirement_publication_guard_rejects_changed_installed_D_generation(tmp_path):
    _source, _mirror, _index, stage, private, binding, _guard = fixture(tmp_path)
    prepared = runner.stream_repack._read_prepared(stage, 'replay-fixture', 'a'*64)
    runner._fixed_publication(private, stage, 'replay-fixture', 'a'*64, prepared, binding['manifest_sha256'])
    current = packed.resolve_latest_packed(private, 'replay-fixture')
    target = private/current.manifest['archive']['objects'][0]['relpath']
    data = target.read_bytes()
    target.write_bytes(bytes([data[0] ^ 1])+data[1:])
    with pytest.raises(SnapshotError, match='object generation changed'):
        runner._fixed_publication(private, stage, 'replay-fixture', 'a'*64, prepared, binding['manifest_sha256'])


def test_paired_retirement_rechecks_only_the_next_batch_inode_on_resume(tmp_path):
    source, mirror, index, stage, _private, binding, guard = fixture(tmp_path)
    journal = stage/'retire.sqlite'
    first, second = ((info.st_dev, info.st_ino) for info in
                     ((source/'nested/a').stat(), (source/'nested/b').stat()))
    observed = []

    def check(keys):
        observed.append(keys)
        if second in keys:
            raise BlockingIOError('the second inode is still open')

    with pytest.raises(BlockingIOError, match='second inode'):
        pairs.retire_pair(source, mirror, index, journal, binding, guard=guard, inode_guard=check, batch_size=1)
    assert observed == [{first}, {second}]
    assert not (source/'nested/a').exists() and (source/'nested/b').exists()
    result = pairs.retire_pair(source, mirror, index, journal, binding, guard=guard,
                               inode_guard=observed.append, batch_size=1)
    assert observed == [{first}, {second}, {second}] and result['files_removed'] == 2


@pytest.mark.parametrize('workers',[1,4,8])
def test_fused_D_guard_still_rejects_absent_and_redirected_objects(tmp_path,monkeypatch,workers):
    _source,_mirror,_index,stage,private,binding,_guard=fixture(tmp_path)
    prepared=runner.stream_repack._read_prepared(stage,'replay-fixture','a'*64)
    monkeypatch.setattr(packed,'_validate_object_presence',lambda *_:pytest.fail('redundant presence walk'))
    fixed=runner._fixed_publication(private,stage,'replay-fixture','a'*64,prepared,binding['manifest_sha256'],object_check_workers=workers)
    target=private/fixed.manifest['archive']['objects'][0]['relpath']
    payload=target.read_bytes();target.unlink()
    with pytest.raises(SnapshotError,match='object generation changed'):
        runner._fixed_publication(private,stage,'replay-fixture','a'*64,prepared,binding['manifest_sha256'],object_check_workers=workers)
    alternate=private/'retained-test-pack';alternate.write_bytes(payload);target.symlink_to(alternate)
    with pytest.raises(SnapshotError,match='object generation changed'):
        runner._fixed_publication(private,stage,'replay-fixture','a'*64,prepared,binding['manifest_sha256'],object_check_workers=workers)


@pytest.mark.parametrize('side', ['source', 'mirror'])
def test_paired_retirement_resumes_after_each_unlink(tmp_path, monkeypatch, side):
    source, mirror, index, stage, _private, binding, guard = fixture(tmp_path)
    target = (source if side == 'source' else mirror)/'nested/a'
    original = Path.unlink
    interrupted = False
    def unlink(path, *args, **kwargs):
        nonlocal interrupted
        result = original(path, *args, **kwargs)
        if path == target and not interrupted:
            interrupted = True
            raise OSError('power loss after unlink')
        return result
    monkeypatch.setattr(Path, 'unlink', unlink)
    with pytest.raises(OSError, match='power loss'):
        pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard)
    monkeypatch.setattr(Path, 'unlink', original)
    result = pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard)
    assert result['files_removed'] == 2 and not (source/'nested/b').exists()
    assert not (mirror/'nested/b').exists()


def test_rejects_external_hardlink_before_archiving(tmp_path):
    source, mirror = tmp_path/'s', tmp_path/'m'
    source.mkdir(); mirror.mkdir()
    (source/'.download.lock').touch()
    (source/'a').write_bytes(b'data')
    os.link(source/'a', mirror/'a')
    os.link(source/'a', tmp_path/'third-link')
    with pytest.raises(SnapshotError, match='paired hardlinks'):
        pairs.check_pair(source, mirror)
    assert (source/'a').exists() and (mirror/'a').exists()


def test_interrupted_inventory_is_replanned_without_touching_C(tmp_path, monkeypatch):
    source, mirror = tmp_path/'s', tmp_path/'m'
    source.mkdir(); mirror.mkdir()
    (source/'.download.lock').touch()
    (source/'a').write_bytes(b'data')
    os.link(source/'a', mirror/'a')
    original = pairs.relocation.walk
    def interrupted(root, **kwargs):
        for item in original(root, **kwargs):
            yield item
            raise OSError('inventory interrupted')
    monkeypatch.setattr(pairs.relocation, 'walk', interrupted)
    with pytest.raises(OSError, match='inventory interrupted'):
        pairs.hash_index(source, tmp_path/'E/destination', tmp_path/'E/evidence')
    monkeypatch.setattr(pairs.relocation, 'walk', original)
    assert pairs.hash_index(source, tmp_path/'E/destination', tmp_path/'E/evidence').is_file()
    assert (source/'a').read_bytes() == b'data' and (mirror/'a').read_bytes() == b'data'


def test_hash_progress_updates_within_a_large_member(tmp_path):
    source, mirror = tmp_path/'s', tmp_path/'m'
    source.mkdir(); mirror.mkdir()
    (source/'.download.lock').touch()
    (source/'a').write_bytes(b'x'*(9*1024**2))
    os.link(source/'a', mirror/'a')
    events = []
    pairs.hash_index(source, tmp_path/'E/destination', tmp_path/'E/evidence', progress=events.append)
    assert any(0 < row['logical_bytes_processed'] < row['logical_bytes_total'] for row in events)


def test_batched_hash_checkpoint_only_repeats_uncommitted_suffix(tmp_path, monkeypatch):
    source = tmp_path/'source'; source.mkdir()
    for i in range(500):
        (source/f'{i:04d}').write_bytes(b'raw')
    evidence = tmp_path/'index'
    monkeypatch.setattr(pairs.time, 'monotonic', lambda: 1.0)
    def interrupted(event):
        if event['files_completed'] == 270:
            raise OSError('hash checkpoint interruption')
    with pytest.raises(OSError, match='checkpoint interruption'):
        pairs.hash_index(source, tmp_path/'destination', evidence, progress=interrupted)
    with sqlite3.connect(evidence/'files.sqlite') as db:
        assert db.execute("SELECT count(*) FROM files WHERE state='verified'").fetchone()[0] == 256
    pairs.hash_index(source, tmp_path/'destination', evidence)
    with sqlite3.connect(evidence/'files.sqlite') as db:
        assert db.execute("SELECT count(*) FROM files WHERE state='verified'").fetchone()[0] == 500
    assert all(p.read_bytes() == b'raw' for p in source.iterdir())


def test_fixed_index_resumes_only_trusted_C_device_renumbering(tmp_path, monkeypatch):
    source, mirror = tmp_path/'s', tmp_path/'m'
    source.mkdir(); mirror.mkdir()
    (source/'.download.lock').touch()
    (source/'a').write_bytes(b'data')
    os.link(source/'a', mirror/'a')
    evidence, destination = tmp_path/'E/evidence', tmp_path/'E/destination'
    index = pairs.hash_index(source, destination, evidence)
    old_device = source.stat().st_dev + 1000000
    intent = evidence/'intent.json'
    body = json.loads(intent.read_text())
    body['source_root_signature'][0] = old_device
    intent.write_text(json.dumps(body))
    with sqlite3.connect(index) as db:
        for name, encoded in db.execute('SELECT path,sig FROM files').fetchall():
            sig = json.loads(encoded); sig[0] = old_device
            db.execute('UPDATE files SET sig=? WHERE path=?', (json.dumps(sig), name))
    with pytest.raises(ValueError, match='source identity changed'):
        pairs.hash_index(source, destination, evidence)
    monkeypatch.setattr(pairs.handoff, '_canonical_c_source', lambda path, dev: path == source and dev == source.stat().st_dev)
    assert pairs.hash_index(source, destination, evidence) == index


def test_paired_retirement_recognizes_trusted_C_device_renumbering(tmp_path, monkeypatch):
    source, mirror, index, stage, _private, binding, guard = fixture(tmp_path)
    old_device = source.stat().st_dev + 1000000
    binding['source_root'][0] = binding['mirror_root'][0] = old_device
    with sqlite3.connect(index) as db:
        for name, encoded in db.execute('SELECT path,sig FROM files').fetchall():
            sig = json.loads(encoded); sig[0] = old_device
            db.execute('UPDATE files SET sig=? WHERE path=?', (json.dumps(sig), name))
    with pytest.raises(SnapshotError, match='root identity changed'):
        pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard)
    monkeypatch.setattr(pairs.handoff, '_canonical_c_source', lambda path, dev: path == source and dev == source.stat().st_dev)
    result = pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard)
    assert result['files_removed'] == 2


def test_changed_survivor_and_active_consumer_block_retirement(tmp_path, monkeypatch):
    source, mirror, index, stage, _private, binding, guard = fixture(tmp_path)
    with pytest.raises(BlockingIOError):
        pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard,
                          consumer_guard=lambda: (_ for _ in ()).throw(BlockingIOError('active reader')))
    assert (source/'nested/a').exists()
    original = Path.unlink
    def interrupted(path, *args, **kwargs):
        result = original(path, *args, **kwargs)
        if path == source/'nested/a':
            raise OSError('interrupt')
        return result
    monkeypatch.setattr(Path, 'unlink', interrupted)
    with pytest.raises(OSError, match='interrupt'):
        pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard)
    monkeypatch.setattr(Path, 'unlink', original)
    (mirror/'nested/a').write_bytes(b'z'*123)
    with pytest.raises(SnapshotError, match='survivor changed'):
        pairs.retire_pair(source, mirror, index, stage/'retire.sqlite', binding, guard=guard)
    assert (mirror/'nested/a').exists() and (source/'nested/b').exists()


def test_automatic_pipeline_resumes_after_interrupted_E_cleanup(tmp_path, monkeypatch):
    source_root, mirror_root = tmp_path/'C/live', tmp_path/'hot/live'
    for root in (source_root/'old-replay', mirror_root/'old-replay'):
        root.mkdir(parents=True)
    (source_root/'old-replay/file').write_bytes(b'historic replay')
    os.link(source_root/'old-replay/file', mirror_root/'old-replay/file')
    workspace = tmp_path/'E'
    workspace.mkdir()
    private = tmp_path/'D'
    packed.initialize_packed_layout(private, node_id='test')
    owner = tmp_path/'owner.lock'
    owner.touch(mode=0o600)
    monkeypatch.setattr(runner, 'SOURCE_ROOT', source_root)
    monkeypatch.setattr(runner, 'MIRROR_ROOT', mirror_root)
    monkeypatch.setattr(runner, 'ENROLLED', {'fixture-replay': 'old-replay'})
    monkeypatch.setattr(runner, 'COLD', private)
    monkeypatch.setattr(runner, 'COMMON_OWNER', owner)
    monkeypatch.setattr(runner, '_consumer_guard', lambda *_args: None)
    monkeypatch.setattr(runner, '_check_d_primary_mount', lambda *_args: None)
    monkeypatch.setattr(runner, 'private_history_root', lambda *_args, **_kwargs: private)
    monkeypatch.setattr(runner, 'version_policy', lambda *_args: {})
    monkeypatch.setattr(runner.workspace_volume, 'check', lambda **_kwargs: None)
    stage_admissions = []
    monkeypatch.setattr(runner.workspace_volume, 'admit',
                        lambda size, **kwargs: stage_admissions.append((size, kwargs.get('migration'))))
    config = {'minimum_free_bytes': 0}
    original = runner.stream_repack.cleanup_stage
    def interrupted(*args, **kwargs):
        assert any(size > 0 and migration is True for size, migration in stage_admissions)
        original(*args, **kwargs)
        raise OSError('after E cleanup')
    monkeypatch.setattr(runner.stream_repack, 'cleanup_stage', interrupted)
    with pytest.raises(OSError, match='after E cleanup'):
        runner.migrate('fixture-replay', workspace, private, config)
    assert not (source_root/'old-replay/file').exists()
    monkeypatch.setattr(runner.stream_repack, 'cleanup_stage', original)
    result = runner.migrate('fixture-replay', workspace, private, config)
    assert result['state'] == 'completed' and result['C_payload_retired'] is True
    snapshot = packed.resolve_latest_packed(private, 'fixture-replay')
    restored = packed.fetch_packed_snapshot(private, tmp_path/'restored', snapshot)
    assert (restored/'file').read_bytes() == b'historic replay'


@pytest.mark.parametrize('interrupt_cleanup',[False,True])
def test_sdk_transport_cleanup_precedes_C_retirement_without_losing_resume(tmp_path,monkeypatch,interrupt_cleanup):
    from stockagent.data_sync import handoff_source_repack as retire, working_set_policy as policy
    dataset='offline-workset-shioaji-sdk';identity='a'*64
    source=tmp_path/'C';source.mkdir();(source/'.download.lock').touch()
    (source/'first').write_bytes(b'original SDK bytes'*100)
    (source/'second').write_bytes(b'other SDK bytes'*100)
    index=pairs.hash_index(source,tmp_path/'unused',tmp_path/'index')
    stage=tmp_path/'E-stage';private=tmp_path/'D'
    inode=source.stat().st_ino;lock_inode=(source/'.download.lock').stat().st_ino
    prepared=handoff_index_archive.prepare(source,stage,dataset,identity,index,
        original_inode=inode,original_lock_inode=lock_inode,preserved_paths=['.download.lock'])
    packed.initialize_packed_layout(private,node_id='test')
    result=index_archive_publish.publish(private,stage,dataset,identity,index,'SDK')
    guard=lambda:runner._fixed_publication(private,stage,dataset,identity,prepared,result['new_manifest_sha256'])
    receipt={'contract':'stockagent.source_local_exact_repack.v1',
        'state':'new_D_head_committed_from_exact_E_source','dataset':dataset,
        'old_manifest_sha256':identity,'new_manifest_sha256':result['new_manifest_sha256'],
        'new_snapshot_id':result['snapshot_id']}
    monkeypatch.setattr(policy,'enrollments',lambda:{dataset:{'root_inode':inode}})
    monkeypatch.setattr(policy,'source_view',lambda _dataset:source)
    kwargs={'original_inode':inode,'original_lock_inode':lock_inode,'guard':guard,
        'process_check':lambda _paths:[],'cleaned_working_set_stage':True}
    if interrupt_cleanup:
        unlink=Path.unlink;triggered=[False]
        def stop_after_first(path,*args,**kw):
            value=unlink(path,*args,**kw)
            if path.parent==stage and path.name.startswith('pack-') and not triggered[0]:
                triggered[0]=True;raise OSError('after E transport unlink')
            return value
        monkeypatch.setattr(Path,'unlink',stop_after_first)
        with pytest.raises(OSError,match='after E transport unlink'):
            runner.stream_repack.cleanup_stage(private,stage,receipt,guard=guard)
        with pytest.raises(SnapshotError,match='journal identity'):
            retire.retire(source,stage,dataset,identity,index,**kwargs)
        assert (source/'first').exists() and (source/'second').exists()
        monkeypatch.setattr(Path,'unlink',unlink)
    cleanup=runner.stream_repack.cleanup_stage(private,stage,receipt,guard=guard)
    assert cleanup['state']=='completed' and cleanup['bytes_removed']>0
    with pytest.raises((SnapshotError,FileNotFoundError)):
        runner.stream_repack._read_prepared(stage,dataset,identity)
    original_cleanup=(stage/'cleanup.json').read_bytes()
    changed=json.loads(original_cleanup);changed['new_manifest_sha256']='b'*64
    (stage/'cleanup.json').write_text(json.dumps(changed))
    with pytest.raises(SnapshotError,match='journal identity'):
        retire.retire(source,stage,dataset,identity,index,**kwargs)
    assert (source/'first').exists()
    (stage/'cleanup.json').write_bytes(original_cleanup)
    with monkeypatch.context() as wrong_scope:
        wrong_scope.setattr(policy,'enrollments',lambda:{dataset:{'root_inode':inode+1}})
        with pytest.raises(SnapshotError,match='enrollment differs'):
            retire.retire(source,stage,dataset,identity,index,**kwargs)
    # A fixed stage cleanup never authorizes deleting a source held by a consumer.
    with pytest.raises(SnapshotError,match='process|active'):
        retire.retire(source,stage,dataset,identity,index,**{**kwargs,'process_check':lambda _paths:['active']})
    assert (source/'first').exists()
    value=retire.retire(source,stage,dataset,identity,index,**kwargs)
    assert value['files_removed']==2 and (source/'.download.lock').exists()
    again=retire.retire(source,stage,dataset,identity,index,**kwargs)
    assert {k:v for k,v in again.items() if k!='observed_at_epoch'} == {
        k:v for k,v in value.items() if k!='observed_at_epoch'}
    current=packed.resolve_latest_packed(private,dataset)
    restored=packed.fetch_packed_snapshot(private,tmp_path/'restored',current)
    assert (restored/'first').read_bytes()==b'original SDK bytes'*100
    assert (restored/'second').read_bytes()==b'other SDK bytes'*100


def test_queue_continues_after_one_dataset_is_blocked(tmp_path, monkeypatch):
    workspace, private = tmp_path/'E', tmp_path/'D'
    workspace.mkdir(); private.mkdir()
    monkeypatch.setattr(runner, 'ENROLLED', {'first': 'first', 'second': 'second'})
    monkeypatch.setattr(runner.workspace_volume, 'configuration', lambda: {'mount_point': str(workspace)})
    monkeypatch.setattr(runner.workspace_volume, 'check', lambda **_kwargs: None)
    monkeypatch.setattr(runner, '_check_d_primary_mount', lambda *_args: None)
    monkeypatch.setattr(runner, 'private_history_root', lambda *_args, **_kwargs: private)
    monkeypatch.setattr(runner, 'version_policy', lambda *_args: {})
    attempted = []
    def migrate(dataset, *_args):
        attempted.append(dataset)
        if dataset == 'first':
            raise BlockingIOError('active process consumer')
        return {'state': 'completed'}
    monkeypatch.setattr(runner, 'migrate', migrate)
    assert runner.main() == 75 and attempted == ['first', 'second']
    status = runner._load(workspace/'migration/offline-replay-pairs-v1/first/status.json')
    assert status['state'] == 'waiting_retry' and 'active process consumer' in status['error']


def test_completed_queue_does_not_probe_or_rewrite_D_on_each_timer_tick(tmp_path, monkeypatch):
    workspace = tmp_path/'E'
    queue = workspace/'migration/offline-replay-pairs-v1'
    for name in ('first', 'second'):
        path = queue/name/'status.json'
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({'contract': runner.CONTRACT, 'dataset': name, 'state': 'completed',
            'D_archive_committed': True, 'D_manifest_sha256': 'a'*64, 'C_payload_retired': True,
            'C_retirement': {'state': 'paired_payload_retired'}, 'E_archive_cleanup': {'state': 'completed'}}))
    monkeypatch.setattr(runner, 'ENROLLED', {'first': 'first', 'second': 'second'})
    monkeypatch.setattr(runner.workspace_volume, 'configuration', lambda: {'mount_point': str(workspace)})
    monkeypatch.setattr(runner.workspace_volume, 'check', lambda **_kwargs: None)
    monkeypatch.setattr(runner, '_check_d_primary_mount', lambda *_args: pytest.fail('unneeded D probe'))
    monkeypatch.setattr(runner, 'migrate', lambda *_args: pytest.fail('completed work was repeated'))
    assert runner.main() == 0


def test_timer_hint_only_skips_a_fully_completed_cohort(tmp_path, monkeypatch):
    from scripts import check_offline_replay_pair_pending as pending
    monkeypatch.setattr(pending, 'ENROLLED', {'first': 'first'})
    path = tmp_path/'first/status.json'
    assert pending.needs_work(tmp_path)
    path.parent.mkdir()
    value = {'contract': runner.CONTRACT, 'dataset': 'first', 'state': 'completed',
             'D_archive_committed': True, 'D_manifest_sha256': 'a'*64, 'C_payload_retired': True,
             'C_retirement': {'state': 'paired_payload_retired'}, 'E_archive_cleanup': {'state': 'completed'}}
    path.write_text(json.dumps(value))
    assert not pending.needs_work(tmp_path)
    value['C_payload_retired'] = False
    path.write_text(json.dumps(value))
    assert pending.needs_work(tmp_path)


def test_timer_keeps_polling_shared_close_alias_without_running_d_owner(tmp_path, monkeypatch):
    from scripts import check_offline_replay_pair_pending as pending

    dataset = 'offline-candidate-close-20261112'
    source = tmp_path/'service_data/live/official-close-settlement-atvdxj97'
    (source/'ledger').mkdir(parents=True)
    peer = source.parent/'tw_day_trade_simulation/signals.jsonl'
    peer.parent.mkdir()
    signal = source/'ledger/signals.jsonl'
    signal.touch()
    peer.hardlink_to(signal)
    monkeypatch.setattr(pending, 'ROOT', tmp_path)
    monkeypatch.setattr(pending, 'ENROLLED', {dataset: source.name})
    monkeypatch.setitem(pending.SINGLE_SOURCES, dataset, (source.stat().st_ino, 'receipt.json', 'a'*64))
    queue = tmp_path/'E/migration/offline-replay-pairs-v1'
    status = queue/dataset/'status.json'
    status.parent.mkdir(parents=True)
    receipt = {'contract': runner.CONTRACT, 'dataset': dataset, 'state': 'waiting_retry',
               'error': pending.SHARED_LIVE_WAIT, 'source': str(source), 'mirror': None}
    status.write_text(json.dumps(receipt))
    assert not pending.needs_work(queue)
    status.write_text(json.dumps({**receipt, 'D_archive_committed': True}))
    assert pending.needs_work(queue)
    status.write_text(json.dumps(receipt))
    peer.unlink()
    assert pending.needs_work(queue)


def test_timer_does_not_dispatch_on_live_working_set_lease_expiry(tmp_path, monkeypatch):
    from scripts import check_offline_replay_pair_pending as pending

    dataset = 'test-original-path-working-set'
    queue = tmp_path/'migration/offline-replay-pairs-v1'
    lease = tmp_path/'restore/offline-candidates/.cache-state/leases'/dataset/'generation.json'
    lease.parent.mkdir(parents=True)
    lease.write_text(json.dumps({'state': 'hot', 'expires_ns': 1}))
    monkeypatch.setattr(pending, 'ENROLLED', {dataset: 'generation'})
    monkeypatch.setattr(pending, 'SINGLE_SOURCES', {dataset: ()})
    monkeypatch.setattr(pending, 'SOURCE_OVERRIDES', {dataset: tmp_path/'current'})
    assert not pending.expired_restore_hint(queue)
    monkeypatch.setattr(pending, 'SOURCE_OVERRIDES', {})
    assert pending.expired_restore_hint(queue)
