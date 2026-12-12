import hashlib
import fcntl
import json
import os
import sqlite3
from contextlib import ExitStack
from pathlib import Path

import pytest

from stockagent.data_sync import archived_working_sets as work
from stockagent.data_sync import working_set_policy as policy
from stockagent.data_sync.desync_snapshots import SnapshotError
from scripts import enroll_archived_working_sets as enrollment


def test_research_pressure_compares_guest_backing_and_reservations(tmp_path, monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(work.volume, 'check', lambda **_: {'mount_point': str(tmp_path),
                                                            'physical_free_bytes': 125})
    monkeypatch.setattr(work.volume, 'observed_reserved_growth', lambda _: 31)
    guest = [190]
    monkeypatch.setattr(os, 'statvfs', lambda _: SimpleNamespace(f_bavail=guest[0], f_frsize=1))
    assert work._research_runway({}, tmp_path)['available_bytes'] == 94
    guest[0] = 90
    assert work._research_runway({}, tmp_path)['available_bytes'] == 59
    with pytest.raises(SnapshotError, match='workspace changed'):
        work._research_runway({}, tmp_path/'redirected')


@pytest.mark.parametrize('missing', [False, True])
def test_research_pressure_bounds_eviction_and_reconciles_interrupted_work(tmp_path, monkeypatch, missing):
    from stockagent.data_sync import packed_object_placement, packed_archive_headroom, cold_primary
    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda: {
        'workspace_root':str(tmp_path), 'cold_root':str(tmp_path/'cold')})
    monkeypatch.setattr(packed_archive_headroom, 'single_cold_volume', lambda _: True)
    monkeypatch.setattr(packed_archive_headroom, 'workspace_request', lambda _: {})
    monkeypatch.setattr(work.volume, 'configuration', lambda: {})
    monkeypatch.setattr(work.volume, 'check', lambda: {'mount_point':str(tmp_path)})
    monkeypatch.setattr(work.volume, 'background_write_reserve', lambda _: 96)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda _: None)
    monkeypatch.setattr(work, '_state_root', lambda name: tmp_path/name)
    monkeypatch.setattr(work, '_research_foreign_binds', lambda _: set())
    monkeypatch.setattr(work, '_futures_pressure_candidates', lambda *a,**kw: (['resume'], []))
    monkeypatch.setattr(work, 'PRESSURE_RESEARCH', ('first','second'))
    def observe(*_):
        if missing:
            raise SnapshotError('reservation ledger unavailable')
        return {'available_bytes': 90}  # Host free space unchanged after deleting ten guest bytes.
    monkeypatch.setattr(work, '_research_runway', observe)
    for name in ('first', 'second', 'resume'):
        (tmp_path/name).mkdir()
    (tmp_path/'resume/pressure-retirement.json').write_text('{"state":"pending"}')
    seen = []
    def finish(_workspace, _private, name, **_kwargs):
        seen.append(name)
        (tmp_path/name/'pressure-retirement.json').write_text('{"state":"retired","reclaimed_single_link_bytes":10}')
        return 'retired'
    monkeypatch.setattr(work, '_retire_idle_research', finish)
    result = work.reclaim_idle_research(apply=True, guard=lambda: None, progress=lambda _:None)
    assert seen == (['resume'] if missing else ['first','resume'])
    assert result['state'] == 'deferred'
    assert result['reclaimed_single_link_bytes'] == len(seen)*10


def test_reader_capacity_deferral_keeps_mount_unready_and_records_reason(tmp_path, monkeypatch, capsys):
    from scripts import prepare_archived_working_set as cli
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    dataset = 'offline-workset-strategy-research'
    monkeypatch.setattr(cli, 'enrollments', lambda:{dataset:{}})
    monkeypatch.setattr(cli, '_state_root', lambda _:tmp_path)
    def refused(_):
        raise CapacityDeferred('filesystem_headroom_exhausted', available_bytes=10, required_bytes=12,
                               minimum_free_bytes=5, reserved_and_requested_growth_bytes=7, requested_growth_bytes=3)
    monkeypatch.setattr(cli, 'prepare_reader', refused)
    assert cli.main([dataset]) == 75
    record = json.loads((tmp_path/'last-reader-capacity-wait.json').read_bytes())
    assert record['reserved_and_requested_growth_bytes'] == 7 and record['shortfall_bytes'] == 2
    assert record == json.loads(capsys.readouterr().out)
    assert record['reader_ready'] is False and record['available_bytes'] == 10 and record['required_bytes'] == 12
    monkeypatch.setattr(cli, 'prepare_reader', lambda _: {'target':'prepared'})
    assert cli.main([dataset]) == 0
    assert json.loads(capsys.readouterr().out)['state'] == 'E_working_copy_ready'
    assert json.loads((tmp_path/'last-reader-capacity-wait.json').read_bytes()) == record


@pytest.mark.parametrize('interruption', ['none', 'after_rename', 'writer_after_proof',
                                          'mount_after_proof', 'setup_view_persists'])
def test_idle_research_retirement_preserves_exact_demand_read(tmp_path, monkeypatch, interruption):
    from stockagent.data_sync import materialized_cache as cache, offline_candidate, packed_snapshots as packed

    dataset = work.PRESSURE_RESEARCH[0]
    workspace, source = tmp_path / 'E', tmp_path / 'source'
    cold = tmp_path / 'D'
    source.mkdir()
    original = source / 'prices.parquet'
    original.write_bytes(b'original dataset')
    os.utime(original, ns=(1234567890000000000, 1234567890000000000))
    packed.initialize_packed_layout(cold, node_id='test')
    release = packed.publish_packed_snapshot(cold, dataset, source)
    retention = tmp_path / 'retention'
    retention.mkdir()
    (retention / offline_candidate.RESEARCH_PIN_MARKER).write_text(json.dumps({
        'contract': offline_candidate.RESEARCH_PIN_CONTRACT, 'schema_version': 1}))
    monkeypatch.setattr(offline_candidate, 'RETENTION', retention)
    binding = offline_candidate.bind_reader(cold, dataset, release.manifest_sha256, source)
    root = workspace / 'restore/offline-candidates'
    lease = cache.use_materialized_snapshot(cold, root, dataset, snapshot_id=binding['snapshot_id'], now_ns=0)
    target = Path(lease['target'])
    state = workspace / 'migration/archived-working-sets' / dataset
    state.mkdir(parents=True)
    (state / 'reader.json').write_text(json.dumps(binding))
    active = {'contract': policy.CONTRACT, 'dataset': dataset, 'manifest_sha256': binding['manifest_sha256'],
              'snapshot_id': binding['snapshot_id'], 'target': str(target), 'E_root_inode': target.stat().st_ino}
    (state / 'active.json').write_text(json.dumps(active))
    monkeypatch.setattr(work.volume, 'configuration', lambda: {'mount_point': str(workspace)})
    monkeypatch.setattr(work.volume, 'check', lambda: {'mount_point': str(workspace)})
    next_batch_headroom = 96*1024**3 + 384*1024**2
    monkeypatch.setattr(work.volume, 'background_write_reserve', lambda _: next_batch_headroom)
    monkeypatch.setattr(work, '_idle_research_reader', lambda *_, **_options: None)
    observations = []
    operation = lambda: work._retire_idle_research(workspace, cold, dataset, apply=True,
                                                   guard=lambda: None,
                                                   announce=lambda *event: observations.append(event))
    with monkeypatch.context() as race:
        if interruption == 'after_rename':
            rename = work.rename_without_overwrite
            def interrupted(source, tomb):
                rename(source, tomb)
                raise OSError('injected interruption')
            race.setattr(work, 'rename_without_overwrite', interrupted)
            with pytest.raises(OSError, match='injected'):
                operation()
        elif interruption == 'writer_after_proof':
            plan = cache.evict_materialized_snapshots
            def concurrent_writer(*args, **kwargs):
                result = plan(*args, **kwargs)
                (target / original.name).write_bytes(b'unpublished local change')
                return result
            race.setattr(cache, 'evict_materialized_snapshots', concurrent_writer)
            with pytest.raises(BlockingIOError, match='changed after exact comparison'):
                operation()
            assert (target / original.name).read_bytes() == b'unpublished local change'
            return
        elif interruption == 'mount_after_proof':
            checks = []

            def busy(*_args, **_options):
                checks.append(True)
                if len(checks) > 1:
                    raise BlockingIOError('another mount appeared after readback')

            race.setattr(work, '_idle_research_reader', busy)
            with pytest.raises(BlockingIOError, match='another mount appeared'):
                operation()
            assert target.exists() and (state/'pressure-readback.json').is_file()
            race.setattr(work, '_idle_research_reader', lambda *_, **_options: None)
            race.setattr(cache, 'evict_materialized_snapshots',
                         lambda *_, **_options: pytest.fail('repeated the same cold readback'))
            assert operation() == 'retired'
        elif interruption == 'setup_view_persists':
            checks, commands = [], []

            def mount_checks(*_args, **options):
                allowed = options.get('allow_systemd_setup_view', False)
                checks.append(allowed)
                if not allowed:
                    raise BlockingIOError('setup view still mounted')
                return True

            race.setattr(work, '_futures_research_reader', lambda _: True)
            race.setattr(work, '_idle_research_reader', mount_checks)
            race.setattr(work, '_unit', lambda *_: 'enrolled.mount')
            race.setattr(work, '_command', commands.append)
            race.setattr(cache, 'evict_materialized_snapshots',
                          lambda *_, **_options: pytest.fail('cold readback while a mount still blocks retirement'))
            with pytest.raises(BlockingIOError, match='setup view still mounted'):
                operation()
            assert checks == [True, True, False]
            assert commands == [['systemctl', '--job-mode=fail', 'stop', 'enrolled.mount']]
            assert (target / original.name).read_bytes() == original.read_bytes()
            assert not (state/'pressure-readback.json').exists()
            assert not (state/'pressure-retirement.json').exists()
            return
        else:
            assert operation() == 'retired'
            assert any(len(event) == 3 and event[2]['progress']['stage'] == 'verify-cold-objects'
                       and event[2]['progress']['total_items'] == 1 for event in observations)
    assert not target.exists()
    # Load through the original preparation entry point, allowing recovery even
    # when the retirement process died after the rename and before lease update.
    queue = workspace / 'migration/offline-replay-pairs-v1' / dataset
    queue.mkdir(parents=True)
    work.relocation.copy(source, queue / 'copy', queue / 'source-index', workers=1)
    index = queue / 'source-index/files.sqlite'
    (queue / 'status.json').write_text(json.dumps({'index_sha256': work.relocation.digest(index),
                                                  'source_root': work.relocation.signature(source)[:2]}))
    require_reader = offline_candidate.require_reader
    monkeypatch.setattr(offline_candidate, 'require_reader', lambda _, *args: require_reader(cold, *args))
    def prepare_on_demand(_cold, _workspace, _dataset, _binding, **options):
        assert options['minimum_free_bytes'] == next_batch_headroom
        return cache.use_materialized_snapshot(cold, root, dataset, snapshot_id=binding['snapshot_id'])

    monkeypatch.setattr(offline_candidate, 'restore', prepare_on_demand)
    result = work.prepare_reader(dataset)
    restored = Path(result['target']) / original.name
    assert restored.read_bytes() == original.read_bytes()
    assert restored.stat().st_mtime_ns == original.stat().st_mtime_ns
    if interruption == 'after_rename':
        assert operation() == 'retired'
        assert restored.read_bytes() == original.read_bytes()


def test_idle_research_checks_open_files_through_the_exact_setup_view(tmp_path, monkeypatch):
    from stockagent.data_sync import materialized_cache as cache, transport_namespace_handoff as view

    workspace = tmp_path/'workspace'
    original = tmp_path/'original'
    target = workspace/'copy'
    setup = Path('/run/systemd/mount-rootfs' + str(original))
    disk = {'target': str(workspace), 'root': '/workspace', 'filesystem': 'ext4', 'source': '/dev/test'}
    demand = {'target': str(original), 'root': '/', 'filesystem': 'autofs', 'source': 'systemd-1'}
    bind = {**disk, 'target': str(original), 'root': '/workspace/copy'}
    aliases = [{**bind, 'target': str(setup)}]
    monkeypatch.setattr(policy, 'scope', lambda _: original)
    monkeypatch.setattr(work, '_unit', lambda *_: 'original.mount')
    monkeypatch.setattr(work, '_command', lambda args: (
        f'Where={original}\nActiveState=active\nJob=\nForceUnmount=no\nLazyUnmount=no'
        if 'original.mount' in args else 'ActiveState=inactive\nJob='))
    monkeypatch.setattr(view, 'mounts', lambda _: [disk, demand, bind])
    monkeypatch.setattr(view, 'namespaces', lambda: {1: (Path('/proc/1'), [bind, *aliases])})

    def references(paths):
        assert set(paths) == {original, target, setup}
        return ['open file in setup view']

    monkeypatch.setattr(cache, 'process_references_many', references)
    with pytest.raises(BlockingIOError, match='process reference'):
        work._idle_research_reader('dataset', target, workspace, allow_idle_bind=True,
                                   allow_systemd_setup_view=True)
    aliases.append({**bind, 'target': str(tmp_path/'other-alias')})
    with pytest.raises(BlockingIOError, match='mount reference'):
        work._idle_research_reader('dataset', target, workspace, allow_idle_bind=True,
                                   allow_systemd_setup_view=True)


def test_reclaim_targets_current_historical_admission_not_completed_or_daily_work(monkeypatch):
    from scripts import run_private_subset_reuse_queue as queue

    pending = {'state': 'waiting_retry', 'E_capacity_wait': {
        'minimum_free_bytes': 96 * 1024**3, 'requested_growth_bytes': 4 * 1024**3,
        'reserved_and_requested_growth_bytes': 8 * 1024**3}}
    bigger = {**pending, 'E_capacity_wait': {
        'minimum_free_bytes': 96 * 1024**3, 'reserved_and_requested_growth_bytes': 12 * 1024**3}}
    monkeypatch.setattr(queue, '_current_operation', lambda _: (None, {'datasets': {
        'finmind-free': pending, 'completed': {**bigger, 'snapshot_id': 'old'},
        'daily-only': {**bigger, 'freshness_refresh': {'source_root': 'data_other'}},
    }}))
    assert work.volume.catalog_reclaim_target(96 * 1024**3) == 100 * 1024**3


def test_pressure_ranks_stale_namespace_binds_after_normal_enrolled_binds(tmp_path, monkeypatch):
    from stockagent.data_sync import transport_namespace_handoff as view

    workspace = tmp_path / 'workspace'
    enrolled = {name: {'source': str(tmp_path / name)} for name in ('normal', 'stale', 'aliased')}
    disk = {'target': str(workspace), 'root': '/workspace', 'filesystem': 'ext4', 'source': '/dev/test'}
    binds = {name: {**disk, 'target': enrolled[name]['source'],
                   'root': f'/workspace/restore/offline-candidates/{name}/snapshot'} for name in enrolled}
    normal, stale, aliased = (binds[name] for name in ('normal', 'stale', 'aliased'))
    monkeypatch.setattr(policy, 'enrollments', lambda: enrolled)
    monkeypatch.setattr(work.os, 'readlink', lambda _: 'host')
    monkeypatch.setattr(view, 'mounts', lambda _: [disk, normal, aliased])
    monkeypatch.setattr(view, 'namespaces', lambda: {'child': (Path('/proc/1'), [
        normal, stale, aliased, {**aliased, 'target': str(tmp_path / 'different-bind')},
        {**normal, 'target': '/run/systemd/mount-rootfs' + normal['target']},
    ])})

    assert work._research_foreign_binds(workspace) == {'stale', 'aliased'}


def test_known_foreign_mounts_do_not_spend_recovery_slots_and_rejoin_when_clear():
    expired = ('mounted-a', 'free-a', 'mounted-b', 'free-b', 'free-c')
    assert work._pressure_attempts(expired, {'mounted-a', 'mounted-b'}, limit=2) == (
        ['free-a', 'free-b'], ['mounted-a', 'mounted-b'])
    assert work._pressure_attempts(expired, {'mounted-b'}, limit=2) == (
        ['mounted-a', 'free-a'], ['mounted-b'])


def test_pressure_rotates_past_more_than_one_batch_of_blocked_candidates():
    older, cleared, stale, latest = (f'offline-workset-futures-{key*16}' for key in 'abcd')
    receipt = {'contract': work.PRESSURE_CONTRACT, 'observed_at_epoch': 950,
               'recent_blockers': {older: 800, cleared: 880, stale: 100},
               'results': {latest: 'research tree still has a mount reference', cleared: 'retired'}}

    assert work.research_retry_hints(receipt, 1000) == {older: 800, latest: 950}
    assert not work.research_retry_hints(receipt, 1600)


def test_expired_futures_cache_is_selected_without_touching_active_or_unique_data(tmp_path, monkeypatch):
    from stockagent.data_sync import materialized_cache as cache

    def install(suffix, size, expires):
        dataset = f'offline-workset-futures-{suffix*16}'
        snapshot = 'fixed-generation'
        state = tmp_path/'migration/archived-working-sets'/dataset
        state.mkdir(parents=True)
        (state/'active.json').write_text(json.dumps({'snapshot_id': snapshot}))
        lease = cache._lease_path(tmp_path/'restore/offline-candidates', dataset, snapshot)
        lease.parent.mkdir(parents=True)
        lease.write_text(json.dumps({'state': 'hot', 'expires_ns': expires, 'source_logical_bytes': size}))
        return dataset, state

    adequate, _ = install('a', 510, 1)
    smaller, _ = install('b', 499, 1)
    large, _ = install('c', 1230, 1)
    active, _ = install('d', 500, 10**22)
    interrupted, state = install('e', 1, 1)
    (state/'pressure-retirement.json').write_text(json.dumps({'state': 'detached'}))
    monkeypatch.setattr(policy, 'enrollments', lambda: dict.fromkeys((adequate, smaller, large, active, interrupted)))
    assert work._futures_pressure_candidates(tmp_path, 500) == ([interrupted], [adequate, large, smaller])
    assert work._futures_pressure_candidates(tmp_path, 500, foreign_binds={adequate, large}) == (
        [interrupted], [smaller, adequate, large])
    assert work._futures_pressure_candidates(tmp_path, 0) == ([interrupted], [])


@pytest.mark.parametrize('interruption',['none','unplanned_metadata','superseded_replacement'])
def test_sdk_changed_value_is_reconciled_and_prior_value_remains_recoverable(tmp_path,monkeypatch,interruption):
    source=tmp_path/'C';source.mkdir()
    for name,data in {'conference.feather':b'old financial values','conference.feather.lock':b'',
                      'expiry.pkl':b'old expiry','expiry.pkl.lock':b'',
                      '_reset_data_time.txt':b'old reset','.download.lock':b''}.items():
        (source/name).write_bytes(data)
    workspace=tmp_path/'E';queue=workspace/'migration/sdk';queue.mkdir(parents=True)
    evidence,destination=queue/'source-index',queue/'empty-destination'
    work.relocation.copy(source,destination,evidence,workers=2)
    (evidence/'copy-result.json').unlink()
    replacement=source/'new';replacement.write_bytes(b'new financial values');replacement.replace(source/'conference.feather')
    replacement.write_bytes(b'new expiry');replacement.replace(source/'expiry.pkl')
    (source/'_reset_data_time.txt').write_bytes(b'new reset')
    (queue/'status.json').write_text(json.dumps({'dataset':'offline-workset-finlab-sdk'}))
    monkeypatch.setattr(work,'ensure_source_view',lambda _dataset:source)
    monkeypatch.setattr(work.volume,'configuration',lambda:{'mount_point':str(workspace),'minimum_free_bytes':0})
    monkeypatch.setattr(work.volume,'admit',lambda *_args,**_kwargs:None)
    deltas=queue/'sdk-source-deltas'
    if interruption=='unplanned_metadata':
        journal=deltas/('a'*64);journal.mkdir(parents=True)
        (journal/'index-before.sqlite.partial-old').write_bytes(b'generated incomplete metadata')
        (deltas/'active.json').write_text(json.dumps({'transaction':'a'*64}))
    if interruption=='superseded_replacement':
        def interrupted():
            if list(deltas.glob('*/payload/conference.feather')):
                raise BlockingIOError('stop after first captured replacement')
        with ExitStack() as held:
            held.enter_context(work.sdk_expiry_lock(source))
            with pytest.raises(BlockingIOError,match='first captured replacement'):
                work.repair_unsealed_sdk_copy('offline-workset-finlab-sdk',evidence,destination,
                                             locks=held,guard=interrupted)
        replacement.write_bytes(b'newest financial values');replacement.replace(source/'conference.feather')
    with ExitStack() as held:
        held.enter_context(work.sdk_expiry_lock(source))
        plans=work.repair_unsealed_sdk_copy('offline-workset-finlab-sdk',evidence,destination,locks=held)
        assert len(plans)==(2 if interruption=='superseded_replacement' else 1)
        main=next(p for p in plans if p.get('layer_kind')!='superseded_unpublished_replacement')
        assert len(main['changes'])==3
        with (source/'conference.feather.lock').open('rb') as writer:
            with pytest.raises(BlockingIOError):fcntl.flock(writer.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        prior=Path(main['retained_previous_payload'])
        assert (prior/'conference.feather').read_bytes()==b'old financial values'
        expected=b'newest financial values' if interruption=='superseded_replacement' else b'new financial values'
        assert (destination/'conference.feather').read_bytes()==expected
        assert work.relocation.copy(source,destination,evidence,workers=2)['source_namespace_unchanged'] is True
        from stockagent.data_sync import packed_snapshots,offline_candidate
        private=tmp_path/'private-D'
        packed_snapshots.initialize_packed_layout(private,node_id='test')
        retention=tmp_path/'retention';retention.mkdir()
        (retention/offline_candidate.RESEARCH_PIN_MARKER).write_text(json.dumps({
            'contract':offline_candidate.RESEARCH_PIN_CONTRACT,'schema_version':1}))
        monkeypatch.setattr(offline_candidate,'RETENTION',retention)
        published=work.publish_sdk_beforeimages(private,workspace,main,guard=lambda:None,
            admit_install=lambda *_:None,admit_next=lambda *_:None)
        assert published['reader']['state']=='fixed_pin_ready' and published['changed_files']==3
        assert packed_snapshots.resolve_latest_packed(private,published['dataset']).manifest_sha256==published['reader']['manifest_sha256']
        assert (prior/'conference.feather').read_bytes()==b'old financial values'
        assert work.publish_sdk_beforeimages(private,workspace,main,guard=lambda:None,
            admit_install=lambda *_:None,admit_next=lambda *_:None)==published
        for plan in plans:
            if plan is not main:
                extra=work.publish_sdk_beforeimages(private,workspace,plan,guard=lambda:None,
                    admit_install=lambda *_:None,admit_next=lambda *_:None)
                assert extra['changed_files']==2  # reset marker precedes the financial file in path order
                assert (Path(plan['retained_previous_payload'])/'conference.feather').read_bytes()==b'new financial values'
    assert (source/'conference.feather').read_bytes()==expected


def scope(tmp_path, monkeypatch):
    root = tmp_path/'C';root.mkdir()
    source = root/'cache';source.mkdir()
    dataset = 'offline-workset-minute-parity'
    monkeypatch.setattr(policy, 'ROOT', root)
    monkeypatch.setattr(enrollment, 'ROOT', root)
    monkeypatch.setattr(policy, 'SCOPES', {dataset: source})
    monkeypatch.setattr(policy, 'C_REFERENCE_ROOT', root)
    monkeypatch.setattr(policy, 'C_ROOT_VIEW', tmp_path/'view')
    monkeypatch.setattr(policy, 'CONTROL', root/'control')
    monkeypatch.setattr(policy, 'CONFIG', root/'control/enrollments.json')
    return dataset, source


def test_enrollment_is_exact_idempotent_and_never_retires_payload(tmp_path, monkeypatch):
    dataset, source = scope(tmp_path, monkeypatch)
    (source/'original').write_bytes(b'original bytes')
    result = enrollment.enroll([dataset])
    row = policy.enrollments()[dataset]
    assert row['marker_sha256'] == hashlib.sha256((source/policy.MARKER).read_bytes()).hexdigest()
    assert row['root_inode'] == source.stat().st_ino
    assert result['source_files_retired'] == 0
    assert enrollment.enroll([dataset]) == result
    assert (source/'original').read_bytes() == b'original bytes'
    assert policy.source_view(dataset) == policy.C_ROOT_VIEW/'cache'


def test_unknown_scope_changed_root_and_redirected_marker_are_rejected(tmp_path, monkeypatch):
    dataset, source = scope(tmp_path, monkeypatch)
    enrollment.enroll([dataset])
    (source/policy.MARKER).write_bytes(b'changed')
    with pytest.raises(SnapshotError, match='marker is occupied'):
        enrollment.enroll([dataset])
    value = json.loads(policy.CONFIG.read_bytes())
    value['datasets']['unknown-E-objects'] = value['datasets'][dataset]
    policy.CONFIG.write_text(json.dumps(value))
    with pytest.raises(ValueError, match='fixed source identity'):
        policy.enrollments()


def test_enrollment_refresh_reads_one_validated_generation_and_preserves_prior_scopes(tmp_path, monkeypatch):
    from stockagent.data_sync import offline_replay_policy as replay

    source_root = tmp_path/'C'
    futures = source_root/'research'
    config = tmp_path/'enrollments.json'
    monkeypatch.setattr(policy, 'FUTURES_ROOT', futures)
    monkeypatch.setattr(policy, 'C_REFERENCE_ROOT', source_root)
    monkeypatch.setattr(policy, 'C_ROOT_VIEW', tmp_path/'retirement-view')
    monkeypatch.setattr(policy, 'CONFIG', config)
    monkeypatch.setattr(replay, 'ENROLLED', {})
    monkeypatch.setattr(replay, 'SINGLE_SOURCES', {})
    monkeypatch.setattr(replay, 'SOURCE_OVERRIDES', {})
    rows = {policy.futures_dataset(f'research-{i}'): {
        'source': str(futures/f'research-{i}'), 'root_inode': i+1,
        'marker_sha256': hashlib.sha256(str(i).encode()).hexdigest(),
    } for i in range(128)}

    def save():
        config.write_text(json.dumps({'contract': policy.CONTRACT, 'datasets': rows}))

    original = policy.enrollments
    reads = []

    def counted():
        reads.append(True)
        return original()

    monkeypatch.setattr(policy, 'enrollments', counted)
    monkeypatch.setattr(policy, 'scope', lambda *_: pytest.fail('must use the validated snapshot'))
    monkeypatch.setattr(policy, 'source_view', lambda *_: pytest.fail('must not reopen enrollment per root'))
    save()
    assert replay.refresh_working_sets() == rows
    assert len(reads) == 1
    for dataset, row in rows.items():
        assert replay.ENROLLED[dataset] == Path(row['source']).name
        assert replay.SOURCE_OVERRIDES[dataset] == policy.C_ROOT_VIEW/Path(row['source']).relative_to(source_root)

    retained = next(iter(rows))
    del rows[retained]
    added = policy.futures_dataset('new-research')
    rows[added] = {'source': str(futures/'new-research'), 'root_inode': 999, 'marker_sha256': 'a'*64}
    save()
    replay.refresh_working_sets()
    assert len(reads) == 2
    assert retained in replay.ENROLLED and added in replay.ENROLLED

    rows[added]['root_inode'] += 1
    save()
    with pytest.raises(ValueError, match='enrolled generation changed'):
        replay.refresh_working_sets()
    assert replay.SINGLE_SOURCES[added][0] == 999


def test_reader_units_keep_original_paths_and_have_no_C_mount_dependency_cycle(tmp_path, monkeypatch):
    dataset, source = scope(tmp_path, monkeypatch)
    captured, commands = {}, []
    monkeypatch.setattr(work, '_install_units', lambda values: captured.update(values))
    monkeypatch.setattr(work, '_unit', lambda path, suffix: ('retained' if path == policy.C_ROOT_VIEW else 'original')+'.'+suffix)
    monkeypatch.setattr(work, '_command', lambda command: commands.append(command))
    target = tmp_path/'E/prepared'
    work._install_readers(dataset, target)
    mount = captured['original.mount'];demand = captured['original.automount']
    assert f'What={target}' in mount and f'Where={source}' in mount
    assert 'Requires=retained.mount stockagent-working-set-reader-' in mount
    assert f'What={source}' not in '\n'.join(captured.values())
    assert 'TimeoutIdleSec=3600' in demand
    assert ['systemctl', 'enable', '--now', 'original.automount'] in commands


def test_active_E_working_copy_is_not_revalidated_or_evicted_as_immutable(tmp_path, monkeypatch):
    from stockagent.data_sync import offline_candidate
    dataset, source = scope(tmp_path, monkeypatch)
    state = tmp_path/'E/state';state.mkdir(parents=True)
    E = tmp_path/'E'
    binding = {'manifest_sha256':'a'*64,'snapshot_id':'snapshot-1'}
    (state/'reader.json').write_text(json.dumps(binding))
    target = E/'restore/offline-candidates'/dataset/'snapshot-1';target.mkdir(parents=True)
    value = {'contract':policy.CONTRACT,'dataset':dataset,'target':str(target),
             'manifest_sha256':'a'*64,'E_root_inode':target.stat().st_ino,'mode':'mutable_E_working_copy'}
    (state/'active.json').write_text(json.dumps(value))
    monkeypatch.setattr(work, '_state_root', lambda _:state)
    monkeypatch.setattr(work.volume, 'check', lambda:None)
    monkeypatch.setattr(work.volume, 'configuration', lambda:{'mount_point':str(E)})
    monkeypatch.setattr(offline_candidate, 'require_reader', lambda *a:None)
    monkeypatch.setattr(offline_candidate, 'restore', lambda *a:pytest.fail('must preserve E writes'))
    queue=E/'migration/offline-replay-pairs-v1'/dataset;queue.mkdir(parents=True)
    (queue/'status.json').write_text('{}')
    (target/'new-provider-values').write_bytes(b'new uncommitted data')
    assert work.prepare_reader(dataset) == value
    assert (target/'new-provider-values').read_bytes() == b'new uncommitted data'
    value['E_root_inode'] += 1
    (state/'active.json').write_text(json.dumps(value))
    with pytest.raises(SnapshotError, match='preserve its uncommitted writes'):
        work.prepare_reader(dataset)


def test_streamed_source_census_counts_internal_and_external_links(tmp_path, monkeypatch):
    dataset, source = scope(tmp_path, monkeypatch)
    (source/'unique').write_bytes(b'one original value')
    os.link(source/'unique', source/'second-name')
    (source/'shared-with-live').write_bytes(b'preserve outside owner')
    os.link(source/'shared-with-live', tmp_path/'outside-live-name')
    (source/'.download.lock').touch()
    monkeypatch.setattr(work, 'ensure_source_view', lambda _:source)
    result = work.source_summary(dataset)
    assert result['files'] == 3
    assert result['logical_bytes'] == 2*len(b'one original value')+len(b'preserve outside owner')
    assert result['allocated_bytes'] == (source/'unique').stat().st_blocks*512
    assert result['external_hardlink_groups'] == 1
    (source/'redirect').symlink_to(tmp_path/'outside-live-name')
    with pytest.raises(SnapshotError, match='unsupported member'):
        work.source_summary(dataset)


def test_preparing_sdk_reader_preserves_original_nanosecond_clocks(tmp_path, monkeypatch):
    from stockagent.data_sync import offline_candidate
    dataset, source = scope(tmp_path, monkeypatch)
    E = tmp_path/'E';state = E/'reader-state';state.mkdir(parents=True)
    binding = {'manifest_sha256':'b'*64, 'snapshot_id':'clock-fixture'}
    (state/'reader.json').write_text(json.dumps(binding))
    target = E/'restore/offline-candidates'/dataset/'clock-fixture';target.mkdir(parents=True)
    payload=target/'cache.feather';payload.write_bytes(b'original data')
    queue=E/'migration/offline-replay-pairs-v1'/dataset
    (queue/'source-index').mkdir(parents=True)
    index=queue/'source-index/files.sqlite'
    original_ns=1_600_000_000_123_456_789
    sig=work.relocation.signature(payload);sig[4]=original_ns
    with sqlite3.connect(index) as db:
        db.execute('CREATE TABLE files(path TEXT,kind TEXT,sig TEXT)')
        db.execute('INSERT INTO files VALUES(?,?,?)',('cache.feather','file',json.dumps(sig)))
    index_sha=work.relocation.digest(index,no_follow=True)
    original_root=work.relocation.signature(source)
    (queue/'status.json').write_text(json.dumps({'index_sha256':index_sha,'source_root':original_root[:2]}))
    (queue/'source-index/intent.json').write_text(json.dumps({'source_root_signature':original_root}))
    monkeypatch.setattr(work, '_state_root', lambda _:state)
    monkeypatch.setattr(work.volume, 'check', lambda:None)
    monkeypatch.setattr(work.volume, 'configuration', lambda:{'mount_point':str(E)})
    monkeypatch.setattr(offline_candidate, 'require_reader', lambda *a:None)
    monkeypatch.setattr(offline_candidate, 'restore', lambda *a,**k:{'target':str(target)})
    events=[]
    result=work.prepare_reader(dataset,progress=events.append)
    assert payload.stat().st_mtime_ns == original_ns
    assert payload.read_bytes() == b'original data'
    assert result['original_file_clocks_restored'] is True
    assert result['new_E_writes_accepted_by_D'] is False
    assert events[-1]['completed_items'] == events[-1]['total_items'] == 1


def test_inherited_autofs_requires_exact_target_and_systemd_superblock(tmp_path):
    source=tmp_path/'cache'
    row=f'121 99 0:202 / {source} rw - autofs systemd-1 rw,fd=10,direct\n'
    covered=f'122 121 8:80 /prepared {source} rw - ext4 /dev/E rw\n'
    assert policy.automount_device(source,row+covered)==os.makedev(0,202)
    assert policy.automount_device(source,row.replace('systemd-1','another-daemon')) is None
    assert policy.automount_device(source,row.replace(str(source),str(source/'other'))) is None
    assert policy.automount_device(source,covered) is None


def test_private_autofs_flags_do_not_activate_recursive_automount(tmp_path,monkeypatch):
    source=tmp_path/'cache with spaces'
    target=str(source).replace(' ','\\040')
    row=f'121 99 0:202 / {target} ro,nosuid,nodev,noexec,relatime - autofs systemd-1 rw,fd=10,direct\n'
    monkeypatch.setattr(os,'statvfs',lambda *_:pytest.fail('must not activate private autofs'))
    flags=work._namespace_source_flags(tmp_path/'native',source,row,os.makedev(0,202))
    assert flags & os.ST_RDONLY and flags & os.ST_NOSUID and flags & os.ST_NODEV and flags & os.ST_NOEXEC
    assert flags & os.ST_RELATIME
    for bad in (row.replace('systemd-1','other'),row.replace('0:202','0:203'),row+row,
                row.replace('ro,nosuid','rw,ro,nosuid')):
        with pytest.raises(SnapshotError):
            work._namespace_source_flags(tmp_path/'native',source,bad,os.makedev(0,202))


def test_regular_namespace_mount_still_uses_statvfs(tmp_path,monkeypatch):
    from types import SimpleNamespace
    checked=[]
    monkeypatch.setattr(os,'statvfs',lambda path:checked.append(path) or SimpleNamespace(f_flag=os.ST_RDONLY))
    native=tmp_path/'native'
    assert work._namespace_source_flags(native,tmp_path/'source','')==os.ST_RDONLY
    assert checked==[native]


@pytest.mark.parametrize('first_is_reader',[False,True])
def test_shared_namespace_is_classified_only_until_first_real_reader(tmp_path,monkeypatch,first_is_reader):
    proc=tmp_path/'proc';proc.mkdir();(proc/'self').mkdir();(proc/'self/mountinfo').write_text('')
    target=tmp_path/'E';target.mkdir();source=Path('/cache')
    for pid in ('101','102','103'):
        process=proc/pid;(process/'ns').mkdir(parents=True);(process/'root').mkdir()
        (process/'ns/mnt').symlink_to('mnt:[999]')
        (process/'root/cache').symlink_to(target,target_is_directory=True)
        (process/'stat').write_text(f'{pid} (reader) S '+'0 '*18+'7\n')
    real_path=Path
    monkeypatch.setattr(work,'Path',lambda name:proc/str(name).removeprefix('/proc').lstrip('/')
        if str(name)=='/proc' or str(name).startswith('/proc/') else real_path(name))
    readers=[]
    def candidate(process):
        readers.append(process.name)
        return process.name!='101' or first_is_reader
    monkeypatch.setattr(work,'_reader_namespace_candidate',candidate)
    result=work._handoff_namespace_path(source,target,(1,2))
    assert [item['state'] for item in result]==['already_E']
    assert readers==(['101'] if first_is_reader else ['101','102'])


def test_detached_reader_replaces_autofs_without_statvfs_activation(tmp_path,monkeypatch):
    import builtins
    import io
    from types import SimpleNamespace
    from scripts import archived_working_set_namespace as child
    source=tmp_path/'source';source.mkdir()
    target=tmp_path/'E';target.mkdir()
    tree=os.open(target,os.O_RDONLY|os.O_DIRECTORY)
    try:
        device=os.makedev(0,202);expected=[target.stat().st_dev,target.stat().st_ino]
        state={'attached':False,'mounts':0}
        row=f'121 99 0:202 / {source} ro,nosuid - autofs systemd-1 rw,fd=10,direct\n'
        monkeypatch.setattr(policy,'allowed_source',lambda *_:True)
        monkeypatch.setattr(child.common,'identity',lambda _:expected if state['attached'] else [device,99])
        monkeypatch.setattr(child.common,'mount_state',lambda *a,**kw:(False,False))
        monkeypatch.setattr(child.common,'_PROC_FD',None)
        original_open=builtins.open;original_stat=os.stat
        monkeypatch.setattr(builtins,'open',lambda path,*a,**kw:io.StringIO(row)
            if path=='self/mountinfo' else original_open(path,*a,**kw))
        monkeypatch.setattr(os,'stat',lambda path,*a,**kw:SimpleNamespace(st_ino=77)
            if path=='self/ns/mnt' else original_stat(path,*a,**kw))
        def statvfs(_):
            assert state['attached'],'private autofs was activated before mount transport'
            return SimpleNamespace(f_flag=os.ST_RDONLY|os.ST_NOSUID)
        monkeypatch.setattr(os,'statvfs',statvfs)
        def mount_api(_name,args,_types):
            assert args[3]._obj.attr_set==os.ST_RDONLY|os.ST_NOSUID
            state['mounts']+=1
        monkeypatch.setattr(child,'mount_api',mount_api)
        monkeypatch.setattr(child,'attach_tree',lambda *_:state.update(attached=True))
        result=child.attach({'source':str(source),'dataset':'fixture','proc_fd':1,'namespace_inode':77,
            'tree_fd':tree,'destination_identity':expected,'original_identity':[device,99],
            'allowed_automount_device':device})
        assert result['verified'] and result['readonly'] and state['mounts']==1
    finally:
        os.close(tree)


def test_verified_source_copy_reuses_E_bytes_without_decoding_D(tmp_path, monkeypatch):
    from stockagent.data_sync import offline_candidate
    dataset,source=scope(tmp_path,monkeypatch)
    (source/'original-values').write_bytes(b'negative raw value -7; missing remains missing\n')
    E=tmp_path/'E';state=E/'reader-state';state.mkdir(parents=True)
    queue=E/'migration/offline-replay-pairs-v1'/dataset
    evidence=queue/'source-index';target=queue/'empty-destination'
    work.relocation.copy(source,target,evidence,workers=2,sync_batch_files=2)
    index_sha=work.relocation.digest(evidence/'files.sqlite')
    proof={'verified_E_seed':{'target':str(target),'root_inode':target.stat().st_ino,
        'copy_result_sha256':work.relocation.digest(evidence/'copy-result.json'),'source_index_sha256':index_sha},
        'index_sha256':index_sha}
    (queue/'status.json').write_text(json.dumps(proof))
    binding={'manifest_sha256':'c'*64,'snapshot_id':'direct-source-copy'}
    (state/'reader.json').write_text(json.dumps(binding))
    monkeypatch.setattr(work,'_state_root',lambda _:state)
    monkeypatch.setattr(work.volume,'check',lambda:None)
    monkeypatch.setattr(work.volume,'configuration',lambda:{'mount_point':str(E)})
    monkeypatch.setattr(offline_candidate,'require_reader',lambda *a:None)
    monkeypatch.setattr(offline_candidate,'restore',lambda *a,**k:pytest.fail('must not re-decode identical D data'))
    result=work.prepare_reader(dataset)
    assert result['initial_preparation']=='verified_original_C_to_E_copy'
    assert (target/'original-values').read_bytes()==(source/'original-values').read_bytes()
    (target/'new-E-observation').write_bytes(b'new uncommitted cache value')
    assert work.prepare_reader(dataset)==result
    assert (target/'new-E-observation').read_bytes()==b'new uncommitted cache value'


def test_large_fixed_index_hashing_resumes_across_bounded_pages(tmp_path):
    from stockagent.data_sync import offline_replay_pairs
    source=tmp_path/'C';source.mkdir()
    for number in range(2055):
        (source/f'file-{number:04d}').touch()
    evidence=tmp_path/'index'
    db=work.relocation.index(source,tmp_path/'E',evidence)
    try:
        def interrupt(event):
            if event['files_completed']==1025:
                raise RuntimeError('checkpoint interruption')
        with pytest.raises(RuntimeError,match='checkpoint interruption'):
            offline_replay_pairs.hash_index_rows(source,db,progress=interrupt)
        db.rollback()
        offline_replay_pairs.hash_index_rows(source,db)
        rows=db.execute('SELECT count(*),count(DISTINCT sha) FROM files WHERE state=?',('verified',)).fetchone()
        assert rows==(2055,1)
        assert db.execute('SELECT sha FROM files LIMIT 1').fetchone()[0]==hashlib.sha256(b'').hexdigest()
    finally:
        db.close()


def test_immutable_inode_membership_does_not_copy_million_key_guards(tmp_path):
    from stockagent.data_sync.materialized_cache import process_references_many
    class ImmutableKeys(frozenset):
        def __iter__(self):
            raise AssertionError('membership guard must not copy immutable source keys')
    payload=tmp_path/'open-original';payload.write_bytes(b'protected original')
    info=payload.stat();keys=ImmutableKeys(((info.st_dev,info.st_ino),))
    with payload.open('rb'):
        assert process_references_many((),inode_keys=keys,include_current_process=True)


def test_windows_helpers_do_not_receive_posix_reader_mounts(tmp_path):
    process=tmp_path/'process';process.mkdir()
    (process/'comm').write_text('powershell.exe\n')
    (process/'cgroup').write_text('0::/system.slice/stockagent-offline-replay-pair-migration.service\n')
    assert work._reader_namespace_candidate(process) is False
    (process/'comm').write_text('python\n')
    assert work._reader_namespace_candidate(process) is True


def test_sdk_readers_are_not_starved_by_a_large_sealed_research_backlog(tmp_path, monkeypatch):
    from scripts import run_offline_replay_pair_migration as runner
    monkeypatch.setattr(runner, 'SOURCE_OVERRIDES', {'research': tmp_path/'research'})
    pending_priority=runner.pending_priority
    assert pending_priority('research',{'D_archive_committed':True}) < pending_priority('offline-workset-finlab-sdk',{})
    assert pending_priority('offline-workset-finlab-sdk',{}) < pending_priority('research',{'prepared_sha256':'a'*64})


@pytest.mark.parametrize('cancelled',[False,True])
def test_original_owner_overlaps_minute_and_finlab_with_a_bounded_sdk_lane(tmp_path, monkeypatch,cancelled):
    import threading
    from scripts import run_offline_replay_pair_migration as runner
    names=('offline-workset-finlab-sdk','offline-workset-minute-parity','offline-workset-shioaji-sdk')
    barrier=threading.Barrier(2,timeout=5)
    done=set()
    sdk_finished=threading.Event()
    mutex=threading.Lock()
    monkeypatch.setattr(runner,'MIGRATION_CANCEL',threading.Event())
    def migrate(dataset, *_args):
        if dataset in names[:2]:
            barrier.wait()
            with mutex:
                done.add(dataset)
            if cancelled:
                runner.MIGRATION_CANCEL.set()
        else:
            # Shioaji now uses the freed third lane while these two
            # lifecycles are running; it need not wait for every C unlink.
            sdk_finished.set()
        return {'state':'completed'}
    monkeypatch.setattr(runner,'ENROLLED',dict.fromkeys(names,'fixture'))
    monkeypatch.setattr(runner,'SINGLE_SOURCES',{})
    monkeypatch.setattr(runner,'SOURCE_OVERRIDES',{})
    monkeypatch.setattr(runner,'_load',lambda _path:{})
    monkeypatch.setattr(runner,'completed',lambda *_args:False)
    monkeypatch.setattr(runner.workspace_volume,'configuration',lambda:{'mount_point':str(tmp_path)})
    monkeypatch.setattr(runner.workspace_volume,'check',lambda **_kwargs:None)
    monkeypatch.setattr(runner,'_check_d_primary_mount',lambda *_args:None)
    monkeypatch.setattr(runner,'version_policy',lambda *_args:{})
    monkeypatch.setattr(runner,'private_history_root',lambda *_args,**_kwargs:tmp_path/'D')
    monkeypatch.setattr(runner,'audit_candidates',lambda *_args:None)
    monkeypatch.setattr(runner,'migrate',migrate)
    assert runner.main()==(75 if cancelled else 0)
    assert done==set(names[:2])
    if not cancelled:
        assert sdk_finished.is_set()


def test_sdk_expiry_lock_pins_its_own_inode_and_preserves_sdk_permissions(tmp_path):
    source=tmp_path/'sdk';source.mkdir()
    expiry=source/'expiry.pkl.lock';expiry.touch()
    # Model an existing SDK lock regardless of the test runner's umask.
    expiry.chmod(0o644)
    download=source/'.download.lock';download.touch(mode=0o600)
    with work.sdk_expiry_lock(source) as held:
        assert os.fstat(held.fileno()).st_ino==expiry.stat().st_ino
        with expiry.open('rb') as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        with download.open('rb') as other:
            fcntl.flock(other.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert expiry.stat().st_mode & 0o777==0o644
    with expiry.open('rb') as other:
        fcntl.flock(other.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)


def test_retirement_inode_guard_includes_nested_cwd_but_not_preserved_sdk_controls(tmp_path):
    source=tmp_path/'C';source.mkdir()
    (source/'values').write_bytes(b'raw')
    (source/'nested').mkdir()
    (source/'expiry.pkl').write_bytes(b'current SDK metadata')
    (source/'.download.lock').touch()
    index=tmp_path/'files.sqlite'
    with sqlite3.connect(index) as db:
        db.execute('CREATE TABLE files(path TEXT,kind TEXT,sig TEXT)')
        for path in source.iterdir():
            db.execute('INSERT INTO files VALUES(?,?,?)',(path.name,
                'directory' if path.is_dir() else 'file',json.dumps(work.relocation.signature(path))))
    device=source.stat().st_dev
    keys=work._original_inode_keys(str(index),tuple(work.relocation.signature(index)),device,
                                  ('.download.lock','expiry.pkl'))
    assert (device,(source/'values').stat().st_ino) in keys
    assert (device,(source/'nested').stat().st_ino) in keys
    assert (device,(source/'expiry.pkl').stat().st_ino) not in keys
    assert (device,(source/'.download.lock').stat().st_ino) not in keys


def _retired_inode_fixture(tmp_path,*,linked=False):
    from stockagent.data_sync import offline_replay_pairs,index_archive_publish,handoff_index_archive
    from stockagent.data_sync import handoff_source_repack,packed_snapshots
    from scripts import run_offline_replay_pair_migration as runner
    dataset='offline-workset-self-test';identity='a'*64
    view=tmp_path/'C';view.mkdir();(view/'.download.lock').touch()
    (view/'old-value').write_bytes(b'original cache value')
    if linked:os.link(view/'old-value',view/'old-alias')
    original=work.relocation.signature(view/'old-value')
    queue=tmp_path/'E/migration/offline-replay-pairs-v1'/dataset
    queue.mkdir(parents=True)
    index=offline_replay_pairs.hash_index(view,queue/'empty',queue/'source-index')
    stage=queue/'archive'/identity
    inode=view.stat().st_ino;lock_inode=(view/'.download.lock').stat().st_ino
    prepared=handoff_index_archive.prepare(view,stage,dataset,identity,index,
        original_inode=inode,original_lock_inode=lock_inode,preserved_paths=['.download.lock'])
    private=tmp_path/'D';packed_snapshots.initialize_packed_layout(private,node_id='test')
    result=index_archive_publish.publish(private,stage,dataset,identity,index,'cache')
    (queue/'status.json').write_text(json.dumps({'contract':runner.CONTRACT,'dataset':dataset,
        'source':str(view),'source_identity':identity,'D_archive_committed':True,
        'prepared_sha256':prepared['identity_sha256']}))
    handoff_source_repack.retire(view,stage,dataset,identity,index,original_inode=inode,
        original_lock_inode=lock_inode,process_check=lambda _paths:[],
        guard=lambda:runner._fixed_publication(private,stage,dataset,identity,prepared,result['new_manifest_sha256']))
    return dataset,view,index,stage,original


@pytest.mark.parametrize('damage',['none','pending','returned_name','changed_binding','missing_journal'])
def test_inode_reuse_needs_exact_completed_journal_and_absent_original_aliases(tmp_path,damage):
    dataset,view,index,stage,original=_retired_inode_fixture(tmp_path)
    journal=stage/'C-payload-retirement.sqlite'
    if damage=='pending':
        with sqlite3.connect(journal) as db:db.execute('UPDATE files SET state=1')
    elif damage=='returned_name':(view/'old-value').write_bytes(b'new generation')
    elif damage=='changed_binding':
        with sqlite3.connect(journal) as db:db.execute('UPDATE meta SET value=? WHERE key=?',
            (json.dumps('b'*64),'prepared_sha256'))
    elif damage=='missing_journal':journal.unlink()
    actual=work._fully_retired_inode_keys(dataset,index,view,{original[1]})
    assert actual==({(original[0],original[1])} if damage=='none' else set())


def test_reuse_probe_keeps_live_deleted_and_shared_source_descriptors(tmp_path):
    view=tmp_path/'C';view.mkdir();other=tmp_path/'other';other.write_bytes(b'new unrelated file')
    value=view/'value';value.write_bytes(b'source')
    with other.open('rb') as unrelated,value.open('rb') as active:
        outside=f'pid={os.getpid()}:fd={unrelated.fileno()}:{other}'
        inside=f'pid={os.getpid()}:fd={active.fileno()}:{value}'
        assert set(work._reused_fd_candidates([outside,inside],view,view))=={outside}
        os.link(other,tmp_path/'alias')
        assert work._reused_fd_candidates([outside],view,view)=={}
        (tmp_path/'alias').unlink();other.unlink()
        assert work._reused_fd_candidates([outside],view,view)=={}


def test_inode_reuse_requires_all_original_hardlink_aliases_to_be_retired(tmp_path):
    dataset,view,index,stage,original=_retired_inode_fixture(tmp_path,linked=True)
    assert work._fully_retired_inode_keys(dataset,index,view,{original[1]})=={(original[0],original[1])}
    with sqlite3.connect(stage/'C-payload-retirement.sqlite') as db:
        db.execute('UPDATE files SET state=1 WHERE path=?',('old-alias',))
    assert work._fully_retired_inode_keys(dataset,index,view,{original[1]})==set()


def test_inode_reuse_rescans_a_truncated_reference_list_for_hidden_real_consumers(tmp_path,monkeypatch):
    from stockagent.data_sync import materialized_cache
    view=tmp_path/'C';view.mkdir();other=tmp_path/'unrelated';other.write_bytes(b'new file')
    index=tmp_path/'files.sqlite';index.touch()
    with ExitStack() as stack:
        streams=[stack.enter_context(other.open('rb')) for _ in range(20)]
        info=other.stat();key=(info.st_dev,info.st_ino)
        references=[f'pid={os.getpid()}:fd={stream.fileno()}:{other}' for stream in streams]
        real=f'pid=123:cwd:{view}/nested'
        calls=[]
        def scan(_paths,*,inode_keys):
            calls.append(inode_keys)
            return references if key in inode_keys else [real]
        monkeypatch.setattr(work,'ensure_source_view',lambda _:view)
        monkeypatch.setattr(work.policy,'scope',lambda _:view)
        monkeypatch.setattr(work,'_original_inode_keys',lambda *_args:frozenset({key}))
        # The exact journal proof is covered above; exercise bounded scan
        # composition with real /proc FDs and a hidden twenty-first consumer.
        monkeypatch.setattr(work,'_fully_retired_inode_keys',lambda *_args:{key})
        monkeypatch.setattr(materialized_cache,'process_references_many',scan)
        assert work.old_C_process_references('fixture',index)==[real]
        assert len(calls)==2 and key not in calls[-1]


@pytest.mark.parametrize('persistent',[False,True])
def test_transient_C_consumer_wait_never_ignores_persistent_references(monkeypatch,persistent):
    clock=[0.0];calls=[]
    reference='pid=123:fd=5:/service/atomic-status.tmp'
    monkeypatch.setattr(work.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(work.time,'sleep',lambda seconds:clock.__setitem__(0,clock[0]+seconds))
    def scan(*_args):
        calls.append(clock[0])
        return [reference] if persistent or clock[0]<0.2 else []
    monkeypatch.setattr(work,'old_C_process_references',scan)
    actual=work.wait_for_old_C_consumers('fixture',Path('/source-index'))
    assert actual==([reference] if persistent else [])
    assert 0.2<=clock[0]<=2.0 and len(calls)<=9
    if persistent:assert clock[0]==2.0


def test_sdk_proves_all_reused_inodes_and_keeps_a_live_reference_after_the_old_limit(tmp_path, monkeypatch):
    view = tmp_path/'C'
    view.mkdir()
    index = tmp_path/'files.sqlite'
    dataset = 'offline-workset-shioaji-sdk'
    monkeypatch.setattr(work.policy, 'scope', lambda _: view)
    originals, references, replacement_keys = [], [], set()
    with ExitStack() as stack:
        for n in range(94):
            path = (tmp_path if n < 93 else view)/f'file-{n}'
            path.write_bytes(b'value')
            stream = stack.enter_context(path.open('rb'))
            signature = work.relocation.signature(path)
            key = tuple(signature[:2])
            originals.append((f'original-{n}', 'file', json.dumps(signature), 'a'*64))
            references.append((key, f'pid={os.getpid()}:fd={stream.fileno()}:{path}'))
            if n < 93:
                replacement_keys.add(key)
        db = stack.enter_context(sqlite3.connect(index))
        db.execute('CREATE TABLE files(path TEXT,kind TEXT,sig TEXT,sha TEXT)')
        db.executemany('INSERT INTO files VALUES (?,?,?,?)', originals)
        db.commit()

        def retired(_dataset, _index, _view, inodes, *, source_members):
            assert inodes == {key[1] for key in replacement_keys}
            assert set(source_members) == inodes
            assert all(len(rows) == 1 and rows[0][2][1] == inode for inode, rows in source_members.items())
            return replacement_keys

        def scan(_paths, *, limit, inode_matches):
            return [ref for key, ref in references if inode_matches(key)][:limit]

        monkeypatch.setattr(work, '_fully_retired_inode_keys', retired)
        assert work._sdk_C_process_references(dataset, index, view, scan) == [references[-1][1]]


def test_sdk_refreshes_a_mapped_inode_even_after_the_original_fd_closes(tmp_path):
    import mmap

    source = tmp_path/'source'
    source.mkdir()
    member = source/'mapped'
    member.write_bytes(b'protected original content')
    info = member.stat()
    key = (info.st_dev, info.st_ino)
    reference = f'pid={os.getpid()}:maps-inode:{key[0]}:{key[1]}'
    with member.open('rb') as stream:
        region = mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ)
    with region:
        assert work._refresh_sdk_reference_roster([reference],source,source,{key},set()) == [reference]
    assert work._refresh_sdk_reference_roster([reference],source,source,{key},set()) == []


def test_sdk_pins_reused_mmap_and_requires_the_committed_original_aliases(tmp_path, monkeypatch):
    import mmap

    view = tmp_path/'C'; view.mkdir()
    replacement = tmp_path/'published.parquet'
    replacement.write_bytes(b'replacement Parquet')
    index = tmp_path/'files.sqlite'
    index.touch()
    with replacement.open('rb') as stream:
        region = mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ)
        info = os.fstat(stream.fileno())
    key = info.st_dev, info.st_ino
    reference = f'pid={os.getpid()}:maps-inode:{key[0]}:{key[1]}'
    monkeypatch.setattr(work.policy, 'scope', lambda _: view)
    class Lookup:
        def __contains__(self, value):
            return value == key

        def members(self, _):
            return {key[1]: [('original.parquet', 'file', work.relocation.signature(replacement), None)]}

    with region, ExitStack() as holds:
        probes = work._reused_mapping_candidates([reference], view, view, holds)
        if reference not in probes:
            pytest.skip('kernel masks proc map_files pins for this test process')
        monkeypatch.setattr(work, '_fully_retired_inode_keys', lambda *a, **kw: set())
        assert work._prove_reused_C_inodes('sdk', index, view, Lookup(), [reference], holds, lookup=Lookup())[1] == set()
        monkeypatch.setattr(work, '_fully_retired_inode_keys', lambda *a, **kw: {key})
        assert work._prove_reused_C_inodes('sdk', index, view, Lookup(), [reference], holds, lookup=Lookup())[1] == {key}
        os.link(replacement, view/'original.parquet')
        assert work._reused_mapping_candidates([reference], view, view, holds) == {}


def test_recycled_open_log_can_grow_during_exact_alias_proof_without_losing_object_identity(tmp_path,monkeypatch):
    from stockagent.data_sync import materialized_cache
    view=tmp_path/'C';view.mkdir();index=tmp_path/'files.sqlite';index.touch()
    log=tmp_path/'current.log';log.write_bytes(b'new log')
    with log.open('ab') as writer:
        key=(log.stat().st_dev,log.stat().st_ino)
        reference=f'pid={os.getpid()}:fd={writer.fileno()}:{log}'
        monkeypatch.setattr(work,'ensure_source_view',lambda _:view)
        monkeypatch.setattr(work.policy,'scope',lambda _:view)
        monkeypatch.setattr(work,'_original_inode_keys',lambda *_args:frozenset({key}))
        monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:[reference])
        def proof(*_args):
            writer.write(b'\nnew progress while retirement proof is checked');writer.flush()
            return {key}
        monkeypatch.setattr(work,'_fully_retired_inode_keys',proof)
        before=set(os.listdir('/proc/self/fd'))
        assert work.old_C_process_references('fixture',index)==[]
        assert set(os.listdir('/proc/self/fd'))==before


@pytest.mark.parametrize('condition',['different','same','pending_alias','unknown_sha','large','different_size',
                                    'deleted_shared_different','deleted_shared_same'])
def test_deleted_unrelated_fd_requires_complete_retirement_and_different_full_source_sha(tmp_path,monkeypatch,condition):
    from stockagent.data_sync import materialized_cache
    import hashlib
    view=tmp_path/'C';view.mkdir();index=tmp_path/'files.sqlite'
    old=b'original minute content'
    other=tmp_path/'service-state.json'
    other.write_bytes(old if condition in {'same','deleted_shared_same'} else b'new unrelated service state')
    if condition.startswith('deleted_shared_'):os.link(other,tmp_path/'retained_service_alias')
    if condition=='large':other.write_bytes(b'x'*(16*1024**2+1))
    with other.open('rb') as stream:
        info=other.stat();key=(info.st_dev,info.st_ino)
        original_signature=work.relocation.signature_from_stat(info)
        if condition=='different_size':original_signature[3]=len(old)
        with sqlite3.connect(index) as db:
            db.execute('CREATE TABLE files(path TEXT,kind TEXT,sig TEXT,sha TEXT)')
            db.execute('INSERT INTO files VALUES(?,?,?,?)',('old-value','file',
                json.dumps(original_signature),
                None if condition=='unknown_sha' else hashlib.sha256(old).hexdigest()))
        other.unlink()
        reference=f'pid={os.getpid()}:fd={stream.fileno()}:{other} (deleted)'
        monkeypatch.setattr(work,'ensure_source_view',lambda _:view)
        monkeypatch.setattr(work.policy,'scope',lambda _:view)
        monkeypatch.setattr(work,'_original_inode_keys',lambda *_args:frozenset({key}))
        monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:[reference])
        # Original binding/journal/alias proof is tested with real archives
        # above; emulate the kernel reusing that retired numeric key here.
        monkeypatch.setattr(work,'_fully_retired_inode_keys',
            lambda *_args:set() if condition=='pending_alias' else {key})
        before=set(os.listdir('/proc/self/fd'))
        assert work.old_C_process_references('fixture',index)==([] if condition in {
            'different','different_size','deleted_shared_different'} else [reference])
        assert set(os.listdir('/proc/self/fd'))==before
        assert not stream.closed and stream.read()==(old if condition in {'same','deleted_shared_same'} else
            b'x'*(16*1024**2+1) if condition=='large' else b'new unrelated service state')


def test_deleted_original_path_is_never_a_recycled_fd_candidate(tmp_path):
    view=tmp_path/'C';view.mkdir();source=view/'value';source.write_bytes(b'original')
    with source.open('rb') as stream,ExitStack() as holds:
        source.unlink();reference=f'pid={os.getpid()}:fd={stream.fileno()}:{source} (deleted)'
        assert work._reused_fd_candidates([reference],view,view,holds=holds,allow_deleted=True)=={}


@pytest.mark.parametrize('same_bytes',[False,True])
def test_shared_unrelated_file_and_its_mapping_need_a_different_content_proof(tmp_path,monkeypatch,same_bytes):
    import hashlib
    from stockagent.data_sync import materialized_cache
    view=tmp_path/'C';view.mkdir();index=tmp_path/'files.sqlite'
    original=b'original minute data';other=tmp_path/'service.parquet'
    other.write_bytes(original if same_bytes else b'new service values of a different size')
    os.link(other,tmp_path/'service-alias.parquet')
    with other.open('rb') as stream:
        st=other.stat();key=(st.st_dev,st.st_ino);sig=work.relocation.signature(other);sig[3]=len(original)
        with sqlite3.connect(index) as db:
            db.execute('CREATE TABLE files(path TEXT,kind TEXT,sig TEXT,sha TEXT)')
            db.execute('INSERT INTO files VALUES(?,?,?,?)',('original','file',json.dumps(sig),hashlib.sha256(original).hexdigest()))
        refs=[f'pid={os.getpid()}:fd={stream.fileno()}:{other}',
              f'pid={os.getpid()}:maps-inode:{key[0]}:{key[1]}','pid=999:maps-inode:1:2']
        monkeypatch.setattr(work,'ensure_source_view',lambda _:view)
        monkeypatch.setattr(work.policy,'scope',lambda _:view)
        monkeypatch.setattr(work,'_original_inode_keys',lambda *_args:frozenset({key}))
        monkeypatch.setattr(work,'_fully_retired_inode_keys',lambda *_args:{key})
        monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:refs)
        assert work.old_C_process_references('fixture',index)==(refs if same_bytes else [refs[-1]])
        assert other.samefile(tmp_path/'service-alias.parquet') and not stream.closed


def test_completed_proc_scan_drops_only_closed_or_currently_negative_FDs(tmp_path):
    view=tmp_path/'C';view.mkdir();source=view/'original';source.write_bytes(b'original')
    unrelated=tmp_path/'service.tmp';unrelated.write_bytes(b'new temporary')
    with source.open('rb') as original,unrelated.open('rb') as temp:
        key=(source.stat().st_dev,source.stat().st_ino)
        fd=os.dup(temp.fileno());closed=f'pid={os.getpid()}:fd={fd}:{unrelated}'
        os.close(fd)
        negative=f'pid={os.getpid()}:fd={temp.fileno()}:{unrelated}'
        renamed=f'pid={os.getpid()}:fd={original.fileno()}:/old-observed-name'
        expected=f'pid={os.getpid()}:fd={original.fileno()}:{source}'
        assert work._refresh_C_fd_references([closed,negative,renamed],view,{key})==[expected]
        assert not original.closed and not temp.closed


def test_FD_recheck_never_turns_lost_visibility_into_no_consumer(tmp_path,monkeypatch):
    import errno
    target=f'/proc/{os.getpid()}/fd/999'
    readlink=os.readlink
    def denied(path):
        if str(path)==target:raise PermissionError(errno.EACCES,'visibility denied')
        return readlink(path)
    monkeypatch.setattr(os,'readlink',denied)
    with pytest.raises(work.SnapshotError,match='incomplete original C FD recheck'):
        work._refresh_C_fd_references([f'pid={os.getpid()}:fd=999:/source'],tmp_path,set())


def test_original_consumer_that_closes_during_classification_is_rechecked_at_return(tmp_path,monkeypatch):
    from stockagent.data_sync import materialized_cache
    view=tmp_path/'C';view.mkdir();value=view/'original';value.write_bytes(b'original bytes')
    index=tmp_path/'index';index.touch();stream=value.open('rb');key=(value.stat().st_dev,value.stat().st_ino)
    reference=f'pid={os.getpid()}:fd={stream.fileno()}:{value}'
    monkeypatch.setattr(work,'ensure_source_view',lambda _:view)
    monkeypatch.setattr(work.policy,'scope',lambda _:view)
    monkeypatch.setattr(work,'_original_inode_keys',lambda *_args:frozenset({key}))
    monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:[reference])
    def classification(*_a,**_kw):
        stream.close()  # It was live at scan/recheck, but has now finished.
        return {}
    monkeypatch.setattr(work,'_reused_fd_candidates',classification)
    assert work.old_C_process_references('fixture',index)==[]
    assert value.read_bytes()==b'original bytes'


@pytest.mark.parametrize('same_bytes',[False,True])
def test_observable_fd_with_unresolvable_namespace_name_still_needs_different_content(tmp_path,monkeypatch,same_bytes):
    import errno,hashlib
    from stockagent.data_sync import materialized_cache
    view=tmp_path/'C';view.mkdir();other=tmp_path/'service';old=b'original minute bytes'
    other.write_bytes(old if same_bytes else b'other service content of another length')
    index=tmp_path/'index.sqlite'
    with other.open('rb') as stream:
        info=other.stat();key=(info.st_dev,info.st_ino);sig=work.relocation.signature(other);sig[3]=len(old)
        with sqlite3.connect(index) as db:
            db.execute('CREATE TABLE files(path TEXT,kind TEXT,sig TEXT,sha TEXT)')
            db.execute('INSERT INTO files VALUES(?,?,?,?)',('original','file',json.dumps(sig),hashlib.sha256(old).hexdigest()))
        reference=f'pid={os.getpid()}:fd={stream.fileno()}:{other}'
        exposed=Path(f'/proc/{os.getpid()}/root')/other.relative_to('/')
        stat_call=Path.stat
        def invisible(path,*args,**kwargs):
            if path==exposed:raise PermissionError(errno.EACCES,'private namespace name')
            return stat_call(path,*args,**kwargs)
        monkeypatch.setattr(Path,'stat',invisible)
        monkeypatch.setattr(work,'ensure_source_view',lambda _:view)
        monkeypatch.setattr(work.policy,'scope',lambda _:view)
        monkeypatch.setattr(work,'_original_inode_keys',lambda *_args:frozenset({key}))
        monkeypatch.setattr(work,'_fully_retired_inode_keys',lambda *_args:{key})
        monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:[reference])
        assert work.old_C_process_references('fixture',index)==([reference] if same_bytes else [])
        assert not stream.closed


@pytest.mark.parametrize('same_bytes',[False,True])
def test_pinned_replacement_can_lose_its_name_and_a_hardlink_during_proof(tmp_path,monkeypatch,same_bytes):
    import hashlib
    from stockagent.data_sync import materialized_cache
    view=tmp_path/'C';view.mkdir();index=tmp_path/'index.sqlite';old=b'original minute bytes'
    other=tmp_path/'part.parquet';other.write_bytes(old if same_bytes else b'new parquet part of a different length')
    alias=tmp_path/'retained.parquet';os.link(other,alias)
    with other.open('rb') as stream:
        info=other.stat();key=(info.st_dev,info.st_ino);sig=work.relocation.signature(other);sig[3]=len(old)
        with sqlite3.connect(index) as db:
            db.execute('CREATE TABLE files(path TEXT,kind TEXT,sig TEXT,sha TEXT)')
            db.execute('INSERT INTO files VALUES(?,?,?,?)',('original','file',json.dumps(sig),hashlib.sha256(old).hexdigest()))
        reference=f'pid={os.getpid()}:fd={stream.fileno()}:{other}'
        monkeypatch.setattr(work,'ensure_source_view',lambda _:view)
        monkeypatch.setattr(work.policy,'scope',lambda _:view)
        monkeypatch.setattr(work,'_original_inode_keys',lambda *_args:frozenset({key}))
        monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:[reference])
        def retire_proof(*_args):
            other.unlink()  # Another cache owner retires its own name.
            return {key}
        monkeypatch.setattr(work,'_fully_retired_inode_keys',retire_proof)
        assert work.old_C_process_references('fixture',index)==(
            [reference+' (deleted)'] if same_bytes else [])
        assert not stream.closed and alias.stat().st_nlink==1


def test_minimal_private_ext4_mount_record_uses_fresh_kernel_identity_without_subprocess(tmp_path,monkeypatch):
    anchor=tmp_path/'C-view';anchor.mkdir()
    monkeypatch.setattr(work.policy,'C_ROOT_VIEW',anchor)
    monkeypatch.setattr(work.policy,'C_REFERENCE_ROOT',anchor)
    read=Path.read_text
    def mountinfo(path,*args,**kwargs):
        if str(path)=='/proc/self/mountinfo':
            return f'369 570 8:64 /root {anchor} rw,relatime - ext4 /dev/source rw\n'
        return read(path,*args,**kwargs)
    monkeypatch.setattr(Path,'read_text',mountinfo)
    def expensive(*_a,**_kw):raise AssertionError('valid private bind repeated findmnt/systemd')
    monkeypatch.setattr(work.volume,'_mount_info',expensive)
    monkeypatch.setattr(work,'_command',expensive)
    assert work.ensure_C_root_view()==anchor


def test_C_consumer_wait_obeys_cancellation_before_retry(monkeypatch):
    calls=[]
    monkeypatch.setattr(work,'old_C_process_references',lambda *_args:['live consumer'])
    def guard():
        calls.append(True)
        if len(calls)==2:raise BlockingIOError('cancelled at original boundary')
    with pytest.raises(BlockingIOError,match='cancelled at original boundary'):
        work.wait_for_old_C_consumers('fixture',Path('/source-index'),guard=guard)
    assert len(calls)==2


def test_C_consumer_wait_propagates_unknown_visibility(monkeypatch):
    def unknown(*_args):raise work.SnapshotError('unobservable live process')
    monkeypatch.setattr(work,'old_C_process_references',unknown)
    with pytest.raises(work.SnapshotError,match='unobservable live process'):
        work.wait_for_old_C_consumers('fixture',Path('/source-index'))


@pytest.mark.parametrize('sealed',[False,True])
def test_only_unsealed_sdk_inventory_can_be_preserved_and_replanned(tmp_path,monkeypatch,sealed):
    source=tmp_path/'C';source.mkdir()
    (source/'raw.feather').write_bytes(b'original values')
    evidence=tmp_path/'E/source-index';evidence.mkdir(parents=True)
    destination=tmp_path/'E/empty-destination'
    dataset='offline-workset-finlab-sdk'
    original=work.relocation.signature(source)
    (evidence/'intent.json').write_text(json.dumps({'contract':'workspace_exact_relocation_v1',
        'state':'indexing','source':str(source),'destination':str(destination),
        'source_root_signature':original}))
    (evidence/'files.sqlite').write_bytes(b'incomplete generated metadata')
    (evidence.parent/'status.json').write_text(json.dumps({'dataset':dataset,
        **({'source_identity':'a'*64} if sealed else {})}))
    os.utime(source,ns=(original[4]+1000,original[4]+1000))
    monkeypatch.setattr(work,'ensure_source_view',lambda _dataset:source)
    if sealed:
        with pytest.raises(SnapshotError,match='cannot be replanned'):
            work.replan_unfinished_sdk_inventory(dataset,evidence,destination)
        assert evidence.is_dir()
    else:
        work.replan_unfinished_sdk_inventory(dataset,evidence,destination)
        assert not evidence.exists()
        retained=list(evidence.parent.glob('interrupted-source-index-*'))
        assert len(retained)==1 and (retained[0]/'files.sqlite').read_bytes()==b'incomplete generated metadata'
        record=json.loads(next(evidence.parent.glob('unfinished-index-replan-*')).read_bytes())
        assert record['source_files_deleted']==0 and record['published_identity_rebased'] is False
    assert (source/'raw.feather').read_bytes()==b'original values'


@pytest.mark.parametrize('open_reader', [False, True])
def test_pressure_archives_only_an_exact_superseded_sdk_index(tmp_path, monkeypatch, open_reader):
    import gzip
    import tempfile
    from stockagent.data_sync import (cache_capacity, cold_primary, materialized_cache, offline_candidate,
                                      packed_archive_headroom, packed_object_placement)

    dataset = 'offline-workset-finlab-sdk'
    workspace = tmp_path/'E'
    root = workspace/'migration/offline-replay-pairs-v1'/dataset
    root.mkdir(parents=True)
    intent = b'{"state":"indexing"}'
    identity = hashlib.sha256(intent).hexdigest()
    retained = root/('interrupted-source-index-'+identity)
    retained.mkdir()
    index = retained/'files.sqlite'
    contents = b'old unfinished index' * 256
    index.write_bytes(contents)
    (retained/'intent.json').write_bytes(intent)
    proof = {name: {'signature': work.relocation.signature(retained/name),
                    'sha256': hashlib.sha256((retained/name).read_bytes()).hexdigest()}
             for name in ('files.sqlite', 'intent.json')}
    (root/f'unfinished-index-replan-{identity}.json').write_text(json.dumps({
        'contract': policy.CONTRACT+'.unfinished_inventory_replan', 'dataset': dataset,
        'retained_metadata': str(retained), 'source_files_deleted': 0, 'published_identity_rebased': False,
        'members': proof}))
    (root/'status.json').write_text(json.dumps({'state': 'completed', 'dataset': dataset,
        'D_archive_committed': True, 'C_payload_retired': True, 'reader_handoff': {'manifest_sha256': 'a'*64},
        'working_set_handoff': {'state': 'original_path_reads_E'}, 'D_manifest_sha256': 'a'*64}))
    current = root/'source-index'
    current.mkdir()
    (current/'files.sqlite').write_bytes(b'currently accepted index')

    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda: {'workspace_root': str(workspace),
        'cold_root': str(tmp_path/'D')})
    monkeypatch.setattr(packed_archive_headroom, 'workspace_request', lambda _: {'available_bytes': 2**60})
    monkeypatch.setattr(work.volume, 'check', lambda: {'mount_point': str(workspace)})
    monkeypatch.setattr(work.volume, 'catalog_reclaim_target', lambda requested: requested)
    monkeypatch.setattr(cache_capacity, '_admit_backing_volume', lambda *_: None)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda _: None)
    monkeypatch.setattr(offline_candidate, 'require_reader', lambda *_: None)
    monkeypatch.setattr(materialized_cache, 'process_references_many',
                        lambda *_a, **_kw: ['live reader'] if open_reader else [])
    with tempfile.TemporaryDirectory(prefix='stockagent-sdk-index-test-', dir='/dev/shm') as directory:
        state = Path(directory)
        if state.stat().st_dev == workspace.stat().st_dev:
            pytest.skip('fixture requires separate workspace and control filesystems')
        def reclaim(apply):
            return work.reclaim_interrupted_sdk_index(state=state, apply=apply, guard=lambda: None,
                                                      progress=lambda _: None)
        assert reclaim(False)['state'] == 'would_archive' and not list(state.iterdir())
        if open_reader:
            with pytest.raises(BlockingIOError, match='still has a reader'):
                reclaim(True)
            assert index.read_bytes() == contents
        else:
            result = reclaim(True)
            assert result['state'] == 'retired' and result['released_allocation_bytes'] > 0
            assert not index.exists() and reclaim(True)['released_allocation_bytes'] == 0
        assert gzip.decompress(next(state.glob('*.gz')).read_bytes()) == contents
    assert (current/'files.sqlite').read_bytes() == b'currently accepted index'
