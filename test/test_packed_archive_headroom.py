import hashlib
import json
import time
from pathlib import Path

import pytest

from stockagent.data_sync import packed_archive_headroom as h
from stockagent.data_sync import packed_object_placement as placement, packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError


def test_interleave_small_and_large_by_remaining_quantity_and_keep_admitted_first():
    threshold = p.MIN_NATIVE_IMMUTABLE_HASH_BYTES
    def item(name, size, state='E_authoritative'):
        return dict(relative=name, authority='private', dataset='market', bytes=size, state=state)
    small = [item('small'+str(i), 100) for i in range(9)]
    large = [item('large'+str(i), threshold+i) for i in range(3)]
    pending, oversized = item('pending', 1, 'E_ready'), item('unfunded', 3*threshold)
    ordered = h.order_registered_returns(large+small+[oversized, pending], 2*threshold)
    assert ordered[0] == pending and ordered[-1] == oversized
    assert {x['relative'] for x in ordered} == {x['relative'] for x in small+large+[pending, oversized]}
    assert ordered[1:4] == small[:3] and ordered[4] == large[-1]
    assert all(any(e in small for e in ordered[i:i+2]) for i in range(1, len(ordered)-2))


def test_concurrent_D_return_keeps_room_for_entire_funded_sealed_wave(tmp_path):
    path = tmp_path/'migration/source-local-exact-repack/prepared-install-queue-status.json'
    path.parent.mkdir(parents=True)
    reserve = h.D_RESERVE_BYTES

    def item(name, size, free, *, state='waiting'):
        return dict(dataset=name, expected_manifest_sha256='a'*64, origin='private_cold',
                    state=state, E_prepared_verified=True, encoded_bytes_remaining=size,
                    D_free_bytes=free, D_reserve_bytes=reserve, D_shortfall_bytes=max(0, size+reserve-free))

    def save(entries):
        path.write_text(json.dumps(dict(contract='stockagent.prepared_stream_install_queue.v1',
                                        observed_at_epoch=100, entries=entries)))

    free = reserve+135
    active = item('ticks', 100, free, state='running')
    ready = item('news', 30, free)
    oversized = item('later', 12, free)
    save([active, ready, oversized, ready])
    assert h.prepared_install_reservation(tmp_path, 101) == 112
    save([active, ready, {**oversized, 'state': 'waiting_relief', 'E_prepared_verified': False}])
    budget = h.prepared_install_reservation(tmp_path, 101)
    assert budget == 130
    assert h.D_return_budget(free, budget) == 5
    assert h.prepared_install_reservation(tmp_path, 281) == 0
    save([{**ready, 'D_free_bytes': reserve+31}])
    assert h.prepared_install_reservation(tmp_path, 101) == 30


def test_actual_retirement_wait_needs_a_live_funded_consumer(tmp_path, monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(placement, 'STATE', tmp_path)
    monkeypatch.setattr(placement, 'WORKSPACE', tmp_path)
    monkeypatch.setattr(placement, 'AUTHORITY', tmp_path)
    monkeypatch.setattr(placement, 'load_policy', lambda: {'cold_residency':'D','workspace_headroom':{'requested_at_epoch':1}})
    monkeypatch.setattr(h.shutil, 'disk_usage', lambda _: SimpleNamespace(free=h.D_RESERVE_BYTES + 9))
    base = dict(contract=h.CONTRACT, apply=True, cold_residency='D', requested_at_epoch=1, state='waiting_next_wave',
                error_type='PackedPublicationBusy', reason='publication owner busy: source-local-retirement-intent.lock',
                observed_at_epoch=100, turn_wait_until_epoch=110, smallest_remaining_object_bytes=5,
                prepared_D_install_reserved_bytes=3)
    path = tmp_path/'workspace-headroom.json'
    for changes, now, expected in (({}, 101, True), ({'prepared_D_install_reserved_bytes':6}, 101, False),
                                   ({}, 111, False), ({'error_type':'D_capacity'}, 102, False)):
        path.write_text(json.dumps({**base, **changes}))
        assert h.waiting_for_retirement_turn(tmp_path, now=now) is expected


def test_blocking_readback_heartbeat_keeps_actual_bytes_and_stage_clock(tmp_path):
    path = tmp_path/'status.json'
    started = time.time()
    with h._wave_reports(path, True, interval=.02) as publish:
        publish(dict(state='returning', return_stage='verifying_D', completed_objects=4,
                     completed_bytes=500, return_stage_started_epoch=started, observed_at_epoch=started))
        stop = time.monotonic()+2
        while time.monotonic()<stop:
            observed=json.loads(path.read_bytes())
            if 'owner_heartbeat_epoch' in observed:
                break
            time.sleep(.01)
        assert observed['observed_at_epoch'] > observed['progress_observed_at_epoch'] == started
        assert observed['completed_bytes']==500 and observed['completed_objects']==4
        assert observed['return_stage_started_epoch']==started


@pytest.mark.parametrize('busy_name,dataset_wait_seconds', [
    ('source-replication-owner.lock', 0), ('publish-dataset.lock', 5),
])
def test_waiting_return_drops_every_publication_lease_before_kernel_retry(
        tmp_path, monkeypatch, busy_name, dataset_wait_seconds):
    from contextlib import contextmanager, nullcontext
    from stockagent.data_sync import cold_tiers, retirement_turn
    held, waits = [], []
    @contextmanager
    def lock(path, *, shared=False):
        if path.name == busy_name and not waits:
            raise p.PackedPublicationBusy('publication owner busy: '+path.name,lock_path=path,
                                          lock_identity=(1,2),shared=shared)
        held.append(path)
        try:
            yield
        finally:
            held.pop()
    def wait(handle, seconds, *, shared=False):
        assert not held and handle.identity==(1,2) and not shared
        waits.append(seconds)
    monkeypatch.setattr(retirement_turn,'turn',lambda *a,**kw:nullcontext())
    monkeypatch.setattr(p,'_try_publication_lock',lock)
    monkeypatch.setattr(cold_tiers.ColdTierOwnerBusy,'wait_for_release',wait)
    with h.return_publication_window(tmp_path,tmp_path,tmp_path,'dataset',wait_seconds=5,
                                     waiting=lambda *_:None,guard=lambda:None,
                                     dataset_wait_seconds=dataset_wait_seconds):
        assert held and len(waits)==1
    assert not held


@pytest.fixture
def placed(tmp_path, monkeypatch):
    public, workspace, state, source = (tmp_path/name for name in ('D', 'E', 'state', 'original'))
    workspace.mkdir(); source.mkdir()
    (source/'values.bin').write_bytes(bytes(range(256))*16)
    (source/'note.txt').write_text('unchanged raw values')
    monkeypatch.setattr(p, '_notify_packed_publication', lambda *_a, **_k: None)
    cold = public/'.local-state/private-history'
    release = p.publish_packed_snapshot(cold, 'warm', source, node_id='test', loose_file_threshold_bytes=1)
    locations = placement.Locations(state, workspace, public)
    monkeypatch.setattr(placement, 'resolve_read', locations.resolve)
    monkeypatch.setattr(placement, 'WORKSPACE', workspace)
    monkeypatch.setattr(h, 'D_RESERVE_BYTES', 0)
    placement.relocate(locations, cold, 'warm', release.manifest_sha256, release.manifest['archive']['objects'])
    rows = [locations.get('private', item['relpath']) for item in release.manifest['archive']['objects']]
    return locations, release, rows


def test_return_preserves_manifest_all_values_and_standard_reader(placed, tmp_path):
    locations, release, rows = placed
    before = release.manifest_path.read_bytes()
    for row in rows:
        old = locations.physical(row)
        result = h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
        assert result['state'] == 'completed' and result['independent_D_readback']
        assert not old.exists()
        assert locations.get('private', row['relative'])['state'] == 'E_retired'
        assert hashlib.sha256((release.manifest_path.parents[2]/row['relative']).read_bytes()).hexdigest() == row['sha256']
        assert h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: []) == result
    assert release.manifest_path.read_bytes() == before
    cold = locations.authority/'.local-state/private-history'
    resolved = p.resolve_latest_packed(cold, 'warm')
    assert resolved.manifest_sha256 == release.manifest_sha256
    assert p.read_packed_files(cold, resolved, names=['note.txt'], maximum_bytes=1024,
                               maximum_object_bytes=16384) == {'note.txt': b'unchanged raw values'}
    p.verify_packed_snapshot(cold, resolved, reconstruct_all=True)


@pytest.mark.parametrize('interrupted_state', ['E_ready', 'D_unlink_pending', 'E_authoritative'])
def test_single_D_drains_all_registered_names_above_target_and_resumes(placed, monkeypatch, interrupted_state):
    from contextlib import nullcontext
    import sqlite3
    from stockagent.data_sync import cold_primary
    from scripts import run_packed_object_placement as queue
    locations, release, rows = placed
    policy = {'workspace_root': str(locations.workspace), 'state_root': str(locations.state),
              'cold_root': str(locations.authority), 'cold_residency': 'D', 'warm_private_datasets': ['other'],
              'reserve_bytes': 64, 'workspace_headroom': {'available_bytes': 200, 'requested_at_epoch': int(time.time())}}
    monkeypatch.setattr(placement, 'load_policy', lambda: policy)
    monkeypatch.setattr(h.workspace_volume, 'configuration', lambda: {'minimum_free_bytes': 64})
    monkeypatch.setattr(h.workspace_volume, 'check', lambda **_kw: None)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda _p: None)
    locks = p._try_publication_lock
    monkeypatch.setattr(p, '_try_publication_lock', lambda path, **kw:
        nullcontext() if str(path).startswith('/var/lib/stockagent/') else locks(path, **kw))
    (locations.workspace/'migration/source-local-exact-repack').mkdir(parents=True)
    original = h.return_one
    monkeypatch.setattr(h, 'return_one', lambda *a, **kw:
        original(*a, **kw, process_check=lambda *_a, **_kw: []))
    cold = locations.authority/'.local-state/private-history'
    if interrupted_state != 'E_authoritative':
        import shutil
        row = rows[0]
        shutil.copyfile(locations.physical(row), cold/row['relative'])
        with sqlite3.connect(locations.database) as db:
            db.execute('UPDATE objects SET state=? WHERE relative=?',(interrupted_state,row['relative']))
    unknown = locations.workspace/'unknown-object'
    unknown.write_bytes(b'fixed unrelated source')
    assert queue.run(apply=True, selected_dataset='warm')['state'] == 'D_authoritative_policy'
    first = h.run_if_needed(apply=True, max_objects=1)
    assert first['remaining_archive_objects'] == len(rows)-1 and first['state'] == 'waiting_next_wave'
    assert first['smallest_remaining_object_bytes'] == min(
        row['bytes'] for row in rows if locations.get('private', row['relative'])['state'] != 'E_retired')
    last = h.run_if_needed(apply=True)
    assert last['state'] == 'cold_resident' and last['remaining_archive_bytes'] == last['remaining_archive_objects'] == 0
    assert last['smallest_remaining_object_bytes'] == 0
    assert h.run_if_needed(apply=True)['state'] == 'cold_resident' and unknown.read_bytes()==b'fixed unrelated source'
    assert all((cold/row['relative']).is_file() and locations.get('private',row['relative'])['state']=='E_retired'
               for row in rows)
    p.verify_packed_snapshot(cold, release, reconstruct_all=True)


def test_adopt_only_the_single_D_destination_preserves_live_reserve_and_request_clock(tmp_path, monkeypatch):
    import os
    repo_policy = json.loads((Path(__file__).resolve().parents[1]/'configs/data_sync/packed_object_placement.json').read_bytes())
    for key, name, attribute in [('cold_root','D','AUTHORITY'),('workspace_root','E','WORKSPACE'),('state_root','state','STATE')]:
        repo_policy[key] = str(tmp_path/name)
        monkeypatch.setattr(placement,attribute,tmp_path/name)
    source, active = tmp_path/'reviewed.json', tmp_path/'live.json'
    liquid = {**repo_policy, 'maximum_wave_bytes': 2048, 'reserve_bytes': 80*1024**3,
              'workspace_headroom': {'available_bytes': 96*1024**3, 'requested_at_epoch': int(time.time())}}
    liquid.pop('cold_residency', None)
    for pth, data in ((source,repo_policy),(active,liquid)):
        pth.write_text(json.dumps(data)); os.chmod(pth,0o600)
    assert h.adopt_cold_residency(source,active=active)['policy_changed']
    assert json.loads(active.read_bytes()) == {**liquid,'cold_residency':'D'}
    stamp = active.stat().st_mtime_ns
    assert not h.adopt_cold_residency(source,active=active)['policy_changed'] and active.stat().st_mtime_ns == stamp


def test_general_reclaim_uses_original_queue_and_counts_only_current_returns(placed, monkeypatch):
    from contextlib import nullcontext
    from stockagent.data_sync import cold_primary

    locations, _, rows = placed
    (locations.workspace/'migration/source-local-exact-repack').mkdir(parents=True)
    locks = p._try_publication_lock
    monkeypatch.setattr(p, '_try_publication_lock', lambda path, **kw:
        nullcontext() if path.is_relative_to('/var/lib/stockagent') else locks(path, **kw))
    requested = int(time.time())
    policy = {'workspace_root': str(locations.workspace), 'cold_root': str(locations.authority),
              'state_root': str(locations.state), 'reserve_bytes': 64,
              'warm_private_datasets': ['warm'],
              'workspace_headroom': {'available_bytes': 200, 'requested_at_epoch': requested}}
    monkeypatch.setattr(placement, 'load_policy', lambda: policy)
    monkeypatch.setattr(h.workspace_volume, 'configuration', lambda: {'minimum_free_bytes': 64})
    monkeypatch.setattr(h.workspace_volume, 'check', lambda **_kw: None)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda _path: None)
    old = h.return_one(locations, rows[0], locations.state/'returns', process_check=lambda *_a, **_kw: [])
    previous_id = h._identity({'contract': h.CONTRACT+'.plan', 'object': h._descriptor(rows[0])})
    previous = locations.state/'returns'/previous_id/'journal.json'
    previous.write_text(json.dumps({**old, 'observed_at_epoch': requested-100}))
    original_return = h.return_one
    monkeypatch.setattr(h, 'return_one', lambda *a, **kw: original_return(*a, **kw, process_check=lambda *_a, **_kw: []))
    original_usage = h.shutil.disk_usage
    def disk_usage(path):
        current = original_usage(path)
        if path != locations.workspace:
            return current
        reclaimed = sum(locations.get('private', row['relative'])['state'] == 'E_retired' for row in rows[1:])
        return current._replace(free=100+100*reclaimed)
    monkeypatch.setattr(h.shutil, 'disk_usage', disk_usage)
    result = h.run_if_needed(apply=True)
    assert result['state'] == 'headroom_ready' and result['completed_objects'] == 1, result.get('reason')
    assert result['requested_at_epoch'] == requested and result['available_bytes'] == 200
    assert result['unknown_objects_touched'] == 0
    assert h.run_if_needed(apply=True) is None


def test_busy_dataset_does_not_block_other_registered_returns(placed,tmp_path,monkeypatch):
    from contextlib import contextmanager
    from stockagent.data_sync import cold_primary
    locations,release,original=placed
    source=tmp_path/'second-source';source.mkdir();(source/'different.bin').write_bytes(b'other original'*400)
    cold=locations.authority/'.local-state/private-history'
    other=p.publish_packed_snapshot(cold,'other',source,node_id='test',loose_file_threshold_bytes=1)
    placement.relocate(locations,cold,'other',other.manifest_sha256,other.manifest['archive']['objects'])
    second=[locations.get('private',item['relpath']) for item in other.manifest['archive']['objects']]
    (locations.workspace/'migration/source-local-exact-repack').mkdir(parents=True)
    policy={'workspace_root':str(locations.workspace),'state_root':str(locations.state),
            'cold_root':str(locations.authority),'reserve_bytes':0,'warm_private_datasets':['warm','other']}
    monkeypatch.setattr(placement,'load_policy',lambda:policy)
    monkeypatch.setattr(h.workspace_volume,'configuration',lambda:{'minimum_free_bytes':0})
    monkeypatch.setattr(h.workspace_volume,'check',lambda **_kw:None)
    monkeypatch.setattr(cold_primary,'_check_d_primary_mount',lambda *_a:None)
    monkeypatch.setattr(h,'manage_acquisition_reserve',lambda *_a:None)
    monkeypatch.setattr(h,'sdk_requirement',lambda *_a:{'source_identity':'a'*64,
        'required_available_bytes':2**62,'sdk_growth_bytes':1,'sdk_D_install_bytes':0})
    enable={'contract':h.CONTRACT+'.enable','sdk_source_identity':'a'*64,'implementation_sha256':
        {path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in
         (Path(h.__file__),Path(h.__file__).resolve().parents[2]/'scripts/run_packed_object_placement.py')}}
    (locations.state/'sdk-headroom-enable.json').write_text(json.dumps(enable))
    @contextmanager
    def locks(path,**_kw):
        if path.name=='publish-warm.lock':raise p.PackedPublicationBusy('warm publisher active')
        yield
    monkeypatch.setattr(p,'_try_publication_lock',locks)
    original_return=h.return_one
    monkeypatch.setattr(h,'return_one',lambda *a,**kw:original_return(*a,**kw,process_check=lambda *_a,**_kw:[]))
    result=h.run_if_needed(apply=True,max_objects=8)
    assert result['deferred_datasets']==1 and result['completed_objects']==len(second)
    assert all(locations.get('private',row['relative'])['state']=='E_authoritative' for row in original)
    assert all(locations.get('private',row['relative'])['state']=='E_retired' for row in second)


def test_active_E_reader_keeps_E_routing_and_data(placed):
    locations, release, rows = placed
    row = rows[0]
    with pytest.raises(BlockingIOError, match='still has a reader'):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [{'pid': 1}])
    assert locations.physical(row).is_file()
    assert locations.get('private', row['relative'])['state'] == 'E_authoritative'
    result = h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    assert result['state'] == 'completed'


def test_small_batch_shares_first_scan_and_checks_each_reader_after_handoff(placed):
    locations, _, rows = placed
    rows = rows[:2]
    paths = [locations.physical(row) for row in rows]
    assert len(paths) == 2
    cold = locations.authority/'.local-state/private-history'
    scans = []

    def process_check(names, *, inode_keys, include_current_process):
        assert include_current_process
        assert inode_keys == {(info.st_dev, info.st_ino) for info in (path.lstat() for path in names)}
        scans.append(list(names))
        if names == paths:
            assert all(locations.resolve(cold, row['relative']) == path for row, path in zip(rows, paths))
        if names == [paths[0]]:
            assert locations.resolve(cold, rows[0]['relative']) == cold/rows[0]['relative']
            return ['new reader raced the handoff']
        return []

    results = dict((row['relative'], outcome) for row, outcome in h._return_small_batch(
        locations, rows, locations.state/'returns', guard=lambda: None, progress=lambda *_: None,
        additional_D_reserve_bytes=0, process_check=process_check))
    assert scans == [paths, [paths[0]], [paths[1]]]
    assert isinstance(results[rows[0]['relative']], h.ArchiveReaderBusy)
    assert results[rows[1]['relative']]['reader_check_batch'] == 2
    assert paths[0].is_file() and not paths[1].exists()
    receipt = h.return_one(locations, rows[0], locations.state/'returns', process_check=lambda *a, **kw: [])
    assert receipt['independent_D_readback'] and not paths[0].exists()
    assert 'reader_check_batch' not in receipt


def test_small_batch_positive_scan_never_clears_an_unidentified_reader(placed):
    locations, _, rows = placed
    rows = rows[:2]
    paths = [locations.physical(row) for row in rows]
    scans = []

    def process_check(names, **_):
        scans.append(list(names))
        return ['live reader'] if paths[0] in names else []

    outcomes = [result for _, result in h._return_small_batch(
        locations, rows, locations.state/'returns', guard=lambda: None, progress=lambda *_: None,
        additional_D_reserve_bytes=0, process_check=process_check)]
    assert scans == [paths, [paths[0]], [paths[1]], [paths[1]]]
    assert isinstance(outcomes[0], h.ArchiveReaderBusy) and outcomes[1]['state'] == 'completed'
    assert locations.get('private', rows[0]['relative'])['state'] == 'E_authoritative'
    assert paths[0].is_file() and not paths[1].exists()


def test_small_batch_finishes_verified_prefix_when_another_checksum_fails(placed, monkeypatch):
    locations, _, rows = placed
    rows = rows[:2]
    paths = [locations.physical(row) for row in rows]
    digest = h._return_D_digest
    monkeypatch.setattr(h, '_return_D_digest', lambda cold, target, size:
                        '0'*64 if target == cold/rows[1]['relative'] else digest(cold, target, size))
    outcomes = [result for _, result in h._return_small_batch(
        locations, rows, locations.state/'returns', guard=lambda: None, progress=lambda *_: None,
        additional_D_reserve_bytes=0, process_check=lambda *a, **kw: [])]
    assert outcomes[0]['independent_D_readback']
    assert isinstance(outcomes[1], h.SnapshotError)
    assert not paths[0].exists() and paths[1].is_file()
    assert locations.get('private', rows[1]['relative'])['state'] == 'E_authoritative'


def test_shared_D_lease_yields_and_original_queue_resumes_small_group(placed, monkeypatch):
    from contextlib import contextmanager
    from functools import partial
    from stockagent.data_sync import cold_primary

    locations, _, rows = placed
    assert len(rows) >= 2
    policy = {'workspace_root': str(locations.workspace), 'state_root': str(locations.state),
              'cold_root': str(locations.authority), 'cold_residency': 'D', 'reserve_bytes': 64,
              'warm_private_datasets': ['warm']}
    monkeypatch.setattr(placement, 'load_policy', lambda: policy)
    monkeypatch.setattr(h.workspace_volume, 'configuration', lambda: {'minimum_free_bytes': 64})
    monkeypatch.setattr(h.workspace_volume, 'check', lambda **_: None)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda _: None)
    # Batch admission uses the public D root. The fixture's private data can
    # use the regular portable installer for this queue/ledger test.
    monkeypatch.setattr(p, '_NATIVE_IMMUTABLE_ROOTS', {locations.authority})
    monkeypatch.setattr(h, '_return_small_batch',
                        partial(h._return_small_batch, process_check=lambda *a, **kw: []))
    attempts = []

    @contextmanager
    def publication_window(workspace, public, cold, dataset, **options):
        attempts.append((dataset, options['dataset_wait_seconds']))
        if len(attempts) == 1:
            path = public/'.local-state/locks/publish-retention-global.lock'
            raise p.PackedPublicationBusy('publication owner busy: '+path.name, lock_path=path)
        yield

    monkeypatch.setattr(h, 'return_publication_window', publication_window)
    waiting = h.run_if_needed(apply=True)
    assert waiting['remaining_archive_objects'] == len(rows)
    assert waiting['deferred_datasets'] == 0 and waiting['error_type'] == 'PackedPublicationBusy'
    assert attempts == [('warm', 10)]
    done = h.run_if_needed(apply=True)
    assert done['remaining_archive_objects'] == 0 and done['completed_objects'] == len(rows)
    assert len(attempts) == 2


def test_bad_independent_D_readback_never_retires_E(placed, monkeypatch):
    locations, release, rows = placed
    row = rows[0]
    monkeypatch.setattr(p, '_installed_object_sha256', lambda *_a: 'f'*64)
    with pytest.raises(SnapshotError, match='readback differs'):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    assert locations.physical(row).is_file()
    assert locations.get('private', row['relative'])['state'] == 'E_authoritative'


def test_space_return_preserves_the_pending_SDK_D_workload(placed,monkeypatch):
    from types import SimpleNamespace
    locations,release,rows=placed;row=rows[0];source=locations.physical(row)
    free=[row['bytes']+2047]
    monkeypatch.setattr(h.shutil,'disk_usage',lambda _:SimpleNamespace(free=free[0]))
    with pytest.raises(SnapshotError,match='D reserve'):
        h.return_one(locations,row,locations.state/'returns',additional_D_reserve_bytes=2048,
                     process_check=lambda *_a,**_kw:[])
    assert source.exists() and locations.get('private',row['relative'])['state']=='E_authoritative'
    free[0]+=1
    result=h.return_one(locations,row,locations.state/'returns',additional_D_reserve_bytes=2048,
                        process_check=lambda *_a,**_kw:[])
    assert result['independent_D_readback'] and not source.exists()


@pytest.mark.parametrize('available', [0, 1024])
def test_existing_exact_D_object_does_not_reserve_its_bytes_twice(placed, monkeypatch, available):
    from types import SimpleNamespace
    locations, release, rows = placed
    row = rows[0]
    source = locations.physical(row)
    target = locations.authority/'.local-state/private-history'/row['relative']
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_bytes(source.read_bytes())
    monkeypatch.setattr(h,'D_RESERVE_BYTES',1024)
    monkeypatch.setattr(h.shutil,'disk_usage',lambda _:SimpleNamespace(free=available))
    assert h.return_one(locations,row,locations.state/'returns',process_check=lambda *_a,**_k:[])['state']=='completed'


def test_large_registered_D_object_uses_the_guarded_native_stream(monkeypatch):
    from stockagent.data_sync import windows_cold_io

    cold = Path('/srv/stockagent-packed/.local-state/private-history')
    target = cold/'objects/packs/aa'/('a'*64+'.zip')
    calls = []
    monkeypatch.setattr(p, '_check_native_pack_read_authority', lambda root: calls.append(root))
    monkeypatch.setattr(windows_cold_io, 'hash_file', lambda path: calls.append(path) or 'a'*64)
    assert h._return_D_digest(cold, target, p.MAX_NATIVE_HASH_MEMBER_BYTES+1) == 'a'*64
    assert calls == [cold,target]


def test_mounted_small_return_proves_both_names_and_recovers_from_reader_hold(placed,monkeypatch):
    from stockagent.data_sync import cold_primary
    locations,_,rows=placed
    row=rows[0];cold=locations.authority/'.local-state/private-history'
    src=locations.physical(row);target=cold/row['relative']
    content=src.read_bytes()
    monkeypatch.setattr(p,'_NATIVE_IMMUTABLE_ROOTS',{cold})
    monkeypatch.setattr(cold_primary,'d_primary_incoming_alias',lambda path:path)
    monkeypatch.setattr(cold_primary,'d_primary_read_alias',lambda path,**kw:path)
    monkeypatch.setattr(p,'_native_copy_and_hash',lambda *a,**kw:pytest.fail('small return relaunched Windows'))
    with pytest.raises(h.ArchiveReaderBusy):
        h.return_one(locations,row,locations.state/'returns',process_check=lambda *a,**kw:['reader'])
    assert src.read_bytes()==target.read_bytes()==content
    result=h.return_one(locations,row,locations.state/'returns',process_check=lambda *a,**kw:[])
    assert result['independent_D_readback'] and result['copy_transport']=='D_mount'
    assert all(result[k]>=0 for k in ('copy_seconds','verify_seconds','retire_seconds'))
    assert not src.exists() and locations.resolve(cold,row['relative'])==target


def test_remounted_E_uses_current_device_and_all_original_persistent_fields(placed, monkeypatch):
    import sqlite3
    from stockagent.data_sync import cold_primary
    locations, _, rows = placed
    row = dict(rows[0])
    source = locations.physical(row)
    signature = placement.signature(source)
    historic = [signature[0]+1, *signature[1:]]
    row['E_signature'] = json.dumps(historic)
    with sqlite3.connect(locations.database) as db:
        db.execute("UPDATE objects SET E_signature=? WHERE authority=? AND relative=?",
                   (row['E_signature'], row['authority'], row['relative']))
    cold = locations.authority/'.local-state/private-history'
    monkeypatch.setattr(p, '_NATIVE_IMMUTABLE_ROOTS', {cold})
    monkeypatch.setattr(cold_primary, 'd_primary_incoming_alias', lambda path:path)
    monkeypatch.setattr(cold_primary, 'd_primary_read_alias', lambda path, **kw:path)
    saved = h.return_one(locations, row, locations.state/'returns', process_check=lambda *args, **kw:[])
    assert saved['independent_D_readback'] and not source.exists()
    assert (cold/row['relative']).is_file() and locations.get(row['authority'], row['relative'])['E_signature']==row['E_signature']


def test_return_receipt_index_rechecks_generation_and_retains_plan_only_transactions(tmp_path, monkeypatch):
    from stockagent.data_sync import archive_return_receipts as receipts
    root = tmp_path/'returns'
    closed, pending = root/('4'*64), root/('5'*64)
    closed.mkdir(parents=True); pending.mkdir()
    j = closed/'journal.json'
    proof = {'plan_sha256':closed.name, 'state':'completed', 'independent_D_readback':True, 'bytes':42}
    j.write_text(json.dumps(proof))
    (pending/'plan.json').write_text('{}')
    assert receipts.scan(root, persist=True)[closed]['bytes']==42
    original = placement.regular_document
    calls = []
    def read(path, **kw):
        if path.name=='journal.json':
            calls.append(path)
        return original(path, **kw)
    monkeypatch.setattr(placement,'regular_document',read)
    assert receipts.scan(root, persist=True)[pending]=={} and calls==[]
    j.write_text(json.dumps({**proof,'bytes':41}))
    assert receipts.scan(root, persist=True)[closed]['bytes']==41 and calls==[j]
    j.unlink(); j.symlink_to(pending/'plan.json')
    with pytest.raises(SnapshotError):
        receipts.scan(root)


def test_mounted_hash_only_recovers_a_transport_error(tmp_path,monkeypatch):
    from stockagent.data_sync import cold_primary,windows_cold_io as win
    root=tmp_path/'D';root.mkdir();target=root/'fixed';target.write_bytes(b'registered')
    monkeypatch.setattr(p,'_NATIVE_IMMUTABLE_ROOTS',{root})
    monkeypatch.setattr(p,'MIN_NATIVE_IMMUTABLE_HASH_BYTES',1)
    monkeypatch.setattr(cold_primary,'d_primary_read_alias',lambda path,**kw:path)
    def unavailable(*a,**kw):
        assert kw['single_read_admission']
        raise win.NativeReadStartupUnavailable()
    monkeypatch.setattr(win,'hash_many',unavailable)
    assert h._return_D_digest(root,target,10)==hashlib.sha256(b'registered').hexdigest()
    import errno
    def no_native_memory(*args, **kwargs):
        raise OSError(errno.ENOMEM, 'native allocation unavailable')
    monkeypatch.setattr(win,'hash_many',no_native_memory)
    assert h._return_D_digest(root,target,10)==hashlib.sha256(b'registered').hexdigest()
    def corrupt(*a,**kw):
        raise SnapshotError('changed')
    monkeypatch.setattr(win,'hash_many',corrupt)
    with pytest.raises(SnapshotError,match='changed'):
        h._return_D_digest(root,target,10)


@pytest.mark.parametrize('before_io',[True,False])
def test_alternative_writer_preserves_ambiguous_partial_and_only_recovers_clear_startup_failure(placed,monkeypatch,before_io):
    from stockagent.data_sync import cold_primary,windows_cold_io as win
    locations,_,rows=placed
    row=rows[0];src=locations.physical(row)
    cold=locations.authority/'.local-state/private-history';target=cold/row['relative']
    monkeypatch.setattr(p,'_NATIVE_IMMUTABLE_ROOTS',{cold})
    monkeypatch.setattr(p,'MIN_NATIVE_IMMUTABLE_HASH_BYTES',1)
    monkeypatch.setattr(cold_primary,'d_primary_incoming_alias',lambda path:path)
    monkeypatch.setattr(cold_primary,'d_primary_read_alias',lambda path,**kw:path)
    real=p._install_immutable_object;events=[]
    def install(c,s,d,**kw):
        if kw.get('retain_source'):
            if before_io:
                raise win.NativeWriterNotStarted('isolated native startup')
            path=cold/'.local-state/incoming'/('object-'+'a'*32+'.partial')
            path.parent.mkdir(parents=True,exist_ok=True);path.touch();kw['on_incoming'](path)
            raise SnapshotError('ambiguous submitted transfer')
        return real(c,s,d,**kw)
    monkeypatch.setattr(p,'_install_immutable_object',install)
    monkeypatch.setattr(win,'hash_many',lambda paths,**kw:{p:hashlib.sha256(p.read_bytes()).hexdigest() for p in paths})
    if before_io:
        result=h.return_one(locations,row,locations.state/'returns',progress=events.append)
        assert result['independent_D_readback'] and not src.exists() and target.is_file()
        assert any(event.get('native_unavailable') for event in events)
    else:
        with pytest.raises(SnapshotError,match='ambiguous'):
            h.return_one(locations,row,locations.state/'returns',progress=events.append)
        assert src.is_file() and not target.exists()
        assert not any(event.get('native_unavailable') for event in events)


def test_unlink_crash_preserves_original_allocation_and_revalidates_D(placed, monkeypatch):
    locations, _, rows = placed
    row = rows[0]
    source = locations.physical(row)
    expected = source.stat().st_blocks*512
    sync = h._fsync_directory
    def interrupted(path):
        if path == source.parent and not source.exists():
            raise OSError('interrupted after E unlink')
        sync(path)

    monkeypatch.setattr(h, '_fsync_directory', interrupted)
    events = []
    with pytest.raises(OSError, match='after E unlink'):
        h.return_one(locations, row, locations.state/'returns', progress=events.append,
                     process_check=lambda *_a, **_kw: [])
    assert not source.exists()
    assert [event['stage'] for event in events if event['stage'] != 'copying_D'] == ['verifying_D', 'retiring_E']
    monkeypatch.setattr(h, '_fsync_directory', sync)
    done = h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_kw: [])
    assert done['state'] == 'completed' and done['reclaimed_E_allocated_bytes'] == expected


def test_ready_E_volume_finishes_an_admitted_return_before_stopping(placed, monkeypatch):
    from contextlib import nullcontext
    from stockagent.data_sync import cold_primary

    locations, _, rows = placed
    (locations.workspace/'migration/source-local-exact-repack').mkdir(parents=True)
    request = {'available_bytes': 200, 'requested_at_epoch': int(time.time())}
    policy = {'workspace_root': str(locations.workspace), 'cold_root': str(locations.authority),
              'state_root': str(locations.state), 'reserve_bytes': 64, 'workspace_headroom': request,
              'warm_private_datasets': ['warm']}
    monkeypatch.setattr(placement, 'load_policy', lambda: policy)
    monkeypatch.setattr(h.workspace_volume, 'configuration', lambda: {'minimum_free_bytes':64})
    monkeypatch.setattr(h.workspace_volume, 'check', lambda **kw: None)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda path: None)
    locks = p._try_publication_lock
    monkeypatch.setattr(p, '_try_publication_lock', lambda path, **kw:
        nullcontext() if path.is_relative_to('/var/lib/stockagent') else locks(path, **kw))
    original = h.return_one
    with pytest.raises(h.ArchiveReaderBusy):
        original(locations, rows[0], locations.state/'returns', process_check=lambda *a, **kw: ['reader'])
    assert all(locations.physical(row).exists() for row in rows)
    monkeypatch.setattr(h, 'return_one', lambda *a, **kw: original(*a, **kw, process_check=lambda *a, **kw: []))
    value = h.run_if_needed(apply=True)
    assert value['state'] == 'headroom_ready' and value['pending_returns'] == 0
    assert value['completed_objects'] == 1
    assert all(locations.physical(row).exists() for row in rows[1:])


def test_joint_shortage_yields_D_owners_once_E_is_above_normal_floor(placed, monkeypatch):
    from types import SimpleNamespace

    locations, _, rows = placed
    policy = {'workspace_root': str(locations.workspace),'cold_root': str(locations.authority),
              'state_root': str(locations.state),'reserve_bytes':64,'warm_private_datasets':['warm'],
              'workspace_headroom':{'available_bytes':512,'requested_at_epoch':int(time.time())}}
    monkeypatch.setattr(placement, 'load_policy', lambda: policy)
    monkeypatch.setattr(h.workspace_volume, 'configuration', lambda: {'minimum_free_bytes':64})
    monkeypatch.setattr(h.shutil, 'disk_usage', lambda path: SimpleNamespace(free=200))
    result = h.run_if_needed(apply=True)
    assert result['error_type'] == 'D_capacity' and result['completed_objects'] == 0
    assert all(locations.physical(row).exists() for row in rows)


def test_unverified_installed_D_transaction_finishes_during_joint_shortage(placed, monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from stockagent.data_sync import cold_primary

    locations, _, rows = placed
    row = rows[0]
    (locations.workspace/'migration/source-local-exact-repack').mkdir(parents=True)
    source = locations.physical(row)
    target = locations.authority/'.local-state/private-history'/row['relative']
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(source.read_bytes())
    plan = {'contract': h.CONTRACT+'.plan', 'object': h._descriptor(row)}
    transaction = locations.state/'returns'/h._identity(plan)
    transaction.mkdir(parents=True)
    h.atomic_write_json(transaction/'plan.json', plan)
    policy = {'workspace_root': str(locations.workspace), 'cold_root': str(locations.authority),
              'state_root': str(locations.state), 'reserve_bytes': 64, 'warm_private_datasets': ['warm'],
              'workspace_headroom': {'available_bytes': 512, 'requested_at_epoch': int(time.time())}}
    monkeypatch.setattr(placement, 'load_policy', lambda: policy)
    monkeypatch.setattr(h.workspace_volume, 'configuration', lambda: {'minimum_free_bytes':64})
    monkeypatch.setattr(h.workspace_volume, 'check', lambda **kw: None)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda path: None)
    monkeypatch.setattr(h.shutil, 'disk_usage', lambda path: SimpleNamespace(free=200))
    locks, return_one = p._try_publication_lock, h.return_one
    monkeypatch.setattr(p, '_try_publication_lock', lambda path, **kw:
        nullcontext() if path.is_relative_to('/var/lib/stockagent') else locks(path, **kw))
    monkeypatch.setattr(h, 'return_one', lambda *a, **kw: return_one(*a, **kw, process_check=lambda *a, **kw: []))
    result = h.run_if_needed(apply=True)
    assert result['completed_objects'] == 1 and result['pending_returns'] == 0
    assert not source.exists()
    assert placement.regular_document(transaction/'journal.json')['independent_D_readback'] is True


def test_interrupted_native_incoming_is_reconciled_without_deleting_original(placed, monkeypatch):
    locations, release, rows = placed
    row = rows[0]
    real = p._install_immutable_object
    incoming = locations.authority/'.local-state/private-history/.local-state/incoming'/('object-'+'b'*32+'.partial')
    def interrupted(cold, source, target, **options):
        incoming.parent.mkdir(parents=True, exist_ok=True)
        incoming.touch()
        options['on_incoming'](incoming)
        incoming.write_bytes(b'bad')
        raise OSError('interrupted native copy')
    monkeypatch.setattr(p, '_install_immutable_object', interrupted)
    with pytest.raises(OSError, match='interrupted native copy'):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    assert locations.physical(row).exists() and incoming.exists()
    monkeypatch.setattr(p, '_install_immutable_object', real)
    done = h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    assert done['state'] == 'completed' and not incoming.exists()


def test_changed_E_generation_is_retained(placed):
    locations, release, rows = placed
    row = rows[0]
    locations.physical(row).write_bytes(b'changed')
    with pytest.raises(SnapshotError, match='generation changed'):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    assert locations.get('private', row['relative'])['state'] == 'E_authoritative'


def test_return_proof_keeps_original_D_generation_journals_usable(placed, monkeypatch, tmp_path):
    from stockagent.data_sync import stream_repack
    locations, release, rows = placed
    row = rows[0]
    policy = tmp_path/'enabled.json'; policy.write_text('{}')
    monkeypatch.setattr(placement, 'POLICY', policy)
    monkeypatch.setattr(placement, 'AUTHORITY', locations.authority)
    monkeypatch.setattr(placement, 'enrolled_locations', lambda _cold:locations)
    target = locations.authority/'.local-state/private-history'/row['relative']
    old = json.loads(row['D_signature'])
    expected = [old[0],old[1],old[5],old[2],old[3],old[4],old[6]]
    h.return_one(locations,row,locations.state/'returns',process_check=lambda *_a,**_k:[])
    assert stream_repack._signature_matches(target,expected)
    target.write_bytes(b'changed D')
    assert not stream_repack._signature_matches(target,expected)


def test_returned_object_can_fund_D_only_after_independent_completed_return(placed, monkeypatch):
    from stockagent.data_sync import archive_capacity_recovery as capacity, stream_repack

    locations, _, rows = placed
    monkeypatch.setattr(capacity.tiers, 'AUTHORITY', locations.authority)
    row = rows[0]
    candidate = {'path':capacity.tiers.PRIVATE_PREFIX + row['relative'], 'bytes':row['bytes'], 'state':'ready'}
    assert capacity.is_registered(candidate, locations)
    source = locations.physical(row)
    proof = h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k:[])
    assert not capacity.is_registered(candidate, locations)
    source.write_bytes(b'unresolved')
    assert capacity.is_registered(candidate, locations)
    source.unlink()
    receipt = locations.state/'returns'/proof['plan_sha256']/'journal.json'
    for invalid in ({'state':'E_unlink_pending'}, {'independent_D_readback':False},
                    {'bytes':row['bytes']+1}, {'plan_sha256':'0'*64}):
        receipt.write_text(json.dumps({**proof, **invalid}))
        assert capacity.is_registered(candidate, locations)
    proof['D_signature'][0] += 1
    receipt.write_text(json.dumps(proof))
    assert capacity.is_registered(candidate, locations)
    monkeypatch.setattr(stream_repack, '_trusted_device_renumbering', lambda *_:True)
    assert not capacity.is_registered(candidate, locations)
    proof['D_signature'][1] += 1
    receipt.write_text(json.dumps(proof))
    assert capacity.is_registered(candidate, locations)


def test_reencoded_return_requires_fresh_full_sha_and_keeps_original_install_proof(placed,monkeypatch,tmp_path):
    from stockagent.data_sync import archive_capacity_recovery as capacity, stream_repack
    locations, _, rows = placed
    row = rows[0]
    policy = tmp_path/'policy.json'
    policy.write_text('{}')
    monkeypatch.setattr(placement,'POLICY',policy)
    monkeypatch.setattr(placement,'AUTHORITY',locations.authority)
    monkeypatch.setattr(placement,'enrolled_locations',lambda _:locations)
    monkeypatch.setattr(capacity.tiers,'AUTHORITY',locations.authority)
    proof = h.return_one(locations,row,locations.state/'returns',process_check=lambda *_a,**_k:[])
    journal = locations.state/'returns'/proof['plan_sha256']/'journal.json'
    before = journal.read_bytes()
    name = capacity.tiers.PRIVATE_PREFIX+row['relative']
    path = locations.authority/name
    old = json.loads(row['D_signature'])
    expected = [old[0],old[1],old[5],old[2],old[3],old[4],old[6]]
    candidate = dict(zip(('device','inode','bytes','mtime','mode'),capacity.generation(path.lstat())),
                     path=name, state='ready')
    time.sleep(.003)
    path.chmod(path.stat().st_mode)
    assert not stream_repack._signature_matches(path,expected)
    assert capacity.is_registered(candidate,locations)
    assert not capacity.is_registered(dict(candidate,state='intent'),locations)
    verified = dict(native_full_sha_verified=True,sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    with pytest.raises(SnapshotError):
        capacity.bind_verified_return_encoding(locations,candidate,dict(verified,sha256='0'*64),placement.signature(path))
    with pytest.raises(SnapshotError):
        capacity.bind_verified_return_encoding(locations,candidate,verified,proof['D_signature'])
    capacity.bind_verified_return_encoding(locations,candidate,verified,placement.signature(path))
    assert stream_repack._signature_matches(path,expected)
    assert not capacity.is_registered(candidate,locations)
    assert before==journal.read_bytes()
    time.sleep(.003)
    path.chmod(path.stat().st_mode)
    assert not stream_repack._signature_matches(path,expected)


def test_crash_after_routing_commit_resumes_exact_unlink(placed, monkeypatch):
    locations, release, rows = placed
    row = rows[0]
    original = locations.mark_retired
    def interrupted(record, identity):
        original(record, identity)
        raise InterruptedError('after location commit')
    monkeypatch.setattr(locations, 'mark_retired', interrupted)
    with pytest.raises(InterruptedError):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    assert locations.physical(row).is_file()
    assert locations.get('private', row['relative'])['state'] == 'E_retired'
    monkeypatch.setattr(locations, 'mark_retired', original)
    result = h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    assert result['state'] == 'completed'


def test_different_retirement_transaction_and_missing_E_are_rejected(placed):
    locations, release, rows = placed
    row = rows[0]
    locations.mark_retired(row, 'a'*64)
    with pytest.raises(SnapshotError, match='different transaction'):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])
    row = rows[1]
    locations.physical(row).unlink()
    with pytest.raises(FileNotFoundError):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])


@pytest.mark.parametrize('published',[False,True])
def test_SDK_D_work_reservation_releases_only_after_its_own_publication(tmp_path,monkeypatch,published):
    source=tmp_path/'migration/offline-replay-pairs-v1'/h.SDK/'status.json'
    source.parent.mkdir(parents=True)
    source.write_text(json.dumps({'contract':'stockagent.offline_replay_pair_migration.v1',
        'dataset':h.SDK,'state':'running','source_identity':'a'*64,'logical_bytes':1000,'files':99,
        'D_archive_committed':published,'capacity_deferred':{'reserved_and_requested_growth_bytes':123}}))
    monkeypatch.setattr(placement,'STATE',tmp_path/'placement')
    result=h.sdk_requirement(tmp_path,4096)
    assert result['sdk_D_install_bytes']==(0 if published else 1000+100*1024+1024**3)
    assert result['required_available_bytes']==4096+123+h.SLACK_BYTES


@pytest.mark.parametrize('terminal', ['completed', 'C_retired'])
def test_finished_sdk_does_not_trigger_extra_returns(tmp_path, terminal):
    folder = tmp_path/'migration/offline-replay-pairs-v1'/h.SDK
    folder.mkdir(parents=True)
    value = {'contract': 'stockagent.offline_replay_pair_migration.v1', 'dataset': h.SDK,
             'state': terminal, 'C_payload_retired': terminal == 'C_retired'}
    (folder/'status.json').write_text(json.dumps(value))
    assert h.sdk_requirement(tmp_path, 64*1024**3) is None


def test_unknown_or_mutable_E_paths_cannot_enter_return_transaction(placed):
    locations, release, rows = placed
    row = {**rows[0], 'physical_relative': 'downloads/not-an-archive'}
    with pytest.raises(SnapshotError, match='registered E object'):
        h.return_one(locations, row, locations.state/'returns', process_check=lambda *_a, **_k: [])


def test_headroom_progress_is_visible_without_old_placement_status_or_private_paths(tmp_path):
    from stockagent.data_sync import storage_progress as ops
    value = {'contract': h.CONTRACT, 'state': 'returning', 'observed_at_epoch': 1794900000,
             'sdk_source_identity': 'e'*64, 'streaming_bytes': 1024, 'completed_bytes': 1000,
             'total_bytes': 4096, 'completed_objects': 2, 'available_bytes': 70*1024**3,
             'required_available_bytes': 90*1024**3, 'reclaimed_E_allocated_bytes': 2048,
             'reason': '/private/original/path'}
    (tmp_path/'headroom.json').write_text(json.dumps(value))
    row, = ops.packed_archive_placement_tasks(tmp_path)
    assert row['kind'] == 'archive_workspace_headroom' and row['state'] == 'running'
    assert row['completed_bytes'] == 1024 and row['total_bytes'] == 4096
    row['checked_at_utc'] = ops.iso(1794900000)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(1794900000), 'tasks': [row]}, now=1794900000)
    assert public['tasks'][0]['metrics']['archive_E_reclaimed_bytes'] == 2048
    assert '/private/' not in json.dumps(public)
    value.update(state='waiting', reason='publication owner busy: /private/owner.lock')
    (tmp_path/'headroom.json').write_text(json.dumps(value))
    row, = ops.packed_archive_placement_tasks(tmp_path)
    assert row['reason'] == 'archive_return_owner' and not row['complete_evidence']
    value['reason']='No verified local WSL interop bridge; native file I/O not started'
    (tmp_path/'headroom.json').write_text(json.dumps(value))
    row, = ops.packed_archive_placement_tasks(tmp_path)
    assert row['reason']=='offline_replay_native_bridge'
    row['checked_at_utc']=ops.iso(1794900000)
    public=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(1794900000),'tasks':[row]},now=1794900000)
    assert public['tasks'][0]['reason_code']=='offline_replay_native_bridge'


@pytest.mark.parametrize('state,error,age,expected', [
    ('returning',None,0,True), ('waiting','PackedPublicationBusy',0,True),
    ('waiting','SnapshotError',0,False), ('headroom_ready',None,0,False),
    ('returning',None,181,False), ('returning',None,-6,False),
])
def test_only_fresh_qualified_headroom_work_yields_GC(tmp_path, state, error, age, expected):
    control = tmp_path/'state'; control.mkdir()
    folder = tmp_path/'workspace/migration/offline-replay-pairs-v1'/h.SDK; folder.mkdir(parents=True)
    implementation = [Path(h.__file__), Path(h.__file__).resolve().parents[2]/'scripts/run_packed_object_placement.py']
    enable = {'contract': h.CONTRACT+'.enable', 'sdk_source_identity': 'a'*64,
              'implementation_sha256':{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in implementation}}
    (control/'sdk-headroom-enable.json').write_text(json.dumps(enable))
    (control/'headroom.json').write_text(json.dumps({'contract':h.CONTRACT,'state':state,
        'observed_at_epoch':1000-age, 'sdk_source_identity':'a'*64, 'error_type':error,
        'available_bytes':100,'required_available_bytes':200}))
    (folder/'status.json').write_text(json.dumps({'contract':'stockagent.offline_replay_pair_migration.v1',
        'dataset':h.SDK,'state':'waiting_retry','source_identity':'a'*64}))
    assert h.priority_pending(tmp_path/'workspace',state=control,now=1000) is expected
    enable['sdk_source_identity'] = 'b'*64
    (control/'sdk-headroom-enable.json').write_text(json.dumps(enable))
    assert not h.priority_pending(tmp_path/'workspace',state=control,now=1000)


def test_scheduled_acquisition_reserve_is_idempotent_and_restores_exact_original(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity
    policy = tmp_path/'acquisition.json'
    original = '{"schema_version":1,"contract":"acquisition_verification_headroom_v1","minimum_free_bytes":123}\n'
    policy.write_text(original)
    monkeypatch.setattr(cache_capacity, 'ACQUISITION_POLICY_PATH', policy)
    state = tmp_path/'state'; state.mkdir()
    h.manage_acquisition_reserve(state, 456)
    assert cache_capacity.load_acquisition_verification_reserve(policy) == 456
    h.manage_acquisition_reserve(state, 456)
    assert h.manage_acquisition_reserve(state, None)['state'] == 'restored'
    assert policy.read_text() == original


def test_reserve_keeps_higher_existing_setting_and_rejects_external_edit(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity
    policy = tmp_path/'acquisition.json'
    policy.write_text(json.dumps({'schema_version':1,'contract':'acquisition_verification_headroom_v1','minimum_free_bytes':500}))
    monkeypatch.setattr(cache_capacity, 'ACQUISITION_POLICY_PATH', policy)
    state = tmp_path/'state'; state.mkdir()
    h.manage_acquisition_reserve(state, 200)
    assert cache_capacity.load_acquisition_verification_reserve(policy) == 500
    policy.write_text(json.dumps({'schema_version':1,'contract':'acquisition_verification_headroom_v1','minimum_free_bytes':999}))
    with pytest.raises(SnapshotError, match='outside its SDK transaction'):
        h.manage_acquisition_reserve(state, None)
    assert cache_capacity.load_acquisition_verification_reserve(policy) == 999


def test_reserve_recovers_both_sides_of_policy_replacement(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity
    from downloader import artifact_io
    policy = tmp_path/'acquisition.json'
    original = json.dumps({'schema_version':1,'contract':'acquisition_verification_headroom_v1','minimum_free_bytes':100})
    policy.write_text(original)
    monkeypatch.setattr(cache_capacity, 'ACQUISITION_POLICY_PATH', policy)
    state = tmp_path/'state'; state.mkdir()
    real = artifact_io.atomic_write_bytes
    def interrupted(*args, **kwargs):
        raise OSError('before replacement')
    monkeypatch.setattr(artifact_io, 'atomic_write_bytes', interrupted)
    with pytest.raises(OSError):
        h.manage_acquisition_reserve(state, 300)
    assert policy.read_text() == original
    monkeypatch.setattr(artifact_io, 'atomic_write_bytes', real)
    h.manage_acquisition_reserve(state, 300)
    def after(*args, **kwargs):
        real(*args, **kwargs)
        raise OSError('after replacement')
    monkeypatch.setattr(artifact_io, 'atomic_write_bytes', after)
    with pytest.raises(OSError):
        h.manage_acquisition_reserve(state, None)
    assert policy.read_text() == original
    monkeypatch.setattr(artifact_io, 'atomic_write_bytes', real)
    assert h.manage_acquisition_reserve(state, None)['state'] == 'restored'
