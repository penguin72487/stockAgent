"""Exercise private history handoff on temporary synthetic owners only."""
from datetime import datetime, timezone
import json
from types import SimpleNamespace

import pytest

from scripts import run_source_local_repack_queue as repack
from scripts import run_source_local_retirement_queue as queue
from stockagent.data_sync import dataset_migration as migration, packed_snapshots as packs
from stockagent.data_sync import retirement_turn as slot


def write(path, data):
    path.write_text(json.dumps(data))


def at(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat()


@pytest.fixture
def world(tmp_path, monkeypatch):
    cold, root, versions = tmp_path/'D', tmp_path/'scheduler', tmp_path/'versions'
    root.mkdir()
    private = cold/'.local-state/private-history/.local-state/locks/publish-retention-global.lock'
    private.parent.mkdir(parents=True)
    private.touch()
    op = versions/'operations/fixed'
    (op/'publication').mkdir(parents=True)
    base = dict(contract=migration.CONTRACT, plan_sha256='1'*64)
    name = 'finmind-free'
    now = queue.time.time()
    attempt = 'a'*32
    write(versions/'current.json', dict(base, operation_directory=str(op)))
    owner = dict(migration.migration_process_identity(), active_dataset=name, active_attempt_id=attempt)
    row = dict(state='processing', domain='host_private', attempt_id=attempt)
    progress = dict(base, runtime_owner=owner, datasets={name:row})
    pulse = dict(dataset=name, stage='waiting_D_publication_turn', acceptance=False,
                 observed_at_utc=at(now), attempt_id=attempt)
    checkpoint = dict(completed_bytes=9320767488, total_bytes=9320767488, last_observed_at_utc=at(now-3))
    phases = dict(contract='stockagent.catalog_publication_phases.v1', attempt_id=attempt,
                  phase='waiting_D_publication_turn', dataset=name, observed_at_utc=at(now-2),
                  phases={'saving_cached_source_census':checkpoint})
    def save():
        write(op/'progress.json', progress)
        write(op/'publication'/(name+'.json'), pulse)
        write(op/'publication'/(name+'.phases.json'), phases)
    save()
    handoff = queue._HistoryTurn(cold, versions)
    events = []
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    monkeypatch.setattr(queue, '_priority_handoff_pending', lambda _: False)
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda _: SimpleNamespace(free=61707014144))
    def run(work):
        return queue.run_pressure_turn(root, cold, tmp_path, run=work, busy=lambda: False, other_busy=lambda: False,
                                       observe=events.append, history_turn=handoff)
    return SimpleNamespace(**locals())


def blocked(root):
    with pytest.raises(packs.PackedPublicationBusy), slot.turn(root, retirement=False):
        raise AssertionError('unexpected early admission')


def test_heartbeat_yields_while_same_private_child_keeps_queue(world, monkeypatch):
    w = world
    active = []
    item = dict(dataset='local-openbb', mode='history', old_manifest_sha256='b'*64, private=True,
                logical_bytes=110246496391)
    monkeypatch.setattr(repack, 'discover_pending_retirements', lambda _: [dict(item)])
    for key in ('discover_latest_retirements', 'discover_latest_shared_objects',
                'discover_semantic_retirements', 'discover_prepared_history_retirements'):
        monkeypatch.setattr(repack, key, lambda _: [])
    monkeypatch.setattr(repack, 'history_anchor_missing', lambda *_: True)
    def compare(command, *, on_heartbeat, timeout):
        active.append(command)
        assert {'--history','--private-source'} <= set(command) and timeout == repack.RETIRE_CHILD_TIMEOUT_SECONDS
        blocked(w.root)
        with packs._try_publication_lock(w.private):
            on_heartbeat()
            blocked(w.root)
        assert w.events == ['retiring']
        on_heartbeat()
        assert w.handoff.released and w.events == ['retiring', 'released']
        with slot.wait_for_writer(w.root, waiting=lambda: pytest.fail('writer blocked'), timeout_seconds=0):
            with packs._source_publication_boundary(w.private,w.private.parent/'publish-finmind-free.lock',
                    nonblocking=True, waiting=None):
                assert not repack.run_one_retirement(w.root)
                assert not queue.run_one_retirement(w.root)
                on_heartbeat()
                assert len(active) == 1
                with pytest.raises(packs.PackedPublicationBusy), packs._try_publication_lock(w.private):
                    raise AssertionError('conflicting finalization')
        with packs._try_publication_lock(w.private):
            assert w.events.count('released') == 1
        return SimpleNamespace(returncode=0, stderr='', stdout=json.dumps({
            'dataset':'local-openbb', 'state':'retained_unique_history', 'object_bytes':0}))
    monkeypatch.setattr(repack,'run_observed',compare)
    def batch(root, publication_busy):
        return queue.run_batch(root,
            run=lambda p: repack.run_one_retirement(p,private_history_heartbeat=w.handoff.heartbeat),
            priority_pending=lambda _: w.handoff.released, publication_busy=publication_busy)
    assert w.run(batch) == 1
    assert len(active) == 1 and w.events == ['retiring','released']
    status = json.loads((w.root/'retirement-queue-status.json').read_text())
    row, = status['entries']
    assert row['state'] == 'completed' and row['deleted_bytes'] == 0
    assert w.handoff.offer is None
    assert not any(w.root.glob('**/*journal*'))


@pytest.mark.parametrize('case', [
    'stale', 'future', 'ongoing', 'missing', 'phase_attempt', 'pulse_attempt', 'acceptance',
    'phase_dataset', 'publication_dataset', 'alien', 'start_ticks', 'unavailable', 'wrong_owner',
    'invalid_size', 'under_reserve', 'missing_boundary', 'redirected_boundary', 'truncated',
    'no_progress', 'unrelated_clock', 'public', 'checkpoint_contract', 'retry', 'invalid_id',
    'redirected_parent', 'multiple_names', 'not_private', 'other_phase'])
def test_ineligible_writer_or_unsafe_boundary_keeps_both_locks(case, world, monkeypatch):
    w = world
    if case == 'stale': w.pulse.update(observed_at_utc=at(w.now-16))
    if case == 'future': w.pulse.update(observed_at_utc=at(w.now+8))
    if case == 'ongoing': w.pulse.update(stage='censusing_source')
    if case == 'phase_attempt': w.phases.update(attempt_id='z'*32)
    if case == 'pulse_attempt': w.pulse.update(attempt_id='3'*32)
    if case == 'acceptance': w.pulse.update(acceptance=True)
    if case == 'phase_dataset': w.phases.update(dataset='other')
    if case == 'publication_dataset': w.pulse.update(dataset='other')
    if case == 'alien': w.progress.update(plan_sha256='5'*64)
    if case == 'start_ticks': w.owner.update(start_ticks=1)
    if case == 'unavailable': w.owner.update(pid=99999999)
    if case == 'wrong_owner': w.owner.update(active_dataset='wrong')
    if case == 'invalid_size': w.pulse.update(batch_D_encoded_bytes=True)
    if case == 'under_reserve': w.pulse.update(batch_D_encoded_bytes=32*1024**3)
    if case == 'missing_boundary': w.private.rename(w.private.with_name('different'))
    if case == 'redirected_boundary':
        tmp = w.private.with_name('different')
        w.private.rename(tmp)
        w.private.symlink_to(tmp)
    if case == 'truncated': w.checkpoint.update(completed_bytes=9320767487)
    if case == 'no_progress': w.checkpoint.update(completed_bytes=0, total_bytes=0)
    if case == 'unrelated_clock': w.checkpoint.update(last_observed_at_utc=at(w.now+1))
    if case == 'public': w.row.update(domain='shared')
    if case == 'checkpoint_contract': w.phases.update(contract='other')
    if case == 'retry': w.row.update(state='waiting_retry')
    if case == 'invalid_id':
        w.owner.update(active_attempt_id='wrong')
        for document in (w.row, w.pulse, w.phases):
            document.update(attempt_id='wrong')
    if case == 'redirected_parent':
        other = w.private.parent.with_name('different')
        w.private.parent.rename(other)
        w.private.parent.symlink_to(other, target_is_directory=True)
    if case == 'multiple_names': w.private.with_name('different').hardlink_to(w.private)
    if case == 'not_private': w.row.update(domain='public')
    if case == 'other_phase': w.phases.update(phase='saving_cached_source_census')
    w.save()
    if case == 'missing':
        marker = w.op/'publication/finmind-free.phases.json'
        marker.rename(marker.with_name('older'))
    def test(root, publication_busy):
        w.handoff.heartbeat()
        blocked(root)
        assert not w.handoff.released
        return 1
    assert w.run(test) == 1 and w.events == ['retiring','released']
    with slot.turn(w.root, retirement=False):
        pass


@pytest.mark.parametrize('mode,private', [('direct',True),('direct',False),('history',False)])
def test_other_schedules_remain_unchanged(world, mode, private, monkeypatch):
    w = world
    row = dict(dataset='fixture', private=private, mode=mode, logical_bytes=4, old_manifest_sha256='2'*64)
    monkeypatch.setattr(repack, 'discover_pending_retirements', lambda _: [dict(row)])
    for key in ('discover_latest_retirements', 'discover_latest_shared_objects',
                'discover_semantic_retirements', 'discover_prepared_history_retirements'):
        monkeypatch.setattr(repack, key, lambda _: [])
    def child(command, *, on_heartbeat, timeout):
        on_heartbeat()
        blocked(w.root)
        return SimpleNamespace(returncode=1,stderr='retirement owner busy: publication')
    monkeypatch.setattr(repack,'run_observed',child)
    def test(root,publication_busy):
        return repack.run_one_retirement(root, private_history_heartbeat=w.handoff.heartbeat)
    assert w.run(test) and not w.handoff.released
    result = json.loads((w.root/'retirement-queue-status.json').read_text())
    assert result['last_attempt']['reason'] == 'd_e_owner_busy'


def test_cancellation_releases_scoped_offer(world):
    w = world
    def fail(root,publication_busy):
        raise RuntimeError('work cancelled')
    with pytest.raises(RuntimeError, match='work cancelled'):
        w.run(fail)
    assert w.handoff.offer is None
    w.handoff.heartbeat()
    assert not w.handoff.released
    with slot.turn(w.root,retirement=False):
        pass


@pytest.mark.parametrize('name', [
    'reading_cached_source_census', 'sealing_source_census_checkpoint', 'reading_source_census_checkpoint'])
def test_existing_census_and_scheduled_child_deadline(world, name, monkeypatch):
    w = world
    w.phases.update(phases={name:w.checkpoint})
    w.save()
    timeouts, beats = [], []
    class Child:
        returncode = 0

        def __init__(self, cmd, **kw):
            assert cmd == ['synthetic-history']

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def communicate(self, *, timeout):
            timeouts.append(timeout)
            if len(timeouts) == 1:
                blocked(w.root)
                raise repack.subprocess.TimeoutExpired('synthetic-history', timeout)
            with slot.wait_for_writer(w.root, waiting=lambda: pytest.fail('slot still held'), timeout_seconds=0):
                beats.append('writer')
            return 'same-comparison',''

    monkeypatch.setattr(repack.subprocess, 'Popen', Child)
    def execute(root,publication_busy):
        return repack.run_observed(['synthetic-history'],on_heartbeat=w.handoff.heartbeat,
                                   timeout=repack.RETIRE_CHILD_TIMEOUT_SECONDS)
    assert w.run(execute).stdout == 'same-comparison'
    assert timeouts == [30,30] and beats == ['writer']
    assert w.events == ['retiring','released']


def test_no_reservation_does_not_touch_publication_lock(world, monkeypatch):
    w = world
    monkeypatch.setattr(queue, '_ready_native_D_turn', lambda *_a, **_kw: pytest.fail('unarmed'))
    w.handoff.heartbeat()
    assert not w.handoff.released
