import fcntl
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import run_source_local_retirement_queue as queue
from scripts import run_source_local_repack_queue as repack_queue
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync import retirement_turn, packed_snapshots

run_batch = queue.run_batch


def test_D_retirement_yields_to_one_live_capacity_recovery_object(tmp_path, monkeypatch):
    from stockagent.data_sync import archive_schedule

    receipt = tmp_path/'capacity.json'
    progress = {'contract': 'stockagent.archive_return_capacity_recovery.v1', 'state': 'waiting_owner',
        'blocker': 'retirement_turn', 'observed_at_epoch': 1000, 'source_objects_deleted': 0,
        'eligible_D_object_bytes': 1024, 'runway_shortfall_bytes': 504}
    receipt.write_text(json.dumps(progress))
    original = archive_schedule.capacity_recovery_waiting_for_retirement
    assert original(1000, path=receipt)
    assert not original(1016, path=receipt)
    monkeypatch.setattr(archive_schedule, 'prepared_install_turn', lambda now: None)
    monkeypatch.setattr(archive_schedule, 'capacity_recovery_waiting_for_retirement',
                        lambda now: original(now, path=receipt))
    root = Path('/srv/stockagent-workspace/migration/source-local-exact-repack')
    assert queue._priority_handoff_pending(root, now=lambda: 1000)
    progress.pop('eligible_D_object_bytes')  # The original capacity owner timed out.
    receipt.write_text(json.dumps(progress))
    assert not original(1000, path=receipt)


def test_native_bybit_turn_is_bounded_and_yields_to_space_recovery(tmp_path, monkeypatch):
    from stockagent.data_sync import dataset_migration as migration

    root = tmp_path/'versions'
    operation = root/'operations/fixed'
    (operation/'preparations').mkdir(parents=True)
    base = {'contract':migration.CONTRACT, 'plan_sha256':'plan'}
    (root/'current.json').write_text(json.dumps({**base, 'operation_directory':str(operation)}))
    (operation/'preparations/local-bybit.json').write_text(json.dumps({'contract':migration.CONTRACT,
        'dataset':'local-bybit', 'control_scope':migration.CONTROL_SCOPE,
        'controls':{'1m/download_summary.json':{}, '1m/symbols.csv':{}}}))
    progress = {**base, 'datasets':{'local-bybit':{'state':'waiting_retry', 'retry_at_unix':1000,
        'error_type':'PackedPublicationBusy', 'error':'publication owner busy: publish-retention-global.lock'}}}
    path = operation/'progress.json'
    path.write_text(json.dumps(progress))
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda _path: SimpleNamespace(free=40*1024**3))
    assert queue._ready_native_D_turn(tmp_path, 1000, root)
    progress['datasets']['local-bybit']['error'] = 'publication owner busy: source-local-retirement-intent.lock'
    path.write_text(json.dumps(progress))
    assert queue._ready_native_D_turn(tmp_path, 1000, root)
    assert not queue._ready_native_D_turn(tmp_path, 1061, root)
    bybit = progress['datasets']['local-bybit']
    progress['datasets']['local-bybit'] = {'state':'processing', 'attempt_id':'current'}
    progress['runtime_owner'] = {**migration.migration_process_identity(), 'active_dataset':'local-bybit',
                                 'active_attempt_id':'current'}
    (operation/'publication').mkdir()
    (operation/'publication/local-bybit.json').write_text(json.dumps({'attempt_id':'current',
        'observed_at_utc':'1970-01-01T00:16:40+00:00', 'stage':'waiting_D_publication_turn'}))
    path.write_text(json.dumps(progress))
    assert queue._ready_native_D_turn(tmp_path, 1000, root)
    assert not queue._ready_native_D_turn(tmp_path, 1016, root)
    previous = operation/'freshness-history/local-bybit'/('b'*64+'.json')
    previous.parent.mkdir(parents=True)
    previous.write_text('{}')
    progress['datasets']['local-bybit']['freshness_refresh'] = {
        'contract':'stockagent.whole_root_refresh.v1', 'previous_receipt':str(previous)}
    path.write_text(json.dumps(progress))
    assert not queue._ready_native_D_turn(tmp_path, 1000, root)
    active_preparation = previous.with_suffix('')/'preparations/local-bybit.json'
    active_preparation.parent.mkdir(parents=True)
    active_preparation.write_bytes((operation/'preparations/local-bybit.json').read_bytes())
    assert queue._ready_native_D_turn(tmp_path, 1000, root)
    progress['datasets']['local-bybit'] = bybit
    progress['datasets']['finmind-free'] = {'state':'preparing_local_controls'}
    path.write_text(json.dumps(progress))
    assert not queue._ready_native_D_turn(tmp_path, 1000, root)
    progress['datasets'].pop('finmind-free')
    path.write_text(json.dumps(progress))
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda _path: SimpleNamespace(free=39*1024**3))
    assert not queue._ready_native_D_turn(tmp_path, 1000, root)
    bybit['pending_D_object_bytes'] = 1024**3
    path.write_text(json.dumps(progress))
    assert queue._ready_native_D_turn(tmp_path, 1000, root)


@pytest.mark.parametrize('dataset', ['finmind-free', 'local-taifex-public-history'])
def test_native_source_turn_uses_only_the_live_waiting_attempt(tmp_path, monkeypatch, dataset):
    from stockagent.data_sync import dataset_migration as migration

    root = tmp_path/'versions'
    operation = root/'operations/fixed'
    (operation/'publication').mkdir(parents=True)
    base = {'contract':migration.CONTRACT, 'plan_sha256':'plan'}
    (root/'current.json').write_text(json.dumps({**base, 'operation_directory':str(operation)}))
    owner = {**migration.migration_process_identity(), 'active_dataset':dataset, 'active_attempt_id':'attempt'}
    phase = {'state':'processing', 'attempt_id':'attempt', 'pending_D_object_bytes':2*1024**3}
    if dataset == 'local-taifex-public-history':
        phase['freshness_refresh'] = {'contract':'stockagent.whole_root_refresh.v1'}
    datasets = {dataset: phase}
    (operation/'progress.json').write_text(json.dumps({**base, 'runtime_owner':owner, 'datasets':datasets}))
    observed = {'attempt_id':'attempt', 'observed_at_utc':'1970-01-01T00:16:40+00:00',
                'stage':'waiting_D_publication_turn'}
    path = operation/'publication'/(dataset+'.json')
    path.write_text(json.dumps(observed))
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda _path: SimpleNamespace(free=35*1024**3))
    assert queue._ready_native_D_turn(tmp_path, 1000, root)
    assert not queue._ready_native_D_turn(tmp_path, 1016, root)
    path.write_text(json.dumps({**observed, 'stage':'censusing_source'}))
    assert not queue._ready_native_D_turn(tmp_path, 1000, root)
    path.write_text(json.dumps(observed))
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda _path: SimpleNamespace(free=33*1024**3))
    assert not queue._ready_native_D_turn(tmp_path, 1000, root)
    phase.pop('pending_D_object_bytes')
    (operation/'progress.json').write_text(json.dumps({**base, 'runtime_owner': owner, 'datasets': datasets}))
    assert queue._ready_native_D_turn(tmp_path, 1000, root)
    path.write_text(json.dumps({**observed, 'batch_D_encoded_bytes': 2 * 1024**3}))
    assert not queue._ready_native_D_turn(tmp_path, 1000, root)
    path.write_text(json.dumps(observed))
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda _path: SimpleNamespace(free=32*1024**3-1))
    assert not queue._ready_native_D_turn(tmp_path, 1000, root)


def test_d_retirement_yields_an_idle_private_slot_only_while_public_is_busy(tmp_path, monkeypatch):
    from stockagent.data_sync import dataset_migration as migration

    name = 'local-tw-minute'
    cold = tmp_path / 'D'
    root = tmp_path / 'versions'
    operation = root / 'operations/fixed'
    (operation / 'publication').mkdir(parents=True)
    shared = {'contract': migration.CONTRACT, 'plan_sha256': 'plan'}
    (root / 'current.json').write_text(json.dumps({**shared, 'operation_directory': str(operation)}))
    owner = {**migration.migration_process_identity(), 'active_dataset': name, 'active_attempt_id': 'current'}
    (operation / 'progress.json').write_text(json.dumps({**shared, 'runtime_owner': owner,
        'datasets': {name: {'state': 'processing', 'domain': 'host_private', 'attempt_id': 'current'}}}))
    (operation / 'publication' / (name + '.json')).write_text(json.dumps({
        'stage': 'waiting_D_publication_turn', 'observed_at_utc': '1970-01-01T00:16:40+00:00',
        'attempt_id': 'current'}))
    free = 2 * retirement_turn.PRESSURE_BYTES
    busy = {cold}
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free))
    monkeypatch.setattr(queue, '_publication_owner_busy', busy.__contains__)
    assert queue._ready_native_D_turn(cold, 1000, root)
    assert not queue._ready_native_D_turn(cold, 1016, root)
    busy.add(cold / '.local-state/private-history')
    assert not queue._ready_native_D_turn(cold, 1000, root)
    busy.clear()
    assert not queue._ready_native_D_turn(cold, 1000, root)
    busy.add(cold)
    free = retirement_turn.PRESSURE_BYTES - 1
    assert not queue._ready_native_D_turn(cold, 1000, root)


@pytest.fixture(autouse=True)
def isolate_ordinary_history_owner(monkeypatch):
    # This file exercises queue scheduling, not the node's live data-root GC.
    # Its entrypoint must not discover the production ordinary-history owner.
    from stockagent.data_sync import ordinary_archive
    monkeypatch.setattr(ordinary_archive, 'step', lambda *_a, **_kw: None)


def test_only_current_E_return_under_joint_pressure_can_yield_for_D(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_archive_headroom as reclaim, packed_object_placement as placement

    GiB = 1024**3
    process = tmp_path/'proc/42'
    process.mkdir(parents=True)
    group = process/'cgroup'
    group.write_text('0::/system.slice/stockagent-packed-object-placement.service\n')
    policy = {'state_root':str(tmp_path),'workspace_root':'E','cold_root':'D','reserve_bytes':64*GiB,
              'workspace_headroom':{'requested_at_epoch':1,'available_bytes':96*GiB}}
    status = tmp_path/'workspace-headroom.json'
    value = {'contract':reclaim.CONTRACT,'state':'returning','observed_at_epoch':1000,'requested_at_epoch':1,
             'required_available_bytes':96*GiB,'active_object_bytes':4*GiB,'active_object_copied_bytes':4*GiB}
    monkeypatch.setattr(queue.time,'time',lambda:1000)
    status.write_text(json.dumps(value))
    monkeypatch.setattr(placement, 'load_policy', lambda: policy)
    free = {'E':64*GiB,'D':56*GiB}
    monkeypatch.setattr(queue.shutil, 'disk_usage', lambda path: SimpleNamespace(free=free[path]))
    assert queue._E_return_can_yield_for_D_space(42, proc=tmp_path/'proc')
    free['D'] = 61*GiB
    assert not queue._E_return_can_yield_for_D_space(42, proc=tmp_path/'proc')
    free['D'] = 56*GiB
    policy['cold_residency'] = 'D'
    free['E'] = 128*GiB
    status.write_text(json.dumps({**value,'cold_residency':'D','remaining_archive_bytes':40*GiB}))
    assert queue._E_return_can_yield_for_D_space(42, proc=tmp_path/'proc')
    status.write_text(json.dumps({**value,'cold_residency':'D','remaining_archive_bytes':20*GiB}))
    assert not queue._E_return_can_yield_for_D_space(42, proc=tmp_path/'proc')
    group.write_text('0::/system.slice/stockagent-backup-stream.service\n')
    assert not queue._E_return_can_yield_for_D_space(42, proc=tmp_path/'proc')


def test_pressure_turn_waits_for_existing_writer_and_excludes_new_install(tmp_path, monkeypatch):
    root = tmp_path/'migration/source-local-exact-repack'
    root.mkdir(parents=True)
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    checks, sleeps, calls = [], [], []
    def busy():
        checks.append(True)
        return len(checks) <= 2
    def do_run(path, publication_busy):
        calls.append(path)
        with pytest.raises(packed_snapshots.PackedPublicationBusy):
            with retirement_turn.turn(root, retirement=False):
                pass
        return 4
    assert queue.run_pressure_turn(root, tmp_path/'cold', tmp_path, free_bytes=20,
            run=do_run, busy=busy, other_busy=lambda: False, sleep=sleeps.append, monotonic=lambda: 0) == 4
    assert sleeps == [1, 1] and calls == [root]
    with retirement_turn.turn(root, retirement=False):
        pass


def test_pressure_turn_has_bounded_wait_and_releases_lock(tmp_path, monkeypatch):
    root = tmp_path/'owner'; root.mkdir()
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    times = iter([0, 0, 1, 2])
    assert queue.run_pressure_turn(root, tmp_path/'cold', tmp_path, free_bytes=20, wait_seconds=2,
        busy=lambda: True, other_busy=lambda: False, monotonic=lambda: next(times), sleep=lambda _: None,
        run=lambda *_a, **_k: pytest.fail('busy writer must finish first')) == 0
    with retirement_turn.turn(root, retirement=False):
        pass


@pytest.mark.parametrize('public_initially_busy', [False, True])
def test_pressure_turn_runs_public_retirement_during_private_install(tmp_path, monkeypatch, public_initially_busy):
    import fcntl

    root = tmp_path/'queue'
    root.mkdir()
    cold = tmp_path/'cold'
    public = cold/'.local-state/locks/publish-retention-global.lock'
    private = cold/'.local-state/private-history/.local-state/locks/publish-retention-global.lock'
    for lock in (public, private):
        lock.parent.mkdir(parents=True, exist_ok=True)
        lock.touch()
    status = {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
              'observed_at_epoch': queue.time.time(),
              'entries': [{'private': True, 'mode': 'history', 'state': 'waiting'},
                          {'mode': 'history', 'state': 'waiting'}]}
    (root/'retirement-queue-status.json').write_text(json.dumps(status))
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())

    def run(path, publication_busy):
        assert path == root and not publication_busy()
        assert queue._publication_owner_busy(private.parents[2])
        with retirement_turn.reservation(root), packed_snapshots._try_publication_lock(public):
            return 1

    with private.open('r+') as writer, public.open('r+') as public_reader, retirement_turn.turn(root, retirement=False):
        fcntl.flock(writer, fcntl.LOCK_SH | fcntl.LOCK_NB)
        clock = 0
        if public_initially_busy:
            fcntl.flock(public_reader, fcntl.LOCK_SH | fcntl.LOCK_NB)

        def sleep(seconds):
            nonlocal clock
            assert public_initially_busy and clock < 5
            fcntl.flock(public_reader, fcntl.LOCK_UN)
            clock += seconds

        assert queue.run_pressure_turn(root, cold, tmp_path, free_bytes=1, run=run,
            other_busy=lambda: False, sleep=sleep, monotonic=lambda: clock) == 1
        assert clock == (5 if public_initially_busy else 0)
        status['entries'][1]['mode'] = 'latest'  # Both publication owners are required.
        (root/'retirement-queue-status.json').write_text(json.dumps(status))
        assert queue.run_pressure_turn(root, cold, tmp_path, free_bytes=1, run=run,
            other_busy=lambda: False, wait_seconds=0) == 0


def test_e_only_recovery_never_reserves_retirement_turn(tmp_path, monkeypatch):
    root = tmp_path/'owner'; root.mkdir()
    calls = []
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: {('x', 'a')})
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    def do_run(_root, publication_busy):
        with retirement_turn.turn(root, retirement=False):
            calls.append('install-not-blocked')
        return 1
    assert queue.run_pressure_turn(root, tmp_path/'cold', tmp_path, free_bytes=1, run=do_run) == 1
    assert queue.run_pressure_turn(root, tmp_path/'cold', tmp_path,
        free_bytes=retirement_turn.PRESSURE_BYTES, run=do_run) == 1
    assert calls == ['install-not-blocked', 'install-not-blocked']


def test_common_reader_contention_gets_a_fair_turn_with_abundant_space(tmp_path, monkeypatch):
    import threading
    import time
    root = tmp_path/'owner'; root.mkdir()
    cold = tmp_path/'cold'; cold.mkdir()
    publication = cold/'publish-retention-global.lock'
    publication.touch()
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    monkeypatch.setattr(queue, '_last_publication_contention', lambda _: True)
    monkeypatch.setattr(queue, '_priority_handoff_pending', lambda _: False)
    waiting, finished = threading.Event(), threading.Event()
    results = []
    def busy():
        try:
            with packed_snapshots._try_publication_lock(publication):
                return False
        except packed_snapshots.PackedPublicationBusy:
            return True
    def nap(_seconds):
        waiting.set()
        time.sleep(.01)
    def selected(_root, publication_busy):
        # The original exclusive owner remains necessary for the transaction.
        with packed_snapshots._try_publication_lock(publication):
            with pytest.raises(packed_snapshots.PackedPublicationBusy):
                with retirement_turn.turn(root, retirement=False):
                    pass
            finished.set()
            return 3
    def retire():
        results.append(queue.run_pressure_turn(root, cold, tmp_path,
            free_bytes=retirement_turn.PRESSURE_BYTES*4, run=selected, busy=busy,
            other_busy=lambda: False, sleep=nap, wait_seconds=3))
    with packed_snapshots._try_publication_lock(publication, shared=True):
        worker = threading.Thread(target=retire)
        worker.start()
        assert waiting.wait(2)
        assert not finished.is_set()  # Never interrupt or bypass the admitted reader.
        with pytest.raises(packed_snapshots.PackedPublicationBusy):
            with retirement_turn.turn(root, retirement=False):
                pass
    worker.join(3)
    assert not worker.is_alive() and results == [3] and finished.is_set()
    with retirement_turn.turn(root, retirement=False):
        pass


@pytest.mark.parametrize('free,limit', [(retirement_turn.PRESSURE_BYTES, 45), (1, 180)])
def test_idle_retirement_reservation_releases_before_a_writer_expires(tmp_path, monkeypatch, free, limit):
    root = tmp_path/'owner'; root.mkdir()
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    monkeypatch.setattr(queue, '_last_publication_contention', lambda _: True)
    monkeypatch.setattr(queue, '_priority_handoff_pending', lambda _: False)
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    clock, observations = 0, []
    def sleep(seconds):
        nonlocal clock
        clock += seconds
    assert queue.run_pressure_turn(root, tmp_path/'D', tmp_path, free_bytes=free,
        busy=lambda: True, other_busy=lambda: False, monotonic=lambda: clock, sleep=sleep,
        observe=observations.append, run=lambda *_a, **_kw: pytest.fail('both domains are still busy')) == 0
    assert 0 < clock <= limit < retirement_turn.WRITER_WAIT_SECONDS and observations[-1] == 'released'
    with retirement_turn.turn(root, retirement=False):
        pass


@pytest.mark.parametrize('case,expected', [('ready', True), ('old', False), ('future', False),
                                         ('other_lock', False), ('delayed', False)])
def test_scope_busy_without_a_spawned_child_still_gets_only_a_fresh_bounded_turn(tmp_path, case, expected):
    row = {'state':'waiting_retry', 'reason':'d_e_owner_busy', 'owner_lock':'publication_scope_hint',
           'retry_after_epoch':1030}
    value = {'contract':'stockagent.source_local_repack_queue.v1.retirement-status',
             'observed_at_epoch':1000, 'entries':[row]}
    if case == 'old': value['observed_at_epoch'] = 800
    elif case == 'future': value['observed_at_epoch'] = 1010
    elif case == 'other_lock': row['owner_lock'] = 'publish-fixture.lock'
    elif case == 'delayed': row['retry_after_epoch'] = 1800
    (tmp_path/'retirement-queue-status.json').write_text(json.dumps(value))
    assert queue._last_publication_contention(tmp_path, now=lambda:1000) is expected


def test_expired_contention_receipt_cannot_starve_the_ordinary_baseline(tmp_path):
    status = {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status', 'observed_at_epoch': 1000,
              'last_attempt': {'state': 'waiting_retry', 'reason': 'd_e_owner_busy',
                               'owner_lock': 'publish_retention_global'}}
    (tmp_path/'retirement-queue-status.json').write_text(json.dumps(status))
    assert queue._last_publication_contention(tmp_path, now=lambda: 1100)
    assert not queue._last_publication_contention(tmp_path, now=lambda: 1300)


@pytest.mark.parametrize('pending,contention', [(False, True), (True, False)])
def test_abundant_space_reserves_no_turn_without_both_ready_work_and_actual_contention(
        tmp_path, monkeypatch, pending, contention):
    root = tmp_path/'owner'; root.mkdir()
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: pending)
    monkeypatch.setattr(queue, '_last_publication_contention', lambda _: contention)
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    def selected(_root, publication_busy):
        with retirement_turn.turn(root, retirement=False):
            return 2
    assert queue.run_pressure_turn(root, tmp_path/'cold', tmp_path,
        free_bytes=retirement_turn.PRESSURE_BYTES*4, run=selected, other_busy=lambda: False) == 2


@pytest.mark.parametrize('e_only,free', [(True, 1), (False, retirement_turn.PRESSURE_BYTES)])
def test_unreserved_turn_keeps_publication_contention_probe(tmp_path, monkeypatch, e_only, free):
    """An E-only D writer keeps priority without causing a retry storm."""
    root = tmp_path/'owner'; root.mkdir()
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations',
                        lambda _: {('x', 'a')} if e_only else set())
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    monkeypatch.setattr(queue, '_publication_owner_busy', lambda _: True)
    attempts, waits = [], []
    def selected(path):
        attempts.append(True)
        (path/'retirement-queue-status.json').write_text(json.dumps({
            'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
            'last_attempt': {'state': 'waiting_retry', 'reason': 'd_e_owner_busy',
                             'owner_lock': 'publish_retention_global'}}))
        return True
    def batch(path, publication_busy):
        return run_batch(path, run=selected, priority_pending=lambda _: False,
                         monotonic=lambda: 0, publication_busy=publication_busy, sleep=waits.append)
    assert queue.run_pressure_turn(root, tmp_path/'cold', tmp_path, free_bytes=free,
                                   other_busy=lambda: False, run=batch) == 1
    assert len(attempts) == 1 and waits == [1]*5
    with retirement_turn.turn(root, retirement=False):
        pass  # No retirement reservation delays the sole E recovery.


def test_retirement_turn_never_waits_for_other_turn_owner(tmp_path):
    with retirement_turn.turn(tmp_path, retirement=True):
        with pytest.raises(packed_snapshots.PackedPublicationBusy):
            with retirement_turn.turn(tmp_path, retirement=True):
                pass


def test_writer_waits_for_real_retirement_reservation_without_stealing_it(tmp_path, monkeypatch):
    events = []
    reservation = retirement_turn.reservation(tmp_path)
    reservation.__enter__()
    def nap(_seconds):
        events.append('retirement finishes')
        reservation.__exit__(None, None, None)
    monkeypatch.setattr(retirement_turn.time, 'sleep', nap)
    with retirement_turn.wait_for_writer(tmp_path, waiting=lambda: events.append('writer waits')):
        events.append('writer admitted')
        with pytest.raises(packed_snapshots.PackedPublicationBusy):
            with retirement_turn.turn(tmp_path, retirement=True):
                pass
    assert events == ['writer waits', 'retirement finishes', 'writer admitted']
    with retirement_turn.reservation(tmp_path), pytest.raises(packed_snapshots.PackedPublicationBusy):
        with retirement_turn.wait_for_writer(tmp_path, waiting=lambda: pytest.fail('expired turn'), timeout_seconds=0):
            pytest.fail('expired writer was admitted')


def test_retirement_reserves_next_turn_while_existing_writer_finishes(tmp_path, monkeypatch):
    import threading
    import time
    root = tmp_path/'owner'; root.mkdir()
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    waiting = threading.Event()
    results, observations = [], []
    def nap(_seconds):
        waiting.set()
        time.sleep(.01)
    def retire():
        results.append(queue.run_pressure_turn(root, tmp_path/'cold', tmp_path,
            free_bytes=20, busy=lambda: False, other_busy=lambda: False, sleep=nap, wait_seconds=3,
            run=lambda _root, publication_busy: 7, observe=observations.append))
    with retirement_turn.turn(root, retirement=False):
        worker = threading.Thread(target=retire)
        worker.start()
        assert waiting.wait(2), 'retirement did not wait for the existing writer'
        with pytest.raises(packed_snapshots.PackedPublicationBusy, match='retirement-intent'):
            with retirement_turn.turn(root, retirement=False):
                pass
        assert worker.is_alive()  # The already admitted writer was not interrupted.
    worker.join(3)
    assert not worker.is_alive() and results == [7]
    assert observations[0] == 'waiting_writer' and observations[-2:] == ['retiring', 'released']
    with retirement_turn.turn(root, retirement=False):
        pass


def test_reservation_is_released_when_inflight_writer_outlasts_timeout(tmp_path, monkeypatch):
    root = tmp_path/'owner'; root.mkdir()
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    with retirement_turn.turn(root, retirement=False):
        assert queue.run_pressure_turn(root, tmp_path/'cold', tmp_path, free_bytes=1,
            other_busy=lambda: False, busy=lambda: False, wait_seconds=0,
            run=lambda *_a, **_kw: pytest.fail('writer is still active')) == 0
        # Its bounded reservation is gone; another shared writer may enter.
        with retirement_turn.turn(root, retirement=False):
            pass


def test_reservation_is_released_when_trading_priority_interrupts_wait(tmp_path, monkeypatch):
    root = tmp_path/'owner'; root.mkdir()
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue, '_retirement_work_pending', lambda _: True)
    calls, observations = [], []
    def guard():
        calls.append(True)
        if len(calls) == 2:
            raise SnapshotError('Taiwan day-trade priority window; maintenance deferred')
    with retirement_turn.turn(root, retirement=False):
        with pytest.raises(SnapshotError, match='day-trade priority'):
            queue.run_pressure_turn(root, tmp_path/'cold', tmp_path, free_bytes=1, other_busy=lambda: False,
                busy=lambda: False, guard=guard, sleep=lambda _: None, wait_seconds=3,
                run=lambda *_a, **_kw: pytest.fail('must yield to day trading'), observe=observations.append)
        with retirement_turn.turn(root, retirement=False):
            pass
    assert observations == ['waiting_writer', 'released']


def test_priority_hint_requires_a_fresh_actionable_queue(tmp_path):
    status = {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
              'observed_at_epoch': 1000, 'entries': [{'state': 'waiting'}]}
    path = tmp_path/'retirement-queue-status.json'
    path.write_text(json.dumps(status))
    assert queue._retirement_work_pending(tmp_path, now=lambda: 1001)
    assert not queue._retirement_work_pending(tmp_path, now=lambda: 1181)
    status['entries'] = [{'state': 'waiting_retry', 'reason': 'retirement_pinned', 'retry_after_epoch': 1001}]
    path.write_text(json.dumps(status))
    assert not queue._retirement_work_pending(tmp_path, now=lambda: 1001)
    status['entries'][0].update(reason='d_e_owner_busy', retry_after_epoch=1030)
    path.write_text(json.dumps(status))
    assert queue._retirement_work_pending(tmp_path, now=lambda: 1001)


def test_external_owner_contention_stops_batch_after_one_attempt(tmp_path):
    status = {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
              'last_attempt': {'state': 'waiting_retry', 'reason': 'retirement_source_replication_busy'}}
    attempts = []
    def run(root):
        attempts.append(True)
        (root/'retirement-queue-status.json').write_text(json.dumps(status))
        return True
    assert run_batch(tmp_path, run=run, monotonic=lambda: 0, priority_pending=lambda _: False) == 1
    assert len(attempts) == 1


def test_retirement_batch_drains_only_bounded_ready_work(tmp_path):
    calls = []
    assert run_batch(tmp_path, run=lambda root: calls.append(root) or True,
                     monotonic=lambda: 0, max_attempts=4) == 4
    assert calls == [tmp_path]*4
    calls.clear()
    assert run_batch(tmp_path, run=lambda root: calls.append(root) or False,
                     monotonic=lambda: 0) == 0
    assert calls == [tmp_path]


def test_default_batch_can_skip_many_fast_blockers_without_an_idle_minute(tmp_path):
    calls = []
    assert run_batch(tmp_path, run=lambda root: calls.append(root) or True,
                     monotonic=lambda: 0) == 16
    assert len(calls) == 16


def test_retirement_batch_stops_starting_work_after_the_time_budget(tmp_path):
    clock = iter((0, 0, 181))
    calls = []
    assert run_batch(tmp_path, run=lambda root: calls.append(root) or True,
                     monotonic=lambda: next(clock), max_seconds=180) == 2
    assert len(calls) == 2


def test_shared_publication_contention_waits_then_resumes(tmp_path):
    attempts, waits = [], []
    status = {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
              'last_attempt': {'state': 'waiting_retry', 'reason': 'd_e_owner_busy',
                               'owner_lock': 'publish_retention_global'}}
    def run(root):
        attempts.append(True)
        (root/'retirement-queue-status.json').write_text(json.dumps(status))
        return len(attempts) == 1
    busy = iter([True, True, False])
    count = run_batch(tmp_path, run=run, monotonic=lambda: 0, priority_pending=lambda _: False,
                      publication_busy=lambda: next(busy), sleep=waits.append)
    assert count == 1 and len(attempts) == 2 and waits == [1, 1]


def test_shared_publication_contention_yields_after_bounded_wait(tmp_path):
    attempts, waits = [], []
    (tmp_path/'retirement-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'last_attempt': {'state': 'waiting_retry', 'reason': 'd_e_owner_busy',
                         'owner_lock': 'publish_retention_global'}}))
    count = run_batch(tmp_path, run=lambda _: attempts.append(True) or True, monotonic=lambda: 0,
                      priority_pending=lambda _: False, publication_busy=lambda: True, sleep=waits.append)
    assert count == 1 and len(attempts) == 1 and waits == [1]*5


def test_shared_publication_wait_yields_immediately_to_priority_handoff(tmp_path):
    attempts, checks, waits = [], [], []
    (tmp_path/'retirement-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'last_attempt': {'state': 'waiting_retry', 'reason': 'd_e_owner_busy',
                         'owner_lock': 'publish_retention_global'}}))
    def priority(_root):
        checks.append(True)
        return len(checks) > 1
    count = run_batch(tmp_path, run=lambda _: attempts.append(True) or True, monotonic=lambda: 0,
                      priority_pending=priority, publication_busy=lambda: True, sleep=waits.append)
    assert count == 1 and len(attempts) == 1 and waits == []


def test_publication_probe_only_uses_the_existing_lock(tmp_path):
    lock = tmp_path/'.local-state/locks/publish-retention-global.lock'
    assert queue._publication_owner_busy(tmp_path)  # Never creates a missing authority.
    lock.parent.mkdir(parents=True)
    lock.touch()
    with lock.open('r+') as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert queue._publication_owner_busy(tmp_path)
    assert not queue._publication_owner_busy(tmp_path)
    lock.unlink()
    lock.symlink_to(tmp_path/'other')
    assert queue._publication_owner_busy(tmp_path)


def test_two_busy_domains_do_not_parse_the_queue_at_every_poll(tmp_path, monkeypatch):
    monkeypatch.setattr(queue,'_publication_owner_busy',lambda _:True)
    monkeypatch.setattr(queue,'_ready_private_retirement',lambda _:pytest.fail('unnecessary scan'))
    assert queue._ready_publication_domains_busy(tmp_path, tmp_path/'cold')


def test_public_shared_writer_does_not_block_ready_private_retirement(tmp_path, monkeypatch):
    import time
    root = tmp_path/'queue'; root.mkdir()
    cold = tmp_path/'cold'
    public = cold/'.local-state/locks/publish-retention-global.lock'
    private = cold/'.local-state/private-history/.local-state/locks/publish-retention-global.lock'
    for path in [public, private]:path.parent.mkdir(parents=True, exist_ok=True);path.touch()
    status = {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'observed_at_epoch': time.time(), 'entries': [{'dataset': 'private-fixed', 'private': True,
        'mode': 'history', 'state': 'waiting'}]}
    (root/'retirement-queue-status.json').write_text(json.dumps(status))
    monkeypatch.setattr(queue.staged_head_capacity_relief, 'E_only_pending_generations', lambda _: set())
    monkeypatch.setattr(queue, '_priority_handoff_pending', lambda _: False)
    calls = []
    with public.open('r+') as writer:
        fcntl.flock(writer, fcntl.LOCK_SH | fcntl.LOCK_NB)
        assert not queue._ready_publication_domains_busy(root, cold)
        def run(path, publication_busy):
            assert not publication_busy()
            assert queue._publication_owner_busy(cold)  # Original public writer is intact.
            calls.append(1);return 1
        assert queue.run_pressure_turn(root, cold, tmp_path, free_bytes=1, run=run,
            other_busy=lambda: False, sleep=lambda _: pytest.fail('unrelated writer caused a wait')) == 1
        with private.open('r+') as second:
            fcntl.flock(second, fcntl.LOCK_SH | fcntl.LOCK_NB)
            assert queue._ready_publication_domains_busy(root, cold)
        status['entries'][0]['mode'] = 'latest'  # This mode needs both authorities.
        (root/'retirement-queue-status.json').write_text(json.dumps(status))
        assert queue._ready_publication_domains_busy(root, cold)
    assert calls == [1]


def test_private_domain_hint_expires_and_never_uses_a_pin_blocker(tmp_path):
    value = {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'observed_at_epoch': 1000, 'entries': [{'private': True, 'mode': 'direct', 'state': 'waiting'}]}
    path = tmp_path/'retirement-queue-status.json'
    path.write_text(json.dumps(value))
    assert queue._ready_private_retirement(tmp_path, now=lambda: 1001)
    assert not queue._ready_private_retirement(tmp_path, now=lambda: 1181)
    value['entries'][0].update(state='waiting_retry', reason='retirement_pinned')
    path.write_text(json.dumps(value))
    assert not queue._ready_private_retirement(tmp_path, now=lambda: 1001)


def test_retirement_yields_only_to_a_fresh_sealed_handoff_waiting_for_global_lock(tmp_path):
    root = tmp_path/'source-local-exact-repack'
    root.mkdir()
    handoff = tmp_path/'handoff-index-archive-v1'
    handoff.mkdir()
    (handoff/'tw-minute-train-workspace.status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_index_archive.v1', 'dataset': 'tw-minute-train-workspace',
        'C_payload_deleted': True, 'D_E_stage_cleanup_complete': False}))
    row = {'dataset': 'tw-minute-train-workspace', 'state': 'retrying',
           'error': 'owner_busy', 'owner_lock': 'publish_retention_global'}
    status = {'contract': 'stockagent.handoff_index_private_D_queue.v1',
              'observed_at_epoch': 1000, 'entries': [row]}
    path = handoff/'D-queue-status.json'
    path.write_text(json.dumps(status))
    assert queue._priority_handoff_pending(root, now=lambda: 1001)
    assert not queue._priority_handoff_pending(root, now=lambda: 1181)
    row['owner_lock'] = 'cold_install'
    path.write_text(json.dumps(status))
    assert not queue._priority_handoff_pending(root, now=lambda: 1001)
    row['owner_lock'] = 'publish_retention_global'
    row['state'] = 'waiting_priority'
    path.write_text(json.dumps(status))
    assert not queue._priority_handoff_pending(root, now=lambda: 1001)
    calls = []
    assert run_batch(root, run=lambda _: calls.append(True) or True,
                     priority_pending=lambda _: True) == 0
    assert not calls


def test_retirement_yields_for_bound_local_head_recovery_only(tmp_path):
    root = tmp_path/'source-local-exact-repack'
    root.mkdir()
    digest = 'a'*64
    journal = tmp_path/'authoritative-head-handoffs'/'fixture'/digest/'journal.json'
    journal.parent.mkdir(parents=True)
    value = {'contract': 'stockagent.authoritative_head_handoff.v1', 'state': 'planned',
             'request': {'dataset': 'fixture', 'old_manifest_sha256': digest}}
    value['identity_sha256'] = queue.stream_repack._identity(value)
    journal.write_text(json.dumps(value))
    assert queue._foreign_head_recovery_pending(root)
    value['state'] = 'moved'  # A pending remote confirmation has its own pin.
    value['identity_sha256'] = queue.stream_repack._identity(value)
    journal.write_text(json.dumps(value))
    assert not queue._foreign_head_recovery_pending(root)
    value['state'] = 'peer_confirmed'
    value['identity_sha256'] = '0'*64
    journal.write_text(json.dumps(value))
    assert not queue._foreign_head_recovery_pending(root)


def test_batch_cache_build_and_reuse_are_limited_to_prepared_public_sources(tmp_path, monkeypatch):
    root, workspace, cold = tmp_path/'queue', tmp_path/'workspace', tmp_path/'cold'
    root.mkdir()
    cold.mkdir()
    base = workspace/'migration/d-cold-object-staging-v1'
    base.mkdir(parents=True)
    rows = [dict(mode='direct', dataset=name, old_manifest_sha256=digest)
            for name, digest in [('a', 'a'*64), ('b', 'b'*64)]]
    rows += [dict(mode='direct', dataset='private', old_manifest_sha256='c'*64, private=True)]
    for row in rows:
        (workspace/'migration/stream-source-repack-v1'/row['dataset']/row['old_manifest_sha256']).mkdir(parents=True)
    monkeypatch.setattr(queue, 'discover_pending_retirements', lambda _root, **_kw: rows)
    monkeypatch.setattr(queue.stream_repack, '_prepared_metadata',
                        lambda _stage, name, _sha: {'old_snapshot_id': name})
    monkeypatch.setattr(queue.packed_snapshots, 'resolve_packed_snapshot_id',
        lambda _cold, name, _snapshot, **_kwargs: SimpleNamespace(manifest_sha256=name*64, manifest=name))
    monkeypatch.setattr(queue.repack_retirement, '_require_not_current_head', lambda *_args: None)
    monkeypatch.setattr(queue.repack_retirement, '_refs', lambda manifest: {manifest+'-object'})
    monkeypatch.setattr(queue.retire_staged_cold_objects, 'catalog_index',
                        lambda *_args, **_kwargs: ({}, {}, 'catalog-identity'))
    monkeypatch.setattr(queue, '_private_catalog_generation', lambda _path: [1])
    monkeypatch.setattr(queue.repack_retirement, 'cached_catalog_references', lambda *_args: None)
    admitted, built = [], []
    monkeypatch.setattr(queue.workspace_volume, 'admit', lambda size, **kw: admitted.append((size, kw)))
    monkeypatch.setattr(queue.repack_retirement, 'build_catalog_reference_cache',
        lambda _catalog, _cold, _metadata, targets, _generation, _identity, _path:
            built.append(targets) or {'targets': len(targets)})
    config = {'marker': 'test'}
    assert queue.prepare_batch_reference_cache(root, workspace, cold, config) == {
        'state': 'built', 'candidate_count': 2, 'targets': 2}
    assert built == [{'a-object', 'b-object'}]
    assert admitted == [(2*queue.repack_retirement.MAX_TARGET_CACHE_BYTES, {'c': config, 'migration': True})]
    monkeypatch.setattr(queue.repack_retirement, 'cached_catalog_references', lambda *_args: ({}, set()))
    assert queue.prepare_batch_reference_cache(root, workspace, cold, config)['state'] == 'reused'
    assert len(admitted) == len(built) == 1


def test_batch_cache_skips_only_live_matching_cooldowns(tmp_path, monkeypatch):
    rows = [dict(mode='direct', dataset=name, old_manifest_sha256=digest)
            for name, digest in [('a', 'a'*64), ('b', 'b'*64), ('c', 'c'*64), ('d', 'd'*64), ('e', 'e'*64)]]
    rows.extend([dict(mode='history', dataset='history', old_manifest_sha256='e'*64),
                 dict(mode='direct', dataset='private', old_manifest_sha256='f'*64, private=True)])
    monkeypatch.setattr(queue, 'discover_pending_retirements', lambda _root, **_kw: rows)
    def prior(row, retry, digest=repack_queue.RETIRE_IMPLEMENTATION_SHA256):
        return {**row, 'state': 'waiting_retry', 'retry_after_epoch': retry, 'execution_sha256': digest}
    path = tmp_path/'retirement-queue-status.json'
    path.write_text(json.dumps({'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'entries': [prior(rows[0], 1100), prior(rows[1], 999), prior(rows[2], 1100, 'other'),
                    prior(rows[3], float('inf')), prior(rows[4], 10**400)]}))
    assert [x['dataset'] for x in queue._ready_public_direct_rows(tmp_path, now=1000)] == ['b', 'c', 'd', 'e']
    path.write_text('[]')  # An invalid hint must never suppress the owner.
    assert [x['dataset'] for x in queue._ready_public_direct_rows(tmp_path, now=1000)] == ['a', 'b', 'c', 'd', 'e']


def test_batch_cache_does_not_scan_when_only_one_item_is_ready(tmp_path, monkeypatch):
    rows = [dict(mode='direct', dataset=name, old_manifest_sha256=digest)
            for name, digest in [('a', 'a'*64), ('b', 'b'*64)]]
    monkeypatch.setattr(queue, 'discover_pending_retirements', lambda _root, **_kw: rows)
    (tmp_path/'retirement-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'entries': [{**rows[0], 'retry_after_epoch': queue.time.time()+3600,
                     'execution_sha256': repack_queue.RETIRE_IMPLEMENTATION_SHA256}]}))
    monkeypatch.setattr(queue.stream_repack, '_prepared_metadata',
                        lambda *_a: (_ for _ in ()).throw(AssertionError('blocked source should not be scanned')))
    assert queue.prepare_batch_reference_cache(tmp_path, tmp_path, tmp_path, {}) == {'state': 'not_needed'}


def test_batch_pin_prefetch_uses_only_exact_positive_evidence_and_observes_unpin(tmp_path, monkeypatch):
    workspace = tmp_path/'workspace'
    root = workspace/'migration/source-local-exact-repack'
    root.mkdir(parents=True)
    materialized, retention = tmp_path/'materialized', tmp_path/'retention'
    materialized.mkdir()
    rows = []
    for name, digest in [('a', 'a'*64), ('b', 'b'*64)]:
        stage = workspace/'migration/stream-source-repack-v1'/name/digest
        stage.mkdir(parents=True)
        prepared = {'contract': queue.stream_repack.CONTRACT+'.prepared', 'dataset': name,
                    'old_manifest_sha256': digest, 'old_snapshot_id': name+'-old',
                    'destination_independent_readback': False, 'raw_extraction_tree_created': False,
                    'source_member_sha_streamed': True, 'packages': []}
        prepared['identity_sha256'] = queue.stream_repack._identity(prepared)
        (stage/'prepared.json').write_text(json.dumps(prepared))
        rows.append({'dataset': name, 'old_manifest_sha256': digest, 'mode': 'direct', 'private': name == 'b',
                     'state': 'waiting_retry', 'reason': 'retirement_pinned', 'retry_after_epoch': 999,
                     'execution_sha256': repack_queue.RETIRE_IMPLEMENTATION_SHA256})
    (root/'retirement-queue-status.json').write_text(json.dumps({
        'contract': repack_queue.CONTRACT+'.retirement-status', 'entries': rows}))
    pin = materialized/'research.pin.json'
    pin.write_text(json.dumps({'snapshot_id': 'a-old'}))
    private_pin = materialized/'private-research.pin.json'
    private_pin.write_text(json.dumps({'snapshot_id': 'b-old'}))
    (materialized/'unreadable.pin.json').write_text('{')  # Other pin errors cannot create a negative hint.
    hints = queue.prefetch_positive_pins(root, workspace, materialized=materialized,
                                         retention_state=retention, now=lambda: 1000)
    assert hints == {'observed_at_epoch': 1000, 'keys': frozenset({('a', 'a'*64)}),
                     'private_keys': frozenset({('b', 'b'*64)})}
    # Both cooldowns may still be active when the timer starts. One can
    # expire during discovery and the other can wake on a lock handoff.
    assert queue.prefetch_positive_pins(root, workspace, materialized=materialized,
                                        retention_state=retention, now=lambda: 990) == {
                                            **hints, 'observed_at_epoch': 990}
    for row in rows:
        row.update(state='waiting',reason=None)
    (root/'retirement-queue-status.json').write_text(json.dumps({
        'contract': repack_queue.CONTRACT+'.retirement-status', 'entries': rows}))
    assert queue.prefetch_positive_pins(root, workspace, materialized=materialized,
                                        retention_state=retention, now=lambda:1000)==hints
    journal=workspace/'migration/stream-source-repack-v1/b'/('b'*64)/'private-D-retirement.json'
    journal.write_text('{}')
    assert queue.prefetch_positive_pins(root, workspace, materialized=materialized,
                                        retention_state=retention, now=lambda:1000) is None
    journal.unlink()
    pin.unlink()
    private_pin.unlink()
    after = queue.prefetch_positive_pins(root, workspace, materialized=materialized,
                                         retention_state=retention, now=lambda: 1001)
    assert after['keys'] == after['private_keys'] == frozenset()
    monkeypatch.setattr(queue.packed_retention, '_local_protected_snapshot_ids',
                        lambda *_a, **_kw: (_ for _ in ()).throw(OSError('pin census unavailable')))
    assert queue.prefetch_positive_pins(root, workspace, materialized=materialized,
                                         retention_state=retention, now=lambda: 1001) is None
    (root/'retirement-queue-status.json').write_text('[]')
    assert queue.prefetch_positive_pins(root, workspace, materialized=materialized,
                                         retention_state=retention, now=lambda: 1001) is None


def test_batch_rechecks_pins_when_public_owner_releases_or_hint_expires(tmp_path, monkeypatch):
    clock = [50.]
    calls = []
    def observe(root, workspace, *, private_only=False):
        calls.append(private_only)
        return {'observed_at_epoch': clock[0]}
    monkeypatch.setattr(queue.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(queue, 'prefetch_positive_pins', observe)
    read = queue._batch_pin_reader(tmp_path, tmp_path)
    assert read({'private', 'public'}) is None
    assert read({'public'}) == {'observed_at_epoch': 50.}
    clock[0] += 5
    assert read(set()) == {'observed_at_epoch': 55.}
    clock[0] += 5
    assert read({'private'}) == {'observed_at_epoch': 55.}
    clock[0] += queue.PIN_HINT_MAX_AGE_SECONDS
    assert read(set()) == {'observed_at_epoch': clock[0]}
    assert calls == [True, False, False]


def test_batch_pin_prefetch_bounds_fixed_metadata_work(tmp_path, monkeypatch):
    workspace = tmp_path/'workspace'
    root = workspace/'migration/source-local-exact-repack'
    root.mkdir(parents=True)
    rows = []
    for index in range(queue.MAX_PIN_PREFETCH_CANDIDATES+1):
        name, digest = f'dataset-{index}', f'{index:064x}'
        stage = workspace/'migration/stream-source-repack-v1'/name/digest
        stage.mkdir(parents=True)
        (stage/'prepared.json').write_text('{}')
        rows.append({'dataset': name, 'old_manifest_sha256': digest, 'mode': 'direct',
                     'state': 'waiting_retry', 'reason': 'retirement_pinned', 'retry_after_epoch': 0,
                     'execution_sha256': repack_queue.RETIRE_IMPLEMENTATION_SHA256})
    (root/'retirement-queue-status.json').write_text(json.dumps({
        'contract': repack_queue.CONTRACT+'.retirement-status', 'entries': rows}))
    monkeypatch.setattr(queue.stream_repack, '_prepared_metadata',
                        lambda _stage, name, _digest: {'old_snapshot_id': name+'-old'})
    monkeypatch.setattr(queue.packed_retention, '_local_protected_snapshot_ids',
                        lambda _root, known, **_kw: (known, [], []))
    hints = queue.prefetch_positive_pins(root, workspace, materialized=tmp_path,
                                         retention_state=tmp_path, now=lambda: 1000)
    assert len(hints['keys']) == queue.MAX_PIN_PREFETCH_CANDIDATES
    assert ('dataset-128', f'{128:064x}') not in hints['keys']


def test_batch_catalog_cache_skips_a_fresh_positive_pin_hint(tmp_path, monkeypatch):
    rows = [dict(mode='direct', dataset=name, old_manifest_sha256=digest)
            for name, digest in [('a', 'a'*64), ('b', 'b'*64)]]
    monkeypatch.setattr(queue, '_ready_public_direct_rows', lambda *_a, **_kw: rows)
    hints = {'observed_at_epoch': queue.time.time(), 'keys': frozenset({('a', 'a'*64)})}
    assert queue.prepare_batch_reference_cache(tmp_path, tmp_path, tmp_path, {},
                                               positive_pin_hints=hints) == {'state': 'not_needed'}


def test_current_foreign_heads_do_not_trigger_an_expensive_cache_scan(tmp_path, monkeypatch):
    root, workspace, cold = tmp_path/'queue', tmp_path/'workspace', tmp_path/'cold'
    root.mkdir()
    rows = [dict(mode='direct', dataset=name, old_manifest_sha256=name*64) for name in ('a', 'b')]
    for row in rows:
        (workspace/'migration/stream-source-repack-v1'/row['dataset']/row['old_manifest_sha256']).mkdir(parents=True)
    monkeypatch.setattr(queue, 'discover_pending_retirements', lambda _root, **_kw: rows)
    monkeypatch.setattr(queue.stream_repack, '_prepared_metadata',
                        lambda _stage, name, _sha: {'old_snapshot_id': name})
    monkeypatch.setattr(queue.packed_snapshots, 'resolve_packed_snapshot_id',
        lambda _cold, name, _snapshot, **_kwargs: SimpleNamespace(manifest_sha256=name*64, manifest=name))
    def current_head(*_args):
        raise SnapshotError('old release is still a current head')
    monkeypatch.setattr(queue.repack_retirement, '_require_not_current_head', current_head)
    monkeypatch.setattr(queue.retire_staged_cold_objects, 'catalog_index',
                        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError('catalog must not be read')))
    assert queue.prepare_batch_reference_cache(root, workspace, cold, {}) == {'state': 'insufficient_candidates'}


def test_cache_preparation_failure_does_not_block_retirement(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(queue.workspace_volume, 'configuration',
                        lambda: {'mount_point': str(tmp_path), 'cold_root': str(tmp_path)})
    monkeypatch.setattr(queue.workspace_volume, 'check', lambda **_kw: None)
    monkeypatch.setattr(queue.workspace_volume, 'path', lambda *_a, **_kw: tmp_path)
    monkeypatch.setattr(queue, '_publication_owner_busy', lambda *_a: False)
    def failed(*_a, **_kw):
        raise SnapshotError('cache unavailable')
    monkeypatch.setattr(queue, 'prepare_batch_reference_cache', failed)
    attempts = []
    monkeypatch.setattr(queue, 'run_batch', lambda root, **_kw: attempts.append(root) or 1)
    queue.main()
    assert attempts == [tmp_path/'source-local-exact-repack']
    assert 'fallback_full_scan' in capsys.readouterr().out


def test_public_busy_skips_public_hints_but_keeps_private_queue(tmp_path, monkeypatch, capsys):
    cold = tmp_path/'cold'
    monkeypatch.setattr(queue.workspace_volume, 'configuration',
                        lambda: {'mount_point': str(tmp_path), 'cold_root': str(cold)})
    monkeypatch.setattr(queue.workspace_volume, 'check', lambda **_kw: None)
    monkeypatch.setattr(queue.workspace_volume, 'path', lambda *_a, **_kw: tmp_path)
    monkeypatch.setattr(queue, '_priority_handoff_pending', lambda *_a: False)
    monkeypatch.setattr(queue, '_publication_owner_busy', lambda path: Path(path) == cold)
    def should_not_prepare(*_a, **_kw):
        raise AssertionError('public-only hints must not run while the owner is busy')
    def private_only(_root, _workspace, *, private_only=False):
        assert private_only
        return {'private_keys': frozenset({('private', 'a'*64)})}
    monkeypatch.setattr(queue, 'prefetch_positive_pins', private_only)
    monkeypatch.setattr(queue, 'prepare_batch_reference_cache', should_not_prepare)
    observed = []
    monkeypatch.setattr(queue, 'run_one_retirement',
                        lambda _root, **kw: observed.append(kw) or 1)
    monkeypatch.setattr(queue, 'run_batch', lambda root, **kw: kw['run'](root))
    monkeypatch.setattr(queue, 'run_pressure_turn', lambda root, *_a, **kw: kw['run'](root, False))
    queue.main()
    assert observed[0]['observe_publication_scopes']() == {'public'}
    assert observed[0]['positive_pin_hints'] == {'private_keys': frozenset({('private', 'a'*64)})}
    assert 'deferred_public_owner_busy' in capsys.readouterr().out


@pytest.mark.parametrize('contention,capacity_pressure,drained', [
    (False, False, False), (True, False, False), (False, True, False), (False, True, True),
])
def test_fair_turn_prioritizes_fixed_retirements_with_contention_or_joint_shortage(
        tmp_path,monkeypatch,contention,capacity_pressure,drained):
    from types import SimpleNamespace
    from stockagent.data_sync import ordinary_archive, packed_archive_headroom, packed_object_placement
    monkeypatch.setattr(queue.workspace_volume,'configuration',
        lambda:{'mount_point':str(tmp_path),'cold_root':str(tmp_path/'cold')})
    monkeypatch.setattr(queue.workspace_volume,'check',lambda **_kw:None)
    monkeypatch.setattr(queue.workspace_volume,'path',lambda *_a,**_kw:tmp_path)
    monkeypatch.setattr(queue,'_priority_handoff_pending',lambda *_a:False)
    monkeypatch.setattr(queue,'_publication_owner_busy',lambda *_a:False)
    monkeypatch.setattr(queue,'_last_publication_contention',lambda *_a:contention)
    monkeypatch.setattr(queue,'_retirement_work_pending',lambda *_a,**_kw:capacity_pressure)
    monkeypatch.setattr(packed_object_placement,'load_policy',lambda:{
        'workspace_root':str(tmp_path),'cold_root':str(tmp_path/'cold'),'reserve_bytes':64,
        'cold_residency':'D','state_root':str(tmp_path),
        'workspace_headroom':{'available_bytes':96,'requested_at_epoch':1}})
    if drained:
        (tmp_path/'workspace-headroom.json').write_text(json.dumps({
            'contract':packed_archive_headroom.CONTRACT, 'state':'cold_resident',
            'cold_residency':'D','apply':True, 'requested_at_epoch':1,
            'observed_at_epoch':queue.time.time(), 'remaining_archive_objects':0,'pending_returns':0}))
    monkeypatch.setattr(queue.shutil,'disk_usage',lambda _path:SimpleNamespace(free=65))
    monkeypatch.setattr(queue,'prefetch_positive_pins',lambda *_a:None)
    monkeypatch.setattr(queue,'prepare_batch_reference_cache',lambda *_a,**_kw:{'state':'not_needed'})
    ordinary,original=[],[]
    monkeypatch.setattr(ordinary_archive,'step',lambda *_a,**_kw:ordinary.append('one') or True)
    monkeypatch.setattr(queue,'run_one_retirement',lambda *_a,**_kw:original.append('one') or True)
    monkeypatch.setattr(queue,'run_batch',lambda root,**kw:sum(kw['run'](root) for _ in range(3)))
    monkeypatch.setattr(queue,'run_pressure_turn',lambda root,*_a,**kw:kw['run'](root,False))
    queue.main()
    fixed_first = contention or capacity_pressure and not drained
    assert ordinary == ([] if fixed_first else ['one'])
    assert original == ['one']*(3 if fixed_first else 2)


def test_history_lookahead_uses_the_same_batch_and_witness_limits(monkeypatch):
    monkeypatch.setattr(queue.superseded_repack_history, 'MAX_REFERENCE_OCCURRENCES', 4)
    monkeypatch.setattr(queue.superseded_repack_history, 'MAX_WITNESS_CANDIDATES', 2)
    paths = [Path(f'/manifests/source/v{i}.json') for i in range(5)]
    values = {
        paths[0]: ({'common', 'a'}, 2), paths[1]: ({'common', 'b'}, 2),
        paths[2]: ({'common', 'c'}, 2), paths[3]: ({'common', 'd'}, 2),
        paths[4]: ({'common', 'protected'}, 2),
    }
    groups = queue._history_lookahead_groups(paths, {'v4'}, values.__getitem__)
    assert groups == [{'a', 'b'}, {'c', 'd'}]
    assert all('common' not in group and 'protected' not in group for group in groups)


def test_history_name_probe_skips_only_the_optional_cache(tmp_path):
    row = {'dataset': 'history', 'mode': 'history'}
    directory = tmp_path/'manifests/history'
    directory.mkdir(parents=True)
    (directory/'current.json').write_text('{}')
    assert not queue._history_may_need_catalog(tmp_path, row)
    (directory/'previous.json').write_text('{}')
    assert queue._history_may_need_catalog(tmp_path, row)
    assert not queue._history_may_need_catalog(tmp_path, {'dataset': '../invalid'})


def test_one_ready_history_builds_future_cache_but_reuses_immediate_coverage(tmp_path, monkeypatch):
    root, workspace, cold = tmp_path/'queue', tmp_path/'workspace', tmp_path/'cold'
    root.mkdir()
    cold.mkdir()
    (workspace/'migration/d-cold-object-staging-v1').mkdir(parents=True)
    history = dict(mode='history', dataset='history', old_manifest_sha256='a'*64)
    monkeypatch.setattr(queue, '_ready_public_direct_rows', lambda _root: [])
    monkeypatch.setattr(queue, '_history_may_need_catalog', lambda *_a: True)
    monkeypatch.setattr(queue, '_ready_public_rows', lambda _root, mode: [history] if mode == 'history' else [])
    monkeypatch.setattr(queue.retire_staged_cold_objects, 'catalog_index',
                        lambda *_a, **_kw: ({}, {}, 'fixed-catalog'))
    monkeypatch.setattr(queue, '_private_catalog_generation', lambda _path: [1])
    monkeypatch.setattr(queue, '_history_prefetch_groups',
                        lambda *_a, **_kw: [{'now'}, {'later-1'}, {'later-2'}])
    checks, builds = [], []
    def cached(_path, _catalog, _metadata, targets, _generation, _identity):
        checks.append(targets.copy())
        return None if len(checks) == 1 else ({}, set())
    monkeypatch.setattr(queue.repack_retirement, 'cached_catalog_references', cached)
    monkeypatch.setattr(queue.workspace_volume, 'admit', lambda *_a, **_kw: None)
    monkeypatch.setattr(queue.repack_retirement, 'build_catalog_reference_cache',
                        lambda _catalog, _cold, _metadata, targets, *_a:
                        builds.append(targets.copy()) or {'targets': len(targets)})
    assert queue.prepare_batch_reference_cache(root, workspace, cold, {}, selected_history=history)['state'] == 'built'
    assert checks == [{'now'}] and builds == [{'now', 'later-1', 'later-2'}]
    assert queue.prepare_batch_reference_cache(root, workspace, cold, {}, selected_history=history)['state'] == 'reused'
    assert checks == [{'now'}, {'now'}] and len(builds) == 1


def test_single_history_group_never_replaces_a_multi_batch_cache(tmp_path, monkeypatch):
    root, workspace, cold = tmp_path/'queue', tmp_path/'workspace', tmp_path/'cold'
    root.mkdir()
    cold.mkdir()
    (workspace/'migration/d-cold-object-staging-v1').mkdir(parents=True)
    row = dict(mode='history', dataset='small', old_manifest_sha256='a'*64)
    monkeypatch.setattr(queue, '_ready_public_direct_rows', lambda _root: [])
    monkeypatch.setattr(queue, '_history_may_need_catalog', lambda *_a: True)
    monkeypatch.setattr(queue.retire_staged_cold_objects, 'catalog_index',
                        lambda *_a, **_kw: ({}, {}, 'fixed-catalog'))
    monkeypatch.setattr(queue, '_private_catalog_generation', lambda _path: [1])
    monkeypatch.setattr(queue, '_history_prefetch_groups', lambda *_a, **_kw: [{'one-batch'}])
    monkeypatch.setattr(queue.repack_retirement, 'build_catalog_reference_cache',
                        lambda *_a, **_kw: pytest.fail('single batch must not overwrite shared cache'))
    assert queue.prepare_batch_reference_cache(root, workspace, cold, {}, selected_history=row) == {
        'state': 'not_needed'}


def test_retirement_hdd_survey_yields_only_to_a_live_sealed_writer(tmp_path):
    path = tmp_path/'prepared-install-queue-status.json'
    row = {'state': 'running', 'E_prepared_verified': True}
    value = {'contract': 'stockagent.prepared_stream_install_queue.v1',
             'observed_at_epoch': 100, 'entries': [row]}
    path.write_text(json.dumps(value))
    assert not queue._sealed_writer_active(tmp_path, 101)
    with (tmp_path/'prepared-install-queue-owner.lock').open('wb') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert queue._sealed_writer_active(tmp_path, 101)
        assert not queue._sealed_writer_active(tmp_path, 191)
        path.write_text(json.dumps({**value, 'entries': [{**row, 'state': 'completed'}]}))
        assert not queue._sealed_writer_active(tmp_path, 101)
