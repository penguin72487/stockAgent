from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from scripts import publish_data_releases as publisher
from stockagent.data_sync import dataset_migration as migration
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_snapshots import (
    PackedPublicationBusy, initialize_packed_layout, publish_packed_snapshot,
    resolve_latest_packed, fetch_packed_snapshot, _source_blocks,
)


def _active_capture(tmp_path, monkeypatch, *, processing=False):
    root = tmp_path/'versions'
    catalog = [{'dataset':name, 'publish':name == 'okx'} for name in ('finmind-free', 'local-openbb', 'okx')]
    plan = migration._identity({'catalog':catalog, 'policy':{}})
    op = root/'operations'/(plan[:16]+'-'+'1'*32)
    op.mkdir(parents=True)
    (root/'owner.lock').touch(mode=0o600)
    monkeypatch.setattr(migration, 'MIGRATION_OPERATIONS', op.parent)
    head = dict(contract=migration.CONTRACT, operation_directory=str(op), plan_sha256=plan)
    migration.atomic_write_json(root/'current.json', head)
    migration.atomic_write_json(op/'plan.json', dict(head, catalog=catalog, policy={}))
    who = dict(migration.migration_process_identity(), activity_id='a'*32,
               active_dataset='finmind-free' if processing else None,
               active_attempt_id='b'*32 if processing else None)
    target = dict(state='migration_committed', manifest_sha256='c'*64, domain='host_private')
    old = dict(contract='stockagent.whole_root_refresh_previous.v1', dataset='okx',
               source_root='test-okx', previous=dict(target, domain='shared', source='okx'))
    previous = op/'freshness-history/okx'/(migration._identity(old)+'.json')
    migration.atomic_write_json(previous, old)
    refresh = dict(contract='stockagent.whole_root_refresh.v1', previous_receipt=str(previous), source_root='test-okx')
    rows = {'finmind-free':dict(state='processing' if processing else 'preparing_local_controls',
                                domain='host_private', owner_activity_id=who['activity_id'], attempt_id='b'*32),
            'local-openbb':target, 'okx':dict(state='waiting_retry', source='okx', domain='shared', freshness_refresh=refresh)}
    migration.atomic_write_json(op/'progress.json', dict(head, datasets=rows, runtime_owner=who))
    prep = op/'preparations/finmind-free.json'
    migration.atomic_write_json(prep, {'state':'preparing'})
    return op, plan, who, prep


@pytest.mark.parametrize('state', ['preparing_local_sqlite', 'preparing_local_controls'])
def test_local_capture_allows_verified_disjoint_cut_only(tmp_path, monkeypatch, state):
    op, plan, who, prep = _active_capture(tmp_path, monkeypatch)
    f = op/'progress.json'
    before = json.loads(f.read_bytes())
    before['datasets']['finmind-free']['state'] = state
    migration.atomic_write_json(f, before)
    targets = {'local-openbb':'c'*64, 'okx':'c'*64}
    turn = migration.migration_retirement_turn
    attempted = []

    def capture():
        attempted.append(True)
        from scripts.snapshot_data_refresh_services import _owns_preparation
        assert not _owns_preparation(os.getpid(), op/'owner.lock')
        assert _owns_preparation(os.getpid(), op/'owner.lock', shared=True)
        assert _owns_preparation(os.getpid(), op/'progress-writer.lock')
        assert migration.migration_owner_observation(op, who) == dict(lock_held=True, process_matches=True)
        assert not migration.migration_owner_observation(op, dict(who,start_ticks=0))['process_matches']
        for scope in ({}, {'okx':'d'*64}, {'missing':'c'*64}, {'finmind-free':'c'*64},
                      dict(targets, **{'finmind-free':'c'*64})):
            with pytest.raises(PackedPublicationBusy), turn(op, plan, scope):
                pass
        with pytest.raises(PackedPublicationBusy), migration._operation_owner(op):
            pass
        with pytest.raises(PackedPublicationBusy), migration._catalog_journal(op, scoped=True):
            pass
        with turn(op, plan, targets) as (_, fence):
            with pytest.raises(PackedPublicationBusy), turn(op, plan, {'okx':'c'*64}):
                pass
            fence()
            assert json.loads(f.read_bytes()) == before
        migration.atomic_write_json(prep, {'state':'prepared'})

    assert migration._run_local_snapshot(op, prep, {'state':'preparing'}, 'b'*32,
            'finmind-free', capture, 30, state=state) == 0
    assert attempted == [True]
    assert not migration.migration_owner_observation(op, who)['lock_held']
    after = json.loads(f.read_bytes())
    assert after['datasets']['finmind-free']['state'] == 'pending'
    for name in targets:
        assert after['datasets'][name] == before['datasets'][name]
    with pytest.raises(PackedPublicationBusy), turn(op, plan, targets):
        pass
    with migration._operation_owner(op):
        with pytest.raises(PackedPublicationBusy), migration._catalog_journal(op, scoped=True):
            pass


@pytest.mark.parametrize('damage', ['plan', 'operation', 'progress-aba', 'head-aba', 'attempt', 'owner',
                                     'new-window', 'retired-control', 'wrong-target'])
def test_catalog_cut_rechecks_ticket_after_prepare(tmp_path, monkeypatch, damage):
    op, plan, owner, _ = _active_capture(tmp_path, monkeypatch, processing=True)
    target = op/'preparations/local-openbb.json'
    migration.atomic_write_json(target, {'state':'prepared'})
    turn = lambda **kw: migration.migration_retirement_turn(op, plan, {'local-openbb':'c'*64}, control=target, **kw)
    current = op.parent.parent/'current.json'
    progress = op/'progress.json'
    with migration._catalog_journal(op, scoped=True) as writer:
        with pytest.raises(PackedPublicationBusy), turn():
            pass
        with writer.prepare():
            with turn() as (ticket, fence):
                fence()
            if damage == 'new-window':
                pass
            else:
                path = {'head-aba':current, 'operation':current, 'retired-control':target,
                        'plan':op/'plan.json'}.get(damage, progress)
                original = json.loads(path.read_bytes())
                value = json.loads(path.read_bytes())
                if damage == 'attempt':
                    value['datasets']['finmind-free']['attempt_id'] = 'c'*32
                elif damage == 'operation':
                    value['operation_directory'] = str(op)+'gone'
                elif damage == 'owner':
                    value['runtime_owner']['start_ticks'] = 1
                elif damage == 'wrong-target':
                    value['datasets']['local-openbb']['manifest_sha256'] = 'd'*64
                else:
                    value['new'] = True
                migration.atomic_write_json(path, value)
                if damage.endswith('-aba'):
                    migration.atomic_write_json(path, original)
            if damage != 'new-window':
                with pytest.raises(PackedPublicationBusy), turn(expected=ticket):
                    pass
        if damage == 'new-window':
            with writer.prepare(), pytest.raises(PackedPublicationBusy), turn(expected=ticket):
                pass


def test_progress_turn_replaced_original_inode(tmp_path, monkeypatch):
    op, plan, _, _ = _active_capture(tmp_path, monkeypatch, processing=True)
    with migration._catalog_journal(op, scoped=True) as writer:
        with pytest.raises(SnapshotError, match='lock changed'), writer.prepare():
            replacement = op/'replacement'
            replacement.touch(mode=0o600)
            os.replace(replacement, op/'owner.lock')
            with pytest.raises(PackedPublicationBusy), migration.migration_retirement_turn(op, plan, {'okx':'c'*64}):
                pass


@pytest.mark.parametrize('changed', ['none', 'ticket', 'after-pin', 'live-reader'])
def test_scoped_cross_dataset_pin_release_and_real_sqlite_readback(tmp_path, monkeypatch, changed):
    from contextlib import closing
    from stockagent.data_sync import frozen_sqlite_workspace as frozen, local_migration_window
    from stockagent.data_sync import packed_object_placement, packed_retention, workspace_volume, materialized_cache

    op, plan, owner, prep = _active_capture(tmp_path, monkeypatch)
    workspace = tmp_path/'E'
    base = tmp_path/'D'
    cold = base/migration.PRIVATE_RELATIVE
    database = workspace/frozen.REGISTRY/op.name/'sqlite-snapshots'/('sqlite-'+'6'*32)/frozen.DATABASE
    stage = database.parent
    stage.mkdir(parents=True)
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute('CREATE TABLE fixture (v INTEGER)')
        conn.execute('INSERT INTO fixture VALUES (726)')
    relative = 'tasks/store.sqlite'
    digest = hashlib.sha256(database.read_bytes()).hexdigest()
    proof = dict(contract='sqlite_backup_api_consistent_state_v1', destination_connections_closed=True,
                 raw_main_wal_shm_byte_copy=False, source_relative=relative, snapshot_sha256=digest,
                 snapshot_bytes=database.stat().st_size)
    migration.atomic_write_json(stage/'snapshot.json', proof)
    migration.atomic_write_json(stage/'backup-intent.json', dict(contract='owned_sqlite_backup_intent_v1',
                                source_relative=relative, target=frozen.DATABASE))
    dataset = 'local-openbb-state-'+hashlib.sha256(relative.encode()).hexdigest()[:12]
    fixed = publish_packed_snapshot(cold, dataset, stage, node_id='test', pack_layout='source-dataset-v1',
            metadata=dict(role='private_consistent_sqlite_state', source_relative=relative, shared_export='false',
                          nas_export='false'))
    row = dict(dataset=dataset, retained_snapshot_staging=str(stage), consistent_state=proof,
               source_relative=relative, snapshot_id=fixed.manifest['snapshot_id'],
               manifest_sha256=fixed.manifest_sha256, native_backup_state='snapshot_ready')
    target = op/'preparations/local-openbb.json'
    migration.atomic_write_json(target, dict(contract=migration.CONTRACT, dataset='local-openbb',
                                           state='prepared', sqlite_states=[row]))
    retention = tmp_path/'pins'
    migration.atomic_write_json(retention/packed_retention.RESEARCH_PIN_MARKER,
                                dict(contract=packed_retention.RESEARCH_PIN_CONTRACT, schema_version=1))
    settings = dict(cold_root=str(base), mount_point=str(workspace), minimum_free_bytes=2**62)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda:settings)
    monkeypatch.setattr(workspace_volume, 'check', lambda **_:settings)
    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda:None)
    monkeypatch.setattr(local_migration_window, 'restore_waiver', lambda:None)
    monkeypatch.setattr(frozen, 'RETENTION', retention)
    monkeypatch.setattr(frozen, 'D_HISTORY', cold)
    pointer = frozen.pointer(stage)
    def refs(*a, **kw):
        if pointer.exists():
            if changed == 'live-reader':
                return ['active']
            if changed == 'after-pin':
                migration.atomic_write_json(target, json.loads(target.read_bytes()))
        return []
    monkeypatch.setattr(materialized_cache, 'process_references_many', refs)
    result = []
    def capture():
        def event(e):
            if e.get('stage') == 'waiting_D_publication_turn':
                # Hash and reconstruction finish without holding the gate.
                with migration.migration_retirement_turn(op, plan, {'okx':'c'*64}) as (_, fence):
                    fence()
                if changed == 'ticket':
                    migration.atomic_write_json(target, json.loads(target.read_bytes()))
        proof = migration.retire_historical_frozen_preparation(apply=True, progress=event)
        result.append(proof)
    assert migration._run_local_snapshot(op, prep, {'state':'preparing'}, 'b'*32,
            'finmind-free', capture, 30, state='preparing_local_controls') == 0
    assert len(result) == 1
    if changed != 'none':
        assert result[0]['state'] == 'deferred', result
        assert database.is_file() and pointer.exists() == (changed != 'ticket')
    else:
        assert result[0]['state'] == 'retired' and result[0]['D_readback'], result
        assert not database.exists() and pointer.is_file()
        output = tmp_path/'readback'
        output.mkdir()
        restored = frozen.restore(stage, proof, output)
        assert hashlib.sha256((restored/frozen.DATABASE).read_bytes()).hexdigest() == digest
    assert json.loads((op/'progress.json').read_bytes())['datasets']['finmind-free']['state'] == 'pending'


def test_scoped_catalog_rejoins_before_commit_and_releases_after_error(tmp_path, monkeypatch):
    op, plan, _, _ = _active_capture(tmp_path, monkeypatch, processing=True)
    root = op.parent.parent
    turn = lambda: migration.migration_retirement_turn(op, plan, {'okx':'c'*64})
    steps = []
    @contextmanager
    def lease():
        def rejoin():
            with pytest.raises(PackedPublicationBusy), turn():
                pass
            steps.append('rejoined')
        yield rejoin
    with migration._operation_owner(root) as version, migration._catalog_journal(op, scoped=True) as writer:
        original = lambda waiting: migration._local_census_turn(version, root/'current.json', (str(op),plan),
                 stopped=lambda:False, waiting=waiting, activity_prepare=lease)
        wrapped = writer.wrap(original)
        with wrapped(lambda: None) as commit:
            with migration._operation_owner(root) as fd, migration.migration_retirement_turn(
                    op, plan, {'okx':'c'*64}, version_fd=fd) as (_, fence):
                fence()
                steps.append('permitted')
            with pytest.raises(SnapshotError):
                writer.check()
            commit()
            writer.check()
        with pytest.raises(ValueError), wrapped(lambda: None):
            raise ValueError('fault')
        with pytest.raises(PackedPublicationBusy), turn():
            pass
        writer.check()
    assert steps == ['permitted','rejoined']


def test_progress_turn_requires_the_true_version_owner(tmp_path, monkeypatch):
    op, plan, _, _ = _active_capture(tmp_path, monkeypatch)
    version = op.parent.parent/'owner.lock'
    turn = lambda **kwargs: migration.migration_retirement_turn(op, plan, {'okx':'c'*64}, **kwargs)
    with migration._catalog_journal(op, scoped=True) as writer, writer.prepare():
        with version.open('rb') as f:
            with pytest.raises(PackedPublicationBusy), turn(version_fd=f.fileno()):
                pass
            fcntl.flock(f.fileno(),fcntl.LOCK_EX)
            with pytest.raises(PackedPublicationBusy), turn():
                pass
            with turn(version_fd=f.fileno()) as (_, fence):
                fence()
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
                with pytest.raises(PackedPublicationBusy):
                    fence()
        with turn(), pytest.raises(PackedPublicationBusy), migration._operation_owner(op.parent.parent):
            pass


def test_dead_progress_writer_loses_authority_before_final_cut(tmp_path, monkeypatch):
    op, plan, _, _ = _active_capture(tmp_path, monkeypatch, processing=True)
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if not child:
        try:
            os.close(read_fd)
            record = json.loads((op/'progress.json').read_bytes())
            record['runtime_owner'].update(migration.migration_process_identity())
            migration.atomic_write_json(op/'progress.json', record)
            with migration._catalog_journal(op, scoped=True) as writer, writer.prepare():
                os.write(write_fd, b'y')
                import signal
                signal.pause()
        finally:
            os._exit(2)
    os.close(write_fd)
    try:
        with os.fdopen(read_fd,'rb') as source:
            assert source.read(1) == b'y'
        with migration.migration_retirement_turn(op, plan, {'local-openbb':'c'*64}) as (_, fence):
            fence()
            os.kill(child, 9)
            os.waitpid(child, 0)
            child = None
            with pytest.raises(PackedPublicationBusy):
                fence()
            with pytest.raises(PackedPublicationBusy), migration._operation_owner(op):
                pass
            with pytest.raises(PackedPublicationBusy), migration._catalog_journal(op, scoped=True):
                pass
        with migration._operation_owner(op):
            pass
    finally:
        if child is not None:
            os.kill(child, 9)
            os.waitpid(child, 0)


@pytest.mark.parametrize("case", [
    "success", "uncertain_snapshot", "capacity_wait", "changed_attempt", "changed_preparation",
])
def test_local_sqlite_work_releases_cold_owner_and_retains_operation_binding(tmp_path, case):
    root = tmp_path / "dataset-versions"
    op = root / "operations" / "fixed"
    op.mkdir(parents=True)
    (root / "current.json").write_text(json.dumps({"operation_directory": str(op), "plan_sha256": "plan"}))
    status = {"state": "preparing_local_sqlite", "attempt_id": "new" if case == "changed_attempt" else "original"}
    progress = op / "progress.json"
    progress.write_text(json.dumps({"plan_sha256": "plan", "datasets": {"market": status}}))
    prep = op / "prep.json"
    expected = {"stage": "fixed"}
    prep.write_text(json.dumps({} if case == "changed_preparation" else expected))
    called = []
    def capture():
        with migration._operation_owner(root):
            with pytest.raises(migration.PackedPublicationBusy), migration._operation_owner(op):
                pass
            called.append(True)
            if case == "uncertain_snapshot":
                raise SnapshotError("snapshot failed its own integrity check")
            if case == "capacity_wait":
                raise migration.CapacityDeferred('filesystem_headroom_exhausted',
                    available_bytes=10, minimum_free_bytes=8, requested_growth_bytes=3,
                    reserved_and_requested_growth_bytes=4)
            prep.write_text(json.dumps({"stage": "snapshot_ready"}))
    migration._run_local_snapshot(op, prep, expected, "original", "market", capture, 30)
    after = json.loads(progress.read_bytes())["datasets"]["market"]
    if case == "success":
        assert called and after["state"] == "pending" and json.loads(prep.read_bytes())["stage"] == "snapshot_ready"
    elif case == "uncertain_snapshot":
        assert called and after["state"] == "waiting_retry" and after["error_type"] == "SnapshotError"
    elif case == "capacity_wait":
        wait = after["E_capacity_wait"]
        assert called and after["state"] == "waiting_retry" and after["error_type"] == "CapacityDeferred"
        assert wait["requested_growth_bytes"] == 3 and wait["reserved_and_requested_growth_bytes"] == 4
        assert wait["minimum_free_bytes"] == 8 and wait["available_bytes"] == 10
    else:
        assert not called and after == status


def test_local_control_capture_checks_enrolled_roots_and_rejects_an_unexpected_device(tmp_path, monkeypatch):
    from stockagent.data_sync import provider_workspace

    source = tmp_path/'data_finmind'
    child = source/'complement/parquet/USStockPriceMinute'
    child.mkdir(parents=True)
    (source/'status.json').write_text('{"source":"root"}')
    (child/'status.json').write_text('{"source":"enrolled child"}')
    entry = {'external_subtrees':[{'relative':child.relative_to(source).as_posix()}]}
    checked = []
    monkeypatch.setattr(provider_workspace, 'ROOT', tmp_path)
    monkeypatch.setattr(provider_workspace, 'MIGRATION_FENCE', tmp_path/'migration-fence')
    monkeypatch.setattr(provider_workspace, 'load', lambda: {'providers':{'finmind':entry}})
    monkeypatch.setattr(provider_workspace, 'check_entry', lambda *args: checked.append(args))
    roots = migration._local_control_mounts(source)
    assert checked == [('finmind', entry)] and [row[0] for row in roots] == [child, source]
    captured = migration._freeze_controls(source, tmp_path/'capture', [], local_mounts=roots)
    assert set(captured) == {'status.json', 'complement/parquet/USStockPriceMinute/status.json'}
    wrong = ((child, roots[0][1]+1, roots[0][2]), roots[1])
    with pytest.raises(SnapshotError, match='outside its fixed source mounts'):
        migration._freeze_controls(source, tmp_path/'capture', [], local_mounts=wrong)


def test_local_controls_accept_only_the_active_registered_handoff_mount(tmp_path, monkeypatch):
    from stockagent.data_sync import provider_workspace, workspace_source_handoff as handoff, workspace_volume

    source = tmp_path/'data_tw_minute'
    child = source/'research_dataset'
    child.mkdir(parents=True)
    destination = tmp_path/'e-workspace/research_dataset'
    destination.mkdir(parents=True)
    (child/'status.json').write_text('{"source":"registered working set"}')
    entry = {'state':'active', 'destination':str(destination), 'destination_inode':destination.stat().st_ino}
    monkeypatch.setattr(handoff, 'ROOT', tmp_path)
    monkeypatch.setattr(handoff, 'registered_names', lambda: (handoff.MINUTE_NAME,))
    monkeypatch.setattr(handoff, 'read_journal', lambda: entry)
    monkeypatch.setattr(workspace_volume, 'check', lambda: None)
    monkeypatch.setattr(provider_workspace, 'exact_mount', lambda path, target: (path, target) == (child, destination))
    roots = migration._local_control_mounts(source)
    assert [row[0] for row in roots] == [child, source]
    captured = migration._freeze_controls(source, tmp_path/'capture', [], local_mounts=roots)
    assert set(captured) == {'research_dataset/status.json'}
    entry['destination_inode'] += 1
    with pytest.raises(SnapshotError, match='differs from its active handoff'):
        migration._local_control_mounts(source)


def test_v19_freezes_only_the_declared_cex_summary_on_scope_upgrade(tmp_path):
    source = tmp_path/'data_bybit'
    (source/'1m').mkdir(parents=True)
    (source/'1m/download_summary.json').write_text('{"generation":1}')
    (source/'1m/arbitrary_payload.json').write_text('{"data":7}')
    captured = migration._freeze_controls(source, tmp_path/'capture', [], upgrade_from='recursive_mutable_controls_v18')
    assert set(captured) == {'1m/download_summary.json'}
    (source/'1m/download_summary.json').write_text('{"generation":2}')
    assert Path(captured['1m/download_summary.json']['path']).read_text() == '{"generation":1}'

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def tiny_metadata_scratch_capacity(monkeypatch, tmp_path):
    # Forced one-row spills exercise SQLite/binding semantics with a handful
    # of owned records, independently of the host's E enrollment and transient
    # free space. Live E admission is covered by dedicated workspace tests.
    from stockagent.data_sync import workspace_volume
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path / 'no-e-enrollment')
    native_usage = migration.shutil.disk_usage

    def usage(path):
        observed = native_usage(path)
        if Path(path) == Path('/var/tmp'):
            free = 64 * 1024**3
            return observed._replace(free=free, used=observed.total - free)
        return observed

    monkeypatch.setattr(migration.shutil, 'disk_usage', usage)


@pytest.mark.parametrize('kind', ['json', 'streamed', 'sqlite'])
def test_new_migration_captures_preserve_configured_free_space(tmp_path, monkeypatch, kind):
    # The old 5 GiB check accepted 10 GiB free and could exhaust the shared
    # 25 GiB reserve over thousands of independently bounded table captures.
    monkeypatch.setattr(migration.shutil, 'disk_usage',
                        lambda *_: SimpleNamespace(free=10 * 1024**3))
    source = tmp_path / 'data_openBB'
    source.mkdir()
    stage = tmp_path / 'private/captured'
    if kind == 'json':
        original = source / 'status.json'
        original.write_text('{"observed":-7}')
    else:
        original = source / 'openbb_l1.duckdb'
        if kind == 'sqlite':
            with sqlite3.connect(original) as connection:
                connection.execute('CREATE TABLE observations(value INTEGER)')
                connection.execute('INSERT INTO observations VALUES (-7)')
        else:
            original.write_bytes(b'closed immutable observed table')
    before = original.read_bytes()
    with pytest.raises(SnapshotError, match='scratch headroom insufficient'):
        if kind == 'sqlite':
            migration._snapshot_sqlite(original, stage, original.name)
        else:
            migration._freeze_controls(source, stage, [])
    assert original.read_bytes() == before
    assert not (stage / original.name).exists()
    assert not (stage / 'snapshot.sqlite3').exists()


@pytest.mark.parametrize('name', ['status.json', 'openbb_l1.duckdb'])
def test_complete_frozen_observations_can_resume_without_new_capacity(tmp_path, monkeypatch, name):
    source = tmp_path / 'data_openBB'
    source.mkdir()
    original = source / name
    original.write_bytes(b'{"observed":-7}' if name.endswith('.json') else b'closed table')
    stage = tmp_path / 'private/captured'
    captured = migration._freeze_controls(source, stage, [])
    original.write_bytes(b'{"observed":8}' if name.endswith('.json') else b'new current table')
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda *_: SimpleNamespace(free=0))
    assert migration._freeze_controls(source, stage, []) == captured
    assert Path(captured[name]['path']).read_bytes() != original.read_bytes()


def test_capture_headroom_uses_current_policy_and_payload_bound(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity
    monkeypatch.setattr(cache_capacity, 'load_capacity_policy',
                        lambda: {'minimum_free_bytes': 40 * 1024**3})
    monkeypatch.setattr(migration.shutil, 'disk_usage',
                        lambda *_: SimpleNamespace(free=41 * 1024**3))
    migration._require_capture_headroom(tmp_path, 1)
    with pytest.raises(SnapshotError, match='minimum_free=42949672960'):
        migration._require_capture_headroom(tmp_path, 1024**3)


def test_e_capture_headroom_uses_physical_volume_and_e_reserve(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity, workspace_volume
    enrollment = tmp_path / 'enrollment.json'
    enrollment.touch()
    workspace = tmp_path / 'e-workspace'
    workspace.mkdir()
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {
        'mount_point': str(workspace), 'minimum_free_bytes': 64 * 1024**3})
    monkeypatch.setattr(cache_capacity, 'load_capacity_policy',
                        lambda: {'minimum_free_bytes': 25 * 1024**3})
    monkeypatch.setattr(Path, 'is_mount', lambda path: path == Path('/mnt/e'))
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda path: SimpleNamespace(
        free=(60 if Path(path) == Path('/mnt/e') else 800) * 1024**3))
    with pytest.raises(migration.CapacityDeferred, match='source_workspace_backing_headroom_exhausted') as wait:
        migration._require_capture_headroom(workspace, 1)
    assert wait.value.details['minimum_free_bytes'] == 64 * 1024**3
    assert wait.value.details['available_bytes'] == 60 * 1024**3
    assert wait.value.details['requested_growth_bytes'] == wait.value.details['reserved_and_requested_growth_bytes']


def test_catalog_growth_keeps_e_target_during_pending_retries(monkeypatch):
    from stockagent.data_sync import completed_forward_capacity, packed_object_placement, workspace_volume

    gib = 1024**3
    workspace, cold = Path('/srv/stockagent-workspace'), Path('/srv/stockagent-packed')
    config = {'mount_point': str(workspace), 'cold_root': str(cold), 'minimum_free_bytes': 64*gib}
    policy = {'workspace_root': str(workspace), 'cold_root': str(cold), 'cold_residency':'D',
              'reserve_bytes':64*gib, 'workspace_headroom':{'available_bytes':96*gib,'requested_at_epoch':1}}
    monkeypatch.setattr(workspace_volume,'configuration',lambda:config)
    monkeypatch.setattr(packed_object_placement,'load_policy',lambda:policy)
    monkeypatch.setattr(Path,'is_mount',lambda p:p in {workspace,Path('/mnt/e')})
    monkeypatch.setattr(completed_forward_capacity,'capacity_status',lambda *a,**k:{'reserved_growth_bytes':gib})
    available = {workspace:100*gib,Path('/mnt/e'):102*gib,cold:300*gib}
    monkeypatch.setattr(migration.shutil,'disk_usage',lambda p:SimpleNamespace(free=available[Path(p)]))
    assert workspace_volume.catalog_write_reserve(config) == 96*gib
    assert migration._source_workspace_pack_budget() < 3*gib
    row = {'error_type':'CapacityDeferred','E_capacity_wait':{
        'requested_growth_bytes':gib,'minimum_free_bytes':64*gib}}
    entry = {'dataset':'finmind-free','source':str(workspace/'data_finmind')}
    available[Path('/mnt/e')] = 97*gib
    assert migration._source_precondition_wait(entry,row,{},retry_seconds=60,cold=cold)
    assert row['E_capacity_wait']['minimum_free_bytes'] == 96*gib
    available[Path('/mnt/e')] = 98*gib
    assert not migration._source_precondition_wait(entry,row,{},retry_seconds=60,cold=cold)
    assert 'E_capacity_wait' not in row
    policy['cold_residency'] = 'tiered'
    assert workspace_volume.catalog_write_reserve(config) == 64*gib

    # E has room for several waves while D can initially admit only two GiB.
    monkeypatch.setattr(Path, 'is_mount', lambda p: p in {workspace, cold, Path('/mnt/e')})
    monkeypatch.setattr(migration, '_source_cold_minimum', lambda _cold: 32*gib)
    available.update({workspace:200*gib, Path('/mnt/e'):200*gib, cold:34*gib})
    assert gib < migration._source_workspace_pack_budget() < 2*gib
    available[cold] = 31*gib
    assert migration._source_workspace_pack_budget() == 256*1024**2
    def busy(*args, **kwargs):
        raise migration.CapacityDeferred('namespace_lock_busy')
    monkeypatch.setattr(completed_forward_capacity, 'capacity_status', busy)
    # A brief ledger collision cannot cause an unbounded first batch.
    assert migration._source_workspace_pack_budget() == 256*1024**2


def test_joint_runway_does_not_count_unfunded_or_leased_bytes():
    from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES
    gib = 1024**3
    def query(free, reserved, writable):
        return migration.source_pack_runway(e_free=free*gib, e_floor=16*gib, reserved=reserved*gib,
                                             d_writable=writable*gib)
    assert query(125, 0, 0)['funded_pack_bytes'] == 0
    assert query(125, 109, 32)['funded_pack_bytes'] == 0
    assert 37*gib < query(125, 0, 38)['funded_pack_bytes'] < 38*gib
    small = query(20, 3, 38)
    assert small['funded_pack_bytes'] == small['E_pack_staging_bytes']
    for size, fits in [(small['funded_pack_bytes'], True), (small['funded_pack_bytes']+1, False)]:
        assert (migration._source_workspace_growth(size) + CONTROL_HEADROOM_BYTES <= gib) == fits
    with pytest.raises(ValueError):
        query(125, -1, 32)


def test_staging_retries_only_pre_write_ledger_contention(tmp_path, monkeypatch):
    events, starts, sleeps = [], [], []
    @contextmanager
    def enter(directory, payload):
        starts.append(payload)
        if len(starts) <= 2:
            raise migration.CapacityDeferred('namespace_lock_busy')
        yield 17
    monkeypatch.setattr(migration, '_source_workspace_write', enter)
    monkeypatch.setattr(migration.time, 'sleep', sleeps.append)
    with pytest.raises(migration.CapacityDeferred, match='namespace_lock_busy'):
        with migration._catalog_staging_turn(tmp_path, 7, wait_seconds=30, stopped=lambda:False,
                                              progress=events.append) as growth:
            assert growth == 17
            raise migration.CapacityDeferred('namespace_lock_busy')
    assert starts == [7, 7, 7] and sleeps == [1, 2]
    assert [e['stage'] for e in events] == ['waiting_E_reservation_lock']*2
    starts.clear()
    with pytest.raises(migration.CapacityDeferred):
        with migration._catalog_staging_turn(tmp_path, 7, wait_seconds=0, stopped=lambda:False, progress=None):
            pytest.fail('no lease')
    assert starts == [7]


@pytest.mark.parametrize('has_ram, expected_headroom_mib, failure, failed_budget_gib, allowed, keep_ram', [
    (True, 0, 'metadata', None, True, True),
    (False, 0, 'metadata', None, False, False),
    (True, -1, 'metadata', None, False, False),
    (True, 0, 'metadata', 0, True, True),
    (True, 0, 'metadata', 18, True, True),
    (True, 0, 'metadata', 36, False, False),
    (True, -1, 'checkpoint_read', None, True, True),
    (False, -1, 'checkpoint_read', None, False, False),
    (True, -1, 'checkpoint_read', 36, False, False),
    (True, -1, 'legacy_checkpoint_read', 36, True, True),
    (True, 0, 'old_sealed_hints_full', 36, True, True),
    (True, 0, 'current_sealed_hints_full', 36, False, False),
    (False, 0, 'old_sealed_hints_full', 36, False, False),
    (True, 0, 'remounted_anchor', 36, True, True),
    (False, 0, 'remounted_anchor', 36, False, False),
    (True, 0, 'same_anchor_retried', 36, False, False),
    (True, -1, 'checkpoint_seal', None, False, False),
    (True, -1, 'encode_inventory', None, True, False),
    (False, -1, 'encode_inventory', None, False, False),
    (True, 1, 'legacy_capacity', None, True, True),
    (True, 1, 'legacy_rechecked', None, False, False),
    (True, -1, 'legacy_capacity', None, False, False),
    (True, 127, 'payload', None, False, True),
    (True, 128, 'payload', None, True, True),
    (False, 128, 'payload', None, True, False),
])
def test_finmind_metadata_pressure_can_use_ram_without_spending_e_reserve(
        tmp_path, monkeypatch, has_ram, expected_headroom_mib, failure, failed_budget_gib, allowed, keep_ram):
    from stockagent.data_sync import completed_forward_capacity, packed_snapshots, packed_sqlite_delta, workspace_volume

    floor = 64*1024**3
    cold = Path('/srv/stockagent-packed')
    workspace = tmp_path/'native-e'
    required_by_other_source = 128*1024**2
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {
        'mount_point':str(workspace), 'minimum_free_bytes':floor})
    monkeypatch.setattr(Path, 'is_mount', lambda path: path in {workspace, Path('/mnt/e')})
    monkeypatch.setattr(completed_forward_capacity, 'capacity_status', lambda *_a, **_kw: {
        'reserved_growth_bytes': required_by_other_source})
    monkeypatch.setattr(packed_snapshots, 'finmind_metadata_ram_ready', lambda: has_ram)
    monkeypatch.setattr(packed_sqlite_delta, 'tmpfs_stage', lambda _limit: tmp_path if has_ram else None)
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda path: SimpleNamespace(
        free=256*1024**3 if Path(path) == cold
        else floor+required_by_other_source+expected_headroom_mib*1024**2))
    metadata_bound = {'requested_growth_bytes':4*1024**3, 'minimum_free_bytes':floor}
    if failure == 'payload':
        row = {'error_type':'CapacityDeferred', 'E_capacity_wait':{
            'requested_growth_bytes':128*1024**2, 'minimum_free_bytes':floor},
            'E_metadata_ram_admission':metadata_bound}
    else:
        row = {'error_type':'MetadataWorkspaceCapacity', 'E_capacity_wait':metadata_bound}
        phases = {'checkpoint_read': 'reading_source_census_checkpoint',
                  'legacy_checkpoint_read': 'reading_source_census_checkpoint',
                  'checkpoint_seal': 'sealing_source_census_checkpoint',
                  'encode_inventory': 'committing_complete_inventory'}
        if failure in phases:
            row['error_type'] = 'CapacityDeferred'
            metadata_bound['workspace_phase'] = phases[failure]
        if failure in {'legacy_capacity', 'legacy_rechecked'}:
            row.update(error_type='CapacityDeferred', installed_D_seal={'bytes': 50},
                       legacy_workspace_ram_probed=failure == 'legacy_rechecked')
    if failed_budget_gib is not None:
        row.update(error_type='OperationalError', volatile_metadata_limit_reached=True)
        if failure != 'legacy_checkpoint_read':
            row['volatile_metadata_allocation_version'] = packed_snapshots.FINMIND_METADATA_ALLOCATION_VERSION
        if failure in {'old_sealed_hints_full', 'current_sealed_hints_full'}:
            row.update(error_phase='loading_sealed_pack_hints', sqlite_error_code=13)
        if failure == 'old_sealed_hints_full':
            row['volatile_metadata_allocation_version'] = packed_snapshots.FINMIND_METADATA_ALLOCATION_VERSION - 1
        if failed_budget_gib > 0:
            row['volatile_metadata_exhausted_bytes'] = failed_budget_gib * 1024**3
    if failure in {'remounted_anchor', 'same_anchor_retried'}:
        from stockagent.data_sync.finmind_history_reader import MOUNT_PROOF, STATE

        anchor = 'a'*64
        status = workspace/'migration'/STATE
        status.mkdir(mode=0o700, parents=True)
        fixed = {'manifest_sha256': anchor, 'snapshot_id': 'original'}
        (status/'progress.json').write_text(json.dumps({**fixed, 'contract': STATE,
            'phase': 'waiting_reader_cutover', 'independent_full_recovery_verified': True}))
        (status/'reader-index-recovery.json').write_text(json.dumps({**fixed,
            'contract': MOUNT_PROOF+'.progress', 'state': 'verified'}))
        if failure == 'same_anchor_retried':
            row['volatile_metadata_retry_anchor'] = anchor
    entry = {'dataset':'finmind-free', 'source':str(tmp_path/'data_finmind')}
    assert migration._source_precondition_wait(entry, row, {},
                                               retry_seconds=60, cold=cold) is not allowed
    assert ('E_metadata_ram_admission' in row) is keep_ram
    if keep_ram:
        assert row['E_metadata_ram_admission'] == metadata_bound
        if failure == 'remounted_anchor':
            assert row['volatile_metadata_retry_anchor'] == anchor
    if failure == 'legacy_capacity' and allowed:
        assert row['legacy_workspace_ram_probed'] is True
    assert ('E_capacity_wait' in row) is not allowed


@pytest.mark.parametrize(('dataset', 'free_delta', 'ram', 'event', 'allowed'), [
    ('finmind-free', 0, True, 'tagged', True),
    ('finmind-free', -1, True, 'tagged', True),
    ('finmind-free', 0, False, 'tagged', False),
    ('local-openbb', 0, True, 'tagged', False),
    ('finlab-research', 0, True, 'matching', True),
    ('finlab-research', 0, True, 'older', False),
])
def test_private_small_pack_retry_can_encode_without_E_allocation(
        tmp_path, monkeypatch, dataset, free_delta, ram, event, allowed):
    from stockagent.data_sync import completed_forward_capacity, packed_snapshots, packed_sqlite_delta, workspace_volume

    floor = 96 * 1024**3
    cold = Path('/srv/stockagent-packed')
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {
        'mount_point': str(tmp_path), 'minimum_free_bytes': floor})
    monkeypatch.setattr(Path, 'is_mount', lambda path: path in {tmp_path, Path('/mnt/e')})
    monkeypatch.setattr(completed_forward_capacity, 'capacity_status', lambda *_a, **_kw: {
        'reserved_growth_bytes': 1024**2})
    monkeypatch.setattr(packed_sqlite_delta, 'tmpfs_stage', lambda _limit: tmp_path if ram else None)
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda path: SimpleNamespace(
        free=256 * 1024**3 if path in {cold, Path('/mnt/e')} else floor + free_delta))
    required = (migration._source_workspace_growth(packed_snapshots.VOLATILE_SOURCE_PACK_BYTES)
                + completed_forward_capacity.CONTROL_HEADROOM_BYTES)
    row = {'attempt_id': 'a'*32, 'error_type': 'CapacityDeferred', 'E_capacity_wait': {
        'minimum_free_bytes': floor, 'requested_growth_bytes': required}}
    if event == 'tagged':
        row['E_capacity_wait']['workspace_phase'] = 'packing_changed_small_files'
    else:
        (tmp_path/f'{dataset}.json').write_text(json.dumps({
            'dataset': dataset, 'attempt_id': 'a'*32 if event == 'matching' else 'b'*32,
            'stage': 'packing_changed_small_files', 'acceptance': False}))
    source = packed_snapshots.VOLATILE_PRIVATE_PACK_ROOTS.get(dataset, 'data_openBB')
    entry = {'dataset': dataset, 'source': str(tmp_path/source)}
    assert migration._source_precondition_wait(entry, row, {}, retry_seconds=60, cold=cold,
                                               publication_dir=tmp_path) is not allowed
    assert ('E_capacity_wait' in row) is not allowed


@pytest.mark.parametrize('dataset,allowed', [
    ('binance', True), ('okx', True), ('local-tw-index-derivatives-ticks', True),
    ('finlab-research', True), ('local-tw-public', True), ('local-tw-minute', True), ('other', False),
])
@pytest.mark.parametrize('checkpoint', [False, True])
def test_local_history_metadata_wait_can_resume_without_writing_E(tmp_path, monkeypatch, dataset, allowed, checkpoint):
    from stockagent.data_sync import completed_forward_capacity, packed_snapshots, workspace_volume

    cold = Path('/srv/stockagent-packed')
    floor = 64 * 1024**3
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {
        'mount_point':str(tmp_path), 'minimum_free_bytes':floor})
    monkeypatch.setattr(Path, 'is_mount', lambda path: path in {tmp_path, Path('/mnt/e')})
    monkeypatch.setattr(completed_forward_capacity, 'capacity_status', lambda *_a, **_kw: {'reserved_growth_bytes': 0})
    monkeypatch.setattr(packed_snapshots, '_metadata_ram_ready', lambda _limit: True)
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda path: SimpleNamespace(
        free=2*floor if Path(path) == cold else floor - 1024**2))
    wait = {'minimum_free_bytes': floor, 'requested_growth_bytes': 128*1024**2}
    if checkpoint:
        row = {'error_type': 'CapacityDeferred', 'E_capacity_wait': {
            **wait, 'workspace_phase': 'reading_source_census_checkpoint',
        }}
    else:
        row = {'error_type': 'MetadataWorkspaceCapacity', 'E_capacity_wait': wait}
    entry = {'dataset': dataset, 'source': str(tmp_path/'source')}
    assert migration._source_precondition_wait(entry, row, {}, retry_seconds=60, cold=cold) is not allowed
    assert ('E_metadata_ram_admission' in row) is allowed

    payload_wait = {'error_type': 'CapacityDeferred', 'E_capacity_wait': wait,
                    'E_metadata_ram_admission': wait}
    assert migration._source_precondition_wait(entry, payload_wait, {}, retry_seconds=60, cold=cold)

    lookup_wait = {'error_type': 'WorkspaceHeadroom', 'E_capacity_wait': {
        'minimum_free_bytes': floor, 'requested_growth_bytes': 0,
    }, 'E_metadata_ram_admission': wait}
    assert migration._source_precondition_wait(entry, lookup_wait, {}, retry_seconds=60, cold=cold) is not allowed
    assert lookup_wait.get('E_metadata_ram_admission') == wait
    assert ('E_capacity_wait' in lookup_wait) is not allowed


@pytest.mark.parametrize('guest,physical', [(63, 90), (90, 63)])
def test_initial_E_spill_wait_preserves_measured_capacity(tmp_path, monkeypatch, guest, physical):
    from stockagent.data_sync import packed_metadata, workspace_volume

    gib = 1024**3
    enrolled = tmp_path/'enrollment.json'
    enrolled.touch()
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrolled)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {
        'mount_point':str(tmp_path), 'minimum_free_bytes':64*gib})
    monkeypatch.setattr(workspace_volume, 'check', lambda **_: {'physical_free_bytes':physical*gib})
    monkeypatch.setattr(workspace_volume.os, 'statvfs', lambda _: SimpleNamespace(
        f_bavail=guest*gib//4096, f_frsize=4096))
    with pytest.raises(workspace_volume.WorkspaceHeadroom) as denied:
        workspace_volume.admit(1024)
    row = {}
    migration._record_e_capture_wait(row, denied.value)
    assert row['E_capacity_wait']['available_bytes'] == 63*gib
    assert row['E_capacity_wait']['minimum_free_bytes'] == 64*gib
    assert row['E_capacity_wait']['requested_growth_bytes'] == 1024
    with pytest.raises(packed_metadata.MetadataWorkspaceCapacity) as scratch:
        packed_metadata._metadata_scratch_location()
    assert scratch.value.available_bytes == 63*gib
    assert scratch.value.requested_growth_bytes == 4096


def test_catalog_seal_handoff_drops_D_budget_and_preserves_finished_ram_plan(tmp_path, monkeypatch):
    from stockagent.data_sync import packing_checkpoint

    attempt = 'a'*32
    dataset = 'finmind-free'
    entry = {'dataset':dataset, 'publish':False}
    row = {'attempt_id':attempt, 'state':'waiting_retry', 'pending_D_object_bytes':20, 'retry_at_unix':100}
    installed = {'encoded_sha256':'c'*64, 'bytes':20, 'attempt_id':attempt}
    plan = {'requested_growth_bytes':100, 'minimum_free_bytes':200}
    path = tmp_path/'attempts'/dataset/(attempt+'.json')
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({**row, 'finished_at_utc':'2026-11-27T00:00:00Z',
                                'E_metadata_ram_admission':plan}))
    cold = Path('/srv/stockagent-packed')
    assert not migration._release_installed_D_budget(tmp_path, cold, entry, row)
    assert row['pending_D_object_bytes'] == 20

    def verify(directory, authority, source, attempt_id, size):
        assert (directory, authority, source, attempt_id, size) == (
            tmp_path, cold/migration.PRIVATE_RELATIVE, dataset, attempt, 20)
        return installed

    monkeypatch.setattr(packing_checkpoint, 'installed_catalog_seal', verify)
    assert migration._release_installed_D_budget(tmp_path, cold, entry, row)
    assert 'pending_D_object_bytes' not in row
    assert row['installed_D_seal'] == installed
    assert row['E_metadata_ram_admission'] == plan
    assert row['retry_at_unix'] == 0


def test_funded_seal_has_one_install_turn_without_rescanning(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from stockagent.data_sync import archive_capacity_recovery, packing_checkpoint

    cold = Path('/srv/stockagent-packed')
    dataset, attempt = 'finmind-free', 'a'*32
    entry = {'dataset':dataset, 'publish':False}
    row = {'attempt_id':attempt, 'state':'waiting_retry', 'pending_D_object_bytes':20,
           'pending_D_object_sha256':'b'*64}
    status = tmp_path/'sealed-installs'/(dataset+'.json')
    status.parent.mkdir()
    status.write_text(json.dumps({'contract':packing_checkpoint.CATALOG_SEAL_CONTRACT,
        'dataset':dataset, 'attempt_id':attempt, 'state':'waiting', 'total_bytes':20,
        'expected_encoded_sha256':'b'*64, 'reason':'physical_capacity'}))
    wake = []
    monkeypatch.setattr(archive_capacity_recovery, 'wake_consumer', wake.append)
    monkeypatch.setattr(migration, '_source_cold_minimum', lambda _: 100)
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=100))
    check = migration._yield_to_prepared_catalog_seal
    assert not check(tmp_path, cold, entry, row, now=1000)
    assert not wake
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=100_000))
    assert not check(tmp_path, cold, entry, {**row, 'attempt_id':'c'*32}, now=1001)
    assert not check(tmp_path, cold, entry, {**row, 'pending_D_object_sha256':'c'*64}, now=1001)
    assert check(tmp_path, cold, entry, row, now=1001)
    assert row['retry_at_unix'] == 1016
    assert check(tmp_path, cold, entry, row, now=1060)
    assert not check(tmp_path, cold, entry, row, now=1181)
    assert not check(tmp_path, cold, entry, row, now=1300)
    assert wake == ['stockagent-prepared-stream-install.service']


def test_legacy_writer_wait_reconciles_its_own_seal_after_an_older_sized_reservation(tmp_path,monkeypatch):
    from stockagent.data_sync import packing_checkpoint
    cold = Path('/srv/stockagent-packed')
    entry = {'dataset':'local-bybit','publish':False}
    row = {'state':'waiting_retry','attempt_id':'a'*32,'error_type':'PackedPublicationBusy',
           'error':'publication owner busy: cold-install-write-owner.lock','pending_D_object_bytes':12}
    proof = {'encoded_sha256':'b'*64,'bytes':10,'attempt_id':row['attempt_id']}
    def verified(_dir,_cold,_dataset,attempt,size,*,expected_sha256=None):
        return proof if (attempt == proof['attempt_id'] and size in (None,10)
                         and expected_sha256 in (None, proof['encoded_sha256'])) else None
    monkeypatch.setattr(packing_checkpoint,'installed_catalog_seal',verified)
    other = {**row,'pending_D_object_bytes':10,'pending_D_object_sha256':'c'*64}
    assert not migration._release_installed_D_budget(tmp_path,cold,entry,other)
    assert migration._release_installed_D_budget(tmp_path,cold,entry,row)
    assert row['installed_D_seal']==proof and row['superseded_D_reservation']['bytes']==12
    assert not migration._release_installed_D_budget(tmp_path,cold,entry,row)


@pytest.mark.parametrize(('refresh', 'name'),
                         [(False, 'local-openbb'), (True, 'local-openbb'), (True, 'news-training-local'),
                          (True, 'news-fulltext-local')])
def test_pressure_retires_active_prepared_sqlite_only_after_final_layout(tmp_path, monkeypatch, refresh, name):
    from stockagent.data_sync import frozen_sqlite_workspace, packed_object_placement, workspace_volume

    cold = tmp_path / 'cold'
    operations = tmp_path / 'control/operations'
    workspace = tmp_path / 'work'
    entry = {'dataset': name, 'publish': False}
    plan_sha = migration._identity({'catalog': [entry], 'policy': {}})
    operation = operations / (plan_sha[:16] + '-' + 'a'*32)
    (operation / 'preparations').mkdir(parents=True)
    stage = workspace / frozen_sqlite_workspace.REGISTRY / operation.name / 'sqlite-snapshots/sqlite-test'
    stage.mkdir(parents=True)
    (stage / frozen_sqlite_workspace.DATABASE).write_bytes(b'owned frozen copy')
    state = {'retained_snapshot_staging': str(stage), 'snapshot_id': 'pinned',
             'dataset': name+'-state-fixed', 'manifest_sha256': 'b'*64,
             'native_backup_state': 'snapshot_ready'}
    (operations.parent / 'current.json').write_text(json.dumps({'operation_directory': str(operation),
                                                                'plan_sha256': plan_sha}))
    (operation / 'plan.json').write_text(json.dumps({'contract': migration.CONTRACT,
        'plan_sha256': plan_sha, 'catalog': [entry], 'policy': {}}))
    scope = operation
    if refresh:
        previous = operation/'freshness-history'/name/('e'*64+'.json')
        previous.parent.mkdir(parents=True)
        previous.write_text('{}')
        scope = previous.with_suffix('')
        (scope/'preparations').mkdir(parents=True)
        (operation/'progress.json').write_text(json.dumps({'contract': migration.CONTRACT,
            'plan_sha256':plan_sha, 'datasets':{name:{'domain':'host_private','state':'waiting_retry',
                **({'error':'source changed while packing'} if name == 'news-fulltext-local'
                   else {'E_capacity_wait':{}}), 'freshness_refresh': {
                'contract':'stockagent.whole_root_refresh.v1', 'previous_receipt':str(previous)}}}}))
    (scope/'preparations'/(name+'.json')).write_text(json.dumps({'contract': migration.CONTRACT,
        'dataset': name, 'state': 'preparing' if refresh else 'prepared', 'sqlite_states': [state]}))
    config = {'cold_root': str(cold), 'mount_point': str(workspace), 'minimum_free_bytes': 2**62}
    monkeypatch.setattr(migration, 'MIGRATION_OPERATIONS', operations)
    monkeypatch.setattr(frozen_sqlite_workspace, 'D_HISTORY', cold / migration.PRIVATE_RELATIVE)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: config)
    monkeypatch.setattr(workspace_volume, 'check', lambda *, c: c)
    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda: None)
    monkeypatch.setattr(migration, 'resolve_packed_snapshot_id', lambda *_: SimpleNamespace(
        manifest_sha256=state['manifest_sha256'], manifest={}))
    retired = []
    def retire(path, row, *, apply, **_):
        retired.append((path, row, apply))
        return {'state': 'retired'}
    monkeypatch.setattr(frozen_sqlite_workspace, 'retire_loose_cold_copy', retire)
    monkeypatch.setattr(migration, '_sqlite_archive_layout_confirmed', lambda *_: False)
    assert migration.retire_historical_frozen_preparation(apply=True)['state'] == 'no_recoverable_duplicate'
    assert not retired
    monkeypatch.setattr(migration, '_sqlite_archive_layout_confirmed', lambda *_: True)
    if refresh:
        with migration._operation_owner(operation):
            decision = migration.retire_historical_frozen_preparation(apply=True)
            assert decision['state'] == 'deferred'
            assert decision['deferred_error_counts'] == {'PackedPublicationBusy': 1}
            assert not retired
    assert migration.retire_historical_frozen_preparation(apply=True)['state'] == 'retired'
    assert retired == [(stage, state, True)]


def test_production_private_preparation_uses_e_and_retires_only_after_recovery(setup, monkeypatch):
    from stockagent.data_sync import materialized_cache, workspace_volume
    repo, _, entries, args, _ = setup
    operations = repo.parent / 'operations'
    operation = operations / ('a' * 16 + '-' + 'b' * 32)
    args.migration_state = operation
    args.retire_staging = True
    enrollment = repo.parent / 'enrollment.json'
    enrollment.touch()
    workspace = repo.parent / 'e-migration'
    workspace.mkdir()
    monkeypatch.setattr(migration, 'MIGRATION_OPERATIONS', operations)
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(workspace_volume, 'admit', lambda *_: {})
    monkeypatch.setattr(workspace_volume, 'path', lambda kind, create=False: workspace)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_: [])
    source = Path(entries[1]['source'])
    (source / 'status.json').write_text('{"cursor":1}')
    with sqlite3.connect(source / 'state.sqlite3') as database:
        database.execute('CREATE TABLE observed(value)')
        database.execute('INSERT INTO observed VALUES(3)')
    result = migration.migrate_catalog(repo, args, [entries[1]])
    row = result['datasets']['private']
    assert row['state'] == 'verified', row
    assert row['owned_scratch_retirement']['state'] == 'retired'
    prepared = json.loads((operation / 'preparations/private.json').read_bytes())
    scratch = workspace / 'dataset-versions' / operation.name
    assert Path(prepared['controls_staging']).is_relative_to(scratch / 'controls')
    assert Path(prepared['sqlite_states'][0]['retained_snapshot_staging']).is_relative_to(
        scratch / 'sqlite-snapshots')
    assert (source / 'status.json').exists() and (source / 'state.sqlite3').exists()
    assert json.loads(Path(row['recovery_receipt']).read_bytes())['full_original_file_reconstruction_verified']


def test_private_preparation_keeps_old_c_binding_when_e_is_enrolled(setup, monkeypatch):
    from stockagent.data_sync import workspace_volume
    repo, cold, entries, args, policy = setup
    operations = repo.parent / 'operations'
    args.migration_state = operations / ('c' * 16 + '-' + 'd' * 32)
    monkeypatch.setattr(migration, 'MIGRATION_OPERATIONS', operations)
    enrollment = repo.parent / 'not-yet-enrolled.json'
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    source = Path(entries[1]['source'])
    (source / 'status.json').write_text('{"cursor":1}')
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id='test')
    before = migration._private_preparation(entries[1], args, source, private, policy)
    assert Path(before['controls_staging']).is_relative_to(args.migration_state / 'controls')
    enrollment.touch()
    monkeypatch.setattr(workspace_volume, 'path', lambda *_a, **_k: pytest.fail('existing binding changed'))
    after = migration._private_preparation(entries[1], args, source, private, policy)
    assert after == before


def test_sqlite_preparation_resumes_with_real_values_after_the_separate_capture(setup, tmp_path, monkeypatch):
    # Only the SQLite capture is scheduled in this fixture. The following
    # control capture uses the ordinary synchronous path on the test volume.
    monkeypatch.setattr(migration, "_local_control_path", lambda *_: False)
    _, cold, entries, args, policy = setup
    op = tmp_path/'coordinator/operations/fixed'
    op.mkdir(parents=True)
    args.migration_state, args.snapshot_attempt_id, args.retry_seconds = op, 'original', 10
    jobs = []
    args.schedule_local_snapshot = jobs.append
    entry = entries[1]
    name, source = entry['dataset'], Path(entry['source'])
    (op.parent.parent/'current.json').write_text(json.dumps({'operation_directory':str(op),'plan_sha256':'plan'}))
    (op/'progress.json').write_text(json.dumps({'plan_sha256':'plan','datasets':{
        name:{'state':'preparing_local_sqlite','attempt_id':'original'}}}))
    with sqlite3.connect(source/'state.sqlite3') as db:
        db.execute('CREATE TABLE original(value)')
        db.execute('INSERT INTO original VALUES(-7)')
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id='test')
    monkeypatch.setattr(migration,'_local_snapshot_path',lambda *_:True)
    with migration._operation_owner(op.parent.parent), migration._operation_owner(op), pytest.raises(migration._LocalSnapshotScheduled):
        migration._private_preparation(entry, args, source, private, policy)
    assert len(jobs) == 1 and jobs[0]() == 0
    row = json.loads(migration._preparation_path(args,name).read_bytes())['sqlite_states'][0]
    with sqlite3.connect(Path(row['retained_snapshot_staging'])/'snapshot.sqlite3') as db:
        assert db.execute('PRAGMA quick_check').fetchall()==[('ok',)]
        assert db.execute('SELECT value FROM original').fetchall()==[(-7,)]
    monkeypatch.setattr(migration,'_snapshot_sqlite',lambda *a,**kw:pytest.fail('repeated captured SQLite'))
    result = migration._private_preparation(entry,args,source,private,policy)
    assert result['sqlite_states'][0]['consistent_state']==row['consistent_state']
    assert result['sqlite_states'][0]['snapshot_id'] and len(jobs)==1


def test_control_preparation_reuses_original_files_without_holding_cold_owner(setup, tmp_path, monkeypatch):
    _, cold, entries, args, policy = setup
    root = tmp_path / 'version-owner'
    op = root / 'operations' / 'fixed'
    op.mkdir(parents=True, exist_ok=True)
    args.migration_state, args.snapshot_attempt_id, args.retry_seconds = op, 'original', 10
    jobs = []
    args.schedule_local_snapshot = jobs.append
    entry = entries[1]
    name, source = entry['dataset'], Path(entry['source'])
    (source / 'status.json').write_text('{"value":1}')
    (source / 'history.json').write_text('{"new":3}')
    (root / 'current.json').write_text(json.dumps({'operation_directory': str(op), 'plan_sha256': 'plan'}))
    progress = op / 'progress.json'
    progress.write_text(json.dumps({'plan_sha256': 'plan', 'datasets': {
        name: {'state': 'preparing_local_controls', 'attempt_id': 'original'}}}))
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id='test')
    monkeypatch.setattr(migration, '_local_control_path', lambda *_: True)
    with migration._operation_owner(root), migration._operation_owner(op):
        with pytest.raises(migration._LocalSnapshotScheduled) as scheduled:
            migration._private_preparation(entry, args, source, private, policy)
    assert scheduled.value.state == 'preparing_local_controls' and len(jobs) == 1
    prep = migration._preparation_path(args, name)
    staging = Path(json.loads(prep.read_bytes())['controls_staging'])
    staging.mkdir(parents=True, mode=0o700)
    staging.with_suffix(".intent.json").write_text(json.dumps({
        'contract': migration.CONTROL_SCOPE, 'source': str(source), 'excluded': []}))
    (staging / 'status.json').write_text('{"value":0}')

    freeze = migration._freeze_controls
    def check_lock(*a, **kw):
        with migration._operation_owner(root):
            with pytest.raises(migration.PackedPublicationBusy), migration._operation_owner(op):
                pass
            return freeze(*a, **kw)
    monkeypatch.setattr(migration, '_freeze_controls', check_lock)
    assert jobs[0]() == 0
    assert json.loads(progress.read_bytes())['datasets'][name]['state'] == 'pending'
    record = json.loads(prep.read_bytes())
    assert record['control_scope'] == migration.CONTROL_SCOPE
    assert Path(record['controls']['status.json']['path']).read_text() == '{"value":0}'
    assert Path(record['controls']['history.json']['path']).read_text() == '{"new":3}'
    monkeypatch.setattr(migration, '_freeze_controls', freeze)
    after = migration._private_preparation(entry, args, source, private, policy)
    assert after['controls'] == record['controls'] and len(jobs) == 1


def test_prepared_sqlite_follows_exact_repack_without_backing_up_live_database_again(setup, tmp_path, monkeypatch):
    from test_dataset_migration_freshness import _source_hashed_repack
    repo, cold, entries, args, policy = setup
    entry = entries[1]
    source = Path(entry['source'])
    database = source/'state.sqlite3'
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE observations(value INTEGER)')
        db.execute('INSERT INTO observations VALUES(7)')
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id='test')
    before = migration._private_preparation(entry, args, source, private, policy)
    old = before['sqlite_states'][0]
    fixed = migration.resolve_packed_snapshot_id(private, old['dataset'], old['snapshot_id'])
    workspace = tmp_path/'repack-E'
    result, _ = _source_hashed_repack(workspace, private, old['dataset'], fixed, monkeypatch, private=True)
    fixed.manifest_path.unlink()
    with sqlite3.connect(database) as db:
        db.execute('INSERT INTO observations VALUES(99)')
    monkeypatch.setattr(migration, '_repack_evidence_workspace', lambda: workspace)
    monkeypatch.setattr(migration, '_snapshot_sqlite', lambda *_a, **_kw: pytest.fail('frozen database backed up again'))
    after = migration._private_preparation(entry, args, source, private, policy)
    new = after['sqlite_states'][0]
    assert new['consistent_state'] == old['consistent_state']
    assert new['retained_snapshot_staging'] == old['retained_snapshot_staging']
    assert new['manifest_sha256'] == result['new_manifest_sha256']
    assert new['physical_repack_rebindings'][0]['previous_manifest_sha256'] == old['manifest_sha256']
    assert migration._private_preparation(entry, args, source, private, policy) == after


def test_private_control_freeze_uses_observed_size_and_complete_original_bytes(tmp_path, monkeypatch):
    import os
    source = tmp_path / 'source'
    source.mkdir()
    expected = b'{"original":-7,"missing":null,"unit":"shares"}'
    (source / 'status.json').write_bytes(expected)
    native, reads = os.fdopen, []
    class ReadProbe:
        def __init__(self, stream):
            self.stream = stream
        def __getattr__(self, name):
            return getattr(self.stream, name)
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return self.stream.__exit__(*args)
        def read(self, bound):
            reads.append(bound)
            return self.stream.read(bound)
    def observed(descriptor, mode, *args, **options):
        stream = native(descriptor, mode, *args, **options)
        return ReadProbe(stream) if mode == 'rb' else stream
    monkeypatch.setattr(migration.os, 'fdopen', observed)
    frozen = migration._freeze_controls(source, tmp_path / 'capture', [])
    assert reads == [len(expected) + 1]
    assert Path(frozen['status.json']['path']).read_bytes() == expected
    assert (source / 'status.json').read_bytes() == expected


def test_private_control_freeze_fdopen_error_closes_owned_descriptor(tmp_path, monkeypatch):
    import os
    source = tmp_path / 'source'
    source.mkdir()
    (source / 'status.json').write_bytes(b'{"original":true}')
    native, descriptors = os.fdopen, []
    def fail_reader(descriptor, mode, *args, **options):
        if mode == 'rb':
            descriptors.append(descriptor)
            raise OSError('deliberate control stream construction failure')
        return native(descriptor, mode, *args, **options)
    monkeypatch.setattr(migration.os, 'fdopen', fail_reader)
    with pytest.raises(OSError, match='deliberate control stream construction failure'):
        migration._freeze_controls(source, tmp_path / 'capture', [])
    assert len(descriptors) == 1
    with pytest.raises(OSError):
        os.fstat(descriptors[0])
    assert not (tmp_path / 'capture/status.json').exists()


@pytest.mark.parametrize('cold,native_packs', [
    ('/srv/stockagent-packed', True),
    ('/srv/stockagent-packed/.local-state/private-history', True),
    ('/elsewhere/cold', False),
])
def test_recovery_uses_full_verified_native_pack_reads_only_for_original_D(
        tmp_path, monkeypatch, cold, native_packs):
    selected = SimpleNamespace(manifest_sha256='a' * 64, manifest={'source': {'files': 31}})
    resolutions = []
    def resolve(*args, **options):
        resolutions.append(options)
        return selected
    monkeypatch.setattr(migration, 'resolve_packed_snapshot_id', resolve)
    calls = []
    def verify(root, release, **options):
        calls.append((root, release, options))
        return {'independently_reconstructed_files': 31}
    monkeypatch.setattr(migration, 'verify_packed_snapshot', verify)
    receipt = tmp_path / 'recovery.json'
    proof = migration._recover(Path(cold), 'dataset', 'fixed-release', receipt, tmp_path / 'progress.json')
    assert len(calls) == 1
    assert resolutions == [{'require_objects': False}]
    root, release, options = calls[0]
    assert root == Path(cold) and release is selected
    assert options['reconstruct_all'] is True
    assert options['d_primary_native_pack_reads'] is native_packs
    assert options['d_primary_native_chunk_reads'] is native_packs
    assert options['adaptive_inventory_memory'] is native_packs
    assert callable(options['progress'])
    assert options['d_primary_native_blob_reads'] is native_packs
    assert proof['full_original_file_reconstruction_verified'] is True
    assert proof['manifest_sha256'] == selected.manifest_sha256
    assert json.loads(receipt.read_text()) == proof
    # The original fixed successful receipt remains reusable without another
    # read; enabling the faster reader does not rebind accepted releases.
    assert migration._recover(Path(cold), 'dataset', 'fixed-release', receipt,
                              tmp_path / 'progress.json') == proof
    assert len(calls) == 1
    assert resolutions == [{'require_objects': False}, {'require_objects': True}]


def test_recovery_progress_keeps_fast_phase_changes_and_endpoints_without_accepting_metadata(
        tmp_path, monkeypatch):
    selected = SimpleNamespace(manifest_sha256='b' * 64, manifest={'source': {'files': 31}})
    monkeypatch.setattr(migration, 'resolve_packed_snapshot_id', lambda *_a, **_k: selected)
    monkeypatch.setattr(migration.time, 'monotonic', lambda: 100.0)
    receipt, progress_path = tmp_path / 'recovery.json', tmp_path / 'progress.json'
    observed = []
    write = migration.atomic_write_json
    def capture(path, value, **options):
        if path == progress_path:
            observed.append(value)
        return write(path, value, **options)
    monkeypatch.setattr(migration, 'atomic_write_json', capture)
    def verify(_root, _release, **options):
        for stage in ('load-packed-inventory', 'validate-packed-inventory', 'verify-cold-objects'):
            for count in (0, 1, 31):
                options['progress']({'stage': stage, 'completed_items': count, 'total_items': 31})
            assert not receipt.exists()
            visible = json.loads(progress_path.read_bytes())
            assert visible['stage'] == stage and visible['completed_items'] == 31
            assert visible['acceptance'] is False and visible['attempt_id'] == 'current-attempt'
        return {'independently_reconstructed_files': 31}
    monkeypatch.setattr(migration, 'verify_packed_snapshot', verify)
    proof = migration._recover(tmp_path / 'cold', 'test', 'fixed', receipt, progress_path,
                               attempt_id='current-attempt')
    assert [(v['stage'], v['completed_items']) for v in observed] == [
        (stage, count) for stage in ('load-packed-inventory', 'validate-packed-inventory',
                                    'verify-cold-objects') for count in (0, 31)]
    assert proof['full_original_file_reconstruction_verified'] is True
    assert json.loads(receipt.read_bytes()) == proof


def test_full_recovery_checks_presence_once_and_cached_proof_still_rejects_missing_object(tmp_path, monkeypatch):
    import stockagent.data_sync.packed_snapshots as packed
    source = tmp_path / 'source'
    source.mkdir()
    (source / 'file.bin').write_bytes(b'a' * 64)
    cold = tmp_path / 'cold'
    release = packed.publish_packed_snapshot(cold, 'dataset', source, node_id='test',
        loose_file_threshold_bytes=16, file_chunk_bytes=16, pack_buckets=2)
    original = packed._validate_object_presence
    calls = []
    def presence(root, manifest):
        calls.append(manifest['snapshot_id'])
        return original(root, manifest)
    monkeypatch.setattr(packed, '_validate_object_presence', presence)
    receipt = tmp_path / 'proof.json'
    proof = migration._recover(cold, 'dataset', release.manifest['snapshot_id'], receipt, tmp_path / 'progress.json')
    assert proof['full_original_file_reconstruction_verified']
    assert proof['independently_reconstructed_bytes'] == 64
    assert calls == [release.manifest['snapshot_id']]
    migration._recover(cold, 'dataset', release.manifest['snapshot_id'], receipt, tmp_path / 'progress.json')
    assert len(calls) == 2  # Cached proof cannot bypass live presence checks.
    (cold / release.manifest['archive']['objects'][0]['relpath']).unlink()
    with pytest.raises(SnapshotError, match='not locally complete'):
        migration._recover(cold, 'dataset', release.manifest['snapshot_id'], receipt, tmp_path / 'progress.json')
    assert len(calls) == 3


def test_native_sqlite_backup_pins_wal_snapshot_while_collectors_keep_writing(tmp_path, monkeypatch):
    from contextlib import closing
    original_connect = sqlite3.connect
    database = tmp_path / "live.sqlite3"
    stage = tmp_path / "private" / "snapshot"
    with closing(original_connect(database)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("CREATE TABLE data (value INTEGER, payload BLOB)")
        writer.executemany("INSERT INTO data VALUES (?,zeroblob(4096))", ((number,) for number in range(2200)))
        writer.commit()
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        wrote_during_backup, remaining = [], []
        closed_connections = []

        class ObservedConnection(sqlite3.Connection):
            def backup(self, target, **options):
                callback = options["progress"]
                def progress(status, left, total):
                    remaining.append(left)
                    if not wrote_during_backup:
                        assert left > 0, "fixture must exercise multiple backup steps"
                        writer.execute("INSERT INTO data VALUES (-1,zeroblob(4096))")
                        writer.commit()  # Must not be blocked by the backup reader.
                        wrote_during_backup.append(True)
                    callback(status, left, total)
                return super().backup(target, **{**options, "progress": progress})

            def close(self):
                super().close()
                closed_connections.append(self)

        monkeypatch.setattr(migration.sqlite3, "connect", lambda *args, **kwargs:
                            original_connect(*args, **kwargs, factory=ObservedConnection))
        proof = migration._snapshot_sqlite(database, stage, "live.sqlite3")
        assert proof["source_read_snapshot_pinned"] is True
        assert proof["destination_connections_closed"] is True
        assert len(closed_connections) == 2
        assert remaining == sorted(remaining, reverse=True) and remaining[-1] == 0
        assert writer.execute("SELECT count(*) FROM data").fetchone() == (2201,)
    assert {path.name for path in stage.iterdir()} == {"backup-intent.json", "snapshot.sqlite3", "snapshot.json"}
    with closing(original_connect("file:" + str(stage / "snapshot.sqlite3") + "?immutable=1", uri=True)) as frozen:
        assert frozen.execute("SELECT count(*),min(value) FROM data").fetchone() == (2200, 0)
        assert frozen.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        assert frozen.execute("PRAGMA journal_mode").fetchone() == ("delete",)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    (repo / "configs").mkdir(parents=True)
    policy = json.loads((ROOT / "configs/columnar_storage.json").read_text())
    policy["source_versioning"]["roots"] = {}
    policy["dataset_version_lifecycle"]["pending_source_priority"] = []
    # Generic lifecycle cases exercise rolling deadlines independently of
    # Penguin's operator-selected calendar window. Calendar cases opt in.
    policy["dataset_version_lifecycle"].pop('daily_merge_window', None)
    (repo / "configs/columnar_storage.json").write_text(json.dumps(policy))
    monkeypatch.setattr(publisher, "REPO_ROOT", repo)
    cold = tmp_path / "cold"
    initialize_packed_layout(cold, node_id="test")
    entries = []
    for name, public in (("public", True), ("private", False)):
        source = repo / name
        source.mkdir()
        (source / "raw.txt").write_text(name)
        entries.append({"dataset": name, "source": str(source), "publish": public,
            "role": "source", "note": "test", "pack_buckets": 1, "loose_threshold_mib": 8,
            "file_chunk_bytes": 8 * 1024**2, "reader_contract": "packed-v2-chunks"})
    args = SimpleNamespace(sync_root=cold, migration_state=tmp_path / "journal", node_id="test",
        retry_seconds=1, maximum_passes=1, watch=False, recover_missing_base_objects=False,
        source_lock_fd=None)
    return repo, cold, entries, args, policy["source_versioning"]


def test_daily_refresh_retires_new_scratch_and_keeps_original_proofs(setup):
    repo, cold, entries, args, _ = setup
    entry = entries[1]
    source = Path(entry['source'])
    (source/'status.json').write_text('{"version": 1}')
    with sqlite3.connect(source/'queue.sqlite3') as connection:
        connection.execute('CREATE TABLE records (value INTEGER)')
        connection.execute('INSERT INTO records VALUES (1)')
    args.retire_staging = True
    first = migration.migrate_catalog(repo, args, [entry])
    first_row = first['datasets']['private']
    assert first_row['state'] == 'verified' and first_row['owned_scratch_retirement']['state'] == 'retired'
    original = [migration._preparation_path(args, 'private'), Path(first_row['recovery_receipt']),
        Path(first_row['owned_scratch_retirement']['receipt'])]
    original += list((args.migration_state/'recovery').glob('private-state-*.json'))
    original_bytes = {path: path.read_bytes() for path in original}
    first_control = json.loads(original_bytes[original[0]])['controls']['status.json']
    assert not Path(first_control['path']).exists()

    (source/'status.json').write_text('{"version": 2}')
    with sqlite3.connect(source/'queue.sqlite3') as connection:
        connection.execute('INSERT INTO records VALUES (2)')
    observed = migration.time.time()
    migration._arm_whole_root_refresh(args.migration_state, first,
        (observed, 'private', 'private'), observed=observed)
    migration.atomic_write_json(args.migration_state/'progress.json', first)
    args.whole_root_refresh_allowed = True
    second = migration.migrate_catalog(repo, args, [entry])['datasets']['private']
    assert second['state'] == 'verified', second.get('error')
    assert second['freshness_refresh']['source_freshness_checked']
    assert second['manifest_sha256'] != first_row['manifest_sha256']
    active = migration._source_refresh_control_root(args.migration_state, 'private', second['freshness_refresh'])
    assert Path(second['recovery_receipt']) == active/'recovery/private.json'
    assert Path(second['owned_scratch_retirement']['receipt']) == active/'scratch-retirement/private.json'
    assert second['owned_scratch_retirement']['state'] == 'retired'
    new_preparation = json.loads((active/'preparations/private.json').read_bytes())
    assert new_preparation['controls']['status.json']['sha256'] != first_control['sha256']
    assert (new_preparation['sqlite_states'][0]['snapshot_id']
            != json.loads(original_bytes[original[0]])['sqlite_states'][0]['snapshot_id'])
    assert all(path.read_bytes() == raw for path, raw in original_bytes.items())


def test_openbb_resumes_past_a_retired_disposable_ownership_index(setup):
    repo, _, entries, args, _ = setup
    source = repo / 'data_openBB'
    state = source / '_state'
    scratch = state / 'file-audit-abcdefgh'
    scratch.mkdir(parents=True)
    durable = state / 'openbb_archive.sqlite3'
    for database in (durable, scratch / 'owners.sqlite3'):
        with sqlite3.connect(database) as connection:
            connection.execute('CREATE TABLE records (value INTEGER)')
            connection.execute('INSERT INTO records VALUES (1)')
    entry = {**entries[1], 'dataset': 'local-openbb', 'source': str(source)}
    pending = {'source_relative': '_state/file-audit-01234567/owners.sqlite3',
               'native_backup_state': 'pending', 'retained_snapshot_staging': str(repo / 'original-intent')}
    journal = migration._preparation_path(args, entry['dataset'])
    migration.atomic_write_json(journal, {
        'contract': migration.CONTRACT, 'dataset': entry['dataset'], 'source': str(source),
        'state': 'preparing', 'sqlite_states': [pending],
    })

    result = migration.migrate_catalog(repo, args, [entry])['datasets'][entry['dataset']]
    assert result['state'] == 'verified', result.get('error')
    prepared = json.loads(journal.read_bytes())
    assert prepared['excluded_disposable_audit_intents'] == [pending]
    assert [row['source_relative'] for row in prepared['sqlite_states']] == ['_state/openbb_archive.sqlite3']
    assert (scratch / 'owners.sqlite3').is_file()


@pytest.mark.parametrize('change_database', [False, True])
def test_finmind_prepared_delta_resumes_exact_sqlite_and_control_batches(setup, monkeypatch, change_database):
    repo, cold, entries, args, policy = setup
    source = repo/'data_finmind'
    source.mkdir()
    entry = {**entries[1], 'dataset':'finmind-free', 'source':str(source)}
    (source/'status.json').write_text('{"version":1}')
    (source/'history_status.json').write_text('{"retained":true}')
    database = source/'queue.sqlite3'
    with sqlite3.connect(database) as connection:
        connection.execute('CREATE TABLE records(value INTEGER)')
        connection.execute('INSERT INTO records VALUES (10)')
    monkeypatch.setattr(migration, 'FROZEN_CONTROLS_INLINE_LIMIT', 0)
    first = migration.migrate_catalog(repo, args, [entry])
    baseline = first['datasets']['finmind-free']
    assert baseline['state'] == 'verified', baseline.get('error')
    initial = baseline['publication']['prepared_batch_delta']
    assert initial['baseline_bound'] is False
    assert initial['counts']['controls'] == {'members':2,'changed':2,'unchanged':0}
    prior_database, = baseline['publication']['sqlite_states']
    assert Path(initial['receipt']).is_file()

    (source/'status.json').write_text('{"version":2}')
    if change_database:
        with sqlite3.connect(database) as connection:
            connection.execute('UPDATE records SET value=20')
    now = migration.time.time()
    migration._arm_whole_root_refresh(args.migration_state, first, (now,'finmind-free',source.name), observed=now)
    migration.atomic_write_json(args.migration_state/'progress.json', first)
    args.whole_root_refresh_allowed = True
    native_publish = migration.publish_packed_snapshot
    native_reuse = migration._reuse_finmind_sqlite
    reuse_attempts = []

    def track_reuse(*call_args):
        fixed = native_reuse(*call_args)
        reuse_attempts.append(fixed is not None)
        return fixed

    def interrupt(root, dataset, original, **options):
        if dataset == 'finmind-free':
            raise SnapshotError('interrupted after closing prepared batches')
        return native_publish(root, dataset, original, **options)

    with monkeypatch.context() as interrupted:
        interrupted.setattr(migration, '_reuse_finmind_sqlite', track_reuse)
        interrupted.setattr(migration, 'publish_packed_snapshot', interrupt)
        failed = migration.migrate_catalog(repo, args, [entry])
    row = failed['datasets']['finmind-free']
    assert row['state'] == 'waiting_retry', row.get('error')
    assert reuse_attempts == [not change_database]
    active = migration._source_refresh_control_root(args.migration_state,'finmind-free',row['freshness_refresh'])
    first_delta, = (active/'finmind-prepared-deltas').glob('*.json')
    row['retry_at_unix'] = 0
    migration.atomic_write_json(args.migration_state/'progress.json', failed)
    monkeypatch.setattr(migration, '_snapshot_sqlite',
                        lambda *_a, **_kw: pytest.fail('retry created a second native backup'))
    resumed = migration.migrate_catalog(repo, args, [entry])['datasets']['finmind-free']
    assert resumed['state'] == 'verified', resumed.get('error')
    current = resumed['publication']['prepared_batch_delta']
    assert Path(current['receipt']) == first_delta
    assert current['baseline_bound'] is True
    assert current['counts']['sqlite'] == {'members':1,'changed':int(change_database),
                                          'unchanged':int(not change_database)}
    report = json.loads(first_delta.read_bytes())
    assert report['base']['manifest_sha256'] == baseline['manifest_sha256']
    assert set(report['scopes']['controls']['changed']) == {'status.json'}
    assert report['scopes']['controls']['unchanged'] == 1
    updated_database, = resumed['publication']['sqlite_states']
    assert (updated_database['manifest_sha256'] == prior_database['manifest_sha256']) is not change_database
    history = migration.private_history_root(cold, policy)
    saved = resolve_latest_packed(history, 'finmind-free')
    assert (fetch_packed_snapshot(history, repo/'restore', saved)/'status.json').read_text() == '{"version":2}'


def test_finmind_daily_head_does_not_rebuild_an_exact_prepared_history(tmp_path, monkeypatch):
    from contextlib import nullcontext

    from scripts import prepare_finmind_cold_history as handoff

    cold, state, alias = (tmp_path/name for name in ('D','workspace','data_finmind'))
    fixed = SimpleNamespace(manifest_sha256='a'*64)
    checked = []
    scoped = {}
    for role in handoff.history.HISTORY_TREES:
        path = alias/'complement'/role/'USStockPriceMinute'
        path.mkdir(parents=True)
        scoped[role] = {'source_root_generation':handoff.signature(path)}
    report = {'contract':handoff.history.STATE,'phase':'waiting_reader_cutover','manifest_sha256':fixed.manifest_sha256,
        'snapshot_id':'older-fixed-D-history','scoped_C_reconstruction':scoped,'independent_full_recovery_verified':True}
    monkeypatch.setattr(handoff.packed, 'resolve_packed_snapshot_id', lambda *_a,**_kw: fixed)
    monkeypatch.setattr(handoff.provider, 'load', lambda: {'providers':{'finmind':{'alias':str(alias)}}})
    monkeypatch.setattr(handoff.provider, 'check_entry', lambda *_: None)

    def existing_index(authority, selected, document):
        checked.append((authority, selected, document))
        return nullcontext()

    monkeypatch.setattr(handoff.history, 'open_index', existing_index)
    assert handoff._fixed_handoff_already_prepared(cold,state,report)
    assert checked == [(cold,fixed,state/(fixed.manifest_sha256+'.json'))]
    (alias/'complement/receipts/USStockPriceMinute/changed').touch()
    assert not handoff._fixed_handoff_already_prepared(cold,state,report)


def test_finmind_resumes_exact_C_comparison_after_restart_while_next_catalog_is_processing(tmp_path, monkeypatch):
    from scripts import prepare_finmind_cold_history as handoff

    work = tmp_path/'E'
    state = work/'migration'/handoff.history.STATE
    (state/'D-recovery').mkdir(parents=True)
    sha = 'c'*64
    old = SimpleNamespace(manifest={'dataset':'finmind-free','snapshot_id':'original','source':{'files':7}},
                          manifest_sha256=sha)
    (state/'progress.json').write_text(json.dumps({'contract':handoff.history.STATE, 'phase':'comparing_C_history',
        'snapshot_id':'original','manifest_sha256':sha}))
    proof = {'dataset':'finmind-free', 'snapshot_id':'original', 'manifest_sha256':sha,
             'full_original_file_reconstruction_verified':True, 'independently_reconstructed_files':7}
    path = state/'D-recovery'/(sha+'.json')
    path.write_text(json.dumps(proof))
    monkeypatch.setattr(handoff, '_operation_directory', lambda: tmp_path/'operations')
    monkeypatch.setattr(handoff.history, 'RETENTION', tmp_path/'retention')
    monkeypatch.setattr(handoff, '_verified_row', lambda _: {})
    monkeypatch.setattr(handoff.volume,'configuration',lambda:{'cold_root':str(tmp_path/'D'),'mount_point':str(work)})
    monkeypatch.setattr(handoff.packed,'resolve_packed_snapshot_id',lambda _c,_d,s,**_: old if s=='original' else None)
    seen = []
    monkeypatch.setattr(handoff,'advance',lambda *,fixed: seen.append(fixed))
    handoff.resume_verified()
    assert seen == [old]
    path.write_text(json.dumps({**proof, 'independently_reconstructed_files':6}))
    handoff.resume_verified()
    assert seen == [old]


def test_refresh_control_writes_stay_in_the_current_catalog_operation(tmp_path):
    previous = tmp_path/('a'*16+'-'+'b'*32)/'freshness-history/private'/('c'*64+'.json')
    previous.parent.mkdir(parents=True)
    previous.write_text('{}')
    operation = tmp_path/('d'*16+'-'+'e'*32)
    refresh = {'contract':'stockagent.whole_root_refresh.v1', 'previous_receipt':str(previous)}
    assert migration._source_refresh_control_root(operation, 'private', refresh) == (
        operation/'freshness-history/private'/('c'*64))
    with pytest.raises(SnapshotError, match='escaped its original catalog operations'):
        migration._source_refresh_control_root(operation/'unrelated', 'private', refresh)


def test_private_publisher_honors_dataset_pack_layout_and_next_increment_inherits_it(setup):
    repo,cold,entries,args,policy=setup
    entry={**entries[1],'pack_layout':'source-dataset-v1','pack_target_bytes':1024,
           'large_file_layout':'whole-file-v1'}
    first,_=migration._private_publish(repo,entry,args,cold,policy,entries)
    assert first.manifest['archive']['new_pack_layout']=='source-dataset-v1'
    assert first.manifest['archive']['new_pack_target_bytes']==1024
    inherited={key:value for key,value in entry.items()
               if key not in ('pack_layout','pack_target_bytes','large_file_layout')}
    (repo/'private'/'new.txt').write_bytes(b'new raw observation -1')
    second,_=migration._private_publish(repo,inherited,args,cold,policy,entries)
    assert second.manifest['archive']['new_pack_layout']=='source-dataset-v1'
    from stockagent.data_sync.packed_snapshots import fetch_packed_snapshot
    private=migration.private_history_root(cold,policy)
    restored=fetch_packed_snapshot(private,repo/'restored',second)
    assert (restored/'raw.txt').read_text()=='private'
    assert (restored/'new.txt').read_bytes()==b'new raw observation -1'


def test_private_publisher_requires_and_honors_explicit_v3_reader(setup, monkeypatch):
    import copy
    import hashlib
    from stockagent.data_sync import packed_snapshots as packed, packed_alias_v3 as aliases
    from stockagent.data_sync import packed_metadata, workspace_volume
    repo,cold,entries,args,policy=setup
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', repo/'unenrolled-test-volume.json')
    monkeypatch.setattr(packed_metadata, 'METADATA_SCRATCH_ROOT', repo)
    entry=entries[1]
    old,_=migration._private_publish(repo,entry,args,cold,policy,entries)
    private=migration.private_history_root(cold,policy)
    # One unique member is also a valid v3 archive. Keep its original bytes,
    # inventory and physical object, and install an explicit test-only v3 head.
    manifest=copy.deepcopy(old.manifest)
    manifest['schema_version']=aliases.SCHEMA_VERSION
    manifest['archive']['format']=aliases.ARCHIVE_FORMAT
    for item in manifest['archive']['objects']:
        item['stored_file_count']=item['file_count']
        item['stored_logical_bytes']=item['logical_bytes']
    raw=packed._canonical_json_bytes(manifest)
    old.manifest_path.write_bytes(raw)
    head=json.loads(old.head_path.read_text())
    head['manifest_sha256']=hashlib.sha256(raw).hexdigest()
    old.head_path.write_text(json.dumps(head))
    packed.verify_packed_snapshot(private,packed.resolve_latest_packed(private,'private'),reconstruct_all=True)
    (repo/'private'/'copy.txt').write_bytes(b'private')
    with pytest.raises(SnapshotError,match='explicit v3 reader capability'):
        migration._private_publish(repo,entry,args,cold,policy,entries)
    enrolled={**entry,'reader_contract':'packed-v3-content-alias'}
    saved,_=migration._private_publish(repo,enrolled,args,cold,policy,entries)
    assert saved.manifest['schema_version']==3
    rows={row['path']:row for row in packed._iter_inventory(private,saved.manifest)}
    assert rows['raw.txt']['storage']==rows['copy.txt']['storage']
    assert {row['sha256'] for row in saved.manifest['archive']['objects']}=={
        row['sha256'] for row in manifest['archive']['objects']}
    proof=packed.verify_packed_snapshot(private,saved,reconstruct_all=True)
    assert proof['independently_reconstructed_files']==2
    restored=packed.fetch_packed_snapshot(private,repo/'restored-v3',saved)
    assert (restored/'raw.txt').read_bytes()==(restored/'copy.txt').read_bytes()==b'private'


@pytest.mark.parametrize('binding_root,contract,expected',[
    ('data_fixture','packed-v3-content-alias','packed-v3-content-alias'),
    ('data_fixture','packed-v2-chunks','packed-v2-chunks'),
    ('data_fixture/subtree','packed-v3-content-alias','packed-v2-chunks'),
])
def test_whole_root_preservation_inherits_only_exact_root_reader(setup,binding_root,contract,expected):
    repo,cold,entries,args,policy=setup
    root=repo/'data_fixture';(root/'subtree').mkdir(parents=True)
    policy={**policy,'roots':{'data_fixture':{}}}
    entry={**entries[1],'source':str(repo/binding_root),'reader_contract':contract,
           'excluded_subtrees':['omitted']}
    selected=migration.migration_entries(repo,[entry],policy)
    added=next(row for row in selected if row['dataset']=='local-fixture')
    assert added['reader_contract']==expected
    assert added['publish'] is False
    assert added['source']==str(root)


def test_pending_priority_changes_only_untouched_order_with_real_recovery(setup):
    repo, _, entries, args, _ = setup
    args.maximum_attempted_sources = 1
    args.pending_source_priority = ['private']
    first = migration.migrate_catalog(repo, args, entries)
    assert first['datasets']['private']['state'] == 'verified'
    assert first['datasets']['public']['state'] == 'pending'
    binding = dict(first['datasets']['private'])
    plan = (args.migration_state / 'plan.json').read_bytes()
    args.pending_source_priority = ['public', 'private']
    second = migration.migrate_catalog(repo, args, entries)
    assert second['state'] == 'verified' and second['source_count'] == 2
    assert second['datasets']['private'] == binding
    assert second['plan_sha256'] == first['plan_sha256']
    assert (args.migration_state / 'plan.json').read_bytes() == plan
    assert second['pending_source_priority'] == ['public', 'private']


def test_queue_preference_never_outranks_committed_recovery_or_oldest_retry():
    entries = [{'dataset': name} for name in ['bulk', 'finlab', 'finmind', 'retry-new', 'retry-old']]
    rows = {'bulk': {'state': 'waiting_retry', 'snapshot_id': 'fixed', 'started_at_utc': 'later'},
            'finlab': {'state': 'pending'}, 'finmind': {'state': 'pending'},
            'retry-new': {'state': 'waiting_retry', 'started_at_utc': '2026-10-27', 'attempts': 1},
            'retry-old': {'state': 'waiting_retry', 'started_at_utc': '2026-10-26', 'attempts': 200}}
    priorities = migration._pending_source_priorities(['finmind', 'retry-new'], entries)
    assert [row['dataset'] for row in migration._source_step_order(entries, rows, priorities)] == [
        'bulk', 'finmind', 'finlab', 'retry-old', 'retry-new']


def test_binance_retry_gets_a_turn_only_for_the_old_uncommitted_inventory():
    entries = [{'dataset': name} for name in ['fixed', 'untouched', 'binance']]
    waiting = {'state': 'waiting_retry', 'freshness_refresh': {'source_root': 'data_binance'},
               'last_failure': {'error_type': 'IncompleteIncrementalWorkspace',
                   'error': 'incremental workspace omits previously published files: 1m/.progress.json.12.345.tmp'}}
    rows = {'fixed': {'state': 'waiting_retry', 'snapshot_id': 'verified-base'},
            'untouched': {'state': 'pending'}, 'binance': waiting}
    priorities = {'binance': 0}
    assert [entry['dataset'] for entry in migration._source_step_order(entries, rows, priorities)] == [
        'fixed', 'binance', 'untouched']
    waiting['last_failure']['error'] = 'incremental workspace omits previously published files: 1m/BTCUSDT_features.parquet'
    assert [entry['dataset'] for entry in migration._source_step_order(entries, rows, priorities)] == [
        'fixed', 'untouched', 'binance']
    waiting.update(attempt_id='new', last_interruption={'state': 'processing', 'attempt_id': 'old',
        'reason': 'previous_activity_released_exclusive_operation_owner'})
    assert migration._source_step_order(entries, rows, priorities)[1]['dataset'] == 'untouched'
    waiting['last_interruption']['attempt_id'] = 'new'
    assert migration._source_step_order(entries, rows, priorities)[1]['dataset'] == 'binance'
    rows['finmind-free'] = {'state': 'waiting_retry', 'E_capacity_wait': {'requested_growth_bytes': 20}}
    assert [entry['dataset'] for entry in migration._source_step_order(
        [*entries, {'dataset': 'finmind-free'}], rows, priorities, resume_capacity_wait=True)
    ][:2] == ['fixed', 'finmind-free']


def test_bad_source_link_waits_for_real_change_then_finishes_original_recovery(setup):
    repo, cold, entries, args, policy = setup
    bad = Path(entries[1]['source']) / 'vanished-build'
    bad.symlink_to('/dev/shm/vanished-code-build')
    first = migration.migrate_catalog(repo, args, entries)
    row = first['datasets']['private']
    assert row['state'] == 'waiting_retry' and row['attempts'] == 1
    assert row['blocked_source_link']['path'] == bad.name
    attempt = args.migration_state / 'attempts/private' / (row['attempt_id'] + '.json')
    failure_bytes = attempt.read_bytes()
    original_plan = (args.migration_state / 'plan.json').read_bytes()
    # Even an expired deadline cannot justify reading the same source again.
    path = args.migration_state / 'progress.json'
    progress = json.loads(path.read_bytes())
    progress['datasets']['private']['retry_at_unix'] = 0
    path.write_text(json.dumps(progress))
    waiting = migration.migrate_catalog(repo, args, entries)
    assert waiting['datasets']['private']['attempt_id'] == row['attempt_id']
    assert waiting['datasets']['private']['attempts'] == 1
    assert attempt.read_bytes() == failure_bytes
    # A real source change wakes immediately, without the previous cooldown.
    bad.unlink()
    complete = migration.migrate_catalog(repo, args, entries)
    fixed = complete['datasets']['private']
    assert complete['state'] == 'verified' and fixed['attempts'] == 2
    assert fixed['last_failure']['attempt_id'] == row['attempt_id']
    assert fixed['last_source_link_wait'] == row['blocked_source_link']
    assert (args.migration_state / 'plan.json').read_bytes() == original_plan
    assert attempt.read_bytes() == failure_bytes
    selected = resolve_latest_packed(migration.private_history_root(cold, policy), 'private')
    restored = fetch_packed_snapshot(migration.private_history_root(cold, policy), repo / 'restore', selected)
    assert (restored / 'raw.txt').read_bytes() == b'private'


def test_legacy_link_failure_adopts_only_exact_current_observation(tmp_path):
    bad = tmp_path / 'build-link'
    bad.symlink_to('/dev/shm/absent-build')
    entry = {'dataset': 'test', 'source': str(tmp_path)}
    original = {'state': 'waiting_retry', 'attempts': 617, 'attempt_id': 'original',
        'error': 'absolute symlink is not snapshot-safe: build-link -> /dev/shm/absent-build'}
    row = dict(original)
    assert migration._source_precondition_wait(entry, row, {}, retry_seconds=60)
    assert row['attempts'] == 617 and row['attempt_id'] == 'original'
    assert row['error'] == original['error']
    bad.unlink()
    assert not migration._source_precondition_wait(entry, row, {}, retry_seconds=60)
    assert row['retry_at_unix'] == 0
    for relative in ('../build-link', '/private/build-link'):
        row = {**original, 'error': f'absolute symlink is not snapshot-safe: {relative} -> /dev/shm/absent-build'}
        assert not migration._source_precondition_wait(entry, row, {}, retry_seconds=60)
        assert 'blocked_source_link' not in row


def test_unobservable_link_preserves_the_failure_without_retry_io(tmp_path, monkeypatch):
    entry = {'dataset': 'test', 'source': str(tmp_path)}
    row = {'state': 'waiting_retry', 'attempts': 617, 'error': 'original failure',
        'blocked_source_link': {'contract': 'source_link_precondition_v1', 'path': 'bad',
                                'observation': {'state': 'present'}}}
    monkeypatch.setattr(migration, '_source_link_observation', lambda *_: None)
    assert migration._source_precondition_wait(entry, row, {}, retry_seconds=60)
    assert row['error'] == 'original failure' and row['attempts'] == 617
    assert 'blocked_source_link' in row


def test_futures_dependency_wait_has_no_failed_attempt_and_wakes_on_recovery(tmp_path):
    entry = {'dataset': 'local-tw-futures', 'source': str(tmp_path)}
    row = {'state': 'pending', 'attempts': 0}
    datasets = {'local-tw-index-futures': {'state': 'waiting_retry'}}
    assert migration._source_precondition_wait(entry, row, datasets, retry_seconds=60)
    assert row['state'] == 'waiting_retry' and row['attempts'] == 0
    assert 'error' not in row and 'attempt_id' not in row
    datasets['local-tw-index-futures']['state'] = 'verified'
    assert not migration._source_precondition_wait(entry, row, datasets, retry_seconds=60)
    assert 'dependency_wait' not in row and row['retry_at_unix'] == 0


def test_futures_dependency_can_publish_only_under_explicit_recovery_pause(tmp_path):
    entry = {'dataset': 'local-tw-futures', 'source': str(tmp_path)}
    row = {'state': 'pending', 'attempts': 0}
    target = {'state': 'recovery_deferred_user_migration', 'snapshot_id': 'fixed', 'manifest_sha256': 'a'*64}
    datasets = {'local-tw-index-futures': target}
    marker = tmp_path/'pause.json'
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    assert migration._source_precondition_wait(entry, row, datasets, retry_seconds=60)
    assert not migration._source_precondition_wait(entry, row, datasets, retry_seconds=60, recovery_pause_path=marker)
    assert 'dependency_wait' not in row
    target['manifest_sha256'] = 'bad'
    assert migration._source_precondition_wait(entry, row, datasets, retry_seconds=60, recovery_pause_path=marker)


def test_committed_release_recovery_always_precedes_source_preconditions(tmp_path, monkeypatch):
    entry = {'dataset': 'local-tw-futures', 'source': str(tmp_path)}
    row = {'state': 'recovery', 'snapshot_id': 'fixed', 'blocked_source_link': {'path': 'bad'}}
    monkeypatch.setattr(migration, '_source_link_observation', lambda *_: pytest.fail('must resume fixed release'))
    assert not migration._source_precondition_wait(entry, row,
        {'local-tw-index-futures': {'state': 'pending'}}, retry_seconds=60, cold=tmp_path)
    assert row['snapshot_id'] == 'fixed' and row['state'] == 'recovery'


def test_full_cold_volume_waits_without_spending_attempt_and_wakes_on_capacity(tmp_path, monkeypatch):
    entry = {'dataset': 'pending', 'source': str(tmp_path)}
    row = {'state': 'waiting_retry', 'attempts': 3, 'error': 'retained ENOSPC evidence',
           'attempt_id': 'previous', 'retry_at_unix': 10**20}
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=0))
    assert migration._source_precondition_wait(entry, row, {}, retry_seconds=60, cold=tmp_path)
    assert row['attempts'] == 3 and row['attempt_id'] == 'previous'
    assert row['error'] == 'retained ENOSPC evidence'
    assert row['capacity_wait']['available_bytes'] == 0
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=64 * 1024**2))
    assert not migration._source_precondition_wait(entry, row, {}, retry_seconds=60, cold=tmp_path)
    assert 'capacity_wait' not in row and row['retry_at_unix'] == 0
    assert row['attempts'] == 3


def test_d_cold_floor_matches_native_writer_without_spending_attempt(tmp_path, monkeypatch):
    from stockagent.data_sync import archive_schedule
    monkeypatch.setattr(archive_schedule,'return_capacity_turn',lambda *_:(0,0))
    entry = {'dataset': 'pending', 'source': str(tmp_path)}
    row = {'state': 'pending', 'attempts': 0}
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=13 * 1024**3))
    assert migration._source_precondition_wait(entry, row, {}, retry_seconds=60,
                                                cold=Path('/srv/stockagent-packed'))
    assert row['attempts'] == 0
    assert row['capacity_wait']['minimum_write_headroom_bytes'] == 32 * 1024**3
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=32 * 1024**3))
    assert not migration._source_precondition_wait(entry, row, {}, retry_seconds=60,
                                                    cold=Path('/srv/stockagent-packed'))
    assert row['attempts'] == 0 and 'capacity_wait' not in row
    monkeypatch.setattr(archive_schedule,'return_capacity_turn',lambda *_:(0,8*1024**3))
    assert migration._source_precondition_wait(entry,row,{},retry_seconds=60,cold=Path('/srv/stockagent-packed'))
    assert row['capacity_wait']['minimum_write_headroom_bytes']==40*1024**3
    assert not migration._source_precondition_wait(entry,{**row,'snapshot_id':'already-published'},
                                                  {},retry_seconds=60,cold=Path('/srv/stockagent-packed'))


@pytest.mark.parametrize('outcome', ['ready', 'capacity_consumed', 'timeout', 'stop'])
def test_sealed_D_batch_waits_only_for_its_original_writer(tmp_path, monkeypatch, outcome):
    from stockagent.data_sync import cold_tiers, packed_snapshots, workspace_volume

    lock = tmp_path / 'cold-install-write-owner.lock'
    reserve, encoded_bytes = 32 * 1024**3, 65537
    monkeypatch.setattr(workspace_volume, 'path', lambda _: tmp_path)
    monkeypatch.setattr(migration, '_source_cold_minimum', lambda _: reserve)
    elapsed, observations, capacities = [0], [], []
    monkeypatch.setattr(migration.time, 'monotonic', lambda: elapsed[0])
    def live_capacity(_):
        with pytest.raises(PackedPublicationBusy), packed_snapshots._try_publication_lock(lock):
            pytest.fail('capacity sampled outside the canonical writer lease')
        capacities.append(outcome)
        return SimpleNamespace(free=reserve + (65536 if outcome == 'capacity_consumed' else 2 * 65536))
    monkeypatch.setattr(migration.shutil, 'disk_usage', live_capacity)

    with lock.open('w') as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        @contextmanager
        def owner_wait(owner, seconds):
            inode = lock.stat()
            assert owner.path == lock and owner.identity == (inode.st_dev, inode.st_ino)
            assert 0 < seconds <= 5
            elapsed[0] += seconds
            if outcome in {'ready', 'capacity_consumed'}:
                fcntl.flock(held, fcntl.LOCK_UN)
                with packed_snapshots._try_publication_lock(lock):
                    yield True
            else:
                yield False
        monkeypatch.setattr(cold_tiers.ColdTierOwnerBusy, 'acquire_after_wait', owner_wait)
        admission = migration._publication_write_admission(encoded_bytes, progress=observations.append,
            stopped=lambda: outcome == 'stop' and elapsed[0] > 0)
        if outcome == 'ready':
            with admission as actual_reserve:
                assert actual_reserve == reserve
        else:
            exception = {'capacity_consumed': migration._PublicationObjectCapacity,
                         'timeout': PackedPublicationBusy, 'stop': InterruptedError}[outcome]
            with pytest.raises(exception), admission:
                pytest.fail('write admitted without capacity or the canonical writer')
    assert elapsed[0] == (60 if outcome == 'timeout' else 5)
    assert capacities == ([outcome] if outcome in {'ready', 'capacity_consumed'} else [])
    assert observations and all(row == {'stage': 'waiting_D_publication_turn', 'acceptance': False,
        'batch_D_encoded_bytes': encoded_bytes, 'batch_E_growth_bytes': 0} for row in observations)
    with packed_snapshots._try_publication_lock(lock):
        pass


def test_installed_seal_advances_a_waiting_reader_source_once():
    seal = {'bytes':17,'encoded_sha256':'a'*64}
    rows = {'local-bybit':{'state':'waiting_retry','started_at_utc':'01','pending_D_object_bytes':50},
            'finmind-free':{'state':'waiting_retry','started_at_utc':'00','installed_D_seal':seal}}
    entries = [{'dataset':name} for name in rows]
    assert migration._source_step_order(entries,rows,{})[0]['dataset']=='finmind-free'
    rows['finmind-free']['scheduled_D_seal_sha256'] = seal['encoded_sha256']
    assert migration._source_step_order(entries,rows,{})[0]['dataset']=='local-bybit'


def test_migration_workspace_recovery_can_resume_before_a_daily_retry():
    rows = {'daily': {'state':'waiting_retry', 'started_at_utc':'00', 'freshness_refresh':{'source_root':'daily'}},
            'finmind-free': {'state':'waiting_retry', 'started_at_utc':'01', 'E_capacity_wait':{'requested_growth_bytes':20}}}
    entries = [{'dataset':name} for name in rows]
    assert migration._source_step_order(entries, rows, {})[0]['dataset'] == 'daily'
    assert migration._source_step_order(entries, rows, {}, resume_capacity_wait=True)[0]['dataset'] == 'finmind-free'


def test_frozen_preparation_wait_owns_the_original_inode_through_release(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    ready, release = Event(), Event()
    directory = tmp_path/'operation'
    def active():
        with migration._operation_owner(directory):
            ready.set()
            assert release.wait(5)
    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(active)
        assert ready.wait(5)
        with pytest.raises(migration._MigrationOwnerBusy):
            with migration._operation_owner(directory,wait_seconds=.1):
                pass
        release.set()
        with migration._operation_owner(directory,wait_seconds=3) as fd:
            assert os.path.samestat(os.fstat(fd),(directory/'owner.lock').stat())
            with pytest.raises(migration._MigrationOwnerBusy):
                with migration._operation_owner(directory):
                    pass
        running.result()


def test_continuous_migration_alternates_closed_local_work_and_other_capacity_retries():
    rows = {'local-bybit':{'state':'pending','domain':'host_private','attempts':2,'attempt_id':'a'*32,
                           'retry_at_unix':0,'started_at_utc':'02'},
            'finmind-free':{'state':'waiting_retry','E_capacity_wait':{'requested_growth_bytes':4},'started_at_utc':'01'},
            'untouched':{'state':'pending','attempts':0}}
    entries = [{'dataset':name} for name in rows]
    def first(previous=False):
        return migration._source_step_order(entries,rows,{},resume_capacity_wait=True,
            previous_preparation_turn=previous)[0]['dataset']
    assert first() == 'local-bybit' and first(True) == 'finmind-free'
    rows['finmind-free']['installed_D_seal'] = {'bytes':100,'encoded_sha256':'b'*64}
    assert first() == first(True) == 'finmind-free'


@pytest.mark.parametrize('verifying', [True,False])
def test_workspace_retirement_turn_yields_only_for_fresh_matching_pressure(tmp_path, monkeypatch, verifying):
    from stockagent.data_sync import packed_object_placement
    op = {'plan_sha256':'1'*64,'datasets':{'news-fulltext-local':{'domain':'host_private'}}}
    item = {'dataset':'news-fulltext-local','manifest_sha256':'b'*64,'operation':tmp_path.name,
            'plan_sha256':op['plan_sha256'],'allocated_bytes':100}
    evidence = {'contract':'stockagent.frozen_preparation_retirement.v1','observed_at_epoch':500,
        **({'state':'verifying','progress':{**item,'stage':'waiting_catalog_retirement_turn','target_bytes':96}}
           if verifying else {'state':'deferred','decision':{'state':'deferred','target_bytes':96,
                                                           'waiting_catalog_retirement':item}})}
    monkeypatch.setattr(packed_object_placement,'WORKSPACE',tmp_path)
    monkeypatch.setattr(migration.shutil,'disk_usage',lambda path: SimpleNamespace(free=95))
    grant = migration._due_workspace_retirement_turn(tmp_path,op,evidence,501)
    assert grant == {'dataset':'news-fulltext-local','manifest_sha256':'b'*64,'granted_at_epoch':501}
    assert not migration._due_workspace_retirement_turn(tmp_path,op,evidence,802)
    assert not migration._due_workspace_retirement_turn(tmp_path,{**op,'plan_sha256':'9'*64},evidence,501)
    assert not migration._due_workspace_retirement_turn(tmp_path,{**op,'workspace_retirement_turn':grant},evidence,502)
    monkeypatch.setattr(migration.shutil,'disk_usage',lambda path: SimpleNamespace(free=96))
    assert not migration._due_workspace_retirement_turn(tmp_path,op,evidence,501)


def test_futures_code_table_is_pinned_to_its_matching_receipt_across_publisher_changes(tmp_path, monkeypatch):
    source, stage = tmp_path/'data_tw_futures', tmp_path/'frozen'
    source.mkdir()
    stage.mkdir()
    name = 'taifex_contract_codes.csv'
    manifest = 'taifex_contract_codes.manifest.json'
    def receipt(data):
        return {'dataset':'taifex_contract_codes', 'size':len(data), 'sha256':hashlib.sha256(data).hexdigest()}
    old_data, new_data = b'code\nold\n', b'code\nnew\n'
    old = stage/manifest
    old.write_text(json.dumps(receipt(old_data)))
    old_record = {'path': str(old), 'sha256': hashlib.sha256(old.read_bytes()).hexdigest(), 'bytes': old.stat().st_size}
    (source/name).write_bytes(new_data)
    (source/manifest).write_text(json.dumps(receipt(new_data)))
    frozen = {manifest: old_record}
    monkeypatch.setattr(migration, '_require_capture_headroom', lambda *_: None)
    migration._freeze_futures_contract_catalog(source, stage, frozen, [])
    assert Path(frozen[name]['path']).read_bytes() == new_data
    assert json.loads(Path(frozen[manifest]['path']).read_bytes()) == receipt(new_data)
    assert frozen[manifest]['previous_observed_receipt'] == old_record
    assert json.loads(old.read_bytes()) == receipt(old_data)
    (source/name).write_bytes(b'pending later receipt')
    migration._freeze_futures_contract_catalog(source, stage, frozen, [])
    assert Path(frozen[name]['path']).read_bytes() == new_data
    with pytest.raises(migration.SnapshotError, match='matching producer receipt'):
        migration._freeze_futures_contract_catalog(source, stage, {}, [])


def test_completed_reader_preflight_earns_one_source_turn_and_cannot_activate_reader(tmp_path, monkeypatch):
    from stockagent.data_sync import finmind_history_reader as history, retirement_turn
    sha = 'a'*64
    row = {'domain':'host_private','state':'waiting_retry', 'E_capacity_wait':{'requested_growth_bytes':1}}
    report = {'contract':history.STATE, 'phase':'waiting_reader_cutover','reader_activated':False,
              'manifest_sha256':sha,'independent_full_recovery_verified':True,'D_count_shortfall':{},
              'scoped_C_reconstruction':dict.fromkeys(history.HISTORY_TREES,{})}
    proof = {'contract':'stockagent.finmind_deployed_reader_preflight.v1','manifest_sha256':sha,
             'isolated_mounts':True,'reader_activated':False,
             'readers':{'research':{'checked':3},'downloader':{'checked':1}}}
    migration.atomic_write_json(tmp_path/'progress.json',report)
    assert migration._finmind_reader_turn(tmp_path,row) is None
    migration.atomic_write_json(tmp_path/'deployed-reader-preflight.json',proof)
    assert migration._finmind_reader_turn(tmp_path,row) == sha
    operation = tmp_path/'interrupted-catalog'
    attempt, seal = 'b'*32, 'c'*64
    receipt = operation/'interruptions/finmind-free'/('d'*32+'.json')
    receipt.parent.mkdir(parents=True)
    (operation/'publication').mkdir()
    cause = 'previous_activity_released_exclusive_operation_owner'
    stopped = {**row,'reader_publication_turn_sha256':sha,'attempt_id':attempt,'scheduled_D_seal_sha256':seal,
               'installed_D_seal':{'encoded_sha256':seal},'last_interruption':{'attempt_id':attempt,
                   'state':'processing','reason':cause,'receipt':str(receipt)}}
    migration.atomic_write_json(receipt,{'attempt_id':attempt,'reason':cause,'source_retirement':False,
                          'scheduled_D_seal_sha256':seal,'shutdown_interruption':{'reason':'canonical_activity_stop_requested'}})
    sample = {'dataset':'finmind-free','attempt_id':attempt,'acceptance':False,'stage':'reading_cached_source_census'}
    migration.atomic_write_json(operation/'publication/finmind-free.json',sample)
    earned=migration._finmind_reader_turn(tmp_path,stopped,operation=operation)
    assert earned and earned!=sha
    assert migration._finmind_reader_turn(tmp_path,{**stopped,'reader_publication_turn_sha256':earned},operation=operation) is None
    installed = {'attempt_id':'1'*32, 'bytes':15330206, 'encoded_sha256':seal}
    reset = {**stopped, 'attempts':42,'installed_D_seal':installed}
    proof_stop = {**json.loads(receipt.read_bytes()),'attempts':42,'state':'processing','domain':'host_private',
                  'installed_D_seal':installed,'reader_publication_turn_sha256':sha}
    census = {**sample,'stage':'censusing_source','files_completed':840599}
    migration.atomic_write_json(operation/'publication/finmind-free.json',census)
    assert migration._finmind_reader_turn(tmp_path,reset,operation=operation) is None
    migration.atomic_write_json(receipt,proof_stop)
    assert migration._finmind_reader_turn(tmp_path,reset,operation=operation) == earned
    for delta in ({'attempts':43}, {'reader_publication_turn_sha256':earned},
                  {'installed_D_seal':{**installed,'bytes':1}}):
        assert migration._finmind_reader_turn(tmp_path,{**reset,**delta},operation=operation) is None
    for delta in ({'files_completed':0}, {'acceptance':True}, {'stage':'failed'}):
        migration.atomic_write_json(operation/'publication/finmind-free.json',{**census,**delta})
        assert migration._finmind_reader_turn(tmp_path,reset,operation=operation) is None
    migration.atomic_write_json(operation/'publication/finmind-free.json',{**sample,'attempt_id':'e'*32})
    assert migration._finmind_reader_turn(tmp_path,stopped,operation=operation) is None
    rows={'local-bybit':{**row,'pending_D_object_bytes':100},'finmind-free':row}
    entries=[{'dataset':key} for key in rows]
    assert migration._source_step_order(entries,rows,{},resume_capacity_wait=True,
        reader_dependencies=('finmind-free',))[0]['dataset']=='finmind-free'
    assert migration._finmind_reader_turn(tmp_path,{**row,'reader_publication_turn_sha256':sha}) is None
    contended = {**row, 'reader_publication_turn_sha256':sha, 'error_type':'PackedPublicationBusy'}
    for lock in (retirement_turn.INTENT_LOCK_NAME, retirement_turn.LOCK_NAME):
        assert migration._finmind_reader_turn(tmp_path, {**contended, 'error':f'publication owner busy: {lock}'}) == sha
    assert migration._finmind_reader_turn(tmp_path,
        {**contended, 'error':'publication owner busy: cold-install-write-owner.lock'}) is None
    from stockagent.data_sync import packed_object_placement as placement
    failure = {**row, 'reader_publication_turn_sha256':sha, 'error_type':'SnapshotError',
               'error':'placed archive reader rollout is missing or changed', 'started_at_utc':'before acceptance'}
    monkeypatch.setattr(placement, 'reader_rollout_confirms_retry', lambda _, stamp: stamp == 'before acceptance')
    assert migration._finmind_reader_turn(tmp_path, failure) == sha
    assert migration._finmind_reader_turn(tmp_path, {**failure, 'started_at_utc':'after acceptance'}) is None
    assert migration._finmind_reader_turn(tmp_path, {**failure, 'error':'source changed'}) is None
    sponsor = {**failure,'error':'source file changed while packing: /source/data_finmind/sponsor/parquet/'
              'TaiwanStockCashFlowsStatement/all/2026-06-30/history.parquet.manifest.json'}
    repair = migration._finmind_reader_turn(tmp_path,sponsor)
    assert repair and repair != sha
    assert migration._finmind_reader_turn(tmp_path,{**sponsor,'reader_publication_turn_sha256':repair}) is None
    assert migration._finmind_reader_turn(tmp_path,{**sponsor,'started_at_utc':'after acceptance'}) is None
    interrupted = {**failure, 'attempt_id':'c'*32, 'reader_publication_turn_sha256':repair,
                   'error':'Native batch failed (startup-eof, output_bytes=0); no metadata sent'}
    event = {'dataset':'finmind-free','attempt_id':interrupted['attempt_id'],
             'stage':'packing_changed_loose_files','acceptance':False}
    operation = tmp_path/'operation'
    (operation/'publication').mkdir(parents=True)
    migration.atomic_write_json(operation/'publication/finmind-free.json', event)
    turn = migration._finmind_reader_turn(tmp_path, interrupted, operation=operation)
    assert turn and turn not in (sha, repair)
    for fields in ({'attempt_id':'b'*32}, {'reader_publication_turn_sha256':turn},
                   {'started_at_utc':'after acceptance'}, {'error':'different failure'}):
        assert migration._finmind_reader_turn(tmp_path, {**interrupted, **fields}, operation=operation) is None
    # A successful E snapshot returns the same journal to pending. It has
    # not yet spent its physical D publication turn on that reader binding.
    resumed = {**row,'reader_publication_turn_sha256':sha,'state':'pending','attempts':2,
               'attempt_id':'a'*32,'retry_at_unix':0}
    assert migration._finmind_reader_turn(tmp_path,resumed) == sha
    assert migration._finmind_reader_turn(tmp_path,{**resumed,'retry_at_unix':100}) is None
    assert migration._source_step_order(entries,rows,{},resume_capacity_wait=True)[0]['dataset']=='local-bybit'
    for field,value in [('manifest_sha256','b'*64),('isolated_mounts',False),('readers',{'research':{'checked':3}})]:
        migration.atomic_write_json(tmp_path/'deployed-reader-preflight.json',{**proof,field:value})
        assert migration._finmind_reader_turn(tmp_path,row) is None
    assert not report['reader_activated'] and row['state']=='waiting_retry'


def test_source_turn_alternates_missing_and_established_baselines_without_delaying_commits():
    rows = {name:{'state':'waiting_retry'} for name in ('first', 'daily', 'handoff', 'committed')}
    rows['committed'] = {'state':'recovery', 'snapshot_id':'v1'}
    entries = [{'dataset':name} for name in rows]
    def order(previous, readers=()):
        return [e['dataset'] for e in migration._source_step_order(entries, rows, {}, resume_daily=('daily',),
            missing_baselines={'first', 'handoff'}, previous_missing_baseline=previous, reader_dependencies=readers)]
    assert order(False)[:2] == ['committed','first']
    assert order(True)[:2] == ['committed','daily']
    assert order(True, ('handoff',))[:2] == ['committed','handoff']


def test_paper_archive_reads_immutable_addresses_once_and_adopts_prior_capture(tmp_path):
    from stockagent.data_sync.packed_snapshots import publish_packed_snapshot, verify_packed_snapshot
    source, stage = tmp_path/'journal_objects', tmp_path/'controls'
    source.mkdir()
    payloads = {hashlib.sha256(data).hexdigest()+suffix:data for suffix, data in
                [('.json', b'{"node":1}'), ('.json', b'{"node":2}'), ('.zst', b'compressed member')]}
    for name, data in payloads.items():
        (source/name).write_bytes(data)
        (source/name).chmod(0o400)
    (source/'status.json').write_text('{}')
    fixed = migration._freeze_controls(source, stage, [], immutable_paper_journal=True)
    assert set(fixed) == {'status.json'}
    old_name = next(iter(payloads))
    (stage/old_name).write_bytes(payloads[old_name])
    fixed = migration._freeze_controls(source, stage, [], existing=fixed, immutable_paper_journal=True)
    assert set(fixed) == {old_name, 'status.json'}
    cold = tmp_path/'.local-state/private-history'
    cold.mkdir(parents=True)
    (cold/'private-history.json').write_text(json.dumps(dict.fromkeys(('shared_export','nas_export','source_retirement'), False)))
    def publish():
        return publish_packed_snapshot(cold, 'tw-paper-journal-objects', source, node_id='test',
            private_observation_cohort=True, private_staging_file_rules=('paper_cas_pending_v1',),
            file_overrides={name:Path(v['path']) for name,v in fixed.items()})
    first = publish()
    assert verify_packed_snapshot(cold, first, reconstruct_all=True)['independently_reconstructed_files'] == 4
    corrupt = source/('0'*64+'.json')
    corrupt.write_text('{}')
    corrupt.chmod(0o400)
    with pytest.raises(migration.SnapshotError, match='differs from its content address'):
        publish()
    assert migration.resolve_latest_packed(cold,'tw-paper-journal-objects').manifest_sha256 == first.manifest_sha256


@pytest.mark.parametrize('reason',['filesystem_headroom_exhausted','source_workspace_backing_headroom_exhausted'])
def test_catalog_staging_retries_only_competing_lease_admission_not_its_caller(tmp_path, monkeypatch, reason):
    from contextlib import contextmanager
    events, waits, entered = [], [], []
    other = [20]
    @contextmanager
    def write(directory, size):
        assert (directory,size)==(tmp_path,8)
        if other[0]:
            raise migration.CapacityDeferred(reason, available_bytes=115, minimum_free_bytes=100,
                requested_growth_bytes=10, reserved_and_requested_growth_bytes=10+other[0])
        entered.append(size)
        yield 10
    def release(wait):
        waits.append(wait)
        other[0] = 0
    monkeypatch.setattr(migration,'_source_workspace_write',write)
    monkeypatch.setattr(migration.time,'sleep',release)
    with pytest.raises(migration.CapacityDeferred,match='inside_writer'):
        with migration._catalog_staging_turn(tmp_path,8,wait_seconds=40,stopped=lambda:False,progress=events.append) as growth:
            assert growth==10
            raise migration.CapacityDeferred('inside_writer')
    assert entered==[8] and waits==[1] and events[0]['stage']=='waiting_E_staging_turn'


@pytest.mark.parametrize(('free','reserved','wait','stop'),[(105,30,40,False),(105,10,40,False),(115,30,0,False),
                                                            (115,30,40,True)])
def test_catalog_staging_returns_real_shortage_deadline_or_shutdown(tmp_path, monkeypatch, free,reserved,wait,stop):
    def refuse(*_):
        raise migration.CapacityDeferred('filesystem_headroom_exhausted', available_bytes=free,minimum_free_bytes=100,
                                        requested_growth_bytes=10,reserved_and_requested_growth_bytes=reserved)
    monkeypatch.setattr(migration,'_source_workspace_write',refuse)
    monkeypatch.setattr(migration.time,'sleep',lambda _:pytest.fail('no independent grant could free this batch'))
    with pytest.raises(InterruptedError if stop else migration.CapacityDeferred):
        with migration._catalog_staging_turn(tmp_path,8,wait_seconds=wait,stopped=lambda:stop,progress=None):
            pytest.fail('no space was admitted')


def test_capacity_wait_requires_current_and_independent_reclaim(monkeypatch):
    from stockagent.data_sync import packed_object_placement as placement
    value = {'contract':'stockagent.finlab_capture_sharing.v1','state':'sharing',
             'candidate_bytes':200,'released_allocation_bytes':120,'observed_at_epoch':990}
    monkeypatch.setattr(migration.time, 'time', lambda:1000)
    def receipt(path):
        if path.name == 'finlab-capture-sharing.json':
            return value
        raise FileNotFoundError
    monkeypatch.setattr(placement, 'regular_document', receipt)
    directory = Path('/srv/stockagent-workspace/build/private-packed')
    assert migration._active_workspace_relief(directory,80,'finmind-free')
    assert not migration._active_workspace_relief(directory,81,'finmind-free')
    assert not migration._active_workspace_relief(directory,1,'finlab-research')
    assert not migration._active_workspace_relief(Path('/tmp'),1,'finmind-free')
    value['observed_at_epoch'] = 800
    assert not migration._active_workspace_relief(directory,1,'finmind-free')


def test_short_capacity_wait_lends_the_writer_and_reuses_the_same_seal(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_snapshots as packed, workspace_volume

    monkeypatch.setattr(workspace_volume, 'path', lambda _: tmp_path)
    floor, free, events = 100000, [100000], []
    lock = tmp_path/'cold-install-write-owner.lock'
    monkeypatch.setattr(migration, '_source_cold_minimum', lambda _: floor)
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free[0]))
    def reclaim(_):
        with packed._try_publication_lock(lock):
            free[0] += 65536
    monkeypatch.setattr(migration.time, 'sleep', reclaim)
    with migration._publication_write_admission(8000, progress=events.append, capacity_wait_seconds=5) as reserve:
        assert reserve == floor
        with pytest.raises(packed.PackedPublicationBusy), packed._try_publication_lock(lock):
            pytest.fail('write lost its physical admission')
    assert [row['stage'] for row in events] == ['waiting_D_source_capacity']


def test_only_new_measured_relief_for_this_seal_can_extend_capacity_wait(monkeypatch):
    from stockagent.data_sync import archive_capacity_recovery as recovery, packed_object_placement as placement
    wave = 100*1024**2
    record = {'contract':recovery.CONTRACT, 'D_source_dataset':'finmind-free', 'D_source_wave_bytes':wave,
              'observed_at_epoch':1000, 'stage_samples':[{'finished_epoch':980, 'saved':8*1024**2},
                                                       {'finished_epoch':999, 'saved':0}]}
    monkeypatch.setattr(placement,'regular_document',lambda *a,**kw:record)
    monkeypatch.setattr(migration.time,'time',lambda:1001)
    assert migration._source_seal_relief_progress('finmind-free',wave,950) == 980
    assert migration._source_seal_relief_progress('finmind-free',wave,980) is None
    assert migration._source_seal_relief_progress('finmind-free',wave+65536,950) is None
    assert migration._source_seal_relief_progress('local-bybit',wave,950) is None
    monkeypatch.setattr(migration.time,'time',lambda:1100)
    assert migration._source_seal_relief_progress('finmind-free',wave,950) is None


@pytest.mark.parametrize('allow_write', [True, False])
def test_reclaim_credit_preserves_routing_once_while_competing_writer_spends_free_space(monkeypatch, allow_write):
    from contextlib import nullcontext
    from stockagent.data_sync import workspace_volume

    clock = [1000.0]
    observed_credits = []
    def credit(dataset, rounded, since):
        assert dataset == 'finmind-free' and rounded == 65536
        observed_credits.append(since)
        return 1004.0 if since < 1004.0 else None
    def free(_):
        return SimpleNamespace(free=65536 if allow_write and clock[0]>=1010 else 0)
    monkeypatch.setattr(workspace_volume, 'path', lambda _: Path('/unused'))
    monkeypatch.setattr(migration, '_publication_writer_turn', lambda *args, **kwargs: nullcontext())
    monkeypatch.setattr(migration, '_source_cold_minimum', lambda _: 0)
    monkeypatch.setattr(migration, '_source_seal_relief_progress', credit)
    monkeypatch.setattr(migration.shutil, 'disk_usage', free)
    monkeypatch.setattr(migration.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(migration.time, 'time', lambda: clock[0])
    monkeypatch.setattr(migration.time, 'sleep', lambda seconds: clock.__setitem__(0, clock[0]+seconds))
    admission = migration._publication_write_admission(8000, dataset='finmind-free',
                    capacity_wait_seconds=5, preserve_work_seconds=20)
    if allow_write:
        with admission as reserved:
            assert reserved == 0
        assert observed_credits == [1000.0]
    else:
        with pytest.raises(migration._PublicationObjectCapacity), admission:
            pytest.fail('a capacity credit cannot admit a write')
        assert observed_credits == [1000.0, 1004.0]
    assert clock[0] == 1010.0


def test_cold_writer_keeps_one_kernel_wait_while_reporting_progress(tmp_path):
    from stockagent.data_sync import cold_tiers
    lock = tmp_path/'writer.lock'
    lock.touch(mode=0o600)
    info=lock.stat()
    owner=cold_tiers.ColdTierOwnerBusy(lock.name,lock,(info.st_dev,info.st_ino))
    heartbeats=[]
    with lock.open('r+') as hold:
        fcntl.flock(hold,fcntl.LOCK_EX)
        def release():
            heartbeats.append(True)
            fcntl.flock(hold,fcntl.LOCK_UN)
        # The first heartbeat releases the other open-file description.
        # The same waiter acquires the inode and still owns it after reporting.
        with owner.acquire_after_wait(12,heartbeat=release) as granted:
            assert granted and heartbeats==[True]
            with pytest.raises(BlockingIOError):
                fcntl.flock(hold,fcntl.LOCK_EX|fcntl.LOCK_NB)


def test_source_census_turn_yields_only_global_owner_and_reacquires_before_publish(tmp_path):
    top, operation = tmp_path/'all', tmp_path/'all/one'
    top.mkdir()
    current = top/'current.json'
    current.write_text(json.dumps({'operation_directory':str(operation), 'plan_sha256':'fixed'}))
    with migration._operation_owner(top) as descriptor, migration._operation_owner(operation):
        with migration._local_census_turn(descriptor, current, (str(operation),'fixed'),
                stopped=lambda:False, waiting=lambda:pytest.fail('uncontended turn waited')):
            with migration._operation_owner(top):
                with pytest.raises(migration.PackedPublicationBusy):
                    with migration._operation_owner(operation):
                        pytest.fail('another version worker acquired the current operation')
        with pytest.raises(migration.PackedPublicationBusy):
            with migration._operation_owner(top):
                pytest.fail('the original global owner was not reacquired')


def test_source_with_no_D_seal_prepares_at_floor_and_retry_uses_exact_size(tmp_path, monkeypatch):
    from stockagent.data_sync import archive_schedule

    gib = 1024**3
    cold = Path('/srv/stockagent-packed')
    entry = {'dataset':'local-bybit', 'source':str(tmp_path)}
    row = {'state':'pending', 'attempts':0}
    monkeypatch.setattr(archive_schedule, 'return_capacity_turn', lambda *_:(0,0))
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _:SimpleNamespace(free=33*gib))
    assert not migration._source_precondition_wait(entry, row, {}, retry_seconds=60, cold=cold)
    row['pending_D_object_bytes'] = gib+1
    assert migration._source_precondition_wait(entry, row, {}, retry_seconds=60, cold=cold)
    assert row['capacity_wait']['minimum_write_headroom_bytes'] == 33*gib + 65536
    assert row['attempts'] == 0


def test_catalog_poll_defers_when_its_original_operation_is_busy(tmp_path, monkeypatch):
    def advance(*_args, **_kwargs):
        with migration._operation_owner(tmp_path):
            pytest.fail('the duplicate writer acquired the original operation')

    monkeypatch.setattr(migration, '_advance_catalog_versions', advance)
    with migration._operation_owner(tmp_path):
        result = migration.advance_catalog_versions(tmp_path, {})
    assert result == {'state': 'waiting_migration_owner'}


def test_private_recovery_pause_rejects_unsafe_or_wrong_marker(tmp_path):
    marker = tmp_path / 'pause.json'
    assert not migration._recovery_paused(marker)
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    assert migration._recovery_paused(marker)
    marker.chmod(0o644)
    with pytest.raises(SnapshotError, match='private local file'):
        migration._recovery_paused(marker)
    marker.chmod(0o600)
    marker.write_text(json.dumps({'contract': 'different', 'paused': True}))
    with pytest.raises(SnapshotError, match='identity differs'):
        migration._recovery_paused(marker)
    marker.unlink()
    marker.symlink_to(tmp_path / 'elsewhere')
    with pytest.raises(OSError):
        migration._recovery_paused(marker)


def test_user_recovery_pause_retains_fixed_publication_and_resumes_without_republish(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    entry = next(row for row in entries if row['publish'])
    marker = args.migration_state.parent / 'pause.json'
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    args.recovery_pause_path = marker
    native_recover = migration._recover
    monkeypatch.setattr(migration, '_recover', lambda *a, **kw: pytest.fail('recovery was deferred'))
    first = migration.migrate_catalog(repo, args, [entry])
    fixed = first['datasets'][entry['dataset']]
    assert fixed['state'] == 'recovery_deferred_user_migration'
    assert first['state'] != 'verified' and fixed['recovery_deferred_by_user'] is True
    assert fixed['snapshot_id'] and fixed['manifest_sha256']
    assert (Path(entry['source']) / 'raw.txt').read_text() == 'public'
    assert not (args.migration_state / 'recovery' / 'public.json').exists()
    again = migration.migrate_catalog(repo, args, [entry])
    assert again['datasets']['public']['snapshot_id'] == fixed['snapshot_id']
    assert again['datasets']['public']['attempts'] == fixed['attempts']
    marker.unlink()
    monkeypatch.setattr(migration, '_recover', native_recover)
    monkeypatch.setattr(publisher, '_publish_entry', lambda *a, **kw: pytest.fail('fixed version was republished'))
    resumed = migration.migrate_catalog(repo, args, [entry])
    assert resumed['state'] == 'verified'
    assert resumed['datasets']['public']['snapshot_id'] == fixed['snapshot_id']
    assert resumed['datasets']['public']['manifest_sha256'] == fixed['manifest_sha256']


def test_migration_commit_skips_restore_and_leaves_normal_new_work_verified(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    entry = next(row for row in entries if row['publish'])
    args.continuous_migration = True
    args.migration_restore_waiver = 'e'*64
    with monkeypatch.context() as patch:
        patch.setattr(migration, '_recover', lambda *a, **kw: pytest.fail('migration reconstructed originals'))
        result = migration.migrate_catalog(repo, args, [entry])
    fixed = result['datasets']['public']
    assert result['state'] == fixed['state'] == 'migration_committed'
    assert result['verified_datasets'] == 0 and result['migration_committed_datasets'] == 1
    proof = json.loads(Path(fixed['migration_commit_receipt']).read_bytes())
    assert proof['manifest_sha256'] == fixed['manifest_sha256']
    assert proof['encoded_members_present_at_expected_size'] is True
    assert proof['full_original_file_reconstruction_verified'] is False
    assert not (args.migration_state/'recovery/public.json').exists()

    args.continuous_migration = False
    args.migration_restore_waiver = None
    args.migration_state = args.migration_state.with_name('next-daily')
    result = migration.migrate_catalog(repo, args, [entry])
    assert result['state'] == 'verified'
    assert result['verified_datasets'] == 1


def test_failed_migration_commits_yield_to_runnable_sources():
    entries = [{'dataset':name} for name in ('stale-commit','source','fresh-commit')]
    rows = {'stale-commit':{'snapshot_id':'missing','state':'waiting_retry','error_type':'FileNotFoundError'},
            'source':{'state':'waiting_retry'}, 'fresh-commit':{'snapshot_id':'fixed','state':'recovery'}}
    assert [row['dataset'] for row in migration._source_step_order(
        entries, rows, {}, failed_commit_tail=True)] == ['fresh-commit','source','stale-commit']


def test_only_proved_post_commit_cleanup_can_retry_before_new_source(tmp_path):
    dataset, request, digest = 'finlab-research', 'a'*64, 'b'*64
    row = {'state':'waiting_retry', 'domain':'host_private', 'snapshot_id':'fixed',
           'manifest_sha256':digest, 'attempt_id':'c'*32, 'error_type':'SnapshotError'}
    (tmp_path/'migration-commits').mkdir()
    (tmp_path/'recovery').mkdir()
    accepted = {'contract':migration.MIGRATION_COMMIT_CONTRACT, 'dataset':dataset,
                'request_sha256':request, 'manifest_sha256':digest, 'snapshot_id':'fixed',
                'encoded_members_present_at_expected_size':True}
    (tmp_path/'migration-commits'/(dataset+'.json')).write_text(json.dumps(accepted))
    progress = tmp_path/'recovery'/(dataset+'.progress.json')
    checkpoint = {'stage':'verify-owned-preparation-scratch', 'snapshot_id':'fixed', 'attempt_id':'c'*32}
    progress.write_text(json.dumps(checkpoint))
    def due():
        return migration._committed_scratch_due(tmp_path, dataset, row, request, 1000)
    assert due()
    entries = [{'dataset':'openbb'}, {'dataset':dataset}]
    ordered = migration._source_step_order(entries, {'openbb':{'state':'pending'}, dataset:row}, {},
        failed_commit_tail=True, committed_scratch={dataset})
    assert [item['dataset'] for item in ordered] == [dataset, 'openbb']
    row['committed_scratch_retry'] = {'manifest_sha256':digest, 'after_epoch':1100}
    assert not due()
    row['committed_scratch_retry']['after_epoch'] = 1000
    assert due()
    assert not migration._committed_scratch_due(tmp_path, dataset, row, 'd'*64, 1000)
    progress.write_text(json.dumps({**checkpoint, 'attempt_id':'older'}))
    assert not due()
    progress.write_text(json.dumps({**checkpoint, 'stage':'publishing'}))
    assert not due()


def test_adopted_migration_preparation_retires_under_its_original_owner(tmp_path, monkeypatch):
    owner = 'a'*16+'-'+'b'*32
    operations = tmp_path/'operations'
    origin = operations/owner
    current = operations/('c'*16+'-'+'d'*32)
    origin.mkdir(parents=True)
    current.mkdir()
    workspace = tmp_path/'migration'
    control = workspace/owner/'controls'/'freeze'/'status.json'
    control.parent.mkdir(parents=True)
    control.write_text('{"fixed":true}')
    publication = {'frozen_control_files':{'status.json':{'path':str(control),
                    'sha256':migration.sha256_file(control)}}}
    row = {'snapshot_id':'fixed','manifest_sha256':'1'*64,'publication':publication}
    migration.atomic_write_json(origin/'progress.json', {'contract':migration.CONTRACT,
        'plan_sha256':'a'*64, 'datasets':{'source':row}})
    monkeypatch.setattr(migration, '_migration_scratch_root', lambda directory, **_:workspace/directory.name)
    from stockagent.data_sync import materialized_cache
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_:[])
    with pytest.raises(migration.SnapshotError, match='escapes its operation'):
        migration._retire_committed_scratch(current,'source',{**row,'manifest_sha256':'2'*64},
                                           publication,current,None)
    assert control.is_file()
    result, directory = migration._retire_committed_scratch(current,'source',row,publication,current,None)
    assert directory == origin and result['state'] == 'retired' and not control.exists()


def test_recovery_pause_does_not_block_other_source_publications(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    marker = args.migration_state.parent / 'pause.json'
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    args.recovery_pause_path = marker
    args.maximum_attempted_sources = 1
    monkeypatch.setattr(migration, '_recover', lambda *a, **kw: pytest.fail('recovery was deferred'))
    first = migration.migrate_catalog(repo, args, entries)
    assert first['datasets']['public']['state'] == 'recovery_deferred_user_migration'
    second = migration.migrate_catalog(repo, args, entries)
    assert second['datasets']['public']['state'] == 'recovery_deferred_user_migration'
    assert second['datasets']['private']['state'] == 'recovery_deferred_user_migration'
    assert second['verified_datasets'] == 0


def test_full_cold_volume_recovers_a_committed_release_even_if_its_journal_was_interrupted(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    entry = next(row for row in entries if row['publish'])
    first = migration.migrate_catalog(repo, args, [entry])
    assert first['state'] == 'verified'
    state_path = args.migration_state / 'progress.json'
    document = json.loads(state_path.read_bytes())
    row = document['datasets'][entry['dataset']]
    fixed = row.pop('snapshot_id')
    row.pop('manifest_sha256')
    row.update(state='waiting_retry', error='retained failure', retry_at_unix=10**20)
    state_path.write_text(json.dumps(document))
    monkeypatch.setattr(migration.shutil, 'disk_usage', lambda _: SimpleNamespace(free=0))
    monkeypatch.setattr(publisher, '_publish_entry', lambda *a: pytest.fail('must not republish on a full volume'))
    recovered = migration.migrate_catalog(repo, args, [entry])
    assert recovered['state'] == 'verified'
    assert recovered['datasets'][entry['dataset']]['snapshot_id'] == fixed


def test_future_retry_deadline_still_yields_to_other_work(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    args.maximum_attempted_sources = 1
    original = publisher._publish_entry
    monkeypatch.setattr(publisher, '_publish_entry', lambda *_: ({'publish_ready': False}, None))
    first = migration.migrate_catalog(repo, args, entries)
    path = args.migration_state / 'progress.json'
    document = json.loads(path.read_bytes())
    document['datasets']['public']['retry_at_unix'] = 10**20
    path.write_text(json.dumps(document))
    monkeypatch.setattr(publisher, '_publish_entry', original)
    args.pending_source_priority = ['public']
    second = migration.migrate_catalog(repo, args, entries)
    assert second['datasets']['private']['state'] == 'verified'
    assert second['datasets']['public']['attempts'] == first['datasets']['public']['attempts']
    assert second['datasets']['public']['retry_at_unix'] == 10**20


@pytest.mark.parametrize('value', [None, 'private', ['private', 'private'], ['unknown'], [False], [[]], ['']])
def test_invalid_priority_rejects_before_creating_operation(setup, value):
    repo, _, entries, args, _ = setup
    args.pending_source_priority = value
    with pytest.raises(SnapshotError, match='pending source priorities'):
        migration.migrate_catalog(repo, args, entries)
    assert not args.migration_state.exists()


def test_lifecycle_priority_change_keeps_original_operation_and_daily_deadline(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')}
    first = migration.advance_catalog_versions(repo, configuration, now=100)
    current_path = args.migration_state.parent / 'control/dataset-versions/current.json'
    before = json.loads(current_path.read_bytes())
    plan = (Path(before['operation_directory']) / 'plan.json').read_bytes()
    path = repo / 'configs/columnar_storage.json'
    settings = json.loads(path.read_bytes())
    settings['dataset_version_lifecycle']['pending_source_priority'] = ['private']
    path.write_text(json.dumps(settings))
    second = migration.advance_catalog_versions(repo, configuration, now=200)
    after = json.loads(current_path.read_bytes())
    assert second['state'] == 'verified' and second['verified_datasets'] == 2
    assert after['plan_sha256'] == first['plan_sha256']
    assert after['operation_directory'] == before['operation_directory']
    assert (Path(before['operation_directory']) / 'plan.json').read_bytes() == plan
    assert migration.advance_catalog_versions(repo, configuration, now=300)['next_cycle_unix'] == 200 + 86400


def test_durable_lifecycle_passes_canonical_retention_owner_to_publisher(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    original, seen = publisher._publish_entry, []
    def publish(entry, options, parent):
        seen.append(options.retention_config)
        return original(entry, options, parent)
    monkeypatch.setattr(publisher, '_publish_entry', publish)
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    result = migration.advance_catalog_versions(repo,
        {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')})
    assert result['verified_datasets'] == 1
    assert seen == [repo / 'configs/data_sync/packed_retention.json']


def test_explicit_retention_owner_is_preserved_for_non_cli_migration(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    args.retention_config = repo / 'custom-retention-owner.json'
    original, seen = publisher._publish_entry, []
    def publish(entry, options, parent):
        seen.append(options.retention_config)
        return original(entry, options, parent)
    monkeypatch.setattr(publisher, '_publish_entry', publish)
    result = migration.migrate_catalog(repo, args, entries)
    assert result['state'] == 'verified'
    assert seen == [args.retention_config]


def test_all_sources_including_private_have_exact_verified_versions(setup):
    repo, cold, entries, args, policy = setup
    result = migration.migrate_catalog(repo, args, entries)
    assert result["state"] == "verified", result
    assert result["source_count"] == result["verified_datasets"] == 2
    assert entries[1]["publish"] is False
    assert not (cold / "heads/private").exists()
    private = migration.private_history_root(cold, policy, initialize=False)
    assert (private / "heads/private").is_dir()
    for row in result["datasets"].values():
        proof = json.loads(Path(row["recovery_receipt"]).read_text())
        assert proof["full_original_file_reconstruction_verified"] is True
        assert proof["source_files"] == 1
    for entry in entries:
        assert (Path(entry["source"]) / "raw.txt").read_text() == entry["dataset"]


def test_migration_recovers_already_admitted_fixed_catalog_release_without_live_republication(
        setup, monkeypatch):
    from datetime import UTC, datetime, timedelta
    repo, cold, entries, args, _ = setup
    entry = entries[0]
    entry['source_coordination_lock'] = 'public-owner.lock'
    entry['freshness'] = {'receipt': 'release.json', 'field': 'end_date', 'format': 'iso-date',
        'required_values': {'status': 'complete'}, 'max_receipt_age_hours': 1,
        'timestamp_field': 'checked_at_utc'}
    source = Path(entry['source'])
    initial = {'end_date': '2026-10-21', 'status': 'complete',
               'checked_at_utc': datetime.now(UTC).isoformat()}
    (source / 'release.json').write_text(json.dumps(initial))
    _, fixed = publisher._publish_entry(entry, args, cold)
    assert fixed.manifest['schema_version'] == 2
    assert fixed.manifest['metadata']['catalog_entry_sha256'] == publisher.catalog_publication_identity(entry)
    # A collector has started the next revision. Its expiry/pending state is
    # not permission to republish it, nor a reason to lose the prior D version.
    (source / 'release.json').write_text(json.dumps({**initial, 'status': 'pending',
        'checked_at_utc': (datetime.now(UTC) - timedelta(days=7)).isoformat()}))
    (source / 'raw.txt').write_text('new uncommitted observations')
    monkeypatch.setattr(publisher, '_publish_entry',
                        lambda *_a, **_k: pytest.fail('fixed-version recovery must not republish live bytes'))
    with publisher._source_coordination_lock(entry, wait_seconds=0):
        result = migration.migrate_catalog(repo, args, entries)
    row = result['datasets']['public']
    assert row['state'] == 'verified' and result['verified_datasets'] == 2
    assert row['snapshot_id'] == fixed.manifest['snapshot_id']
    assert row['manifest_sha256'] == fixed.manifest_sha256
    assert row['publication']['state'] == 'fixed_committed_catalog_release'
    assert row['publication']['current_source_freshness_checked'] is False
    assert row['publication']['all_current_source_history_complete_claim'] is False
    restored = fetch_packed_snapshot(cold, repo / 'restore', fixed)
    assert (restored / 'raw.txt').read_text() == 'public'
    assert json.loads((restored / 'release.json').read_text()) == initial
    assert (source / 'raw.txt').read_text() == 'new uncommitted observations'


@pytest.mark.parametrize('changed', ['role', 'source', 'excluded_subtrees', 'freshness', 'publish'])
def test_committed_catalog_reuse_never_admits_changed_scope_rights_or_gates(setup, changed):
    _, cold, entries, args, _ = setup
    entry = entries[0]
    _, saved = publisher._publish_entry(entry, args, cold)
    variants = {'role': 'different-role', 'source': str(Path(entry['source']).with_name('other')),
                'excluded_subtrees': ['raw'], 'freshness': {'field': 'other'}, 'publish': False}
    revised = {**entry, changed: variants[changed]}
    assert migration._committed_catalog_release(revised, args, cold) is None
    assert resolve_latest_packed(cold, entry['dataset']).manifest_sha256 == saved.manifest_sha256


def test_content_alias_enrollment_preserves_exact_v2_source_scope_during_transition(setup, monkeypatch):
    from types import SimpleNamespace
    _, cold, entries, args, _ = setup
    original = entries[0]
    _, saved = publisher._publish_entry(original, args, cold)
    v3_entry = {**original, 'reader_contract': 'packed-v3-content-alias'}
    assert migration._committed_catalog_release(v3_entry, args, cold).manifest_sha256 == saved.manifest_sha256
    manifest = {**saved.manifest, 'schema_version': 3,
                'metadata': {**saved.manifest['metadata'],
                             'physical_repack_original_manifest_sha256': saved.manifest_sha256}}
    monkeypatch.setattr(migration, 'resolve_latest_packed',
                        lambda *_a, **_kw: SimpleNamespace(manifest=manifest, manifest_sha256='a'*64))
    assert migration._committed_catalog_release(v3_entry, args, cold).manifest['schema_version'] == 3
    assert migration._committed_catalog_release(original, args, cold) is None
    assert migration._committed_catalog_release({**v3_entry, 'role': 'changed'}, args, cold) is None
    manifest['metadata'].pop('physical_repack_original_manifest_sha256')
    with pytest.raises(SnapshotError, match='original physical release binding'):
        migration._committed_catalog_release(v3_entry, args, cold)


def test_unbound_legacy_catalog_release_gets_one_contract_upgrade_not_payload_duplication(setup):
    _, cold, entries, args, _ = setup
    entry = entries[0]
    legacy = publish_packed_snapshot(cold, entry['dataset'], Path(entry['source']), node_id='test',
                                    file_chunk_bytes=entry['file_chunk_bytes'], pack_buckets=1)
    assert migration._committed_catalog_release(entry, args, cold) is None
    _, admitted = publisher._publish_entry(entry, args, cold)
    assert admitted.manifest['snapshot_id'] != legacy.manifest['snapshot_id']
    assert admitted.manifest['archive']['inventory']['sha256'] == legacy.manifest['archive']['inventory']['sha256']
    assert admitted.manifest['archive']['new_stored_bytes'] == 0
    reused = migration._committed_catalog_release(entry, args, cold)
    assert reused.manifest_sha256 == admitted.manifest_sha256
    _, unchanged = publisher._publish_entry(entry, args, cold)
    assert unchanged.manifest_sha256 == admitted.manifest_sha256


def test_committed_catalog_reuse_normalizes_the_original_selection_without_expanding_it(setup):
    _, cold, entries, args, _ = setup
    entry = {**entries[0], 'included_root_files': ['second.txt', 'raw.txt']}
    (Path(entry['source']) / 'second.txt').write_text('selected')
    (Path(entry['source']) / 'not-selected.txt').write_text('must remain local')
    _, admitted = publisher._publish_entry(entry, args, cold)
    reused = migration._committed_catalog_release(entry, args, cold)
    assert reused.manifest_sha256 == admitted.manifest_sha256
    assert reused.manifest['source']['files'] == 2


def test_a_matching_catalog_marker_cannot_hide_a_wrong_reader_chunk_contract(setup):
    _, cold, entries, args, _ = setup
    entry = entries[0]
    publish_packed_snapshot(cold, entry['dataset'], Path(entry['source']), node_id='test',
        file_chunk_bytes=16, pack_buckets=1, metadata={'catalog_schema': '1', 'role': entry['role'],
            'catalog_publication_contract': publisher.CATALOG_PUBLICATION_CONTRACT,
            'catalog_entry_sha256': publisher.catalog_publication_identity(entry)})
    with pytest.raises(SnapshotError, match='disagrees with its enrolled contract'):
        migration._committed_catalog_release(entry, args, cold)


def test_committed_catalog_identity_never_replaces_current_full_object_and_original_proof(setup):
    repo, cold, entries, args, _ = setup
    _, fixed = publisher._publish_entry(entries[0], args, cold)
    (cold / fixed.manifest['archive']['objects'][0]['relpath']).write_bytes(b'corrupt retained archive')
    result = migration.migrate_catalog(repo, args, entries)
    assert result['datasets']['public']['state'] == 'waiting_retry'
    assert result['datasets']['public']['snapshot_id'] == fixed.manifest['snapshot_id']
    assert result['datasets']['private']['state'] == 'verified'
    assert result['verified_datasets'] == 1
    assert not Path(args.migration_state / 'recovery/public.json').exists()


def _futures_interfaces(setup):
    from stockagent.data_sync.private_source_links import NAMES
    repo, cold, entries, args, policy = setup
    target = repo / "data_tw_index_futures"
    source = repo / "data_tw_futures"
    target.mkdir()
    source.mkdir()
    (source / "prices.csv").write_bytes(b"price,volume\n-7,1000\n")
    for name in NAMES:
        directory = target / "preparation_sources" / name
        directory.mkdir(parents=True)
        (directory / "original.csv").write_bytes((name + ",raw=-7,NULL\n").encode())
        (source / name).symlink_to(directory, target_is_directory=True)
    catalog = [{**entries[1], "dataset": "local-tw-index-futures", "source": str(target)},
               {**entries[1], "dataset": "local-tw-futures", "source": str(source)}]
    return repo, cold, catalog, args, policy


def test_futures_can_use_a_matching_committed_interface_during_parent_refresh(setup):
    from stockagent.data_sync import private_source_links as links
    repo,cold,catalog,args,policy = _futures_interfaces(setup)
    args.continuous_migration = True
    args.migration_restore_waiver = 'a'*64
    result = migration.migrate_catalog(repo,args,catalog)
    dataset = 'local-tw-index-futures'
    original = result['datasets'][dataset]
    assert original['state'] == 'migration_committed'
    operation = args.migration_state
    migration._arm_whole_root_refresh(operation,result,(100,dataset,'data_tw_index_futures'),observed=100)
    (operation/'progress.json').write_text(json.dumps(result))
    target = result['datasets'][dataset]
    assert links.refreshing_interface_predecessor(operation,target) == original
    row = {'state':'pending'}
    entry = next(item for item in catalog if item['dataset']=='local-tw-futures')
    assert not migration._source_precondition_wait(entry,row,result['datasets'],retry_seconds=30,
                                                   publication_dir=operation/'publication')
    assert row['pending_interface_predecessor'] == original['manifest_sha256']
    row['attempted_interface_predecessor'] = row.pop('pending_interface_predecessor')
    assert migration._source_precondition_wait(entry,row,result['datasets'],retry_seconds=30,
                                               publication_dir=operation/'publication')
    source = repo/'data_tw_futures'
    private = migration.private_history_root(cold,policy)
    bound = links.prepare_source_links(repo,entry,source,private,operation)
    assert all(link['manifest_sha256']==original['manifest_sha256'] for link in bound) and len(bound)==len(links.NAMES)
    (source/links.NAMES[0]/'original.csv').write_bytes(b'changed source')
    with pytest.raises(SnapshotError):
        links.prepare_source_links(repo,entry,source,private,operation)
    target['freshness_refresh']['previous_manifest_sha256'] = '0'*64
    assert links.refreshing_interface_predecessor(operation,target) is None


def test_futures_cross_root_interfaces_bind_fixed_versions_without_payload_copy(
        setup, monkeypatch, tiny_metadata_scratch_capacity):
    from stockagent.data_sync import private_source_links as links
    from scripts import packed_snapshot as cli
    repo, cold, catalog, args, policy = _futures_interfaces(setup)
    native_index = links.MetadataRows
    monkeypatch.setattr(links, "MetadataRows", lambda *a, **k: native_index(*a, **k, memory_rows=1))
    result = migration.migrate_catalog(repo, args, catalog)
    assert result["verified_datasets"] == 2, result
    private = migration.private_history_root(cold, policy)
    source = repo / "data_tw_futures"
    selected = resolve_latest_packed(private, "local-tw-futures")
    bindings = links.manifest_source_links(selected)
    assert {row["name"] for row in bindings} == set(links.NAMES)
    assert selected.manifest["source"]["files"] == 1
    assert not (cold / "heads/local-tw-futures").exists()
    row = result["datasets"]["local-tw-futures"]
    assert json.loads(Path(row["source_links_recovery_receipt"]).read_text())["all_fixed_dependencies_recovered"]
    workspace = repo / "restore"
    assert cli.main(["fetch-source-view", "local-tw-futures", "--snapshot-id", selected.manifest["snapshot_id"],
                     "--sync-root", str(private), "--materialized-root", str(workspace)]) == 0
    view = links.fetch_private_source_view(private, workspace, selected)
    assert (view / "prices.csv").read_bytes() == (source / "prices.csv").read_bytes()
    for binding in bindings:
        alias = source / binding["name"]
        assert alias.is_symlink() and str(alias.resolve()) == binding["original_target"]
        assert (view / binding["name"] / "original.csv").read_bytes() == (alias / "original.csv").read_bytes()
        assert not (view / binding["name"]).readlink().is_absolute()
        assert (view / binding["name"]).resolve() != alias.resolve(), "restore must not depend on live originals"
    receipt = json.loads((view.parent / "VIEW.json").read_text())
    assert receipt["all_components_verified"] and receipt["payload_copies_created_by_view"] == 0
    assert receipt["source_files_deleted"] == 0


@pytest.mark.parametrize('with_sqlite', [False, True])
def test_futures_interfaces_can_bind_a_deferred_fixed_target_without_claiming_recovery(setup, with_sqlite):
    from stockagent.data_sync import private_source_links as links
    from stockagent.data_sync import private_handoff_retirement as retirement
    repo, cold, catalog, args, policy = _futures_interfaces(setup)
    if with_sqlite:
        database = repo/'data_tw_index_futures/preparation_sources/margin_repair_inputs/probe/observations.sqlite3'
        database.parent.mkdir()
        with sqlite3.connect(database) as connection:
            connection.execute('CREATE TABLE observations(value REAL)')
            connection.execute('INSERT INTO observations VALUES (-7)')
    marker = repo/'recovery-pause.json'
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    args.recovery_pause_path = marker
    args.maximum_attempted_sources = 1
    first = migration.migrate_catalog(repo, args, catalog)
    assert first['datasets']['local-tw-index-futures']['state'] == 'recovery_deferred_user_migration'
    assert first['datasets']['local-tw-futures']['state'] == 'pending'
    assert not (args.migration_state/'recovery/local-tw-index-futures.json').exists()
    second = migration.migrate_catalog(repo, args, catalog)
    assert second['datasets']['local-tw-futures']['state'] == 'recovery_deferred_user_migration', second
    private = migration.private_history_root(cold, policy)
    selected = resolve_latest_packed(private, 'local-tw-futures')
    bindings = links.manifest_source_links(selected)
    assert len(bindings) == 3 and all(x['dependency_recovery'] == 'deferred_by_user' for x in bindings)
    assert not (args.migration_state/'recovery/local-tw-futures.json').exists()
    census = retirement._manifest_census(private)
    dependencies = list(links.source_link_dependencies(bindings))
    for dependency in dependencies:
        pins = retirement._source_link_protections(private, census, dependency['dataset'])
        assert pins[dependency['snapshot_id']] == dependency['manifest_sha256']
    if with_sqlite:
        assert any(binding.get('sqlite_states') for binding in bindings)
        assert len(dependencies) == 2
        # The index release itself pins its SQLite side snapshot even if no
        # separate futures source-link manifest remains.
        futures_manifest = selected.manifest_path
        saved = futures_manifest.with_suffix('.temporary-test')
        futures_manifest.rename(saved)
        try:
            state = dependencies[1]
            pins = retirement._source_link_protections(private, retirement._manifest_census(private), state['dataset'])
            assert pins[state['snapshot_id']] == state['manifest_sha256']
        finally:
            saved.rename(futures_manifest)
    target = private/'manifests'/dependencies[0]['dataset']/(dependencies[0]['snapshot_id']+'.json')
    displaced = target.with_suffix('.temporary-test')
    target.rename(displaced)
    try:
        with pytest.raises((FileNotFoundError, SnapshotError)):
            links.guard_source_links(repo/'data_tw_futures', bindings, cold=private, recovery_pause_path=marker)
    finally:
        displaced.rename(target)
    marker.unlink()
    with pytest.raises(SnapshotError, match='active recovery pause'):
        links.guard_source_links(repo/'data_tw_futures', bindings, cold=private, recovery_pause_path=marker)


def test_futures_source_view_retains_original_consistent_sqlite_dependency(setup):
    from stockagent.data_sync import private_source_links as links
    repo, cold, catalog, args, policy = _futures_interfaces(setup)
    original = repo / "data_tw_index_futures/preparation_sources/margin_repair_inputs/probe/observations.sqlite3"
    original.parent.mkdir()
    with sqlite3.connect(original) as database:
        database.execute("CREATE TABLE observations(value REAL)")
        database.executemany("INSERT INTO observations VALUES(?)", [(-7,), (None,), (2.5,)])
    result = migration.migrate_catalog(repo, args, catalog)
    assert result["verified_datasets"] == 2, result
    private = migration.private_history_root(cold, policy)
    selected = resolve_latest_packed(private, "local-tw-futures")
    bindings = links.manifest_source_links(selected)
    state = next(row for row in bindings if row["name"] == "margin_repair_inputs")["sqlite_states"][0]
    dependencies = list(links.source_link_dependencies(bindings))
    assert len(dependencies) == 2 and dependencies[1]["dataset"] == state["dataset"]
    assert json.loads((args.migration_state / "recovery" / (state["dataset"] + ".json")).read_text())[
        "full_original_file_reconstruction_verified"] is True
    # A later live update is not allowed to rewrite the old fixed DB capture.
    with sqlite3.connect(original) as database:
        database.execute("INSERT INTO observations VALUES(999)")
    view = links.fetch_private_source_view(private, repo / "restored", selected)
    restored = view / "margin_repair_inputs/probe/observations.sqlite3"
    assert restored.is_symlink() and not restored.readlink().is_absolute()
    with sqlite3.connect(restored.as_uri() + "?mode=ro", uri=True) as database:
        assert database.execute("SELECT value FROM observations").fetchall() == [(-7.0,), (None,), (2.5,)]
    assert links.fetch_private_source_view(private, repo / "restored", selected) == view


@pytest.mark.parametrize("fault", ["target_changed", "redirected_alias", "unknown_alias", "missing_cold_proof"])
def test_futures_source_interfaces_refuse_inexact_or_unreviewed_dependencies(setup, fault):
    from stockagent.data_sync import private_source_links as links
    repo, cold, catalog, args, policy = _futures_interfaces(setup)
    args.maximum_completed_sources = 1
    first = migration.migrate_catalog(repo, args, catalog)
    assert first["datasets"][links.TARGET_DATASET]["state"] == "verified"
    alias = repo / "data_tw_futures" / links.NAMES[0]
    if fault == "target_changed":
        (alias / "original.csv").write_bytes(b"changed while retaining original fixed receipt")
    elif fault == "redirected_alias":
        alias.unlink()
        alias.symlink_to(repo / "private", target_is_directory=True)
    elif fault == "unknown_alias":
        (repo / "data_tw_futures/unknown-source").symlink_to(repo / "private", target_is_directory=True)
    else:
        proof = Path(first["datasets"][links.TARGET_DATASET]["recovery_receipt"])
        document = json.loads(proof.read_text())
        document["full_original_file_reconstruction_verified"] = False
        proof.write_text(json.dumps(document))
    result = migration.migrate_catalog(repo, args, catalog)
    assert result["datasets"]["local-tw-futures"]["state"] == "waiting_retry", result
    private = migration.private_history_root(cold, policy)
    assert not (private / "heads/local-tw-futures").exists()
    assert alias.is_symlink(), "rejection must never remove the original interface"


def test_futures_dependency_guard_rechecks_target_and_link_before_commit(setup, monkeypatch):
    from stockagent.data_sync import private_source_links as links
    repo, cold, catalog, args, policy = _futures_interfaces(setup)
    args.maximum_completed_sources = 1
    migration.migrate_catalog(repo, args, catalog)
    native_publish = migration.publish_packed_snapshot
    def change_target_before_commit(root, dataset, source, **options):
        if dataset == "local-tw-futures":
            (repo / "data_tw_index_futures/preparation_sources/margin_repair_inputs/original.csv").write_bytes(b"new revision")
        return native_publish(root, dataset, source, **options)
    monkeypatch.setattr(migration, "publish_packed_snapshot", change_target_before_commit)
    result = migration.migrate_catalog(repo, args, catalog)
    assert result["datasets"]["local-tw-futures"]["state"] == "waiting_retry", result
    assert "dependency changed" in result["datasets"]["local-tw-futures"]["error"]


def test_private_sqlite_dependency_is_rechecked_under_main_publication_lock(setup, monkeypatch):
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]['source'])
    with sqlite3.connect(source/'live.sqlite3') as database:
        database.execute('CREATE TABLE observations(value REAL)')
    native_publish = migration.publish_packed_snapshot
    def remove_state_before_main_commit(root, dataset, original, **options):
        if dataset != 'private':
            return native_publish(root, dataset, original, **options)
        preparation = json.loads((args.migration_state/'preparations/private.json').read_text())
        state, = preparation['sqlite_states']
        manifest = root/'manifests'/state['dataset']/(state['snapshot_id']+'.json')
        displaced = manifest.with_suffix('.temporary-test')
        manifest.rename(displaced)
        try:
            return native_publish(root, dataset, original, **options)
        finally:
            displaced.rename(manifest)
    monkeypatch.setattr(migration, 'publish_packed_snapshot', remove_state_before_main_commit)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    assert result['datasets']['private']['state'] == 'waiting_retry', result
    private = migration.private_history_root(cold, policy)
    assert not (private/'heads/private').exists()


def test_sqlite_snapshot_reports_its_actual_stages_without_claiming_acceptance(tmp_path):
    database = tmp_path/'original.sqlite3'
    with sqlite3.connect(database) as connection:
        connection.execute('CREATE TABLE observations(value BLOB)')
        connection.execute('INSERT INTO observations VALUES (zeroblob(1024*1024))')
    events = []
    proof = migration._snapshot_sqlite(database, tmp_path/'owned', 'original.sqlite3', progress=events.append)
    stages = [event['stage'] for event in events]
    assert stages.index('snapshotting_sqlite_state') < stages.index('checking_sqlite_snapshot')
    assert stages.index('checking_sqlite_snapshot') < stages.index('hashing_sqlite_snapshot')
    assert events[-1]['logical_bytes_processed'] == events[-1]['logical_bytes_total'] == proof['snapshot_bytes']
    assert all(event['acceptance'] is False for event in events)
    with sqlite3.connect(tmp_path/'owned/snapshot.sqlite3') as connection:
        assert connection.execute('SELECT length(value) FROM observations').fetchone() == (1024*1024,)


def test_finmind_inflight_parquet_promotion_is_not_a_missing_observation(setup, monkeypatch):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / "data_finmind"
    source.mkdir()
    entry = {**entries[1], "dataset": "finmind-free", "source": str(source)}
    folder = source / "complement/parquet/JapanStockPrice/fac11183ced3/history"
    folder.mkdir(parents=True)
    final = folder / ("a" * 64 + ".parquet")
    final.write_bytes(b"committed source values")
    staged = folder / "latest.parquet"
    staged.write_bytes(b"uncommitted writer work")
    sibling = folder / ".latest.parquet.1234.5678.tmp"
    sibling.write_bytes(b"unclosed atomic write")
    raw = source / "raw"
    raw.mkdir()
    (raw / "latest.parquet").write_bytes(b"actual latest-named observation")
    (raw / "notes.tmp").write_bytes(b"real raw tmp-named payload")
    native = packed._write_pack
    def promote_while_packing(root, selected, temporary, **options):
        staged.unlink(missing_ok=True)
        sibling.unlink(missing_ok=True)
        return native(root, selected, temporary, **options)
    monkeypatch.setattr(packed, "_write_pack", promote_while_packing)
    result = migration.migrate_catalog(repo, args, [entry])
    assert result["state"] == "verified", result
    private = migration.private_history_root(cold, policy)
    saved = resolve_latest_packed(private, "finmind-free")
    restored = fetch_packed_snapshot(private, repo / "recovered", saved)
    assert (restored / final.relative_to(source)).read_bytes() == final.read_bytes()
    assert not (restored / staged.relative_to(source)).exists()
    assert not (restored / sibling.relative_to(source)).exists()
    assert (restored / "raw/latest.parquet").read_bytes() == b"actual latest-named observation"
    assert (restored / "raw/notes.tmp").read_bytes() == b"real raw tmp-named payload"
    assert saved.manifest["source"]["omitted_uncommitted_staging_files"] == 2
    assert saved.manifest["source"]["selection"]["private_staging_file_rules"] == [
        "artifact_io_atomic_sibling_v1", "finmind_parquet_promote_v1"]


def test_original_finmind_migration_pins_row_head_while_collector_advances(setup, monkeypatch):
    from contextlib import contextmanager
    import pyarrow as pa
    from stockagent.data import partitioned_parquet as parts
    from stockagent.data_sync import cache_capacity, packed_snapshots as packed
    from stockagent.data.tw_public_incremental import table_content_sha256
    repo, cold, entries, args, policy = setup
    controls = repo/'capacity-controls'
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, 'CONTROL_ROOT', controls)
    monkeypatch.setattr(cache_capacity, '_admit_backing_volume', lambda *_: {})
    source = repo/'data_finmind'
    folder = source/'complement/parquet/USStockPrice/0016bf8e57e6/history'
    folder.mkdir(parents=True)
    pointer = folder/'history.parquet.manifest.json'
    value = pa.table({'value': [-3.0, None, -0.0]})
    def write(table):
        return parts.write_partitioned_table(table, pointer, period='rows', date_column=None,
            partition_rows=2, source_identity={'dataset': 'USStockPrice',
                'contract': 'finmind_history_working_rows_v3'})
    write(value)
    entry = {**entries[1], 'dataset': 'finmind-free', 'source': str(source)}
    native_lock, native_census = packed._try_publication_lock, packed._collect_entries
    held = []
    @contextmanager
    def observed_lock(path, **options):
        with native_lock(path, **options):
            held.append(path.name)
            try:
                yield
            finally:
                held.pop()
    def collect(root, **options):
        if root == source and options.get('partitioned_head_observations'):
            assert 'publish-retention-global.lock' not in held
            assert 'publish-finmind-free.lock' not in held
        return native_census(root, **options)
    monkeypatch.setattr(packed, '_try_publication_lock', observed_lock)
    monkeypatch.setattr(packed, '_collect_entries', collect)
    native = packed._write_pack
    advanced = False
    def advance(root, selected, temporary, **options):
        nonlocal advanced
        if root == source and not advanced:
            assert 'publish-retention-global.lock' in held
            assert 'publish-finmind-free.lock' in held
            advanced = True
            write(pa.table({'value': [10.0, 11.0, 12.0]}))
        return native(root, selected, temporary, **options)
    monkeypatch.setattr(packed, '_write_pack', advance)
    result = migration.migrate_catalog(repo, args, [entry])
    assert result['state'] == 'verified' and advanced, result
    private = migration.private_history_root(cold, policy)
    saved = resolve_latest_packed(private, 'finmind-free')
    assert saved.manifest['source']['selection']['partitioned_heads_observed_files'] == 1
    target = fetch_packed_snapshot(private, repo/'recovered', saved)
    with parts.ParquetSource(target/pointer.relative_to(source)) as restored:
        assert table_content_sha256(restored.table()) == table_content_sha256(value)


def test_finlab_sync_lock_is_frozen_without_dropping_its_bytes(setup, monkeypatch):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]["source"])
    lock = source / ".sync.lock"
    lock.write_bytes(b"original lock state")
    native = packed._write_pack
    def new_sync_owner(root, selected, temporary, **options):
        lock.write_bytes(b"new sync owner")
        return native(root, selected, temporary, **options)
    monkeypatch.setattr(packed, "_write_pack", new_sync_owner)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    assert result["state"] == "verified", result
    private = migration.private_history_root(cold, policy)
    saved = resolve_latest_packed(private, entries[1]["dataset"])
    restored = fetch_packed_snapshot(private, repo / "recovered", saved)
    assert (restored / ".sync.lock").read_bytes() == b"original lock state"
    assert lock.read_bytes() == b"new sync owner"
    assert ".sync.lock" in saved.manifest["source"]["selection"]["frozen_control_files"]


def test_resume_does_not_republish_or_rehash_completed_sources(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    first = migration.migrate_catalog(repo, args, entries)
    monkeypatch.setattr(publisher, "_publish_entry", lambda *a: pytest.fail("completed source republished"))
    monkeypatch.setattr(migration, "_private_publish", lambda *a: pytest.fail("completed source republished"))
    again = migration.migrate_catalog(repo, args, entries)
    assert again["datasets"] == first["datasets"]


def test_plan_change_rejects_incompatible_resume(setup):
    repo, _, entries, args, _ = setup
    migration.migrate_catalog(repo, args, entries)
    entries[0]["publish"] = False
    with pytest.raises(SnapshotError, match="source/policy changed"):
        migration.migrate_catalog(repo, args, entries)


@pytest.mark.parametrize("fault", ["ignore", "permissions", "symlink", "policy", "marker"])
def test_private_history_fails_closed_on_privacy_drift(setup, fault):
    _, cold, _, _, policy = setup
    private = migration.private_history_root(cold, policy)
    if fault == "ignore":
        (cold / ".stignore").write_text("")
    elif fault == "permissions":
        private.chmod(0o755)
    elif fault == "symlink":
        (private / "private-history.json").unlink()
        private.rmdir()
        private.symlink_to(cold / ".local-state", target_is_directory=True)
    elif fault == "policy":
        policy["private_history"]["nas_export"] = True
    else:
        (private / "private-history.json").write_text("{}")
    with pytest.raises(SnapshotError):
        migration.private_history_root(cold, policy)


def test_busy_shared_publisher_does_not_block_private_progress(setup):
    repo, cold, entries, args, _ = setup
    owner = cold / ".local-state/locks/publish-retention-global.lock"
    with owner.open("a+b") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = migration.migrate_catalog(repo, args, entries)
    assert result["datasets"]["public"]["state"] == "waiting_retry"
    assert result["datasets"]["public"]["error_type"] == "PackedPublicationBusy"
    assert result["datasets"]["private"]["state"] == "verified"


def test_sqlite_is_consistent_snapshot_not_raw_wal_copy(setup):
    repo, cold, entries, args, policy = setup
    database = Path(entries[1]["source"]) / "state.sqlite3"
    with sqlite3.connect(database) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE observations(value)")
        db.execute("INSERT INTO observations VALUES(23)")
        db.commit()
        result = migration.migrate_catalog(repo, args, entries)
    assert result["state"] == "verified", result
    row = result["datasets"]["private"]
    assert row["source_files"] == 1
    snapshot = row["publication"]["sqlite_states"][0]
    assert snapshot["consistent_state"]["raw_main_wal_shm_byte_copy"] is False
    with sqlite3.connect(Path(snapshot["retained_snapshot_staging"]) / "snapshot.sqlite3") as db:
        assert db.execute("SELECT value FROM observations").fetchall() == [(23,)]
    private = migration.private_history_root(cold, policy)
    selected = resolve_latest_packed(private, snapshot["dataset"])
    assert selected.manifest["schema_version"] == 2
    assert selected.manifest['archive']['new_pack_layout'] == 'source-dataset-v1'
    assert selected.manifest['archive']['new_pack_target_bytes'] == 0
    restored = fetch_packed_snapshot(private, repo/'sqlite-readback', selected)
    with sqlite3.connect(restored/'snapshot.sqlite3') as db:
        assert db.execute('SELECT value FROM observations').fetchall() == [(23,)]
    assert selected.manifest['metadata']['shared_export'] == 'false'
    assert selected.manifest['metadata']['nas_export'] == 'false'


def _legacy_sqlite_preparation(setup, monkeypatch, *, payload_bytes=0):
    repo, cold, entries, args, policy = setup
    entry = entries[1]
    source = Path(entry['source'])
    database = source/'state.sqlite3'
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE observations(value INTEGER)')
        db.execute('INSERT INTO observations VALUES (-7)')
        if payload_bytes:
            db.execute('CREATE TABLE payload(data BLOB)')
            db.execute('INSERT INTO payload VALUES (zeroblob(?))', (payload_bytes,))
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id='test')
    original_publish = migration.publish_packed_snapshot
    original_upgrade = migration._upgrade_prepared_sqlite
    def legacy_publish(*positional, **options):
        for key in ('pack_layout', 'pack_target_bytes', 'large_file_layout'):
            options.pop(key, None)
        if payload_bytes:
            options['file_chunk_bytes'] = None
        return original_publish(*positional, **options)
    monkeypatch.setattr(migration, 'publish_packed_snapshot', legacy_publish)
    monkeypatch.setattr(migration, '_upgrade_prepared_sqlite', lambda *_a: None)
    prepared = migration._private_preparation(entry, args, source, private, policy)
    monkeypatch.setattr(migration, 'publish_packed_snapshot', original_publish)
    monkeypatch.setattr(migration, '_upgrade_prepared_sqlite', original_upgrade)
    return repo, private, entry, args, policy, database, prepared


def test_old_prepared_sqlite_upgrades_its_frozen_bytes_without_resnapshot_or_retirement(setup, monkeypatch):
    repo, private, entry, args, policy, database, prepared = _legacy_sqlite_preparation(setup, monkeypatch)
    old = dict(prepared['sqlite_states'][0])
    consistent_state = dict(old['consistent_state'])
    with sqlite3.connect(database) as db:
        db.execute('UPDATE observations SET value=999')
    monkeypatch.setattr(migration, '_snapshot_sqlite', lambda *_a, **_k: pytest.fail('live backup repeated'))
    upgraded = migration._private_preparation(entry, args, Path(entry['source']), private, policy)
    row = upgraded['sqlite_states'][0]
    assert row['consistent_state'] == consistent_state
    assert row['manifest_sha256'] != old['manifest_sha256']
    selected = resolve_latest_packed(private, row['dataset'])
    assert selected.manifest['archive']['new_pack_layout'] == 'source-dataset-v1'
    restored = fetch_packed_snapshot(private, repo/'state-readback', selected)
    with sqlite3.connect(restored/'snapshot.sqlite3') as db:
        assert db.execute('SELECT value FROM observations').fetchall() == [(-7,)]
    from stockagent.data_sync.packed_snapshots import resolve_packed_snapshot_id
    assert resolve_packed_snapshot_id(private, old['dataset'], old['snapshot_id']).manifest_sha256 == old['manifest_sha256']
    assert row['physical_layout_upgrades'][0]['old_release_removed'] is False
    monkeypatch.setattr(migration, 'publish_packed_snapshot', lambda *_a, **_k: pytest.fail('same state repacked twice'))
    assert migration._private_preparation(entry, args, Path(entry['source']), private, policy) == upgraded


def test_large_frozen_sqlite_is_compressed_instead_of_becoming_an_uncompressed_blob(setup, monkeypatch):
    repo, private, entry, args, policy, database, prepared = _legacy_sqlite_preparation(
        setup, monkeypatch, payload_bytes=12 * 1024**2)
    old = dict(prepared['sqlite_states'][0])
    upgraded = migration._private_preparation(entry, args, Path(entry['source']), private, policy)
    row = upgraded['sqlite_states'][0]
    selected = resolve_latest_packed(private, row['dataset'])
    assert all(item['kind'] == 'pack' for item in selected.manifest['archive']['objects'])
    assert selected.manifest['archive']['stored_bytes'] < old['consistent_state']['snapshot_bytes'] // 5
    assert migration._sqlite_archive_layout_confirmed(private, row['dataset'], selected.manifest)
    from stockagent.data_sync.packed_snapshots import verify_packed_snapshot
    proof = verify_packed_snapshot(private, selected, reconstruct_all=True)
    assert proof['independently_reconstructed_bytes'] == selected.manifest['source']['logical_bytes']


def test_sqlite_layout_rebind_recovers_after_publication_before_preparation_commit(setup, monkeypatch):
    repo, private, entry, args, policy, database, prepared = _legacy_sqlite_preparation(setup, monkeypatch)
    old_sha = prepared['sqlite_states'][0]['manifest_sha256']
    original_write = migration.atomic_write_json
    def fail_rebinding(path, value, *positional, **options):
        if value.get('sqlite_states') and value['sqlite_states'][0].get('physical_layout_upgrades'):
            raise OSError('interrupted before durable preparation binding')
        return original_write(path, value, *positional, **options)
    monkeypatch.setattr(migration, 'atomic_write_json', fail_rebinding)
    with pytest.raises(OSError, match='interrupted'):
        migration._private_preparation(entry, args, Path(entry['source']), private, policy)
    saved = resolve_latest_packed(private, prepared['sqlite_states'][0]['dataset'])
    assert saved.manifest_sha256 != old_sha
    monkeypatch.setattr(migration, 'atomic_write_json', original_write)
    monkeypatch.setattr(migration, 'publish_packed_snapshot', lambda *_a, **_k: pytest.fail('committed state packed again'))
    upgraded = migration._private_preparation(entry, args, Path(entry['source']), private, policy)
    assert upgraded['sqlite_states'][0]['manifest_sha256'] == saved.manifest_sha256


def test_sqlite_layout_never_overwrites_a_different_observation_head(setup, monkeypatch):
    repo, private, entry, args, policy, database, prepared = _legacy_sqlite_preparation(setup, monkeypatch)
    row = prepared['sqlite_states'][0]
    original = row['manifest_sha256']
    other = repo/'another-observation'
    other.mkdir()
    (other/'snapshot.sqlite3').write_bytes(b'another independently fixed observation')
    newer = publish_packed_snapshot(private, row['dataset'], other, pack_layout='source-dataset-v1',
        metadata={'role':'private_consistent_sqlite_state', 'source_relative':row['source_relative'],
                  'shared_export':'false','nas_export':'false'})
    monkeypatch.setattr(migration, 'publish_packed_snapshot', lambda *_a, **_k: pytest.fail('new observation overwritten'))
    kept = migration._private_preparation(entry, args, Path(entry['source']), private, policy)
    assert kept['sqlite_states'][0]['manifest_sha256'] == original
    assert resolve_latest_packed(private, row['dataset']).manifest_sha256 == newer.manifest_sha256


def test_finite_sqlite_layout_command_uses_original_plan_and_keeps_cycle_and_sources(setup, tmp_path, monkeypatch):
    repo, cold, entries, args, policy = setup
    control = tmp_path/'control'
    root = control/'dataset-versions'
    operation = root/'operations'/('a'*16+'-'+'b'*32)
    operation.mkdir(parents=True)
    args.migration_state = operation
    (control/'activity-lease.lock').touch(mode=0o600)
    repo, private, entry, args, policy, database, prepared = _legacy_sqlite_preparation(setup, monkeypatch)
    current = {'contract': migration.CONTRACT, 'state':'processing', 'plan_sha256':'a'*64,
               'operation_directory':str(operation)}
    plan = {'contract':migration.CONTRACT,'plan_sha256':'a'*64,'catalog':entries}
    (root/'current.json').write_text(json.dumps(current))
    (operation/'plan.json').write_text(json.dumps(plan))
    config = {'state_root':str(control),'cold_root':str(cold),'node_id':'test'}
    original_db = database.read_bytes()
    monkeypatch.setattr(migration, '_snapshot_sqlite', lambda *_a, **_k: pytest.fail('live source captured again'))
    planned = migration.upgrade_prepared_sqlite_archives(repo, config)
    assert planned['state'] == 'planned' and len(planned['states']) == 1
    assert not (operation/'sqlite-layout-upgrade.json').exists()
    result = migration.upgrade_prepared_sqlite_archives(repo, config, apply=True)
    assert result['state'] == 'completed' and result['states'][0]['upgraded'] is True
    assert result['live_sqlite_backups'] == 0 and result['source_retirement'] is False
    assert json.loads((root/'current.json').read_bytes()) == current
    assert json.loads((operation/'plan.json').read_bytes()) == plan
    assert database.read_bytes() == original_db
    repeated = migration.upgrade_prepared_sqlite_archives(repo, config, apply=True)
    assert repeated['states'][0]['upgraded'] is False
    with migration._operation_owner(root), pytest.raises(PackedPublicationBusy):
        migration.upgrade_prepared_sqlite_archives(repo, config, apply=True)
    frozen = prepared['sqlite_states'][0]
    path = migration._preparation_path(args, entry['dataset'])
    saved = json.loads(path.read_bytes())
    saved['state'] = 'preparing'
    pending = {'dataset':'pending-original-backup','native_backup_state':'pending'}
    saved['sqlite_states'].append(pending)
    path.write_text(json.dumps(saved))
    mixed = migration.upgrade_prepared_sqlite_archives(repo, config, apply=True)
    assert mixed['state'] == 'completed_with_deferred'
    assert {r['dataset'] for r in mixed['states']} == {pending['dataset'], frozen['dataset']}
    assert next(r for r in mixed['states'] if r['dataset'] == pending['dataset'])['state'] == 'waiting_original_snapshot'
    assert json.loads(path.read_bytes())['sqlite_states'][-1] == pending
    saved['sqlite_states'][-1]['snapshot_id'] = 'half-bound'
    path.write_text(json.dumps(saved))
    with pytest.raises(SnapshotError, match='partial SQLite'):
        migration.upgrade_prepared_sqlite_archives(repo, config)


def test_exact_frozen_compaction_uses_private_operation_and_preserves_old_binding(tmp_path, monkeypatch):
    import random
    from stockagent.data_sync import packed_snapshots as pack
    meta = {'role':'private_consistent_sqlite_state','source_relative':'queue.sqlite3',
            'shared_export':'false','nas_export':'false'}
    parent = 'finmind-free'
    name = parent+'-state-805f3ca341f5'
    plan = {'catalog':[{'dataset':parent,'publish':False}],'policy':{}}
    plan_sha = migration._identity(plan)
    ops = tmp_path/'operations'
    op = ops/(plan_sha[:16]+'-'+'d'*32)
    stage = op/'sqlite-snapshots'/('sqlite-'+'e'*32)
    stage.mkdir(parents=True)
    (op/'preparations').mkdir()
    (op/'plan.json').write_text(json.dumps({**plan, 'contract':migration.CONTRACT, 'plan_sha256':plan_sha}))
    (stage/'receipt').write_bytes(b'fixed metadata')
    (stage/'observation').write_bytes(random.Random(11).randbytes(65536))
    opts = dict(node_id='test',pack_layout='source-dataset-v1',pack_target_bytes=0,
                loose_file_threshold_bytes=100000,compression_level=1,metadata=meta)
    monkeypatch.setattr(pack, 'SPARSE_PACK_MINIMUM_BYTES', 16384)
    monkeypatch.setattr(pack, 'SPARSE_PACK_MAX_LIVE_BYTES', 64)
    cold=tmp_path/'cold'
    publish_packed_snapshot(cold,name,stage,**opts)
    (stage/'observation').write_bytes(random.Random(12).randbytes(17000))
    with monkeypatch.context() as legacy:
        legacy.setattr(pack._SparsePackMembers,'reroute',lambda *_:0)
        old=publish_packed_snapshot(cold,name,stage,**opts)
    row={'dataset':name,'snapshot_id':old.manifest['snapshot_id'],'manifest_sha256':old.manifest_sha256,
         'source_relative':'queue.sqlite3','retained_snapshot_staging':str(stage)}
    prep=op/'preparations'/(parent+'.json')
    prep.write_text(json.dumps({'contract':migration.CONTRACT,'dataset':parent,'state':'prepared','sqlite_states':[row]}))
    immutable=prep.read_bytes()
    for _ in range(2):
        proof=migration.compact_frozen_head(cold,name,old.manifest_sha256,operations=ops,node_id='test',
                                           admit=lambda _n:None,guard=lambda:None)
        assert proof['old_manifest_sha256']==old.manifest_sha256 and proof['old_release_removed'] is False
        assert prep.read_bytes()==immutable
        new=resolve_latest_packed(cold,name)
        assert new.manifest_sha256==proof['manifest_sha256']
    for release in (old,new):
        hot=fetch_packed_snapshot(cold,tmp_path/'restore',release)
        assert (hot/'receipt').read_bytes()==(stage/'receipt').read_bytes()
        assert (hot/'observation').read_bytes()==(stage/'observation').read_bytes()


def test_nonblocking_packed_lock_retains_same_owner_inode(setup):
    _, cold, entries, _, _ = setup
    lock = cold / ".local-state/locks/publish-retention-global.lock"
    with lock.open("a+b") as stream:
        before = lock.stat().st_ino
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(PackedPublicationBusy):
            publish_packed_snapshot(cold, "test", Path(entries[0]["source"]),
                                    publication_lock_nonblocking=True)
        assert lock.stat().st_ino == before


def test_active_private_collector_is_not_an_impossible_idle_gate(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    entries[1]["active_process_substrings"] = ["always-on-provider"]
    monkeypatch.setattr(publisher, "_running_commands", lambda: [(123, "always-on-provider")])
    result = migration.migrate_catalog(repo, args, entries)
    row = result["datasets"]["private"]
    assert row["state"] == "verified", row
    assert row["publication"]["source_status"]["active_blockers"]
    assert row["publication"]["consistency"] == "fixed_observed_files_not_atomic_workspace"


def test_private_cohort_freezes_controls_and_allows_new_files_not_selected_mutations(setup, monkeypatch):
    import stockagent.data_sync.packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]["source"])
    (source / "status.json").write_text('{"cursor": 1}')
    original = packed._write_pack
    def while_hashing(root, selected, temporary, **options):
        (source / "arrived-later.txt").write_text("next version")
        (source / "status.json").write_text('{"cursor": 2}')
        return original(root, selected, temporary, **options)
    monkeypatch.setattr(packed, "_write_pack", while_hashing)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    row = result["datasets"]["private"]
    assert row["state"] == "verified", row
    private = migration.private_history_root(cold, policy)
    release = resolve_latest_packed(private, "private")
    restored = fetch_packed_snapshot(private, repo / "restored", release)
    assert (restored / "status.json").read_text() == '{"cursor": 1}'
    assert not (restored / "arrived-later.txt").exists()
    assert release.manifest["source"]["selection"]["private_observation_cohort"] is True


def test_private_cohort_never_accepts_selected_payload_change(setup, monkeypatch):
    import stockagent.data_sync.packed_snapshots as packed
    repo, _, entries, args, _ = setup
    original = packed._write_pack
    def mutate(root, selected, destination, **options):
        (root / "raw.txt").write_text("in-place corruption")
        return original(root, selected, destination, **options)
    monkeypatch.setattr(packed, "_write_pack", mutate)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    assert result["datasets"]["private"]["state"] == "waiting_retry"
    assert "changed while packing" in result["datasets"]["private"]["error"]


def test_observation_cohort_cannot_be_enabled_for_shared_store(setup):
    _, cold, entries, _, _ = setup
    with pytest.raises(SnapshotError, match="ignored private history"):
        publish_packed_snapshot(cold, "public", Path(entries[0]["source"]),
                                private_observation_cohort=True)


def test_recursive_mutable_controls_do_not_restart_the_entire_baseline(setup, monkeypatch):
    import stockagent.data_sync.packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]['source'])
    controls = ['complement/receipts/EuropeStockPrice/id/history.json',
                'intraday/active_run.json', 'api_trial_v1/worker_status.json',
                'latest/etherscan_ethereum_state.json']
    for name in controls:
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"value":1}')
    original = packed._write_pack
    def while_hashing(root, selected, temporary, **options):
        for name in controls:
            (source / name).write_text('{"value":2}')
        return original(root, selected, temporary, **options)
    monkeypatch.setattr(packed, '_write_pack', while_hashing)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    restored = fetch_packed_snapshot(private, repo / 'restored', resolve_latest_packed(private, 'private'))
    assert all((restored / name).read_text() == '{"value":1}' for name in controls)
    assert all((source / name).read_text() == '{"value":2}' for name in controls)


@pytest.mark.parametrize('memory_rows', [1, 10000])
@pytest.mark.parametrize('root,controls', [
    ('data_crypto_reference', ['state/providers/etherscan.json', 'state/datasets/supply.json']),
    ('data_finlab', ['receipts/prices.json', 'raw_receipts/after_market_fixed_price.json',
                     'attempts/prices.json',
                     'intraday/priority_status_tw_minute.json', 'intraday/priority_status_tw_tick.json',
                     'intraday/attempts/tw_minute-0103/2026-09-21.json',
                     'intraday/receipts/tw_minute-0103/2026-09-21.json',
                     'intraday/derived_minute/receipts/tw_tick-0103/2026-09-21.json']),
    ('data_finmind', ['receipts/TaiwanStockInfo/2026-10-19.json',
                      'complement/receipts/TaiwanStockNews/all/2026-10-19.json',
                      'sponsor/receipts/TaiwanStockPrice/all/2026-10-19.json']),
    ('data_tej', ['progress/task-attempt.json.progress.json']),
    ('data_tw_index_derivatives_ticks', ['shioaji_fop_captures/runtime/worker_00.json']),
])
def test_named_provider_controls_stream_into_cold_without_millions_of_freeze_files(
        setup, monkeypatch, root, controls, memory_rows, tiny_metadata_scratch_capacity):
    from stockagent.data_sync import packed_snapshots as packed
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', memory_rows)
    repo, cold, entries, args, policy = setup
    source = repo / root
    Path(entries[1]['source']).rename(source)
    entry = {**entries[1], 'source': str(source)}
    for logical in controls:
        path = source / logical
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"value":1}')
    raw = source / 'raw/original.json'
    raw.parent.mkdir()
    raw.write_text('{"unmodified_original":true}')
    original = packed._write_pack
    def while_packing(root, selected, temporary, **options):
        for logical in controls:
            (source / logical).write_text('{"value":2000}')
        result = original(root, selected, temporary, **options)
        for logical in controls:
            (source / logical).write_text('{"value":3}')
        return result
    monkeypatch.setattr(packed, '_write_pack', while_packing)
    result = migration.migrate_catalog(repo, args, [entry])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    saved = resolve_latest_packed(private, 'private')
    assert saved.manifest['source']['selection']['atomic_json_observed_files'] == len(controls)
    restored = fetch_packed_snapshot(private, repo / 'restored', saved)
    assert all((restored / name).read_text() == '{"value":2000}' for name in controls)
    assert all((source / name).read_text() == '{"value":3}' for name in controls)
    assert saved.manifest['source']['logical_bytes'] == sum(p.stat().st_size for p in restored.rglob('*') if p.is_file())
    published = json.loads((args.migration_state / 'publication/private.json').read_text())
    assert published['logical_bytes_processed'] == published['logical_bytes_total'] == saved.manifest['source']['logical_bytes']
    preparation = json.loads((args.migration_state / 'preparations/private.json').read_bytes())
    assert not set(controls).intersection(preparation['controls'])
    monkeypatch.setattr(packed, '_write_pack', original)
    # Changed control bytes make one incremental release; unchanged bytes reuse it.
    progress = []
    revised = packed.publish_packed_snapshot(private, 'private', source, pack_buckets=1,
        file_chunk_bytes=policy['file_chunk_bytes'], private_observation_cohort=True,
        private_atomic_json_controls=True, progress=progress.append)
    assert revised.manifest_sha256 != saved.manifest_sha256
    assert progress[-1]['logical_bytes_processed'] == progress[-1]['logical_bytes_total'] == revised.manifest['source']['logical_bytes']
    packed.verify_packed_snapshot(private, revised, reconstruct_all=True)
    unchanged = packed.publish_packed_snapshot(private, 'private', source, pack_buckets=1,
        file_chunk_bytes=policy['file_chunk_bytes'], private_observation_cohort=True,
        private_atomic_json_controls=True)
    assert unchanged.manifest_sha256 == revised.manifest_sha256
    assert raw.read_text() == '{"unmodified_original":true}'


@pytest.mark.parametrize('source_name', ['data_finlab', 'data_finmind', 'data_tej', 'data_crypto_reference'])
def test_provider_control_scope_does_not_admit_raw_receipts_by_basename(tmp_path, source_name):
    source = tmp_path / source_name
    (source / 'raw/receipts').mkdir(parents=True)
    (source / 'raw/receipts/2026-10-19.json').write_text('{"price":-7}')
    capture = migration._freeze_controls(source, tmp_path / 'private/capture', [])
    assert not capture


@pytest.mark.parametrize('logical,expected', [
    ('shioaji_fop_captures/runtime/worker_00.json', True),
    ('shioaji_fop_captures/runtime/worker_99.json', True),
    ('shioaji_fop_captures/runtime/worker_0.json', False),
    ('shioaji_fop_captures/runtime/worker_00.json.tmp', False),
    ('shioaji_fop_captures/ticks/worker_00.json', False),
    ('raw/worker_00.json', False),
])
def test_derivatives_atomic_observation_only_covers_named_live_book_controls(tmp_path, logical, expected):
    from stockagent.data_sync import packed_snapshots as packed
    assert packed._is_atomic_json_control(tmp_path / 'data_tw_index_derivatives_ticks', logical) is expected
    assert not packed._is_atomic_json_control(tmp_path / 'other', logical)


@pytest.mark.parametrize('fault', ['none', 'atomic_replace', 'in_place_write', 'invalid_json', 'redirected'])
def test_inline_control_fd_observation_is_bounded_and_does_not_create_a_copy(tmp_path, monkeypatch, fault):
    import os
    from stockagent.data_sync import packed_snapshots as packed
    source = tmp_path / 'data_finmind'
    original = source / 'complement/receipts/market/all/current.json'
    original.parent.mkdir(parents=True)
    original.write_bytes(b'{"price":-7,"volume":null}')
    replacement = tmp_path / 'replacement.json'
    replacement.write_bytes(b'{"value":2}')
    native = os.fstat
    touched = []
    def change_after_open(descriptor):
        info = native(descriptor)
        if os.readlink(f'/proc/self/fd/{descriptor}') == str(original):
            if fault == 'atomic_replace' and not touched:
                os.replace(replacement, original)
                touched.append(True)
            elif fault == 'in_place_write':
                original.write_bytes(b'{"value":' + str(len(touched) + 1).encode() + b'}')
                touched.append(True)
        return info
    monkeypatch.setattr(packed.os, 'fstat', change_after_open)
    if fault == 'invalid_json':
        original.write_bytes(b'{"incomplete":')
    if fault == 'redirected':
        original.unlink()
        original.symlink_to(replacement)
    entry = packed._SourceEntry(path=original.relative_to(source).as_posix(),
                               kind='file', mode=0o644, atomic_json_control=True)
    if fault in {'invalid_json', 'redirected', 'in_place_write'}:
        with pytest.raises((SnapshotError, OSError, ValueError)):
            packed._read_atomic_json_control(source, entry)
    else:
        raw = packed._read_atomic_json_control(source, entry)
        assert raw == b'{"price":-7,"volume":null}'
        assert entry.size == len(raw)
        if fault == 'atomic_replace':
            assert original.read_bytes() == b'{"value":2}'
    assert list(original.parent.iterdir()) == [original]


def test_inline_controls_are_never_admitted_to_shared_publication(setup):
    _, cold, entries, _, _ = setup
    with pytest.raises(SnapshotError, match='private cohort'):
        publish_packed_snapshot(cold, 'public', Path(entries[0]['source']),
                                private_atomic_json_controls=True)


def test_inline_control_option_still_rejects_changed_raw_payload(setup, monkeypatch):
    import stockagent.data_sync.packed_snapshots as packed
    repo, _, entries, args, _ = setup
    source = repo / 'data_finmind'
    Path(entries[1]['source']).rename(source)
    raw = source / 'raw/receipts/original.json'
    raw.parent.mkdir(parents=True)
    raw.write_text('{"original":-7}')
    original = packed._write_pack
    def mutated(root, selected, temporary, **options):
        result = original(root, selected, temporary, **options)
        raw.write_text('{"original":-7000}')
        return result
    monkeypatch.setattr(packed, '_write_pack', mutated)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] != 'verified'
    assert result['datasets']['private']['state'] == 'waiting_retry'
    assert raw.read_text() == '{"original":-7000}'


def test_inline_control_rejects_oversized_file_before_reading(tmp_path):
    from stockagent.data_sync import packed_snapshots as packed
    source = tmp_path / 'data_finmind'
    path = source / 'receipts/oversized.json'
    path.parent.mkdir(parents=True)
    with path.open('wb') as stream:
        stream.truncate(64 * 1024**2 + 1)
    entry = packed._SourceEntry(path='receipts/oversized.json', kind='file',
                               mode=0o644, atomic_json_control=True)
    with pytest.raises(SnapshotError, match='bounded regular-file'):
        packed._read_atomic_json_control(source, entry)


def test_public_catalog_scope_upgrade_keeps_complete_jsonl_and_old_observations(tmp_path, monkeypatch):
    source = tmp_path / 'data_tw_public'
    (source / 'metadata').mkdir(parents=True)
    (source / 'raw').mkdir()
    (source / 'status.json').write_bytes(b'{"old":true}')
    stage = tmp_path / 'private/captures'
    old = migration._freeze_controls(source, stage, [])
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v8', 'source': str(source), 'excluded': []}))
    (source / 'status.json').write_bytes(b'{"new":true}')
    metadata = b'{"title":"official catalog","publishedDate":"2026-10-16"}'
    journal = b'{"value":-7,"missing":null}\n{"value":3}\n'
    (source / 'metadata/mof_customs_trade.json').write_bytes(metadata)
    (source / 'metadata/catalog_versions.jsonl').write_bytes(journal)
    (source / 'raw/catalog_versions.jsonl').write_bytes(b'not a control')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    frozen = migration._freeze_controls(source, stage, [], existing=old,
                                        upgrade_from='recursive_mutable_controls_v8')
    assert set(frozen) == {'status.json', 'metadata/mof_customs_trade.json', 'metadata/catalog_versions.jsonl'}
    assert Path(frozen['status.json']['path']).read_bytes() == b'{"old":true}'
    assert Path(frozen['metadata/mof_customs_trade.json']['path']).read_bytes() == metadata
    assert Path(frozen['metadata/catalog_versions.jsonl']['path']).read_bytes() == journal
    assert (source / 'raw/catalog_versions.jsonl').read_bytes() == b'not a control'


@pytest.mark.parametrize('source_name,controls', [
    ('data_finmind', ['json_pipeline_last.json', 'complement/json_pipeline_last.json',
                      'sponsor/json_pipeline_last.json']),
    ('data_openBB', ['_state/public_priority_cursors.json',
                     '_state/public_priority_queue_event.json', '_state/public_priority_plan.json']),
])
def test_v10_control_upgrade_probes_exact_atomic_producer_heads_only(tmp_path, monkeypatch,
                                                                  source_name, controls):
    source = tmp_path / source_name
    source.mkdir()
    (source / 'status.json').write_bytes(b'{"old":true}')
    stage = tmp_path / 'private/captures'
    captured = migration._freeze_controls(source, stage, [])
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v9', 'source': str(source), 'excluded': []}))
    (source / 'status.json').write_bytes(b'{"current":true}')
    for name in controls:
        path = source / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b'{"value":-7,"missing":null}')
    raw = source / 'raw/json_pipeline_last.json'
    raw.parent.mkdir()
    raw.write_bytes(b'{"original":true}')
    unknown = source / '_state/unknown_raw.json'
    unknown.parent.mkdir(exist_ok=True)
    unknown.write_bytes(b'{"original":true}')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    upgraded = migration._freeze_controls(source, stage, [], existing=captured,
                                         upgrade_from='recursive_mutable_controls_v9')
    assert set(upgraded) == {'status.json', *controls}
    assert Path(upgraded['status.json']['path']).read_bytes() == b'{"old":true}'
    assert all(Path(upgraded[name]['path']).read_bytes() == b'{"value":-7,"missing":null}'
               for name in controls)
    assert migration._freeze_controls(source, stage, [], existing=upgraded,
                                     upgrade_from=migration.CONTROL_SCOPE) == upgraded
    assert raw.read_bytes() == unknown.read_bytes() == b'{"original":true}'


@pytest.mark.parametrize('source_name,controls', [
    ('data_finmind', ['complement/json_pipeline_last.json']),
    ('data_openBB', ['_state/public_priority_cursors.json', '_state/public_priority_plan.json',
                     '_state/public_priority_queue_event.json']),
])
def test_v10_atomic_queue_updates_preserve_exact_cold_roundtrip(setup, monkeypatch,
                                                              source_name, controls):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / source_name
    Path(entries[1]['source']).rename(source)
    for name in controls:
        path = source / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b'{"value":-7,"missing":null}')
    original = packed._write_pack
    def updated(root, selected, temporary, **options):
        for name in controls:
            (source / name).write_bytes(b'{"current":true}')
        return original(root, selected, temporary, **options)
    monkeypatch.setattr(packed, '_write_pack', updated)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    restored = fetch_packed_snapshot(private, repo / 'restored', resolve_latest_packed(private, 'private'))
    assert all((restored / name).read_bytes() == b'{"value":-7,"missing":null}' for name in controls)
    assert all((source / name).read_bytes() == b'{"current":true}' for name in controls)


@pytest.mark.parametrize('source_name,controls', [
    ('data_openBB', {'_state/l1_compaction_attempt_latest.json': b'{"state":"running"}',
                     '_state/l1_compaction_latest.json': b'{"count":-7,"missing":null}'}),
    ('data_tw_public', {'state/journals/tpex_daily_ohlcv.jsonl':
                       b'{"rows":7,"missing":null}\n{"rows":-3}\n'}),
    ('data_finlab', {'runs/latest.json': b'{"state":"running","active_key":"price"}'}),
    ('data_tw_public', {'features/tw_public_stock_daily.summary.json': b'{"rows":7}',
                       'features/tw_public_research_wide_2014_v1.research.json': b'{"rows":8}',
                       'features/tw_public_research_wide_2014_v1.parquet': b'closed original table'}),
])
def test_v11_control_delta_keeps_old_capture_and_never_rewalks_payload(
        tmp_path, monkeypatch, source_name, controls):
    source = tmp_path / source_name
    source.mkdir()
    (source / 'status.json').write_bytes(b'{"old":true}')
    stage = tmp_path / 'private/captures'
    previous = migration._freeze_controls(source, stage, [])
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v10', 'source': str(source), 'excluded': []}))
    (source / 'status.json').write_bytes(b'{"current":true}')
    for name, raw in controls.items():
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
    unknown = source / 'raw/state/journals/tpex_daily_ohlcv.jsonl'
    unknown.parent.mkdir(parents=True)
    unknown.write_bytes(b'not a control')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    selected = migration._freeze_controls(source, stage, [], existing=previous,
                                         upgrade_from='recursive_mutable_controls_v10')
    assert set(selected) == {'status.json', *controls}
    assert Path(selected['status.json']['path']).read_bytes() == b'{"old":true}'
    for name, raw in controls.items():
        assert Path(selected[name]['path']).read_bytes() == raw
        (source / name).write_bytes(raw + (b'{"later":true}\n' if name.endswith('.jsonl') else b' '))
    assert migration._freeze_controls(source, stage, [], existing=selected,
                                     upgrade_from=migration.CONTROL_SCOPE) == selected
    assert unknown.read_bytes() == b'not a control'


@pytest.mark.parametrize('source_name,logical,payload,changed', [
    ('data_tw_public', 'state/journals/tpex_daily_ohlcv.jsonl',
     b'{"rows":-7,"missing":null}\n', b'{"rows":-7,"missing":null}\n{"rows":2}\n'),
    ('data_openBB', '_state/l1_compaction_attempt_latest.json',
     b'{"state":"running"}', b'{"state":"completed"}'),
    ('data_openBB', '_state/l1_compaction_latest.json',
     b'{"count":-7,"missing":null}', b'{"count":30}'),
    ('data_finlab', 'runs/latest.json',
     b'{"state":"running","active_key":"price"}', b'{"state":"finished"}'),
    ('data_tw_public', 'features/tw_public_stock_daily.summary.json',
     b'{"rows":7,"missing":null}', b'{"rows":8}'),
    ('data_tw_public', 'features/tw_public_research_wide_2014_v1.research.json',
     b'{"rows":7,"unit":"shares"}', b'{"rows":8}'),
    ('data_tw_public', 'features/tw_public_research_wide_2014_v1.parquet',
     b'closed original table', b'new closed table'),
    ('data_tw_public', 'state/tpex_institutional_trades.json',
     b'{"dataset":"tpex_institutional_trades","checked_through":"2026-11-04"}',
     b'{"dataset":"tpex_institutional_trades","checked_through":"2026-11-05"}'),
    ('data_tw_public', 'shioaji/daily/006204.parquet', b'closed original daily table', b'new daily table'),
    ('data_tw_public', 'shioaji/daily/006204.summary.json', b'{"rows":7}', b'{"rows":8}'),
])
def test_v11_producer_updates_roundtrip_complete_selected_original(
        setup, monkeypatch, source_name, logical, payload, changed):
    import hashlib
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / source_name
    Path(entries[1]['source']).rename(source)
    path = source / logical
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    original = packed._write_pack
    def while_packing(root, selected, temporary, **options):
        path.write_bytes(changed)
        return original(root, selected, temporary, **options)
    monkeypatch.setattr(packed, '_write_pack', while_packing)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    saved = resolve_latest_packed(private, 'private')
    restored = fetch_packed_snapshot(private, repo / 'restored', saved)
    assert (restored / logical).read_bytes() == payload
    assert path.read_bytes() == changed
    preparation = json.loads((args.migration_state / 'preparations/private.json').read_bytes())
    assert preparation['controls'][logical]['sha256'] == hashlib.sha256(payload).hexdigest()
    assert preparation['control_scope'] == (migration.TW_PUBLIC_CONTROL_SCOPE if source_name == 'data_tw_public'
                                            else migration.CONTROL_SCOPE)


def test_v18_public_upgrade_captures_only_reviewed_atomic_outputs(tmp_path, monkeypatch):
    source = tmp_path / 'data_tw_public'
    source.mkdir()
    (source / 'status.json').write_bytes(b'{"prior":true}')
    stage = tmp_path / 'private/captures'
    old = migration._freeze_controls(source, stage, [])
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v17', 'source': str(source), 'excluded': []}))
    captures = {'state/tpex_institutional_trades.json': b'{"dataset":"tpex_institutional_trades"}',
                'shioaji/daily/006204.parquet': b'closed table',
                'shioaji/daily/006204.summary.json': b'{"rows":7}'}
    for name, payload in captures.items():
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    unknown_state = source / 'state/unrelated.json'
    unknown_state.write_bytes(b'{"raw":true}')
    unknown_daily = source / 'shioaji/daily/unknown!.parquet'
    unknown_daily.write_bytes(b'raw not in the symbol writer scope')
    (source / 'status.json').write_bytes(b'{"prior":false}')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    upgraded = migration._freeze_controls(source, stage, [], existing=old,
                                         upgrade_from='recursive_mutable_controls_v17')
    assert set(upgraded) == {'status.json', *captures}
    assert Path(upgraded['status.json']['path']).read_bytes() == b'{"prior":true}'
    for name, payload in captures.items():
        replacement = (source / name).with_name('replacement.tmp')
        replacement.write_bytes(b'{"new":true}')
        replacement.replace(source / name)
        assert Path(upgraded[name]['path']).read_bytes() == payload
    assert unknown_state.read_bytes() == b'{"raw":true}'
    assert unknown_daily.read_bytes() == b'raw not in the symbol writer scope'


@pytest.mark.parametrize('source_name,logical', [
    ('data_finlab', 'runs/latest.json'),
    ('data_tw_public', 'features/tw_public_stock_daily.summary.json'),
])
def test_v12_upgrade_probes_only_named_paths_and_keeps_v11_observations(
        tmp_path, monkeypatch, source_name, logical):
    source = tmp_path / source_name
    source.mkdir()
    (source / 'status.json').write_bytes(b'{"prior":true}')
    stage = tmp_path / 'private/captures'
    old = migration._freeze_controls(source, stage, [])
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v11', 'source': str(source), 'excluded': []}))
    path = source / logical
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'{"current":true}')
    (source / 'status.json').write_bytes(b'{"prior":false}')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    upgraded = migration._freeze_controls(source, stage, [], existing=old,
                                         upgrade_from='recursive_mutable_controls_v11')
    assert set(upgraded) == {'status.json', logical}
    assert Path(upgraded['status.json']['path']).read_bytes() == b'{"prior":true}'
    assert Path(upgraded[logical]['path']).read_bytes() == b'{"current":true}'
    assert migration._freeze_controls(source, stage, [], existing=upgraded,
                                     upgrade_from=migration.CONTROL_SCOPE) == upgraded


@pytest.mark.parametrize('source_name,logical', [
    ('data_finlab', 'raw/runs/latest.json'),
    ('data_tw_public', 'raw/features/tw_public_stock_daily.summary.json'),
    ('foreign_source', 'runs/latest.json'),
    ('data_tw_public', 'features/foreign.summary.json'),
    ('data_tw_public', 'features/foreign.parquet'),
])
def test_v12_named_companions_do_not_admit_foreign_or_raw_lookalikes(tmp_path, source_name, logical):
    source = tmp_path / source_name
    path = source / logical
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"not_a_control":true}')
    assert logical not in migration._freeze_controls(source, tmp_path / 'private/captures', [])


@pytest.mark.parametrize('source_name,logical,payload', [
    ('data_finlab', 'catalog/discovery.json', b'{"keys":["price"],"missing":null}'),
    ('data_openBB', 'logs/supervisor.log', b'original running log\n'),
    ('data_openBB', 'logs/supervisor.log.1', b'previous rotated log\n'),
    ('data_openBB', 'logs/supervisor_launcher.log', b'launcher original\n'),
    ('data_openBB', 'logs/supervisor-launch.log', b'boot original\n'),
    ('data_openBB', '_state/monitor_history.jsonl', b'{"observed":-7,"missing":null}\n'),
    ('data_openBB', '_state/monitor_dashboard_history.jsonl', b'{"progress":0}\n'),
    ('data_openBB', '_state/provider_scheduler.json', b'{"quota":-7,"missing":null}'),
    ('data_openBB', '_state/provider_cooldowns.json', b'{"until":null}'),
    ('data_openBB', '_state/monitor_latest.json', b'{"complete":false}'),
    ('data_openBB', '_state/audit_latest.json', b'{"complete":false}'),
    ('data_openBB', '_state/archive_end_date.txt', b'2026-10-21\n'),
    ('data_openBB', '_state/supervisor.pid', b'4321\n'),
    ('data_openBB', '_state/openbb_l1_compaction.lock', b'{"epoch":1}'),
    ('data_openBB', 'catalog/completeness_contract_summary.json', b'{"passed":false}'),
    ('data_openBB', 'catalog/provider_eta.parquet', b'closed monitor projection'),
    ('data_openBB', 'catalog/coverage.parquet', b'closed catalog projection'),
    ('data_openBB', 'catalog/l1_compaction_audit.parquet', b'closed audit projection'),
])
def test_v13_producer_controls_survive_changes_and_full_original_cold_recovery(
        setup, monkeypatch, source_name, logical, payload):
    from stockagent.data_sync import packed_snapshots as packed
    from stockagent.data_sync import materialized_cache
    # These owned fixtures exercise byte preservation and retirement, not the
    # live host's unrelated /proc permissions. Incomplete scans are covered by
    # the explicit rejection test below; production keeps its fail-closed scan.
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_: [])
    repo, cold, entries, args, policy = setup
    args.retire_staging = True
    source = repo / source_name
    Path(entries[1]['source']).rename(source)
    path = source / logical
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    native = packed._write_pack
    def changed(root, selected, temporary, **options):
        result = native(root, selected, temporary, **options)
        path.write_bytes(payload + b'updated during long packing\n')
        return result
    monkeypatch.setattr(packed, '_write_pack', changed)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    row = result['datasets']['private']
    proof = json.loads(Path(row['recovery_receipt']).read_bytes())
    assert proof['full_original_file_reconstruction_verified'] is True
    assert row['owned_scratch_retirement']['state'] == 'retired'
    private = migration.private_history_root(cold, policy)
    selected = resolve_latest_packed(private, 'private')
    restored = fetch_packed_snapshot(private, repo / 'restored', selected)
    assert (restored / logical).read_bytes() == payload
    assert path.read_bytes() == payload + b'updated during long packing\n'


@pytest.mark.parametrize('source_name,logical,payload', [
    ('data_finlab', 'catalog/discovery.json', b'{"keys":[]}'),
    ('data_openBB', 'logs/supervisor.log', b'first log\n'),
    ('data_openBB', '_state/monitor_history.jsonl', b'{"first":true}\n'),
    ('data_openBB', 'catalog/provider_eta.parquet', b'closed projection'),
])
def test_v13_prepared_delta_never_recensuses_or_replaces_v12_captures(
        tmp_path, monkeypatch, source_name, logical, payload):
    source = tmp_path / source_name
    source.mkdir()
    (source / 'status.json').write_bytes(b'{"first":true}')
    stage = tmp_path / 'private/captures'
    old = migration._freeze_controls(source, stage, [])
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v12', 'source': str(source), 'excluded': []}))
    path = source / logical
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    (source / 'status.json').write_bytes(b'{"first":false}')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw tree walked again'))
    captured = migration._freeze_controls(source, stage, [], existing=old,
                                         upgrade_from='recursive_mutable_controls_v12')
    assert set(captured) == {'status.json', logical}
    assert Path(captured['status.json']['path']).read_bytes() == b'{"first":true}'
    assert Path(captured[logical]['path']).read_bytes() == payload
    path.write_bytes(b'new operational observation\n')
    assert migration._freeze_controls(source, stage, [], existing=captured,
                                      upgrade_from=migration.CONTROL_SCOPE) == captured


FINLAB_INTRADAY_CONTROLS = ('minute_cursor.json', 'market_cursor.json',
                           'source_backoff.json', 'batch_metrics.json',
                           'batch_metrics_seed.json')


@pytest.mark.parametrize('name', FINLAB_INTRADAY_CONTROLS)
def test_v14_finlab_intraday_controls_complete_original_recovery_and_retirement(
        setup, monkeypatch, name):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    args.retire_staging = True
    source = repo / 'data_finlab'
    Path(entries[1]['source']).rename(source)
    path = source / 'intraday' / name
    path.parent.mkdir()
    original = b'{"frontier":-7,"missing":null,"batches":[]}\n'
    path.write_bytes(original)
    native = packed._write_pack
    def changed(root, selected, temporary, **options):
        result = native(root, selected, temporary, **options)
        path.write_bytes(b'{"frontier":99,"batches":[1]}\n')
        return result
    monkeypatch.setattr(packed, '_write_pack', changed)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    row = result['datasets']['private']
    proof = json.loads(Path(row['recovery_receipt']).read_bytes())
    assert proof['full_original_file_reconstruction_verified'] is True
    assert row['owned_scratch_retirement']['state'] == 'retired'
    private = migration.private_history_root(cold, policy)
    selected = resolve_latest_packed(private, 'private')
    restored = fetch_packed_snapshot(private, repo / 'restored', selected)
    assert (restored / 'intraday' / name).read_bytes() == original
    assert path.read_bytes() == b'{"frontier":99,"batches":[1]}\n'


@pytest.mark.parametrize('old_scope', ['recursive_mutable_controls_v12',
                                      'recursive_mutable_controls_v13',
                                      'recursive_mutable_controls_v14'])
def test_v14_preparation_upgrade_retains_native_database_and_only_probes_names(setup, monkeypatch, old_scope):
    repo, cold, entries, args, policy = setup
    source = repo / 'data_finlab'
    Path(entries[1]['source']).rename(source)
    entry = {**entries[1], 'source': str(source)}
    (source / 'status.json').write_bytes(b'{"old":true}')
    database = sqlite3.connect(source / 'state.sqlite3')
    try:
        database.execute('CREATE TABLE observations(value REAL)')
        database.executemany('INSERT INTO observations VALUES (?)', [(-7.0,), (None,)])
        database.commit()
    finally:
        database.close()
    private = migration.private_history_root(cold, policy)
    prepared = migration._private_preparation(entry, args, source, private, policy)
    database_bindings = json.loads(json.dumps(prepared['sqlite_states']))
    assert database_bindings
    prepared['control_scope'] = old_scope
    migration._preparation_path(args, 'private').write_text(json.dumps(prepared))
    stage = Path(prepared['controls_staging'])
    intent_path = stage.with_suffix('.intent.json')
    intent = json.loads(intent_path.read_bytes())
    intent['contract'] = old_scope
    intent_path.write_text(json.dumps(intent))
    intraday = source / 'intraday'
    intraday.mkdir()
    for name in FINLAB_INTRADAY_CONTROLS:
        (intraday / name).write_bytes(b'{"first":-7,"missing":null}')
    (source / 'status.json').write_bytes(b'{"current":true}')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    monkeypatch.setattr(migration, '_snapshot_sqlite', lambda *_a, **_k: pytest.fail('native DB recopied'))
    upgraded = migration._private_preparation(entry, args, source, private, policy)
    assert upgraded['control_scope'] == migration.CONTROL_SCOPE
    assert upgraded['sqlite_states'] == database_bindings
    assert set(upgraded['controls']) == {'status.json', *(f'intraday/{name}' for name in FINLAB_INTRADAY_CONTROLS)}
    assert Path(upgraded['controls']['status.json']['path']).read_bytes() == b'{"old":true}'
    for name in FINLAB_INTRADAY_CONTROLS:
        (intraday / name).write_bytes(b'{"second":true}')
    retried = migration._private_preparation(entry, args, source, private, policy)
    assert retried == upgraded
    assert all(Path(retried['controls'][f'intraday/{name}']['path']).read_bytes()
               == b'{"first":-7,"missing":null}' for name in FINLAB_INTRADAY_CONTROLS)


@pytest.mark.parametrize('name', FINLAB_INTRADAY_CONTROLS)
def test_v14_finlab_intraday_capture_honors_exclusions_and_validates_json(tmp_path, name):
    source = tmp_path / 'data_finlab'
    path = source / 'intraday' / name
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"partial":')
    assert migration._freeze_controls(source, tmp_path / 'excluded/captures', ['intraday'],
                                     upgrade_from='recursive_mutable_controls_v13') == {}
    stage = tmp_path / 'private/captures'
    with pytest.raises(ValueError):
        migration._freeze_controls(source, stage, [], upgrade_from='recursive_mutable_controls_v13')
    assert not (stage / 'intraday' / name).exists()
    assert path.read_bytes() == b'{"partial":'


@pytest.mark.parametrize('name', ['head.json', 'repair_plan.json'])
def test_v15_finmind_announcement_heads_upgrade_without_recopying_state(setup, monkeypatch, name):
    repo, cold, entries, args, policy = setup
    source = repo / 'data_finmind'
    Path(entries[1]['source']).rename(source)
    entry = {**entries[1], 'source': str(source)}
    (source / 'status.json').write_bytes(b'{"first":true}')
    with sqlite3.connect(source / 'state.sqlite3') as database:
        database.execute('CREATE TABLE observations(value REAL)')
        database.execute('INSERT INTO observations VALUES (-7)')
    private = migration.private_history_root(cold, policy)
    prepared = migration._private_preparation(entry, args, source, private, policy)
    bindings = json.loads(json.dumps(prepared['sqlite_states']))
    prepared['control_scope'] = 'recursive_mutable_controls_v14'
    migration._preparation_path(args, 'private').write_text(json.dumps(prepared))
    stage = Path(prepared['controls_staging'])
    intent_path = stage.with_suffix('.intent.json')
    intent = json.loads(intent_path.read_bytes())
    intent['contract'] = prepared['control_scope']
    intent_path.write_text(json.dumps(intent))
    head = source / 'announcements' / name
    head.parent.mkdir()
    original = b'{"requests":[],"value":-7,"missing":null}\n'
    head.write_bytes(original)
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    monkeypatch.setattr(migration, '_snapshot_sqlite', lambda *_a, **_k: pytest.fail('native DB recopied'))
    upgraded = migration._private_preparation(entry, args, source, private, policy)
    assert upgraded['control_scope'] == migration.CONTROL_SCOPE
    assert upgraded['sqlite_states'] == bindings
    logical = head.relative_to(source).as_posix()
    assert set(upgraded['controls']) == {'status.json', logical}
    assert Path(upgraded['controls'][logical]['path']).read_bytes() == original
    head.write_bytes(b'{"new":true}')
    assert migration._private_preparation(entry, args, source, private, policy) == upgraded


@pytest.mark.parametrize('name', ['head.json', 'repair_plan.json'])
def test_v15_finmind_announcement_heads_reject_incomplete_json_and_honor_exclusions(tmp_path, name):
    source = tmp_path / 'data_finmind'
    path = source / 'announcements' / name
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"partial":')
    assert migration._freeze_controls(source, tmp_path / 'excluded/captures', ['announcements'],
                                     upgrade_from='recursive_mutable_controls_v14') == {}
    stage = tmp_path / 'private/captures'
    with pytest.raises(ValueError):
        migration._freeze_controls(source, stage, [], upgrade_from='recursive_mutable_controls_v14')
    assert not (stage / path.relative_to(source)).exists()
    assert path.read_bytes() == b'{"partial":'


@pytest.mark.parametrize('name', ['head.json', 'repair_plan.json'])
def test_v15_finmind_announcement_heads_keep_first_bytes_through_complete_recovery(setup, monkeypatch, name):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    args.retire_staging = True
    source = repo / 'data_finmind'
    Path(entries[1]['source']).rename(source)
    path = source / 'announcements' / name
    path.parent.mkdir()
    original = b'{"requests":[],"value":-7,"missing":null}\n'
    path.write_bytes(original)
    native = packed._write_pack
    def changed(root, selected, temporary, **options):
        result = native(root, selected, temporary, **options)
        path.write_bytes(b'{"requests":[1],"value":99}')
        return result
    monkeypatch.setattr(packed, '_write_pack', changed)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    row = result['datasets']['private']
    assert json.loads(Path(row['recovery_receipt']).read_bytes())['full_original_file_reconstruction_verified']
    assert row['owned_scratch_retirement']['state'] == 'retired'
    private = migration.private_history_root(cold, policy)
    restored = fetch_packed_snapshot(private, repo / 'restored', resolve_latest_packed(private, 'private'))
    assert (restored / path.relative_to(source)).read_bytes() == original
    assert path.read_bytes() == b'{"requests":[1],"value":99}'


@pytest.mark.parametrize('key', ['dividend_otc:權息', 'management_change_events:變更交易開始日'])
def test_v17_finlab_empty_evidence_keeps_original_control_and_raw_through_recovery(setup, monkeypatch, key):
    from stockagent.data.finlab_acquisition_contract import safe_stem
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    args.retire_staging = True
    source = repo / 'data_finlab'
    Path(entries[1]['source']).rename(source)
    directory = source / 'empty_evidence'
    directory.mkdir()
    name = safe_stem(key) + '-' + 'a' * 64
    report = directory / (name + '.json')
    raw = directory / (name + '.feather')
    original = b'{"raw_non_null_values":0,"usable_observations":false,"observed_at_utc":"first"}'
    report.write_bytes(original)
    raw.write_bytes(b'exact immutable null-source evidence')
    native = packed._write_pack
    def changed(root, selected, temporary, **options):
        result = native(root, selected, temporary, **options)
        report.write_bytes(b'{"raw_non_null_values":0,"observed_at_utc":"later"}')
        return result
    monkeypatch.setattr(packed, '_write_pack', changed)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    row = result['datasets']['private']
    assert row['owned_scratch_retirement']['state'] == 'retired'
    assert json.loads(Path(row['recovery_receipt']).read_bytes())['full_original_file_reconstruction_verified']
    private = migration.private_history_root(cold, policy)
    restored = fetch_packed_snapshot(private, repo / 'restored', resolve_latest_packed(private, 'private'))
    assert (restored / report.relative_to(source)).read_bytes() == original
    assert (restored / raw.relative_to(source)).read_bytes() == raw.read_bytes()
    assert report.read_bytes() != original


def test_v17_finlab_empty_evidence_upgrade_probes_exact_names_only(tmp_path, monkeypatch):
    from stockagent.data.finlab_acquisition_contract import safe_stem
    source = tmp_path / 'data_finlab'
    evidence = source / 'empty_evidence'
    evidence.mkdir(parents=True)
    valid = safe_stem('management_change_events:變更交易開始日') + '-' + 'b' * 64 + '.json'
    names = [valid, 'arbitrary.json', valid.replace('b' * 64, 'X' * 64),
             safe_stem('other:key') + '-' + 'b' * 64 + '.json', valid.replace('.json', '.feather')]
    for name in names:
        (evidence / name).write_bytes(b'{"value":-3,"missing":null}')
    stage = tmp_path / 'private/controls'
    stage.parent.mkdir()
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v16', 'source': str(source), 'excluded': []}))
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw/database census on upgrade'))
    captured = migration._freeze_controls(source, stage, [], upgrade_from='recursive_mutable_controls_v16')
    assert set(captured) == {'empty_evidence/' + valid}
    original = (evidence / valid).read_bytes()
    (evidence / valid).write_bytes(b'{"new":true}')
    assert migration._freeze_controls(source, stage, [], existing=captured,
        upgrade_from='recursive_mutable_controls_v16') == captured
    assert Path(captured['empty_evidence/' + valid]['path']).read_bytes() == original
    assert migration._freeze_controls(source, tmp_path / 'excluded/controls', ['empty_evidence'],
        upgrade_from='recursive_mutable_controls_v16') == {}


def test_v17_finlab_empty_evidence_rejects_redirection_and_partial_json(tmp_path):
    from stockagent.data.finlab_acquisition_contract import safe_stem
    source = tmp_path / 'data_finlab'
    evidence = source / 'empty_evidence'
    evidence.mkdir(parents=True)
    name = safe_stem('dividend_otc:權息') + '-' + 'a' * 64 + '.json'
    (evidence / name).write_bytes(b'{"unfinished":')
    with pytest.raises(ValueError):
        migration._freeze_controls(source, tmp_path / 'partial/controls', [],
            upgrade_from='recursive_mutable_controls_v16')
    other = tmp_path / 'other'
    evidence.rename(other)
    evidence.symlink_to(other, target_is_directory=True)
    with pytest.raises(SnapshotError, match='empty evidence directory is redirected'):
        migration._freeze_controls(source, tmp_path / 'redirect/controls', [],
            upgrade_from='recursive_mutable_controls_v16')


def test_finlab_only_uncommitted_writer_siblings_may_disappear_during_full_recovery(setup, monkeypatch):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / 'data_finlab'
    Path(entries[1]['source']).rename(source)
    staging = ['datasets/.finlab-2c3a7_3z.parquet.tmp',
        'intraday/objects/.finlab-intraday-abcdefgh.parquet.tmp',
        'intraday/objects/.finlab-unit-abcdefgh.parquet.tmp',
        'intraday/objects/.finlab-derived-abcdefgh.parquet.tmp',
        'receipts/.finlab-abcdefgh.json.tmp',
        'intraday/batch_receipts/.finlab-abcdefgh.json.tmp',
        'intraday/receipts/symbol/.finlab-abcdefgh.json.tmp',
        'intraday/derived_minute/receipts/symbol/.finlab-abcdefgh.json.tmp',
        'intraday/derived_minute/versions/symbol/2026-10-22/.finlab-abcdefgh.json.tmp',
        'versions/symbol/.finlab-abcdefgh.json.tmp',
        'raw/tmpabcdefgh.feather.tmp', 'empty_evidence/tmpabcdefgh.tmp',
        'raw_receipts/.raw-abcdefgh', 'empty_evidence/.raw-abcdefgh']
    originals = {'datasets/price-sha.parquet': b'original parquet observation',
        'intraday/objects/symbol-day-sha.parquet': b'original intraday observation',
        'raw/original.feather': b'original raw response',
        'empty_evidence/original.feather': b'original null evidence',
        'raw_receipts/original.json': b'{"value":-7,"missing":null}',
        'raw/.finlab-abcdefgh.parquet.tmp': b'an unreviewed lookalike stays selected'}
    for logical, payload in {**dict.fromkeys(staging, b'uncommitted'), **originals}.items():
        target = source / logical
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
    native = packed._write_pack
    def promoted(root, selected, temporary, **options):
        result = native(root, selected, temporary, **options)
        for logical in staging:
            (source / logical).unlink(missing_ok=True)  # Simulated original writer, not migration cleanup.
        return result
    monkeypatch.setattr(packed, '_write_pack', promoted)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    row = result['datasets']['private']
    assert row['source_files'] == len(originals) + 1  # The fixture's raw.txt also remains.
    assert json.loads(Path(row['recovery_receipt']).read_bytes())['full_original_file_reconstruction_verified']
    private = migration.private_history_root(cold, policy)
    selected = resolve_latest_packed(private, 'private')
    assert 'finlab_atomic_sibling_v1' in selected.manifest['source']['selection']['private_staging_file_rules']
    restored = fetch_packed_snapshot(private, repo / 'restored', selected)
    assert all((restored / logical).read_bytes() == payload for logical, payload in originals.items())
    assert all(not (restored / logical).exists() for logical in staging)
    assert all((source / logical).read_bytes() == payload for logical, payload in originals.items())


@pytest.mark.parametrize('source_name,logical', [
    ('data_finlab', 'raw/catalog/discovery.json'),
    ('foreign', 'catalog/discovery.json'),
    ('data_openBB', 'raw/logs/supervisor.log'),
    ('foreign', 'logs/supervisor.log'),
    ('data_openBB', 'logs/unreviewed.log'),
    ('data_openBB', '_state/unreviewed.jsonl'),
    ('data_openBB', 'catalog/unreviewed.parquet'),
    ('data_finlab', 'raw/intraday/batch_metrics.json'),
    ('data_finlab', 'intraday/unreviewed.json'),
    ('data_finlab', 'intraday/batch_receipts/fixed-batch.json'),
    ('foreign', 'intraday/batch_metrics.json'),
    ('data_finmind', 'raw/announcements/repair_plan.json'),
    ('data_finmind', 'announcements/checks/repair_plan.json'),
    ('data_finmind', 'announcements/unreviewed.json'),
    ('foreign', 'announcements/repair_plan.json'),
    ('data_finlab', 'datasets/final.parquet'),
    ('foreign', 'datasets/.finlab-2c3a7_3z.parquet.tmp'),
])
def test_v13_control_lookalikes_still_reject_raw_mutation(setup, monkeypatch, source_name, logical):
    from stockagent.data_sync import packed_snapshots as packed
    repo, _, entries, args, _ = setup
    source = repo / source_name
    Path(entries[1]['source']).rename(source)
    path = source / logical
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'original raw observation\n')
    native = packed._write_pack
    def changed(root, selected, temporary, **options):
        result = native(root, selected, temporary, **options)
        path.write_bytes(b'changed raw observation\n')
        return result
    monkeypatch.setattr(packed, '_write_pack', changed)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['datasets']['private']['state'] == 'waiting_retry'
    assert 'changed while packing' in result['datasets']['private']['error']


@pytest.mark.parametrize('payload', [b'{"partial":', b'{"complete":true}', b'not JSON\n',
                                     b'{"complete":true}\n{"partial":'])
def test_v13_streamed_journal_rejects_partial_records_and_keeps_source(tmp_path, payload):
    source = tmp_path / 'data_openBB'
    path = source / '_state/monitor_history.jsonl'
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    stage = tmp_path / 'private/captures'
    with pytest.raises((SnapshotError, ValueError)):
        migration._freeze_controls(source, stage, [], upgrade_from='recursive_mutable_controls_v12')
    assert path.read_bytes() == payload
    assert not (stage / path.relative_to(source)).exists()
    assert not list(stage.rglob('*.partial'))


def test_v13_large_operational_log_has_bounded_memory_and_retains_first_capture(tmp_path):
    import tracemalloc
    source = tmp_path / 'data_openBB'
    path = source / 'logs/supervisor.log'
    path.parent.mkdir(parents=True)
    with path.open('wb') as stream:
        stream.truncate(70 * 1024**2)
    stage = tmp_path / 'private/captures'
    tracemalloc.start()
    try:
        captured = migration._freeze_controls(source, stage, [], upgrade_from='recursive_mutable_controls_v12')
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    row = captured['logs/supervisor.log']
    assert row['bytes'] == 70 * 1024**2 and peak < 32 * 1024**2
    assert row['capture_kind'] == 'verified_operational_log_prefix'
    assert migration.sha256_file(path) == row['sha256']
    path.write_bytes(b'new log\n')
    # Recover an atomic installed capture after a crash before receipt save.
    assert migration._freeze_controls(source, stage, [], upgrade_from='recursive_mutable_controls_v12') == captured


def test_openbb_supervisor_capture_accepts_verified_prefix_during_append(tmp_path, monkeypatch):
    path = tmp_path/'data_openBB/logs/supervisor.log'
    path.parent.mkdir(parents=True)
    original = b'original complete observation\n'
    path.write_bytes(original)
    target = tmp_path/'captures/supervisor.log'
    target.parent.mkdir()
    native = migration._require_capture_headroom
    def append_after_open(directory, length):
        native(directory, length)
        with path.open('ab') as output:
            output.write(b'new later observation\n')
    monkeypatch.setattr(migration, '_require_capture_headroom', append_after_open)
    row = migration._freeze_streamed_observation(path, target, 'logs/supervisor.log',
        capture_kind='verified_operational_log_prefix', allow_growing_log_prefix=True)
    assert target.read_bytes() == original and path.read_bytes().startswith(original)
    assert row['bytes'] == len(original) and row['capture_kind'] == 'verified_operational_log_prefix'
    assert row['sha256'] == migration.sha256_file(target)


def test_openbb_supervisor_capture_rejects_in_place_rewrite(tmp_path, monkeypatch):
    path = tmp_path/'data_openBB/logs/supervisor.log'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'a'*128)
    target = tmp_path/'captures/supervisor.log'
    target.parent.mkdir()
    native = migration._require_capture_headroom
    def rewrite_after_open(directory, length):
        native(directory, length)
        path.write_bytes(b'b'*128 if path.read_bytes() == b'a'*128 else b'a'*128)
    monkeypatch.setattr(migration, '_require_capture_headroom', rewrite_after_open)
    with pytest.raises(SnapshotError, match='changed during capture'):
        migration._freeze_streamed_observation(path, target, 'logs/supervisor.log',
            capture_kind='verified_operational_log_prefix', allow_growing_log_prefix=True)
    assert not target.exists() and not list(target.parent.glob('*.partial'))


@pytest.mark.parametrize('logical', ['logs/supervisor.log', '_state/monitor_history.jsonl',
                                     'catalog/discovery.json'])
def test_v13_named_observations_honor_excluded_trees(tmp_path, logical):
    source = tmp_path / ('data_finlab' if logical.startswith('catalog/') else 'data_openBB')
    path = source / logical
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"raw":true}\n')
    assert migration._freeze_controls(source, tmp_path / 'private/captures', [logical.split('/')[0]],
        upgrade_from='recursive_mutable_controls_v12') == {}


@pytest.mark.parametrize('large', [False, True])
def test_v13_nonblocking_regular_open_cannot_hang_on_substituted_fifo(tmp_path, monkeypatch, large):
    import os
    source = tmp_path / ('data_openBB' if large else 'data_finlab')
    path = source / ('logs/supervisor.log' if large else 'catalog/discovery.json')
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"first":true}\n')
    native = migration.os.open
    def replaced(target, flags, *args, **kwargs):
        if Path(target) == path:
            assert flags & os.O_NONBLOCK and flags & os.O_NOFOLLOW
            path.unlink()
            os.mkfifo(path)
        return native(target, flags, *args, **kwargs)
    monkeypatch.setattr(migration.os, 'open', replaced)
    with pytest.raises(SnapshotError, match='regular'):
        migration._freeze_controls(source, tmp_path / 'private/captures', [],
                                  upgrade_from='recursive_mutable_controls_v12')
    assert not list((tmp_path / 'private/captures').rglob('*.partial'))


@pytest.mark.parametrize('payload', [b'{"partial":', b'{"complete":true}', b'not JSON\n',
                                     b'{"complete":true}\n{"partial":'])
def test_v11_query_journal_rejects_partial_or_malformed_without_truncation(tmp_path, payload):
    source = tmp_path / 'data_tw_public'
    path = source / 'state/journals/tpex_daily_ohlcv.jsonl'
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    stage = tmp_path / 'private/captures'
    with pytest.raises((SnapshotError, ValueError)):
        migration._freeze_controls(source, stage, [])
    assert path.read_bytes() == payload
    assert not (stage / path.relative_to(source)).exists()


def test_v11_query_journal_delta_honors_excluded_subtree(tmp_path):
    source = tmp_path / 'data_tw_public'
    path = source / 'state/journals/tpex_daily_ohlcv.jsonl'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"rows":-7}\n')
    result = migration._freeze_controls(source, tmp_path / 'private/captures', ['state'],
                                        upgrade_from='recursive_mutable_controls_v10')
    assert not result


@pytest.mark.parametrize('source_name,logical', [
    ('data_tw_public', 'raw/state/journals/tpex_daily_ohlcv.jsonl'),
    ('unrelated', 'state/journals/tpex_daily_ohlcv.jsonl'),
    ('data_openBB', 'raw/l1_compaction_attempt_latest.json'),
])
def test_v11_similar_raw_or_foreign_paths_still_reject_payload_mutation(
        setup, monkeypatch, source_name, logical):
    from stockagent.data_sync import packed_snapshots as packed
    repo, _, entries, args, _ = setup
    source = repo / source_name
    Path(entries[1]['source']).rename(source)
    path = source / logical
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'{"original":-7}\n')
    original = packed._write_pack
    def changed(root, selected, temporary, **options):
        result = original(root, selected, temporary, **options)
        path.write_bytes(b'{"original":-7000}\n')
        return result
    monkeypatch.setattr(packed, '_write_pack', changed)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['datasets']['private']['state'] == 'waiting_retry'
    assert path.read_bytes() == b'{"original":-7000}\n'


def test_owned_scratch_progress_distinguishes_retirement_from_recovery(tmp_path, monkeypatch):
    import hashlib
    from stockagent.data_sync import materialized_cache
    operation = tmp_path / 'operation'
    capture = operation / 'controls/owned/status.json'
    capture.parent.mkdir(parents=True)
    raw = b'{"raw":-7,"missing":null}'
    capture.write_bytes(raw)
    observations = []
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_: [])
    result = migration._retire_owned_scratch(operation, 'fixture', {'frozen_control_files': {
        'status.json': {'path': str(capture), 'sha256': hashlib.sha256(raw).hexdigest()}}},
        progress=observations.append)
    assert result['state'] == 'retired'
    assert [row['stage'] for row in observations] == [
        'verify-owned-preparation-scratch', 'check-owned-scratch-process-references',
        'unlink-owned-preparation-scratch', 'owned-preparation-scratch-retired']
    assert observations[-1]['completed_items'] == observations[-1]['total_items'] == 1
    assert all(row['acceptance'] is False and row['source_files_deleted'] == 0
               and row['cold_objects_deleted'] == 0 and row['nas_files_deleted'] == 0
               for row in observations)
    assert not capture.exists()


@pytest.mark.parametrize('changed', [False, True])
def test_interrupted_scratch_hash_reuses_only_the_same_inode_generation(tmp_path, monkeypatch, changed):
    from stockagent.data_sync import materialized_cache
    operation = tmp_path/'operation'
    root = operation/'controls'
    root.mkdir(parents=True)
    paths = [root/'first', root/'second']
    controls = {}
    for index, path in enumerate(paths):
        path.write_bytes(bytes([index]))
        controls[path.name] = {'path':str(path), 'sha256':migration.sha256_file(path)}
    original = migration.sha256_file
    reads = []
    def interrupt_second(path):
        reads.append(path.name)
        if path == paths[1]:
            raise InterruptedError('test interrupted between files')
        return original(path)
    # Advance the checkpoint wall clock after the first complete digest.
    with monkeypatch.context() as patch:
        clock = iter(range(0, 1000, 31))
        patch.setattr(migration.time, 'monotonic', lambda:next(clock))
        patch.setattr(migration, 'sha256_file', interrupt_second)
        with pytest.raises(InterruptedError):
            migration._retire_owned_scratch(operation, 'data', {'frozen_control_files':controls})
    receipt = json.loads((operation/'scratch-retirement/data.json').read_bytes())
    assert receipt['files'][str(paths[0])]['state'] == 'hash_verified' and all(p.exists() for p in paths)
    def record(path):
        reads.append(path.name)
        return original(path)
    monkeypatch.setattr(migration, 'sha256_file', record)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *args, **kwargs:[])
    reads.clear()
    if changed:
        paths[0].write_bytes(b'X')
        with pytest.raises(SnapshotError, match='identity/link/hash changed'):
            migration._retire_owned_scratch(operation,'data',{'frozen_control_files':controls})
        assert reads == ['first'] and all(p.exists() for p in paths)
        return
    assert migration._retire_owned_scratch(operation,'data',{'frozen_control_files':controls})['state'] == 'retired'
    assert reads == ['second']


def test_finlab_scratch_retires_shared_names_and_keeps_producer_data(tmp_path, monkeypatch):
    import hashlib
    from stockagent.data_sync import materialized_cache

    operation = tmp_path / 'operation'
    donor = tmp_path / 'producer.parquet'
    raw = b'fixed FinLab partition'
    donor.write_bytes(raw)
    donor.chmod(0o444)
    controls = {}
    for generation in ('a' * 24, 'b' * 24):
        logical = f'normalized/builds/{generation}/part-2024.parquet'
        alias = operation / 'controls/capture' / logical
        alias.parent.mkdir(parents=True)
        alias.hardlink_to(donor)
        controls[logical] = {'path': str(alias), 'bytes': len(raw),
                             'sha256': hashlib.sha256(raw).hexdigest(),
                             'capture_kind': 'closed_atomic_published_payload'}
    paths = [Path(row['path']) for row in controls.values()]
    hashes = []
    original_hash = migration.sha256_file

    def checksum(path):
        hashes.append(path)
        return original_hash(path)

    def has_reference(targets, *, inode_keys, include_current_process):
        assert targets == paths
        assert inode_keys == {(donor.stat().st_dev, donor.stat().st_ino)} and include_current_process
        return ['producer-reference']

    publication = {'frozen_control_files': controls}
    monkeypatch.setattr(migration, 'sha256_file', checksum)
    monkeypatch.setattr(materialized_cache, 'process_references_many', has_reference)
    held = migration._retire_owned_scratch(operation, 'finlab-research', publication)
    assert held['state'] == 'waiting' and all(path.exists() for path in paths)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *args, **kwargs: [])
    retired = migration._retire_owned_scratch(operation, 'finlab-research', publication)
    assert hashes == paths[:1]
    assert retired['state'] == 'retired' and retired['allocated_bytes_reclaimed'] == 0
    assert donor.read_bytes() == raw and donor.stat().st_nlink == 1
    assert all(not path.exists() for path in paths)


def test_owned_scratch_rejects_hardlinks_outside_producer_contract(tmp_path):
    import hashlib

    operation = tmp_path / 'operation'
    path = operation / 'controls/capture/status.json'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'preserve this')
    shared = tmp_path / 'elsewhere.json'
    shared.hardlink_to(path)
    controls = {'status.json': {'path': str(path), 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}}
    with pytest.raises(SnapshotError, match='identity/link/hash'):
        migration._retire_owned_scratch(operation, 'finlab-research', {'frozen_control_files': controls})
    assert path.samefile(shared)


@pytest.mark.parametrize('payload', [b'{"partial":', b'{"complete":true}', b'not JSON\n'])
def test_public_catalog_version_capture_never_silently_truncates_invalid_rows(tmp_path, payload):
    source = tmp_path / 'data_tw_public'
    path = source / 'metadata/catalog_versions.jsonl'
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    with pytest.raises((SnapshotError, ValueError)):
        migration._freeze_controls(source, tmp_path / 'private/captures', [])
    assert path.read_bytes() == payload


def test_unrelated_metadata_directory_is_not_a_public_catalog_control(tmp_path):
    source = tmp_path / 'unrelated'
    (source / 'metadata').mkdir(parents=True)
    (source / 'metadata/original.json').write_bytes(b'{"original":-7}')
    (source / 'metadata/original_versions.jsonl').write_bytes(b'{"original":-7}\n')
    assert not migration._freeze_controls(source, tmp_path / 'private/captures', [])


def test_public_catalog_updates_do_not_invalidate_complete_cold_roundtrip(setup, monkeypatch):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / 'data_tw_public'
    Path(entries[1]['source']).rename(source)
    (source / 'metadata').mkdir()
    originals = {'metadata/mof_customs_trade.json': b'{"publishedDate":"2026-10-16"}',
                 'metadata/catalog_versions.jsonl': b'{"value":-7,"missing":null}\n'}
    for name, raw in originals.items():
        (source / name).write_bytes(raw)
    original = packed._write_pack
    def updated(root, selected, temporary, **options):
        for name in originals:
            (source / name).write_bytes(b'{"newer":true}\n')
        return original(root, selected, temporary, **options)
    monkeypatch.setattr(packed, '_write_pack', updated)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    restored = fetch_packed_snapshot(private, repo / 'restored', resolve_latest_packed(private, 'private'))
    assert all((restored / name).read_bytes() == raw for name, raw in originals.items())
    assert all((source / name).read_bytes() == b'{"newer":true}\n' for name in originals)


@pytest.mark.parametrize('tamper', [False, True])
def test_large_control_evidence_stays_out_of_progress_but_is_verified_before_retirement(setup, monkeypatch, tamper):
    repo, _, entries, args, _ = setup
    source = Path(entries[1]['source'])
    (source / 'status.json').write_bytes(b'{"value":-7}')
    monkeypatch.setattr(migration, 'FROZEN_CONTROLS_INLINE_LIMIT', 0)
    from stockagent.data_sync import materialized_cache
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_: [])
    original = migration._recover
    def recovered(*call_args, **options):
        result = original(*call_args, **options)
        if tamper:
            path = args.migration_state / 'preparations/private.json'
            path.write_bytes(path.read_bytes() + b'\n')
        return result
    monkeypatch.setattr(migration, '_recover', recovered)
    args.retire_staging = True
    result = migration.migrate_catalog(repo, args, [entries[1]])
    row = result['datasets']['private']
    assert 'frozen_control_files' not in row['publication']
    assert row['publication']['frozen_controls_receipt']['files'] == 1
    assert 'files' not in row.get('owned_scratch_retirement', {})
    captured = json.loads((args.migration_state / 'preparations/private.json').read_bytes())['controls']['status.json']
    assert Path(captured['path']).exists() is tamper
    assert row['state'] == ('waiting_retry' if tamper else 'verified')
    if tamper:
        assert 'exact preparation' in row['error']
    assert (source / 'status.json').read_bytes() == b'{"value":-7}'


def test_control_freeze_accepts_atomic_replace_but_captures_the_original_fd(tmp_path, monkeypatch):
    import os
    source, stage = tmp_path / 'source', tmp_path / 'controls' / 'stage'
    source.mkdir()
    original = source / 'status.json'
    original.write_text('{"value":1}')
    replacement = tmp_path / 'replacement.json'
    replacement.write_text('{"value":2}')
    native, replaced = os.fstat, []
    def replace_after_open(descriptor):
        result = native(descriptor)
        if not replaced and os.readlink(f'/proc/self/fd/{descriptor}') == str(original):
            os.replace(replacement, original)
            replaced.append(True)
        return result
    monkeypatch.setattr(migration.os, 'fstat', replace_after_open)
    result = migration._freeze_controls(source, stage, [])
    assert replaced
    assert Path(result['status.json']['path']).read_text() == '{"value":1}'
    assert original.read_text() == '{"value":2}'
    assert migration._freeze_controls(source, stage, []) == result


def test_control_census_reports_progress_without_stating_immutable_payloads(tmp_path, monkeypatch):
    source, staging = tmp_path / 'source', tmp_path / 'controls/capture'
    source.mkdir()
    for index in range(2048):
        (source / f'{index}.parquet').write_bytes(b'raw')
    (source / 'status.json').write_text('{"value":1}')
    (source / '.sync.lock').write_bytes(b'lock state')
    native = Path.lstat
    def reject_unneeded_stat(path, *args, **options):
        if path.parent == source and path.suffix == '.parquet':
            pytest.fail('control discovery stated an immutable payload')
        return native(path, *args, **options)
    monkeypatch.setattr(Path, 'lstat', reject_unneeded_stat)
    ticks = iter(range(0, 1000, 6))
    monkeypatch.setattr(migration.time, 'monotonic', lambda: next(ticks))
    progress = []
    controls = migration._freeze_controls(source, staging, [], progress=progress.append)
    assert set(controls) == {'status.json', '.sync.lock'}
    assert len(progress) >= 3 and progress[-1]['files_examined'] == 2050
    assert progress[-1]['controls_frozen'] == 2
    assert progress[-1]['control_bytes_frozen'] == sum(row['bytes'] for row in controls.values())
    assert all(row['files_total'] is None and row['acceptance'] is False for row in progress)


def test_sqlite_discovery_avoids_every_non_database_stat_and_reports_progress(tmp_path, monkeypatch):
    source = tmp_path / 'source'
    source.mkdir()
    for index in range(2048):
        (source / f'{index}.parquet').write_bytes(b'raw')
    (source / 'history.SQLITE3').write_bytes(b'SQLite format 3\x00')
    (source / 'not-a-database.db').write_bytes(b'raw')
    (source / 'link.sqlite').symlink_to('history.SQLITE3')
    native = Path.lstat
    def reject_payload_stat(path, *args, **options):
        if path.parent == source and path.suffix == '.parquet':
            pytest.fail('database discovery stated an unrelated payload')
        return native(path, *args, **options)
    monkeypatch.setattr(Path, 'lstat', reject_payload_stat)
    ticks = iter(range(0, 1000, 6))
    monkeypatch.setattr(migration.time, 'monotonic', lambda: next(ticks))
    progress = []
    assert migration._sqlite_databases(source, [], progress=progress.append) == [source / 'history.SQLITE3']
    assert len(progress) >= 3 and progress[-1]['files_examined'] == 2051
    assert progress[-1]['sqlite_states_discovered'] == 1
    assert all(row['files_total'] is None and row['acceptance'] is False for row in progress)


def test_finmind_shared_census_matches_separate_control_and_database_walks(tmp_path, monkeypatch):
    source = tmp_path / "data_finmind"
    for relative in ("raw/immutable", "state/nested", "announcements", "never/hidden", "latest/leaf", "option"):
        (source / relative).mkdir(parents=True)
    for relative in ("latest/some.json", "latest/leaf/mixed.JSON", "announcements/head.json", "cursor.json",
                     "state/nested/trial_state.json", "state/.sync.lock", "raw/immutable/unrelated.json",
                     "raw/immutable/daily.parquet", "never/hidden/status.json"):
        (source / relative).write_bytes(b"{}")
    for relative in ("b.db", "a.SQLITE", "state/nested/new.sqlite3", "never/hidden/h.db",
                     "state/skip.db", "option/name.txt"):
        (source / relative).write_bytes(b"SQLite format 3\x00")
    (source / "link.DB").symlink_to("a.SQLITE")
    (source / "linked").symlink_to("never/hidden", target_is_directory=True)
    (source / "negative.SQLITE").write_bytes(b"ordinary")
    os.mkfifo(source / "pipe.db")
    excluded = ["never", "state/skip.db"]
    mounts = ((source, source.stat().st_dev, source.stat().st_ino),)
    dbs = migration._sqlite_databases(source, excluded)
    controls = migration._freeze_controls(source, tmp_path / "first", excluded, local_mounts=mounts)
    reads = []
    scan = os.scandir
    def count(fd):
        if isinstance(fd, int):
            reads.append(os.fstat(fd).st_ino)
        return scan(fd)
    monkeypatch.setattr(os, "scandir", count)
    seen, events = [], []
    joint = migration._freeze_controls(source, tmp_path / "second", excluded, local_mounts=mounts,
                                        discover_sqlite=seen, progress=events.append)
    assert len(set(reads)) == len(reads) == 9
    assert set(seen) == set(dbs) == {source / n for n in ("b.db", "a.SQLITE", "state/nested/new.sqlite3")}
    assert {k:v['sha256'] for k,v in controls.items()} == {k:v['sha256'] for k,v in joint.items()}
    assert set(joint) == {"latest/some.json", "latest/leaf/mixed.JSON", "announcements/head.json",
                          "cursor.json", "state/nested/trial_state.json", "state/.sync.lock"}
    assert events[-1]["additional_sqlite_found"] == 3 and not events[-1]["acceptance"]
    assert migration._finmind_sqlite_hints(source, excluded,
        ["negative.SQLITE", "state/skip.db", "never/hidden/h.db", "linked/h.db",
         "a.SQLITE", "link.DB", "pipe.db", "gone.db"]) == [source / 'a.SQLITE']
    with pytest.raises(SnapshotError, match='unsafe'):
        migration._finmind_sqlite_hints(source, excluded, ['../outside.db'])
    (source / 'b.db-wal').mkdir()
    with pytest.raises(SnapshotError, match='regular file'):
        migration._finmind_sqlite_exclusions(source, 'b.db')


@pytest.mark.parametrize("case", ["root", "descendant", "interrupted", "named_only"])
def test_finmind_shared_census_requires_full_stable_controls(tmp_path, case):
    source = tmp_path / 'data_finmind'
    child = source / "no_controls"
    child.mkdir(parents=True)
    (child / 'raw').write_bytes(b'raw')
    mounts = ((child, child.stat().st_dev + int(case == 'descendant'), child.stat().st_ino),
              (source, source.stat().st_dev, source.stat().st_ino + int(case == 'root')))
    def check(event):
        if case == 'interrupted' and event['files_examined']:
            raise InterruptedError()
    with pytest.raises(InterruptedError if case == 'interrupted' else SnapshotError):
        migration._freeze_controls(source, tmp_path / "capture", [], local_mounts=mounts, discover_sqlite=[],
            progress=check, upgrade_from=migration.CONTROL_SCOPE if case == "named_only" else None)


@pytest.mark.parametrize('mode', ['same', 'extra', 'no_hints', 'stale_owner', 'changed_mount', 'interrupted'])
def test_finmind_shared_census_replays_native_intents_before_closure(setup, monkeypatch, tmp_path, mode):
    repo, cold, entries, args, policy = setup
    source = repo / "data_finmind"
    source.mkdir()
    entry = {**entries[1], "dataset":"finmind-free", "source":str(source)}
    name = entry['dataset']
    with sqlite3.connect(source / 'known.sqlite3') as db:
        db.execute('CREATE TABLE baseline(value INTEGER)')
    (source / "status.json").write_text('{"cycle":0}')
    first = migration.migrate_catalog(repo, args, [entry])
    assert first["datasets"][name]["state"] == "verified"
    now = migration.time.time()
    migration._arm_whole_root_refresh(args.migration_state, first, (now, name, source.name), observed=now)
    if mode != "no_hints":
        args.finmind_previous_receipt = first['datasets'][name]['freshness_refresh']['previous_receipt']
    root = tmp_path/'version-owner'
    op = root/'operations'/'fixed'
    op.mkdir(parents=True)
    args.migration_state, args.snapshot_attempt_id = op, 'original'
    private = migration.private_history_root(cold, policy)
    jobs, scans, events, snapshots = [], [], [], []
    args.schedule_local_snapshot = jobs.append
    args.publication_progress = events.append
    (root/'current.json').write_text(json.dumps({'operation_directory': str(op), 'plan_sha256': 'fixed'}))
    monkeypatch.setattr(migration, "_local_control_path", lambda *_: True)
    monkeypatch.setattr(migration, "_local_snapshot_path", lambda *_: True)
    mounts = ((source, source.stat().st_dev, source.stat().st_ino),)
    monkeypatch.setattr(migration, "_local_control_mounts", lambda *_: mounts)
    capture, discover = migration._snapshot_sqlite, migration._sqlite_databases
    def native_capture(database, *a, **kw):
        snapshots.append(database.name)
        return capture(database, *a, **kw)
    def count_scans(*a, **kw):
        scans.append("scan")
        return discover(*a, **kw)
    monkeypatch.setattr(migration, "_snapshot_sqlite", native_capture)
    monkeypatch.setattr(migration, "_sqlite_databases", count_scans)
    journal = migration._preparation_path(args, name)
    def acquire(state, *, slow=False):
        progress = op / 'progress.json'
        progress.write_text(json.dumps({'plan_sha256':'fixed', 'datasets':{name:{
            'state':state, 'attempt_id':'different' if slow and mode=='stale_owner' else 'original'}}}))
        args.stop_requested = lambda: slow and mode == 'interrupted'
        with migration._operation_owner(root), migration._operation_owner(op):
            with pytest.raises(migration._LocalSnapshotScheduled) as pause:
                migration._private_preparation(entry, args, source, private, policy)
            assert pause.value.state == state and len(jobs) == 1
        before = json.loads(journal.read_bytes())
        assert before['state'] == 'preparing'
        with monkeypatch.context() as faults:
            if slow and mode == 'changed_mount':
                faults.setattr(migration, "_local_control_mounts", lambda *_: ())
            assert jobs.pop()() == 0
            args.stop_requested = lambda: False
        state_now = json.loads(progress.read_bytes())['datasets'][name]['state']
        result = json.loads(journal.read_bytes())
        if slow and mode in ('stale_owner', 'changed_mount', 'interrupted'):
            assert result == before and state_now == (state if mode == 'stale_owner' else 'waiting_retry')
        else:
            assert state_now == 'pending'
        return result
    if mode != 'no_hints':
        acquire('preparing_local_sqlite')
    if mode == 'extra':
        with sqlite3.connect(source / 'late.DB') as db:
            db.execute('CREATE TABLE additional(value INTEGER)')
    (source / 'status.json').write_text('{"cycle":1}')
    result = acquire('preparing_local_controls', slow=True)
    if mode in ('stale_owner', 'changed_mount', 'interrupted'):
        result = acquire('preparing_local_controls')
    assert not scans
    if mode in ('no_hints', 'extra'):
        assert result['state'] == 'preparing'
        assert 'snapshot_id' not in result['sqlite_states'][-1]
        assert result['sqlite_states'][-1]['native_backup_state'] == 'pending'
        acquire('preparing_local_sqlite')
        if mode == 'extra':
            (source/'late-after').mkdir()
            with sqlite3.connect(source / 'late-after/final.sqlite') as db:
                db.execute('CREATE TABLE newest(value INTEGER)')
            acquire('preparing_local_sqlite')
    else:
        assert result['state'] == 'prepared'
    (source / 'status.json').write_text('{"cycle":2}')
    result = migration._private_preparation(entry, args, source, private, policy)
    assert result['state'] == 'prepared' and not jobs
    assert Path(result['controls']['status.json']['path']).read_text() == '{"cycle":1}'
    assert len(scans) == {'no_hints':1, 'extra':2}.get(mode, 0)
    assert snapshots == ['known.sqlite3'] + (['late.DB', 'final.sqlite'] if mode == 'extra' else [])
    assert all(s['snapshot_id'] and s['manifest_sha256'] for s in result['sqlite_states'])
    assert args.finmind_prepared_delta['counts']['sqlite']['members'] == len(snapshots)
    assert migration._private_preparation(entry, args, source, private, policy) == result


def test_finmind_scandir_preserves_database_order_and_exclusions(tmp_path):
    source = tmp_path / "data_finmind"
    source.mkdir()
    header = b"SQLite format 3\x00"
    (source / "z.sqlite").write_bytes(header)
    expected = [source / "z.sqlite"]
    for index in range(25):
        directory = source / f"partition-{index:02}"
        nested = directory / "nested"
        nested.mkdir(parents=True)
        (directory / "z.DB").write_bytes(header)
        (nested / "a.sqlite3").write_bytes(header)
        (nested / "false.db").write_bytes(b"ordinary content")
        (nested / "unrelated").write_bytes(header)
        if index > 0:
            expected.append(directory / "z.DB")
            if index > 1:
                expected.append(nested / "a.sqlite3")
    (source / "linked").symlink_to(source / "partition-03", target_is_directory=True)
    (source / "link.sqlite").symlink_to(source / "z.sqlite")
    assert migration._sqlite_databases(source, ["partition-00", "partition-01/nested/a.sqlite3"]) == expected


def test_pending_database_is_published_before_rediscovery_and_late_database_is_included(setup, monkeypatch):
    from stockagent.data_sync import packed_sqlite_delta
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]["source"])
    entry = {**entries[1], "dataset":"finmind-free"}
    for name in ("pending.sqlite3","late.sqlite3"):
        with sqlite3.connect(source/name) as connection:
            connection.execute("CREATE TABLE facts(value INTEGER)")
    private = migration.private_history_root(cold,policy)
    journal = migration._preparation_path(args,entry["dataset"])
    journal.parent.mkdir(parents=True,exist_ok=True)
    journal.write_text(json.dumps({"contract":migration.CONTRACT,"dataset":entry["dataset"],"source":str(source),
        "state":"preparing","sqlite_states":[{"source_relative":"pending.sqlite3","dataset":"fixed-first",
        "retained_snapshot_staging":str(repo/"fixed-snapshot"),"native_backup_state":"pending"}]}))
    phases=[]
    discover=migration._sqlite_databases
    publish=packed_sqlite_delta.publish
    def observe_scan(*args,**kwargs):
        phases.append("scan")
        assert json.loads(journal.read_bytes())["sqlite_states"][0]["manifest_sha256"]
        return discover(*args,**kwargs)
    def observe_publish(*args,**kwargs):
        phases.append("publish")
        return publish(*args,**kwargs)
    monkeypatch.setattr(migration,"_sqlite_databases",observe_scan)
    monkeypatch.setattr(packed_sqlite_delta,"publish",observe_publish)
    result=migration._private_preparation(entry,args,source,private,policy)
    assert phases[0:2]==["publish","scan"] and phases.count("scan")==1
    assert result["state"]=="prepared"
    assert {"pending.sqlite3","late.sqlite3"} <= {r["source_relative"] for r in result["sqlite_states"] if r["manifest_sha256"]}


@pytest.mark.parametrize('report_directory', ['shioaji', 'shioaji_1m'])
@pytest.mark.parametrize('old_scope', ['recursive_mutable_controls_v2', 'recursive_mutable_controls_v3'])
def test_named_shioaji_report_scope_upgrade_keeps_previous_captures_not_raw_csv(
        setup, monkeypatch, report_directory, old_scope):
    import stockagent.data_sync.packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]['source'])
    (source / report_directory).mkdir()
    logical_report = report_directory + '/download_report.csv'
    report = source / logical_report
    report.write_text('symbol,status\n2330,complete\n')
    (source / 'raw.csv').write_text('price,volume_shares\n123,1000\n')
    (source / 'status.json').write_text('{"old_observation":true}')
    stage = args.migration_state / 'controls/upgrade-fixture'
    controls = migration._freeze_controls(source, stage, [], progress=None)
    old = {name: row for name, row in controls.items() if name != logical_report}
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': old_scope, 'source': str(source), 'excluded': []}))
    (source / 'status.json').write_text('{"new_observation":true}')
    upgraded = migration._freeze_controls(source, stage, [], existing=old)
    assert set(upgraded) == {'status.json', logical_report}
    assert Path(upgraded['status.json']['path']).read_text() == '{"old_observation":true}'
    assert json.loads(stage.with_suffix('.intent.json').read_text())['contract'] == migration.CONTROL_SCOPE
    original = packed._write_pack
    def while_packing(root, selected, target, **options):
        report.write_text('symbol,status\n2330,newer\n')
        return original(root, selected, target, **options)
    monkeypatch.setattr(packed, '_write_pack', while_packing)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    restored = fetch_packed_snapshot(private, repo / 'restored', resolve_latest_packed(private, 'private'))
    assert (restored / logical_report).read_text() == 'symbol,status\n2330,complete\n'
    assert (restored / 'raw.csv').read_text() == (source / 'raw.csv').read_text()


@pytest.mark.parametrize('source_name', ['shioaji', 'shioaji_1m'])
def test_report_freeze_handles_the_named_source_root_not_unrelated_csv(tmp_path, source_name):
    source = tmp_path / source_name
    (source / 'unrelated').mkdir(parents=True)
    (source / 'download_report.csv').write_text('symbol,status\n2330,complete\n')
    (source / 'unrelated/download_report.csv').write_text('raw,value\n1,2\n')
    result = migration._freeze_controls(source, tmp_path / 'controls/captured', [])
    assert set(result) == {'download_report.csv'}


@pytest.mark.parametrize('source_name,relative', [
    ('data_binance', '1m/download_report.csv'),
    ('data_bybit', '1m/download_report.csv'),
    ('data_okx', 'daily/download_report.csv'),
    ('data_bybit', '15m/.download.lock'),
    ('data_tw_futures', 'shioaji_history/FT1R1/download.lock'),
    ('data_tw_index_futures', 'shioaji_history/TXFR1/download.lock'),
])
def test_native_reports_and_epoch_bytes_survive_live_updates_without_replacing_locks(
        setup, monkeypatch, source_name, relative):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / source_name
    payload = source / relative
    payload.parent.mkdir(parents=True)
    raw = b'original operational observation\n'
    payload.write_bytes(raw)
    original_inode = payload.stat().st_ino
    (source / 'raw.csv').write_bytes(b'original prices,raw=-7,shares\n')
    native = packed._write_pack
    def update_control(root, selected, target, **options):
        payload.write_bytes(b'new live operational observation\n')
        return native(root, selected, target, **options)
    monkeypatch.setattr(packed, '_write_pack', update_control)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    restored = fetch_packed_snapshot(private, repo / 'restored', resolve_latest_packed(private, 'private'))
    assert (restored / relative).read_bytes() == raw
    assert payload.read_bytes() == b'new live operational observation\n'
    assert payload.stat().st_ino == original_inode
    assert (restored / 'raw.csv').read_bytes() == (source / 'raw.csv').read_bytes()


@pytest.mark.parametrize('old_scope', [f'recursive_mutable_controls_v{version}' for version in (3, 4, 5, 6, 23)])
@pytest.mark.parametrize('source_name,relative,raw', [
    ('data_bybit', '1m/download_report.csv', b'symbol,status\nBTCUSDT,complete\n'),
    ('data_bybit', '1m/acquisition_capacity.json', b'{"state":"capacity_deferred","provider_calls":0}\n'),
    ('data_okx', 'daily/.download.lock', b'original lock owner bytes\n'),
    ('data_tw_futures', 'shioaji_history/FT1R1/download.lock', b'{"nonce":"original"}\n'),
    ('data_tw_public', 'features/tw_public_stock_daily.parquet', b'closed original feature table'),
])
def test_v7_named_delta_upgrade_does_not_rescan_raw_or_replace_older_captures(
        tmp_path, monkeypatch, old_scope, source_name, relative, raw):
    source = tmp_path / source_name
    source.mkdir()
    (source / 'status.json').write_text('{"cursor":1}')
    stage = tmp_path / 'controls/captured'
    captured = migration._freeze_controls(source, stage, [])
    (source / 'status.json').write_text('{"cursor":2}')
    payload = source / relative
    payload.parent.mkdir(parents=True)
    payload.write_bytes(raw)
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': old_scope, 'source': str(source), 'excluded': []}))
    def no_walk(*args, **kwargs):
        pytest.fail('v7 named control upgrade recursively scanned immutable originals')
    monkeypatch.setattr(migration.os, 'walk', no_walk)
    upgraded = migration._freeze_controls(source, stage, [], existing=captured, upgrade_from=old_scope)
    assert set(upgraded) == {'status.json', relative}
    assert Path(upgraded['status.json']['path']).read_text() == '{"cursor":1}'
    assert Path(upgraded[relative]['path']).read_bytes() == raw
    payload.write_bytes(b'newer current control')
    assert migration._freeze_controls(source, stage, [], existing=upgraded, upgrade_from=old_scope) == upgraded


@pytest.mark.parametrize('source_name,relative,excluded', [
    ('data_bybit', '1m/download_report.csv', ['1m']),
    ('data_tw_futures', 'shioaji_history/FT1R1/download.lock', ['shioaji_history']),
    ('data_tw_public', 'features/tw_public_stock_daily.parquet', ['features']),
])
def test_v7_named_controls_respect_exclusions(tmp_path, source_name, relative, excluded):
    source = tmp_path / source_name
    payload = source / relative
    payload.parent.mkdir(parents=True)
    payload.write_bytes(b'preserve original bytes')
    for index, upgrade in enumerate((None, 'recursive_mutable_controls_v6')):
        result = migration._freeze_controls(source, tmp_path / f'controls/captured-{index}', excluded,
                                            upgrade_from=upgrade)
        assert result == {}


def test_arbitrary_lock_and_csv_names_do_not_gain_a_mutable_exception(tmp_path):
    source = tmp_path / 'data_bybit'
    (source / 'raw').mkdir(parents=True)
    for relative in ('raw/download.lock', 'raw/.download.lock', 'raw/download_report.csv',
                     '1m/source.lock', '1m/raw.csv'):
        payload = source / relative
        payload.parent.mkdir(exist_ok=True)
        payload.write_bytes(b'immutable observation')
    assert migration._freeze_controls(source, tmp_path / 'controls/captured', []) == {}


def test_v3_preparation_upgrade_probes_named_controls_without_rewalking_raw_files(setup, monkeypatch):
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]['source'])
    (source / 'status.json').write_text('{"old":true}')
    private = migration.private_history_root(cold, policy)
    prepared = migration._private_preparation(entries[1], args, source, private, policy)
    path = migration._preparation_path(args, 'private')
    prepared['control_scope'] = 'recursive_mutable_controls_v3'
    path.write_text(json.dumps(prepared))
    intent = Path(prepared['controls_staging']).with_suffix('.intent.json')
    value = json.loads(intent.read_text());value['contract'] = 'recursive_mutable_controls_v3'
    intent.write_text(json.dumps(value))
    (source / 'shioaji_1m').mkdir()
    (source / 'shioaji_1m/download_report.csv').write_text('symbol,status\n2330,complete\n')
    (source / 'status.json').write_text('{"new":true}')
    def reject_recursive_census(*args, **kwargs):
        pytest.fail('completed v3 controls were recursively scanned again for a named v4 addition')
    monkeypatch.setattr(migration.os, 'walk', reject_recursive_census)
    upgraded = migration._private_preparation(entries[1], args, source, private, policy)
    assert upgraded['control_scope'] == migration.CONTROL_SCOPE
    assert set(upgraded['controls']) == {'status.json', 'shioaji_1m/download_report.csv'}
    assert Path(upgraded['controls']['status.json']['path']).read_text() == '{"old":true}'


def test_ordinary_csv_still_fails_closed_on_mutation(setup, monkeypatch):
    import stockagent.data_sync.packed_snapshots as packed
    repo, _, entries, args, _ = setup
    source = Path(entries[1]['source'])
    (source / 'raw.csv').write_text('price\n123\n')
    original = packed._write_pack
    def while_packing(root, selected, target, **options):
        (source / 'raw.csv').write_text('price\n999\n')
        return original(root, selected, target, **options)
    monkeypatch.setattr(packed, '_write_pack', while_packing)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    assert result['datasets']['private']['state'] == 'waiting_retry'
    assert 'changed while packing' in result['datasets']['private']['error']


@pytest.mark.parametrize('source_name,relative', [
    ('data_bybit', '1m/_hot_tail/0GUSDT_features.parquet'),
    ('data_okx', '1m/_hot_tail/ARUSDTSWAP_features.parquet'),
    ('data_binance', '1m/_hot_tail/BTCUSDT.parquet'),
    ('data_taifex_public_history', 'rules/normalized/document_links.parquet'),
    ('data_taifex_public_history/rules', 'normalized/document_links.parquet'),
    ('data_openBB', 'openbb_l1.duckdb'),
    ('data_openBB', 'catalog/l1_compaction_status.parquet'),
    ('data_tw_public', 'features/tw_public_stock_daily.parquet'),
    ('data_finlab', 'normalized/' + 'a' * 24 + '.parquet'),
    ('data_finlab', 'normalized/builds/' + 'b' * 24 + '/part-2026.parquet'),
])
def test_known_published_mutable_payload_keeps_exact_old_bytes_and_raw_files(
        setup, monkeypatch, source_name, relative):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / source_name
    source.mkdir(parents=True)
    payload = source / relative
    payload.parent.mkdir(parents=True, exist_ok=True)
    payload.write_bytes(b'closed published original bytes, raw=-7, NULL, shares\n')
    (source / 'raw.csv').write_bytes(b'unchanged original observations\n')
    entry = {**entries[1], 'source': str(source)}
    native = packed._write_pack
    def replace_while_packing(root, selected, target, **options):
        replacement = payload.with_name('.replaced')
        replacement.write_bytes(b'newer closed published version\n')
        replacement.replace(payload)
        return native(root, selected, target, **options)
    monkeypatch.setattr(packed, '_write_pack', replace_while_packing)
    result = migration.migrate_catalog(repo, args, [entry])
    assert result['state'] == 'verified', result
    private = migration.private_history_root(cold, policy)
    saved = resolve_latest_packed(private, 'private')
    restored = fetch_packed_snapshot(private, repo / 'restored', saved)
    assert (restored / relative).read_bytes() == b'closed published original bytes, raw=-7, NULL, shares\n'
    assert payload.read_bytes() == b'newer closed published version\n'
    assert (restored / 'raw.csv').read_bytes() == (source / 'raw.csv').read_bytes()
    publication = result['datasets']['private']['publication']
    assert publication['frozen_control_files'][relative]['capture_kind'] == 'closed_atomic_published_payload'


def test_finlab_sealed_capture_shares_only_identical_closed_year_parts(tmp_path):
    import hashlib
    source = tmp_path / 'data_finlab'
    logical = 'normalized/builds/' + 'a'*24 + '/part-2026.parquet'
    part, capture = source/logical, tmp_path/'capture'/logical
    for path in (part, capture):
        path.parent.mkdir(parents=True)
        path.write_bytes(b'part one')
    capture.chmod(0o600)
    proof = dict(path=str(capture), bytes=8, sha256=hashlib.sha256(b'part one').hexdigest(),
                 capture_kind='closed_atomic_published_payload')
    assert migration._share_sealed_finlab_part(source, capture, logical, captured=proof) is None
    part.chmod(0o444)
    capture.write_bytes(b'part two')
    assert migration._share_sealed_finlab_part(source, capture, logical, captured=proof) is None
    assert capture.read_bytes() == b'part two'
    capture.write_bytes(b'part one')
    assert migration._share_sealed_finlab_part(source, capture, logical, captured=proof) == proof
    assert capture.samefile(part)
    assert migration._share_sealed_finlab_part(source, capture, logical, captured=proof) is None
    replacement = part.with_suffix('.tmp')
    replacement.write_bytes(b'part two')
    replacement.replace(part)
    assert capture.read_bytes() == b'part one' and part.read_bytes() == b'part two'
    assert not list(capture.parent.glob('.capture-*'))


@pytest.mark.parametrize('damage,live,future', [(False, False, False), (True, False, False),
                                              (False, True, False), (False,False,True)])
def test_old_operation_index_needs_a_verified_current_successor(tmp_path, monkeypatch, damage, live, future):
    import hashlib
    from stockagent.data_sync import workspace_volume
    operations = tmp_path / 'ops' / 'operations'
    scratch = tmp_path / 'E/migration/dataset-versions'
    old, active = [operations / (ch*16 + '-' + ch*32) for ch in ('a','b')]
    source = str(Path(migration.__file__).resolve().parents[2]/'data_finmind')
    row = {'source':source, 'domain':'host_private'}
    cohort = migration._identity({'dataset':'finmind-free','previous_refresh_receipt':None})
    indices = []
    for ordinal, operation in enumerate((old, active)):
        operation.mkdir(parents=True)
        progress = {'contract':migration.CONTRACT, 'plan_sha256':operation.name[0]*64, 'datasets':{'finmind-free':row},
                    'created_at_utc':'2026-12-03T00:00:00+00:00' if ordinal else '2026-12-01T00:00:00+00:00',
                    'updated_at_utc':'2026-12-04T00:00:00+00:00' if future else '2026-12-02T00:00:00+00:00'}
        if ordinal == 0 and live:
            progress['runtime_owner'] = migration.migration_process_identity()
        (operation/'progress.json').write_text(json.dumps(progress))
        cache = scratch/operation.name/'source-census-checkpoints/finmind-free'/cohort
        cache.mkdir(parents=True, mode=0o700)
        index = cache/'census.sqlite'
        index.write_bytes(b'old' if not ordinal else b'new')
        digest = hashlib.sha256(index.read_bytes()).hexdigest()
        (cache/'census.json').write_text(json.dumps({'binding':'a'*64,'state':'sealed','bytes':3,'sha256':digest}))
        indices.append(index)
    (operations.parent/'current.json').write_text(json.dumps({'operation_directory':str(active),
        'contract':migration.CONTRACT, 'plan_sha256':'b'*64}))
    monkeypatch.setattr(migration, 'MIGRATION_OPERATIONS', operations)
    monkeypatch.setattr(migration, '_migration_scratch_root', lambda op, **_: scratch/op.name)
    monkeypatch.setattr(workspace_volume, 'check', lambda **_: {'mount_point':str(tmp_path/'E')})
    monkeypatch.setattr(workspace_volume, 'catalog_write_reserve', lambda cfg: 2**62)
    def run(apply):
        return migration.retire_replaced_finmind_census(apply=apply, guard=lambda:None, progress=lambda _:None)
    if damage:
        indices[1].write_bytes(b'bad')
        with pytest.raises(migration.SnapshotError, match='checksum'):
            run(True)
        assert indices[0].read_bytes() == b'old'
    elif live or future:
        assert run(True)['state'] == 'no_candidate' and indices[0].is_file()
    else:
        assert run(False)['state'] == 'planned' and indices[0].is_file()
        assert run(True)['state'] == 'retired' and not indices[0].exists()
        assert run(True)['state'] == 'no_candidate'
    assert indices[1].is_file()


def test_v16_finlab_overlay_upgrade_keeps_native_state_and_observations_without_raw_census(setup, monkeypatch):
    repo, cold, entries, args, policy = setup
    source = repo / 'data_finlab'
    source.mkdir()
    (source / 'status.json').write_text('{"original":true}')
    with sqlite3.connect(source / 'source.db') as db:
        db.execute('CREATE TABLE source (raw INTEGER)')
        db.execute('INSERT INTO source VALUES (-7)')
    entry = {**entries[1], 'source': str(source)}
    private = migration.private_history_root(cold, policy)
    prepared = migration._private_preparation(entry, args, source, private, policy)
    states = json.loads(json.dumps(prepared['sqlite_states']))
    old = 'recursive_mutable_controls_v15'
    prepared['control_scope'] = old
    migration._preparation_path(args, entry['dataset']).write_text(json.dumps(prepared))
    stage = Path(prepared['controls_staging'])
    intent_path = stage.with_suffix('.intent.json')
    intent = json.loads(intent_path.read_text())
    intent['contract'] = old
    intent_path.write_text(json.dumps(intent))
    names = ['normalized/' + 'a' * 24 + '.parquet',
             'normalized/builds/' + 'b' * 24 + '/part-2026.parquet']
    for name in [*names, 'normalized/unknown.parquet',
                 'normalized/builds/not-a-token/part-2026.parquet']:
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'original closed bytes,-7,NULL\n')
    (source / 'status.json').write_text('{"newer":true}')
    monkeypatch.setattr(migration.os, 'walk', lambda *_a, **_k: pytest.fail('raw census repeated'))
    monkeypatch.setattr(migration, '_snapshot_sqlite', lambda *_a, **_k: pytest.fail('native DB recopied'))
    upgraded = migration._private_preparation(entry, args, source, private, policy)
    assert upgraded['sqlite_states'] == states
    assert upgraded['control_scope'] == migration.CONTROL_SCOPE
    assert set(upgraded['controls']) == {'status.json', *names}
    assert Path(upgraded['controls']['status.json']['path']).read_text() == '{"original":true}'
    for name in names:
        (source / name).write_bytes(b'newer live bytes')
    assert migration._private_preparation(entry, args, source, private, policy) == upgraded
    for name in names:
        assert Path(upgraded['controls'][name]['path']).read_bytes() == b'original closed bytes,-7,NULL\n'
    assert migration._mutable_published_locations(repo / 'other_finlab') == {}


@pytest.mark.parametrize('logical', ['normalized/unknown.parquet',
    'raw/' + 'a' * 24 + '.parquet', 'normalized/builds/not-a-token/part-2026.parquet'])
def test_unknown_finlab_payloads_do_not_gain_the_overlay_capture_exception(setup, monkeypatch, logical):
    from stockagent.data_sync import packed_snapshots as packed
    repo, _, entries, args, _ = setup
    source = repo / 'data_finlab'
    payload = source / logical
    payload.parent.mkdir(parents=True)
    payload.write_bytes(b'original raw observation')
    native = packed._write_pack
    def mutate(root, selected, target, **options):
        replacement = payload.with_name('.replacement')
        replacement.write_bytes(b'new raw observation')
        replacement.replace(payload)
        return native(root, selected, target, **options)
    monkeypatch.setattr(packed, '_write_pack', mutate)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['datasets']['private']['state'] == 'waiting_retry'
    assert 'changed while packing' in result['datasets']['private']['error']


def test_v3_delta_payload_upgrade_is_named_not_recursive_and_keeps_exclusions(tmp_path, monkeypatch):
    source = tmp_path / 'data_bybit'
    folder = source / '1m/_hot_tail'
    folder.mkdir(parents=True)
    (folder / 'BTCUSDT.parquet').write_bytes(b'closed old bytes')
    (folder / 'notes.tmp').write_bytes(b'actual raw observation')
    stage = tmp_path / 'controls/captured'
    stage.parent.mkdir()
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': 'recursive_mutable_controls_v3', 'source': str(source), 'excluded': []}))
    def no_walk(*args, **kwargs):
        pytest.fail('v3 published-output upgrade rescanned immutable raw files')
    monkeypatch.setattr(migration.os, 'walk', no_walk)
    captured = migration._freeze_controls(source, stage, [], upgrade_from='recursive_mutable_controls_v3')
    assert set(captured) == {'1m/_hot_tail/BTCUSDT.parquet'}
    excluded = migration._freeze_controls(source, tmp_path / 'excluded/captured', ['1m'],
                                          upgrade_from='recursive_mutable_controls_v3')
    assert not excluded


@pytest.mark.parametrize('old_scope', ['recursive_mutable_controls_v19', 'recursive_mutable_controls_v22',
                                       migration.CONTROL_SCOPE])
def test_bybit_upgrade_freezes_atomic_reports_without_a_raw_census(tmp_path, monkeypatch, old_scope):
    source = tmp_path/'data_bybit'
    minute = source/'1m'
    minute.mkdir(parents=True)
    summary = minute/'download_summary.json'
    summary.write_text('{"previous": true}')
    stage = tmp_path/'controls/captured'
    captured = migration._freeze_controls(source, stage, [])
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': old_scope, 'source': str(source), 'excluded': []}))
    (minute/'symbols.csv').write_text('symbol\nBTCUSDT\n')
    summary.write_text('{"previous": false}')
    funding = source/'funding'
    funding.mkdir()
    coverage = funding/'funding_coverage.csv'
    coverage.write_text('symbol,rows\nBTCUSDT,100\n')
    instruments = funding/'instruments.csv'
    instruments.write_text('symbol\nBTCUSDT\n')
    (funding/'funding_summary.json').write_text('{"rows": 100}')
    (funding/'BTCUSDT.csv').write_text('raw payload')
    def no_walk(*args, **kwargs):
        pytest.fail('v19 upgrade scanned unrelated Bybit data')
    monkeypatch.setattr(migration.os, 'walk', no_walk)
    upgraded = migration._freeze_controls(source, stage, [], existing=captured, upgrade_from=old_scope)
    assert upgraded['1m/download_summary.json'] == captured['1m/download_summary.json']
    assert Path(upgraded['1m/symbols.csv']['path']).read_text() == 'symbol\nBTCUSDT\n'
    coverage.write_text('symbol,rows\nBTCUSDT,101\n')
    instruments.write_text('symbol\nETHUSDT\n')
    assert Path(upgraded['funding/funding_coverage.csv']['path']).read_text() == 'symbol,rows\nBTCUSDT,100\n'
    assert Path(upgraded['funding/funding_summary.json']['path']).read_text() == '{"rows": 100}'
    assert Path(upgraded['funding/instruments.csv']['path']).read_text() == 'symbol\nBTCUSDT\n'
    assert 'funding/BTCUSDT.csv' not in upgraded


def test_only_an_armed_due_taifex_batch_gets_an_out_of_window_turn():
    taifex = 'local-taifex-public-history'
    entries = [{'dataset': taifex, 'publish': False}, {'dataset': 'local-bybit', 'publish': False}]
    refresh = {'contract': 'stockagent.whole_root_refresh.v1', 'source_root': 'data_taifex_public_history',
               'previous_manifest_sha256': 'a'*64, 'previous_snapshot_id': 'taifex-fixed', 'due_at_epoch': 90}
    rows = {taifex: {'state': 'waiting_retry', 'freshness_refresh': refresh},
            'local-bybit': {'state': 'waiting_retry', 'freshness_refresh': refresh}}
    resumable = migration._due_daily_resumption(entries, rows, 100)
    assert resumable == {taifex}
    assert migration._source_step_order(entries[::-1], rows, {}, resume_daily=resumable)[0]['dataset'] == taifex
    assert not migration._due_daily_resumption(entries, rows, 80)
    rows[taifex]['snapshot_id'] = 'already-committed'
    assert not migration._due_daily_resumption(entries, rows, 100)


@pytest.mark.parametrize('old_scope', ['recursive_mutable_controls_v3', 'recursive_mutable_controls_v4',
                                       'recursive_mutable_controls_v5'])
def test_rule_only_delta_upgrade_preserves_frozen_controls_and_avoids_raw_census(tmp_path, monkeypatch, old_scope):
    source = tmp_path / 'data_taifex_public_history/rules'
    (source / 'normalized').mkdir(parents=True)
    (source / 'normalized/documents.parquet').write_bytes(b'closed official table')
    (source / 'status.json').write_text('{"cursor":1}')
    stage = tmp_path / 'controls/captured'
    captured = migration._freeze_controls(source, stage, [])
    (stage / 'normalized/documents.parquet').unlink()  # This test's pre-v5 fixture had no table capture.
    old = {'status.json': captured['status.json']}
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': old_scope, 'source': str(source), 'excluded': []}))
    (source / 'status.json').write_text('{"cursor":2}')
    def no_walk(*args, **kwargs):
        pytest.fail('named rule-only upgrade rescanned all historical originals')
    monkeypatch.setattr(migration.os, 'walk', no_walk)
    upgraded = migration._freeze_controls(source, stage, [], existing=old, upgrade_from=old_scope)
    assert set(upgraded) == {'status.json', 'normalized/documents.parquet'}
    assert Path(upgraded['status.json']['path']).read_text() == '{"cursor":1}'
    assert Path(upgraded['normalized/documents.parquet']['path']).read_bytes() == b'closed official table'
    # Unrelated directories called normalized do not gain this exception.
    assert not migration._mutable_published_locations(tmp_path / 'unrelated/rules')


@pytest.mark.parametrize('relative', ['cooldowns/cmoney.json', 'robots/' + 'a' * 64 + '.json'])
def test_news_operational_json_is_frozen_without_changing_live_cache(setup, monkeypatch, relative):
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, args, policy = setup
    source = repo / 'data_news_fulltext'
    payload = source / relative
    payload.parent.mkdir(parents=True)
    original_bytes = b'{"deadline":123.456,"raw":-7,"unknown":null}'
    payload.write_bytes(original_bytes)
    (source / 'raw.csv').write_bytes(b'unchanged article observations\n')
    native = packed._write_pack
    def replace_while_packing(root, selected, target, **options):
        replacement = payload.with_name('.replacement')
        replacement.write_bytes(b'{"deadline":987.654}')
        replacement.replace(payload)
        return native(root, selected, target, **options)
    monkeypatch.setattr(packed, '_write_pack', replace_while_packing)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['state'] == 'verified', result
    saved = resolve_latest_packed(migration.private_history_root(cold, policy), 'private')
    restored = fetch_packed_snapshot(migration.private_history_root(cold, policy), repo / 'restored', saved)
    assert (restored / relative).read_bytes() == original_bytes
    assert payload.read_bytes() == b'{"deadline":987.654}'
    assert (restored / 'raw.csv').read_bytes() == (source / 'raw.csv').read_bytes()


@pytest.mark.parametrize('old_scope', ['recursive_mutable_controls_v3', 'recursive_mutable_controls_v4',
                                       'recursive_mutable_controls_v5'])
def test_news_control_upgrade_is_named_preserves_observations_and_exclusions(tmp_path, monkeypatch, old_scope):
    source = tmp_path / 'data_news_fulltext'
    (source / 'cooldowns').mkdir(parents=True)
    (source / 'cooldowns/cmoney.json').write_text('{"deadline":1}')
    (source / 'robots').mkdir()
    (source / 'robots/origin.json').write_text('{"body":"User-agent: *"}')
    (source / 'status.json').write_text('{"cursor":1}')
    stage = tmp_path / 'controls/captured'
    stage.parent.mkdir()
    stage.with_suffix('.intent.json').write_text(json.dumps({
        'contract': old_scope, 'source': str(source), 'excluded': ['robots']}))
    def no_walk(*args, **kwargs):
        pytest.fail('news controls upgrade rescanned immutable article payloads')
    monkeypatch.setattr(migration.os, 'walk', no_walk)
    captured = migration._freeze_controls(source, stage, ['robots'], upgrade_from=old_scope)
    assert set(captured) == {'cooldowns/cmoney.json'}
    (source / 'cooldowns/cmoney.json').write_text('{"deadline":2}')
    repeated = migration._freeze_controls(source, stage, ['robots'], existing=captured, upgrade_from=old_scope)
    assert repeated == captured
    assert Path(repeated['cooldowns/cmoney.json']['path']).read_text() == '{"deadline":1}'
    assert not migration._mutable_json_control_locations(tmp_path / 'unrelated')


def test_news_article_json_is_not_silently_treated_as_a_mutable_control(setup, monkeypatch):
    from stockagent.data_sync import packed_snapshots as packed
    repo, _, entries, args, _ = setup
    source = repo / 'data_news_fulltext'
    (source / 'articles').mkdir(parents=True)
    payload = source / 'articles/immutable.json'
    payload.write_text('{"raw":-7}')
    native = packed._write_pack
    def mutate_article(root, selected, target, **options):
        payload.write_text('{"raw":-8}')
        return native(root, selected, target, **options)
    monkeypatch.setattr(packed, '_write_pack', mutate_article)
    result = migration.migrate_catalog(repo, args, [{**entries[1], 'source': str(source)}])
    assert result['datasets']['private']['state'] == 'waiting_retry'
    assert 'changed while packing' in result['datasets']['private']['error']


@pytest.mark.parametrize('fault', ['symlink', 'wal', 'no_space'])
def test_published_mutable_capture_rejects_unsafe_backup_or_space(tmp_path, monkeypatch, fault):
    source = tmp_path / 'data_openBB'
    source.mkdir()
    database = source / 'openbb_l1.duckdb'
    database.write_bytes(b'closed catalog')
    if fault == 'symlink':
        other = source / 'other.duckdb'
        database.rename(other)
        database.symlink_to('other.duckdb')
    elif fault == 'wal':
        database.with_suffix('.duckdb.wal').write_bytes(b'uncheckpointed live write')
    else:
        monkeypatch.setattr(migration.shutil, 'disk_usage', lambda *_: SimpleNamespace(free=0))
    with pytest.raises(SnapshotError):
        migration._freeze_controls(source, tmp_path / 'controls/captured', [])
    assert database.exists()
    assert not (tmp_path / 'controls/captured/openbb_l1.duckdb').exists()


def test_published_capture_larger_than_64_mib_uses_bounded_memory_and_resumes_exact_copy(tmp_path):
    import tracemalloc
    source = tmp_path / 'data_openBB'
    source.mkdir()
    database = source / 'openbb_l1.duckdb'
    with database.open('wb') as stream:
        stream.truncate(70 * 1024**2)
    stage = tmp_path / 'controls/captured'
    tracemalloc.start()
    try:
        captured = migration._freeze_controls(source, stage, [])
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    row = captured['openbb_l1.duckdb']
    assert row['bytes'] == 70 * 1024**2 and peak < 32 * 1024**2
    assert migration.sha256_file(database) == row['sha256']
    assert migration.sha256_file(Path(row['path'])) == row['sha256']
    database.write_bytes(b'new live closed catalog')
    # Crash after final-name install but before saving the control row: keep
    # the complete first observation; do not read today's value over it.
    assert migration._freeze_controls(source, stage, []) == captured


def test_private_capture_atomic_no_replace_keeps_an_existing_observation(tmp_path):
    from stockagent.data_sync.desync_snapshots import rename_without_overwrite
    source, target = tmp_path / 'source', tmp_path / 'target'
    source.write_bytes(b'new observation')
    target.write_bytes(b'original observation')
    with pytest.raises(FileExistsError):
        rename_without_overwrite(source, target)
    assert source.read_bytes() == b'new observation' and target.read_bytes() == b'original observation'
    target.unlink()
    rename_without_overwrite(source, target)
    assert not source.exists() and target.read_bytes() == b'new observation'
    assert target.stat().st_nlink == 1


@pytest.fixture
def small_benchmark_capture_policy(monkeypatch):
    # These byte-parity fixtures deliberately live in /var/tmp and hold only
    # tiny owned inputs. Isolate their admission policy from the host's real
    # pressure; the tests above exercise the production 25 GiB rejection.
    from stockagent.data_sync import cache_capacity
    native = cache_capacity.load_capacity_policy
    monkeypatch.setattr(cache_capacity, 'load_capacity_policy',
                        lambda: {**native(), 'minimum_free_bytes': 1024**2})
    # The live-readback harness also has its own 5 GiB scratch admission.
    # These tests use at most 32 tiny synthetic records, not a live catalog.
    # Isolate that success path only for the harness's owned fixture roots;
    # production capacity policy and every other filesystem stay untouched.
    import shutil
    native_usage = shutil.disk_usage
    def fixture_usage(path):
        usage = native_usage(path)
        resolved = Path(path).resolve()
        if any(p.parent == Path('/var/tmp') and p.name.startswith('stockagent-sealed-pack-benchmark-')
               for p in (resolved, *resolved.parents)):
            free = 64 * 1024**3
            return usage._replace(free=free, used=usage.total-free)
        return usage
    monkeypatch.setattr(shutil, 'disk_usage', fixture_usage)


def test_benchmark_retry_wait_honors_recorded_deadline_after_clock_correction(monkeypatch):
    from scripts import benchmark_sealed_pack_recovery as benchmark
    clocks = {'wall': 100., 'monotonic': 0., 'sleeps': 0}
    def sleep(seconds):
        clocks['monotonic'] += seconds
        clocks['wall'] += seconds
        clocks['sleeps'] += 1
        if clocks['sleeps'] == 1:
            clocks['wall'] -= 0.6
    monkeypatch.setattr(benchmark, 'time', SimpleNamespace(
        time=lambda: clocks['wall'], monotonic=lambda: clocks['monotonic'], sleep=sleep))
    benchmark._wait_for_recorded_retry(101.)
    assert clocks['wall'] >= 101.
    assert clocks['monotonic'] == pytest.approx(1.6)


def test_benchmark_retry_wait_stops_if_wall_clock_cannot_reach_deadline(monkeypatch):
    from scripts import benchmark_sealed_pack_recovery as benchmark
    elapsed = [0.]
    def sleep(seconds):
        elapsed[0] += seconds
    monkeypatch.setattr(benchmark, 'time', SimpleNamespace(
        time=lambda: 100., monotonic=lambda: elapsed[0], sleep=sleep))
    with pytest.raises(TimeoutError, match='recorded retry deadline'):
        benchmark._wait_for_recorded_retry(101., timeout_seconds=2.)
    assert elapsed[0] == 2.


def test_mutable_cohort_benchmark_keeps_complete_recovery_and_equal_original_values(
        small_benchmark_capture_policy):
    from scripts.benchmark_sealed_pack_recovery import mutable_trial
    reference = mutable_trial(32, False)
    fixed = mutable_trial(32, True)
    assert reference['attempts'] == 2 and fixed['attempts'] == 1
    assert reference['inventory_sha256'] == fixed['inventory_sha256']
    assert reference['full_original_readback'] is fixed['full_original_readback'] is True
    assert reference['owned_scratch_retired'] is fixed['owned_scratch_retired'] is True
    assert reference['production_source_payloads_deleted'] == fixed['production_source_payloads_deleted'] == 0


def test_operational_controls_benchmark_measures_complete_retry_and_equal_originals(
        small_benchmark_capture_policy):
    from scripts.benchmark_sealed_pack_recovery import mutable_trial
    reference = mutable_trial(32, False, operational_controls=True)
    candidate = mutable_trial(32, True, operational_controls=True)
    assert reference['attempts'] == 2 and candidate['attempts'] == 1
    assert reference['inventory_sha256'] == candidate['inventory_sha256']
    for row in (reference, candidate):
        assert row['full_original_readback'] and row['owned_scratch_retired']
        assert row['original_control_files'] == 3 and row['operational_controls_workload']
        assert row['production_source_payloads_deleted'] == 0


def test_announcement_controls_benchmark_avoids_whole_retry_without_skipping_original_recovery(
        small_benchmark_capture_policy):
    from scripts.benchmark_sealed_pack_recovery import mutable_trial
    reference = mutable_trial(32, False, announcement_controls=True)
    candidate = mutable_trial(32, True, announcement_controls=True)
    assert reference['attempts'] == 2 and candidate['attempts'] == 1
    assert reference['inventory_sha256'] == candidate['inventory_sha256']
    assert reference['source_census_calls'] > candidate['source_census_calls']
    assert reference['source_census_files'] > candidate['source_census_files']
    for row in (reference, candidate):
        assert row['full_original_readback'] and row['owned_scratch_retired']
        assert row['original_control_files'] == 2 and row['announcement_controls_workload']
        assert not row['operational_controls_workload']
        assert row['production_source_payloads_deleted'] == 0


def test_inventory_benchmark_changes_only_inventory_io_and_keeps_complete_lifecycle():
    from scripts.benchmark_sealed_pack_recovery import inventory_trial
    reference = inventory_trial(32, False)
    candidate = inventory_trial(32, True)
    assert reference['inventory_sha256'] == candidate['inventory_sha256']
    for row in (reference, candidate):
        assert row['sealed_pack_recovery_enabled_in_both_variants'] is True
        assert row['retry_full_source_hash_and_pack_recovery'] is True
        assert row['deliberate_crash_exit'] == 88
        assert row['first_files_independently_reconstructed'] == 32
        assert row['second_files_independently_reconstructed'] == 32
        assert row['old_version_all_original_readback'] is True
        assert len(row['inventory_writes']) == 2
        assert row['production_source_payloads_deleted'] == 0


def test_object_path_index_benchmark_preserves_complete_spilled_lifecycle(tiny_metadata_scratch_capacity):
    from scripts.benchmark_sealed_pack_recovery import object_path_trial
    reference = object_path_trial(32, False)
    candidate = object_path_trial(32, True)
    assert reference['inventory_sha256'] == candidate['inventory_sha256']
    assert reference['object_path_rows'] == candidate['object_path_rows']
    for row in (reference, candidate):
        assert row['deliberate_crash_exit'] == 88
        assert row['first_files_independently_reconstructed'] == 32
        assert row['second_files_independently_reconstructed'] == 32
        assert row['old_version_all_original_readback']
        assert row['retry_full_source_hash_and_pack_recovery']
        assert row['object_path_index_workload'] and row['object_path_lookups']
        assert all(lookup['spilled'] for lookup in row['object_path_lookups'])
        assert row['metadata_memory_rows'] == 8
        assert row['production_source_payloads_deleted'] == 0


def test_metadata_update_benchmark_keeps_full_spilled_crash_and_old_version_recovery(tiny_metadata_scratch_capacity):
    from scripts.benchmark_sealed_pack_recovery import metadata_update_trial
    reference = metadata_update_trial(32, False)
    candidate = metadata_update_trial(32, True)
    assert reference['inventory_sha256'] == candidate['inventory_sha256']
    assert reference['metadata_update_rows'] == candidate['metadata_update_rows']
    for row in (reference, candidate):
        assert row['deliberate_crash_exit'] == 88
        assert row['first_files_independently_reconstructed'] == 32
        assert row['second_files_independently_reconstructed'] == 32
        assert row['old_version_all_original_readback']
        assert row['retry_full_source_hash_and_pack_recovery']
        assert all(group['spilled'] for group in row['metadata_update_groups'])
        assert row['production_source_payloads_deleted'] == 0


def test_pack_digest_benchmark_preserves_archive_bytes_crash_and_old_version_recovery():
    from scripts.benchmark_sealed_pack_recovery import pack_digest_trial
    reference = pack_digest_trial(32, False)
    candidate = pack_digest_trial(32, True)
    assert reference['inventory_sha256'] == candidate['inventory_sha256']
    assert reference['pack_archive_sha256'] == candidate['pack_archive_sha256']
    assert reference['producer_pack_rehash_calls'] == len(reference['pack_writes']) > 0
    assert reference['producer_pack_rehash_bytes'] > 0
    assert candidate['producer_pack_rehash_calls'] == candidate['producer_pack_rehash_bytes'] == 0
    for row in (reference, candidate):
        assert row['same_digest_mode_in_crashed_child']
        assert row['deliberate_crash_exit'] == 88
        assert row['first_files_independently_reconstructed'] == 32
        assert row['second_files_independently_reconstructed'] == 32
        assert row['old_version_all_original_readback']
        assert row['retry_full_source_hash_and_pack_recovery']
        assert row['sealed_pack_recovery_enabled_in_both_variants']
        assert row['production_source_payloads_deleted'] == 0


@pytest.mark.parametrize('provider,root_name,logical,payload', [
    ('finlab', 'data_finlab', 'catalog/discovery.json', b'{"keys":[],"missing":null}'),
    ('openbb', 'data_openBB', '_state/monitor_history.jsonl', b'{"value":-7,"missing":null}\n'),
])
def test_live_operational_readback_verifies_only_isolated_copies(
        tmp_path, monkeypatch, provider, root_name, logical, payload, small_benchmark_capture_policy):
    from scripts import benchmark_sealed_pack_recovery as benchmark
    root = tmp_path / root_name
    path = root / logical
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    # The canonical large catalog is explicitly excluded, never admitted just
    # because it shares a known operational directory.
    if provider == 'openbb':
        (root / 'openbb_l1.duckdb').write_bytes(b'not selected')
    monkeypatch.setattr(benchmark, 'ROOT', tmp_path)
    result = benchmark.live_operational_trial(provider)
    assert result['state'] == 'accepted_live_operational_observation_readback'
    assert result['files'] == 1 and result['logical_bytes'] == len(payload)
    assert result['full_original_readback'] and result['owned_capture_copies_retired']
    assert result['production_source_writes'] == result['production_cold_writes'] == 0
    assert result['provider_calls'] == 0 and not result['production_migration_claim']
    assert path.read_bytes() == payload


def test_retry_deadline_and_untouched_work_prevent_head_of_line_starvation(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    original = publisher._publish_entry
    def fail_public(*_):
        raise SnapshotError('injected busy source')
    monkeypatch.setattr(publisher, '_publish_entry', fail_public)
    args.maximum_completed_sources = 1
    first = migration.migrate_catalog(repo, args, entries)
    assert first['datasets']['public']['state'] == 'waiting_retry'
    assert first['datasets']['private']['state'] == 'verified'
    monkeypatch.setattr(publisher, '_publish_entry', original)
    path = args.migration_state / 'progress.json'
    document = json.loads(path.read_text())
    document['datasets']['public']['retry_at_unix'] = 10**20
    path.write_text(json.dumps(document))
    result = migration.migrate_catalog(repo, args, entries)
    assert result['datasets']['public']['attempts'] == 1
    document['datasets']['public']['retry_at_unix'] = 0
    path.write_text(json.dumps(document))
    result = migration.migrate_catalog(repo, args, entries)
    row = result['datasets']['public']
    assert row['state'] == 'verified'
    assert row['last_failure']['error'] == 'injected busy source'
    assert 'error' not in row and 'error_type' not in row and 'retry_at_unix' not in row
    progress = json.loads((args.migration_state / 'publication/public.json').read_text())
    assert progress['attempt_id'] == row['attempt_id']


def test_untouched_source_advances_before_an_eligible_failed_source(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    original = publisher._publish_entry
    monkeypatch.setattr(publisher, '_publish_entry', lambda *_: (_ for _ in ()).throw(SnapshotError('old failure')))
    args.maximum_completed_sources = 1
    first = migration.migrate_catalog(repo, args, entries)
    assert first['datasets']['private']['state'] == 'verified'
    path = args.migration_state / 'progress.json'
    document = json.loads(path.read_bytes())
    document['datasets']['public']['retry_at_unix'] = 0
    # Simulate an interrupted activity before its next untouched item, without
    # changing the enrolled plan. The old failed source is otherwise eligible.
    document['datasets']['private'].update(state='pending', attempts=0)
    for name in ('snapshot_id', 'manifest_sha256'):
        document['datasets']['private'].pop(name, None)
    path.write_text(json.dumps(document))
    monkeypatch.setattr(publisher, '_publish_entry', original)
    result = migration.migrate_catalog(repo, args, entries)
    assert result['datasets']['private']['state'] == 'verified'
    assert result['datasets']['public']['state'] == 'waiting_retry'
    assert result['datasets']['public']['attempts'] == 1


def test_retry_fairness_uses_waiting_time_not_lifetime_failure_count(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    observed = []
    def fail_public(entry, *_a):
        observed.append(entry['dataset'])
        raise SnapshotError('busy public source')
    def fail_private(_repo, entry, *_a):
        observed.append(entry['dataset'])
        raise SnapshotError('busy private source')
    monkeypatch.setattr(publisher, '_publish_entry', fail_public)
    monkeypatch.setattr(migration, '_private_publish', fail_private)
    migration.migrate_catalog(repo, args, entries)
    path = args.migration_state / 'progress.json'
    document = json.loads(path.read_bytes())
    document['datasets']['public'].update(attempts=129, retry_at_unix=0,
        started_at_utc='2026-10-17T00:00:00+00:00')
    document['datasets']['private'].update(attempts=1, retry_at_unix=0,
        started_at_utc='2026-10-22T00:00:00+00:00')
    path.write_text(json.dumps(document))
    observed.clear()
    args.maximum_attempted_sources = 1
    first = migration.migrate_catalog(repo, args, entries)
    assert observed == ['public'] and first['datasets']['public']['attempts'] == 130
    assert first['datasets']['private']['attempts'] == 1
    # With an immediately due retry, the other older waiter must go next.
    document = json.loads(path.read_bytes())
    document['datasets']['public']['retry_at_unix'] = 0
    path.write_text(json.dumps(document))
    observed.clear()
    second = migration.migrate_catalog(repo, args, entries)
    assert observed == ['private'] and second['datasets']['private']['attempts'] == 2


def test_source_owner_wait_has_a_durable_attempt_receipt(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    monkeypatch.setattr(publisher, '_publish_entry', lambda *_: ({'publish_ready': False}, None))
    result = migration.migrate_catalog(repo, args, [entries[0]])
    row = result['datasets']['public']
    path = args.migration_state / 'attempts/public' / (row['attempt_id'] + '.json')
    proof = json.loads(path.read_bytes())
    assert proof['state'] == 'waiting_source_owner'
    assert proof['attempt_id'] == row['attempt_id'] and proof['finished_at_utc']


def test_dependency_failure_is_per_source_and_does_not_starve_other_work(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    def missing_dependency(*_):
        raise ModuleNotFoundError("injected unavailable audit dependency")
    monkeypatch.setattr(publisher, '_publish_entry', missing_dependency)
    result = migration.migrate_catalog(repo, args, entries)
    row = result['datasets']['public']
    assert row['state'] == 'waiting_retry' and row['error_type'] == 'ModuleNotFoundError'
    assert result['datasets']['private']['state'] == 'verified'
    assert result['runtime_owner']['active_dataset'] is None
    assert json.loads((args.migration_state / 'attempts/public' / (row['attempt_id'] + '.json')).read_text())['error']


@pytest.mark.parametrize('stage', ['processing', 'recovery'])
def test_interrupted_activity_preserves_fixed_snapshot_and_attempt_before_resume(setup, monkeypatch, stage):
    repo, _, entries, args, _ = setup
    first = migration.migrate_catalog(repo, args, [entries[0]])
    path = args.migration_state / 'progress.json'
    document = json.loads(path.read_text())
    row = document['datasets']['public']
    old_attempt, snapshot = row['attempt_id'], row['snapshot_id']
    old_receipt = (args.migration_state / 'attempts/public' / (old_attempt + '.json')).read_bytes()
    row['state'] = stage
    path.write_text(json.dumps(document))
    monkeypatch.setattr(publisher, '_publish_entry', lambda *_: pytest.fail('committed release republished'))
    resumed = migration.migrate_catalog(repo, args, [entries[0]])
    current = resumed['datasets']['public']
    assert current['state'] == 'verified' and current['snapshot_id'] == snapshot
    assert current['attempt_id'] != old_attempt
    assert current['last_interruption']['attempt_id'] == old_attempt
    interruption = json.loads(Path(current['last_interruption']['receipt']).read_text())
    assert interruption['state'] == stage and interruption['snapshot_id'] == snapshot
    assert (args.migration_state / 'attempts/public' / (old_attempt + '.json')).read_bytes() == old_receipt
    assert first['datasets']['public']['state'] == 'verified'


@pytest.mark.parametrize('phase', sorted(migration.LOCAL_CAPTURE_STATES))
def test_local_capture_survives_original_dispatch_and_requeues_a_superseded_callback(setup, phase):
    repo, _, entries, args, _ = setup
    args.stop_requested = lambda: True
    migration.migrate_catalog(repo, args, entries)
    path = args.migration_state/'progress.json'
    document = json.loads(path.read_bytes())
    attempt, activity = 'b'*32, document['runtime_owner']['activity_id']
    document['datasets']['private'].update(state=phase, attempt_id=attempt, owner_activity_id=activity, attempts=1,
                                         started_at_utc=migration._now())
    path.write_text(json.dumps(document))
    original = migration.migrate_catalog(repo,args,entries)['datasets']['private']
    assert original['state']==phase and not original.get('last_interruption')
    resumed = migration.migrate_catalog(repo,args,entries)['datasets']['private']
    assert resumed['state']=='pending' and resumed['retry_at_unix']==0 and resumed['attempt_id']==attempt
    record = json.loads(Path(resumed['last_interruption']['receipt']).read_bytes())
    assert record['state']==phase and record['owner_activity_id']==activity and not record['source_retirement']


@pytest.mark.parametrize('phase', ['publication', 'recovery'])
def test_shutdown_io_failure_retains_phase_and_resumes_exact_committed_release(setup, monkeypatch, phase):
    repo, _, entries, args, _ = setup
    requested = False
    args.stop_requested = lambda: requested
    original = publisher._publish_entry if phase == 'publication' else migration._recover
    def interrupted(*_args, **_options):
        nonlocal requested
        requested = True
        raise SnapshotError('Native Windows cold read failed: ')
    target, method = (publisher, '_publish_entry') if phase == 'publication' else (migration, '_recover')
    monkeypatch.setattr(target, method, interrupted)
    first = migration.migrate_catalog(repo, args, entries)
    row = first['datasets']['public']
    assert row['state'] == ('processing' if phase == 'publication' else 'recovery')
    assert 'retry_at_unix' not in row and 'error' not in row
    assert row['shutdown_interruption']['error'] == 'Native Windows cold read failed: '
    assert first['datasets']['private']['attempts'] == 0
    attempt = args.migration_state / 'attempts/public' / (row['attempt_id'] + '.json')
    original_attempt = attempt.read_bytes()
    requested = False
    monkeypatch.setattr(target, method, original)
    if phase == 'recovery':
        monkeypatch.setattr(publisher, '_publish_entry',
            lambda *_: pytest.fail('shutdown must not republish the committed source'))
    resumed = migration.migrate_catalog(repo, args, entries)
    assert resumed['state'] == 'verified'
    restored = resumed['datasets']['public']
    assert restored['last_interruption']['attempt_id'] == row['attempt_id']
    if phase == 'recovery':
        assert restored['snapshot_id'] == row['snapshot_id']
    assert attempt.read_bytes() == original_attempt


def test_stop_requested_before_source_step_does_not_start_another_source(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    args.stop_requested = lambda: True
    monkeypatch.setattr(publisher, '_publish_entry', lambda *_: pytest.fail('stopping activity published'))
    result = migration.migrate_catalog(repo, args, entries)
    assert all(row['state'] == 'pending' and row['attempts'] == 0 for row in result['datasets'].values())


def test_native_io_failure_without_activity_stop_keeps_real_failure_and_retry(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    args.stop_requested = lambda: False
    def failed_read(*_args, **_options):
        raise SnapshotError('Native Windows cold read failed: ')
    monkeypatch.setattr(migration, '_recover', failed_read)
    result = migration.migrate_catalog(repo, args, [entries[0]])
    row = result['datasets']['public']
    assert row['state'] == 'waiting_retry' and row['error_type'] == 'SnapshotError'
    assert row['error'] == 'Native Windows cold read failed: '
    assert row['retry_at_unix'] > 0 and 'shutdown_interruption' not in row


def test_sqlite_backup_is_not_repeated_when_main_publication_retries(setup, monkeypatch):
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]["source"])
    with sqlite3.connect(source / "state.sqlite3") as db:
        db.execute("CREATE TABLE observations(value)")
        db.commit()
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id="test")
    prepared = migration._private_preparation(entries[1], args, source, private, policy)
    monkeypatch.setattr(migration, "_snapshot_sqlite", lambda *a: pytest.fail("repeated SQLite backup"))
    again = migration._private_preparation(entries[1], args, source, private, policy)
    assert prepared == again


def test_old_preparation_extends_controls_without_repeating_sqlite_or_losing_old_values(setup, monkeypatch):
    repo, cold, entries, args, policy = setup
    source = Path(entries[1]['source'])
    (source / 'status.json').write_text('{"value":1}')
    with sqlite3.connect(source / 'state.sqlite3') as db:
        db.execute('CREATE TABLE data(value)')
    private = migration.private_history_root(cold, policy)
    first = migration._private_preparation(entries[1], args, source, private, policy)
    path = migration._preparation_path(args, 'private')
    old = json.loads(path.read_bytes())
    old.pop('control_scope')
    path.write_text(json.dumps(old))
    (source / 'status.json').write_text('{"value":2}')
    deep = source / 'complement/receipts/market/id/history.json'
    deep.parent.mkdir(parents=True)
    deep.write_text('{"value":3}')
    monkeypatch.setattr(migration, '_snapshot_sqlite', lambda *_: pytest.fail('repeated large SQLite snapshot'))
    upgraded = migration._private_preparation(entries[1], args, source, private, policy)
    assert upgraded['sqlite_states'] == first['sqlite_states']
    assert Path(upgraded['controls']['status.json']['path']).read_text() == '{"value":1}'
    assert 'complement/receipts/market/id/history.json' in upgraded['controls']
    assert migration._private_preparation(entries[1], args, source, private, policy) == upgraded


def test_sqlite_interrupted_proof_reuses_its_exact_owned_destination(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    database = Path(entries[1]['source']) / 'state.sqlite3'
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE observations(value)')
        db.execute('INSERT INTO observations VALUES(37)')
        db.commit()
    staging = args.migration_state / 'sqlite-snapshots' / 'owned'
    original = migration.atomic_write_json
    def interrupted(path, document, **options):
        if path.name == 'snapshot.json':
            raise OSError('injected crash after native SQLite backup')
        return original(path, document, **options)
    monkeypatch.setattr(migration, 'atomic_write_json', interrupted)
    with pytest.raises(OSError, match='injected crash'):
        migration._snapshot_sqlite(database, staging, 'state.sqlite3')
    assert (staging / 'backup-intent.json').exists()
    assert not (staging / 'snapshot.json').exists()
    inode = (staging / 'snapshot.sqlite3').stat().st_ino
    monkeypatch.setattr(migration, 'atomic_write_json', original)
    result = migration._snapshot_sqlite(database, staging, 'state.sqlite3')
    assert result['raw_main_wal_shm_byte_copy'] is False
    assert (staging / 'snapshot.sqlite3').stat().st_ino == inode
    with sqlite3.connect(staging / 'snapshot.sqlite3') as db:
        assert db.execute('SELECT value FROM observations').fetchall() == [(37,)]
    with pytest.raises(SnapshotError, match='durable owned intent'):
        migration._snapshot_sqlite(database, staging, 'other.sqlite3')


def test_sqlite_crash_before_intent_accepts_only_empty_owned_stage(setup):
    _, _, entries, args, _ = setup
    database = Path(entries[1]['source']) / 'state.sqlite3'
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE observations(value)')
        db.commit()
    staging = args.migration_state / 'sqlite-snapshots' / 'empty-owned'
    staging.mkdir(mode=0o700, parents=True)
    result = migration._snapshot_sqlite(database, staging, 'state.sqlite3')
    assert result['snapshot_bytes'] > 0 and (staging / 'backup-intent.json').exists()


def test_owned_scratch_is_retired_only_after_recovery_not_originals(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    source = Path(entries[1]["source"])
    (source / "status.json").write_text('{"cursor":1}')
    with sqlite3.connect(source / "state.sqlite3") as db:
        db.execute("CREATE TABLE observed(value)")
        db.execute("INSERT INTO observed VALUES(3)")
        db.commit()
    from stockagent.data_sync import materialized_cache
    monkeypatch.setattr(materialized_cache, "process_references_many", lambda *_: [])
    args.retire_staging = True
    from contextlib import contextmanager
    closed = []

    @contextmanager
    def scratch_turn(_waiting):
        proof = args.migration_state/'recovery/private.json'
        assert json.loads(proof.read_bytes())['full_original_file_reconstruction_verified']
        yield
        closed.append(True)

    args.local_census_turn = scratch_turn
    result = migration.migrate_catalog(repo, args, [entries[1]])
    row = result["datasets"]["private"]
    assert row["state"] == "verified", row
    assert row["owned_scratch_retirement"]["state"] == "retired"
    assert closed == [True]
    assert (source / "status.json").exists() and (source / "state.sqlite3").exists()
    retirement = json.loads(Path(row['owned_scratch_retirement']['receipt']).read_bytes())
    assert not any(Path(name).exists() for name in retirement['files'])
    assert row['publication']['sealed_pack_hint_files']
    assert all(not Path(item['path']).exists() for item in row['publication']['sealed_pack_hint_files'])
    assert json.loads(Path(row["recovery_receipt"]).read_text())["full_original_file_reconstruction_verified"]


def test_incomplete_process_scan_keeps_owned_scratch_after_full_recovery(setup, monkeypatch):
    from stockagent.data_sync import materialized_cache
    repo, _, entries, args, _ = setup
    args.retire_staging = True
    source = Path(entries[1]['source'])
    (source / 'status.json').write_bytes(b'{"value":-7,"missing":null}')
    proof_path = args.migration_state / 'recovery/private.json'

    def incomplete(*_args, **_options):
        if proof_path.exists():
            raise SnapshotError('incomplete process-reference scan: injected permission error')
        return []

    monkeypatch.setattr(materialized_cache, 'process_references_many', incomplete)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    row = result['datasets']['private']
    assert row['state'] == 'waiting_retry', row
    assert 'incomplete process-reference scan' in row['error']
    assert json.loads(proof_path.read_bytes())[
        'full_original_file_reconstruction_verified']
    assert row['publication']['sealed_pack_hint_files']
    assert all(Path(item['path']).is_file()
               for item in row['publication']['sealed_pack_hint_files'])
    assert (source / 'raw.txt').read_text() == 'private'
    assert (source / 'status.json').read_bytes() == b'{"value":-7,"missing":null}'
    assert not (args.migration_state / 'scratch-retirement/private.json').exists()
    fixed_release = row['snapshot_id'], row['manifest_sha256']
    original_proof = proof_path.read_bytes()
    retry_clock = row['retry_at_unix'] + 1
    monkeypatch.setattr(migration.time, 'time', lambda: retry_clock)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_: [])
    resumed = migration.migrate_catalog(repo, args, [entries[1]])['datasets']['private']
    assert resumed['state'] == 'verified', resumed
    assert (resumed['snapshot_id'], resumed['manifest_sha256']) == fixed_release
    assert proof_path.read_bytes() == original_proof
    assert resumed['owned_scratch_retirement']['state'] == 'retired'
    assert (source / 'raw.txt').read_text() == 'private'
    assert (source / 'status.json').read_bytes() == b'{"value":-7,"missing":null}'


def test_failed_recovery_keeps_owned_hints_and_all_originals(setup, monkeypatch):
    repo, _, entries, args, _ = setup
    args.retire_staging = True
    def rejected(*args, **options):
        raise SnapshotError('injected full original recovery failure')
    monkeypatch.setattr(migration, '_recover', rejected)
    result = migration.migrate_catalog(repo, args, [entries[1]])
    row = result['datasets']['private']
    assert row['state'] == 'waiting_retry'
    assert row['publication']['sealed_pack_hint_files']
    assert all(Path(item['path']).exists() for item in row['publication']['sealed_pack_hint_files'])
    assert (Path(entries[1]['source']) / 'raw.txt').read_text() == 'private'
    assert not (args.migration_state / 'scratch-retirement/private.json').exists()


def test_completed_source_budget_keeps_the_remaining_plan_durable(setup):
    repo, _, entries, args, _ = setup
    args.maximum_completed_sources = 1
    first = migration.migrate_catalog(repo, args, entries)
    assert first["source_count"] == 2 and first["verified_datasets"] == 1
    assert first["datasets"]["private"]["state"] == "pending"
    assert migration.migrate_catalog(repo, args, entries)["state"] == "verified"


@pytest.mark.parametrize('outcome', ['failed', 'source_owner_busy', 'verified'])
def test_attempt_budget_yields_at_failed_busy_and_completed_source_boundaries(setup, monkeypatch, outcome):
    repo, _, entries, args, _ = setup
    args.maximum_attempted_sources = 1
    original = publisher._publish_entry
    def first_attempt(*call_args):
        if outcome == 'failed':
            raise SnapshotError('source remains changing')
        if outcome == 'source_owner_busy':
            return {'publish_ready': False}, None
        return original(*call_args)
    monkeypatch.setattr(publisher, '_publish_entry', first_attempt)
    first = migration.migrate_catalog(repo, args, entries)
    assert first['datasets']['public']['attempts'] == 1
    assert first['datasets']['private']['attempts'] == 0
    assert first['datasets']['private']['state'] == 'pending'
    monkeypatch.setattr(publisher, '_publish_entry', original)
    second = migration.migrate_catalog(repo, args, entries)
    assert second['datasets']['private']['state'] == 'verified'
    assert second['datasets']['public']['attempts'] == 1
    assert second['plan_sha256'] == first['plan_sha256']


@pytest.mark.parametrize('budget', [0, -1, True, 1.5])
def test_attempt_budget_rejects_invalid_scope_before_writing(setup, budget):
    repo, _, entries, args, _ = setup
    args.maximum_attempted_sources = budget
    with pytest.raises(SnapshotError, match='attempt budget'):
        migration.migrate_catalog(repo, args, entries)
    assert not args.migration_state.exists()


def test_existing_lifecycle_resumes_all_sources_then_sleeps_daily_not_per_poll(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    path = repo / "configs/columnar_storage.json"
    document = json.loads(path.read_text())
    document["dataset_version_lifecycle"] = json.loads((ROOT / "configs/columnar_storage.json").read_text())["dataset_version_lifecycle"]
    document["dataset_version_lifecycle"].pop("pending_source_priority", None)
    path.write_text(json.dumps(document))
    monkeypatch.setattr(publisher, "_load_catalog", lambda *_: entries)
    configuration = {"cold_root": str(cold), "state_root": str(args.migration_state.parent / "control")}
    first = migration.advance_catalog_versions(repo, configuration, now=100)
    assert first["verified_datasets"] == 1 and first["source_count"] == 2
    assert first['next_poll_seconds'] == 0
    second = migration.advance_catalog_versions(repo, configuration, now=200)
    assert second["state"] == "verified"
    monkeypatch.setattr(migration, "migrate_catalog", lambda *a: pytest.fail("rehashed every poll"))
    sleeping = migration.advance_catalog_versions(repo, configuration, now=300)
    assert sleeping["state"] == "waiting_next_daily_cycle"
    assert sleeping["next_cycle_unix"] == 200 + 86400


def test_lock_mode_change_finishes_original_plan_before_new_catalog_cycle(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')}
    first = migration.advance_catalog_versions(repo, configuration, now=100)
    current_path = Path(configuration['state_root']) / 'dataset-versions/current.json'
    original = json.loads(current_path.read_bytes())
    progress_path = Path(original['operation_directory']) / 'progress.json'
    public = json.loads(progress_path.read_bytes())['datasets']['public']
    binding = {key: public[key] for key in ('snapshot_id', 'manifest_sha256', 'recovery_receipt', 'attempts')}
    entries[0] = {**entries[0], 'source_coordination_lock_mode': 'exclusive'}
    second = migration.advance_catalog_versions(repo, configuration, now=200)
    resumed = json.loads(current_path.read_bytes())
    assert second['state'] == 'verified' and second['verified_datasets'] == 2
    assert resumed['plan_sha256'] == first['plan_sha256']
    assert resumed['operation_directory'] == original['operation_directory']
    assert resumed['deferred_catalog_plan_sha256'] != first['plan_sha256']
    public_after = json.loads(progress_path.read_bytes())['datasets']['public']
    assert {key: public_after[key] for key in binding} == binding
    # Changing only reader coordination is not permission to repeat a completed
    # all-source cycle immediately. Preserve the original completion/deadline.
    third = migration.advance_catalog_versions(repo, configuration, now=300)
    assert third['state'] == 'waiting_next_daily_cycle'
    assert third['verified_datasets'] == 2
    assert third['next_cycle_unix'] == resumed['next_cycle_unix']
    assert third['deferred_catalog_plan_sha256'] == resumed['deferred_catalog_plan_sha256']
    assert json.loads(current_path.read_bytes())['operation_directory'] == original['operation_directory']
    # The new exact plan is adopted at the original daily boundary, not hidden
    # forever and not stamped onto the previously accepted manifests.
    fourth = migration.advance_catalog_versions(repo, configuration, now=resumed['next_cycle_unix'])
    assert fourth['plan_sha256'] == resumed['deferred_catalog_plan_sha256']
    assert json.loads(current_path.read_bytes())['operation_directory'] != original['operation_directory']


def test_paused_recovery_and_changed_contract_do_not_block_unchanged_source(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    changed = repo/'changed'
    changed.mkdir()
    (changed/'raw.txt').write_text('changed source')
    entries.append({**entries[0], 'dataset': 'changed', 'source': str(changed)})
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent/'control')}
    state = Path(configuration['state_root'])
    state.mkdir(parents=True)
    marker = state/'dataset-recovery-migration-pause.json'
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    first = migration.advance_catalog_versions(repo, configuration, now=100)
    current_path = state/'dataset-versions/current.json'
    original = json.loads(current_path.read_bytes())
    progress_path = Path(original['operation_directory'])/'progress.json'
    prior = json.loads(progress_path.read_bytes())['datasets']
    assert prior['public']['state'] == 'recovery_deferred_user_migration'
    assert prior['private']['state'] == prior['changed']['state'] == 'pending'
    fixed = (prior['public']['snapshot_id'], prior['public']['manifest_sha256'])
    entries[2] = {**entries[2], 'role': 'changed contract'}
    second = migration.advance_catalog_versions(repo, configuration, now=200)
    resumed = json.loads(current_path.read_bytes())
    assert second['plan_sha256'] != first['plan_sha256']
    assert resumed['operation_directory'] != original['operation_directory']
    assert json.loads(progress_path.read_bytes())['datasets'] == prior
    new_operation = Path(resumed['operation_directory'])
    assert json.loads((new_operation/'previous-progress.json').read_bytes())['datasets'] == prior
    after = json.loads((new_operation/'progress.json').read_bytes())['datasets']
    assert after['public']['state'] == 'recovery_deferred_user_migration'
    assert (after['public']['snapshot_id'], after['public']['manifest_sha256']) == fixed
    assert after['private']['state'] == 'recovery_deferred_user_migration'
    assert after['changed']['state'] == 'pending' and after['changed']['attempts'] == 0
    third = migration.advance_catalog_versions(repo, configuration, now=300)
    assert third['plan_sha256'] == second['plan_sha256']
    after = json.loads((new_operation/'progress.json').read_bytes())['datasets']
    assert after['changed']['state'] == 'recovery_deferred_user_migration'


@pytest.mark.parametrize('missing', ['manifest', 'receipt'])
def test_paused_transition_does_not_claim_an_unavailable_historical_release(setup, monkeypatch, missing):
    repo, cold, entries, args, policy = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent/'control')}
    migration.advance_catalog_versions(repo, configuration, now=100)
    state = Path(configuration['state_root'])
    current_path = state/'dataset-versions/current.json'
    original = json.loads(current_path.read_bytes())
    operation = Path(original['operation_directory'])
    public = json.loads((operation/'progress.json').read_bytes())['datasets']['public']
    assert public['state'] == 'verified'
    marker = state/'dataset-recovery-migration-pause.json'
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    migration.advance_catalog_versions(repo, configuration, now=200)
    entries[1] = {**entries[1], 'role': 'new private contract'}
    manifest = cold/'manifests/public'/(public['snapshot_id']+'.json')
    target = manifest if missing == 'manifest' else Path(public['recovery_receipt'])
    target.unlink()
    root = state/'dataset-versions'
    current = json.loads(current_path.read_bytes())
    held = migration._catalog_contract_transition(repo, root, current, entries, policy, cold)
    assert held['state'] == 'finish_original_committed_recovery'
    if missing == 'receipt':
        with pytest.raises(FileNotFoundError):
            migration._catalog_contract_transition(repo, root, current, entries, policy, cold, allow_deferred=True)
        return
    transition = migration._catalog_contract_transition(repo, root, current, entries, policy, cold,
                                                        allow_deferred=True)
    new_operation = Path(transition['operation_directory'])
    result = json.loads((new_operation/'progress.json').read_bytes())['datasets']
    assert result['public']['state'] == 'pending'
    assert result['public']['previous_contract_binding']['snapshot_id'] == public['snapshot_id']
    assert result['public']['previous_contract_binding']['state'] == 'historically_verified_manifest_now_unavailable'
    assert result['private']['state'] == 'pending'
    assert result['private']['previous_contract_binding']['state'] == 'recovery_deferred_user_migration'
    previous = json.loads((new_operation/'previous-progress.json').read_bytes())
    assert previous['datasets']['public']['state'] == 'verified'


def test_paused_transition_requeues_a_missing_deferred_manifest_without_losing_its_binding(setup, monkeypatch):
    repo, cold, entries, args, policy = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent/'control')}
    state = Path(configuration['state_root'])
    state.mkdir(parents=True)
    marker = state/'dataset-recovery-migration-pause.json'
    marker.write_text(json.dumps({'contract': migration.RECOVERY_PAUSE_CONTRACT, 'paused': True}))
    marker.chmod(0o600)
    migration.advance_catalog_versions(repo, configuration, now=100)
    root = state/'dataset-versions'
    current = json.loads((root/'current.json').read_bytes())
    operation = Path(current['operation_directory'])
    public = json.loads((operation/'progress.json').read_bytes())['datasets']['public']
    assert public['state'] == 'recovery_deferred_user_migration'
    (cold/'manifests/public'/(public['snapshot_id']+'.json')).unlink()
    entries[1] = {**entries[1], 'role': 'new private contract'}
    transition = migration._catalog_contract_transition(repo, root, current, entries, policy, cold,
                                                        allow_deferred=True)
    new_operation = Path(transition['operation_directory'])
    new = json.loads((new_operation/'progress.json').read_bytes())['datasets']['public']
    assert new['state'] == 'pending' and 'snapshot_id' not in new
    assert new['previous_contract_binding']['snapshot_id'] == public['snapshot_id']
    assert new['previous_contract_binding']['state'] == 'deferred_manifest_now_unavailable'
    assert json.loads((new_operation/'previous-progress.json').read_bytes())['datasets']['public'] == public


def test_completed_lock_only_change_defers_without_payload_or_recovery_io(setup, monkeypatch):
    repo, cold, entries, args, policy = setup
    entries[0] = {**entries[0], 'dataset': 'tw-public',
                  'source_coordination_lock': 'test-public-source.lock'}
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')}
    migration.advance_catalog_versions(repo, configuration, now=100)
    migration.advance_catalog_versions(repo, configuration, now=200)
    current_path = Path(configuration['state_root']) / 'dataset-versions/current.json'
    original = json.loads(current_path.read_bytes())
    progress_path = Path(original['operation_directory']) / 'progress.json'
    accepted = progress_path.read_bytes()
    entries[0] = {**entries[0], 'source_coordination_lock_mode': 'shared_read'}
    revised = migration._identity({'catalog': migration.migration_entries(repo, entries, policy),
                                   'policy': policy})
    native = migration.migrate_catalog
    monkeypatch.setattr(migration, 'migrate_catalog', lambda *a: pytest.fail('lock change reread source payload'))
    for clock in (201, 300, original['next_cycle_unix'] - 1):
        result = migration.advance_catalog_versions(repo, configuration, now=clock)
        assert result['state'] == 'waiting_next_daily_cycle'
        assert result['deferred_catalog_plan_sha256'] == revised
        saved = json.loads(current_path.read_bytes())
        assert saved['next_cycle_unix'] == original['next_cycle_unix']
        assert saved['plan_sha256'] == original['plan_sha256']
        assert progress_path.read_bytes() == accepted
    monkeypatch.setattr(migration, 'migrate_catalog', native)
    due = migration.advance_catalog_versions(repo, configuration, now=original['next_cycle_unix'])
    assert due['plan_sha256'] == revised
    assert due['verified_datasets'] == 1


@pytest.mark.parametrize('change', ['path', 'rights', 'freshness', 'lock_path', 'policy'])
def test_completed_cycle_does_not_delay_material_catalog_changes(setup, monkeypatch, change):
    repo, cold, entries, args, policy = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')}
    migration.advance_catalog_versions(repo, configuration, now=100)
    migration.advance_catalog_versions(repo, configuration, now=200)
    current_path = Path(configuration['state_root']) / 'dataset-versions/current.json'
    original = json.loads(current_path.read_bytes())
    entries[0] = {**entries[0], 'source_coordination_lock_mode': 'shared_read'}
    if change == 'path':
        entries[0]['source'] = entries[1]['source']
    elif change == 'rights':
        entries[0]['publish'] = False
    elif change == 'freshness':
        entries[0]['freshness'] = {'receipt': 'new.json'}
    elif change == 'lock_path':
        entries[0]['source_coordination_lock'] = 'different.lock'
    else:
        from stockagent.data_sync import dataset_version_layout
        monkeypatch.setattr(dataset_version_layout, 'version_policy', lambda *_:
            {**policy, 'file_chunk_bytes': policy['file_chunk_bytes'] // 2})
    calls = []
    def inspect_new_cycle(repo, run_args, catalog):
        calls.append((run_args, catalog))
        return {'state': 'processing', 'verified_datasets': 0, 'source_count': 2,
                'datasets': {entry['dataset']: {'state': 'pending'} for entry in catalog}}
    monkeypatch.setattr(migration, 'migrate_catalog', inspect_new_cycle)
    migration.advance_catalog_versions(repo, configuration, now=201)
    revised = json.loads(current_path.read_bytes())
    assert len(calls) == 1
    assert revised['plan_sha256'] != original['plan_sha256']
    assert revised['operation_directory'] != original['operation_directory']


@pytest.mark.parametrize('change', ['path', 'rights', 'freshness', 'lock_path', 'policy'])
def test_lock_only_plan_resume_never_hides_changed_scope_or_rights(setup, monkeypatch, change):
    repo, cold, entries, args, policy = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')}
    migration.advance_catalog_versions(repo, configuration, now=100)
    root = Path(configuration['state_root']) / 'dataset-versions'
    original_raw = (root / 'current.json').read_bytes()
    original = json.loads(original_raw)
    revised = [dict(entry) for entry in entries]
    revised[0]['source_coordination_lock_mode'] = 'shared_read'
    if change == 'path':
        revised[0]['source'] = entries[1]['source']
    elif change == 'rights':
        revised[0]['publish'] = False
    elif change == 'freshness':
        revised[0]['freshness'] = {'receipt': 'new.json'}
    elif change == 'lock_path':
        revised[0]['source_coordination_lock'] = 'different.lock'
    else:
        policy = {**policy, 'file_chunk_bytes': policy['file_chunk_bytes'] // 2}
    assert migration._inflight_lock_only_catalog(repo, root, original, revised, policy) is None
    assert (root / 'current.json').read_bytes() == original_raw


@pytest.mark.parametrize('damage', ['identity', 'redirect'])
def test_lock_only_plan_resume_refuses_damaged_saved_evidence(setup, monkeypatch, damage):
    repo, cold, entries, args, policy = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')}
    migration.advance_catalog_versions(repo, configuration, now=100)
    root = Path(configuration['state_root']) / 'dataset-versions'
    original = json.loads((root / 'current.json').read_bytes())
    path = Path(original['operation_directory']) / 'plan.json'
    if damage == 'identity':
        value = json.loads(path.read_bytes())
        value['catalog'][0]['publish'] = False
        path.write_text(json.dumps(value))
    else:
        target = path.with_suffix('.retained.json')
        path.rename(target)
        path.symlink_to(target)
    with pytest.raises(SnapshotError, match='plan.*(identity|redirected)'):
        migration._inflight_lock_only_catalog(repo, root, original, entries, policy)


def test_lifecycle_schedules_ready_sources_without_delay_but_respects_each_busy_deadline(setup, monkeypatch):
    repo, cold, entries, args, _ = setup
    monkeypatch.setattr(publisher, '_load_catalog', lambda *_: entries)
    monkeypatch.setattr(publisher, '_publish_entry', lambda *_: ({'publish_ready': False}, None))
    monkeypatch.setattr(migration, '_private_publish', lambda *_: (None, {'state': 'waiting_source_owner'}))
    monkeypatch.setattr(migration.time, 'time', lambda: 100)
    configuration = {'cold_root': str(cold), 'state_root': str(args.migration_state.parent / 'control')}
    assert migration.advance_catalog_versions(repo, configuration)['next_poll_seconds'] == 0
    second = migration.advance_catalog_versions(repo, configuration)
    assert second['next_poll_seconds'] == 60
    current = json.loads((Path(configuration['state_root']) / 'dataset-versions/current.json').read_bytes())
    progress_path = Path(current['operation_directory']) / 'progress.json'
    before = json.loads(progress_path.read_bytes())
    assert all(row['attempts'] == 1 and row['retry_at_unix'] == 160 for row in before['datasets'].values())
    monkeypatch.setattr(publisher, '_publish_entry', lambda *_: pytest.fail('busy deadline was ignored'))
    monkeypatch.setattr(migration, '_private_publish', lambda *_: pytest.fail('busy deadline was ignored'))
    assert migration.advance_catalog_versions(repo, configuration)['next_poll_seconds'] == 60
    assert all(row['attempts'] == 1 for row in json.loads(progress_path.read_bytes())['datasets'].values())


def test_progressing_finmind_cutover_gets_next_original_turn(monkeypatch):
    from scripts import prepare_finmind_cold_history

    repo = Path(migration.__file__).resolve().parents[2]
    configuration = {'cold_root':'/srv/stockagent-packed','state_root':str(migration.MIGRATION_OPERATIONS.parents[1])}
    events = []
    handoff = {'phase':'retiring_finmind_history_C','source_files_reclaimed':64}

    def resume():
        events.append('reader')
        return handoff

    monkeypatch.setattr(prepare_finmind_cold_history,'resume_verified',resume)
    monkeypatch.setattr(migration,'_check_packed_read_authority',lambda _:None)
    policy = repo/'configs/columnar_storage.json'
    read = Path.read_text
    def load(path,*args,**kwargs):
        if path == policy:
            return json.dumps({'dataset_version_lifecycle':{'enabled':True,'completed_cycle_interval_seconds':3600,
                'busy_retry_seconds':60,'completed_source_budget_per_activity':1,'attempted_source_budget_per_activity':1,
                'state_directory':'dataset-versions'}})
        return read(path,*args,**kwargs)
    monkeypatch.setattr(Path,'read_text',load)
    assert migration.advance_catalog_versions(repo,configuration) == {
        'state':'advancing_finmind_history','next_poll_seconds':1}
    assert events == ['reader']
    handoff['cutover_blocker']='finmind_cutover_reference'
    blocked = {'state':'processing'}
    assert not migration._advance_finmind_handoff(blocked) and blocked['next_poll_seconds']==60


def test_root_subtree_bindings_do_not_silently_omit_the_rest(setup):
    repo, _, entries, _, policy = setup
    root = repo / "data_example"
    (root / "published").mkdir(parents=True)
    entry = {**entries[0], "dataset": "partial", "source": str(root / "published")}
    policy["roots"] = {"data_example": {"native_layout": "source", "target_grain": "period"}}
    selected = migration.migration_entries(repo, [entry], policy)
    assert len(selected) == 2
    assert selected[1]["source"] == str(root)
    assert selected[1]["publish"] is False
    assert selected[1]["dataset"] == "local-example"


def test_public_to_private_reuse_shares_existing_bytes_but_never_shared_heads(setup):
    repo, cold, entries, args, policy = setup
    source = Path(entries[0]["source"])
    initial = publish_packed_snapshot(cold, "public", source, pack_buckets=1, file_chunk_bytes=1024)
    private_entry = {**entries[0], "publish": False, "dataset": "local-full"}
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id="test")
    files, objects, proofs = migration._bootstrap_public_storage(repo, private_entry, cold, private, entries)
    assert files and objects and len(proofs) == 1
    for obj in objects.values():
        assert (cold / obj["relpath"]).stat().st_ino == (private / obj["relpath"]).stat().st_ino
    saved = publish_packed_snapshot(private, "local-full", source, pack_buckets=1, file_chunk_bytes=1024,
        bootstrap_file_storage=files, bootstrap_objects=objects)
    assert saved.manifest["archive"]["changed_files"] == 0
    assert saved.manifest["archive"]["reused_files"] == 1
    assert not (cold / "heads/local-full").exists()
    assert resolve_latest_packed(cold, "public").manifest_sha256 == initial.manifest_sha256


@pytest.mark.parametrize('limit', [2, 100])
def test_private_bootstrap_streams_overlapping_donors_into_one_consumed_index(
        setup, monkeypatch, limit, tiny_metadata_scratch_capacity):
    from stockagent.data_sync.packed_metadata import MetadataRows
    from stockagent.data_sync import packed_snapshots as packed
    repo, cold, entries, _, policy = setup
    source = Path(entries[0]['source'])
    for index in range(5):
        (source / f'{index}.bin').write_bytes(bytes([index]) * 40)
    first = publish_packed_snapshot(cold, 'public', source, pack_buckets=1, file_chunk_bytes=1024)
    (source / 'raw.txt').write_bytes(b'revised source bytes')
    second = publish_packed_snapshot(cold, 'second-donor', source, pack_buckets=1, file_chunk_bytes=1024)
    donors = [entries[0], {**entries[0], 'dataset': 'second-donor'}]
    private = migration.private_history_root(cold, policy)
    initialize_packed_layout(private, node_id='test')
    monkeypatch.setattr(packed, '_load_inventory', lambda *_: pytest.fail('bootstrap retained a whole inventory'))
    progress = []
    with MetadataRows(dict, dict, memory_rows=limit) as index:
        files, objects, proofs = migration._bootstrap_public_storage(repo,
            {**entries[0], 'dataset': 'local-full'}, cold, private, donors,
            file_sink=index, progress=progress.append)
        assert files is index and len(index) == 6 and index.spilled is (limit == 2)
        assert progress[-1]['donor_rows_examined'] == 12
        assert progress[-1]['file_hints_indexed'] == 6
        assert len(proofs) == 2
        saved = publish_packed_snapshot(private, 'local-full', source, pack_buckets=1,
            file_chunk_bytes=1024, bootstrap_file_storage=index, bootstrap_objects=objects)
        assert not index._rows and index._db is None and index._scratch is None
    assert saved.manifest['archive']['changed_files'] == 0
    assert saved.manifest['archive']['reused_files'] == 6
    assert packed.verify_packed_snapshot(private, saved, reconstruct_all=True)['independently_reconstructed_files'] == 6
    restored = fetch_packed_snapshot(private, repo / 'restored', saved)
    assert all((restored / path.name).read_bytes() == path.read_bytes() for path in source.iterdir())
    assert resolve_latest_packed(cold, 'public').manifest_sha256 == first.manifest_sha256
    assert resolve_latest_packed(cold, 'second-donor').manifest_sha256 == second.manifest_sha256
    assert not (cold / 'heads/local-full').exists()


def test_dependency_change_creates_metadata_version_not_timestamp_only_noop(setup):
    _, cold, entries, _, _ = setup
    source = Path(entries[0]["source"])
    first = publish_packed_snapshot(cold, "dependencies", source, pack_buckets=1,
        file_chunk_bytes=1024, metadata={"version_dependencies_sha256": "a" * 64})
    second = publish_packed_snapshot(cold, "dependencies", source, pack_buckets=1,
        file_chunk_bytes=1024, metadata={"version_dependencies_sha256": "b" * 64})
    third = publish_packed_snapshot(cold, "dependencies", source, pack_buckets=1,
        file_chunk_bytes=1024, metadata={"version_dependencies_sha256": "b" * 64})
    assert first.manifest_sha256 != second.manifest_sha256 == third.manifest_sha256
    assert second.manifest["archive"]["new_stored_bytes"] == 0


@pytest.mark.parametrize("size", [0, 1, 63, 1024, 2048, 2049, 81937])
def test_native_cdc_is_streaming_bounded_and_preserves_every_byte(size):
    pytest.importorskip("fastcdc")
    import random
    payload = random.Random(23).randbytes(size)
    chunks = list(_source_blocks(io.BytesIO(payload), 1024, "fastcdc-v1"))
    assert b"".join(chunks) == payload
    assert all(0 < len(chunk) <= 1024 for chunk in chunks)


def test_native_cdc_survives_unaligned_insertion():
    pytest.importorskip("fastcdc")
    import random
    import hashlib
    raw = random.Random(23).randbytes(1024 * 1024)
    edited = raw[:87] + b"new source observation" + raw[87:]
    original = {hashlib.sha256(block).hexdigest() for block in _source_blocks(io.BytesIO(raw), 16384, "fastcdc-v1")}
    blocks = list(_source_blocks(io.BytesIO(edited), 16384, "fastcdc-v1"))
    reused = sum(len(block) for block in blocks if hashlib.sha256(block).hexdigest() in original)
    assert reused > 0.95 * len(raw)


def test_tw_daily_summary_replaced_during_pack(setup, monkeypatch):
    from stockagent.data_sync import packed_snapshots as packed
    repo,cold,entries,args,policy=setup
    source=repo/'data_tw_public'
    Path(entries[1]['source']).rename(source)
    path=source/'shioaji/download_summary.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    a,b=b'{"jobs":11}\n',b'{"jobs":12}\n'
    path.write_bytes(a)
    emit=packed._write_pack
    def replace(*args,**kwargs):
        temp=path.with_suffix('.json.tmp')
        temp.write_bytes(b)
        temp.replace(path)
        return emit(*args,**kwargs)
    monkeypatch.setattr(packed,'_write_pack',replace)
    report=migration.migrate_catalog(repo,args,[{**entries[1],'source':str(source)}])
    assert report['state']=='verified'
    private=migration.private_history_root(cold,policy)
    restore=fetch_packed_snapshot(private,repo/'restored',resolve_latest_packed(private,'private'))
    assert (restore/'shioaji/download_summary.json').read_bytes()==a
    assert path.read_bytes()==b
    pr=json.loads((args.migration_state/'preparations/private.json').read_bytes())
    assert pr['controls']['shioaji/download_summary.json']['sha256']==hashlib.sha256(a).hexdigest()

@pytest.mark.parametrize('upgrade', ['tw_public_working_tables_v28','tw_public_working_tables_v29',None])
def test_tw_daily_summary_fixed_once(tmp_path, monkeypatch, upgrade):
    src=tmp_path/'data_tw_public'
    stage=tmp_path/'owned/controls'
    path=src/'shioaji/download_summary.json'
    path.parent.mkdir(parents=True)
    prior=src/'status.json'
    prior.write_bytes(b'{"v":1}')
    old=migration._freeze_controls(src,stage,[])
    prior.write_bytes(b'{"v":2}')
    path.write_bytes(b'{"n":1}')
    (src/'shioaji/other.json').write_bytes(b'X')
    (src/'shioaji/download_summary.json.tmp').write_bytes(b'X')
    if upgrade is not None:
        stage.with_suffix('.intent.json').write_text(json.dumps(dict(contract=upgrade,source=str(src),excluded=[])))
        monkeypatch.setattr(migration.os,'walk',lambda *a,**kw:pytest.fail("repeated raw walk"))
    picked=migration._freeze_controls(src,stage,[],existing=old,upgrade_from=upgrade)
    assert set(picked)=={'status.json','shioaji/download_summary.json'}
    assert Path(picked['status.json']['path']).read_bytes()==b'{"v":1}'
    path.write_bytes(b'{"n":2}')
    again=migration._freeze_controls(src,stage,[],existing=picked,upgrade_from=migration.TW_PUBLIC_CONTROL_SCOPE)
    assert again==picked and Path(again['shioaji/download_summary.json']['path']).read_bytes()==b'{"n":1}'
    assert json.loads(stage.with_suffix('.intent.json').read_bytes())['contract']=='tw_public_working_tables_v29'

@pytest.mark.parametrize('name,excluded', [('data_tw_minute',[]),('other',[]),('data_tw_public',['shioaji/download_summary.json']),('data_tw_public',['shioaji'])])
def test_tw_daily_summary_limited(tmp_path,name,excluded):
    source=tmp_path/name
    path=source/'shioaji/download_summary.json'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'invalid JSON')
    assert 'shioaji/download_summary.json' not in migration._freeze_controls(source,tmp_path/'capture',excluded)

def test_tw_daily_summary_invalid(tmp_path):
    src=tmp_path/'data_tw_public'
    path=src/'shioaji/download_summary.json'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"n":')
    with pytest.raises(json.JSONDecodeError):
        migration._freeze_controls(src,tmp_path/'capture',[])

def test_tw_daily_summary_old_intent_cannot_cross_source(tmp_path):
    src=tmp_path/'other';src.mkdir()
    stage=tmp_path/'controls'
    stage.with_suffix('.intent.json').write_text(json.dumps(dict(contract='tw_public_working_tables_v28',source=str(src),excluded=[])))
    with pytest.raises(SnapshotError, match='intent changed'):
        migration._freeze_controls(src,stage,[],upgrade_from='tw_public_working_tables_v28')


@pytest.mark.parametrize('case', ['new','old','rollback','spare','late','capacity'])
def test_new_wal_stage_reserves_pinned_page_count_only(tmp_path, monkeypatch, case):
    from stockagent.data_sync import workspace_volume as workspace
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    from contextlib import closing
    source = tmp_path/'data_openBB'
    db = source/'_state/openbb_archive.sqlite3'
    db.parent.mkdir(parents=True)
    mount = tmp_path/'E'
    stage = mount/'migration/dataset-versions/operation/sqlite-snapshots'/('sqlite-'+'a'*32)
    enrollment = tmp_path/'enrolled'
    enrollment.touch()
    monkeypatch.setattr(workspace, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(workspace, 'configuration', lambda: {'mount_point':str(mount)})
    monkeypatch.setattr(migration, '__file__',str(tmp_path/'stockagent/data_sync/dataset_migration.py'))
    monkeypatch.setattr(migration, '_require_capture_headroom', lambda _d,n: legacy.append(n))
    legacy, leases = [], []
    with closing(sqlite3.connect(db)) as c:
        if case!='rollback':
            assert c.execute('pragma journal_mode=wal').fetchone()[0]=='wal'
        c.execute('create table t(id integer primary key, data blob)')
        c.execute('insert into t(data) values(zeroblob(500000))')
        c.commit()
        size = c.execute('pragma page_count').fetchone()[0]*c.execute('pragma page_size').fetchone()[0]
        @contextmanager
        def reserve(amount, *, key):
            assert not (stage/'snapshot.sqlite3').exists()
            assert amount == migration._new_wal_growth(size)
            leases.append((amount,key))
            if case=='capacity':
                raise CapacityDeferred('source_workspace_backing_headroom_exhausted')
            if case=='late':
                (stage/'snapshot.sqlite3').write_bytes(b'protected')
            if case=='spare':
                c.execute('insert into t(data) values(zeroblob(1000000))')
                c.commit()
            yield {}
        monkeypatch.setattr(workspace,'reserve_write',reserve)
        if case=='old':
            stage.mkdir(parents=True)
            intent=dict(contract='owned_sqlite_backup_intent_v1',source=str(db),
                        source_relative='_state/openbb_archive.sqlite3',target='snapshot.sqlite3')
            (stage/'backup-intent.json').write_text(json.dumps(intent))
            (stage/'snapshot.sqlite3').touch()
        def run():
            return migration._snapshot_sqlite(db, stage, '_state/openbb_archive.sqlite3')
        if case in ('late','capacity'):
            with pytest.raises(SnapshotError):
                run()
            assert not (stage/'snapshot.json').exists()
            if case=='late':
                assert (stage/'snapshot.sqlite3').read_bytes()==b'protected'
            else:
                assert not (stage/'snapshot.sqlite3').exists()
            return
        proof=run()
        assert bool(legacy)==(case in ('old','rollback'))
        assert len(leases)==int(not legacy)
        assert proof['snapshot_bytes']==size
        with closing(sqlite3.connect(stage/'snapshot.sqlite3')) as frozen:
            assert frozen.execute('select count(*) from t').fetchone()==(1,)
        assert run()==proof
        assert len(leases)==int(not legacy)


def test_wal_native_reject_invalid_page_budget():
    for n in (-1,0,False,None,2**62):
        with pytest.raises(SnapshotError):
            migration._new_wal_growth(n)
    assert 21208571904 < migration._new_wal_growth(21208571904) < 22321725440
