import json
from pathlib import Path
import tarfile
from types import SimpleNamespace

import pytest

from stockagent.data_sync import workspace_volume as volume
from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES, CapacityDeferred, capacity_status
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.fixture(autouse=True)
def isolated_native_probe(monkeypatch):
    # These tests supply their own fixed PowerShell response; an operator's
    # installed helper must not introduce a real Windows call into unit tests.
    monkeypatch.setattr('stockagent.data_sync.workspace_native_probe.read_identity', lambda _c: None)
    monkeypatch.setattr(volume, '_NATIVE_PROBE_RETRY_AT', 0.0)


def test_e_writers_charge_inflight_bytes_to_both_filesystems(tmp_path, monkeypatch):
    floor, growth = 96 * 1024**2, 8 * 1024**2
    config = {'mount_point': str(tmp_path), 'minimum_free_bytes': floor // 2}
    guest, physical = floor + 25 * 1024**2, floor + 12 * 1024**2
    monkeypatch.setattr(volume, 'check', lambda *, c: None)
    monkeypatch.setattr(volume, 'catalog_write_reserve', lambda c: floor)
    monkeypatch.setattr(volume.os, 'statvfs', lambda _: SimpleNamespace(f_bavail=guest, f_frsize=1))
    monkeypatch.setattr(volume, 'native_identity', lambda c: {'registration': True, 'free_bytes': physical})
    controls = tmp_path / volume.CAPACITY_LEASE_DIRECTORY
    with pytest.raises(FileNotFoundError):
        volume.observed_reserved_growth(config)
    assert not controls.exists()
    with volume.reserve_write(growth, key='a'*64, c=config):
        assert volume.observed_reserved_growth(config) == growth + CONTROL_HEADROOM_BYTES
        guest = physical
        with pytest.raises(CapacityDeferred, match='filesystem_headroom_exhausted'):
            with volume.reserve_write(growth, key='b'*64, c=config):
                pytest.fail('writers spent the same ext4 headroom')
        guest = floor + 25 * 1024**2
        with pytest.raises(CapacityDeferred, match='source_workspace_backing_headroom_exhausted') as deferred:
            with volume.reserve_write(growth, key='b'*64, c=config):
                pytest.fail('writers spent the same Windows headroom')
        assert deferred.value.details['requested_growth_bytes'] == growth + CONTROL_HEADROOM_BYTES
        assert capacity_status(controls)['reserved_growth_bytes'] == growth + CONTROL_HEADROOM_BYTES
    with volume.reserve_write(growth, key='b'*64, c=config):
        assert capacity_status(controls)['reserved_growth_bytes'] == growth + CONTROL_HEADROOM_BYTES
    assert capacity_status(controls)['reserved_growth_bytes'] == 0
    assert volume.observed_reserved_growth(config) == 0


def test_permanent_e_write_floor_outlives_migration_request(monkeypatch):
    from stockagent.data_sync import packed_object_placement

    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda: None)
    configured = volume.configuration()
    assert volume.catalog_write_reserve(configured) == 96 * 1024**3
    assert configured['minimum_free_bytes'] == volume.catalog_write_reserve(configured)


def test_migration_e_scratch_scope_uses_only_the_enrolled_turnover_budget(monkeypatch):
    from stockagent.data_sync import local_migration_window, packed_object_placement

    c = volume.configuration()
    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda: None)
    monkeypatch.setattr(local_migration_window, 'active', lambda: True)
    with volume.migration_scratch():
        assert volume.scratch_write_reserve(c) == c['filesystem_reserved_bytes']
        assert volume.catalog_write_reserve(c) == c['minimum_free_bytes']
    assert volume.scratch_write_reserve(c) == c['minimum_free_bytes']
    monkeypatch.setattr(local_migration_window, 'active', lambda: False)
    assert volume.scratch_write_reserve(c, migration=True) == c['minimum_free_bytes']


def test_background_E_writer_keeps_next_batch_available(monkeypatch):
    from scripts import run_private_subset_reuse_queue
    from stockagent.data_sync import packed_object_placement

    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda: None)
    c = volume.configuration()
    growth = 50 * 1024**2
    row = {'state': 'waiting_retry', 'E_capacity_wait': {'minimum_free_bytes': c['minimum_free_bytes'],
           'requested_growth_bytes': growth}}
    monkeypatch.setattr(run_private_subset_reuse_queue, '_current_operation',
                        lambda _: (None, {'datasets': {'finmind-free': row}}))
    assert volume.background_write_reserve(c) == 96 * 1024**3 + growth
    assert volume.catalog_write_reserve(c) == 96 * 1024**3


@pytest.mark.parametrize("failure", [False, True])
def test_only_waiting_leases_share_next_capacity_measurement(monkeypatch, failure):
    from concurrent.futures import ThreadPoolExecutor, Future
    from threading import Event

    started, joined, release = Event(), Event(), Event()
    measurements = []

    class ObservedFuture(Future):
        def result(self, timeout=None):
            joined.set()
            return super().result(timeout)

    def observe(c):
        measurements.append(c['distribution'])
        if len(measurements) == 1:
            started.set()
            assert release.wait(5)
        if failure and len(measurements) == 2:
            raise SnapshotError('changed')
        return {'free_bytes': 100-len(measurements), 'registration': {'version': 2}}

    monkeypatch.setattr(volume, 'Future', ObservedFuture)
    monkeypatch.setattr(volume, '_read_native_identity', observe)
    config = volume.configuration()
    with ThreadPoolExecutor(3) as pool:
        first = pool.submit(volume.native_identity, config)
        assert started.wait(5)
        remaining = [pool.submit(volume.native_identity, config) for _ in range(2)]
        try:
            assert joined.wait(5)
        finally:
            release.set()
        assert first.result()['free_bytes'] == 99
        if failure:
            for reader in remaining:
                with pytest.raises(SnapshotError, match='changed'):
                    reader.result()
        else:
            a, b = [reader.result() for reader in remaining]
            assert a['free_bytes'] == b['free_bytes'] == 98
            a['registration'].clear()
            assert b['registration'] == {'version': 2}
    assert volume.native_identity(config)['free_bytes'] == 97
    assert not volume._pending_reads


def test_interrupted_capacity_turn_cannot_strand_the_following_writer(monkeypatch):
    monkeypatch.setattr(volume.threading, "active_count", lambda: 2)
    def cancelled(_):
        raise InterruptedError
    monkeypatch.setattr(volume.time, "sleep", cancelled)
    with pytest.raises(InterruptedError):
        volume.native_identity(volume.configuration())
    assert not volume._pending_reads and not volume._measurement_turn.locked()
    monkeypatch.setattr(volume.time, "sleep", lambda _: None)
    monkeypatch.setattr(volume, "_read_native_identity", lambda _: {"free_bytes":42})
    assert volume.native_identity(volume.configuration())["free_bytes"]==42


def test_missing_accelerator_retries_legacy_guard_without_reusing_capacity(monkeypatch):
    c = volume.configuration()
    calls = []
    def unavailable(_c):
        calls.append('fast')
        raise SnapshotError('missing program')
    def legacy(*_a, **_kw):
        calls.append('legacy')
        return {'volume_id': c['volume_id'], 'filesystem': 'NTFS',
                'registration': {'base_path': c['install_location'], 'version': 2},
                'free_bytes': 1000-len(calls)}
    monkeypatch.setattr('stockagent.data_sync.workspace_native_probe.read_identity', unavailable)
    monkeypatch.setattr(volume, 'native', legacy)
    assert volume.native_identity(c)['free_bytes'] == 998
    assert volume.native_identity(c)['free_bytes'] == 997
    assert calls == ['fast', 'legacy', 'legacy']
    monkeypatch.setattr(volume, 'native', lambda *_a, **_kw: {'volume_id': 'wrong', 'filesystem': 'NTFS'})
    with pytest.raises(SnapshotError, match='pinned NVMe identity'):
        volume.native_identity(c)


def test_workspace_mount_enqueues_original_lifecycle_without_forcing_restart():
    repo = Path(__file__).resolve().parents[1]
    unit = (repo/'deploy/systemd/stockagent-e-workspace-mount.service.in').read_text()
    lifecycle = (repo/'deploy/systemd/stockagent-storage-lifecycle.service.in').read_text()
    assert 'Wants=stockagent-storage-lifecycle.service' in unit
    assert 'Before=stockagent-storage-lifecycle.service stockagent-backup-transport-mount.service' in unit
    assert 'Upholds=' not in unit and 'OnSuccess=' not in unit
    assert 'Requires=stockagent-d-cold-mount.service stockagent-backup-transport-mount.service' in lifecycle
    assert 'Restart=on-failure' in lifecycle


@pytest.mark.parametrize('initial,expected_calls', [
    ('rw,relatime,discard', 1),
    ('rw,relatime', 0),
])
def test_workspace_mount_disables_online_discard_once(monkeypatch, initial, expected_calls):
    from scripts import manage_workspace_volume as manager
    from types import SimpleNamespace
    state = {'options': initial, 'mounts': []}

    def run(args, **kwargs):
        if args[0] == 'findmnt':
            assert args[-2:] == ['--mountpoint', '/enrolled-e']
            return SimpleNamespace(stdout=state['options'] + '\n')
        assert args == ['mount', '-o', 'remount,nodiscard', '/enrolled-e']
        state['mounts'].append(args)
        state['options'] = 'rw,relatime'
        return SimpleNamespace(stdout='')

    monkeypatch.setattr(manager.subprocess, 'run', run)
    manager.disable_workspace_online_discard(Path('/enrolled-e'))
    assert len(state['mounts']) == expected_calls


@pytest.mark.parametrize('observed', ['', 'rw,discard\nrw', 'rw,discard'])
def test_workspace_discard_policy_rejects_unknown_or_unchanged_mount(monkeypatch, observed):
    from scripts import manage_workspace_volume as manager
    from types import SimpleNamespace
    monkeypatch.setattr(manager.subprocess, 'run',
                        lambda *args, **kwargs: SimpleNamespace(stdout=observed))
    with pytest.raises(ValueError, match='options|discard'):
        manager.disable_workspace_online_discard(Path('/enrolled-e'))


def test_workspace_mount_checks_e_identity_before_changing_discard(tmp_path, monkeypatch):
    from scripts import manage_workspace_volume as manager
    shared, target = tmp_path/'shared', tmp_path/'target'
    shared.mkdir()
    target.mkdir()
    enrollment = tmp_path/'enrollment.json'
    enrollment.write_text('{}')
    c = {'shared_root': str(shared), 'mount_point': str(target), 'distribution': 'StockAgentData'}
    (shared/volume.MARKER).write_text(json.dumps({'fixed': True}))
    events = []
    monkeypatch.setattr(manager, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(manager, 'native_identity', lambda _: {'registration': True})
    monkeypatch.setattr(manager, 'wsl_command', lambda *args, **kwargs: None)
    monkeypatch.setattr(manager, '_mount_info', lambda path: {'fstype': 'ext4', 'target': str(path)})
    monkeypatch.setattr(manager, 'marker', lambda _: {'fixed': True})
    monkeypatch.setattr(Path, 'is_mount', lambda path: path in (shared, target))
    monkeypatch.setattr(manager, 'check', lambda **kwargs: events.append(
        ('verified', kwargs['c']['mount_point'])) or {'state': 'mounted'})
    monkeypatch.setattr(manager, 'disable_workspace_online_discard',
                        lambda path: events.append(('nodiscard', path)))
    assert manager.mount(c) == {'state': 'mounted'}
    assert events == [('verified', str(shared)), ('verified', str(target)), ('nodiscard', shared)]


def test_unenrolled_shared_mount_never_changes_host_attachment(tmp_path, monkeypatch):
    from scripts import manage_workspace_volume as manager

    shared, target = tmp_path/'shared', tmp_path/'target'
    shared.mkdir()
    enrollment = tmp_path/'enrollment.json'
    enrollment.write_text(json.dumps({'marker': {'fixed': True}, 'filesystem_uuid': 'enrolled-uuid'}))
    (shared/volume.MARKER).write_text(json.dumps({'fixed': True}))
    c = {'shared_root': str(shared), 'mount_point': str(target), 'distribution': 'StockAgentData'}
    monkeypatch.setattr(manager, 'native_identity', lambda _: {'registration': True})
    monkeypatch.setattr(manager, 'wsl_command', lambda *args, **kwargs: None)
    monkeypatch.setattr(manager, 'marker', lambda _: {'fixed': True})
    monkeypatch.setattr(volume, 'marker', lambda _: {'fixed': True})
    monkeypatch.setattr(volume, 'ENROLLMENT', enrollment)
    def info(path):
        assert path == shared
        return {'target': str(shared), 'fstype': 'ext4', 'uuid': 'different-uuid'}
    monkeypatch.setattr(manager, '_mount_info', info)
    monkeypatch.setattr(volume, '_mount_info', info)
    monkeypatch.setattr(manager.subprocess, 'run', lambda *a, **kw: pytest.fail('unexpected host write'))
    with pytest.raises(SnapshotError, match='filesystem UUID differs'):
        manager.mount(c)
    assert not target.exists()


@pytest.mark.parametrize('apply',[False,True])
def test_E_reserve_adjustment_keeps_application_floor_and_verifies_superblock(tmp_path,monkeypatch,apply):
    import os,stat
    from types import SimpleNamespace
    from scripts import manage_workspace_volume as manager
    c={'mount_point':str(tmp_path/'E'),'minimum_free_bytes':64*1024**3,
       'filesystem_reserved_bytes':16*1024**3}
    state={'reserved':40265316,'commands':[],'checks':0}
    def check(**_kwargs):
        state['checks']+=1
        return {'filesystem_uuid':'enrolled-E'}
    monkeypatch.setattr(manager,'check',check)
    monkeypatch.setattr(manager,'_mount_info',lambda path:
        {'source':'/dev/root','fstype':'ext4','uuid':'root'} if str(path)=='/' else
        {'source':'/dev/reserveE[/workspace]','fstype':'ext4','uuid':'enrolled-E'})
    old_stat=os.stat
    monkeypatch.setattr(os,'stat',lambda path,*a,**kw:
        SimpleNamespace(st_mode=stat.S_IFBLK,st_dev=1,st_ino=2,st_rdev=3)
        if str(path)=='/dev/reserveE' else old_stat(path,*a,**kw))
    monkeypatch.setattr(manager,'ENROLLMENT',tmp_path/'enrollment.json')
    def run(args,**_kwargs):
        state['commands'].append(args)
        if args[1]=='-r':
            assert state['checks']==2
            state['reserved']=int(args[2])
        return SimpleNamespace(stdout='Filesystem UUID: enrolled-E\nBlock size: 4096\n'
            f'Block count: 805306368\nReserved block count: {state["reserved"]}\n')
    monkeypatch.setattr(manager.subprocess,'run',run)
    result=manager.configure_filesystem_reserve(c,apply=apply)
    assert result['application_minimum_free_bytes']==64*1024**3
    assert not result['payload_reclamation_claimed'] and result['data_files_removed']==0
    assert result['target_reserved_blocks']==4194304 and result['trim_issued'] is False
    if apply:
        assert result['released_reserved_bytes']==(40265316-4194304)*4096
        assert json.loads((tmp_path/'filesystem-reserve.json').read_text())==result
    else:
        assert all(command[1]=='-l' for command in state['commands'])
        assert not (tmp_path/'filesystem-reserve.json').exists()


@pytest.mark.parametrize('root_volume',[True,False])
def test_E_reserve_refuses_root_or_unenrolled_volume_before_any_command(tmp_path,monkeypatch,root_volume):
    from scripts import manage_workspace_volume as manager
    c={'mount_point':str(tmp_path/'E'),'minimum_free_bytes':64*1024**3,
       'filesystem_reserved_bytes':16*1024**3}
    monkeypatch.setattr(manager,'check',lambda **_kwargs:{'filesystem_uuid':'enrolled-E'})
    monkeypatch.setattr(manager,'_mount_info',lambda path:
        {'source':'/dev/root','fstype':'ext4','uuid':'enrolled-E'} if str(path)=='/' else
        {'source':'/dev/other','fstype':'ext4','uuid':'enrolled-E' if root_volume else 'wrong'})
    monkeypatch.setattr(manager.subprocess,'run',lambda *_a,**_kw:pytest.fail('must reject before tune2fs'))
    with pytest.raises(ValueError,match='distinct enrolled E'):
        manager.configure_filesystem_reserve(c,apply=True)


@pytest.mark.parametrize('reserve',[0,True,1024**3,33*1024**3,16*1024**3+1])
def test_workspace_config_rejects_invalid_filesystem_reserve(tmp_path,reserve):
    c=volume.configuration();c['filesystem_reserved_bytes']=reserve
    path=tmp_path/'configuration.json';path.write_text(json.dumps(c))
    with pytest.raises(SnapshotError,match='configuration'):volume.configuration(path)


def test_work_volume_does_not_relocate_cold_authority(tmp_path):
    c = volume.configuration()
    assert c["physical_volume"] == "E:"
    assert c["cold_physical_volume"] == "D:"
    c["cold_root"] = "/mnt/e/cold"
    invalid = tmp_path / "config.json"
    invalid.write_text(json.dumps(c))
    with pytest.raises(SnapshotError, match="configuration"):
        volume.configuration(invalid)


def test_different_or_unregistered_workspace_is_not_admitted(tmp_path, monkeypatch):
    c = volume.configuration()
    target, shared = tmp_path / "target", tmp_path / "shared"
    target.mkdir()
    shared.mkdir()
    c.update(mount_point=str(target), shared_root=str(shared))
    monkeypatch.setattr(volume, "_mount_info", lambda p: {"target": str(target), "fstype": "ext4", "uuid": "one"})
    with pytest.raises(SnapshotError, match="enrolled shared"):
        volume.check(c=c)
    shared.rmdir()
    c["shared_root"] = str(target)
    (target / volume.MARKER).write_text(json.dumps(volume.marker(c)))
    enrollment = tmp_path / "enrollment.json"
    monkeypatch.setattr(volume, "ENROLLMENT", enrollment)
    with pytest.raises(SnapshotError, match="no fixed local enrollment"):
        volume.check(c=c)
    enrollment.write_text(json.dumps({"marker": volume.marker(c), "filesystem_uuid": "other"}))
    with pytest.raises(SnapshotError, match="UUID differs"):
        volume.check(c=c)
    enrollment.write_text(json.dumps({"marker": volume.marker(c), "filesystem_uuid": "one"}))
    assert volume.check(c=c)["state"] == "mounted"


def test_sealed_drain_counts_only_measured_protected_ext4_space_and_preserves_host_floor(monkeypatch):
    gib = 1024**3
    config = {"mount_point": "/workspace", "minimum_free_bytes": 64*gib,
              "filesystem_reserved_bytes": 16*gib}
    host = {"physical_free_bytes": 200*gib}
    disk = SimpleNamespace(f_bavail=63*1024, f_bfree=79*1024, f_frsize=1024**2)
    monkeypatch.setattr(volume, "check", lambda **_: dict(host))
    monkeypatch.setattr(volume.os, "statvfs", lambda _: disk)
    with pytest.raises(SnapshotError, match="headroom"):
        volume.admit(gib, c=config)
    assert volume.admit(gib, c=config, sealed_drain=True)["filesystem_available_bytes"] == 63*gib

    host["physical_free_bytes"] = 64*gib
    with pytest.raises(SnapshotError, match="headroom"):
        volume.admit(gib, c=config, sealed_drain=True)
    host["physical_free_bytes"] = 200*gib
    disk.f_bfree = disk.f_bavail + 1024
    with pytest.raises(SnapshotError, match="headroom"):
        volume.admit(gib, c=config, sealed_drain=True)


def test_ordinary_E_growth_uses_migration_floor_but_allows_funded_sealed_returns(monkeypatch):
    gib = 1024**3
    config = {'mount_point':'/srv/stockagent-workspace','minimum_free_bytes':64*gib}
    disk = SimpleNamespace(f_bavail=94, f_bfree=100, f_frsize=gib)
    monkeypatch.setattr(volume, 'check', lambda **kw: {'physical_free_bytes':98*gib})
    monkeypatch.setattr(volume.os, 'statvfs', lambda path: disk)
    monkeypatch.setattr(volume, 'catalog_write_reserve', lambda cfg: 96*gib)
    with pytest.raises(volume.WorkspaceHeadroom) as error:
        volume.admit(gib, c=config)
    assert error.value.guest_minimum_free_bytes == 96*gib
    assert volume.admit(gib, c=config, sealed_drain=True)['filesystem_available_bytes'] == 94*gib
    disk.f_bavail = 97
    assert volume.admit(gib, c=config)['filesystem_available_bytes'] == 97*gib
    with pytest.raises(volume.WorkspaceHeadroom):
        volume.admit(3*gib, c=config)


def test_native_e_identity_requires_original_disk_and_location(monkeypatch):
    c = volume.configuration()
    info = {"volume_id": "\\\\?\\Volume{" + c["volume_id"] + "}\\",
            "disk_unique_id": c["disk_unique_id"], "filesystem": "NTFS", "free_bytes": 10**12,
            "registration": {"base_path": "\\\\?\\" + c["install_location"], "version": 2}}
    monkeypatch.setattr(volume, "native", lambda *a, **k: info)
    assert volume.native_identity(c)["registration"]["version"] == 2
    info["registration"]["base_path"] = "C:\\wrong"
    with pytest.raises(SnapshotError, match="fixed E location"):
        volume.native_identity(c)
    info["registration"] = None
    info["disk_unique_id"] = "another disk"
    with pytest.raises(SnapshotError, match="NVMe identity"):
        volume.native_identity(c)


def test_finlab_futures_workspace_must_be_the_enrolled_mounted_alias(tmp_path, monkeypatch):
    c = volume.configuration()
    c['mount_point'] = str(tmp_path / 'e')
    source = Path(c['mount_point']) / volume.FINLAB_FUTURES_ROLE
    target = tmp_path / 'objects/futures-workspace-v1'
    source.mkdir(parents=True)
    target.mkdir(parents=True)
    monkeypatch.setattr(volume, 'FINLAB_FUTURES_ALIAS', target)
    monkeypatch.setattr(volume, 'check', lambda **kwargs: {'state': 'mounted'})
    identity = {'contract': volume.FINLAB_FUTURES_CONTRACT, 'volume_id': c['volume_id'],
                'source': str(source), 'target': str(target)}
    (source / volume.FINLAB_FUTURES_MARKER).write_text(json.dumps(identity))
    with pytest.raises(SnapshotError, match='absent or redirected'):
        volume.check_finlab_futures(c=c)
    original_mount, original_samefile = Path.is_mount, Path.samefile
    # Same-filesystem binds are real mounts even though Path.is_mount is false.
    monkeypatch.setattr(Path, 'is_mount', lambda p: False if p == target else original_mount(p))
    monkeypatch.setattr(volume, '_mount_info', lambda p: {'target': str(target)})
    monkeypatch.setattr(Path, 'samefile', lambda p, other: True if (p, other) == (target, source)
                        else original_samefile(p, other))
    assert volume.check_finlab_futures(c=c)['target'] == str(target)
    identity['volume_id'] = 'different-volume'
    (source / volume.FINLAB_FUTURES_MARKER).write_text(json.dumps(identity))
    with pytest.raises(SnapshotError, match='identity differs'):
        volume.check_finlab_futures(c=c)


def test_finlab_futures_mount_never_hides_existing_objects(tmp_path, monkeypatch):
    from scripts import manage_workspace_volume as manager
    c = volume.configuration()
    c['mount_point'] = str(tmp_path / 'e')
    source_parent = Path(c['mount_point']) / 'downloads'
    target = tmp_path / 'intraday/objects/futures-workspace-v1'
    source_parent.mkdir(parents=True)
    target.mkdir(parents=True)
    (target / 'existing.parquet').write_bytes(b'preserve')
    monkeypatch.setattr(manager, 'FINLAB_FUTURES_ALIAS', target)
    monkeypatch.setattr(manager, 'admit', lambda **kwargs: {'state': 'mounted'})
    monkeypatch.setattr(manager.subprocess, 'run', lambda *a, **k: pytest.fail('must not mount'))
    with pytest.raises(ValueError, match='refuse to hide'):
        manager.mount_finlab_futures(c)
    assert (target / 'existing.parquet').read_bytes() == b'preserve'


def test_finlab_futures_mount_requires_registered_workspace_identity(tmp_path, monkeypatch):
    from scripts import manage_workspace_volume as manager
    c = volume.configuration()
    c['mount_point'] = str(tmp_path / 'e')
    source = Path(c['mount_point']) / manager.FINLAB_FUTURES_ROLE
    target = tmp_path / 'intraday/objects/futures-workspace-v1'
    source.mkdir(parents=True)
    target.parent.mkdir(parents=True)
    monkeypatch.setattr(manager, 'FINLAB_FUTURES_ALIAS', target)
    monkeypatch.setattr(manager, 'admit', lambda **kwargs: {'state': 'mounted'})
    monkeypatch.setattr(manager.subprocess, 'run', lambda *a, **k: pytest.fail('must not mount'))
    with pytest.raises(ValueError, match='unrecognized'):
        manager.mount_finlab_futures(c)
    assert not target.exists()


def test_data_rootfs_contains_no_application_services_or_credentials(tmp_path):
    from scripts.manage_workspace_volume import rootfs
    archive = tmp_path / "data.tar"
    binaries = rootfs(volume.configuration(), archive)
    assert "/bin/bash" in binaries
    with tarfile.open(archive) as stream:
        names = stream.getnames()
        assert all(not name.startswith(("root/", "var/", "home/")) for name in names)
        assert "bin/sh" in names
        assert "workspace/" + volume.MARKER in names
        assert b"systemd=false" in stream.extractfile("etc/wsl.conf").read()
        assert not any(".ssh" in name or ".env" in name or "systemd/system" in name for name in names)


def test_monitor_work_volume_is_nested_and_never_added_to_host_capacity():
    from stockagent.data_sync import storage_monitor as monitor
    observed=monitor.utc()
    cap={'state':'measured','observed_at_utc':observed,'source':'statvfs',
         'total_bytes':1000,'used_bytes':100,'free_bytes':900,'available_bytes':850,'reserved_free_bytes':50}
    raw={'contract':monitor.CONTRACT,'volumes':[
        {'id':'penguin-e','capacity':cap},
        {'id':'penguin-workspace','capacity':cap,'contained_in':'penguin-e'}]}
    result=monitor.public_status(raw)
    row=next(v for n in result['nodes'] for v in n['volumes'] if v['id']=='penguin-workspace')
    assert row['contained_in']=='penguin-e'
    assert result['aggregate_capacity_bytes'] is None


def test_relocation_monitor_keeps_inventory_unknown_and_does_not_publish_private_paths(tmp_path):
    from stockagent.data_sync import storage_progress as progress
    import time
    now=time.time()
    (tmp_path/'intent.json').write_text(json.dumps({'started_at_epoch':now,'source':'/private','files':4,'logical_bytes':100}))
    (tmp_path/'progress.json').write_text(json.dumps({'state':'inventory','entries':8,'observed_at_epoch':now}))
    row,=progress.workspace_transport_tasks(tmp_path)
    assert row['total_items'] is None
    assert progress.estimate(row,{},now=now)[0]['completion_at_utc'] is None
    value=progress.public_status({'contract':progress.CONTRACT,'observed_at_utc':progress.iso(now),'tasks':[row]},now=now)
    assert value['tasks'][0]['kind']=='workspace_transport'
    assert '/private' not in json.dumps(value)


def test_relocation_failure_stays_visible_until_real_progress_resumes(tmp_path):
    from stockagent.data_sync import storage_progress as progress
    (tmp_path/'intent.json').write_text(json.dumps({'started_at_epoch':100,'files':4,'logical_bytes':100}))
    snapshot={'state':'copying_and_independent_sha_readback','bytes_completed':20,
              'observed_at_epoch':110}
    (tmp_path/'progress.json').write_text(json.dumps(snapshot))
    (tmp_path/'attempt.json').write_text(json.dumps({'state':'relocation_failed',
        'observed_at_epoch':120,'reason_code':'retirement_validation','private_error':'/secret'}))
    row,=progress.workspace_transport_tasks(tmp_path)
    assert row['state']=='blocked' and row['observed_at_utc']==progress.iso(120)
    assert row['completed_bytes']==20
    assert '/secret' not in json.dumps(row)
    snapshot['observed_at_epoch']=130
    (tmp_path/'progress.json').write_text(json.dumps(snapshot))
    row,=progress.workspace_transport_tasks(tmp_path)
    assert row['state']=='running' and row['reason'] is None


def test_cold_demand_roots_separate_public_private_and_fail_on_redirect(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_object_placement as placement, workspace_volume as workspace
    from stockagent.data_sync.desync_snapshots import SnapshotError
    cold, root = tmp_path/'cold', tmp_path/'E'
    root.mkdir()
    (root/'restore').mkdir(mode=0o700)
    monkeypatch.setattr(placement, 'AUTHORITY', cold)
    monkeypatch.setattr(placement, 'load_policy', lambda: {'cold_residency':'D'})
    monkeypatch.setattr(workspace, 'path', lambda kind, **kw: root/kind)
    public = workspace.demand_archive_root(cold, create=True)
    private = workspace.demand_archive_root(cold/'.local-state/private-history', create=True)
    assert public == root/'restore/packed-releases/public' and private == public.with_name('private')
    assert private.stat().st_mode & 0o077 == 0
    assert workspace.demand_archive_root(tmp_path/'other') is None
    private.rmdir(); private.symlink_to(public, target_is_directory=True)
    with pytest.raises(SnapshotError,match='redirected'):
        workspace.demand_archive_root(cold/'.local-state/private-history',create=True)
