import fcntl
import hashlib
import os
from pathlib import Path

import pytest

from scripts import reload_storage_monitor_when_idle as reload


@pytest.fixture
def scope(tmp_path):
    code = tmp_path/'storage_progress.py'
    code.write_text('fixed revision')
    lock = tmp_path/'owner.lock'
    lock.touch()
    digest = hashlib.sha256(code.read_bytes()).hexdigest()
    pids = {reload.MONITOR: 101, reload.GATEWAY: 102}
    return code, lock, digest, pids


def test_idle_reload_waits_without_interrupting_existing_census(scope):
    code, lock, digest, pids = scope
    launched = []
    fd = os.open(lock, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        value = reload.attempt(digest, pids, code=code, lock=lock, get_pid=pids.get,
                               launch=launched.append, scan_running=lambda: False)
        assert value['state'] == 'waiting_existing_census' and not launched
    finally:
        os.close(fd)
    value = reload.attempt(digest, pids, code=code, lock=lock, get_pid=pids.get,
                           launch=launched.append, scan_running=lambda: True)
    assert value['state'] == 'waiting_existing_census' and not launched


def test_optional_preemption_targets_only_owned_readonly_du(tmp_path, monkeypatch):
    from scripts import reload_finmind_at_idle as pidfd
    group='/system.slice/'+reload.MONITOR
    proc=tmp_path/'proc';proc.mkdir()
    cgroup=tmp_path/'cgroup';(cgroup/group.lstrip('/')).mkdir(parents=True)
    (cgroup/group.lstrip('/')/'cgroup.procs').write_text('11\n12\n')
    for number,name in ((11,'du'),(12,'ssh')):
        path=proc/str(number);path.mkdir()
        (path/'comm').write_text(name)
        fields=['S','101',*['0']*17,'12345']
        (path/'stat').write_text(f'{number} ({name}) '+ ' '.join(fields))
        (path/'cmdline').write_bytes(b'du\0-x\0-B1\0--null\0--max-depth=3\0--\0/reviewed/root\0')
        (path/'cgroup').write_text('0::'+group+'\n')
        (path/'exe').symlink_to('/usr/bin/'+name)
    def virtual_path(value):
        text=str(value)
        if text.startswith('/proc'):
            return proc/text.removeprefix('/proc').lstrip('/')
        if text.startswith('/sys/fs/cgroup'):
            return cgroup/text.removeprefix('/sys/fs/cgroup').lstrip('/')
        return Path(value)
    monkeypatch.setattr(reload,'Path',virtual_path)
    monkeypatch.setattr(reload,'unit_pid',lambda _:101)
    opened=[];signals=[]
    def open_fd(pid):
        opened.append(pid);return os.open('/dev/null',os.O_RDONLY)
    monkeypatch.setattr(pidfd,'_pidfd_open',open_fd)
    monkeypatch.setattr(pidfd,'_pidfd_signal',lambda fd,sig:signals.append(sig))
    result=reload.preempt_owned_local_census(101)
    assert opened == [11] and signals == [reload.signal.SIGTERM]
    assert result[0]['scope'] == 'owned_optional_readonly_local_du'
    (proc/'11/stat').write_text('11 (du) S 999 '+ ' '.join(['0']*17+['12345']))
    with pytest.raises(ValueError,match='identity differs'):
        reload.preempt_owned_local_census(101)
    assert len(signals)==1


def test_idle_reload_submits_only_original_active_units(scope):
    code, lock, digest, pids = scope
    current = {reload.MONITOR: 201, reload.GATEWAY: 102}
    launched = []
    value = reload.attempt(digest, pids, code=code, lock=lock, get_pid=current.get,
                           launch=launched.append, scan_running=lambda: False, gateway_matches=lambda: True)
    assert value['state'] == 'submitted' and launched == [[reload.GATEWAY]]
    assert value['readiness_confirmed'] is False
    current[reload.GATEWAY] = 0  # Never start a stopped service.
    value = reload.attempt(digest, pids, code=code, lock=lock, get_pid=current.get,
                           launch=launched.append, scan_running=lambda: False)
    assert value['state'] == 'already_restarted' and len(launched) == 1


def test_pinned_projection_mismatch_does_not_restart_stale_code(scope, tmp_path, monkeypatch):
    from stockagent.live import service_code_release
    receipt = tmp_path/'frozen/release.json'
    monkeypatch.setattr(service_code_release, 'configured_release', lambda root, role: receipt)
    for base in (tmp_path, receipt.parent/'source'):
        folder = base/'stockagent/data_sync'
        folder.mkdir(parents=True)
        for name in ('storage_progress.py','storage_migration_health.py'):
            (folder/name).write_text('current')
    assert reload.gateway_projection_matches(tmp_path)
    (tmp_path/'stockagent/data_sync/storage_migration_health.py').write_text('new label')
    code, lock, digest, pids = scope
    launched = []
    value = reload.attempt(digest, pids, code=code, lock=lock, get_pid=pids.get,
                           launch=launched.append, scan_running=lambda: False,
                           gateway_matches=lambda:reload.gateway_projection_matches(tmp_path))
    assert value['state']=='public_source_overlay_required' and not launched


def test_collection_only_reload_leaves_dashboard_gateway_running(scope):
    code, lock, digest, pids = scope
    launched = []
    value = reload.attempt(digest, pids, code=code, lock=lock, get_pid=pids.get,
                           launch=launched.append, scan_running=lambda: False, monitor_only=True)
    assert value['state'] == 'submitted' and launched == [[reload.MONITOR]]
    assert reload.GATEWAY not in value['submitted_units']


def test_idle_reload_rejects_changed_code_and_redirected_lock(scope, tmp_path):
    code, lock, digest, pids = scope
    launched = []
    code.write_text('newer revision')
    assert reload.attempt(digest, pids, code=code, lock=lock, get_pid=pids.get,
                          launch=launched.append, scan_running=lambda: False)['state'] == 'code_changed'
    code.write_text('fixed revision')
    redirected = tmp_path/'redirected'
    redirected.symlink_to(lock)
    with pytest.raises(OSError):
        reload.attempt(digest, pids, code=code, lock=redirected, get_pid=pids.get,
                       launch=launched.append, scan_running=lambda: False)
    assert not launched
