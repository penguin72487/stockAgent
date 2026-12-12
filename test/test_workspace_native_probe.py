import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from stockagent.data_sync import workspace_native_probe as probe
from stockagent.data_sync.desync_snapshots import SnapshotError


def enrolled(tmp_path):
    source = hashlib.sha256(probe.SOURCE.read_bytes()).hexdigest()
    folder = tmp_path / 'workspace-identity-probe' / source
    folder.mkdir(parents=True)
    executable = folder / ('probe-' + 'a' * 32 + '.exe')
    executable.write_bytes(b'MZ' + b'code' * 1024)
    descriptor = tmp_path / 'descriptor.json'
    descriptor.write_text(json.dumps({'contract': probe.CONTRACT, 'source_sha256': source,
        'executable': str(executable), 'executable_sha256': hashlib.sha256(executable.read_bytes()).hexdigest()}))
    descriptor.chmod(0o600)
    return descriptor, executable


def test_absent_probe_keeps_original_native_query(tmp_path):
    assert probe.read_identity({}, descriptor=tmp_path / 'absent') is None


def test_probe_verifies_exact_program_and_calls_fresh_identity_each_time(tmp_path, monkeypatch):
    descriptor, executable = enrolled(tmp_path)
    calls = []
    def run(args, **kwargs):
        assert args == [str(executable)]
        assert json.loads(kwargs['input']) == {'distribution': 'workspace'}
        calls.append(1)
        return SimpleNamespace(returncode=0, stdout=json.dumps({'free_bytes': 100-len(calls)}).encode())
    monkeypatch.setattr(probe.subprocess, 'run', run)
    monkeypatch.setattr('stockagent.data_sync.windows_cold_io._windows_process_environment', lambda: {})
    assert probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor)['free_bytes'] == 99
    assert probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor)['free_bytes'] == 98
    assert len(calls) == 2


@pytest.mark.parametrize('corruption', ['program', 'source', 'mode', 'symlink'])
def test_probe_rejects_changed_or_redirected_identity_before_execution(tmp_path, monkeypatch, corruption):
    descriptor, executable = enrolled(tmp_path)
    monkeypatch.setattr(probe.subprocess, 'run', lambda *_a, **_k: pytest.fail('executed unverified helper'))
    if corruption == 'program':
        executable.write_bytes(b'MZ' + b'evil' * 1024)
    elif corruption == 'source':
        value = json.loads(descriptor.read_text()); value['source_sha256'] = '0' * 64
        descriptor.write_text(json.dumps(value))
    elif corruption == 'mode':
        descriptor.chmod(0o644)
    else:
        original = executable.with_suffix('.original')
        executable.rename(original)
        executable.symlink_to(original)
    with pytest.raises(SnapshotError):
        probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor)


def test_program_change_during_execution_never_returns_capacity(tmp_path, monkeypatch):
    descriptor, executable = enrolled(tmp_path)
    def run(*args, **kwargs):
        executable.write_bytes(b'MZ' + b'other' * 1024)
        return SimpleNamespace(returncode=0, stdout=b'{"free_bytes":999999}')
    monkeypatch.setattr(probe.subprocess, 'run', run)
    monkeypatch.setattr('stockagent.data_sync.windows_cold_io._windows_process_environment', lambda: {})
    with pytest.raises(SnapshotError, match='changed during'):
        probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor)


def test_readonly_probe_recovers_a_known_startup_failure_on_another_bridge(tmp_path, monkeypatch):
    descriptor, _ = enrolled(tmp_path)
    probes = []
    def bridge(*, retry_after=None):
        probes.append(retry_after)
        return {'WSL_INTEROP': 'second' if retry_after else 'first'}
    def run(*_args, **kwargs):
        if kwargs['env']['WSL_INTEROP'] == 'first':
            return SimpleNamespace(returncode=1, stderr=b'WSL UtilAcceptVsock failed 110', stdout=b'')
        return SimpleNamespace(returncode=0, stderr=b'', stdout=b'{"free_bytes":21}')
    monkeypatch.setattr(probe.subprocess, 'run', run)
    monkeypatch.setattr('stockagent.data_sync.windows_cold_io._windows_process_environment', bridge)
    assert probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor) == {'free_bytes': 21}
    assert probes == [None, 'first']


@pytest.mark.parametrize('recover', [True, False])
def test_timeout_retries_only_one_readonly_probe_with_fresh_handshake(tmp_path, monkeypatch, recover):
    from stockagent.data_sync import windows_cold_io
    descriptor, _ = enrolled(tmp_path)
    calls = []
    monkeypatch.setattr(probe, '_SUCCESSFUL_BRIDGE', None)
    monkeypatch.setattr(windows_cold_io, '_windows_process_environment',
                        lambda **kw:{'WSL_INTEROP':'second' if kw.get('retry_after')=='first' else 'first'})
    def run(args, **kw):
        calls.append(kw['env']['WSL_INTEROP'])
        if len(calls)==1 or not recover:
            raise probe.subprocess.TimeoutExpired(args,12)
        return SimpleNamespace(returncode=0,stdout=b'{"free_bytes": 17}')
    monkeypatch.setattr(probe.subprocess,'run',run)
    if recover:
        assert probe.read_identity({'distribution':'workspace'},descriptor=descriptor)=={'free_bytes':17}
    else:
        with pytest.raises(probe.subprocess.TimeoutExpired):
            probe.read_identity({'distribution':'workspace'},descriptor=descriptor)
    assert calls == ['first','second']


def test_recent_successful_capacity_transport_is_reused_but_capacity_and_identity_stay_fresh(tmp_path, monkeypatch):
    from stockagent.data_sync import windows_cold_io
    descriptor, executable = enrolled(tmp_path)
    monkeypatch.setattr(probe, '_SUCCESSFUL_BRIDGE', None)
    generation = [8]
    handshakes = []
    measured = []

    def handshake(*, retry_after=None):
        handshakes.append(retry_after)
        return {'WSL_INTEROP': 'qualified'}

    def run(args, **options):
        assert args == [str(executable)] and options['env']['WSL_INTEROP'] == 'qualified'
        measured.append(100 - len(measured))
        return SimpleNamespace(returncode=0, stdout=json.dumps({'free_bytes': measured[-1]}).encode())

    monkeypatch.setattr(windows_cold_io, '_windows_process_environment', handshake)
    monkeypatch.setattr(windows_cold_io, '_interop_socket',
                        lambda path: (path, 1, generation[0]) if path == 'qualified' else None)
    monkeypatch.setattr(probe.subprocess, 'run', run)
    assert probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor) == {'free_bytes': 100}
    assert probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor) == {'free_bytes': 99}
    assert handshakes == [None]
    generation[0] += 1
    assert probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor) == {'free_bytes': 98}
    assert handshakes == [None, None]


def test_capacity_session_reuses_transport_and_rejects_a_replayed_frame(tmp_path, monkeypatch):
    import subprocess
    import sys
    from stockagent.data_sync import windows_cold_io, workspace_identity_session as session

    executable = tmp_path / 'verified.exe'
    script = """
import json, sys
assert json.loads(sys.stdin.readline())['executable']
print('stockagent-workspace-session-v1', flush=True)
previous = None
for count, line in enumerate(sys.stdin):
    request = json.loads(line)
    nonce = request['nonce'] if count < 2 else previous
    print(nonce + ' ' + json.dumps({'free_bytes': 100 - count}), flush=True)
    previous = nonce
"""
    popen, starts = subprocess.Popen, []

    def launch(_, **kwargs):
        starts.append(1)
        return popen([sys.executable, '-u', '-c', script], **kwargs)

    monkeypatch.setattr(session.subprocess, 'run', lambda *a, **kw: SimpleNamespace(stdout='C:/verified.exe'))
    monkeypatch.setattr(session.subprocess, 'Popen', launch)
    monkeypatch.setattr(windows_cold_io, '_windows_process_environment', lambda: {'WSL_INTEROP': 'qualified'})
    monkeypatch.setattr(windows_cold_io, '_interop_socket', lambda path: (path, 1, 2))
    owner = session._Session(executable, ('fixed',))
    try:
        assert owner.sample('workspace') == {'free_bytes': 100}
        assert owner.sample('workspace') == {'free_bytes': 99}
        with pytest.raises(SnapshotError, match='response_identity_changed'):
            owner.sample('workspace')
        assert starts == [1]
    finally:
        owner.close()
    assert owner.process.returncode == 0


def test_session_result_is_rejected_when_the_pinned_program_changes(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_identity_session as session

    descriptor, executable = enrolled(tmp_path)

    def sample(*_args):
        executable.write_bytes(b'MZ' + b'changed' * 1024)
        return {'free_bytes': 99}

    monkeypatch.setattr(session, 'sample', sample)
    with pytest.raises(SnapshotError, match='changed during'):
        probe.read_identity({'distribution': 'workspace'}, descriptor=descriptor)
