from types import SimpleNamespace

import pytest

from stockagent.data_sync import workspace_volume as volume,windows_cold_io as transport
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.mark.parametrize('outcome', ['success', 'timeout', 'bad_identity'])
def test_one_source_cli_transport_preserves_errors_and_closes_after_each_run(monkeypatch, outcome):
    from downloader.common import run_source_cli
    from stockagent.data_sync import workspace_identity_session

    events = []
    monkeypatch.setattr(workspace_identity_session, 'enable', lambda: events.append('enable'))
    monkeypatch.setattr(workspace_identity_session, 'disable', lambda: events.append('disable'))

    def run():
        events.append('once')
        if outcome == 'timeout':
            raise volume.WorkspaceMountProbeTimeout('identity', 60)
        if outcome == 'bad_identity':
            raise SnapshotError('wrong volume')
        return 0

    if outcome == 'bad_identity':
        with pytest.raises(SnapshotError, match='wrong volume'):
            run_source_cli(run, reuse_workspace_probe=True)
    else:
        assert run_source_cli(run, reuse_workspace_probe=True) == (75 if outcome == 'timeout' else 0)
    assert events == ['enable', 'once', 'disable']
    assert run_source_cli(lambda: 0) == 0
    assert events == ['enable', 'once', 'disable']


def test_readonly_identity_requalifies_bridge_after_known_startup_failures(monkeypatch):
    avoided = []
    def environment(*, retry_after=None):
        avoided.append(retry_after)
        return {'WSL_INTEROP': str(len(avoided))}
    def run(*args, **kwargs):
        if len(avoided) < 3:
            return SimpleNamespace(returncode=1, stdout=b'', stderr=b'WSL ERROR UtilAcceptVsock accept4 failed 110')
        return SimpleNamespace(returncode=0, stdout=b'{"free_bytes":1234}', stderr=b'')
    monkeypatch.setattr(transport, '_windows_process_environment', environment)
    monkeypatch.setattr(volume.subprocess, 'run', run)
    monkeypatch.setattr(volume.time, 'sleep', lambda *_: None)
    assert volume._readonly_native('fixed-readonly-program', request={'distribution':'enrolled'}) == {'free_bytes':1234}
    assert avoided == [None, '1', '2']


def test_exhausted_readonly_bridge_defers_provider_work_and_preserves_source_failures(monkeypatch):
    from downloader.common import run_source_cli
    starts = []
    def environment(**_):
        starts.append(True)
        return {'WSL_INTEROP': 'verified'}
    rejection = SimpleNamespace(returncode=1, stdout=b'', stderr=b'WSL ERROR UtilAcceptVsock accept4 failed 110')
    monkeypatch.setattr(transport, '_windows_process_environment', environment)
    monkeypatch.setattr(volume.subprocess, 'run', lambda *a, **kw: rejection)
    monkeypatch.setattr(volume.time, 'sleep', lambda *_: None)
    assert run_source_cli(lambda: volume._readonly_native('read-only', request={})) == 75
    assert len(starts) == 3
    rejection.stdout = b'partial native response'
    with pytest.raises(SnapshotError):
        run_source_cli(lambda: volume._readonly_native('read-only', request={}))
    assert len(starts) == 4


def test_identity_rejection_is_never_retried(monkeypatch):
    calls=[]
    def native(*a,**k):
        calls.append(True);raise SnapshotError('volume identity differs')
    monkeypatch.setattr(volume,'native',native)
    with pytest.raises(SnapshotError,match='volume identity'):
        volume._readonly_native('fixed-readonly-program',request={})
    assert len(calls)==1


def test_no_verified_bridge_leaves_readonly_check_with_temporary_health_status(monkeypatch):
    from downloader.common import run_source_cli
    def unavailable(**_):
        raise transport.NativeBridgeUnavailable('no verified bridge')
    monkeypatch.setattr(transport, '_windows_process_environment', unavailable)
    monkeypatch.setattr(volume.subprocess, 'run', lambda *a, **kw: pytest.fail('unqualified native launch'))
    assert run_source_cli(lambda: volume._readonly_native('read-only', request={})) == 75


def test_general_native_operation_keeps_single_attempt(monkeypatch):
    calls=[]
    monkeypatch.setattr(transport,'_windows_process_environment',lambda:{})
    def run(*a,**k):
        calls.append(True)
        return SimpleNamespace(returncode=1,stderr=b'WSL ERROR UtilAcceptVsock failed 110',stdout=b'')
    monkeypatch.setattr(volume.subprocess,'run',run)
    with pytest.raises(SnapshotError):
        volume.native('fixed-writer-program',request={})
    assert len(calls)==1


def test_relocation_admission_reads_fresh_capacity_after_known_interop_failure(monkeypatch):
    seen, waits = [], []

    def admit(required):
        seen.append(required)
        if len(seen) < 3:
            raise SnapshotError("native E workspace operation failed: WSL UtilAcceptVsock accept4 failed 110")
        return {"physical_free_bytes": 123}

    monkeypatch.setattr(volume, "admit", admit)
    monkeypatch.setattr(volume.time, "sleep", waits.append)
    assert volume.admit_relocation(42) == {"physical_free_bytes": 123}
    assert seen == [42, 42, 42]
    assert waits == [1, 3]


def test_relocation_does_not_retry_failed_capacity_gate(monkeypatch):
    seen = []

    def admit(required):
        seen.append(required)
        raise SnapshotError("E workspace lacks physical/guest verification headroom")

    monkeypatch.setattr(volume, "admit", admit)
    with pytest.raises(SnapshotError, match="headroom"):
        volume.admit_relocation(42)
    assert seen == [42]
