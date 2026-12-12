"""Probe startup must not retain collector locks or block other endpoints."""
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from stockagent.data_sync import windows_startup_probe as probe


@pytest.fixture
def endpoint(tmp_path, monkeypatch):
    monkeypatch.setattr(probe.tempfile, 'gettempdir', lambda: str(tmp_path))
    path = tmp_path / '1_interop'
    path.touch()
    return {**os.environ, 'WSL_INTEROP': str(path)}


def run(command, env, timeout=10):
    return probe.run([sys.executable, '-c', command], input=b'[]\n', env=env,
                     capture_output=True, timeout=timeout)


def test_capsule_keeps_exact_marker_exit_code_and_empty_input(endpoint):
    result = run("import sys; assert sys.stdin.buffer.read()==b'[]\\n'; sys.stdout.buffer.write(b'exact-marker'); sys.exit(7)", endpoint)
    assert result.returncode == 7 and result.stdout == b'exact-marker'


def test_stalled_capsule_has_parent_deadline_and_no_unbounded_wait(endpoint, monkeypatch):
    original = probe.CAPSULE_CODE
    monkeypatch.setattr(probe, 'CAPSULE_CODE', 'import time; time.sleep(30)')
    monkeypatch.setattr(probe, 'STARTUP_GRACE_SECONDS', .1)
    before = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        run('pass', endpoint, timeout=.1)
    assert time.monotonic()-before < 10
    # A healthy endpoint remains usable; the capsule did not keep any parent
    # collector fd. Its short-lived reaper retains the Popen object until exit.
    other = Path(endpoint['WSL_INTEROP']).with_name('2_interop'); other.touch()
    monkeypatch.setattr(probe, 'CAPSULE_CODE', original)
    assert run("print('healthy')", {**endpoint, 'WSL_INTEROP': str(other)}).stdout == b'healthy\n'


def test_same_endpoint_lease_blocks_duplicate_probe_before_process_launch(endpoint, monkeypatch):
    with probe._endpoint_lease(endpoint['WSL_INTEROP']):
        monkeypatch.setattr(probe.subprocess, 'Popen', lambda *a, **kw: pytest.fail('duplicate native probe'))
        with pytest.raises(BlockingIOError):
            run('pass', endpoint)


def test_timed_out_uncancelled_capsule_retains_only_its_endpoint_lease(endpoint, monkeypatch):
    import signal
    original_code, original_launch = probe.CAPSULE_CODE, probe.subprocess.Popen
    created = []
    def launch(*args, **kwargs):
        process = original_launch(*args, **kwargs)
        created.append(process)
        # Model a kernel startup that cannot acknowledge cancellation yet.
        process.kill = lambda: None
        return process
    monkeypatch.setattr(probe.subprocess, 'Popen', launch)
    monkeypatch.setattr(probe, 'CAPSULE_CODE', 'import time; time.sleep(30)')
    monkeypatch.setattr(probe, 'STARTUP_GRACE_SECONDS', .1)
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            run('pass', endpoint, timeout=.1)
        with pytest.raises(BlockingIOError):
            run('pass', endpoint)
        assert len(created) == 1
        other = Path(endpoint['WSL_INTEROP']).with_name('2_interop'); other.touch()
        monkeypatch.setattr(probe, 'CAPSULE_CODE', original_code)
        assert run("print('healthy')", {**endpoint, 'WSL_INTEROP': str(other)}).stdout == b'healthy\n'
    finally:
        for process in created:
            if process.poll() is None:
                os.kill(process.pid, signal.SIGTERM)
            process.wait(timeout=5)


def test_probe_capsule_never_inherits_parent_file_locks(endpoint, tmp_path, monkeypatch):
    import fcntl
    with (tmp_path/'collector.lock').open('w+b') as source:
        fcntl.flock(source, fcntl.LOCK_EX)
        os.set_inheritable(source.fileno(), True)
        prefix = f"import os; assert not os.path.exists('/proc/self/fd/{source.fileno()}')\n"
        monkeypatch.setattr(probe, 'CAPSULE_CODE', prefix + probe.CAPSULE_CODE)
        result = run('pass', endpoint)
        assert result.returncode == 0


def test_symlinked_admission_directory_is_rejected(endpoint, monkeypatch, tmp_path):
    directory = tmp_path / f'stockagent-interop-probes-{os.geteuid()}'
    other = tmp_path/'foreign'; other.mkdir(); directory.symlink_to(other)
    monkeypatch.setattr(probe.subprocess, 'Popen', lambda *a, **kw: pytest.fail('redirected admission'))
    with pytest.raises(OSError, match='directory differs'):
        run('pass', endpoint)
