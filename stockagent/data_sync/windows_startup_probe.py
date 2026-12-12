"""Bound a read-only Windows handshake even when PE exec blocks in the kernel.

Only a short-lived Linux capsule inherits the admission lease. It never owns
provider/database locks or sends file-operation metadata. A wedged capsule
keeps that endpoint leased until the kernel actually releases it; other owned
WSL endpoints may be checked without spawning another copy of the same probe.
"""
from __future__ import annotations

from contextlib import contextmanager
import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace

STARTUP_GRACE_SECONDS = 2
CAPSULE_CODE = r'''
import base64,json,subprocess,sys
r=json.loads(sys.stdin.buffer.read())
try:
    p=subprocess.run(r['argv'],input=base64.b64decode(r['input']),capture_output=True,timeout=r['timeout'])
    value={'state':'done','returncode':p.returncode,'stdout':base64.b64encode(p.stdout[:65536]).decode()}
except subprocess.TimeoutExpired as error:
    value={'state':'timeout','stdout':base64.b64encode((error.output or b'')[:65536]).decode()}
except OSError:
    value={'state':'unavailable'}
sys.stdout.write(json.dumps(value))
'''


@contextmanager
def _endpoint_lease(endpoint):
    directory = Path(tempfile.gettempdir()) / f'stockagent-interop-probes-{os.geteuid()}'
    directory.mkdir(mode=0o700, exist_ok=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise OSError('native startup admission directory differs')
    socket = Path(endpoint).stat()
    key = hashlib.sha256(f'{endpoint}:{socket.st_dev}:{socket.st_ino}'.encode()).hexdigest()
    fd = os.open(directory / key, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise OSError('native startup admission lease differs')
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


def _reap(process):
    process.wait()


def run(argv, *, input, env, capture_output, timeout):
    """Match the existing marker-probe interface, never a real byte operation."""
    if capture_output is not True or not 0 < timeout <= 60 or input != b'[]\n':
        raise ValueError('only bounded empty native startup admission is supported')
    request = json.dumps({'argv': list(argv), 'input': base64.b64encode(input).decode(),
                          'timeout': timeout}).encode()
    with _endpoint_lease(env['WSL_INTEROP']) as fd:
        # close_fds plus this single lease prevents an unkillable PE startup
        # from retaining its parent's collector, SQLite or source-file locks.
        process = subprocess.Popen([sys.executable, '-c', CAPSULE_CODE],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=env, close_fds=True, pass_fds=(fd,))
        try:
            stdout, _ = process.communicate(request, timeout=timeout + STARTUP_GRACE_SECONDS)
        except BaseException:
            # communicate()/wait() after kill can itself wait indefinitely on
            # an uninterruptible PE exec. The read-only capsule alone may wait;
            # its inherited lease fences further probes of that endpoint.
            try:
                process.kill()
            except ProcessLookupError:
                pass
            for stream in (process.stdin, process.stdout, process.stderr):
                if stream is not None:
                    stream.close()
            threading.Thread(target=_reap, args=(process,), daemon=True,
                             name='native-startup-probe-reaper').start()
            raise
        if process.returncode or len(stdout) > 128 * 1024:
            raise OSError('native startup admission capsule failed')
        try:
            value = json.loads(stdout)
            body = base64.b64decode(value.get('stdout', ''), validate=True)
            if value.get('state') == 'timeout':
                raise subprocess.TimeoutExpired(argv, timeout, output=body or None)
            if value.get('state') != 'done' or type(value.get('returncode')) is not int:
                raise OSError('native startup admission unavailable')
            return SimpleNamespace(returncode=value['returncode'], stdout=body)
        except (ValueError, TypeError, KeyError) as error:
            raise OSError('native startup admission response differs') from error
