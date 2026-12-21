"""Reuse one verified Windows transport for a scheduled owner's capacity reads."""
from __future__ import annotations

import atexit
import base64
import json
import os
from pathlib import Path
import selectors
import subprocess
import threading
import time
import uuid

from stockagent.data_sync.desync_snapshots import SnapshotError


_READY = b'stockagent-workspace-session-v1'
_MAX_FRAME = 64 * 1024
_TIMEOUT = 12
_LOCK = threading.Lock()
_enabled = False
_stream_enabled = False
_session = None
_retry_at = 0.0

_SCRIPT = r"""
$ErrorActionPreference='Stop'
$ProgressPreference='SilentlyContinue'
[Console]::OutputEncoding=New-Object System.Text.UTF8Encoding($false)
$exe=([Console]::ReadLine() | ConvertFrom-Json).executable
if (-not (Test-Path -LiteralPath $exe -PathType Leaf)) { exit 5 }
[Console]::WriteLine('stockagent-workspace-session-v1')
while ($null -ne ($line=[Console]::ReadLine())) {
    $r=$line | ConvertFrom-Json
    $body=@{distribution=$r.distribution} | ConvertTo-Json -Compress
    $value=$body | & $exe
    if ($LASTEXITCODE -ne 0 -or $value -isnot [string]) { exit 6 }
    [Console]::WriteLine($r.nonce+' '+$value)
}
"""


class _Session:
    def __init__(self, executable: Path, generation: tuple, *, stream=False):
        from stockagent.data_sync.windows_cold_io import (
            POWERSHELL, _interop_socket, _windows_process_environment,
        )

        self.identity = executable, generation
        self.buffer = bytearray()
        native = subprocess.run(['wslpath', '-w', str(executable)], capture_output=True,
                                text=True, check=True, timeout=5).stdout.rstrip('\r\n')
        environment = _windows_process_environment()
        self.bridge = _interop_socket((environment or {}).get('WSL_INTEROP'))
        if not native or self.bridge is None:
            raise SnapshotError('workspace_capacity_session_unqualified')
        command = ([str(executable), '--session'] if stream else [
            POWERSHELL, '-NoLogo', '-NoProfile', '-NonInteractive', '-EncodedCommand',
            base64.b64encode(_SCRIPT.encode('utf-16le')).decode('ascii')])
        self.process = subprocess.Popen(command, env=environment, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0)
        try:
            self._send({'executable': native})
            if self._receive() != _READY:
                raise SnapshotError('workspace_capacity_session_handshake_changed')
        except BaseException:
            self.close()
            raise

    def _send(self, value):
        frame = json.dumps(value, ensure_ascii=True, separators=(',', ':')).encode('ascii') + b'\n'
        if len(frame) > 8192 or self.process.stdin.write(frame) != len(frame):
            raise SnapshotError('workspace_capacity_session_short_request')

    def _receive(self):
        deadline = time.monotonic() + _TIMEOUT
        with selectors.DefaultSelector() as selector:
            descriptor = self.process.stdout.fileno()
            selector.register(descriptor, selectors.EVENT_READ)
            while b'\n' not in self.buffer:
                if not selector.select(max(0, deadline - time.monotonic())):
                    raise TimeoutError('workspace_capacity_response_deadline')
                block = os.read(descriptor, _MAX_FRAME)
                self.buffer.extend(block)
                if not block or len(self.buffer) > _MAX_FRAME:
                    raise SnapshotError('workspace_capacity_response_missing_or_oversized')
            line, _, self.buffer = self.buffer.partition(b'\n')
        return bytes(line).rstrip(b'\r')

    def sample(self, distribution):
        from stockagent.data_sync.windows_cold_io import _interop_socket
        if self.process.poll() is not None or _interop_socket(self.bridge[0]) != self.bridge:
            raise SnapshotError('workspace_capacity_session_not_current')
        nonce = uuid.uuid4().hex
        self._send({'distribution': distribution, 'nonce': nonce})
        observed_nonce, _, body = self._receive().partition(b' ')
        if observed_nonce != nonce.encode('ascii') or _interop_socket(self.bridge[0]) != self.bridge:
            raise SnapshotError('workspace_capacity_response_identity_changed')
        value = json.loads(body)
        if not isinstance(value, dict):
            raise SnapshotError('workspace_capacity_response_invalid')
        return value

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=2)
        finally:
            self.process.stdout.close()


def enable():
    global _enabled
    _enabled = True


def enable_stream():
    """Only an opted-in owner can use the separately enrolled streaming probe."""
    global _stream_enabled
    enable()
    _stream_enabled = True


def stream_enabled():
    return _enabled and _stream_enabled


def sample(executable, generation, distribution, *, stream=False):
    """Return a new nonce-bound observation, or yield to the original probe."""
    global _session, _retry_at
    if not _enabled or (stream and not _stream_enabled):
        return None
    with _LOCK:
        if time.monotonic() < _retry_at:
            return None
        try:
            if _session is not None and _session.identity != (executable, generation):
                _close()
            if _session is None:
                _session = (_Session(executable, generation, stream=True) if stream
                            else _Session(executable, generation))
            return _session.sample(distribution)
        except (OSError, ValueError, SnapshotError, subprocess.SubprocessError):
            _close()
            _retry_at = time.monotonic() + 5  # Retry transport after the existing fallback.
            return None


def _close():
    global _session
    current, _session = _session, None
    if current is not None:
        try:
            current.close()
        except (OSError, subprocess.SubprocessError):
            pass  # Probe-only child; no device or source mutations to reconcile.


@atexit.register
def close():
    if not _LOCK.acquire(blocking=False):
        return
    try:
        _close()
    finally:
        _LOCK.release()


def disable():
    global _enabled, _stream_enabled
    _stream_enabled = False
    _enabled = False
    close()
