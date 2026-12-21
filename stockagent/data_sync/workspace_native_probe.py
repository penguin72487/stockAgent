"""Explicit, source-pinned native identity probe; no cache of free-space values."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import time
import uuid

from stockagent.data_sync.desync_snapshots import SnapshotError

SOURCE = Path(__file__).with_name('workspace_identity_probe.cs')
DESCRIPTOR = Path('/var/lib/stockagent/workspace-volume/native-identity-probe.json')
CONTRACT = 'stockagent_readonly_native_workspace_probe_v1'
STREAM_SOURCE = SOURCE.with_name('workspace_identity_stream.cs')
STREAM_DESCRIPTOR = DESCRIPTOR.with_name('native-identity-stream.json')
STREAM_CONTRACT = 'stockagent_readonly_native_workspace_stream_v1'
_SUCCESSFUL_BRIDGE = None


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _private_json(path, value):
    from downloader.artifact_io import atomic_write_bytes
    atomic_write_bytes(path, (json.dumps(value, ensure_ascii=False, sort_keys=True) + '\n').encode(),
                       durable=True, mode=0o600)


def _signature(path):
    info = path.lstat()
    if path.is_symlink() or not stat.S_ISREG(info.st_mode) or path.resolve() != path:
        raise SnapshotError('native probe path is redirected or nonregular')
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def read_identity(configuration, *, descriptor=DESCRIPTOR):
    from stockagent.data_sync import workspace_identity_session as session
    if descriptor == DESCRIPTOR and getattr(session, 'stream_enabled', lambda: False)():
        try:
            result = _checked_identity(configuration, STREAM_DESCRIPTOR, stream=True)
            if result is not None:
                return result
        except (OSError, ValueError, KeyError, TypeError, SnapshotError, subprocess.SubprocessError):
            # Optional transport failure cannot replace a fresh measurement.
            # Re-enter the independent v1 binding, never use a cached answer.
            pass
    return _checked_identity(configuration, descriptor, stream=False)


def _checked_identity(configuration, descriptor, *, stream):
    global _SUCCESSFUL_BRIDGE
    if not descriptor.exists() and not descriptor.is_symlink():
        return None  # Original fixed PowerShell probe remains the default.
    before = _signature(descriptor)
    info = descriptor.stat()
    if info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_size > 8192:
        raise SnapshotError('native probe descriptor ownership/mode differs')
    value = json.loads(descriptor.read_bytes())
    source = STREAM_SOURCE if stream else SOURCE
    expected = STREAM_CONTRACT if stream else CONTRACT
    if not isinstance(value, dict) or value.get('contract') != expected or value.get('source_sha256') != _sha(source):
        raise SnapshotError('native probe source identity differs')
    executable = Path(value['executable'])
    if (not executable.is_absolute() or not re.fullmatch(r'probe-[0-9a-f]{32}\.exe', executable.name)
            or executable.parent.name != value['source_sha256']
            or executable.parent.parent.name != 'workspace-identity-probe'):
        raise SnapshotError('native probe executable namespace differs')
    generation = _signature(executable)
    if not 1024 <= generation[2] <= 1024**2 or _sha(executable) != value.get('executable_sha256'):
        raise SnapshotError('native probe executable identity differs')
    from stockagent.data_sync import workspace_identity_session
    from stockagent.data_sync.windows_cold_io import _interop_socket

    observed = workspace_identity_session.sample(executable, generation, configuration.get('distribution'),
                                                 **({'stream': True} if stream else {}))
    signature = None
    if observed is None and stream:
        return None  # v1 owns the one-shot fallback and its own descriptor.
    if observed is None:
        observed, signature = _read_one_shot(executable, configuration['distribution'])
    if (_signature(executable) != generation or _sha(executable) != value['executable_sha256']
            or _signature(descriptor) != before or (stream and _sha(source) != value['source_sha256'])):
        raise SnapshotError('native probe changed during execution')
    if signature is not None and _interop_socket(signature[0]) == signature:
        _SUCCESSFUL_BRIDGE = signature, time.monotonic()
    return observed


def _read_one_shot(executable, distribution):
    global _SUCCESSFUL_BRIDGE
    from stockagent.data_sync.windows_cold_io import (
        _interop_socket, _windows_process_environment, retryable_interop_startup,
    )
    request = json.dumps({'distribution': distribution}).encode()
    cached = _SUCCESSFUL_BRIDGE
    if cached is not None and 0 <= time.monotonic() - cached[1] < 60 and _interop_socket(cached[0][0]) == cached[0]:
        # A recent execution of this verified read-only program is stronger
        # transport evidence than a different process's empty handshake.
        environment = {**os.environ, 'WSL_INTEROP': cached[0][0]}
    else:
        environment = _windows_process_environment()
    signature = _interop_socket((environment or {}).get('WSL_INTEROP'))
    try:
        result = subprocess.run([str(executable)], input=request, capture_output=True, timeout=12, env=environment)
    except subprocess.TimeoutExpired:
        # The read-only one-shot child has exited. Requalify once before
        # escalating to the much more expensive PowerShell identity probe.
        result = None
    if result is None or result.returncode and retryable_interop_startup(result.stderr):
        # Empty handshake success does not prove subsequent process startup.
        # Retry this read once on a freshly qualified bridge before falling
        # back to the slower identity probe. No capacity value is cached.
        if _SUCCESSFUL_BRIDGE == cached:
            _SUCCESSFUL_BRIDGE = None
        environment = _windows_process_environment(retry_after=(environment or {}).get('WSL_INTEROP'))
        signature = _interop_socket((environment or {}).get('WSL_INTEROP'))
        result = subprocess.run([str(executable)], input=request, capture_output=True, timeout=12, env=environment)
    if result.returncode or len(result.stdout) > 65536:
        raise SnapshotError('native workspace identity probe failed')
    observed = json.loads(result.stdout.decode('utf-8-sig'))
    if not isinstance(observed, dict):
        raise SnapshotError('native workspace identity probe returned invalid metadata')
    return observed, signature


def install(*, descriptor=DESCRIPTOR):
    """Operator-only compilation; collectors never compile or change enrollment."""
    from stockagent.data_sync.workspace_volume import native, configuration, native_identity
    c = configuration()
    started = time.monotonic()
    baseline = native_identity(c)
    baseline_seconds = time.monotonic() - started
    source = SOURCE.read_text()
    digest = hashlib.sha256(source.encode()).hexdigest()
    result = native(r"""$ErrorActionPreference='Stop';$ProgressPreference='SilentlyContinue'
$r=[Console]::In.ReadToEnd()|ConvertFrom-Json
$folder=Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) ('StockAgent\workspace-identity-probe\'+$r.sha256)
[IO.Directory]::CreateDirectory($folder)|Out-Null
$target=Join-Path $folder ('probe-'+[guid]::NewGuid().ToString('N')+'.exe')
Add-Type -TypeDefinition $r.source -OutputAssembly $target -OutputType ConsoleApplication -ReferencedAssemblies System.Web.Extensions
@{path=$target;sha256=(Get-FileHash -LiteralPath $target -Algorithm SHA256).Hash.ToLowerInvariant()}|ConvertTo-Json -Compress
""", request={'source': source, 'sha256': digest}, timeout=90)
    converted = subprocess.run(['wslpath', '-u', result['path']], capture_output=True,
                               text=True, check=True, timeout=5).stdout.strip()
    executable = Path(converted)
    _signature(executable)
    if _sha(executable) != result['sha256']:
        raise SnapshotError('compiled native probe readback differs')
    value = {'contract': CONTRACT, 'source_sha256': digest, 'executable': str(executable),
             'executable_sha256': result['sha256']}
    descriptor.parent.mkdir(parents=True, exist_ok=True)
    candidate = descriptor.with_name('native-identity-probe.' + uuid.uuid4().hex + '.candidate.json')
    _private_json(candidate, value)
    started = time.monotonic()
    checked = read_identity(c, descriptor=candidate)
    native_seconds = time.monotonic() - started
    stable_keys = ('volume_id', 'filesystem', 'size_bytes', 'registration')
    if (any(checked.get(k) != baseline.get(k) for k in stable_keys)
            or type(checked.get('free_bytes')) is not int
            or not 0 <= checked['free_bytes'] <= checked['size_bytes']):
        raise SnapshotError('compiled native probe identity parity failed; original retained')
    proof = {**value, 'identity_parity': True, 'baseline_seconds': baseline_seconds,
             'native_seconds': native_seconds, 'candidate_descriptor': str(candidate),
             'mount_changes': 0, 'provider_calls': 0, 'data_files_removed': 0}
    _private_json(candidate.with_suffix('.acceptance.json'), proof)
    # Only a fully read-back candidate can advance this code pointer.
    if descriptor.exists():
        prior = descriptor.read_bytes()
        from downloader.artifact_io import atomic_write_bytes
        history = descriptor.parent / 'native-probe-history' / (hashlib.sha256(prior).hexdigest() + '.json')
        atomic_write_bytes(history, prior, durable=True, mode=0o600)
    _private_json(descriptor, value)
    return value
