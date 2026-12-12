"""Bounded binary pipes to native Windows FileStream, not WSL 9p data I/O.

Only the enrolled D cold namespace and guarded backup/completed staging are allowed. Canonical authority, locking,
manifests and inode checks remain in Linux; this is solely a byte I/O adapter.
Non-D paths retain normal file I/O (including unit-test temporary directories).
"""
from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
import re
import selectors
from pathlib import Path, PureWindowsPath
import stat
import subprocess
import tempfile
import threading
import time

from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.windows_startup_probe import STARTUP_GRACE_SECONDS, run as _interop_probe


class WorkspaceCapacityDeferred(SnapshotError):
    """Verified backing capacity is insufficient for optional local staging."""

    def __init__(self, message, *, physical_free_bytes=None, required_bytes=None):
        super().__init__(message)
        self.physical_free_bytes = physical_free_bytes
        self.required_bytes = required_bytes


class NativeReadStartupUnavailable(SnapshotError):
    """No native readback proof was received from the WSL transport."""


class NativeBridgeUnavailable(SnapshotError):
    """No WSL bridge passed the empty startup check."""


class NativeHashDeadlineExceeded(SnapshotError):
    """A bounded native hash batch started but did not finish in time."""


class NativeWriterNotStarted(SnapshotError):
    """The empty native startup failed and the exact fresh destination is still absent."""


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / 'scripts/windows_cold_binary_io.ps1'
POWERSHELL = '/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe'
ALIASES = (
    (Path('/srv/stockagent-packed'), 'stockagent-cold-primary/packed'),
    (Path('/srv/stockagent-d-volume/stockagent-cold-primary'), 'stockagent-cold-primary'),
    (Path('/mnt/d/stockagent-cold-primary'), 'stockagent-cold-primary'),
    (Path('/srv/stockagent-backup-ingress-lab203'), 'stockagent-backup-ingress-lab203'),
    (Path('/srv/stockagent-d-volume/stockagent-backup-ingress-lab203'), 'stockagent-backup-ingress-lab203'),
    (Path('/srv/stockagent-d-volume/stockagent-immutable-lake'), 'stockagent-immutable-lake'),
    (Path('/srv/stockagent-d-volume/stockagent-completed-benchmark-scratch'), 'stockagent-completed-benchmark-scratch'),
    (Path('/srv/stockagent-d-volume/stockagent-completed-offline-scratch'), 'stockagent-completed-offline-scratch'),
    (Path('/srv/stockagent-d-volume/stockagent-legacy-archive-stage'), 'stockagent-legacy-archive-stage'),
)
_COLD_DIRECTORY = 'stockagent-cold-primary'
_PRIMARY_DATA = ('packed', 'remote-artifact-incoming', '.local-state')
_STAGE_DIRECTORIES = ('stockagent-completed-benchmark-scratch',
                      'stockagent-completed-offline-scratch', 'stockagent-legacy-archive-stage')


def _role_prefixes(directory):
    return tuple(str(PureWindowsPath('D:/', parent, directory)) + '\\'
                 for parent in ('', _COLD_DIRECTORY))


READ_ONLY_STAGE_PREFIXES = tuple(prefix for name in _STAGE_DIRECTORIES for prefix in _role_prefixes(name))
_LEGACY_STAGE_PREFIXES = _role_prefixes('stockagent-legacy-archive-stage')
_IMMUTABLE_LAKE_PREFIXES = _role_prefixes('stockagent-immutable-lake')
_PRIMARY_DATA_PREFIXES = tuple(str(PureWindowsPath('D:/', _COLD_DIRECTORY, name)) + '\\'
                               for name in _PRIMARY_DATA)

_INTEROP_DIRECTORY = Path('/run/WSL')
_INTEROP_LOCK = threading.Lock()
_INTEROP_CACHE = None
_INTEROP_MARKER = b'stockagent-cold-interop-v1'
_NO_INTEROP_MESSAGE = 'No verified local WSL interop bridge; native file I/O not started'
# A larger read pipe reduces native-to-WSL handoffs for long sequential
# streams. It is an optional transport hint, not a write/readback policy.
NATIVE_STDOUT_PIPE_BYTES = 1024 * 1024
# The admission executes a fixed marker handshake only. A busy Windows host can need
# over 10 s to start an otherwise healthy bridge; do not classify that as a
# failed endpoint before allowing a bounded startup interval.
_INTEROP_PROBE_TIMEOUT_SECONDS = 15
MAX_HASH_BATCH_MEMBERS = 128
MAX_HASH_BATCH_BYTES = 16 * 1024**3
HASH_METADATA_WORKERS = 16
_NATIVE_HASH_MEMBER_BYTES = 8 * 1024**3
_IMMUTABLE_PACK_PATH = re.compile(
    r'D:\\stockagent-cold-primary\\packed\\(?:\.local-state\\private-history\\)?'
    r'objects\\packs\\([0-9a-f]{2})\\\1[0-9a-f]{62}\.zip\Z'
)


def _interop_socket(path):
    """Admit local WSL init sockets, including its fixed 1 -> 2 alias."""
    try:
        path = Path(path)
        parent = _INTEROP_DIRECTORY.lstat()
        if (path.parent != _INTEROP_DIRECTORY or _INTEROP_DIRECTORY.is_symlink()
                or parent.st_uid != 0 or parent.st_mode & 0o022
                or re.fullmatch(r'[1-9][0-9]*_interop', path.name) is None):
            return None
        entry = path.lstat()
        if stat.S_ISLNK(entry.st_mode):
            if (path.name != '1_interop' or entry.st_uid != 0
                    or os.readlink(path) != str(_INTEROP_DIRECTORY / '2_interop')):
                return None
            path = _INTEROP_DIRECTORY / '2_interop'
            entry = path.lstat()
        pid = path.name.removesuffix('_interop')
        if (not stat.S_ISSOCK(entry.st_mode) or entry.st_uid != os.geteuid()
                or Path('/proc', pid, 'exe').resolve(strict=True) != Path('/init')):
            return None
        return str(path), entry.st_dev, entry.st_ino
    except (OSError, RuntimeError, TypeError, ValueError):
        return None


def forget_interop_admission():
    """Forget a failed startup handshake; captured writer envs stay unchanged.

    This never retries an operation. Read-only callers may separately retry
    their fixed metadata program after acquiring a fresh qualified bridge.
    """
    global _INTEROP_CACHE
    with _INTEROP_LOCK:
        _INTEROP_CACHE = None
        try:_shared_interop_path().unlink(missing_ok=True)
        except OSError:pass


def _shared_interop_path():
    """Share only the empty marker admission, never native capacity or bytes."""
    directory=Path(tempfile.gettempdir())/f'stockagent-interop-probes-{os.geteuid()}'
    directory.mkdir(mode=0o700,exist_ok=True)
    info=directory.lstat()
    if (directory.is_symlink() or not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid()
            or info.st_mode & 0o077):
        raise OSError('shared interop admission directory differs')
    key=hashlib.sha256(os.fsencode(_INTEROP_DIRECTORY)).hexdigest()
    return directory/('qualified-'+key+'.json')


def _shared_interop_admission(now):
    try:
        path=_shared_interop_path();info=path.lstat()
        if (path.is_symlink() or not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid()
                or info.st_mode & 0o077 or info.st_size>2048):return None
        value=json.loads(path.read_bytes());signature=tuple(value['signature'])
        checked=value['checked_monotonic']
        if (value.get('contract')!='stockagent.empty_interop_admission.v1'
                or value.get('marker')!=_INTEROP_MARKER.decode()
                or value.get('boot_id')!=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
                or not isinstance(checked,(int,float)) or not 0<=now-checked<60
                or len(signature)!=3 or _interop_socket(signature[0])!=signature):return None
        return signature,checked
    except (OSError,ValueError,KeyError,TypeError):return None


def _publish_interop_admission(signature,checked):
    try:
        from stockagent.data_sync.desync_snapshots import atomic_write_bytes
        value={
            'contract':'stockagent.empty_interop_admission.v1','signature':list(signature),
            'checked_monotonic':checked,'marker':_INTEROP_MARKER.decode(),
            'boot_id':Path('/proc/sys/kernel/random/boot_id').read_text().strip()}
        atomic_write_bytes(_shared_interop_path(),json.dumps(value).encode(),mode=0o600,durable=True)
    except OSError:pass  # The original exact handshake remains valid locally.


def _windows_process_environment(*, retry_after=None):
    """Validate a bridge before opening bytes; never replay a failed write.

    A socket's existence does not prove its Windows process context still
    works. Run a fixed encoded handshake with an empty member list, then
    require its exact marker, at most eight probes across trusted init endpoints.
    A timed-out empty admission can retry within that same budget; no target
    file configuration has been sent. Cache that
    result briefly. An expired, unchanged verified endpoint is tried first,
    but must pass a new empty probe. Each caller keeps its own env so concurrent
    activities cannot change one another's transport context.
    """
    global _INTEROP_CACHE
    if not _INTEROP_DIRECTORY.is_dir():
        return None
    with _INTEROP_LOCK:
        now = time.monotonic()
        # An empty marker can succeed on a bridge which fails the subsequent
        # native program. Prefer another qualified bridge on that one retry.
        def qualified_shared(stamp):
            item = _shared_interop_admission(stamp)
            return item if item is not None and item[0][0] != retry_after else None

        shared=qualified_shared(now)
        if shared is not None:
            _INTEROP_CACHE=shared
        previous_verified = None
        if _INTEROP_CACHE is not None:
            signature, checked = _INTEROP_CACHE
            if _interop_socket(signature[0]) == signature:
                previous_verified = Path(signature[0])
                if now - checked < 60 and signature[0] != retry_after:
                    return {**os.environ, 'WSL_INTEROP': signature[0]}
        preferred = os.environ.get('WSL_INTEROP')
        paths = [previous_verified] if previous_verified is not None else []
        bootstrap = preferred and Path(preferred).name in {'1_interop','2_interop'}
        if preferred and not bootstrap:
            paths.append(Path(preferred))
        paths.extend(sorted(_INTEROP_DIRECTORY.glob('*_interop'),
                            key=lambda p: int(p.name.split('_', 1)[0])
                            if re.fullmatch(r'[1-9][0-9]*_interop', p.name) else -1,
                            reverse=True))
        # The service manager commonly inherits the boot init alias. Prefer
        # a newer trusted /init session before this fallback: a surviving
        # boot socket can repeatedly fail native startup after host resume.
        # Every candidate still passes the same ownership, /init and exact
        # empty-marker handshake; an explicit non-bootstrap context wins.
        if bootstrap:
            paths.append(Path(preferred))
        if retry_after is not None:
            # Even a sole surviving bridge can be used after a fresh empty
            # admission. Avoid discarding any other process's cached result.
            paths.sort(key=lambda p: (sig := _interop_socket(p)) is not None and sig[0] == retry_after)
        # Transport admission has no target paths. Do not parse the entire
        # binary-I/O program merely to execute an empty loop. Actual file
        # operations still launch that unchanged program after this handshake.
        probe = ("$ErrorActionPreference='Stop'\n"
                 "if ([Console]::In.ReadLine() -cne '[]') { exit 2 }\n"
                 "[Console]::Write('stockagent-cold-interop-v1')")
        encoded_probe = base64.b64encode(probe.encode('utf-16le')).decode()
        seen, candidates, attempts = set(), [], 0
        busy_since = None
        for path in paths:
            signature = _interop_socket(path)
            if signature is None or signature in seen:
                continue
            seen.add(signature)
            candidates.append(signature)
            if len(candidates) == 8:
                break
        for delay in (0, .25, 1.0):
            shared=qualified_shared(time.monotonic())
            if shared is not None:
                _INTEROP_CACHE=shared
                return {**os.environ,'WSL_INTEROP':shared[0][0]}
            if not candidates or attempts >= 8:
                break
            if delay:
                time.sleep(delay)
                shared=qualified_shared(time.monotonic())
                if shared is not None:
                    _INTEROP_CACHE=shared
                    return {**os.environ,'WSL_INTEROP':shared[0][0]}
            pending, candidates = candidates, []
            for signature in pending:
                if _interop_socket(signature[0]) != signature:
                    continue
                attempts += 1
                env = {**os.environ, 'WSL_INTEROP': signature[0]}
                try:
                    result = _interop_probe([POWERSHELL, '-NoLogo', '-NoProfile', '-NonInteractive',
                        '-EncodedCommand', encoded_probe], input=b'[]\n',
                        env=env, capture_output=True, timeout=_INTEROP_PROBE_TIMEOUT_SECONDS)
                except subprocess.TimeoutExpired as error:
                    # No target path or payload has left Python. Only an
                    # empty-output admission timeout may retry; malformed
                    # markers and script/permission errors remain rejected.
                    if not error.output:
                        candidates.append(signature)
                    result = None
                except BlockingIOError:
                    # Another process owns this empty startup probe. Preserve
                    # its lease; retry only admission or consume its qualified
                    # marker after the existing bounded backoff. No target
                    # file configuration has been sent.
                    candidates.append(signature)
                    if busy_since is None:
                        busy_since = time.monotonic()
                    result = None
                except OSError:
                    result = None
                if (result is not None and result.returncode == 0 and result.stdout == _INTEROP_MARKER
                        and _interop_socket(signature[0]) == signature):
                    _INTEROP_CACHE = signature, time.monotonic()
                    _publish_interop_admission(*_INTEROP_CACHE)
                    return env
                if attempts == 8:
                    break
        if busy_since is not None:
            # A peer's legitimate empty handshake can take 15s plus capsule
            # grace, longer than the 1.25s retry backoff above. Wait only for
            # its fully qualified shared marker, within that first busy
            # capsule's original startup bound. Never send another probe or
            # any file configuration, and never release the peer's lease.
            deadline = busy_since + _INTEROP_PROBE_TIMEOUT_SECONDS + STARTUP_GRACE_SECONDS
            for _ in range(_INTEROP_PROBE_TIMEOUT_SECONDS + STARTUP_GRACE_SECONDS + 1):
                now = time.monotonic()
                shared = qualified_shared(now)
                if shared is not None:
                    _INTEROP_CACHE = shared
                    return {**os.environ, 'WSL_INTEROP': shared[0][0]}
                remaining = deadline - now
                if remaining <= 0:
                    break
                time.sleep(min(1.0, remaining))
        _INTEROP_CACHE = None
        raise NativeBridgeUnavailable(_NO_INTEROP_MESSAGE)


def admit_workspace(path: Path, required_bytes: int, *, windows_distribution: str | None = None) -> dict:
    """Admit native SSD scratch using real backing capacity, without ML imports.

    Shared with the completed-return owner. The old public entrypoint delegates
    here so native byte readers do not import model/training lifecycle modules.
    """
    from stockagent.service_layout import canonical_service_path
    path = canonical_service_path(path)
    if any(parent.is_symlink() for parent in (path, *path.parents)):
        raise SnapshotError("returned artifact path is redirected")
    if not path.is_dir():
        raise SnapshotError("training return workspace must already exist")
    result = subprocess.run(["findmnt", "-n", "-o", "FSTYPE", "-T", str(path)],
                            capture_output=True, text=True, check=True, timeout=10)
    filesystem = result.stdout.strip()
    if filesystem not in {"ext4", "xfs", "btrfs", "zfs"}:
        raise SnapshotError("authority mutable return state needs a native local filesystem")
    fs = os.statvfs(path)
    free = fs.f_bavail * fs.f_frsize
    if "microsoft" in Path("/proc/sys/kernel/osrelease").read_text().lower():
        from stockagent.data_sync.workspace_volume import ENROLLMENT, check as check_e, configuration
        if ENROLLMENT.exists():
            workspace = Path(configuration()['mount_point'])
            if workspace.is_mount() and workspace.stat().st_dev == path.stat().st_dev:
                # Stable C-facing data aliases may bind E too. Check the
                # filesystem actually holding these bytes, not the C process.
                measured = check_e(physical=True)
                free = min(free, measured['physical_free_bytes'])
                if free < required_bytes:
                    raise WorkspaceCapacityDeferred('E workspace lacks real physical free space',
                        physical_free_bytes=free, required_bytes=required_bytes)
                return {'filesystem': filesystem, 'physical_free_bytes': free,
                        'required_bytes': required_bytes, 'physical_volume': 'E:'}
        from stockagent.data_sync.recovery_queue import physical_free_bytes
        if windows_distribution is not None and (
                not isinstance(windows_distribution, str)
                or re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", windows_distribution) is None):
            raise SnapshotError("explicit WSL backing distribution is invalid")
        config = {"windows_distribution": (os.environ.get("WSL_DISTRO_NAME", "")
                                           if windows_distribution is None else windows_distribution),
                  "powershell": POWERSHELL}
        free = min(free, physical_free_bytes(config))
    if free < required_bytes:
        raise WorkspaceCapacityDeferred("training return workspace lacks real physical free space",
                                        physical_free_bytes=free, required_bytes=required_bytes)
    return {"filesystem": filesystem, "physical_free_bytes": free, "required_bytes": required_bytes}


def retryable_interop_startup(stderr: bytes) -> bool:
    """Only retry the observed WSL bridge startup timeout, before any bytes."""
    return b'WSL' in stderr and b'UtilAcceptVsock' in stderr and b'failed 110' in stderr


def metadata_path(path):
    """Small control/index I/O uses the enrolled stable 8 KiB mount namespace.

    Native Windows binary pipes bypass 9p, but JSON can itself be hundreds of
    MiB. Do not accidentally send it through the known-failing 64 KiB mount.
    """
    path = Path(path).absolute()
    prefix = Path('/mnt/d/stockagent-cold-primary')
    try:
        relative = path.relative_to(prefix)
    except ValueError:
        return path
    if any(part in {'.','..'} for part in relative.parts) or path.resolve()!=path:
        raise SnapshotError('Redirected D metadata namespace')
    alias = Path('/srv/stockagent-d-volume/stockagent-cold-primary') / relative
    if alias.resolve()!=alias:
        raise SnapshotError('Redirected stable D metadata namespace')
    first, second = path, alias
    while not first.exists():
        first, second = first.parent, second.parent
    if not second.exists() or first.stat().st_ino!=second.stat().st_ino:
        raise SnapshotError('Stable D metadata inode differs')
    return alias


def windows_path(path):
    path = Path(path).absolute()
    # A transport relocated to E ext4 has no D Windows pathname. Source D
    # reads still use the native byte adapter; the destination uses Linux I/O.
    if path == Path('/srv/stockagent-backup-ingress-lab203') or Path('/srv/stockagent-backup-ingress-lab203') in path.parents:
        from stockagent.data_sync.transport_placement import on_e
        if on_e():
            return None
    for root, prefix in ALIASES:
        try:
            relative = path.relative_to(root)
        except ValueError:
            continue
        if not relative.parts or any(part in {'', '.', '..'} for part in relative.parts):
            raise SnapshotError('Unsafe native D binary I/O path')
        if (prefix == _COLD_DIRECTORY and relative.parts[0] not in
                (*_PRIMARY_DATA, *_STAGE_DIRECTORIES, 'stockagent-immutable-lake')):
            return None
        if path.parent.resolve() != path.parent or path.is_symlink():
            raise SnapshotError('Redirected native D binary I/O path')
        return str(PureWindowsPath('D:/') / prefix / relative.as_posix())
    return None


def _configuration(path, **options):
    if windows_path(path) is None:
        raise SnapshotError('Windows binary I/O requires fixed D cold path')
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    _check_d_primary_mount(Path('/srv/stockagent-packed'))
    return _configuration_on_checked_mount(path, **options)


def native_hash_member_limit(native_path: str | None) -> int:
    """A canonical large pack can use the existing full native batch envelope."""
    if native_path is not None and _IMMUTABLE_PACK_PATH.fullmatch(native_path):
        return MAX_HASH_BATCH_BYTES
    return _NATIVE_HASH_MEMBER_BYTES


def _configuration_on_checked_mount(
    path, *, mode, offset=0, prefix_sha256=None, reserve_bytes=32 * 1024**3,
    source=None, expected_sha256=None, expected_bytes=None,
):
    """Build an exact member config inside a freshly guarded native operation."""
    native = windows_path(path)
    if native is None:
        raise SnapshotError('Windows binary I/O requires fixed D cold path')
    if native.startswith('D:\\stockagent-backup-ingress-lab203\\'):
        from stockagent.data_sync.packed_backup import mounted_volume
        physical = Path('/srv/stockagent-d-volume/stockagent-backup-ingress-lab203')
        if (mounted_volume(Path('/srv/stockagent-d-volume'))[2] != 'D:'
                or not physical.samefile(Path('/srv/stockagent-backup-ingress-lab203'))):
            raise SnapshotError('Native transport differs from its enrolled D backing volume')
    if native.startswith(_IMMUTABLE_LAKE_PREFIXES):
        from stockagent.data_sync.packed_backup import mounted_volume
        mount = Path('/srv/stockagent-d-volume')
        if mode != 'hash' or mounted_volume(mount)[2] != 'D:' or Path(path).stat().st_dev != mount.stat().st_dev:
            raise SnapshotError('Native lake hash requires its enrolled D volume and read-only mode')
    if native.startswith(READ_ONLY_STAGE_PREFIXES):
        from stockagent.data_sync.packed_backup import mounted_volume
        mount = Path('/srv/stockagent-d-volume')
        legacy_encoding = native.startswith(_LEGACY_STAGE_PREFIXES)
        if (mode not in (('read', 'hash') if legacy_encoding else ('read',)) or mounted_volume(mount)[2] != 'D:'
                or Path(path).stat().st_dev != mount.stat().st_dev):
            raise SnapshotError('Native completed-stage read requires its actual D volume and read-only mode')
        if legacy_encoding:
            from stockagent.data_sync.legacy_artifact_archive import reviewed_retired_stage_path
            if not reviewed_retired_stage_path(Path(path)):
                raise SnapshotError('Native legacy-stage read requires an exact reviewed retired encoding')
    config = {'path': native, 'mode': mode, 'offset': offset,
              'prefix_sha256': prefix_sha256, 'reserve_bytes': reserve_bytes}
    if mode == 'write' and not native.startswith(_PRIMARY_DATA_PREFIXES):
        raise SnapshotError('Native stream writes remain within cold incoming storage')
    if mode == 'copy':
        origin = windows_path(source)
        if (origin is None or not origin.startswith(_PRIMARY_DATA_PREFIXES)
                or not native.startswith('D:\\stockagent-backup-ingress-lab203\\.staging\\')
                or type(expected_bytes) is not int or not 0 <= expected_bytes <= 8 * 1024**3
                or not isinstance(expected_sha256, str) or not re.fullmatch('[0-9a-f]{64}', expected_sha256)):
            raise SnapshotError('Native copy must preserve an exact cold source into fresh transport staging')
        config.update(source=origin, expected_sha256=expected_sha256, expected_bytes=expected_bytes)
    if mode == 'hash':
        if type(expected_bytes) is not int or not 0 <= expected_bytes <= native_hash_member_limit(native):
            raise SnapshotError('Native full hash exceeds its exact member bound')
        config['expected_bytes'] = expected_bytes
    if mode == 'read' and expected_bytes is not None:
        if type(expected_bytes) is not int or not 0 <= expected_bytes <= 8 * 1024**3:
            raise SnapshotError('Native exact read exceeds its member bound')
        config['expected_bytes'] = expected_bytes
    return config


def _batch_ready_marker(token):
    if not isinstance(token, str) or re.fullmatch('[0-9a-f]{32}', token) is None:
        raise SnapshotError('Native batch readiness token is invalid')
    return ('stockagent-native-batch-ready-v1:' + token).encode('ascii')


def _native_command(configs, *, batched=False, startup_token=None):
    # No shell interpolation, external script path or inherited plaintext key.
    readiness = b'' if startup_token is None else _batch_ready_marker(startup_token)
    if readiness and not batched:
        raise SnapshotError('Native readiness is only for bounded metadata batches')
    if batched:
        # Metadata goes through stdin so Windows' command-line length does not
        # grow with the batch. The only executable bytes are the fixed script.
        command = "[Console]::InputEncoding = New-Object Text.UTF8Encoding($false)\n"
        if readiness:
            # No file operation can begin before metadata is sent. Flush an
            # exact nonce first so a lost WSL launch cannot consume the full
            # payload I/O deadline while doing no useful work.
            command += "[Console]::Out.Write('" + readiness.decode('ascii') + "' + [char]10)\n"
            command += "[Console]::Out.Flush()\n"
        command += "$batch = [Console]::In.ReadLine() | ConvertFrom-Json\nforeach ($item in $batch) {\n"
        # Keep nested chunk metadata in process memory. An individual Windows
        # environment value is limited to 32,767 characters; a valid original
        # with hundreds of extents exceeds that limit after base64 encoding.
        # A fresh scriptblock scope also prevents per-member state leaking.
        command += '& { param($stockagentBinaryBatchConfig)\n'
        command += SCRIPT.read_text() + '\n} $item\n}\n'
    else:
        encoded_config = base64.b64encode(json.dumps(configs[0]).encode()).decode()
        command = "$env:STOCKAGENT_BINARY_IO_CONFIG='" + encoded_config + "';\n" + SCRIPT.read_text()
    return command


def _expand_native_stdout_pipe(stream):
    """Keep a larger existing pipe; treat an unsupported enlargement as a no-op."""
    try:
        fd = stream.fileno()
        if fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ) < NATIVE_STDOUT_PIPE_BYTES:
            fcntl.fcntl(fd, fcntl.F_SETPIPE_SZ, NATIVE_STDOUT_PIPE_BYTES)
    except (OSError, TypeError, ValueError, AttributeError):
        pass


def _launch(configs, *, batched=False, startup_token=None, retry_after=None):
    encoded = base64.b64encode(_native_command(configs, batched=batched,
        startup_token=startup_token).encode('utf-16le')).decode()
    environment = (_windows_process_environment(retry_after=retry_after) if retry_after
                   else _windows_process_environment())
    errors = tempfile.TemporaryFile()
    try:
        process = subprocess.Popen([POWERSHELL, '-NoLogo', '-NoProfile', '-NonInteractive',
                                    '-EncodedCommand', encoded], stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=errors, env=environment)
    except BaseException:
        errors.close()
        raise
    process.stockagent_interop_endpoint = (environment or {}).get('WSL_INTEROP')
    _expand_native_stdout_pipe(process.stdout)
    return process, errors


def _process(path, *, retry_after=None, **kwargs):
    configs = [_configuration(path, **kwargs)]
    return _launch(configs, retry_after=retry_after) if retry_after else _launch(configs)


class _BatchNotReady(Exception):
    def __init__(self, reason, received):
        super().__init__(reason)
        self.reason = reason
        self.received = received


def _await_batch_ready(process, token, *, timeout=15.0):
    """Consume only the exact startup line, with no metadata or payload sent."""
    expected = _batch_ready_marker(token) + b'\n'
    received = b''
    deadline = time.monotonic() + timeout
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        while len(received) < len(expected):
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not selector.select(remaining):
                raise _BatchNotReady('timeout', received)
            # Raw reads avoid BufferedReader prefetch stealing the following
            # JSON proofs from communicate(). There is one reader per pipe.
            chunk = os.read(process.stdout.fileno(), len(expected) - len(received))
            if not chunk:
                raise _BatchNotReady('eof', received)
            received += chunk
            if not expected.startswith(received):
                raise _BatchNotReady('invalid-marker', received)


def _communicate_cancellable_hash(process, payload, cancel_event, timeout_seconds=3600):
    """Stop only a read-only peer after another verifier has failed.

    Repeated communicate calls after TimeoutExpired retain the already sent
    input and buffered output.
    """
    deadline = time.monotonic() + timeout_seconds
    while True:
        if cancel_event.is_set():
            raise SnapshotError('Native read-only batch cancelled after peer verification failed')
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(process.args, timeout_seconds)
        try:
            return process.communicate(payload, timeout=min(1.0, remaining))
        except subprocess.TimeoutExpired:
            payload = None


def _batch(configs, *, cancel_event=None, single_read_admission=False, read_timeout_seconds=None):
    read_only = bool(configs) and all(c['mode'] in {'hash', 'hash-chunks'} for c in configs)
    member_limit = MAX_HASH_BATCH_MEMBERS if read_only else 16
    if (not 1 <= len(configs) <= member_limit or any(c['mode'] not in {'copy', 'hash', 'hash-chunks'} for c in configs)
            or sum(c['expected_bytes'] for c in configs) > MAX_HASH_BATCH_BYTES):
        raise SnapshotError('Native batch exceeds its immutable I/O bounds')
    if cancel_event is not None and not read_only:
        raise SnapshotError('Cancellation is supported only for read-only native batches')
    if single_read_admission and not read_only:
        raise SnapshotError('alternative readback admission is read-only')
    if read_timeout_seconds is not None and (not read_only or type(read_timeout_seconds) is not int
                                             or not 1 <= read_timeout_seconds <= 3600):
        raise SnapshotError('Native read-only batch has an invalid deadline')
    timeout_seconds = read_timeout_seconds if read_timeout_seconds is not None else 3600
    retry_after = None
    for attempt in range(3):
        if cancel_event is not None and cancel_event.is_set():
            raise SnapshotError('Native read-only batch cancelled after peer verification failed')
        token = os.urandom(16).hex()
        retry_context = {'retry_after': retry_after} if retry_after else {}
        try:
            process, errors = _launch(configs, batched=True, startup_token=token, **retry_context)
        except SnapshotError as error:
            if read_only and (single_read_admission or attempt == 2) and str(error)==_NO_INTEROP_MESSAGE:
                raise NativeReadStartupUnavailable(_NO_INTEROP_MESSAGE) from error
            if not read_only or str(error) != _NO_INTEROP_MESSAGE or attempt == 2:
                raise
            time.sleep((0.2, 1.0)[attempt])
            continue
        retry = False
        try:
            try:
                _await_batch_ready(process, token)
            except _BatchNotReady as failure:
                if (read_only and (single_read_admission or attempt == 2)
                        and not failure.received and failure.reason in {'timeout', 'eof'}):
                    raise NativeReadStartupUnavailable(
                        f'Native batch failed (startup-{failure.reason}, output_bytes=0); no metadata sent') from failure
                # No metadata has left Python. Only a read-only operation
                # with zero startup bytes may be retried, at most twice.
                if (read_only and not failure.received
                        and failure.reason in {'timeout', 'eof'} and attempt < 2):
                    retry = True
                else:
                    raise SnapshotError(f'Native batch failed (startup-{failure.reason}, '
                        f'output_bytes={len(failure.received)}); no metadata sent') from failure
            if not retry:
                payload = json.dumps(configs, ensure_ascii=True).encode() + b'\n'
                try:
                    if cancel_event is None:
                        output, _ = process.communicate(payload, timeout=timeout_seconds)
                    else:
                        output, _ = _communicate_cancellable_hash(process, payload, cancel_event, timeout_seconds)
                except subprocess.TimeoutExpired as error:
                    if read_timeout_seconds is None:
                        raise
                    raise NativeHashDeadlineExceeded(
                        f'Native read-only hash deadline exceeded after {timeout_seconds}s') from error
                if process.returncode or len(output) > max(16 * 1024, len(configs) * 512):
                    errors.seek(0)
                    failure = errors.read(4096)
                    if (read_only and (single_read_admission or attempt == 2) and process.returncode
                            and not output and retryable_interop_startup(failure)):
                        raise NativeReadStartupUnavailable(
                            'Native batch failed (interop-startup-timeout); no readback received') from None
                    if (read_only and process.returncode and not output and attempt < 2
                            and retryable_interop_startup(failure)):
                        retry = True
                    else:
                        category = ('interop-startup-timeout' if retryable_interop_startup(failure)
                                    else 'native-command-rejected')
                        raise SnapshotError(f'Native batch failed ({category}, exit={process.returncode}, '
                                            f'output_bytes={len(output)}); retain every partial member')
                if not retry:
                    rows = [json.loads(line) for line in output.splitlines()]
                    if len(rows) != len(configs):
                        raise SnapshotError('Native batch omitted an exact member proof')
                    return rows
        finally:
            if process.poll() is None:
                process.terminate();process.wait(timeout=30)
            if process.stdin is not None:
                process.stdin.close()
            process.stdout.close();errors.close()
        if retry:
            retry_after = getattr(process, 'stockagent_interop_endpoint', None)
            time.sleep((0.2, 1.0)[attempt])


def _stable(before, after):
    fields = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns', 'st_mode', 'st_nlink')
    return all(getattr(before, key) == getattr(after, key) for key in fields)


def _copy_reserve(reserve_bytes):
    if type(reserve_bytes) is not int or not 32 * 1024**3 <= reserve_bytes <= 64 * 1024**3:
        raise SnapshotError('Native backup copy reserve must preserve the 32 GiB writer floor')
    return reserve_bytes


def copy_many(members, *, reserve_bytes=64 * 1024**3):
    """One native process, full per-member copy/hash/flush and source proof."""
    reserve_bytes = _copy_reserve(reserve_bytes)
    members = [(Path(s), Path(d), sha, count) for s, d, sha, count in members]
    if not 1 <= len(members) <= 16 or len({d for _, d, _, _ in members}) != len(members):
        raise SnapshotError('Native copy batch destinations are repeated or unbounded')
    configs, signatures = [], []
    for source, destination, sha, count in members:
        before = source.lstat()
        if not stat.S_ISREG(before.st_mode) or before.st_size != count:
            raise SnapshotError('Native batch source differs from its exact member')
        destination.parent.mkdir(parents=True, exist_ok=True)
        configs.append(_configuration(destination, mode='copy', source=source,
            expected_sha256=sha, expected_bytes=count, reserve_bytes=reserve_bytes))
        signatures.append(before)
    for (source, destination, sha, count), before, proof in zip(members, signatures, _batch(configs), strict=True):
        after = destination.lstat()
        if (not stat.S_ISREG(after.st_mode) or after.st_size != count or not _stable(before, source.lstat())
                or proof.get('flushed') is not True or proof.get('bytes') != count or proof.get('sha256') != sha):
            raise SnapshotError('Native batch changed its source or exact copied bytes')
        destination.chmod(0o600)


def hash_many(paths, *, cancel_event=None, single_read_admission=False, read_timeout_seconds=None):
    paths = [Path(p) for p in paths]
    if not 1 <= len(paths) <= MAX_HASH_BATCH_MEMBERS or len(set(paths)) != len(paths):
        raise SnapshotError('Native hash batch members are repeated or unbounded')
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    # No persistent/TTL mount cache: each bounded batch has fresh before/after
    # authority guards. All member path, full SHA and signature checks remain.
    # Re-running the shell/Python mount checker for every member dominated
    # small-object recovery despite the already batched Windows process.
    _check_d_primary_mount(Path('/srv/stockagent-packed'))
    def prepare(path):
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode):
            raise SnapshotError('Native batch hash needs regular exact members')
        return before, _configuration_on_checked_mount(path, mode='hash', expected_bytes=before.st_size)
    # Every member still traverses its path and captures its own generation.
    # Overlap independent 9p metadata round trips; do not cache permissions or
    # start native I/O before all member checks have joined successfully.
    with ThreadPoolExecutor(max_workers=min(len(paths), HASH_METADATA_WORKERS),
                            thread_name_prefix='native-hash-member') as pool:
        prepared = list(pool.map(prepare, paths))
        signatures = [before for before, _ in prepared]
        configs = [config for _, config in prepared]
        options={'single_read_admission':True} if single_read_admission else {}
        if cancel_event is not None:
            options['cancel_event']=cancel_event
        if read_timeout_seconds is not None:
            options['read_timeout_seconds'] = read_timeout_seconds
        proofs = _batch(configs,**options)
        _check_d_primary_mount(Path('/srv/stockagent-packed'))
        after = list(pool.map(Path.lstat, paths))
    result = {}
    for path, before, final, proof in zip(paths, signatures, after, proofs, strict=True):
        if (not _stable(before, final) or proof.get('bytes') != before.st_size
                or not isinstance(proof.get('sha256'), str) or not re.fullmatch('[0-9a-f]{64}', proof['sha256'])):
            raise SnapshotError('Native batch full hash changed an exact member')
        result[path] = proof['sha256']
    return result


def copy_verified(source, destination, *, expected_sha256, expected_bytes, reserve_bytes=64 * 1024**3):
    """Native D-to-D copy/hash/flush; Linux retains all authority/signature gates."""
    reserve_bytes = _copy_reserve(reserve_bytes)
    source, destination = Path(source), Path(destination)
    before = source.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_size != expected_bytes:
        raise SnapshotError('Native copy source is not the exact regular member')
    destination.parent.mkdir(parents=True, exist_ok=True)
    process, errors = _process(destination, mode='copy', source=source,
        expected_sha256=expected_sha256, expected_bytes=expected_bytes, reserve_bytes=reserve_bytes)
    process.stdin.close()
    try:
        output = process.stdout.read(8192)
        if process.wait(timeout=3600):
            raise SnapshotError('Native immutable transport copy failed; preserve its partial bytes')
        result = json.loads(output)
        after = source.lstat()
        fields = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns', 'st_mode', 'st_nlink')
        if (result.get('flushed') is not True or result.get('bytes') != expected_bytes
                or result.get('sha256') != expected_sha256 or destination.lstat().st_size != expected_bytes
                or any(getattr(before, key) != getattr(after, key) for key in fields)):
            raise SnapshotError('Native immutable copy changed its source or exact bytes')
        destination.chmod(0o600)
    finally:
        if process.poll() is None:
            process.terminate();process.wait(timeout=30)
        process.stdout.close();errors.close()


@contextmanager
def binary_reader_many(members):
    """Stream ordered exact members through one bounded native process.

    Repeated extents remain repeated bytes. The caller must consume the entire
    stream and verify each member's SHA; no member is accepted before this
    context's process, fresh authority and before/after signature checks pass.
    Only an empty, known interop startup failure can retry, never partial data.
    """
    members = [(Path(path), count) for path, count in members]
    if (not 1 <= len(members) <= 16
            or any(type(count) is not int or not 0 <= count <= 8 * 1024**3 for _, count in members)
            or sum(count for _, count in members) > 16 * 1024**3):
        raise SnapshotError('Native read batch exceeds its exact immutable bounds')
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    for attempt in range(3):
        _check_d_primary_mount(Path('/srv/stockagent-packed'))
        signatures = [path.lstat() for path, _ in members]
        if any(not stat.S_ISREG(info.st_mode) or info.st_size != count
               for (_, count), info in zip(members, signatures, strict=True)):
            raise SnapshotError('Native read batch differs from an exact regular member')
        configs = [_configuration_on_checked_mount(path, mode='read', expected_bytes=count)
                   for path, count in members]
        process, errors = _launch(configs, batched=True)
        retry = False
        try:
            try:
                process.stdin.write(json.dumps(configs, ensure_ascii=True).encode() + b'\n')
                process.stdin.close()
            except BrokenPipeError:
                # Classify the real child failure below, never retry blindly.
                if not process.stdin.closed:
                    try:
                        process.stdin.close()
                    except BrokenPipeError:
                        pass
            if not process.stdout.peek(1) and process.wait(timeout=30):
                errors.seek(0)
                failure = errors.read(4096)
                if attempt < 2 and retryable_interop_startup(failure):
                    retry = True
                else:
                    raise SnapshotError('Native read batch startup failed: ' + failure.decode(errors='replace'))
            if not retry:
                yield process.stdout
                if process.stdout.read(1):
                    raise SnapshotError('Native read batch has unconsumed or excess bytes')
                if process.wait(timeout=120):
                    errors.seek(0)
                    raise SnapshotError('Native read batch failed: ' + errors.read(4096).decode(errors='replace'))
                _check_d_primary_mount(Path('/srv/stockagent-packed'))
                if any(not _stable(before, path.lstat())
                       for (path, _), before in zip(members, signatures, strict=True)):
                    raise SnapshotError('Native read batch changed an exact member')
                return
        finally:
            if not process.stdin.closed:
                process.stdin.close()
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=30)
            process.stdout.close()
            errors.close()
        time.sleep((0.2, 1.0)[attempt])


class _IdleBoundedReader:
    """Read-only pipe: bound inactivity, including before the first byte.

    There is exactly one reader and no buffered reads precede this wrapper.
    Raw reads preserve the complete byte stream; a timeout is never a retry
    after partial output, nor a checksum or successful EOF.
    """
    def __init__(self, stream, timeout):
        if type(timeout) not in (int, float) or not 0 < timeout <= 3600:
            raise ValueError('native read requires a bounded inactivity timeout')
        self.stream, self.timeout, self.prefix = stream, timeout, b''
        self.selector = selectors.DefaultSelector()
        self.selector.register(stream, selectors.EVENT_READ)

    def _read(self, count):
        if not self.selector.select(self.timeout):
            raise SnapshotError('Native read inactivity timeout; source retained')
        return os.read(self.stream.fileno(), count)

    def peek(self, count):
        if not self.prefix:
            self.prefix = self._read(max(1, min(count, 65536)))
        return self.prefix

    def read(self, count=-1):
        if count == 0:
            return b''
        if count < 0:
            blocks = []
            while block := self.read(8 * 1024**2):
                blocks.append(block)
            return b''.join(blocks)
        if self.prefix:
            result, self.prefix = self.prefix[:count], self.prefix[count:]
            return result
        return self._read(count)

    def close(self):
        self.selector.close()


@contextmanager
def binary_reader(path, *, expected_bytes=None, read_idle_timeout=None):
    path = Path(path)
    if windows_path(path) is None:
        with path.open('rb') as stream:
            yield stream
        return
    retry_after = None
    for attempt in range(3):
        try:
            process, errors = _process(path, mode='read',
                **({'retry_after': retry_after} if retry_after else {}),
                **({'expected_bytes': expected_bytes} if expected_bytes is not None else {}))
        except SnapshotError as error:
            # Admission sent only an empty marker, before creating a native
            # file reader. A transient bridge loss must not discard every
            # previously verified object in a large restore. Never replay a
            # reader that already yielded bytes, or any write operation.
            if str(error) != _NO_INTEROP_MESSAGE or attempt == 2:
                raise
            time.sleep((0.2, 1.0)[attempt])
            continue
        process.stdin.close()
        retry = False
        reader = None
        try:
            # A failed interop launch used to appear as a zero-byte checksum
            # failure after creating a restore member. Peek preserves every
            # actual byte, and retry is limited to the known empty startup.
            reader = (_IdleBoundedReader(process.stdout, read_idle_timeout)
                      if read_idle_timeout is not None else process.stdout)
            if not reader.peek(1) and process.wait(timeout=30):
                errors.seek(0)
                failure = errors.read(4096)
                if attempt < 2 and retryable_interop_startup(failure):
                    retry = True
                else:
                    raise SnapshotError('Native Windows cold read failed: ' + failure.decode(errors='replace'))
            if not retry:
                yield reader
                if process.wait(timeout=120):
                    errors.seek(0)
                    raise SnapshotError('Native Windows cold read failed: ' + errors.read(4096).decode(errors='replace'))
                return
        finally:
            if isinstance(reader, _IdleBoundedReader):
                reader.close()
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=30)
            process.stdout.close()
            errors.close()
        retry_after = getattr(process, 'stockagent_interop_endpoint', None)
        time.sleep((0.2, 1.0)[attempt])


def hash_file(path, *, read_idle_timeout=None):
    path = Path(path)
    # The immutable DuckLake namespace deliberately permits native SHA only,
    # never an arbitrary byte stream. Route this API through the existing
    # read-only full-hash contract instead of requesting forbidden read mode.
    native = windows_path(path)
    if native is not None and native.startswith(_IMMUTABLE_LAKE_PREFIXES):
        return hash_many([path])[path]
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode):
        raise SnapshotError('Native full SHA requires a regular non-redirected file')
    value = hashlib.sha256()
    size = 0
    with binary_reader(path, **({'read_idle_timeout': read_idle_timeout} if read_idle_timeout is not None else {})) as stream:
        while block := stream.read(4 * 1024 * 1024):
            value.update(block)
            size += len(block)
    after = path.lstat()
    fields = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns', 'st_mode', 'st_nlink')
    if size != before.st_size or any(getattr(before, key) != getattr(after, key) for key in fields):
        raise SnapshotError('Cold bytes changed during native full SHA')
    return value.hexdigest()


def _writer_readiness_line(process, *, timeout=30):
    """Read only the startup line with an overall deadline and no prefetch."""
    deadline = time.monotonic()+timeout
    output = bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        while len(output) < 4096:
            remaining = deadline-time.monotonic()
            if remaining <= 0 or not selector.select(remaining):
                raise _BatchNotReady('writer-readiness-timeout', bytes(output))
            block = os.read(process.stdout.fileno(), 1)
            if not block:
                break
            output.extend(block)
            if block == b'\n':
                break
    return bytes(output)


class BinaryWriter:
    def __init__(self, path, *, offset=0, prefix_sha256=None, reserve_bytes=32 * 1024**3,
                 startup_timeout=30):
        if (type(offset) is not int or offset < 0
                or (offset and prefix_sha256 is None)
                or (prefix_sha256 is not None and (not isinstance(prefix_sha256, str)
                                                   or re.fullmatch(r'[a-f0-9]{64}', prefix_sha256) is None))):
            raise SnapshotError('Native append requires exact retained prefix size and SHA')
        if type(startup_timeout) not in (int, float) or not 0 < startup_timeout <= 120:
            raise ValueError('native writer requires a bounded startup timeout')
        self.path, self.offset = Path(path), offset
        self.appended = 0
        self.result = None
        self.finish_failed = False
        fresh = offset == 0 and not self.path.exists() and not self.path.is_symlink()
        retry_endpoint = None
        for attempt in range(3):
            self.process, self.errors = _process(path, mode='write', offset=offset,
                                                prefix_sha256=prefix_sha256, reserve_bytes=reserve_bytes,
                                                **({'retry_after':retry_endpoint} if retry_endpoint else {}))
            ready = b''
            try:
                ready = _writer_readiness_line(self.process, timeout=startup_timeout)
                record = json.loads(ready)
                if (not isinstance(record, dict) or record.get('state') != 'native_writer_ready'
                        or type(record.get('offset')) is not int or record['offset'] != offset):
                    raise SnapshotError('Native writer readiness differs; no input sent')
                break
            except (ValueError, SnapshotError, _BatchNotReady) as error:
                if isinstance(error, _BatchNotReady):
                    ready = error.received
                if self.process.poll() is None:
                    self.process.terminate()
                try:
                    code = self.process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    code = self.process.wait(timeout=10)
                self.errors.seek(0)
                stderr = self.errors.read(4096)
                self.process.stdin.close()
                self.process.stdout.close()
                self.errors.close()
                # EOF with empty stderr also occurs when WSL loses startup.
                # The child is reaped, no payload was sent and the exclusive
                # fresh name must still be absent. Never replay an append.
                absent = fresh and not ready and not os.path.lexists(self.path)
                quiet_eof = not stderr and isinstance(error, json.JSONDecodeError)
                interop = bool(code) and retryable_interop_startup(stderr)
                if attempt < 2 and absent and (quiet_eof or interop and not isinstance(error, _BatchNotReady)):
                    retry_endpoint = getattr(self.process, 'stockagent_interop_endpoint', None)
                    time.sleep((0.2, 1.0)[attempt])
                    continue
                # A timed-out fresh child was reaped before any input.
                # Let the existing guarded mounted installer take over.
                # Never reopen a prefix, ambiguous response or partial file.
                silent_timeout = (isinstance(error, _BatchNotReady)
                                  and error.reason == 'writer-readiness-timeout' and not stderr)
                exception = NativeWriterNotStarted if absent and (quiet_eof or interop or silent_timeout) else SnapshotError
                detail = stderr.decode(errors='replace') or (
                    'empty startup EOF' if quiet_eof else 'readiness timeout' if isinstance(error, _BatchNotReady)
                    else 'invalid readiness record')
                raise exception('Native Windows writer not ready: '+detail) from error

    def write(self, block):
        try:
            self.process.stdin.write(block)
        except BrokenPipeError as error:
            code = self.process.wait(timeout=30)
            self.errors.seek(0)
            detail = self.errors.read(4096).decode(errors='replace').strip()
            raise SnapshotError(f'Native Windows writer pipe failed (exit {code}, received {self.appended} bytes)'
                                + (f': {detail}' if detail else '')) from error
        self.appended += len(block)

    def finish(self, *, timeout=120):
        if self.result is not None:
            return self.result
        if type(timeout) not in (int, float) or not 0 < timeout <= 3600:
            raise ValueError('native writer requires a bounded finish timeout')
        if self.finish_failed:
            raise SnapshotError('Native Windows write already failed; source retained')
        try:
            try:
                self.process.stdin.close()
            except BrokenPipeError:
                pass
            # A blocking stdout.read() before wait(timeout=...) made that
            # timeout ineffective: a silent Windows flush could hold the
            # publication owner forever. communicate bounds the whole EOF /
            # receipt / process-exit wait. Input is already closed; never
            # replay a partially written source after a timeout.
            self.process.stdin = None
            try:
                output, _ = self.process.communicate(timeout=timeout)
            except subprocess.TimeoutExpired as error:
                raise SnapshotError('Native Windows write finish timeout; source retained') from error
            if self.process.returncode:
                self.errors.seek(0)
                raise SnapshotError('Native Windows cold write failed: ' + self.errors.read(4096).decode(errors='replace'))
            if len(output) > 8192:
                raise SnapshotError('Native Windows write receipt exceeds its bound')
            result = json.loads(output)
            if result.get('flushed') is not True or result.get('bytes') != self.offset + self.appended:
                raise SnapshotError('Native Windows durable byte count differs')
            if self.path.lstat().st_size != result['bytes']:
                raise SnapshotError('Canonical D namespace byte count differs from native writer')
            self.result = result
            return result
        except BaseException:
            self.finish_failed = True
            raise

    def close(self):
        try:
            if self.process.poll() is None:
                try:
                    if self.finish_failed:
                        raise SnapshotError('Native Windows write already failed; source retained')
                    self.finish()
                except BaseException:
                    self.process.terminate()
                    self.process.wait(timeout=30)
        finally:
            self.process.stdout.close()
            self.errors.close()
