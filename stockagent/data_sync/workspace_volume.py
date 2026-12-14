"""Guard the E-backed Linux work volume; C services and D authority stay put.

The data-only WSL instance supplies an ext4 filesystem through WSL's shared
mount namespace. A native E identity, registered VHD location, fixed marker,
and actual mount must agree. Missing storage never creates a C fallback.
"""
from __future__ import annotations

import base64
from concurrent.futures import Future
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from copy import deepcopy
import json
import logging
import os
from pathlib import Path
import re
import stat
import subprocess
import threading
import time

from stockagent.data_sync.desync_snapshots import SnapshotError

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / "configs/data_sync/workspace_volume.json"
MARKER = ".stockagent-e-workspace.json"
ENROLLMENT = Path("/var/lib/stockagent/workspace-volume/enrollment.json")
CAPACITY_LEASE_DIRECTORY = Path('migration/provider-state-temporary-20261103/capacity-leases')
POWERSHELL = "/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe"
WSL = "/mnt/c/Windows/System32/wsl.exe"
FINLAB_FUTURES_CONTRACT = "finlab_futures_workspace_objects_v1"
FINLAB_FUTURES_ALIAS = ROOT / "data_finlab/intraday/objects/futures-workspace-v1"
FINLAB_FUTURES_ROLE = Path("downloads/finlab-futures-intraday-v1")
FINLAB_FUTURES_MARKER = ".stockagent-finlab-futures-workspace.json"
_NATIVE_PROBE_RETRY_AT = 0.0
_MIGRATION_SCRATCH = ContextVar('stockagent_migration_scratch', default=False)


class WorkspaceHeadroom(SnapshotError):
    def __init__(self, *, physical, guest, minimum, guest_minimum, growth):
        self.physical_available_bytes = physical
        self.guest_available_bytes = guest
        self.minimum_free_bytes = minimum
        self.guest_minimum_free_bytes = guest_minimum
        self.requested_growth_bytes = growth
        super().__init__('E workspace lacks physical/guest verification headroom')


def configuration(path=CONFIG):
    c = json.loads(Path(path).read_bytes())
    if (c.get("schema_version") != 1 or c.get("contract") != "penguin_e_pre_cold_workspace_v1"
            or c.get("authority_node_id") != "penguin" or c.get("physical_volume") != "E:"
            or c.get("cold_physical_volume") != "D:" or c.get("cold_root") != "/srv/stockagent-packed"
            or not re.fullmatch(r"[0-9a-f-]{36}", c.get("volume_id", ""))
            or not re.fullmatch(r"[A-Za-z][A-Za-z0-9-]+", c.get("distribution", ""))
            or c.get("install_location") != "E:\\StockAgent\\workspace"
            or c.get("shared_root") != "/mnt/wsl/stockagent-workspace"
            or c.get("mount_point") != "/srv/stockagent-workspace"
            or type(c.get("minimum_free_bytes")) is not int or c["minimum_free_bytes"] < 32 * 1024**3
            or "reclaim_margin_bytes" in c and (type(c["reclaim_margin_bytes"]) is not int
                or not 0 <= c["reclaim_margin_bytes"] <= c["minimum_free_bytes"])
            or "filesystem_reserved_bytes" in c and (
                type(c["filesystem_reserved_bytes"]) is not int
                or not 4*1024**3 <= c["filesystem_reserved_bytes"] <= min(32*1024**3, c["minimum_free_bytes"]//2)
                or c["filesystem_reserved_bytes"] % 4096)
            or "minute_image_ssd_cache" in c and type(c['minute_image_ssd_cache']) is not bool):
        raise SnapshotError("invalid E workspace enrollment configuration")
    return c


def marker(c):
    return {k: c[k] for k in ("schema_version", "contract", "authority_node_id",
                             "physical_volume", "volume_id", "distribution", "install_location")}


class _WorkspaceBridgeStartup(SnapshotError):
    def __init__(self, message, bridge):
        super().__init__(message)
        self.bridge = bridge


def native(script, *, request=None, timeout=60, retry_after=None):
    """Fixed script, JSON stdin, validated local WSL bridge; no shell values."""
    from stockagent.data_sync.windows_cold_io import _windows_process_environment, retryable_interop_startup
    environment = (_windows_process_environment(retry_after=retry_after) if retry_after
                   else _windows_process_environment())
    p = subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-EncodedCommand",
                        base64.b64encode(script.encode("utf-16le")).decode("ascii")],
                       input=json.dumps(request or {}).encode(), capture_output=True,
                       timeout=timeout, env=environment)
    if p.returncode:
        message = "native E workspace operation failed: " + p.stderr.decode("utf-8", "replace")[-1200:]
        if not p.stdout and retryable_interop_startup(p.stderr):
            raise _WorkspaceBridgeStartup(message, (environment or {}).get('WSL_INTEROP'))
        raise SnapshotError(message)
    return json.loads(p.stdout.decode("utf-8-sig"))


def _readonly_native(script, *, request, timeout=None):
    """Retry only known WSL startup failures of this read-only identity query.

    The general native() writer remains single-attempt. No cached free-space
    value, registry fallback, mount mutation or unverified bridge is admitted.
    """
    from stockagent.data_sync.windows_cold_io import NativeBridgeUnavailable
    options = {'timeout': timeout} if timeout is not None else {}
    for attempt in range(3):
        try:
            return native(script, request=request, **options)
        except subprocess.TimeoutExpired as error:
            raise WorkspaceMountProbeTimeout('Windows E volume identity', error.timeout) from error
        except NativeBridgeUnavailable as error:
            raise WorkspaceMountProbeTimeout('Windows E volume identity', timeout or 60) from error
        except _WorkspaceBridgeStartup as error:
            if attempt == 2:
                raise WorkspaceMountProbeTimeout('Windows E volume identity', timeout or 60) from error
            # Requalify the next bridge without throwing away a peer's valid
            # admission or retrying any native write.
            options['retry_after'] = error.bridge
            time.sleep(.1*(attempt+1))


def _reset_identity_queue():
    global _identity_lock, _measurement_turn, _pending_reads
    _identity_lock = threading.Lock()
    _measurement_turn = threading.Lock()
    _pending_reads = {}


_reset_identity_queue()
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_reset_identity_queue)


def native_identity(c=None):
    """Batch concurrent readers only *before* the next physical observation.

    Every reserve_write posts its own lease first. Requests arriving during a
    measurement must wait for the following one. No result survives a turn.
    """
    c = dict(c or configuration())
    key = tuple(c.get(k) for k in ('distribution', 'volume_id', 'disk_unique_id', 'install_location'))
    with _identity_lock:
        future = _pending_reads.get(key)
        leader = future is None
        if leader:
            future = _pending_reads[key] = Future()
    if not leader:
        return deepcopy(future.result(timeout=90))
    acquired = False
    try:
        acquired = _measurement_turn.acquire(blocking=False)
        if acquired and threading.active_count() > 1:
            # A burst of independent symbol writers often posts within a few
            # milliseconds. Avoid paying for two consecutive Windows startups.
            time.sleep(.005)
        elif not acquired:
            acquired = _measurement_turn.acquire(timeout=25)
        # Seal the waiting group before any I/O, including the fallback. A
        # follower can never join an already sampled generation.
        with _identity_lock:
            del _pending_reads[key]
        if not acquired:
            raise WorkspaceMountProbeTimeout('Windows E measurement queue', 25)
        result = _read_native_identity(c)
        future.set_result(deepcopy(result))
        return result
    except BaseException as error:
        with _identity_lock:
            if _pending_reads.get(key) is future:
                del _pending_reads[key]
        if not future.done():
            future.set_exception(error)
        raise
    finally:
        if acquired:
            _measurement_turn.release()


def _read_native_identity(c):
    global _NATIVE_PROBE_RETRY_AT
    from stockagent.data_sync.workspace_native_probe import read_identity
    value = None
    if time.monotonic() >= _NATIVE_PROBE_RETRY_AT:
        try:
            value = read_identity(c)
        except (OSError, ValueError, SnapshotError, subprocess.SubprocessError) as error:
            # The accelerator is optional. A lost user-profile executable must
            # not strand acquisition: use the original complete native guard,
            # never a cached capacity value. Bound retry after interop timeouts
            # so the next sampler can obtain a fresh legacy observation.
            _NATIVE_PROBE_RETRY_AT = time.monotonic() + 60
            logging.getLogger(__name__).warning('native_workspace_probe_unavailable error_type=%s',
                                                type(error).__name__)
    if value is None:
        value = _readonly_native(r"""$ErrorActionPreference='Stop';$ProgressPreference='SilentlyContinue'
$r=[Console]::In.ReadToEnd()|ConvertFrom-Json
$v=New-Object IO.DriveInfo('E:\')
Add-Type -TypeDefinition @'
using System;using System.Text;using System.Runtime.InteropServices;
public static class StockAgentEVolume {
 [DllImport("kernel32.dll",CharSet=CharSet.Unicode,SetLastError=true)]
 public static extern bool GetVolumeNameForVolumeMountPoint(string path,StringBuilder name,uint length);
}
'@
$guid=New-Object Text.StringBuilder 128
if(-not [StockAgentEVolume]::GetVolumeNameForVolumeMountPoint('E:\',$guid,128)){throw 'E volume GUID unavailable'}
$all=@(Get-ChildItem 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss'|Get-ItemProperty)
$matches=@($all|Where-Object {$_.DistributionName -eq $r.distribution})
$entry=$null
if($matches.Count -gt 1){throw 'duplicate distribution registration'}
if($matches.Count -eq 1){$entry=@{base_path=$matches[0].BasePath;version=$matches[0].Version}}
@{volume_id=$guid.ToString();filesystem=$v.DriveFormat;
  free_bytes=[long]$v.AvailableFreeSpace;size_bytes=[long]$v.TotalSize;registration=$entry}|ConvertTo-Json -Depth 5 -Compress
""", request={"distribution": c["distribution"]})
    if (c["volume_id"].lower() not in value["volume_id"].lower()
            or (value.get("disk_unique_id") is not None
                and value["disk_unique_id"].strip().lower() != c["disk_unique_id"].lower())
            or value["filesystem"] != "NTFS"):
        raise SnapshotError("E volume does not match its pinned NVMe identity")
    registration = value.get("registration")
    if registration:
        base = registration["base_path"].removeprefix("\\\\?\\").rstrip("\\")
        if base.lower() != c["install_location"].lower() or registration["version"] != 2:
            raise SnapshotError("data VHD is not registered at the fixed E location")
    return value


def wsl_command(c, arguments, *, timeout=120):
    from stockagent.data_sync.windows_cold_io import _windows_process_environment
    p = subprocess.run([WSL, *arguments], capture_output=True, timeout=timeout,
                       env=_windows_process_environment())
    def decode(value):
        return value.decode("utf-16le" if b"\x00" in value else "utf-8", "replace")
    if p.returncode:
        raise SnapshotError("data-only WSL operation failed: " + decode(p.stderr or p.stdout)[-1200:])
    return {"output": decode(p.stdout), "diagnostic": decode(p.stderr), "exit_code": p.returncode}


class WorkspaceMountProbeTimeout(subprocess.TimeoutExpired):
    """The mount or its Windows backing identity could not be sampled in time."""


def _mount_info(path):
    try:
        p = subprocess.run(["findmnt", "-J", "-T", str(path), "-o", "TARGET,SOURCE,FSTYPE,UUID"],
                           capture_output=True, text=True, check=True, timeout=15)
    except subprocess.TimeoutExpired as error:
        raise WorkspaceMountProbeTimeout(error.cmd, error.timeout) from error
    return json.loads(p.stdout)["filesystems"][0]


def check(*, physical=False, c=None):
    c = c or configuration()
    target, shared = Path(c["mount_point"]), Path(c["shared_root"])
    if target.is_symlink() or shared.is_symlink():
        raise SnapshotError("redirected E workspace mount")
    mount = _mount_info(target)
    if mount["target"] != str(target) or mount["fstype"] != "ext4" or not target.samefile(shared):
        raise SnapshotError("E workspace is not its enrolled shared ext4 mount")
    m = target / MARKER
    if m.is_symlink() or not m.is_file() or json.loads(m.read_bytes()) != marker(c):
        raise SnapshotError("E workspace identity marker differs")
    if ENROLLMENT.is_symlink() or not ENROLLMENT.is_file():
        raise SnapshotError("E workspace has no fixed local enrollment")
    enrollment = json.loads(ENROLLMENT.read_bytes())
    if (enrollment.get("marker") != marker(c) or not mount.get("uuid")
            or enrollment.get("filesystem_uuid") != mount["uuid"]):
        raise SnapshotError("E workspace filesystem UUID differs")
    value = {"state": "mounted", "mount_point": str(target), "filesystem_uuid": mount["uuid"],
             "physical_volume": "E:", "cold_physical_volume": "D:"}
    if physical:
        identity = native_identity(c)
        if not identity.get("registration"):
            raise SnapshotError("E data distribution registration disappeared")
        value["physical_free_bytes"] = identity["free_bytes"]
    return value


def guest_write_reserve(c, *, sealed_drain=False, filesystem=None):
    """Count protected ext4 blocks towards the guest floor for sealed drainage."""
    minimum = c['minimum_free_bytes']
    configured = c.get('filesystem_reserved_bytes', 0)
    if not sealed_drain or not configured:
        return minimum
    s = os.statvfs(c['mount_point']) if filesystem is None else filesystem
    protected = max(0, s.f_bfree - s.f_bavail) * s.f_frsize
    return minimum - min(configured, protected)


def catalog_write_reserve(c):
    """Leave the enrolled D migration's requested E workspace available after new writes."""
    minimum = c['minimum_free_bytes']
    if c.get('mount_point') != '/srv/stockagent-workspace':
        return minimum
    from stockagent.data_sync import packed_archive_headroom, packed_object_placement

    policy = packed_object_placement.load_policy()
    if (policy is None or policy['workspace_root'] != c['mount_point']
            or policy['cold_root'] != c.get('cold_root') or not packed_archive_headroom.single_cold_volume(policy)):
        return minimum
    request = packed_archive_headroom.workspace_request(policy)
    return max(minimum, request['available_bytes']) if request else minimum


@contextmanager
def migration_scratch(enabled=True):
    """Scope the migration's temporary allocations to its original writer."""
    token = _MIGRATION_SCRATCH.set(enabled)
    try:
        yield
    finally:
        _MIGRATION_SCRATCH.reset(token)


def scratch_write_reserve(c, *, migration=False):
    if ((migration or _MIGRATION_SCRATCH.get()) and c.get('mount_point') == '/srv/stockagent-workspace'
            and c.get('filesystem_reserved_bytes')):
        from stockagent.data_sync.local_migration_window import active

        if active():
            # E has an independently enrolled filesystem recovery reserve.
            # Keep the same margin on its backing volume and measure guest
            # space using f_bavail, which already excludes ext4 reserved blocks.
            return c['filesystem_reserved_bytes']
    return catalog_write_reserve(c)


@contextmanager
def reserve_write(growth_bytes, *, key, c=None, minimum_free_bytes=0, timeout_seconds=2,
                  migration=False):
    """Charge new E allocations to the shared ledger until the write closes."""
    from stockagent.data_sync.completed_forward_capacity import (
        CONTROL_HEADROOM_BYTES, CapacityDeferred, reserve_capacity,
    )

    c = c or configuration()
    check(c=c)
    workspace = Path(c['mount_point'])
    controls = workspace / CAPACITY_LEASE_DIRECTORY
    if controls.resolve() != controls:
        raise CapacityDeferred('redirected_workspace_reservations')
    controls.mkdir(mode=0o700, parents=True, exist_ok=True)
    if controls.stat().st_dev != workspace.stat().st_dev:
        raise CapacityDeferred('workspace_reservations_on_other_filesystem')
    floor = max(minimum_free_bytes, scratch_write_reserve(c, migration=migration))
    with ExitStack() as held:
        try:
            lease = held.enter_context(reserve_capacity(controls, key=key, maximum_growth_bytes=growth_bytes,
                capacity_bytes=2**63-1, minimum_free_bytes=floor, timeout_seconds=timeout_seconds))
            # Probe the backing drive after posting the lease. Later writers
            # charge this request even while the native probe is in flight.
            identity = native_identity(c)
            if not identity.get('registration'):
                raise SnapshotError('E data distribution registration disappeared')
            available = identity['free_bytes']
            required = growth_bytes + lease['control_bytes'] + lease['other_reserved_growth_bytes']
            if available < floor + required:
                raise CapacityDeferred('source_workspace_backing_headroom_exhausted', available_bytes=available,
                                       minimum_free_bytes=floor, reserved_and_requested_growth_bytes=required)
        except CapacityDeferred as error:
            error.details['requested_growth_bytes'] = growth_bytes + CONTROL_HEADROOM_BYTES
            raise
        yield lease


def observed_reserved_growth(c, *, timeout_seconds=2.0):
    """Read the existing E ledger without creating a namespace or reaping a lease."""
    from stockagent.data_sync.completed_forward_capacity import capacity_status

    workspace = Path(c['mount_point'])
    controls = workspace / CAPACITY_LEASE_DIRECTORY
    if (not workspace.is_absolute() or controls.resolve(strict=True) != controls
            or controls.stat().st_dev != workspace.stat().st_dev
            or not stat.S_ISREG((controls/'.namespace-capacity.lock').lstat().st_mode)):
        raise SnapshotError('workspace reservation ledger unavailable')
    return capacity_status(controls, timeout_seconds=timeout_seconds)['reserved_growth_bytes']


def catalog_reclaim_target(minimum, *, datasets=None):
    """Fund the next measured historical batch above the ordinary E floor."""
    if datasets is None:
        from scripts.run_private_subset_reuse_queue import _current_operation
        from stockagent.data_sync.dataset_migration import MIGRATION_OPERATIONS

        try:
            _, current = _current_operation(MIGRATION_OPERATIONS.parent)
            datasets = current['datasets']
        except (KeyError, OSError, ValueError, SnapshotError):
            return minimum
    target = minimum
    for row in datasets.values():
        if (not isinstance(row, dict) or row.get('state') != 'waiting_retry'
                or row.get('freshness_refresh') or row.get('snapshot_id')):
            continue
        capacity = row.get('E_capacity_wait')
        if not isinstance(capacity, dict):
            continue
        floor = capacity.get('minimum_free_bytes')
        growth = capacity.get('requested_growth_bytes', capacity.get('reserved_and_requested_growth_bytes'))
        if all(type(value) is int and 0 < value < 2**62 for value in (floor, growth)):
            # The original catalog schedules one source batch at a time. Its
            # recorded other writers' reservations are not permanent demand.
            target = max(target, max(minimum, floor) + growth)
    return target


def background_write_reserve(c):
    """Leave the next measured catalog batch available to its original owner."""
    floor = catalog_write_reserve(c)
    return catalog_reclaim_target(floor) if c.get('mount_point') == '/srv/stockagent-workspace' else floor


def admit(required_bytes=0, *, c=None, sealed_drain=False, migration=False):
    c = c or configuration()
    if type(required_bytes) is not int or required_bytes < 0:
        raise SnapshotError("invalid E workspace write estimate")
    value = check(physical=True, c=c)
    s = os.statvfs(c["mount_point"])
    value["filesystem_available_bytes"] = s.f_bavail * s.f_frsize
    # An already sealed return has its own bounded drainage allowance. Fresh
    # payloads and disposable indexes compete for the same operator headroom.
    floor = scratch_write_reserve(c, migration=migration)
    guest_floor = floor
    if sealed_drain and floor >= c['minimum_free_bytes']:
        floor = c['minimum_free_bytes']
        guest_floor = guest_write_reserve(c, sealed_drain=True, filesystem=s)
    if (value["physical_free_bytes"] < required_bytes + floor
            or value["filesystem_available_bytes"] < required_bytes + guest_floor):
        raise WorkspaceHeadroom(physical=value['physical_free_bytes'], guest=value['filesystem_available_bytes'],
            minimum=floor, guest_minimum=guest_floor, growth=required_bytes)
    return value


def admit_relocation(required_bytes=0):
    """Resume a migration after a transient read-only WSL interop failure."""
    from stockagent.data_sync.windows_cold_io import retryable_interop_startup

    delays = (0, 1, 3, 8)
    for attempt, delay in enumerate(delays):
        if delay:
            time.sleep(delay)
        try:
            return admit(required_bytes)
        except SnapshotError as error:
            # Capacity/identity failures never retry here. Every successful
            # admission is a new physical and guest observation, not a cache.
            if attempt == len(delays)-1 or not retryable_interop_startup(str(error).encode()):
                raise


def check_finlab_futures(*, physical=False, c=None):
    """Validate the fixed receipt-compatible alias before future E writes.

    A bind mount keeps the existing relative receipt namespace, but must not
    hide existing files or silently turn into a C directory after E disappears.
    This check does not migrate old data or itself authorize a source call.
    """
    c = c or configuration()
    result = check(physical=physical, c=c)
    source = Path(c["mount_point"]) / FINLAB_FUTURES_ROLE
    target = FINLAB_FUTURES_ALIAS
    try:
        valid = (source.resolve(strict=True) == source and target.resolve(strict=True) == target
                 and not source.is_symlink() and not target.is_symlink() and source.is_dir()
                 and target.is_dir() and target.samefile(source)
                 and _mount_info(target)['target'] == str(target))
    except OSError:
        valid = False
    if not valid:
        raise SnapshotError("FinLab futures workspace alias is absent or redirected")
    identity = source / FINLAB_FUTURES_MARKER
    expected = {"contract": FINLAB_FUTURES_CONTRACT, "volume_id": c["volume_id"],
                "source": str(source), "target": str(target)}
    if identity.is_symlink() or not identity.is_file() or json.loads(identity.read_bytes()) != expected:
        raise SnapshotError("FinLab futures workspace identity differs")
    return {**result, "contract": FINLAB_FUTURES_CONTRACT, "source": str(source),
            "target": str(target)}


def path(kind, *, create=False):
    if kind not in {"downloads", "increments", "build", "verify", "restore", "transport", "migration"}:
        raise SnapshotError("unregistered E workspace role")
    c = configuration()
    check(c=c)
    value = Path(c["mount_point"]) / kind
    if value.is_symlink():
        raise SnapshotError("redirected E workspace role")
    if create:
        value.mkdir(mode=0o700, exist_ok=True)
    return value


def demand_archive_root(cold: Path, *, create=False):
    """Local reader leases for an enrolled D archive, separated by source authority."""
    from stockagent.data_sync import packed_object_placement as placement
    from stockagent.data_sync.packed_archive_headroom import single_cold_volume
    domains = {placement.AUTHORITY: 'public', placement.AUTHORITY/'.local-state/private-history': 'private'}
    domain = domains.get(Path(cold).absolute())
    if domain is None:
        return None
    policy = placement.load_policy()
    if policy is None or not single_cold_volume(policy):
        return None
    parent = path('restore', create=create)/'packed-releases'
    target = parent/domain
    if target.resolve() != target:
        raise SnapshotError('on-demand archive workspace is redirected')
    if create:
        for directory in (parent, target):
            directory.mkdir(mode=0o700, exist_ok=True)
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise SnapshotError('on-demand archive workspace must be private')
    return target
