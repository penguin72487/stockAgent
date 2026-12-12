"""Read-only fleet storage telemetry, outside the HTTP and acquisition paths.

Capacity is cheap and sampled every minute. A single low-priority worker runs
bounded GNU du censuses independently; it never hashes payload, deletes files,
opens databases, imports a model, or treats a directory name as retirement proof.
The published projection contains neither connection details nor absolute paths.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout, wait as wait_futures
import contextlib
import copy
from datetime import datetime, time as datetime_time, timezone
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import tempfile
from threading import Lock, Timer
import time
from zoneinfo import ZoneInfo

from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.storage_progress import MAX_METADATA_BYTES as OPERATION_METADATA_LIMIT
from stockagent.data_sync.storage_progress import public_status as public_operations
from stockagent.data_sync.storage_progress import metadata as operation_metadata
from stockagent.data_sync.storage_runtime import REMOTE_RUNTIME, public_status as public_runtime

CONTRACT = "stockagent.storage_monitor.v1"
VOLUMES = {
    "penguin-wsl": ("penguin", "C 槽 WSL 服務磁碟", "程式、服務、帳本、資料庫與控制索引"),
    "penguin-c": ("penguin", "Windows C 槽", "Windows 系統與應用程式"),
    "penguin-d": ("penguin", "Windows D 槽 · 本機備份", "不可變備份與既有固定版本；還原驗收分開計算"),
    "penguin-e": ("penguin", "Windows E 槽 · NVMe 資料磁碟", "來源資料、增量及工作區的實體儲存"),
    "penguin-workspace": ("penguin", "E 槽 Linux 資料卷", "來源資料、下載、整理與驗證；容量包含在 E 槽內"),
    "vastai1T-disk": ("vastai1T", "Vast 工作磁碟", "遠端訓練；實例回收後不保證留存"),
    "lab203-disk": ("lab203", "lab203 中繼磁碟", "封閉批次、備份與還原暫存"),
    "nas-disk": ("nas", "NAS 歸檔磁碟", "不可變歸檔與加密備份；共享磁碟使用量包含其他使用者"),
}
NODE_LABELS = {"penguin": "Penguin 本機", "vastai1T": "Vast 遠端訓練", "lab203": "lab203 備份中繼", "nas": "NAS 歸檔"}
KINDS = {"project", "source", "cache", "runtime", "materialized", "control", "cold", "results", "other"}
NUMBER_FIELDS = ("total_bytes", "used_bytes", "free_bytes", "available_bytes", "reserved_free_bytes")
MAX_SNAPSHOT_BYTES = 8 * 1024**2
CAPACITY_HISTORY_CONTRACT = "stockagent.storage_capacity_daily_history.v1"
CAPACITY_HISTORY_DAYS = 120
RETIREMENT_WAVE_LOCK = Path('/run/lock/stockagent-wsl-retirement-wave-scheduler.lock')
DATASET_VERSION_OWNER_DIRECTORY = Path('/var/lib/stockagent/lakehouse-control/dataset-versions')
CENSUS_PRIORITY_POLL_SECONDS = 5.0


def utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def epoch(value) -> float | None:
    try:
        parsed = datetime.fromisoformat(value)
        return parsed.timestamp() if parsed.tzinfo is not None else None
    except (ValueError, TypeError, OverflowError):
        return None


def nonnegative(value):
    return value if type(value) is int and 0 <= value <= 2**53 - 1 else None


def read_snapshot(path: Path) -> dict:
    """Bounded, regular local metadata only; absent is unknown, never zero."""
    from stockagent.service_layout import canonical_service_path
    path = canonical_service_path(path)
    if any(part.is_symlink() for part in (path, *path.parents)):
        raise ValueError("redirected_snapshot")
    with path.open("rb") as stream:
        raw = stream.read(MAX_SNAPSHOT_BYTES + 1)
    if len(raw) > MAX_SNAPSHOT_BYTES:
        raise ValueError("snapshot_too_large")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("snapshot_not_object")
    return value


def capacity(path: str, expected_filesystem: str | None = None) -> dict:
    """Fence mount identity before/after statvfs; do not descend any directory."""
    try:
        before = os.stat(path)
        mounted = subprocess.run(["findmnt", "-J", "-T", path, "-o", "TARGET,FSTYPE"],
            capture_output=True, text=True, timeout=5, check=True)
        mount = json.loads(mounted.stdout)["filesystems"][0]
        if expected_filesystem and mount["fstype"] != expected_filesystem:
            raise ValueError("mount_mismatch")
        space = os.statvfs(path)
        if os.stat(path).st_dev != before.st_dev:
            raise ValueError("mount_changed")
        return {"state": "measured", "observed_at_utc": utc(), "source": "statvfs",
            "total_bytes": space.f_blocks * space.f_frsize,
            "used_bytes": (space.f_blocks - space.f_bfree) * space.f_frsize,
            "free_bytes": space.f_bfree * space.f_frsize,
            "available_bytes": space.f_bavail * space.f_frsize,
            "reserved_free_bytes": (space.f_bfree - space.f_bavail) * space.f_frsize}
    except (OSError, ValueError, KeyError, IndexError, subprocess.SubprocessError) as exc:
        return {"state": "unavailable", "error_code": type(exc).__name__, "attempted_at_utc": utc()}


REMOTE_CAPACITY = """import json,os,datetime
s=os.statvfs('/')
capacity={'state':'measured','observed_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'source':'ssh_statvfs','total_bytes':s.f_blocks*s.f_frsize,'used_bytes':(s.f_blocks-s.f_bfree)*s.f_frsize,'free_bytes':s.f_bfree*s.f_frsize,'available_bytes':s.f_bavail*s.f_frsize,'reserved_free_bytes':(s.f_bfree-s.f_bavail)*s.f_frsize}
""" + REMOTE_RUNTIME + "\ncapacity['runtime']=runtime\nprint(json.dumps(capacity))\n"


def ssh_prefix(config: dict) -> list[str]:
    """Only the operator-enrolled target/key; no aliases, prompt or host enrollment."""
    target = os.environ.get(config["target_env"], "")
    port = os.environ.get(config["port_env"], "")
    identity = os.environ.get(config["identity_env"], "")
    fallback = config.get("fallback_identity_env")
    if not identity and isinstance(fallback, str):
        identity = os.environ.get(fallback, "")
    if (not re.fullmatch(r"[A-Za-z0-9_.-]+@[A-Za-z0-9_.:-]+", target)
            or not port.isdigit() or not 1 <= int(port) <= 65535 or not Path(identity).is_file()):
        raise ValueError("remote_not_enrolled")
    return ["ssh", "-T", "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=yes",
            "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=2", "-i", identity, "-p", port, target]


def remote_capacity(config: dict) -> dict:
    """Reuse the enrolled probe; retry one transient SSH reset within 15 s."""
    deadline = time.monotonic() + 15
    try:
        command = ssh_prefix(config) + ["python3 -c " + shlex.quote(REMOTE_CAPACITY)]
        for attempt in range(2):
            result = subprocess.run(command, capture_output=True, text=True,
                                    timeout=max(.1, deadline - time.monotonic()))
            if result.returncode:
                transient = result.returncode == 255 and any(text in result.stderr for text in
                    ('Connection reset by peer', 'kex_exchange_identification: read: Connection reset'))
                if attempt == 0 and transient and deadline - time.monotonic() > 1:
                    time.sleep(.25)
                    continue
                raise subprocess.CalledProcessError(result.returncode, command)
            value = json.loads(result.stdout)
            if not valid_capacity(value):
                raise ValueError("invalid_remote_capacity")
            return value
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        return {"state": "unavailable", "error_code": type(exc).__name__, "attempted_at_utc": utc()}


def valid_capacity(value: dict) -> bool:
    if not isinstance(value, dict):
        return False
    total, used, free = (nonnegative(value.get(key)) for key in NUMBER_FIELDS[:3])
    return (total is not None and total > 0 and used is not None and free is not None
            and used + free == total and epoch(value.get("observed_at_utc")) is not None
            and all(nonnegative(value.get(key)) is not None for key in NUMBER_FIELDS)
            and value["available_bytes"] <= free
            and value["reserved_free_bytes"] == free - value["available_bytes"])


def windows_capacity() -> dict:
    """Native capacities and the current distro's backing drive; no file walk."""
    from stockagent.data_sync.windows_cold_io import _windows_process_environment
    # EncodedCommand carries a fixed script; the distro name is a JSON value,
    # never interpolated as PowerShell or shell syntax.
    import base64
    script = r"""$ErrorActionPreference='Stop'
$ProgressPreference='SilentlyContinue'
$request=[Console]::In.ReadToEnd() | ConvertFrom-Json
$disks=@(Get-PSDrive -PSProvider FileSystem | Where-Object {$_.Name -in @('C','D','E')} | ForEach-Object {
  @{drive=$_.Name;used_bytes=[long]$_.Used;free_bytes=[long]$_.Free}
})
$registered=@(Get-ChildItem 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss' -ErrorAction SilentlyContinue | Get-ItemProperty)
$parents=@($registered | Where-Object {$_.DistributionName -eq $request.distribution} | ForEach-Object {
  $base=$_.BasePath -replace '^\\\?\\',''
  if($base -match '^([CDE]):\\'){$Matches[1]}
})
$allocations=@()
try {
  Add-Type -TypeDefinition @'
using System;using System.Runtime.InteropServices;using System.ComponentModel;
public static class StockAgentAllocatedSize {
 [DllImport("kernel32.dll",CharSet=CharSet.Unicode,SetLastError=true,ExactSpelling=true)]
 private static extern uint GetCompressedFileSizeW(string path,out uint high);
 public static ulong Read(string path) {
  uint high;uint low=GetCompressedFileSizeW(path,out high);int error=Marshal.GetLastWin32Error();
  if(low==uint.MaxValue && error!=0)throw new Win32Exception(error);
  return ((ulong)high<<32)|low;
 }
}
'@
  foreach($disk in $disks){
    $total=[long]0;$current=[long]0;$count=0;$currentCount=0;$complete=$true
    foreach($distro in $registered){
      if($distro.Version -ne 2){continue}
      $base=$distro.BasePath -replace '^\\\?\\',''
      if($base -notmatch ('^'+$disk.drive+':\\')){continue}
      $count++
      try {
        $leaf=if($distro.VhdFileName){[string]$distro.VhdFileName}else{'ext4.vhdx'}
        if($leaf -notmatch '^[^\\/:]+\.vhdx$'){throw 'invalid_vhd_leaf'}
        $file=Get-Item -LiteralPath (Join-Path $base $leaf) -Force
        if($file.PSIsContainer -or ($file.Attributes -band [IO.FileAttributes]::ReparsePoint)){throw 'redirected_vhd'}
        $bytes=[long][StockAgentAllocatedSize]::Read($file.FullName)
        $total+=$bytes
        if($distro.DistributionName -eq $request.distribution){$current+=$bytes;$currentCount++}
      }catch{$complete=$false}
    }
    $allocations+=@{drive=$disk.drive;complete=$complete;distribution_count=$count;
      current_distribution_count=$currentCount;current_distribution_allocated_bytes=$current;
      all_distributions_allocated_bytes=$total}
  }
}catch{$allocations=@()}
@{disks=$disks;backing_drives=$parents;wsl_allocations=$allocations} | ConvertTo-Json -Compress -Depth 5
"""
    try:
        env = _windows_process_environment()
        if env is None:
            return {}
        from stockagent.data_sync.windows_cold_io import POWERSHELL
        result = subprocess.run([POWERSHELL, "-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand",
            base64.b64encode(script.encode("utf-16le")).decode()],
            input=json.dumps({"distribution": os.environ.get("WSL_DISTRO_NAME", "")}).encode(),
            capture_output=True, timeout=10, env=env, check=True)
        value = json.loads(result.stdout.decode("utf-8-sig"))
        measured = {}
        for row in value["disks"]:
            if row.get("drive") not in {"C", "D", "E"} or any(nonnegative(row.get(k)) is None for k in ("used_bytes", "free_bytes")):
                raise ValueError("invalid_native_volume")
            measured["penguin-" + row["drive"].lower()] = {"state": "measured", "observed_at_utc": utc(), "source": "native_windows",
                "total_bytes": row["used_bytes"] + row["free_bytes"], "used_bytes": row["used_bytes"],
                "free_bytes": row["free_bytes"], "available_bytes": row["free_bytes"], "reserved_free_bytes": 0}
        for row in value.get('wsl_allocations', []):
            identity = 'penguin-' + str(row.get('drive', '')).lower()
            if identity in measured:
                measured[identity]['wsl_allocation'] = row
        drives = set(value.get("backing_drives", []))
        if len(drives) == 1 and drives <= {"C", "D", "E"}:
            measured["contained_in"] = "penguin-" + next(iter(drives)).lower()
        return measured
    except (OSError, ValueError, KeyError, TypeError, SnapshotError, subprocess.SubprocessError):
        return {}


def windows_wsl_accounting(capacity: dict) -> dict:
    """Separate existing VHD allocation from free growth; never credit it as free."""
    raw = capacity.get('wsl_allocation')
    unknown = {'state': 'unknown'}
    if (not isinstance(raw, dict) or raw.get('complete') is not True
            or raw.get('current_distribution_count') != 1):
        return unknown
    keys = ('distribution_count', 'current_distribution_allocated_bytes',
            'all_distributions_allocated_bytes')
    if any(nonnegative(raw.get(key)) is None for key in keys):
        return unknown
    used, free = (nonnegative(capacity.get(key)) for key in ('used_bytes', 'available_bytes'))
    current, total = (raw[key] for key in keys[1:])
    if used is None or free is None or not 1 <= raw['distribution_count'] <= 128 or not 0 < current <= total <= used:
        return unknown
    return {'state': 'measured', 'current_wsl_allocated_bytes': current,
            'other_wsl_allocated_bytes': total-current, 'windows_and_other_used_bytes': used-total,
            'physical_free_bytes': free, 'current_wsl_capacity_ceiling_bytes': current+free,
            'basis': 'registered_vhd_physical_allocations_plus_host_free',
            'capacity_ceiling_includes_existing_allocation': True}


def guarded_volume(volume: dict) -> dict:
    """Receiver observations use the backup owner's exact CIFS identity guard."""
    if volume["id"] != "nas-disk":
        if volume['id'] == 'penguin-workspace':
            from stockagent.data_sync.workspace_volume import check
            check()
        return volume
    from stockagent.data_sync.nas_target import NasTarget
    from stockagent.data_sync.packed_backup import mounted_volume
    nas = NasTarget(Path(volume["nas_configuration"]))
    _, fstype, source = mounted_volume(nas.mount_point)
    if (fstype != "cifs" or source.casefold() != nas.source.casefold() or not nas.user_directory.is_dir()
            or any(p.is_symlink() for p in (nas.mount_point, *nas.mount_point.parents))):
        raise ValueError("nas_mount_guard_failed")
    # Monitoring must still report low capacity, including below the write
    # reserve. The normal NasTarget.check write-admission gate stays unchanged.
    return {**volume, "path": str(nas.user_directory), "filesystem": "cifs", "roots": [
        {"path": str(nas.user_directory), "label": "StockAgent 授權歸檔目錄", "kind": "cold"}]}


def retain_observation(previous: dict, current: dict) -> dict:
    if current.get("state") == "unavailable" and epoch(previous.get("observed_at_utc")) is not None:
        return {**previous, "state": "unavailable", "error_code": current.get("error_code"),
                "attempted_at_utc": current.get("attempted_at_utc")}
    return current


def receipt_capacities(root: Path) -> dict:
    """Existing paired readiness is evidence of free bytes, not NAS total/usage."""
    result = {}
    try:
        from scripts.backup_delivery_receipt import valid_signature, READY, READY_FIELDS
        value = read_snapshot(root / "readiness.json")
        valid_signature(value, READY, fields=READY_FIELDS)
        if (value.get("nas_mount_guard_verified") is not True or value.get("runtime_lock_verified") is not True
                or value.get("single_owner_verified") is not True or epoch(value.get("observed_at_utc")) is None):
            raise ValueError("unverified_readiness")
        for volume, key in (("nas-disk", "nas_free_bytes"), ("lab203-disk", "ingress_free_bytes")):
            if nonnegative(value.get(key)) is None:
                raise ValueError("invalid_readiness_capacity")
            result[volume] = {"state": "partial", "observed_at_utc": value["observed_at_utc"],
                              "source": "paired_backup_readiness", "available_bytes": value[key]}
    except (OSError, ValueError, KeyError, TypeError):
        pass
    # A separate observer receipt does not change the strict backup admission ABI.
    try:
        telemetry = receiver_snapshot(root)
        for row in telemetry.get("volumes", []):
            if row.get("id") in {"lab203-disk", "nas-disk"} and valid_capacity(row.get("capacity") or {}):
                result[row["id"]] = row["capacity"]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return result


def receiver_snapshot(root: Path) -> dict:
    from scripts.backup_delivery_receipt import valid_signature, READY, READY_FIELDS
    ready = read_snapshot(root / "readiness.json")
    valid_signature(ready, READY, fields=READY_FIELDS)
    value = read_snapshot(root / "storage-status.json")
    valid_signature(value, CONTRACT)
    if (value.get("observer_node_id") != "lab203" or value.get("pairing") != {
            k: ready[k] for k in ("producer_device_id", "receiver_device_id", "repository_id")}):
        raise ValueError("foreign_storage_receipt")
    return value


def receipt_classifications(root: Path) -> dict:
    try:
        return {row["id"]: row["classification"] for row in receiver_snapshot(root).get("volumes", [])
                if row.get("id") in {"lab203-disk", "nas-disk"} and isinstance(row.get("classification"), dict)}
    except (OSError, ValueError, KeyError, TypeError):
        return {}


def clean_label(value: str) -> str:
    # No absolute paths or control characters in the browser projection.
    return re.sub(r"[\x00-\x1f\x7f\ud800-\udfff]", "�", str(value))[:140]


def classify_name(name: str, inherited="other") -> str:
    if name.startswith("data_"):
        return "source"
    if name in {"cache", ".cache", "benchmarks", "benchmark", "tmp", "scratch", "training_cache"}:
        return "cache"
    if name in {"training_prepared", "prepared", "features", "panels"} or name.startswith("research_dataset"):
        return "materialized"
    if name in {"live", "runtime", "service_data", "stockagent-live", "discord_bot"}:
        return "runtime"
    if name in {"markets", "ablations", "datasets", "checkpoints", "results"}:
        return "results"
    if name in {"operations", "data_quality", "catalog", "receipts", "state"}:
        return "control"
    return inherited


def resolve_roots(config: dict, repo: Path) -> list[dict]:
    roots = [{**row, "path": str(row["path"]).replace("{repo}", str(repo))} for row in config.get("roots", [])]
    if config.get("discover_prefix"):
        with os.scandir(config["path"]) as entries:
            for index, entry in enumerate(entries):
                if index >= 4096:
                    raise ValueError("root_discovery_limit")
                if entry.name.startswith(config["discover_prefix"]) and entry.is_dir(follow_symlinks=False):
                    roots.append({"path": entry.path, "label": entry.name, "kind": "cold"})
    if config.get("discover_worktrees"):
        with os.scandir(repo.parent) as entries:
            for index, entry in enumerate(entries):
                if index >= 4096:
                    raise ValueError("root_discovery_limit")
                if entry.name.startswith(repo.name + "-") and entry.is_dir(follow_symlinks=False):
                    roots.append({"path": entry.path, "label": entry.name, "kind": "project"})
    for parent in config.get("discover_project_parents", []):
        device = os.stat(config["path"]).st_dev
        with os.scandir(parent["path"]) as entries:
            for index, entry in enumerate(entries):
                if index >= 4096:
                    raise ValueError("root_discovery_limit")
                if (entry.name.startswith(parent["prefix"]) and entry.is_dir(follow_symlinks=False)
                        and entry.stat(follow_symlinks=False).st_dev == device):
                    roots.append({"path": entry.path, "label": entry.name, "kind": "other"})
    unique = []
    for row in sorted(roots, key=lambda r: (len(Path(r["path"]).parts), r["path"])):
        path = Path(row["path"])
        from stockagent.data_sync import working_set_policy
        if (path == working_set_policy.C_ROOT_VIEW
                and path.exists() and path.samefile(working_set_policy.C_REFERENCE_ROOT)):
            # Nonrecursive retirement view of the same C home inodes, not a
            # second store. Scanning it repeats all SDK metadata and competes
            # with the source index that is required for actual reclamation.
            continue
        if any(path == Path(r["path"]) or Path(r["path"]) in path.parents for r in unique):
            continue
        if path.is_dir() and not path.is_symlink():
            unique.append(row)
    return unique


def du_command(roots: list[dict], depth: int) -> list[str]:
    # One invocation per filesystem deduplicates hardlinks across all its roots.
    return ["nice", "-n", "19", "ionice", "-c", "3", "du", "-x", "-B1", "--null",
            "--max-depth=" + str(depth), "--", *(row["path"] for row in roots)]


def census_root_order(roots: list[dict], previous: dict | None) -> list[dict]:
    """Prior bytes are scheduling hints only, never a current measurement.

    Visit unmeasured roots before the known giant tree that exhausted the last
    deadline. Keep one du invocation and parse with the original root IDs.
    Ambiguous labels are not usable hints; ordering cannot expand scan scope.
    """
    hints = {}
    tree = previous.get('tree', []) if isinstance(previous, dict) else []
    for row in tree if isinstance(tree, list) else []:
        if not isinstance(row, dict):
            continue
        label = row.get('label')
        if isinstance(label, str):
            hints.setdefault(label, []).append(nonnegative(row.get('allocated_bytes')))

    def key(row):
        values = hints.get(clean_label(row['label']), [])
        amount = values[0] if len(values) == 1 else None
        return (amount is not None, amount or 0, row['path'])

    return sorted(roots, key=key)


def census_fingerprint(config: dict, volume: dict, remote: dict | None) -> str:
    scope = {"version": 3, "volume": volume, "depth": config["classification_depth"]}
    if volume.get('id') in {'penguin-wsl', 'penguin-workspace'}:
        options = config.get('operations', {})
        path = options.get('provider_workspace_registry') if isinstance(options, dict) else None
        placement = operation_metadata(Path(path)) if isinstance(path, str) else {}
        if placement.get('contract') == 'temporary_provider_e_workspace_v1':
            providers = placement.get('providers')
            if isinstance(providers, dict) and not set(providers) - {'finlab', 'finmind', 'tej'}:
                scope['provider_workspace_layout'] = {name: {k: entry.get(k) for k in
                    ('state', 'alias', 'destination', 'backup', 'filesystem_uuid')}
                    for name, entry in providers.items() if isinstance(entry, dict)}
    if remote:
        scope["enrolled_remote"] = [os.environ.get(remote[key], "") for key in ("target_env", "port_env")]
    return hashlib.sha256(json.dumps(scope, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def parse_du(raw: bytes, roots: list[dict], *, max_children: int = 128, allow_missing=False,
             partial_output=False) -> dict:
    nodes = {}
    root_paths = [Path(row["path"]) for row in roots]
    root_indices = {path: index for index, path in enumerate(root_paths)}
    if len(root_indices) != len(root_paths) or any(
            ancestor in root_indices for root in root_paths for ancestor in root.parents):
        raise ValueError("ambiguous_du_root")

    def owner_of(path):
        # Roots are disjoint. Walk each short ancestor chain once rather than
        # constructing it separately for every registered root and record.
        for ancestor in (path, *path.parents):
            index = root_indices.get(ancestor)
            if index is not None:
                return index, ancestor
        raise ValueError("ambiguous_du_root")

    for record in raw.split(b"\0"):
        if not record:
            continue
        amount, separator, path_bytes = record.partition(b"\t")
        if not separator or not amount.isdigit():
            raise ValueError("invalid_du_record")
        path = Path(os.fsdecode(path_bytes))
        owner, root = owner_of(path)
        if path in nodes:
            raise ValueError("ambiguous_du_root")
        relative = path.relative_to(root)
        nodes[path] = {"id": f"r{owner}/" + relative.as_posix(), "label": clean_label(path.name),
                       "allocated_bytes": int(amount), "kind": "other", "children": []}
    if partial_output:
        # du prints a directory only after walking it. Preserve completed
        # disjoint subtrees when timeout occurs before their root record.
        # Missing ancestors contain measured lower bounds, never false totals.
        completed_paths = set(nodes)
        for path in list(completed_paths):
            index, owner = owner_of(path)
            parent = path.parent
            while path != owner and parent not in nodes:
                relative = parent.relative_to(owner)
                nodes[parent] = {"id": f"r{index}/" + relative.as_posix(), "label": clean_label(parent.name),
                    "allocated_bytes": 0, "allocated_bytes_is_lower_bound": True, "kind": "other", "children": []}
                if parent == owner:
                    break
                parent = parent.parent
    deepest_first = sorted(nodes, key=lambda p: len(p.parts), reverse=True)
    if partial_output:
        for path in deepest_first:
            if path.parent in nodes and nodes[path.parent].get("allocated_bytes_is_lower_bound"):
                nodes[path.parent]["allocated_bytes"] += nodes[path]["allocated_bytes"]
    inconsistent = False
    for path in deepest_first:
        if path.parent in nodes:
            nodes[path.parent]["children"].append(nodes[path])
    def finish(node, inherited):
        nonlocal inconsistent
        node["kind"] = classify_name(node["label"], inherited)
        children = sorted(node["children"], key=lambda n: (-n["allocated_bytes"], n["label"]))
        amount = sum(child["allocated_bytes"] for child in children)
        inconsistent |= amount > node["allocated_bytes"]
        for child in children:
            finish(child, node["kind"])
        if len(children) > max_children:
            kept = children[:max_children]
            kept.append({"id": node["id"] + "/@other", "label": f"其餘 {len(children) - max_children} 個目錄",
                         "allocated_bytes": sum(n["allocated_bytes"] for n in children[max_children:]),
                         "allocated_bytes_is_lower_bound": any(n.get("allocated_bytes_is_lower_bound") for n in children[max_children:]),
                         "kind": node["kind"], "children": [], "folded_directories": len(children) - max_children})
            children = kept
        node["children"] = children
        node["direct_or_unexpanded_bytes"] = max(0, node["allocated_bytes"] - amount)
    tree = []
    missing = 0
    for i, root in enumerate(root_paths):
        if root not in nodes:
            if not allow_missing:
                raise ValueError("du_omitted_root")
            missing += 1
            continue
        node = nodes[root]
        node["label"] = clean_label(roots[i]["label"])
        finish(node, roots[i].get("kind", "other"))
        tree.append(node)
    if not tree:
        raise ValueError("du_omitted_all_roots")
    return {"tree": sorted(tree, key=lambda n: -n["allocated_bytes"]), "missing_roots": missing,
            "roots_total": len(roots),
            "roots_completed": sum(not node.get('allocated_bytes_is_lower_bound') for node in tree),
            "allocated_bytes": sum(node["allocated_bytes"] for node in tree),
            "allocated_bytes_is_lower_bound": partial_output or missing > 0,
            "concurrent_change_detected": inconsistent,
            "metric": "allocated_bytes_hardlinks_counted_once_per_scan",
            "scope": "registered_project_roots_only", "reclaimable_bytes": None}


class CensusProgress:
    """Read only completed du records without disturbing its shared FD offset.

    The worker owns the temporary stream. A lock fences its lifetime; pread
    observes at most eight MiB of metadata, never payload or a second walk.
    Progress always remains a provisional lower bound from this single scan.
    """
    def __init__(self):
        self._lock = Lock()
        self._capture = None
        self._consumed = 0

    @contextlib.contextmanager
    def capture(self, stream, roots, started, check_mount):
        with self._lock:
            if self._capture is not None:
                raise ValueError('census_progress_already_owned')
            self._capture = (stream.fileno(), roots, started, check_mount)
            self._consumed = 0
        try:
            yield
        finally:
            with self._lock:
                self._capture = None

    def snapshot(self):
        with self._lock:
            if self._capture is None:
                return None
            descriptor, roots, started, check_mount = self._capture
            try:
                size = os.fstat(descriptor).st_size
                if size <= self._consumed or size > MAX_SNAPSHOT_BYTES:
                    return None
                check_mount()
                raw = os.pread(descriptor, size, 0)
                complete = raw.rfind(b'\0') + 1
                if complete <= self._consumed:
                    return None
                parsed = parse_du(raw[:complete], roots, allow_missing=True, partial_output=True)
                check_mount()
                self._consumed = complete
                return {**parsed, 'state': 'scanning', 'started_at_utc': started,
                        'observed_at_utc': utc(), 'provisional': True}
            except (OSError, ValueError, KeyError, RuntimeError):
                return None  # The final census retains its own typed rejection.


def census(volume: dict, repo: Path, *, depth: int, timeout: int, remote: dict | None = None,
           previous: dict | None = None, progress: CensusProgress | None = None,
           wave_lock: Path | None = None) -> dict:
    """Do not scan a shared source tree during a supervised retirement wave."""
    if wave_lock is None:
        return _census(volume, repo, depth=depth, timeout=timeout, remote=remote,
                       previous=previous, progress=progress)
    try:
        fd = os.open(wave_lock, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        try:
            entry = os.fstat(fd)
            if not stat.S_ISREG(entry.st_mode) or entry.st_uid != os.geteuid():
                raise ValueError('untrusted_retirement_wave_lock')
            try:
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return {'state': 'deferred', 'reason': 'retirement_wave_active'}
            reason = local_census_priority_reason(volume, repo)
            if reason:
                return {'state': 'deferred', 'reason': reason}
            interrupted_by = None
            def preempt():
                nonlocal interrupted_by
                interrupted_by = local_census_priority_reason(volume, repo)
                return interrupted_by is not None
            return _census(volume, repo, depth=depth, timeout=timeout, remote=remote,
                           previous=previous, progress=progress,
                           preempt=preempt, preempt_reason=lambda: interrupted_by)
        finally:
            os.close(fd)
    except (OSError, ValueError) as exc:
        return {'state': 'deferred', 'reason': 'retirement_wave_lock_unobservable',
                'error_code': type(exc).__name__}


def _interruptible_local_census(command, output, errors, timeout, preempt):
    """Reap the owned read-only scan before releasing its shared wave lock."""
    child = subprocess.Popen(command, stdout=output, stderr=errors, start_new_session=True)
    deadline = time.monotonic() + timeout
    def stop():
        try:
            child.terminate()
        except ProcessLookupError:
            pass
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                child.kill()
            except ProcessLookupError:
                pass
            child.wait()  # Never release the scan lock with this child alive.
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                stop()
                return None, True, False
            try:
                return child.wait(timeout=min(CENSUS_PRIORITY_POLL_SECONDS, remaining)), False, False
            except subprocess.TimeoutExpired:
                if preempt():
                    stop()
                    return child.returncode, False, True
    except BaseException:
        if child.poll() is None:
            stop()
        raise


def _census(volume: dict, repo: Path, *, depth: int, timeout: int, remote: dict | None = None,
            previous: dict | None = None, progress: CensusProgress | None = None,
            preempt=None, preempt_reason=None) -> dict:
    started = utc()
    try:
        if remote:
            roots = volume["roots"]
            command = ssh_prefix(remote) + [shlex.join([
                "timeout", "--signal=TERM", "--kill-after=5", str(timeout),
                *du_command(census_root_order(roots, previous), depth)])]
        else:
            volume = guarded_volume(volume)
            if capacity(volume["path"], volume.get("filesystem")).get("state") != "measured":
                raise ValueError("classification_mount_unavailable")
            roots = resolve_roots(volume, repo)
            if any(os.stat(root["path"]).st_dev != os.stat(volume["path"]).st_dev for root in roots):
                raise ValueError("root_on_unregistered_filesystem")
            command = du_command(census_root_order(roots, previous), depth)
        if not roots:
            return {"state": "not_scanned", "reason": "no_registered_roots", "tree": []}
        before_device = None if remote else os.stat(volume["path"]).st_dev
        def check_mount():
            if not remote:
                if os.stat(volume['path']).st_dev != before_device:
                    raise ValueError('classification_mount_changed')
                guarded_volume(volume)

        with contextlib.ExitStack() as stack:
            output = stack.enter_context(tempfile.TemporaryFile())
            errors = stack.enter_context(tempfile.TemporaryFile())
            if progress is not None:
                stack.enter_context(progress.capture(output, roots, started, check_mount))
            timed_out = preempted = False
            try:
                if preempt is not None and remote is None:
                    exit_code, timed_out, preempted = _interruptible_local_census(
                        command, output, errors, timeout, preempt)
                else:
                    result = subprocess.run(command, stdout=output, stderr=errors,
                                            timeout=timeout+10 if remote else timeout,
                                            start_new_session=True)
                    exit_code = result.returncode
                    timed_out = remote is not None and exit_code in {124, 137}
            except subprocess.TimeoutExpired:
                # subprocess.run terminates and reaps its own command. Local
                # nice/ionice exec into du, so no local scan child is orphaned.
                timed_out, exit_code = True, None
            if output.tell() > MAX_SNAPSHOT_BYTES or (not timed_out and not preempted and exit_code not in {0, 1}):
                raise ValueError("classification_output_invalid")
            output.seek(0)
            raw = output.read(MAX_SNAPSHOT_BYTES + 1)
            if timed_out or preempted:
                raw = raw[:raw.rfind(b"\0") + 1]  # An unfinished record is not an observation.
            if preempted and not raw:
                return {'state': 'deferred', 'reason': preempt_reason() if preempt_reason else 'retirement_wave_pending'}
            parsed = parse_du(raw, roots, allow_missing=timed_out or preempted or exit_code == 1,
                              partial_output=timed_out or preempted)
        if not remote and os.stat(volume["path"]).st_dev != before_device:
            raise ValueError("classification_mount_changed")
        if not remote:
            guarded_volume(volume)
        return {**parsed, "state": "complete" if not preempted and exit_code == 0 and not parsed["concurrent_change_detected"] else "partial",
                "started_at_utc": started, "observed_at_utc": utc(), "exit_code": exit_code,
                "timed_out": timed_out, "preempted": preempted,
                **({'reason': preempt_reason() if preempt_reason else 'retirement_wave_pending'} if preempted else {})}
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        return {"state": "unavailable", "error_code": type(exc).__name__, "attempted_at_utc": utc(),
                "started_at_utc": started}


def sanitize_tree(rows, *, budget: list[int] | None = None, depth=0, ancestry=()):
    budget = [2500] if budget is None else budget
    if not isinstance(rows, list) or depth > 6:
        return []
    result = []
    for row in rows[:129]:
        if not isinstance(row, dict) or budget[0] <= 0 or nonnegative(row.get("allocated_bytes")) is None:
            continue
        budget[0] -= 1
        identity = hashlib.sha256(json.dumps([*ancestry, str(row.get("id", "")), str(row.get("label", ""))], ensure_ascii=True).encode()).hexdigest()[:24]
        children = sanitize_tree(row.get("children"), budget=budget, depth=depth+1, ancestry=(*ancestry, identity))
        result.append({"id": identity, "label": clean_label(row.get("label", "")),
            "allocated_bytes": row["allocated_bytes"], "kind": row.get("kind") if row.get("kind") in KINDS else "other",
            "allocated_bytes_is_lower_bound": row.get("allocated_bytes_is_lower_bound") is True,
            "direct_or_unexpanded_bytes": max(0, row["allocated_bytes"] - sum(c["allocated_bytes"] for c in children)),
            "children": children})
    return result


def public_efficiency(value: dict) -> dict | None:
    if value.get("contract") != "stockagent.storage_efficiency.v1" or epoch(value.get("observed_at_utc")) is None:
        return None
    return {"observed_at_utc": value["observed_at_utc"],
        **{key: nonnegative(value.get(key)) for key in ("reclaimed_allocated_bytes", "protected_active_bytes", "compression_sample_files")},
        "source_files_deleted": 0 if value.get("source_files_deleted") == 0 else None,
        "cold_objects_deleted": 0 if value.get("cold_objects_deleted") == 0 else None,
        "production_codec_changed": value.get("production_codec_changed") is True}


def public_return_capacity(value, *, now):
    """Project one local, bounded physical allocation receipt without revealing object identities."""
    if not isinstance(value, dict) or value.get("contract") != "stockagent.archive_return_capacity_recovery.v1":
        return None
    stamp, verified = value.get("observed_at_epoch"), value.get("last_verified_epoch")
    states = {"inventory_scanning","awaiting_eligible_object","waiting_owner","encoding",
              "retry_scheduled","temporary_space_in_use","verified","changed","excluded",
              "queue_drained","runway_funded","waiting_return_observation","intent_reconciled","stable_skipped"}
    if (value.get("state") not in states or value.get("codec") != "XPRESS16K"
            or type(value.get("source_objects_deleted")) is not int or value["source_objects_deleted"] != 0
            or type(stamp) not in (float,int) or not 0 < stamp <= now+120):
        return None
    metrics = {k:nonnegative(value.get(k)) for k in
               ("verified_objects","verified_logical_bytes","reclaimed_D_allocated_bytes","active_object_bytes",
                "already_encoded_objects")}
    if any(metrics[k] is None for k in ("verified_objects","verified_logical_bytes","reclaimed_D_allocated_bytes")):
        return None
    if metrics["verified_objects"] and (type(verified) not in (float,int) or not 0 < verified <= stamp+1):
        return None
    as_utc = lambda value: datetime.fromtimestamp(value, timezone.utc).isoformat()
    low,high = (value.get(k) for k in ("overlapping_finish_epoch","serial_finish_epoch"))
    eta = ({"overlap_at_utc":as_utc(low),"serial_at_utc":as_utc(high)}
           if all(type(v) in (int,float) for v in (low,high)) and now-stamp<=300
           and stamp<=low<=high<=stamp+20*366*86400 else None)
    blockers = {"dataset_versions","source_replication","catalog","public_publisher","private_publisher",
                "active_object_reader","windows_transport","native_readback","prepared_writer"}
    shortfall = nonnegative(value.get("prepared_shortfall_bytes"))
    required = nonnegative(value.get("prepared_required_free_bytes"))
    prepared = ({"prepared_install": {"shortfall_bytes": shortfall, "required_available_bytes": required}}
                if shortfall is not None and required is not None and 0 <= shortfall <= required else {})
    source = value.get('D_source_dataset')
    source_publication = {}
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS
    if isinstance(source, str) and source in RESUMABLE_SOURCE_PUBLICATIONS:
        required = nonnegative(value.get('D_source_target_bytes'))
        shortfall = nonnegative(value.get('D_source_shortfall_bytes'))
        estimate = value.get('D_source_eta_epoch')
        if required is not None and shortfall is not None and shortfall <= required:
            source_publication['source_publication'] = {'dataset':source, 'shortfall_bytes':shortfall,
                'required_available_bytes':required, 'eta_at_utc':as_utc(estimate)
                if type(estimate) in (float,int) and now-stamp<=300 and stamp<estimate<=stamp+366*86400 else None}
    return {**metrics, **prepared, **source_publication, "state":value["state"],"observed_at_utc":as_utc(stamp),"stale":now-stamp>300,
            "last_verified_at_utc":as_utc(verified) if metrics["verified_objects"] else None,
            "blocker":value.get("blocker") if value.get("blocker") in blockers else None,"eta":eta}


def public_cold_tiers(value, *, now: float) -> dict | None:
    if not isinstance(value, dict) or value.get("contract") != "stockagent.cold_tiers.v1":
        return None
    observed = value.get("observed_at_epoch")
    if type(observed) not in (int, float) or not 0 < observed <= now + 300:
        return None
    allowed = {"outside_daily_window", "waiting_d_capacity", "waiting_publication_window", "waiting_migration_priority",
               "bounded_cycle_complete", "partial_failures_preserved", "existing_tier_owner_busy", "waiting_local_objects"}
    state = value.get("state") if value.get("state") in allowed else "unknown"
    schedule = value.get("schedule") if isinstance(value.get("schedule"), dict) else {}
    start, end, stable = (schedule.get(key) for key in
        ("daily_window_start_hour", "daily_window_end_hour", "stable_after_hours"))
    reserve_bytes = nonnegative(schedule.get("reserve_bytes"))
    schedule = ({"timezone": "Asia/Taipei", "start_hour": start, "end_hour": end, "stable_after_hours": stable,
                 **({"reserve_bytes": reserve_bytes} if reserve_bytes is not None else {})}
        if schedule.get("daily_window_timezone") == "Asia/Taipei"
           and type(start) is int and type(end) is int and 0 <= start < end <= 24
           and type(stable) is int and 1 <= stable <= 168 else None)
    last = value.get("last_work_cycle")
    work = None
    if (isinstance(last, dict) and last.get("contract") == "stockagent.cold_tiers.v1"
            and last.get("apply") is True and type(last.get("observed_at_epoch")) in (int, float)
            and 0 < last["observed_at_epoch"] <= now + 300):
        work = {"observed_at_utc": datetime.fromtimestamp(last["observed_at_epoch"], timezone.utc).isoformat(),
                **{key: nonnegative(last.get(key)) for key in
                   ("objects_completed", "logical_bytes_processed", "allocation_bytes_saved", "failed_intents",
                    "deferred_missing_members", "intents_with_missing_members")}}
    return {"state": state, "observed_at_utc": datetime.fromtimestamp(observed, timezone.utc).isoformat(),
            "stale": now - observed > 900, "schedule": schedule, "last_work_cycle": work,
            "scope": "last_bounded_cycle_not_whole_lake_or_NAS", "original_objects_deleted": 0,
            "return_capacity_recovery":public_return_capacity(value.get("return_capacity_recovery"),now=now)}


def public_status(value: dict, *, now: float | None = None) -> dict:
    """Whitelist every field; last measurement clocks survive failed probes."""
    # The paired lab203 observer only collects local capacities and does not
    # ship Penguin's D-catalog classifier (or its ijson dependency). Keep
    # these UI-only imports inside the Penguin public projection so that the
    # fixed receiver bundle stays self-contained.
    from stockagent.data_sync.d_backup_inventory import public_progress as public_d_backup_progress
    from stockagent.data_sync.d_backup_inventory import public_status as public_d_backup_inventory
    from stockagent.data_sync.d_backup_inventory import public_pack_trial as public_d_pack_trial
    from stockagent.data_sync.d_pack_layout_inventory import public_status as public_d_pack_layout, public_progress as public_d_pack_progress
    now = time.time() if now is None else now
    if value.get("contract") != CONTRACT:
        value = {}
    raw_rows = value.get("volumes")
    rows = {r.get("id"): r for r in raw_rows if isinstance(r, dict) and isinstance(r.get("id"), str)} if isinstance(raw_rows, list) else {}
    placement = value.get("service_layout_generation")
    changed = (epoch(placement.get("changed_at_utc")) if isinstance(placement, dict)
               and placement.get("contract") == "stockagent.service_layout_generation.v1" else None)
    if changed is not None and changed > now + 300:
        changed = None
    nodes = {key: {"id": key, "label": label, "volumes": []} for key, label in NODE_LABELS.items()}
    for identity, (owner, label, role) in VOLUMES.items():
        row = rows.get(identity, {})
        cap = row.get("capacity") if isinstance(row.get("capacity"), dict) else {}
        observed = epoch(cap.get("observed_at_utc"))
        age = None if observed is None else max(0, now-observed)
        full = valid_capacity(cap)
        state = "unknown" if observed is None else "stale" if observed > now + 300 or age > 180 else cap.get("state", "unknown")
        projected_cap = {key: nonnegative(cap.get(key)) if full else None for key in NUMBER_FIELDS}
        if not full and cap.get("state") == "partial" and observed is not None:
            projected_cap["available_bytes"] = nonnegative(cap.get("available_bytes"))
        projected_cap.update(state=state, observed_at_utc=cap.get("observed_at_utc") if observed else None,
            age_seconds=round(age) if age is not None else None, complete=full,
            source=cap.get("source") if cap.get("source") in {"statvfs", "ssh_statvfs", "paired_backup_readiness", "native_windows", "guarded_nas_statvfs"} else None)
        group = row.get("classification") if isinstance(row.get("classification"), dict) else {}
        group_time = epoch(group.get("observed_at_utc"))
        tree = sanitize_tree(group.get("tree"))
        group_state = group.get("state") if group.get("state") in {"complete", "partial", "scanning", "unavailable", "not_scanned"} else "not_scanned"
        interval = value.get("classification_interval_seconds", 21600)
        interval = interval if type(interval) is int and 3600 <= interval <= 86400 else 21600
        roots_total, roots_completed = (nonnegative(group.get(key)) for key in ('roots_total', 'roots_completed'))
        if roots_total is None or roots_completed is None or roots_completed > roots_total:
            roots_completed = None
        classification = {"state": group_state, "observed_at_utc": group.get("observed_at_utc") if group_time else None,
            "started_at_utc": group.get("started_at_utc") if epoch(group.get("started_at_utc")) else None,
            "age_seconds": round(max(0, now-group_time)) if group_time else None,
            "stale": group_time is not None and (group_time > now+300 or now-group_time > 2*interval),
            "allocated_bytes": nonnegative(group.get("allocated_bytes")), "tree": tree,
            "allocated_bytes_is_lower_bound": group.get("allocated_bytes_is_lower_bound") is True,
            "roots_total": roots_total, "roots_completed": roots_completed,
            "reclaimable_bytes": None, "metric": "allocated_bytes", "scope": "registered_project_roots_only"}
        classification["layout_changed"] = (identity == "penguin-wsl" and changed is not None
                                             and group_time is not None and changed > group_time)
        if classification["layout_changed"]:
            classification["stale"] = True
        deferred = group.get('deferred_reason')
        classification['deferred_reason'] = deferred if isinstance(deferred, str) and deferred in {
            'retirement_wave_active', 'retirement_wave_pending', 'retirement_wave_lock_unobservable',
            'dataset_version_owner_active', 'dataset_version_owner_unobservable',
            'transport_relocation_owner_active',
            'source_local_migration_active',
            'provider_workspace_owner_active', 'provider_workspace_observation_unavailable',
            'tw_opening_guard_active', 'tw_opening_guard_unknown',
            'tw_trading_guard_active', 'tw_trading_guard_unknown'} else None
        nodes[owner]["volumes"].append({"id": identity, "label": label, "role": role, "capacity": projected_cap,
            "classification": classification, "contained_in": row.get("contained_in") if row.get("contained_in") in VOLUMES else None})
    projected = {row["id"]: row for node in nodes.values() for row in node["volumes"]}
    guest = projected["penguin-wsl"]
    backing = projected.get(guest["contained_in"])
    # A VHD's guest free blocks are not unallocated bytes on the Windows host.
    # Derive this only from the whitelisted, fresh observations, never from an
    # injected precomputed field. Do not add guest and host capacity together.
    fresh = lambda cap: cap["complete"] and cap["state"] == "measured"
    writable = None
    if backing is not None and backing["id"] in {"penguin-c", "penguin-d"}:
        if fresh(guest["capacity"]) and fresh(backing["capacity"]):
            writable = min(guest["capacity"]["available_bytes"], backing["capacity"]["available_bytes"])
    guest["writable_headroom"] = {
        "state": "measured" if writable is not None else "unknown",
        "available_bytes": writable,
        "backing_volume_id": backing["id"] if backing is not None else None,
        "basis": "minimum_guest_and_backing_available_bytes",
        "conservative": True,
        "includes_application_reserve": False,
    }
    guest['host_storage_accounting'] = (
        windows_wsl_accounting(rows.get(backing['id'], {}).get('capacity', {}))
        if backing is not None and fresh(backing['capacity']) and fresh(guest['capacity'])
        else {'state': 'unknown'})
    workspace = projected['penguin-workspace']
    workspace_backing = projected['penguin-e']
    workspace_available = (min(workspace['capacity']['available_bytes'], workspace_backing['capacity']['available_bytes'])
        if workspace.get('contained_in') == 'penguin-e' and fresh(workspace['capacity'])
        and fresh(workspace_backing['capacity']) else None)
    workspace['writable_headroom'] = {
        'state': 'measured' if workspace_available is not None else 'unknown',
        'available_bytes': workspace_available, 'backing_volume_id': 'penguin-e',
        'basis': 'minimum_guest_and_backing_available_bytes', 'conservative': True,
        'includes_application_reserve': False}
    from stockagent.data_sync.archive_footprint import public_daily_activity
    operations = public_operations(value.get('operations'), now=now)
    layout = public_d_pack_layout(value.get('d_pack_layout'), now=now)
    if layout and (layout.get('encoded_footprint') is None or layout.get('stale')):
        from stockagent.data_sync.archive_footprint import public_footprint
        cached = value.get('cached_archive_footprint')
        if isinstance(cached, dict) and cached.get('basis') == 'individual_namespace_receipts':
            first, last = epoch(cached.get('earliest_observation_utc')), epoch(cached.get('observed_at_utc'))
            newer = not layout.get('encoded_footprint') or (last and last > epoch(layout['observed_at_utc']))
            if (newer and first and last and first <= last <= now+120
                    and cached.get('roster_observed_at_utc') == value['d_pack_layout'].get('observed_at_utc')):
                estimate = public_footprint(cached, observed_at=cached['observed_at_utc'],
                                            incomplete=cached.get('incomplete_datasets'))
                if estimate is not None:
                    layout['encoded_footprint'] = {**estimate, 'basis':'individual_namespace_receipts',
                        'earliest_observation_utc':datetime.fromtimestamp(first, timezone.utc).isoformat(),
                        'stale':now-first > 12*3600}
    from stockagent.data_sync.frozen_sqlite_status import public as public_frozen_sqlite
    from stockagent.data_sync.archive_return_progress import public as public_archive_return
    return {"contract": CONTRACT, "read_only": True, "production_control_possible": False,
        "archive_return":public_archive_return(value.get("archive_return"),now=now),
        "frozen_sqlite":public_frozen_sqlite(value.get('frozen_sqlite')),
        "generated_at_utc": value.get("generated_at_utc") if epoch(value.get("generated_at_utc")) else None,
        "capacity_interval_seconds": 60, "classification_interval_seconds": interval,
        "nodes": list(nodes.values()), "aggregate_capacity_bytes": None,
        "efficiency": public_efficiency(value.get("efficiency")) if isinstance(value.get("efficiency"), dict) else None,
        "cold_tiers": public_cold_tiers(value.get("cold_tiers"), now=now),
        "d_backup_inventory": public_d_backup_inventory(value.get("d_backup_inventory"), now=now),
        "d_pack_layout": layout,
        "source_daily_activity": public_daily_activity(value.get('source_daily_capacity'), now=now),
        "d_pack_layout_progress": public_d_pack_progress(value.get("d_pack_layout_progress"), now=now),
        "d_backup_inventory_progress": public_d_backup_progress(value.get("d_backup_inventory_progress"), now=now),
        "d_pack_trial": public_d_pack_trial(value.get("d_pack_trial")),
        "operations": operations,
        "local_architecture": local_architecture(projected, operations, layout,
            value.get('metadata_scratch_maintenance'), now=now,
            c_inventory=value.get('c_wsl_inventory')),
        "runtime": public_runtime(value.get("runtime"), now=now),
        "definitions": {"capacity": "磁碟整體實測容量；NAS 可能與他人共享。未量測不當作零。",
            "classification": "已登錄專案目錄的實際配置空間；單次掃描內 hardlink 只算一次。部分清點的 ≥ 是已量測下限，未掃描不當作零；掃描不是原子快照。",
            "containment": "WSL 位於 Windows 虛擬磁碟內；同磁碟掛載別名與跨節點副本不合併加總。",
            "writable_headroom": "保守寫入餘量取近期客體與 Windows 實體磁碟可用空間的較小值；未估算 VHD 內已配置區塊可重用量，未扣各服務保留量，也不保證其他程式不會同時寫入。缺少近期任一量測時不推測。",
            "host_storage_accounting": "按原生 VHD 實體配置區分 WSL、其他 WSL 及 Windows／其他檔案。WSL 配置上限包含既有占用，不是額外可用空間；客體可用與主機新增配置空間分開呈現。",
            "retirement": "目錄大小與壓縮率不是可刪除空間；需另通過引用、恢復、收據及來源保護檢查。"}}


C_WSL_INVENTORY_LABELS = {
    'old-live-candidates': '舊當沖、YTD 與復原候選',
    'minute-parity-cache': '分鐘交易驗證快取',
    'tw-public-source': '現行台股來源及規則資料',
    'futures-v8-preparation': '期貨 v8 準備資料',
    'service-code-releases': '服務程式固定版本',
    'overnight-history': '隔夜策略歷史維運資料',
    'strategy-switch': '策略切換與回滾證據',
    'finlab-local-db': 'FinLab 本機資料快取',
    'shioaji-sdk-cache': '永豐 SDK 分鐘與逐筆資料快取',
    'cold-materialized': '冷庫按需還原工作副本',
    'legacy-hot': '舊 hot 目錄',
    'python-environments': 'Python／Mamba 環境與套件',
    'codex-history': 'Codex 工作紀錄',
    'temporary-test-workspaces': '暫存測試、診斷與工作目錄',
}
C_WSL_INVENTORY_REASONS = {
    'automatic_migration': '已核對引用，沿原 E 封裝、D 發布及回收排程逐份接續',
    'active_service': '現行服務設定或程序仍引用，保留服務所需資料',
    'fixed_source_required': '需先固定完整資料集版本與讀取交接，尚未通過回收檢查',
    'runtime_versions': '保留現行服務與救援版本，舊版本待逐項引用核對',
    'source_cache': '來源快取與下載器讀取尚需交接，不能僅由大小判定可刪',
    'cache_original_owner': '沿原快取租約、版本 pin、冷庫完整性及程序檢查決定回收',
    'shared_or_unclassified': '包含共用 inode 或尚待來源確認的內容，保留後續清查',
    'runtime_environment': '程式執行環境，本批資料集封存不搬移環境',
    'user_work_history': '工作與對話紀錄，本批資料封存保留',
    'temporary_review': '需逐個辨認測試副本與仍需保留的診斷／救援內容，不整根刪除',
}

C_DATA_ROOTS = {
    'data_news_fulltext': ('news-fulltext-local',),
    'data_openBB': ('local-openbb', 'openbb-state', 'openbb-compact'),
    'data_tw_futures': ('local-tw-futures', 'tw-futures', 'tw-futures-margin-sources'),
    'data_tw_index_derivatives_ticks': ('local-tw-index-derivatives-ticks', 'tw-index-derivatives-ticks'),
    'data_tw_index_futures': ('tw-futures-prepared', 'tw-index-futures'),
    'data_tw_index_options_daily': ('tw-index-options-daily',),
    'data_tw_microstructure': ('local-tw-microstructure', 'tw-microstructure-captures-cold'),
    'data_tw_minute': ('local-tw-minute', 'tw-minute-research', 'tw-minute-source'),
    'data_tw_public': ('local-tw-public', 'tw-public'),
    'data_tw_shioaji_history': ('tw-shioaji-history',),
}


def _public_c_data_roots(value, tasks, now):
    if not isinstance(value, dict) or value.get('contract') != 'stockagent.c_data_roots.v1':
        return None
    stamped = value.get('observed_at_utc')
    observed = epoch(stamped)
    if observed is None or observed > now + 120:
        return None
    records = value.get('roots')
    if not isinstance(records, dict) or len(records) > len(C_DATA_ROOTS):
        return None
    rows = []
    for name, subjects in C_DATA_ROOTS.items():
        record = records.get(name, {})
        if not isinstance(record, dict):
            record = {}
        scan = record.get('scan_state')
        scan = scan if scan in ('complete', 'partial', 'running') else 'unmeasured'
        # These tasks already passed the public operation sanitizer. Prefer live
        # work over standing queue entries, while keeping the dataset separate
        # from the size of the directory that happens to contain it.
        linked = [item for item in tasks if item.get('subject') in subjects
                  and not item.get('progress_stale') and item.get('state') in ('running','blocked','waiting')]
        states = ('running', 'blocked', 'waiting')
        selected = min(linked, key=lambda item: states.index(item['state']), default={})
        cold_at = record.get('D_manifest_at_utc')
        cold_epoch = epoch(cold_at)
        reason = record.get('retention_reason')
        rows.append({'id': name, 'scan_state': scan,
                     'allocated_bytes': nonnegative(record.get('allocated_bytes')) if scan != 'unmeasured' else None,
                     'parts_measured': nonnegative(record.get('parts_measured')),
                     'parts_total': nonnegative(record.get('parts_total')),
                     'previous_E_handoffs': nonnegative(record.get('previous_E_handoffs')),
                     'D_manifest_at_utc': cold_at if cold_epoch is not None and cold_epoch <= now+120 else None,
                     'retention_reason': C_WSL_INVENTORY_REASONS.get(reason) if isinstance(reason, str) else None,
                     'task': {key: selected.get(key) for key in ('state','phase_label','reason','eta')} if selected else None})
    return {'observed_at_utc': stamped, 'stale': now-observed>86400, 'rows': rows}


def public_c_wsl_inventory(value, operations, *, now):
    """Display a bounded recorded census; HTTP does not scan or authorize GC."""
    if not isinstance(value, dict) or value.get('contract') != 'stockagent.c_wsl_inventory.v1':
        return None
    stamp = epoch(value.get('observed_at_utc'))
    if stamp is None or stamp > now+120:
        return None
    raw = value.get('rows')
    if not isinstance(raw, list) or len(raw)>len(C_WSL_INVENTORY_LABELS):
        return None
    tasks = operations.get('tasks', [])
    candidates = [r for r in tasks if str(r.get('subject', '')).startswith('offline-candidate-oct')]
    worksets = {
        'minute-parity-cache': 'offline-workset-minute-parity',
        'finlab-local-db': 'offline-workset-finlab-sdk',
        'shioaji-sdk-cache': 'offline-workset-shioaji-sdk',
        'futures-v8-preparation': 'offline-workset-futures-',
        'overnight-history': 'offline-workset-overnight-research',
        'strategy-switch': 'offline-workset-strategy-research',
    }
    rows, seen = [], set()
    for item in raw:
        if not isinstance(item, dict):
            continue
        identity, reason = item.get('id'), item.get('reason')
        if identity not in C_WSL_INVENTORY_LABELS or identity in seen or reason not in C_WSL_INVENTORY_REASONS:
            continue
        seen.add(identity)
        row = {'id': identity, 'label': C_WSL_INVENTORY_LABELS[identity],
               'allocated_bytes': nonnegative(item.get('allocated_bytes')),
               'reason_code': reason, 'reason': C_WSL_INVENTORY_REASONS[reason]}
        if identity == 'old-live-candidates':
            row.update(enrolled_datasets=len(candidates), completed_datasets=sum(r.get('complete_evidence') is True for r in candidates),
                reclaimed_allocated_bytes=sum(r.get('metrics', {}).get('reclaimed_allocated_bytes', 0)
                    for r in candidates if r.get('complete_evidence')))
        elif identity in worksets:
            subject=worksets[identity]
            selected=[r for r in tasks if (str(r.get('subject','')).startswith(subject)
                if identity=='futures-v8-preparation' else r.get('subject')==subject)]
            if selected:
                row.update(enrolled_datasets=len(selected),completed_datasets=sum(r.get('complete_evidence') is True for r in selected),
                    reclaimed_allocated_bytes=sum(r.get('metrics',{}).get('reclaimed_allocated_bytes',0) or 0
                        for r in selected if r.get('complete_evidence')),
                    E_working_copies=sum(r.get('metrics',{}).get('candidate_mutable_E_workspace')==1 for r in selected),
                    reason_code='automatic_migration',reason='原工作集排程逐份封裝與交接；E 新寫入另行保護，不以舊 D 版本授權刪除')
        rows.append(row)
    return {'contract': value['contract'], 'observed_at_utc': value['observed_at_utc'],
            'stale': now-stamp>86400, 'scope': 'selected_C_roots_non_atomic',
            'full_scan_complete': value.get('full_scan_complete') is True,
            'rows': rows, 'source_roots': _public_c_data_roots(value.get('source_roots'), tasks, now),
            'addition_permitted': False, 'deletion_authorized': False}


def local_architecture(volumes, operations, layout, scratch, *, now, c_inventory=None):
    """Small source-backed local plan; no new scan, capacity sum or GC authority."""
    roles = []
    for key, label, purpose in (
        ('penguin-wsl', 'C／WSL 服務', '程式、現行帳本、控制庫及服務必要工作集'),
        ('penguin-workspace', 'E SSD 增量與工作集', '接收下載與服務增量，整理封包，按需從 D 解出工作集'),
        ('penguin-d', 'D HDD 冷庫正本', '每個資料集按來源集中封裝，相同內容由固定版本清冊共用')):
        volume = volumes[key]; cap = volume['capacity']; group = volume['classification']
        fresh = cap['state'] == 'measured' and cap['complete']
        headroom = volume.get('writable_headroom', {}).get('available_bytes') if key != 'penguin-d' else (
            cap['available_bytes'] if fresh else None)
        roles.append({'id': key, 'label': label, 'purpose': purpose,
            'used_bytes': cap['used_bytes'] if fresh else None,
            'available_bytes': headroom, 'capacity_observed_at_utc': cap['observed_at_utc'],
            'classified_bytes': group['allocated_bytes'], 'classification_state': group['state'],
            'classification_stale': group['stale'], 'classification_observed_at_utc': group['observed_at_utc'],
            'classification_is_lower_bound': group['allocated_bytes_is_lower_bound']})
    tasks = operations.get('tasks', [])
    staged = next((row for row in tasks if row.get('kind') == 'staged_cold_attribution'), {})
    metrics = staged.get('metrics', {})
    counters = {state: sum(row.get('state') == state for row in tasks
        if row.get('kind') in {'source_repack_retirement', 'source_local_repack_queue',
            'historical_source_repack', 'workspace_source_handoff', 'handoff_private_retirement'})
        for state in ('running', 'waiting', 'blocked')}
    empty = {'state': 'unknown', 'allocated_bytes_reclaimed': None, 'observed_at_utc': None}
    if (isinstance(scratch, dict) and scratch.get('contract') == 'stockagent.empty_metadata_maintenance.v1'
            and scratch.get('source_data_files_deleted') == 0 and scratch.get('cold_objects_deleted') == 0
            and type(scratch.get('observed_at_epoch')) in (int, float)
            and math.isfinite(scratch['observed_at_epoch']) and 0 <= now-scratch['observed_at_epoch'] <= 86400):
        empty = {'state': scratch.get('state') if scratch.get('state') in {'checking', 'checked'} else 'unknown',
            'allocated_bytes_reclaimed': nonnegative(scratch.get('allocated_bytes_reclaimed')),
            'cumulative_allocated_bytes_reclaimed': nonnegative(scratch.get('cumulative_allocated_bytes_reclaimed')),
            'retired_indexes_total': nonnegative(scratch.get('retired_indexes_total')),
            'observed_at_utc': datetime.fromtimestamp(scratch['observed_at_epoch'], timezone.utc).isoformat()}
    return {'contract': 'stockagent.local_storage_architecture.v1', 'roles': roles,
        'scope': 'penguin_local', 'capacity_addition_permitted': False, 'deletion_authorized': False,
        'operations_observed_at_utc': operations.get('observed_at_utc'),
        'operations_stale': operations.get('state') == 'stale', 'queued_work': counters,
        'unknown_objects': nonnegative(metrics.get('staged_source_unresolved_objects')),
        'unknown_bytes': nonnegative(metrics.get('staged_source_unresolved_bytes')),
        'local_only_lookup': metrics.get('staged_local_lookup_only') == 1,
        'general_raw_retirement_enabled': (operations.get('archive_policy') or {}).get('general_raw_retirement_enabled') is True,
        'layout_observed_at_utc': layout.get('observed_at_utc') if layout else None,
        'encoded_footprint': layout.get('encoded_footprint') if layout else None,
        'empty_metadata_maintenance': empty,
        'c_wsl_inventory': public_c_wsl_inventory(c_inventory, operations, now=now),
        'completion_at_utc': None,
        'completion_reason': 'pending_source_identity_and_active_reference_handoffs'}


def load_config(path: Path) -> dict:
    value = read_snapshot(path)
    if value.get("schema_version") != 1 or value.get("observer_node_id") not in {"penguin", "lab203"}:
        raise ValueError("unsupported_observer_configuration")
    for field, low, high in (("capacity_interval_seconds", 60, 60), ("classification_interval_seconds", 3600, 86400),
            ("classification_timeout_seconds", 30, 3600), ("classification_depth", 1, 3)):
        if type(value.get(field)) is not int or not low <= value[field] <= high:
            raise ValueError("invalid_observer_bounds:" + field)
    allowed = {"penguin-wsl", "penguin-c", "penguin-d", "penguin-e", "penguin-workspace"} if value["observer_node_id"] == "penguin" else {"lab203-disk", "nas-disk"}
    ids = [row.get("id") for row in value["volumes"]]
    if len(ids) != len(set(ids)) or not set(ids) <= allowed:
        raise ValueError("foreign_or_duplicate_volume")
    if ('independent_local_capacity' in value
            and (type(value['independent_local_capacity']) is not bool
                 or value['independent_local_capacity'] and value['observer_node_id'] != 'penguin')):
        raise ValueError('invalid_independent_local_capacity')
    return value


def observe_local_capacities(config: dict) -> dict:
    """Local statvfs and mount guards, with no Windows or network process."""
    measured = {}
    for row in config["volumes"]:
        try:
            volume = guarded_volume(row)
            measured[row["id"]] = capacity(volume["path"], volume.get("filesystem"))
            guarded_volume(volume)
            if row["id"] == "nas-disk" and measured[row["id"]].get("state") == "measured":
                measured[row["id"]]["source"] = "guarded_nas_statvfs"
        except (OSError, ValueError, KeyError, RuntimeError, SnapshotError) as exc:
            measured[row["id"]] = {"state": "unavailable", "error_code": type(exc).__name__, "attempted_at_utc": utc()}
    return measured


def observe_capacities(config: dict) -> dict:
    measured = observe_local_capacities(config)
    if config["observer_node_id"] == "penguin":
        measured.update(windows_capacity())
    if config.get("remote"):
        measured[config["remote"]["id"]] = remote_capacity(config["remote"])
    if config.get("receipt_root"):
        measured.update(receipt_capacities(Path(config["receipt_root"])))
    return measured


def priority_retirement_wave_pending(repo: Path) -> bool:
    """Defer a new WSL census for a runnable supervised cleanup, not capacity waits."""
    # The installed timer is not an agent run. Its short nonblocking write-lock
    # attempt can otherwise collide with the same census every minute forever.
    configuration = operation_metadata(repo / 'configs/data_sync/wsl_retirement_queue.json')
    relative = configuration.get('state_root')
    if (configuration.get('contract') == 'stockagent.frozen_retirement_queue.v1'
            and configuration.get('enabled') is True and isinstance(relative, str)
            and not Path(relative).is_absolute() and '..' not in Path(relative).parts
            and Path(relative).is_relative_to('service_data')):
        queued = operation_metadata(repo / relative / 'status.json')
        observed = epoch(queued.get('observed_at_utc'))
        if (queued.get('contract') == 'stockagent.frozen_retirement_queue.v1'
                and observed is not None and -120 <= time.time() - observed <= 180
                and queued.get('all_enrolled_accepted') is False
                and queued.get('state') in {'waiting_existing_wave', 'dispatching_original_owner', 'inspecting'}):
            return True
    from scripts.plan_wsl_retirement_waves import observe_active_supervisors
    active = observe_active_supervisors()
    if active is None:
        return True  # Unknown optional census state never blocks safe retirement.
    for run in active:
        if not any('scripts/run_wsl_retirement_waves.py' in str(arg) for arg in run['argv']):
            continue
        log = repo / 'artifacts/operations/agent-workflow/runs' / run['run_id'] / 'run.log'
        try:
            with log.open('rb') as stream:
                stream.seek(0, os.SEEK_END)
                stream.seek(max(0, stream.tell() - 32768))
                lines = stream.read().splitlines()
            latest = next((json.loads(line) for line in reversed(lines)
                           if line.startswith(b'{') and b'"event"' in line), {})
        except (OSError, ValueError, TypeError):
            return True
        if latest.get('event') != 'waiting_for_capacity':
            return True
    return False


def trading_opening_census_reason(repo: Path, *, now: datetime | None = None) -> str | None:
    """Yield only optional scans to the existing day-trade opening guard.

    The guardian owns the session calendar and protected-window decision. Its
    fresh receipt can release the scan on a closed day. If the receipt is not
    trustworthy, the documented 08:20-09:10 Taipei window is a conservative
    fallback; it does not stop capacity or service observations.
    """
    observed = now or datetime.now(timezone.utc)
    if observed.tzinfo is None:
        raise ValueError('opening_guard_clock_requires_timezone')
    local = observed.astimezone(ZoneInfo('Asia/Taipei'))
    in_fallback_window = datetime_time(8, 20) <= local.time().replace(tzinfo=None) < datetime_time(9, 10)
    receipt = operation_metadata(repo / 'artifacts/operations/tw_day_trade_guardian/latest.json')
    stamp = epoch(receipt.get('observed_at_taipei'))
    components = receipt.get('components')
    guard = components.get('opening_resource_guard') if isinstance(components, dict) else None
    protected = guard.get('protected') if isinstance(guard, dict) else None
    session = receipt.get('session_state')
    if (receipt.get('schema_version') == 1 and receipt.get('session_date') == local.date().isoformat()
            and stamp is not None and -120 <= observed.timestamp() - stamp <= 180
            and session in {'open', 'closed', 'unknown'} and type(protected) is bool):
        if protected:
            return 'tw_opening_guard_active'
        if not in_fallback_window or session == 'closed':
            return None
        # A fresh open/unknown session contradicting the documented window
        # cannot safely release a metadata scan ahead of trading.
    return 'tw_opening_guard_unknown' if in_fallback_window else None


def trading_storage_census_reason(repo: Path, *, now: datetime | None=None) -> str | None:
    """Penguin's optional recursive scans share the maintenance trading gate."""
    if repo.resolve() != Path(__file__).resolve().parents[2]:
        return None
    observed=now or datetime.now(timezone.utc)
    if observed.tzinfo is None:
        raise ValueError('storage_guard_clock_requires_timezone')
    local=observed.astimezone(ZoneInfo('Asia/Taipei'))
    if not datetime_time(8,0) <= local.time().replace(tzinfo=None) < datetime_time(13,30):
        return None
    try:
        from stockagent.data_sync.storage_progress import _storage_priority_window_end
        return ('tw_trading_guard_active' if _storage_priority_window_end(
            observed.timestamp(),minimum_runway_minutes=20) is not None else None)
    except (OSError,ValueError,RuntimeError,TypeError,KeyError):
        return 'tw_trading_guard_unknown'


def _selected_dataset_operation(root: Path):
    from stockagent.data_sync.dataset_migration import CONTRACT as MIGRATION

    current = operation_metadata(root/'current.json')
    directory = current.get('operation_directory')
    if current.get('contract') != MIGRATION or not isinstance(directory, str):
        return None
    directory = Path(directory)
    if (directory.parent != root/'operations' or directory.is_symlink()
            or directory.resolve(strict=True) != directory):
        return None
    return current, directory


def _dataset_owner_source_on_e(volume: dict) -> bool:
    """Read-only device separation for C du; never publication/GC authority."""
    if volume.get('id')!='penguin-wsl' or not isinstance(volume.get('path'),str):
        return False
    from stockagent.data_sync.dataset_migration import CONTRACT as MIGRATION, migration_owner_observation
    from stockagent.data_sync import workspace_volume
    try:
        selection = _selected_dataset_operation(DATASET_VERSION_OWNER_DIRECTORY)
        if selection is None:
            return False
        current, directory = selection
        progress=operation_metadata(directory/'progress.json', limit=4*OPERATION_METADATA_LIMIT)
        owner=progress.get('runtime_owner')
        if (progress.get('contract')!=MIGRATION or progress.get('plan_sha256')!=current.get('plan_sha256')
                or not isinstance(owner,dict) or not isinstance(owner.get('active_dataset'),str)):
            return False
        observed=migration_owner_observation(directory,owner)
        if not observed.get('lock_held') or not observed.get('process_matches'):
            return False
        datasets=progress.get('datasets')
        if not isinstance(datasets,dict):return False
        row=datasets.get(owner['active_dataset'],{})
        if not isinstance(row,dict):return False
        source=Path(row.get('source',''))
        if (row.get('state')!='processing' or row.get('attempt_id')!=owner.get('active_attempt_id')
                or not source.is_absolute() or source.is_symlink() or source.resolve(strict=True)!=source):
            return False
        config=workspace_volume.configuration();workspace_volume.check(c=config)
        return source.stat().st_dev==Path(config['mount_point']).stat().st_dev!=Path(volume['path']).stat().st_dev
    except (OSError,ValueError,TypeError,KeyError,RuntimeError,subprocess.SubprocessError):
        return False


def _c_census_separate_from_workspace(volume: dict) -> bool:
    """Only C's du -x may run beside a registered E/D-only queue."""
    if volume.get('id') != 'penguin-wsl' or not isinstance(volume.get('path'), str):
        return False
    from stockagent.data_sync import workspace_volume
    try:
        config = workspace_volume.configuration()
        workspace_volume.check(c=config)
        return Path(config['mount_point']).stat().st_dev != Path(volume['path']).stat().st_dev
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError):
        return False


def local_census_priority_reason(volume: dict, repo: Path) -> str | None:
    """Keep optional recursive metadata scans out of a live publication's way.

    This observes the canonical owner's existing lock without creating or
    holding it. Capacity observations are independent and continue every tick.
    A failed observation defers the optional scan, not the publication.
    """
    opening = trading_opening_census_reason(repo)
    if opening:
        return opening
    if volume.get('id') in {'penguin-wsl', 'penguin-d', 'penguin-workspace'}:
        trading=trading_storage_census_reason(repo)
        if trading:
            return trading
        # A recursive du competes with the exact readback/retirement needed
        # to release D. Reuse bounded owner observations, never walk payloads
        # to decide whether another payload walk should start.
        options = operation_metadata(repo/'configs/data_sync/storage_monitor.json').get('operations', {})
        if not isinstance(options, dict):
            options = {}
        workspace_root = options.get('provider_workspace_root')
        if isinstance(workspace_root, str) and Path(workspace_root).is_absolute():
            # A full du over millions of E files adds random I/O and memory
            # pressure while the sealed-pack and D-install owners are active.
            # Their tiny heartbeat files are observations, not leases: never
            # stop an owner, and let stale/missing observations expire.
            migration = Path(workspace_root)/'migration'
            replay_owner=migration/'offline-replay-pairs-v1/owner.lock'
            try:
                info=replay_owner.lstat()
                if (not replay_owner.is_symlink() and stat.S_ISREG(info.st_mode)
                        and info.st_uid==os.geteuid() and info.st_nlink==1):
                    from stockagent.data_sync.storage_progress import _staging_owner_pid
                    with Path('/proc/locks').open('rb') as stream:
                        held=stream.read(4*1024**2+1)
                    if (len(held)<=4*1024**2 and _staging_owner_pid(held.decode('ascii'),
                            (os.major(info.st_dev),os.minor(info.st_dev)),info.st_ino)):
                        return 'source_local_migration_active'
            except (FileNotFoundError,ProcessLookupError):
                pass
            statuses = (
                ('source-local-exact-repack/queue-status.json', 'stockagent.source_local_repack_queue.v1.status'),
                ('source-local-exact-repack/prepared-install-queue-status.json', 'stockagent.prepared_stream_install_queue.v1'),
                ('handoff-index-archive-v1/queue-status.json', 'stockagent.handoff_index_archive_queue.v1'),
                ('handoff-index-archive-v1/D-queue-status.json', 'stockagent.handoff_index_private_D_queue.v1'),
                ('handoff-source-repack-v1/queue-status.json', 'stockagent.handoff_source_repack_queue.v1'),
                ('handoff-source-repack-v1/D-queue-status.json', 'stockagent.handoff_private_D_queue.v1'),
            )
            e_d_only = {
                'source-local-exact-repack/queue-status.json',
                'source-local-exact-repack/prepared-install-queue-status.json',
                'handoff-index-archive-v1/D-queue-status.json',
                'handoff-source-repack-v1/D-queue-status.json',
            }
            for relative, contract in statuses:
                status = operation_metadata(migration/relative)
                stamp, entries = status.get('observed_at_epoch'), status.get('entries')
                if (status.get('contract') == contract and type(stamp) in (int, float)
                        and -60 <= time.time()-stamp <= 180 and isinstance(entries, list)
                        and len(entries) <= 1024
                        and any(isinstance(item, dict) and item.get('state') == 'running' for item in entries)):
                    if relative in e_d_only and _c_census_separate_from_workspace(volume):
                        continue
                    return 'source_local_migration_active'
        registry = options.get('provider_workspace_registry')
        if volume.get('id') in {'penguin-wsl', 'penguin-workspace'} and isinstance(registry, str):
            placement = operation_metadata(Path(registry))
            if Path(registry).exists():
                providers = placement.get('providers')
                if (placement.get('contract') != 'temporary_provider_e_workspace_v1'
                        or not isinstance(providers, dict)
                        or set(providers) - {'finlab', 'finmind', 'tej'}
                        or any(not isinstance(v, dict) for v in providers.values())):
                    return 'provider_workspace_observation_unavailable'
                if any(v.get('state') != 'active' for v in providers.values()):
                    return 'provider_workspace_owner_active'
        root = options.get('workspace_relocation_state_root')
        if isinstance(root, str):
            waiting = operation_metadata(Path(root)/'attempt.json')
            retiring = operation_metadata(Path(root)/'retirement-status.json')
            for observed, states in ((waiting, {'waiting_for_original_owner_or_reader'}),
                                     (retiring, {'verifying_and_retiring'})):
                timestamp = observed.get('observed_at_epoch')
                if (isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool)
                        and -120 <= time.time() - timestamp <= 120
                        and observed.get('state') in states):
                    return 'transport_relocation_owner_active'
            backup_root = options.get('backup_state_root')
            if retiring.get('state') == 'verifying_and_retiring' and isinstance(backup_root, str):
                # A large batch can outlive the progress heartbeat. Observe
                # the existing kernel lock without creating it or holding a
                # lease; a stale counter is not proof the owner has exited.
                try:
                    fd = os.open(Path(backup_root)/'cycle.lock',
                                 os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
                    try:
                        info = os.fstat(fd)
                        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
                            return 'retirement_wave_lock_unobservable'
                        try:
                            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                        except BlockingIOError:
                            return 'transport_relocation_owner_active'
                    finally:
                        os.close(fd)
                except OSError:
                    return 'retirement_wave_lock_unobservable'
    if priority_retirement_wave_pending(repo):
        return 'retirement_wave_pending'
    if volume.get('id') in {'penguin-wsl', 'penguin-d', 'penguin-workspace'}:
        # Catalog publication may spill its census or seal batches on E even
        # when the enrolled source files are on C.
        from stockagent.data_sync.dataset_migration import migration_owner_observation
        try:
            root = DATASET_VERSION_OWNER_DIRECTORY
            observation = migration_owner_observation(root, None)
            # The source may yield the global D turn while retaining the
            # operation lock for a long C/E inventory or pack.
            if not observation['lock_held'] and (selection := _selected_dataset_operation(root)) is not None:
                observation = migration_owner_observation(selection[1], None)
        except (OSError, ValueError):
            return 'dataset_version_owner_unobservable'
        if observation['lock_held']:
            if _dataset_owner_source_on_e(volume):
                return None
            return 'dataset_version_owner_active'
    return None


def record_daily_capacity(history_path: Path, volumes: list[dict], *, now: datetime | None = None) -> bool:
    """Keep one fresh physical-capacity observation per volume and Taipei day.

    Net disk usage includes every writer, deletion, backup and compression; it
    is not provider ingestion and nested WSL/C observations cannot be added.
    This small sidecar never performs a filesystem census or participates in
    the published/signed monitoring contract.
    """
    observed = now or datetime.now(timezone.utc)
    if observed.tzinfo is None:
        raise ValueError('capacity_history_clock_requires_timezone')
    timestamp = observed.timestamp()
    today = observed.astimezone(ZoneInfo('Asia/Taipei')).date().isoformat()
    if history_path.is_symlink():
        raise ValueError('redirected_capacity_history')
    try:
        history = read_snapshot(history_path)
    except FileNotFoundError:
        history = {'contract': CAPACITY_HISTORY_CONTRACT, 'timezone': 'Asia/Taipei', 'volumes': {}}
    if (history.get('contract') != CAPACITY_HISTORY_CONTRACT
            or history.get('timezone') != 'Asia/Taipei' or not isinstance(history.get('volumes'), dict)):
        raise ValueError('invalid_capacity_history')
    stored = history['volumes']
    if any(key not in VOLUMES or not isinstance(value, list) or len(value) > CAPACITY_HISTORY_DAYS
           for key, value in stored.items()):
        raise ValueError('invalid_capacity_history_volumes')
    changed = False
    for volume in volumes:
        identity = volume.get('id') if isinstance(volume, dict) else None
        cap = volume.get('capacity') if isinstance(volume, dict) else None
        if identity not in VOLUMES or not isinstance(cap, dict) or cap.get('state') != 'measured' or not valid_capacity(cap):
            continue
        when = epoch(cap.get('observed_at_utc'))
        if (when is None or not -5 <= timestamp - when <= 180
                or datetime.fromtimestamp(when, ZoneInfo('Asia/Taipei')).date().isoformat() != today
                or not isinstance(cap.get('source'), str) or not cap['source']):
            continue
        entries = stored.setdefault(identity, [])
        if any(not isinstance(row, dict) or not isinstance(row.get('date'), str) for row in entries):
            raise ValueError('invalid_capacity_history_rows')
        if any(row['date'] == today for row in entries):
            continue
        entries.append({'date': today, 'observed_at_utc': cap['observed_at_utc'],
                        'source': cap['source'], 'total_bytes': cap['total_bytes'],
                        'used_bytes': cap['used_bytes'], 'available_bytes': cap['available_bytes']})
        entries.sort(key=lambda row: row['date'])
        del entries[:-CAPACITY_HISTORY_DAYS]
        changed = True
    if changed:
        history['updated_at_utc'] = observed.astimezone(timezone.utc).isoformat()
        history['definition'] = 'Disk used-byte observations; net change is not source ingestion. WSL is contained in C.'
        atomic_write_json(history_path, history)
    return changed


class SingleFlightCapacityProbe:
    """Keep a slow native/remote probe off the minute publication path.

    At most one probe can run. Pending or failed work retains the previous
    observation and its original clock; it never makes old capacity look new.
    """
    def __init__(self, executor, config, initial=None, *, observe=None):
        self.executor = executor
        self.config = config
        self.value = initial if isinstance(initial, dict) else {}
        self.future = None
        self.observe = observe_capacities if observe is None else observe
        self.lock = Lock()

    def _finish(self):
        try:
            value = self.future.result()
            if not isinstance(value, dict):
                raise ValueError('capacity_probe_not_mapping')
            self.value = value
        except Exception as exc:
            print(json.dumps({'state': 'capacity_probe_unavailable', 'error_code': type(exc).__name__}), flush=True)
        finally:
            self.future = None

    def poll(self):
        with self.lock:
            if self.future is not None and self.future.done():
                self._finish()
                return self.value
            if self.future is None:
                self.future = self.executor.submit(self.observe, self.config)
                try:
                    # A stalled WSL interop subprocess never holds up the
                    # minute publication for its full timeout.
                    self.future.result(timeout=0.25)
                except FutureTimeout:
                    return self.value
                except Exception:
                    pass  # _finish reports the type without leaking the message.
                self._finish()
            return self.value

    def prefetch(self):
        """Start the next actual sample shortly before publication, at most one."""
        with self.lock:
            if self.future is not None and self.future.done():
                self._finish()
            if self.future is None:
                try:
                    self.future = self.executor.submit(self.observe, self.config)
                except RuntimeError:
                    # Observer shutdown may race a daemon prefetch timer.
                    return


class SingleFlightOperationsProbe:
    """A slow receipt census must not block capacity/runtime publication.

    Only one read-only collection runs, with its own immutable input context.
    Until it finishes, both metadata and rate history keep their original
    clocks. Checkpoint history only when a new complete result is harvested.
    """
    def __init__(self, executor, repo, config, operations, history, *, collect):
        self.executor, self.repo, self.config = executor, repo, config
        self.operations, self.history = operations, history
        self.collect, self.future = collect, None
        self.lock = Lock()

    def _harvest_locked(self):
        changed = False
        if self.future is not None and self.future.done():
            try:
                operations, history = self.future.result()
                if not isinstance(operations, dict) or not isinstance(history, dict):
                    raise ValueError('operations_probe_result_not_mapping')
                self.operations, self.history = operations, history
                changed = True
            except Exception as exc:
                print(json.dumps({'state':'operations_observer_unavailable',
                                  'error_code':type(exc).__name__}), flush=True)
            finally:
                self.future = None
        return self.operations, self.history, changed

    def _submit_if_idle(self, runtime, capacities):
        if self.future is None:
            self.future = self.executor.submit(self.collect, self.repo, self.config,
                self.history, runtime=runtime, capacities=capacities)

    def harvest(self):
        with self.lock:
            return self._harvest_locked()

    def poll(self, *, runtime, capacities):
        with self.lock:
            operations, history, changed = self._harvest_locked()
            if not changed:
                self._submit_if_idle(runtime, capacities)
            return operations, history, changed

    def prefetch(self, *, runtime, capacities):
        with self.lock:
            try:
                self._submit_if_idle(runtime, capacities)
            except RuntimeError:
                return  # Shutdown can race a daemon timer.

    def wait_pending(self, *, timeout):
        """Use time between scheduled publications for a sample already in flight."""
        with self.lock:
            pending = self.future
        if pending is not None:
            wait_futures((pending,), timeout=timeout)
        return self.harvest()


def _merge_operations_projection(snapshot, operations):
    offline = snapshot.get('operations', {}).get('offline_replay_projection')
    snapshot['operations'] = dict(operations)
    if offline is not None:
        snapshot['operations']['offline_replay_projection'] = offline
    health = operations.get('migration_health')
    if isinstance(health, dict) and snapshot.get('volumes'):
        from stockagent.data_sync.storage_migration_health import project_capacity

        samples = {row['id']: row.get('capacity') for row in snapshot['volumes']
                   if row['id'] in {'penguin-workspace', 'penguin-e', 'penguin-d'}}
        snapshot['operations']['migration_health'] = project_capacity(health, samples)


def _write_operations_history(path, history):
    try:
        atomic_write_json(path, history)
    except (OSError, ValueError, TypeError) as exc:
        print(json.dumps({"state": "operations_history_unavailable", "error_code": type(exc).__name__}), flush=True)


class SingleFlightSourceProbes:
    """Isolate deep D metadata reads from the live C/E progress roster.

    One outstanding future per enrolled family; a hung filesystem read never
    adds more work to that family. Cached rows keep their own validation clock.
    These results never authorize lifecycle work or retirement.
    """
    # E maintenance reads only bounded C control JSON and local mount metadata.
    # Keep it on the current minute's wave instead of queuing it behind deep
    # D inventories; saturated cold readers must not hide completed capacity.
    KINDS=frozenset({'private_subset_reuse','handoff_index_archive','workspace_cold_inventory',
                     'tw_rescue_original_manifests','training_rescue_manifests'})
    FAMILY_KINDS={'handoff_index_archive':frozenset({'handoff_index_archive','handoff_index_D_storage','handoff_index_D'})}
    # Fixed-source stage receipts are bounded control data, not a recursive
    # census. Submit their next single-flight read on the next minute poll.
    # Deep cold inventories retain the five-minute observation cadence.
    EACH_POLL_KINDS=frozenset({'private_subset_reuse','handoff_index_archive','workspace_cold_inventory'})
    def __init__(self,executor,operations=None):
        self.executor,self.entries,self.lock=executor,{},Lock()
        value=operations if isinstance(operations,dict) else {}
        rows=value.get('tasks') if isinstance(value.get('tasks'),list) else []
        for kind in self.KINDS:
            family=self.FAMILY_KINDS.get(kind,{kind})
            cached=[copy.deepcopy(row) for row in rows if isinstance(row,dict) and row.get('kind') in family][:256]
            stamp=value.get('observed_at_utc') if epoch(value.get('observed_at_utc')) else None
            self.entries[kind]={'rows':cached,'observed_at_utc':stamp,'future':None,'next_at':0.,'failed':False}

    @staticmethod
    def observe(read,submitted_at):
        rows=list(read())
        if len(rows)>256 or any(not isinstance(row,dict) for row in rows):
            raise ValueError('cold_metadata_family_result_exceeds_bound')
        return rows,submitted_at

    def read(self,kind,read,*,now):
        if kind not in self.KINDS:
            return list(read())
        from stockagent.data_sync.storage_progress import task,iso
        with self.lock:
            item=self.entries[kind]
            future=item['future']
            if future is not None and future.done():
                try:
                    rows,stamp=future.result()
                    item.update(rows=rows,observed_at_utc=iso(stamp),failed=False)
                except Exception as exc:
                    item['failed']=True
                    print(json.dumps({'state':'cold_metadata_observer_unavailable',
                        'family':kind,'error_code':type(exc).__name__}),flush=True)
                item.update(future=None,next_at=now+(
                    0. if kind in self.EACH_POLL_KINDS and not item['failed'] else 300.))
            if item['future'] is None and now>=item['next_at']:
                item.update(future=self.executor.submit(self.observe,read,now),started_at=now)
            result=copy.deepcopy(item['rows'])
            for row in result:
                # Both the receipt's counter clock and the earlier metadata
                # check survive reuse. Fresh fast sources cannot renew them.
                row['_source_metadata_observed_at_utc']=row.get('checked_at_utc') or item['observed_at_utc']
            if ((item['future'] is not None and (kind not in self.EACH_POLL_KINDS
                    or not result or now-item.get('started_at',now)>=60)) or item['failed']):
                status=task('cold_metadata_observation',kind,state='waiting',phase='cold_metadata_probe',
                    observed=item.get('started_at',now),reason='cold_metadata_probe_failed'
                    if item['failed'] else 'cold_metadata_probe_pending')
                status['subject']='cold-check-'+kind
                if item['future'] is None:
                    status['next_attempt_at_utc']=iso(item['next_at'])
                result.append(status)
            return result


def merge_independent_local_capacity(slow, local):
    """Use fresh guest measurements without attaching old native allocation."""
    result = dict(slow) if isinstance(slow, dict) else {}
    for identity, current in (local.items() if isinstance(local, dict) else []):
        if not isinstance(current, dict):
            continue
        if identity in {'penguin-wsl', 'penguin-workspace'}:
            prior = result.get(identity, {})
            prior_time = (epoch(prior.get('observed_at_utc'))
                          if isinstance(prior, dict) and prior.get('state') == 'measured' else None)
            current_time = epoch(current.get('observed_at_utc')) if current.get('state') == 'measured' else None
            if prior_time is None or current_time is not None and current_time >= prior_time:
                result[identity] = current
        elif identity in {'penguin-c', 'penguin-d', 'penguin-e'}:
            native = result.get(identity)
            native_time = epoch(native.get('observed_at_utc')) if isinstance(native, dict) else None
            local_time = epoch(current.get('observed_at_utc'))
            if (not isinstance(native, dict) or native.get('state') != 'measured'
                    or native_time is None or local_time is not None and local_time - native_time > 60):
                result[identity] = current
    return result


def receiver_aligned_delay(receiver, *, now):
    """Observe the paired minute receipt after its usual delivery window."""
    stamp = epoch(receiver.get('generated_at_utc')) if isinstance(receiver, dict) else None
    if stamp is None or not -5 <= now - stamp <= 180:
        return None
    first = stamp + 12
    cycles = max(0, math.ceil((now + 1 - first) / 60))
    return max(1., min(60., first + cycles * 60 - now))


def observe_archive_return(capacity, history, now):
    """Read the enrolled return owners without waiting for the operations census."""
    from stockagent.data_sync import archive_return_progress as ar, packed_object_placement as placement

    stamp = epoch(capacity.get("observed_at_utc"))
    if capacity.get("state") == "measured" and stamp is not None and -5 <= now - stamp <= 90:
        free = capacity.get("available_bytes")
    else:
        from stockagent.data_sync.cold_primary import _check_d_primary_mount

        _check_d_primary_mount(placement.AUTHORITY)
        fs = os.statvfs(placement.AUTHORITY)
        free = fs.f_bavail * fs.f_frsize
    current, history = ar.observe(
        ar.document(placement.STATE / "workspace-headroom.json"),
        ar.document(Path("/var/lib/stockagent-cold-tiers/return-capacity.json")),
        ar.document(placement.STATE / ar.REFERENCE), history, now=now, free=free,
    )
    if current is not None:
        ar.holders(current)
    return current, history


def monitor(config_path: Path, output: Path, repo: Path, *, watch=False):
    """One owner lock; capacity keeps running while the census worker is busy."""
    config = load_config(config_path)
    if config["observer_node_id"] == "penguin" and not os.environ.get("WSL_DISTRO_NAME"):
        from stockagent.runtime_identity import enrolled_wsl_distribution
        os.environ["WSL_DISTRO_NAME"] = enrolled_wsl_distribution(repo)
    output.parent.mkdir(parents=True, exist_ok=True)
    lock_path = output.with_suffix(".lock")
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            previous = read_snapshot(output)
        except (OSError, ValueError):
            previous = {}
        rows = {row["id"]: row for row in previous.get("volumes", []) if isinstance(row, dict) and row.get("id") in VOLUMES}
        if any(v['id']=='penguin-workspace' for v in config['volumes']):
            rows.setdefault('penguin-workspace', {'id': 'penguin-workspace'})['contained_in'] = 'penguin-e'
        interrupted = set()
        for identity, row in rows.items():
            group = row.get('classification')
            if isinstance(group, dict) and group.get('state') == 'scanning':
                interrupted.add(identity)
                # A previous process cannot still own a scan under this lock.
                # Preserve only actual observed partial data and its clock.
                row['classification'] = ({**group, 'state': 'partial',
                    'reason': 'previous_census_interrupted'} if isinstance(group.get('tree'), list)
                    and nonnegative(group.get('allocated_bytes')) is not None
                    else {'state': 'not_scanned', 'reason': 'previous_census_interrupted', 'tree': []})
        tier_status = previous.get("cold_tiers")
        return_enrolled = config['observer_node_id'] == 'penguin' and any(
            volume['id'] == 'penguin-d' for volume in config['volumes'])
        return_observation = previous.get("archive_return") if return_enrolled else None
        return_history_path=output.with_name("archive-return-minute-history.json")
        try:
            return_history=read_snapshot(return_history_path) if return_enrolled else {}
        except (OSError,ValueError):
            return_history={}
        operations = previous.get("operations")
        runtime = previous.get("runtime")
        receiver_runtime = {}  # Private in-memory CPU delta; never serialized into a receipt.
        history_path = output.with_name("storage_operations_history.json")
        try:
            operation_history = read_snapshot(history_path)
        except (OSError, ValueError):
            operation_history = {}
        offline_history_path = output.with_name('storage_offline_candidates_history.json')
        try:
            offline_history = read_snapshot(offline_history_path)
        except (OSError, ValueError):
            offline_history = {}
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="storage-census") as pool, \
                ThreadPoolExecutor(max_workers=1, thread_name_prefix="storage-capacity") as capacity_pool, \
                ThreadPoolExecutor(max_workers=1, thread_name_prefix="storage-local-capacity") as local_capacity_pool, \
                ThreadPoolExecutor(max_workers=1, thread_name_prefix="storage-operations") as operations_pool, \
                ThreadPoolExecutor(max_workers=2, thread_name_prefix="storage-cold-metadata") as cold_metadata_pool:
            initial_capacities = {identity: row['capacity'] for identity, row in rows.items()
                                  if isinstance(row.get('capacity'), dict)}
            capacity_probe = SingleFlightCapacityProbe(capacity_pool, config, initial_capacities) if watch else None
            local_capacity_probe = (SingleFlightCapacityProbe(local_capacity_pool, config, initial_capacities,
                                     observe=observe_local_capacities)
                                    if watch and config.get('independent_local_capacity') is True else None)

            def prefetch_capacities():
                capacity_probe.prefetch()
                if local_capacity_probe is not None:
                    local_capacity_probe.prefetch()

            operations_probe = None
            if watch and config['observer_node_id']=='penguin' and isinstance(config.get('operations'),dict):
                from stockagent.data_sync.storage_progress import collect
                cold_metadata=SingleFlightSourceProbes(cold_metadata_pool,operations)
                def observe_operations(repo,config,history,**kwargs):
                    return collect(repo,config,history,source_reader=cold_metadata.read,**kwargs)
                operations_probe = SingleFlightOperationsProbe(operations_pool,repo,config,
                    operations,operation_history,collect=observe_operations)
            job = None
            job_progress = None
            specs = [(r, None) for r in config["volumes"]]
            if config.get("remote"):
                specs.insert(0, (config["remote"], config["remote"]))
            due = {}
            for volume, _ in specs:
                group = rows.get(volume["id"], {}).get("classification") or {}
                last = epoch(group.get("observed_at_utc"))
                remote = config.get("remote") if volume["id"] == (config.get("remote") or {}).get("id") else None
                compatible = (group.get('state') in {'complete', 'partial'}
                              and group.get("fingerprint") == census_fingerprint(config, volume, remote))
                needs_resume = (volume['id'] in interrupted or group.get('preempted') is True
                                or group.get('deferred_reason') is not None
                                or group.get('reason') == 'previous_census_interrupted')
                due[volume["id"]] = (last + config["classification_interval_seconds"]) if (
                    not needs_resume and compatible and last and last <= time.time()+300) else 0.
            job_identity = None
            job_fingerprint = None
            job_previous = None
            aligned_to_receiver = False
            while True:
                started = time.monotonic()
                observations = capacity_probe.poll() if capacity_probe else observe_capacities(config)
                if local_capacity_probe:
                    observations = merge_independent_local_capacity(observations, local_capacity_probe.poll())
                for identity, cap in observations.items():
                    if identity == "contained_in":
                        rows.setdefault("penguin-wsl", {"id": "penguin-wsl"})["contained_in"] = cap
                        continue
                    row = rows.setdefault(identity, {"id": identity})
                    row["capacity"] = retain_observation(row.get("capacity") or {}, cap)
                if config.get("receipt_root"):
                    for identity, group in receipt_classifications(Path(config["receipt_root"])).items():
                        rows.setdefault(identity, {"id": identity})["classification"] = group
                if job is not None and job.done():
                    group = job.result()
                    group["fingerprint"] = job_fingerprint
                    row = rows.setdefault(job_identity, {"id": job_identity})
                    if group['state'] == 'deferred':
                        row['classification'] = {**(job_previous or {'state': 'not_scanned'}),
                                                 'deferred_reason': group['reason']}
                        due[job_identity] = time.time() + 60
                    else:
                        row["classification"] = retain_observation(row.get("classification") or {}, group)
                        if group.get('preempted'):
                            row['classification']['deferred_reason'] = group['reason']
                        due[job_identity] = time.time() + (60 if group.get('preempted') else
                            900 if group["state"] == "unavailable" else config["classification_interval_seconds"])
                    job = None
                    job_progress = None
                    job_previous = None
                elif job is not None and job_progress is not None:
                    group = job_progress.snapshot()
                    if group is not None:
                        group['fingerprint'] = job_fingerprint
                        rows.setdefault(job_identity, {'id': job_identity})['classification'] = group
                if watch and job is None:
                    for volume, remote in specs:
                        identity = volume["id"]
                        if time.time() < due[identity]:
                            continue
                        is_local = config['observer_node_id'] == 'penguin' and remote is None
                        row = rows.setdefault(identity, {"id": identity})
                        reason = local_census_priority_reason(volume, repo) if is_local else None
                        if reason:
                            row['classification'] = {**(row.get('classification') or {'state': 'not_scanned'}),
                                                     'deferred_reason': reason}
                            due[identity] = time.time() + 60
                            continue
                        previous_group = row.get('classification') or {}
                        row["classification"] = {**previous_group, "state": "scanning", "started_at_utc": utc()}
                        row['classification'].pop('deferred_reason', None)
                        job_progress = CensusProgress()
                        options = {'wave_lock': RETIREMENT_WAVE_LOCK} if is_local else {}
                        job = pool.submit(census, volume, repo, depth=config["classification_depth"],
                                          timeout=config["classification_timeout_seconds"], remote=remote,
                                          previous=previous_group, progress=job_progress, **options)
                        job_identity = identity
                        job_fingerprint = census_fingerprint(config, volume, remote)
                        job_previous = previous_group
                        break
                snapshot = {"contract": CONTRACT, "observer_node_id": config["observer_node_id"], "generated_at_utc": utc(),
                            "classification_interval_seconds": config["classification_interval_seconds"], "volumes": list(rows.values())}
                operations_changed = False
                if config["observer_node_id"] == "penguin":
                    from stockagent.data_sync.frozen_sqlite_status import collect as collect_frozen_sqlite
                    try:
                        snapshot['frozen_sqlite']=collect_frozen_sqlite(Path('/srv/stockagent-workspace'),
                            Path('/var/lib/stockagent/packed-object-placement'))
                    except (OSError,ValueError,KeyError,TypeError,RuntimeError):
                        snapshot['frozen_sqlite']=None
                    from stockagent.data_sync.storage_runtime import collect as collect_runtime
                    try:
                        receiver = receiver_snapshot(Path(config["receipt_root"])) if config.get("receipt_root") else None
                    except (OSError, ValueError, KeyError, TypeError):
                        receiver = None
                    runtime = collect_runtime(runtime, observations.get("vastai1T-disk"), receiver=receiver)
                    snapshot["runtime"] = runtime
                    if isinstance(config.get("operations"), dict):
                        from stockagent.data_sync.storage_progress import collect
                        try:
                            if operations_probe is not None:
                                operations, operation_history, operations_changed = operations_probe.poll(
                                    runtime=runtime,capacities=observations)
                            else:
                                operations, operation_history = collect(repo, config, operation_history,
                                    runtime=runtime, capacities=observations)
                                operations_changed = True
                        except (OSError, ValueError, TypeError) as exc:
                            # Don't hide capacity or refresh an old progress clock.
                            print(json.dumps({"state": "operations_observer_unavailable",
                                              "error_code": type(exc).__name__}), flush=True)
                    if isinstance(operations, dict):
                        _merge_operations_projection(snapshot, operations)
                    if isinstance(config.get('operations'), dict):
                        try:
                            from stockagent.data_sync import workspace_volume
                            from stockagent.data_sync.storage_progress import offline_replay_projection, CONTRACT as OPS_CONTRACT
                            workspace_config = workspace_volume.configuration()
                            workspace_volume.check(c=workspace_config)
                            projected, offline_history = offline_replay_projection(
                                Path(workspace_config['mount_point']), offline_history)
                            snapshot.setdefault('operations', {'contract': OPS_CONTRACT})['offline_replay_projection'] = projected
                            atomic_write_json(offline_history_path, offline_history)
                        except (OSError, ValueError, TypeError, SnapshotError) as exc:
                            print(json.dumps({'state': 'offline_candidates_observer_unavailable',
                                              'error_code': type(exc).__name__}), flush=True)
                    try:
                        candidate = read_snapshot(Path("/var/lib/stockagent-cold-tiers/status.json"))
                        if public_cold_tiers(candidate, now=time.time()) is not None:
                            tier_status = candidate
                    except (OSError, ValueError):
                        pass  # Missing tier metadata does not hide disk capacity.
                    if isinstance(tier_status, dict):
                        try:
                            recovery = read_snapshot(Path("/var/lib/stockagent-cold-tiers/return-capacity.json"))
                            if public_return_capacity(recovery, now=time.time()) is not None:
                                tier_status = {**tier_status, "return_capacity_recovery":recovery}
                        except (OSError, ValueError):
                            pass
                        snapshot["cold_tiers"] = tier_status
                    if return_enrolled:
                        try:
                            current, next_history = observe_archive_return(
                                rows.get("penguin-d", {}).get("capacity", {}), return_history, time.time())
                            if current is not None:
                                return_observation = current
                                if next_history != return_history:
                                    atomic_write_json(return_history_path, next_history)
                                return_history = next_history
                        except (OSError, ValueError, SnapshotError) as error:
                            print(json.dumps({"state": "archive_return_sample_unavailable",
                                              "error_code": type(error).__name__}), flush=True)
                    if return_observation is not None:
                        snapshot["archive_return"]=return_observation
                elif config["observer_node_id"] == "lab203":
                    from stockagent.data_sync.storage_runtime import receiver_host_observation
                    receiver_runtime, snapshot["host_runtime"] = receiver_host_observation(
                        receiver_runtime, now=time.time())
                if operations_probe is not None:
                    latest, latest_history, changed = operations_probe.harvest()
                    if changed:
                        operations_changed = True
                        operations, operation_history = latest, latest_history
                        _merge_operations_projection(snapshot, operations)
                if operations_changed:
                    _write_operations_history(history_path, operation_history)
                if config.get("pairing"):
                    from scripts.backup_delivery_receipt import signed
                    snapshot = signed({**snapshot, "pairing": config["pairing"]})
                atomic_write_json(output, snapshot)
                if watch and config["observer_node_id"] == "penguin":
                    try:
                        record_daily_capacity(output.with_name('storage_capacity_daily_history.json'), snapshot['volumes'])
                    except (OSError, ValueError, TypeError) as exc:
                        # A bad auxiliary history must not hide live capacity.
                        print(json.dumps({'state': 'capacity_history_unavailable',
                                          'error_code': type(exc).__name__}), flush=True)
                print(json.dumps({"state": "observed", "volumes": len(rows), "census_running": job is not None,
                                  "cycle_seconds": round(time.monotonic()-started, 3)}), flush=True)
                if not watch:
                    return
                remaining = max(1., config["capacity_interval_seconds"] - (time.monotonic()-started))
                if (watch and config['observer_node_id'] == 'penguin' and not aligned_to_receiver
                        and isinstance(receiver, dict)):
                    aligned = receiver_aligned_delay(receiver, now=time.time())
                    if aligned is not None:
                        remaining = aligned
                        aligned_to_receiver = True
                next_publication = time.monotonic() + remaining
                if capacity_probe is not None and remaining > 8:
                    # Prepare native and independent local samples before the
                    # next minute. Slow probes keep their true observation time.
                    timer = Timer(remaining - 6, prefetch_capacities)
                    timer.daemon = True
                    timer.start()
                if operations_probe is not None and remaining > 10:
                    # Give the asynchronous receipt collector a head start.
                    # The next publication harvests a recent sample without
                    # waiting for storage or duplicating the previous cycle.
                    timer = Timer(remaining - 8, operations_probe.prefetch,
                                  kwargs={'runtime': runtime, 'capacities': observations})
                    timer.daemon = True
                    timer.start()
                if operations_probe is not None and not config.get('pairing'):
                    # A sample that missed the regular publish can refresh the
                    # same local projection as soon as it completes. This main
                    # thread is still the sole writer of the dashboard file.
                    latest, latest_history, changed = operations_probe.wait_pending(timeout=remaining)
                    if changed:
                        operations, operation_history = latest, latest_history
                        _merge_operations_projection(snapshot, operations)
                        _write_operations_history(history_path, operation_history)
                        atomic_write_json(output, snapshot)
                time.sleep(max(0., next_publication-time.monotonic()))
