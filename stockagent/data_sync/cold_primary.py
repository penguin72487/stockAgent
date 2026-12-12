"""Proof boundary for penguin's explicitly accepted single-volume D cold store."""

from __future__ import annotations

import contextlib
from contextvars import ContextVar
import errno
import hashlib
import json
import os
import re
import stat
import subprocess
from pathlib import Path

from stockagent.data_sync.desync_snapshots import ResolvedSnapshot, SnapshotError
from stockagent.data_sync.packed_backup import BackupConfig, VolumeGuard
from stockagent.data_sync.packed_snapshots import (
    resolve_packed_snapshot_id,
    verify_packed_snapshot,
)


D_PRIMARY_MARKER = ".stockagent-d-primary"
D_PRIMARY_VOLUME_ID = "9ba6ab87-3889-40e7-90e4-9597dc88abaf"
D_PRIMARY_BACKING = "drvfs_msize8192"
NATIVE_D_PRIMARY = Path("/mnt/d/stockagent-cold-primary/packed")

# The in-process comparison covers the inputs of this revision's --check.
# A changed mount contract automatically keeps its ordinary per-pin checks.
_PIN_CHECKER = Path(__file__).resolve().parents[2] / 'scripts/mount_packed_d_cold.sh'
_PIN_CHECKER_SHA = '21b3059847197e55bc93721c0230cd80aba4ad1c7cae1b4bc17057f46314ae7d'
_PIN_READ_CHECK = ContextVar('stockagent_pin_read_check', default=None)


def _check_d_primary_mount(sync_root: Path) -> None:
    if sync_root.resolve() != Path("/srv/stockagent-packed"):
        raise SnapshotError("D cold primary must use the canonical packed root")
    checker = Path(__file__).resolve().parents[2] / "scripts/mount_packed_d_cold.sh"
    try:
        result = subprocess.run(
            ["/bin/bash", str(checker), "--check"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except OSError as exc:
        # FD exhaustion is not evidence that D: was unmounted. Keep the guard
        # fail-closed while retaining the actionable, non-secret error class.
        raise SnapshotError("D cold primary mount check failed: "
                            f"{type(exc).__name__} errno={exc.errno}") from exc
    except subprocess.TimeoutExpired as exc:
        raise SnapshotError("D cold primary mount check failed: checker timed out after 30s") from exc
    if result.returncode != 0:
        raise SnapshotError(
            "D cold primary mount check failed: " + result.stderr.strip()
        )


def _pin_mount_generation(canonical, *, volume=Path('/srv/stockagent-d-volume'), mountinfo=Path('/proc/self/mountinfo')):
    packed = volume/'stockagent-cold-primary/packed'
    directories = (volume, packed.parent, packed, canonical, packed/'.stfolder',
                   packed/'.local-state', canonical/'.local-state')
    controls = (_PIN_CHECKER, packed.parent/'volume.json', packed/D_PRIMARY_MARKER,
                canonical/D_PRIMARY_MARKER, packed/'.stignore', packed/'.local-state/node-id',
                canonical/'.local-state/node-id')
    paths = (*directories, *controls)
    watched = {os.fsencode(p) for item in paths for p in (item, *item.parents)}
    with mountinfo.open('rb') as stream:
        mounts = tuple(line for line in stream if line.split(b' ',5)[4] in watched)
    signatures = []
    for path in paths:
        info = path.lstat()
        if stat.S_ISLNK(info.st_mode):
            raise SnapshotError('redirected D mount input during the pin census')
        identity = (info.st_dev, info.st_ino, info.st_mode)
        if path in controls:
            identity += (info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_nlink)
            if path != packed/'.stignore':
                # NTFS timestamps can be preserved. Compare the actual marker
                # contents, including the enrolled checker, on each pin read.
                if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
                    raise SnapshotError('D mount identity control cannot be sampled')
                with os.fdopen(os.open(path, os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK), 'rb') as stream:
                    body = stream.read(65537)
                if len(body) != info.st_size:
                    raise SnapshotError('D mount identity control changed while reading')
                identity += (body,)
        signatures.append(identity)
    return mounts, tuple(signatures)


@contextlib.contextmanager
def pin_read_batch(canonical):
    """Reuse the full mount check only within one unchanged read-only pin census."""
    if canonical != Path('/srv/stockagent-packed') or hashlib.sha256(_PIN_CHECKER.read_bytes()).hexdigest() != _PIN_CHECKER_SHA:
        yield
        return
    try:
        baseline = _pin_mount_generation(canonical)
    except (OSError, SnapshotError):
        _check_d_primary_mount(canonical)
        yield  # Unusual layouts continue through the original guard for each pin.
        return
    # Fence both ends of the initial sample as well as every call inside it.
    _check_d_primary_mount(canonical)
    invalidated = False
    def check():
        nonlocal invalidated
        try:
            stable = _pin_mount_generation(canonical) == baseline
        except (OSError, SnapshotError):
            invalidated = True
            raise
        if not stable:
            invalidated = True
            raise SnapshotError('D mount generation changed during the pin census')
    check()
    owner_pid = os.getpid()
    active = True
    def check_while_active():
        if active and os.getpid() == owner_pid:
            check()
        else:
            _check_d_primary_mount(canonical)
    token = _PIN_READ_CHECK.set(check_while_active)
    try:
        yield
    finally:
        active = False
        _PIN_READ_CHECK.reset(token)
    check()
    if invalidated:
        raise SnapshotError('a pin observed a different D mount generation')
    _check_d_primary_mount(canonical)


def check_packed_read_mount(canonical):
    current = _PIN_READ_CHECK.get()
    if current is not None and canonical == Path('/srv/stockagent-packed'):
        current()
    else:
        _check_d_primary_mount(canonical)


def d_primary_read_alias(path: Path, *, private_immutable=False) -> Path:
    """Read one existing canonical object through the native D mount only.

    Locks, heads and authority remain canonical. The enrolled D volume and
    identical NTFS file ID, size and clock prove this is another namespace of the
    SAME physical object, not a second replica or a cached proof. The caller
    still hashes every byte and rechecks the canonical signature afterwards.
    """
    canonical = Path("/srv/stockagent-packed")
    _check_d_primary_mount(canonical)
    path = path.absolute()
    try:
        relative = path.relative_to(canonical)
    except ValueError as error:
        raise SnapshotError("D read alias outside canonical cold store") from error
    scope=relative.parts
    if private_immutable and scope[:2]==(".local-state","private-history"):
        from stockagent.data_sync.packed_object_placement import OBJECT
        member=Path(*scope[2:])
        if not OBJECT.fullmatch(member.as_posix()) or member.parent.name!=member.name[:2]:
            raise SnapshotError("private D readback requires a canonical immutable object")
        scope=member.parts
    if not scope or scope[0] != "objects" or path.resolve() != path:
        raise SnapshotError("native D fast reads are restricted to existing immutable objects")
    return _matching_d_file(path,canonical,relative)


def d_primary_incoming_alias(path: Path) -> Path:
    """Open only an original publisher's already-created, exact D incoming file."""
    canonical=Path("/srv/stockagent-packed")
    _check_d_primary_mount(canonical)
    relative=path.relative_to(canonical)
    if (not re.fullmatch(r'(?:\.local-state/private-history/)?\.local-state/incoming/object-[a-f0-9]{32}\.partial',
                         relative.as_posix()) or path.resolve(strict=True)!=path):
        raise SnapshotError("registered return needs its exact D incoming name")
    return _matching_d_file(path,canonical,relative)


def hash_mounted_d_file(path: Path, size: int, *, incoming=False) -> str:
    """Hash one enrolled NTFS inode, resuming on the 8 KiB mount if the fast mount refuses a read."""
    from stockagent.data_sync.windows_cold_io import _stable

    alias = d_primary_incoming_alias(path) if incoming else d_primary_read_alias(path, private_immutable=True)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    digest = hashlib.sha256()
    with contextlib.ExitStack() as stack:
        handles = []
        for name in (alias, path):
            before = name.lstat()
            fd = os.open(name, flags)
            stack.callback(os.close, fd)
            if (not stat.S_ISREG(before.st_mode) or before.st_size != size
                    or not _stable(before, os.fstat(fd))):
                raise SnapshotError('mounted D hash handle differs from the enrolled generation')
            handles.append((name, fd, before))
        fast, canonical = handles
        if (fast[2].st_ino, fast[2].st_mtime_ns) != (canonical[2].st_ino, canonical[2].st_mtime_ns):
            raise SnapshotError('mounted D hash handles differ')
        fd, offset, block = fast[1], 0, 4 * 1024**2
        while offset < size:
            try:
                data = os.pread(fd, min(block, size - offset), offset)
            except OSError as error:
                if error.errno != errno.ENOMEM:
                    raise
                if fd == fast[1]:
                    fd = canonical[1]
                elif block > 4096:
                    block = 4096
                else:
                    raise
                continue
            if not data:
                raise SnapshotError('mounted D hash ended before its expected length')
            digest.update(data)
            offset += len(data)
        if any(not _stable(before, os.fstat(fd)) or not _stable(before, name.lstat())
               for name, fd, before in handles):
            raise SnapshotError('mounted D hash generation changed')
    return digest.hexdigest()


def _matching_d_file(path,canonical,relative):
    if NATIVE_D_PRIMARY.resolve() != NATIVE_D_PRIMARY:
        raise SnapshotError("native D primary alias is redirected")
    try:
        mount = json.loads(subprocess.check_output(
            ["findmnt", "-J", "-T", str(NATIVE_D_PRIMARY), "-o", "TARGET,SOURCE,FSTYPE"], text=True))
        records = mount.get("filesystems", [])
        if len(records) != 1 or records[0].get("source") != "D:\\" or records[0].get("fstype") != "9p":
            raise SnapshotError("native D alias is not the enrolled physical D drive")
        if (NATIVE_D_PRIMARY / D_PRIMARY_MARKER).read_bytes() != (canonical / D_PRIMARY_MARKER).read_bytes():
            raise SnapshotError("native/canonical D authority markers differ")
        alias = NATIVE_D_PRIMARY / relative
        if alias.resolve() != alias:
            raise SnapshotError("native D object is redirected")
        first, second = path.lstat(), alias.lstat()
        # st_dev differs between the two 9p mounts. NTFS file IDs do not.
        # 9p mounts can project different permission bits for the same NTFS
        # file (observed 0777 vs 0744). Those bits are not the identity or the
        # original artifact's portable mode; that mode lives in its manifest.
        # Require both file types, every identity/clock field and full caller
        # hashing, without changing either object's permissions.
        fields = ("st_ino", "st_size", "st_mtime_ns", "st_uid", "st_gid", "st_nlink")
        if any(getattr(first, key) != getattr(second, key) for key in fields):
            raise SnapshotError("native D object identity differs from canonical inode")
        import stat
        if not stat.S_ISREG(first.st_mode) or not stat.S_ISREG(second.st_mode):
            raise SnapshotError("D read alias is not a regular immutable object")
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        raise SnapshotError("cannot validate native D read alias") from error
    return alias


def verify_cold_resilience(
    sync_root: Path,
    resolved: ResolvedSnapshot,
    backup_config: Path,
) -> dict[str, bool | str]:
    """Verify the applicable cold proof without claiming a same-disk backup.

    The D-primary marker changes the policy only after the exact canonical
    mount check passes. Without it, the established independent-backup proof
    remains mandatory. This function never substitutes a second-copy claim.
    """

    marker = sync_root / D_PRIMARY_MARKER
    if marker.is_symlink():
        raise SnapshotError("D cold primary marker is redirected")
    if marker.exists():
        if not marker.is_file():
            raise SnapshotError("D cold primary marker is not a file")
        try:
            identity = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise SnapshotError("D cold primary marker is invalid") from exc
        if identity != {
            "schema_version": 1,
            "volume_id": D_PRIMARY_VOLUME_ID,
            "backing": D_PRIMARY_BACKING,
            "authority_node_id": "penguin",
            "resilience": "single_d_volume",
        }:
            raise SnapshotError("D cold primary marker identity mismatch")
        _check_d_primary_mount(sync_root)
        return {
            "backup_verified": False,
            "cold_primary_verified": True,
            "resilience": "single_d_volume",
        }

    cfg = BackupConfig.load(backup_config)
    if cfg.source.resolve() != sync_root.resolve():
        raise SnapshotError("backup configuration source differs from the packed root")
    VolumeGuard(cfg).check()
    backup = resolve_packed_snapshot_id(
        cfg.destination,
        str(resolved.manifest["dataset"]),
        str(resolved.manifest["snapshot_id"]),
    )
    if backup.manifest_sha256 != resolved.manifest_sha256:
        raise SnapshotError(
            "independent backup manifest differs from current cold release"
        )
    verify_packed_snapshot(cfg.destination, backup)
    return {
        "backup_verified": True,
        "cold_primary_verified": False,
        "resilience": "independent_c_and_d",
    }
