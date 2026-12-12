"""Conservative content deduplication for stable artifact files.

The deduplicator keeps every logical path and replaces byte-identical regular
files with hard links.  Mutable runtime trees and recently modified files are
excluded so independent writers cannot accidentally share an inode.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import stat
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Iterable

from stockagent.data_sync.desync_snapshots import _fsync_directory, sha256_file
from stockagent.data_sync.working_set_policy import on_demand_mounts


DEFAULT_EXCLUDED_TOP = frozenset(
    {
        "daily_downloader",
        "data_capture",
        "data_locks",
        "data_refresh",
        "data_repair",
        "discord_bot",
        "live",
        "live_signals",
        "logs",
        "orders",
        "run_logs",
    }
)
DEFAULT_EXCLUDED_SUFFIXES = frozenset({".jsonl", ".lock", ".log", ".pid"})
SAMPLE_BYTES = 64 * 1024


@dataclasses.dataclass(frozen=True)
class ArtifactFile:
    relative: str
    device: int
    inode: int
    size: int
    blocks: int
    mode: int
    uid: int
    gid: int
    mtime_ns: int
    xattrs: tuple[tuple[str, bytes], ...]

    @classmethod
    def from_path(cls, root: Path, path: Path) -> "ArtifactFile":
        metadata = path.stat(follow_symlinks=False)
        xattrs = tuple(
            (name, os.getxattr(path, name, follow_symlinks=False))
            for name in sorted(os.listxattr(path, follow_symlinks=False))
        )
        return cls(
            relative=path.relative_to(root).as_posix(),
            device=metadata.st_dev,
            inode=metadata.st_ino,
            size=metadata.st_size,
            blocks=metadata.st_blocks,
            mode=stat.S_IMODE(metadata.st_mode),
            uid=metadata.st_uid,
            gid=metadata.st_gid,
            mtime_ns=metadata.st_mtime_ns,
            xattrs=xattrs,
        )

    def signature(self) -> tuple[int, int, int, int]:
        return self.device, self.inode, self.size, self.mtime_ns


@dataclasses.dataclass(frozen=True)
class DuplicateGroup:
    sha256: str
    size: int
    canonical: ArtifactFile
    duplicates: tuple[ArtifactFile, ...]

    @property
    def reclaimable_bytes(self) -> int:
        return self.size * len(self.duplicates)

    @property
    def reclaimable_allocated_bytes(self) -> int:
        return sum(item.blocks * 512 for item in self.duplicates)


class ImmutableSourceBatch:
    """Durably finish source aliases before a caller publishes its manifest.

    Payloads keep their individual fsync and full SHA checks. Directory entries
    are synced once per directory, including ancestors, on context exit. A
    failed or interrupted context never grants publication or source retirement.
    The caller must publish the completion manifest only after successful exit.
    """

    def __init__(self) -> None:
        self._state = 'new'
        self._directories: dict[Path, tuple[int, int]] = {}

    def _require_active(self) -> None:
        if self._state != 'active':
            raise ValueError('immutable source batch is not active')

    def __enter__(self) -> ImmutableSourceBatch:
        if self._state != 'new':
            raise ValueError('immutable source batches cannot be reused')
        self._state = 'active'
        return self

    def _record_directory(self, directory: Path) -> None:
        self._require_active()
        while True:
            if directory.resolve() != directory:
                raise ValueError('immutable source batch directory is redirected')
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode):
                raise ValueError('immutable source batch requires ordinary directories')
            identity = (info.st_dev, info.st_ino)
            if directory in self._directories:
                if self._directories[directory] != identity:
                    raise ValueError('immutable source batch directory identity changed')
                return
            self._directories[directory] = identity
            if directory.parent == directory:
                return
            directory = directory.parent

    def __exit__(self, exc_type, exc, traceback) -> bool:
        self._require_active()
        self._state = 'synchronizing'
        try:
            for directory, identity in sorted(self._directories.items(),
                    key=lambda item: (-len(item[0].parts), str(item[0]))):
                if directory.resolve() != directory:
                    raise ValueError('immutable source batch directory is redirected')
                fd = os.open(directory, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0)
                    | getattr(os, 'O_NOFOLLOW', 0))
                try:
                    info = os.fstat(fd)
                    if (not stat.S_ISDIR(info.st_mode)
                            or (info.st_dev, info.st_ino) != identity):
                        raise ValueError('immutable source batch directory identity changed')
                    os.fsync(fd)
                    after = directory.lstat()
                    if (directory.resolve() != directory
                            or (after.st_dev, after.st_ino) != identity):
                        raise ValueError('immutable source batch directory changed during sync')
                finally:
                    os.close(fd)
        finally:
            self._state = 'closed'
        return False


def link_immutable_source(
    source: Path, destination: Path, object_root: Path, expected_sha256: str, *,
    batch: ImmutableSourceBatch | None = None,
) -> None:
    """Copy a verified source once, then link immutable local evidence aliases.

    Never hard-link the mutable producer itself. This is node-local working
    state, not a packed release, a cold authority, or a completeness proof.
    Existing objects and aliases are verified and never overwritten.
    """

    if batch is not None:
        if not isinstance(batch, ImmutableSourceBatch):
            raise ValueError('explicit immutable source batch required')
        batch._require_active()
    if (
        len(expected_sha256) != 64
        or any(c not in "0123456789abcdef" for c in expected_sha256)
    ):
        raise ValueError("invalid immutable source SHA-256")
    destination = destination.absolute()
    object_root = object_root.absolute()
    for directory in (destination.parent, object_root / expected_sha256[:2]):
        if directory.resolve(strict=False) != directory:
            raise ValueError("immutable evidence directory is redirected")
        directory.mkdir(parents=True, exist_ok=True)
        if directory.resolve() != directory:
            raise ValueError("immutable evidence directory is redirected")
    object_path = object_root / expected_sha256[:2] / expected_sha256
    if destination.parent.stat().st_dev != object_path.parent.stat().st_dev:
        raise ValueError("immutable evidence aliases must share a filesystem")

    def verify(path: Path) -> None:
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode) or sha256_file(path) != expected_sha256:
            raise ValueError(f"immutable source hash/type mismatch: {path}")
        after = path.lstat()
        # Adding another immutable alias changes ctime/nlink, not the payload.
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns
        ):
            raise ValueError(f"immutable source changed during verification: {path}")

    if os.path.lexists(destination):
        verify(destination)
        if batch is not None:
            batch._record_directory(destination.parent)
        return
    if not os.path.lexists(object_path):
        temporary = object_path.with_name(f".{expected_sha256}.{uuid.uuid4().hex}.partial")
        try:
            before = source.lstat()
            if not stat.S_ISREG(before.st_mode):
                raise ValueError("immutable source input is not a regular file")
            digest = hashlib.sha256()
            with source.open("rb") as reader, temporary.open("xb") as writer:
                while chunk := reader.read(8 * 1024 * 1024):
                    digest.update(chunk)
                    writer.write(chunk)
                writer.flush()
                os.fchmod(writer.fileno(), 0o444)
                os.fsync(writer.fileno())
            after = source.lstat()
            if digest.hexdigest() != expected_sha256 or (
                before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns
            ) != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                raise ValueError("immutable source changed during copy")
            try:
                os.link(temporary, object_path, follow_symlinks=False)
                if batch is None:
                    _fsync_directory(object_path.parent)
            except FileExistsError:
                pass  # Another publisher won; independently verify its bytes.
        finally:
            temporary.unlink(missing_ok=True)
    verify(object_path)
    if stat.S_IMODE(object_path.stat().st_mode) & 0o222:
        raise ValueError("immutable evidence object is writable")
    if batch is not None:
        batch._record_directory(object_path.parent)
    try:
        os.link(object_path, destination, follow_symlinks=False)
        if batch is None:
            _fsync_directory(destination.parent)
    except FileExistsError:
        verify(destination)
    if batch is not None:
        batch._record_directory(destination.parent)


def _iter_files(
    root: Path,
    *,
    cutoff_ns: int,
    excluded_top: frozenset[str],
    excluded_suffixes: frozenset[str],
    completed_roots: tuple[tuple[str, ...], ...] | None,
    blocked_roots: tuple[tuple[str, ...], ...],
) -> Iterable[ArtifactFile]:
    if completed_roots is not None and not completed_roots:
        return
    completed = set(completed_roots or ())
    blocked = set(blocked_roots)
    cold = on_demand_mounts()
    if root in cold or any(parent in cold for parent in root.parents):
        return
    # A branch without a complete owner or a complete descendant cannot yield
    # eligible files. Keep prefixes so a complete child of a blocked parent
    # remains reachable, preserving the existing most-specific-marker rule.
    complete_prefixes = {
        candidate[:depth]
        for candidate in completed
        for depth in range(len(candidate) + 1)
    }

    def owned(parts: tuple[str, ...]) -> bool:
        for depth in range(len(parts), -1, -1):
            prefix = parts[:depth]
            if prefix in blocked:
                return False
            if prefix in completed:
                return True
        return False

    for directory, dirnames, filenames in os.walk(root, followlinks=False):
        directory_path = Path(directory)
        if cold:
            dirnames[:] = [name for name in dirnames if directory_path / name not in cold]
        relative_directory = directory_path.relative_to(root).parts
        if directory_path == root:
            dirnames[:] = sorted(name for name in dirnames if name not in excluded_top)
        else:
            dirnames.sort()
        if completed_roots is not None:
            dirnames[:] = [
                name for name in dirnames
                if relative_directory + (name,) in complete_prefixes
                or owned(relative_directory + (name,))
            ]
            if not owned(relative_directory):
                continue
        for name in sorted(filenames):
            path = directory_path / name
            if path.suffix.lower() in excluded_suffixes:
                continue
            try:
                metadata = path.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue
            if (
                not stat.S_ISREG(metadata.st_mode)
                or metadata.st_size <= 0
                or metadata.st_mtime_ns > cutoff_ns
            ):
                continue
            yield ArtifactFile.from_path(root, path)


def _artifact_completion_roots(
    root: Path,
    *,
    excluded_top: frozenset[str] = DEFAULT_EXCLUDED_TOP,
) -> tuple[tuple[tuple[str, ...], ...], tuple[tuple[str, ...], ...]]:
    """Return complete and mutable run roots from lifecycle progress envelopes."""

    completed: list[tuple[str, ...]] = []
    blocked: list[tuple[str, ...]] = []
    root_name = os.fspath(root)
    cold = {os.fspath(path) for path in on_demand_mounts()}
    if root_name in cold or any(os.fspath(parent) in cold for parent in root.parents):
        return (), ()
    pending = [root_name]
    while pending:
        directory = pending.pop()
        if directory != root_name and os.path.islink(directory):
            continue
        children: list[str] = []
        has_marker = False
        try:
            # Only directory topology and one possible marker matter here.
            # Retain the fresh islink guard before descent, but do not build a
            # filename list or parse a Path for every unowned cache/shard
            # directory. No persistent topology index or content/hash reuse is
            # needed; all nested markers stay fresh on every audit.
            with os.scandir(directory) as entries:
                for entry in entries:
                    if entry.path in cold:
                        continue
                    try:
                        is_directory = entry.is_dir(follow_symlinks=False)
                    except OSError:
                        is_directory = False
                    if is_directory:
                        if directory != root_name or entry.name not in excluded_top:
                            children.append(entry.path)
                    elif entry.name == "progress.json":
                        # Match os.walk's filename classification for a marker
                        # symlink to a directory: never read/descend that link.
                        try:
                            has_marker = not entry.is_dir()
                        except OSError:
                            has_marker = True
        except OSError:
            continue  # Same unreadable/disappeared-directory behavior as walk.
        pending.extend(sorted(children, reverse=True))
        if not has_marker:
            continue
        path = Path(directory) / "progress.json"
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            payload = {}
        relative = Path(directory).relative_to(root).parts
        # Other producers also write progress.json (including array envelopes).
        # Only a lifecycle object can certify its own subtree as immutable; an
        # unreadable or differently shaped marker must block that subtree, not
        # abort unrelated completed runs or inherit their parent's permission.
        if (
            isinstance(payload, dict)
            and payload.get("state") == "complete"
            and payload.get("phase") == "complete"
        ):
            completed.append(relative)
        else:
            blocked.append(relative)
    return tuple(sorted(completed)), tuple(sorted(blocked))


def _hash_file(root: Path, item: ArtifactFile) -> str | None:
    path = root / item.relative
    try:
        before = path.stat(follow_symlinks=False)
    except (FileNotFoundError, OSError):
        return None
    if (
        before.st_dev,
        before.st_ino,
        before.st_size,
        before.st_mtime_ns,
    ) != item.signature():
        return None
    digest = hashlib.sha256()
    try:
        with path.open("rb", buffering=0) as stream:
            while chunk := stream.read(8 * 1024 * 1024):
                digest.update(chunk)
        after = path.stat(follow_symlinks=False)
    except (FileNotFoundError, OSError):
        return None
    if (
        after.st_dev,
        after.st_ino,
        after.st_size,
        after.st_mtime_ns,
    ) != item.signature():
        return None
    return digest.hexdigest()


def _sample_file(root: Path, item: ArtifactFile) -> str | None:
    """Cheap rejection filter only; a matching sample never proves equality."""

    path = root / item.relative
    try:
        before = path.stat(follow_symlinks=False)
        if (
            before.st_dev,
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
        ) != item.signature():
            return None
        digest = hashlib.blake2b(digest_size=16)
        with path.open("rb", buffering=0) as stream:
            digest.update(stream.read(SAMPLE_BYTES))
            if item.size > SAMPLE_BYTES:
                stream.seek(max(0, item.size - SAMPLE_BYTES))
                digest.update(stream.read(SAMPLE_BYTES))
        after = path.stat(follow_symlinks=False)
    except OSError:
        return None
    if (
        after.st_dev,
        after.st_ino,
        after.st_size,
        after.st_mtime_ns,
    ) != item.signature():
        return None
    return digest.hexdigest()


def find_duplicate_groups(
    root: Path,
    *,
    min_age_hours: float = 24.0,
    excluded_top: frozenset[str] = DEFAULT_EXCLUDED_TOP,
    excluded_suffixes: frozenset[str] = DEFAULT_EXCLUDED_SUFFIXES,
    require_complete_marker: bool = False,
) -> tuple[list[DuplicateGroup], dict[str, int]]:
    """Return exact duplicate groups and audit counters without changing files."""

    root = root.resolve()
    cutoff_ns = time.time_ns() - int(min_age_hours * 3600 * 1_000_000_000)
    completed_roots: tuple[tuple[str, ...], ...] | None = None
    blocked_roots: tuple[tuple[str, ...], ...] = ()
    if require_complete_marker:
        completed_roots, blocked_roots = _artifact_completion_roots(
            root, excluded_top=excluded_top
        )
    files = list(
        _iter_files(
            root,
            cutoff_ns=cutoff_ns,
            excluded_top=excluded_top,
            excluded_suffixes=excluded_suffixes,
            completed_roots=completed_roots,
            blocked_roots=blocked_roots,
        )
    )
    by_size: dict[int, list[ArtifactFile]] = defaultdict(list)
    for item in files:
        by_size[item.size].append(item)

    sampled_inodes = 0
    hashed_inodes = 0
    changed_while_hashing = 0
    exact: dict[
        tuple[int, int, str, int, int, int, tuple[tuple[str, bytes], ...]],
        list[ArtifactFile],
    ] = defaultdict(list)
    for size, candidates in sorted(by_size.items()):
        distinct: dict[tuple[int, int], ArtifactFile] = {}
        for item in candidates:
            distinct.setdefault((item.device, item.inode), item)
        if len(distinct) < 2:
            continue
        by_metadata: dict[
            tuple[int, int, int, int, tuple[tuple[str, bytes], ...]],
            list[ArtifactFile],
        ] = defaultdict(list)
        for item in distinct.values():
            by_metadata[
                (item.device, item.mode, item.uid, item.gid, item.xattrs)
            ].append(item)
        for matching_metadata in by_metadata.values():
            if len(matching_metadata) < 2:
                continue
            by_sample: dict[str, list[ArtifactFile]] = defaultdict(list)
            for item in matching_metadata:
                sample = _sample_file(root, item)
                if sample is None:
                    changed_while_hashing += 1
                    continue
                sampled_inodes += 1
                by_sample[sample].append(item)
            for matching_sample in by_sample.values():
                if len(matching_sample) < 2:
                    continue
                for item in matching_sample:
                    digest = _hash_file(root, item)
                    if digest is None:
                        changed_while_hashing += 1
                        continue
                    hashed_inodes += 1
                    exact[
                        (
                            item.device,
                            size,
                            digest,
                            item.mode,
                            item.uid,
                            item.gid,
                            item.xattrs,
                        )
                    ].append(item)

    groups: list[DuplicateGroup] = []
    for (
        _device,
        size,
        digest,
        _mode,
        _uid,
        _gid,
        _xattrs,
    ), matches in exact.items():
        if len(matches) < 2:
            continue
        ordered = sorted(
            matches,
            key=lambda item: (-item.mtime_ns, len(Path(item.relative).parts), item.relative),
        )
        groups.append(
            DuplicateGroup(
                sha256=digest,
                size=size,
                canonical=ordered[0],
                duplicates=tuple(ordered[1:]),
            )
        )
    groups.sort(key=lambda item: (-item.reclaimable_bytes, item.canonical.relative))
    counters = {
        "eligible_files": len(files),
        "eligible_bytes": sum(item.size for item in files),
        "same_size_groups": sum(1 for value in by_size.values() if len(value) > 1),
        "sampled_distinct_inodes": sampled_inodes,
        "hashed_distinct_inodes": hashed_inodes,
        "changed_while_hashing": changed_while_hashing,
        "exact_duplicate_groups": len(groups),
        "duplicate_inodes": sum(len(group.duplicates) for group in groups),
        "reclaimable_logical_bytes": sum(group.reclaimable_bytes for group in groups),
        "reclaimable_allocated_bytes": sum(
            group.reclaimable_allocated_bytes for group in groups
        ),
        "completed_marker_roots": len(completed_roots or ()),
        "blocked_marker_roots": len(blocked_roots),
    }
    return groups, counters


def apply_duplicate_groups(
    root: Path, groups: Iterable[DuplicateGroup]
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Atomically hard-link audited duplicates, revalidating every byte first."""

    root = root.resolve()
    replaced: list[dict[str, object]] = []
    skipped: list[dict[str, object]] = []
    for group in groups:
        canonical_path = root / group.canonical.relative
        canonical_digest = _hash_file(root, group.canonical)
        if canonical_digest != group.sha256:
            skipped.append(
                {"path": group.canonical.relative, "reason": "canonical_changed"}
            )
            continue
        for duplicate in group.duplicates:
            duplicate_path = root / duplicate.relative
            current_digest = _hash_file(root, duplicate)
            if current_digest != group.sha256:
                skipped.append({"path": duplicate.relative, "reason": "file_changed"})
                continue
            try:
                canonical_current = ArtifactFile.from_path(root, canonical_path)
                if canonical_current.signature() != group.canonical.signature():
                    skipped.append(
                        {"path": duplicate.relative, "reason": "canonical_changed"}
                    )
                    continue
                if os.path.samestat(canonical_path.stat(), duplicate_path.stat()):
                    continue
                temporary = duplicate_path.parent / (
                    f".stockagent-dedup.{duplicate_path.name}.{os.getpid()}."
                    f"{uuid.uuid4().hex}.tmp"
                )
                os.link(canonical_path, temporary, follow_symlinks=False)
                current = ArtifactFile.from_path(root, duplicate_path)
                if current.signature() != duplicate.signature():
                    temporary.unlink(missing_ok=True)
                    skipped.append(
                        {"path": duplicate.relative, "reason": "file_changed_before_replace"}
                    )
                    continue
                os.replace(temporary, duplicate_path)
                replaced.append(
                    {
                        "path": duplicate.relative,
                        "canonical": group.canonical.relative,
                        "sha256": group.sha256,
                        "size": group.size,
                        "old_inode": duplicate.inode,
                        "new_inode": group.canonical.inode,
                        "old_mtime_ns": duplicate.mtime_ns,
                        "new_mtime_ns": group.canonical.mtime_ns,
                    }
                )
            except OSError as exc:
                try:
                    temporary.unlink(missing_ok=True)
                except UnboundLocalError:
                    pass
                skipped.append(
                    {
                        "path": duplicate.relative,
                        "reason": f"{type(exc).__name__}:{exc.errno}",
                    }
                )
    return replaced, skipped


def groups_as_json(groups: Iterable[DuplicateGroup]) -> list[dict[str, object]]:
    return [
        {
            "sha256": group.sha256,
            "size": group.size,
            "canonical": group.canonical.relative,
            "duplicates": [item.relative for item in group.duplicates],
            "reclaimable_logical_bytes": group.reclaimable_bytes,
            "reclaimable_allocated_bytes": group.reclaimable_allocated_bytes,
        }
        for group in groups
    ]


__all__ = [
    "DEFAULT_EXCLUDED_SUFFIXES",
    "DEFAULT_EXCLUDED_TOP",
    "DuplicateGroup",
    "apply_duplicate_groups",
    "find_duplicate_groups",
    "groups_as_json",
    "link_immutable_source",
]
