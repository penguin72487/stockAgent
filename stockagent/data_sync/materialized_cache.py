"""Lease-based hot cache for immutable packed dataset releases.

The packed Syncthing tree is the durable cold copy.  Materialized trees are
verified, replaceable caches: ``use`` renews a lease, while periodic ``gc``
automatically renews leases referenced by a running process and removes only
expired, manifest-backed trees that are not pinned or in use.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, ExitStack, nullcontext
import errno
import itertools
import json
import math
import os
import shutil
import stat
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from stockagent.data_sync.desync_snapshots import (
    ResolvedSnapshot,
    SnapshotError,
    _exclusive_lock,
    _fsync_directory,
    _paths_overlap,
    _safe_relative_path,
    _utc_iso_from_ns,
    atomic_write_json,
    scan_tree,
    validate_slug,
)
from stockagent.data_sync.packed_snapshots import (
    _NATIVE_IMMUTABLE_ROOTS,
    _open_inventory,
    _validate_inventory,
    _verify_materialized,
    fetch_packed_snapshot,
    resolve_latest_packed,
    resolve_packed_snapshot_id,
    verify_packed_snapshot,
)


CACHE_LEASE_SCHEMA_VERSION = 1
SUBTREE_CACHE_LEASE_SCHEMA_VERSION = 2
DEFAULT_CACHE_TTL_DAYS = 7.0
_STATE_DIRECTORY = ".cache-state"


def _absolute_link_path(path: Path) -> Path:
    expanded = path.expanduser()
    if not expanded.is_absolute():
        expanded = Path.cwd() / expanded
    return expanded.parent.resolve() / expanded.name


def _state_root(materialized_root: Path) -> Path:
    return materialized_root / _STATE_DIRECTORY


def _lease_path(
    materialized_root: Path, dataset: str, snapshot_id: str
) -> Path:
    return (
        _state_root(materialized_root)
        / "leases"
        / dataset
        / f"{snapshot_id}.json"
    )


def _lock_path(materialized_root: Path, dataset: str) -> Path:
    return _state_root(materialized_root) / "locks" / f"{dataset}.lock"


def _target_path(
    materialized_root: Path, dataset: str, snapshot_id: str
) -> Path:
    return materialized_root / dataset / snapshot_id


def _ready_path(
    materialized_root: Path, dataset: str, snapshot_id: str
) -> Path:
    return materialized_root / dataset / f".{snapshot_id}.READY.json"


def _read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SnapshotError(f"cannot read cache metadata {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise SnapshotError(f"cache metadata must be an object: {path}")
    return value


def _ready_matches(
    materialized_root: Path, resolved: ResolvedSnapshot
) -> bool:
    manifest = resolved.manifest
    dataset = validate_slug(str(manifest["dataset"]), "dataset")
    snapshot_id = validate_slug(str(manifest["snapshot_id"]), "snapshot_id")
    target = _target_path(materialized_root, dataset, snapshot_id)
    if not target.is_dir() or target.is_symlink():
        return False
    try:
        ready = _read_json(_ready_path(materialized_root, dataset, snapshot_id))
    except SnapshotError:
        return False
    return (
        ready.get("snapshot_id") == snapshot_id
        and ready.get("manifest_sha256") == resolved.manifest_sha256
    )


def _equivalent_ready_snapshot(
    sync_root: Path,
    materialized_root: Path,
    resolved: ResolvedSnapshot,
) -> ResolvedSnapshot | None:
    """Find a fully verified local tree with the same immutable inventory."""

    dataset = validate_slug(str(resolved.manifest["dataset"]), "dataset")
    inventory_sha256 = str(
        resolved.manifest["archive"]["inventory"]["sha256"]
    )
    dataset_root = materialized_root / dataset
    for ready_path in sorted(dataset_root.glob(".*.READY.json"), reverse=True):
        try:
            ready = _read_json(ready_path)
            if ready.get("inventory_sha256") != inventory_sha256:
                continue
            candidate = resolve_packed_snapshot_id(
                sync_root,
                dataset,
                str(ready.get("snapshot_id") or ""),
            )
        except (OSError, SnapshotError, ValueError):
            continue
        if _ready_matches(materialized_root, candidate):
            return candidate
    return None


def _preserved_link_path(path: Path) -> Path:
    """Keep the final alias readable while rejecting redirected parents."""
    path = path.expanduser()
    if not path.is_absolute():
        path = Path.cwd() / path
    if ".." in path.parts or any(parent.is_symlink() for parent in path.parents):
        raise SnapshotError("preserved cache link has a redirected parent")
    return path


def _check_preserved_link(link: Path, target: Path) -> None:
    link = _preserved_link_path(link)
    if os.path.lexists(link) and (not link.is_symlink() or os.readlink(link) != str(target)):
        raise SnapshotError(f"refusing to replace an existing cache link: {link}")


def _atomic_symlink(link: Path, target: Path, *, replace_existing: bool = True) -> None:
    if not replace_existing:
        link = _preserved_link_path(link)
        _check_preserved_link(link, target)
        link.parent.mkdir(parents=True, exist_ok=True)
        try:
            link.symlink_to(target)
        except FileExistsError:
            # Another actor may have created a name after preflight. Never use
            # replace/rename in recovery mode, including for a dangling link.
            _check_preserved_link(link, target)
        _fsync_directory(link.parent)
        _check_preserved_link(link, target)
        return
    link = _absolute_link_path(link)
    target = target.resolve()
    link.parent.mkdir(parents=True, exist_ok=True)
    if os.path.lexists(link) and not link.is_symlink():
        raise SnapshotError(f"refusing to replace a non-symlink cache link: {link}")
    temporary = link.parent / f".{link.name}.cache-link.{uuid.uuid4().hex}"
    try:
        temporary.symlink_to(target)
        os.replace(temporary, link)
    finally:
        temporary.unlink(missing_ok=True)


def _link_points_to(link: Path, target: Path) -> bool:
    if not link.is_symlink():
        return False
    try:
        return link.resolve(strict=False) == target.resolve(strict=False)
    except OSError:
        return False


def materialized_link_targets(
    materialized_root: Path, dataset: str, snapshot_id: str, *,
    links: Iterable[Path] = (), subtree_links: Mapping[Path, str] | None = None,
    preserve_existing_links: bool = False,
) -> dict[Path, Path]:
    """Plan aliases to a fixed full release, including original raw subtrees.

    This does not read source payloads or create directories. Recovery uses it
    for an early collision check; ``use`` repeats that check under its lock.
    """
    dataset = validate_slug(dataset, "dataset")
    snapshot_id = validate_slug(snapshot_id, "snapshot_id")
    target = _target_path(materialized_root, dataset, snapshot_id)
    result = {materialized_root / "current" / dataset: target}
    normalize = _preserved_link_path if preserve_existing_links else _absolute_link_path
    for path in links:
        result[normalize(Path(path))] = target
    for path, relative in (subtree_links or {}).items():
        subtree = _safe_relative_path(relative, "cache link subtree")
        if (not isinstance(relative, str) or subtree.as_posix() != relative
                or subtree.as_posix() in {"", "."} or "\\" in relative):
            raise SnapshotError("cache subtree link must name a non-root directory")
        link = normalize(Path(path))
        child = target.joinpath(*subtree.parts)
        if link in result and result[link] != child:
            raise SnapshotError("cache link has conflicting subtree targets")
        result[link] = child
    for link in result:
        if link == target or link in target.parents or target in link.parents:
            raise SnapshotError(f"cache link must be outside its target: {link}")
    return result


def _quarantine_corrupt_materialization(
    materialized_root: Path,
    dataset: str,
    snapshot_id: str,
) -> dict[str, str]:
    """Atomically isolate a corrupt hot cache before reconstructing it."""

    target = _target_path(materialized_root, dataset, snapshot_id)
    ready = _ready_path(materialized_root, dataset, snapshot_id)
    quarantine = (
        _state_root(materialized_root)
        / "quarantine"
        / dataset
        / f"{snapshot_id}.{time.time_ns()}.{uuid.uuid4().hex}"
    )
    quarantine.mkdir(parents=True, exist_ok=False)
    result: dict[str, str] = {"quarantine_root": str(quarantine)}
    if target.exists():
        destination = quarantine / "tree"
        os.replace(target, destination)
        result["tree"] = str(destination)
    if ready.exists():
        destination = quarantine / "READY.json"
        os.replace(ready, destination)
        result["ready"] = str(destination)
    return result


def use_materialized_snapshot(
    sync_root: Path,
    materialized_root: Path,
    dataset: str,
    *,
    snapshot_id: str | None = None,
    ttl_days: float = DEFAULT_CACHE_TTL_DAYS,
    links: Iterable[Path] = (),
    subtree_links: Mapping[Path, str] | None = None,
    preserve_existing_links: bool = False,
    verify_existing: bool = False,
    now_ns: int | None = None,
    write_admission: Callable[[], AbstractContextManager] | None = None,
    d_primary_native_pack_reads: bool = False,
    progress: Callable[[dict[str, Any]], None] | None = None,
    paper_binding: dict | None = None,
) -> dict[str, Any]:
    """Materialize a packed release and renew its local hot-cache lease."""

    if not math.isfinite(ttl_days) or ttl_days <= 0:
        raise SnapshotError("cache ttl_days must be positive")
    if type(preserve_existing_links) is not bool:
        raise SnapshotError("preserve_existing_links must be boolean")
    if write_admission is not None and not callable(write_admission):
        raise SnapshotError('materialized write admission must be a context factory')
    if type(d_primary_native_pack_reads) is not bool:
        raise SnapshotError('native packed cache reads must be an explicit boolean')
    fetch_options = {'d_primary_native_pack_reads': True} if d_primary_native_pack_reads else {}
    if progress is not None:
        if not callable(progress):
            raise SnapshotError('materialized progress must be a callback')
        fetch_options['progress'] = progress
    sync_root = sync_root.resolve()
    materialized_root = materialized_root.resolve()
    if _paths_overlap(sync_root, materialized_root):
        raise SnapshotError("materialized root must be outside the packed sync root")
    dataset = validate_slug(dataset, "dataset")
    current_ns = time.time_ns() if now_ns is None else int(now_ns)
    demand = materialized_root.parent == Path("/srv/stockagent-workspace/restore/packed-releases")
    if demand:
        from stockagent.data_sync.workspace_volume import demand_archive_root
        if demand_archive_root(sync_root) != materialized_root:
            raise SnapshotError("on-demand cache does not match its source authority")
    resolve_options = {"require_objects": False} if demand else {}
    requested_snapshot_id = snapshot_id
    if snapshot_id and sync_root == Path('/srv/stockagent-packed'):
        from scripts.run_drive_migration_spool import return_for_reader
        return_for_reader(sync_root, dataset, snapshot_id)
    resolved = (
        resolve_packed_snapshot_id(sync_root, dataset, snapshot_id, **resolve_options)
        if snapshot_id
        else resolve_latest_packed(sync_root, dataset, now_ns=current_ns, **resolve_options)
    )
    if requested_snapshot_id is None and not _ready_matches(
        materialized_root, resolved
    ):
        equivalent = _equivalent_ready_snapshot(
            sync_root, materialized_root, resolved
        )
        if equivalent is not None:
            resolved = equivalent
    snapshot_id = validate_slug(
        str(resolved.manifest["snapshot_id"]), "snapshot_id"
    )
    target = _target_path(materialized_root, dataset, snapshot_id)
    if paper_binding is not None:
        from stockagent.data_sync import offline_candidate, paper_candidate_stream as paper
        if (paper_binding.get('dataset')!=dataset or paper_binding.get('snapshot_id')!=snapshot_id
                or resolved.manifest.get('metadata',{}).get('storage_contract')!=paper.CONTRACT
                or materialized_root.name!='offline-candidates'):
            raise SnapshotError('paper source cache is not the requested original generation')
        offline_candidate.require_reader(sync_root,dataset,paper_binding,resolved=resolved)
    elif resolved.manifest.get('metadata',{}).get('storage_contract')=='offline_paper_source_parts_v1':
        raise SnapshotError('paper originals require the enrolled offline candidate reader')
    def fetch():
        if paper_binding is not None:
            return paper.materialize(sync_root,materialized_root,resolved,paper_binding,progress=progress)
        return fetch_packed_snapshot(sync_root,materialized_root,resolved,**fetch_options)
    requested_links = materialized_link_targets(
        materialized_root, dataset, snapshot_id, links=links, subtree_links=subtree_links,
        preserve_existing_links=preserve_existing_links,
    )

    with _exclusive_lock(_lock_path(materialized_root, dataset)), ExitStack() as cold_reader:
        if demand:
            from stockagent.data_sync.packed_snapshots import _try_publication_lock
            locks = sync_root/".local-state/locks"
            for name in ("publish-retention-global.lock", f"publish-{dataset}.lock"):
                cold_reader.enter_context(_try_publication_lock(locks/name, shared=True))
            fixed = resolve_packed_snapshot_id(sync_root, dataset, snapshot_id, require_objects=False)
            if fixed.manifest_sha256 != resolved.manifest_sha256:
                raise SnapshotError("fixed archive changed before cache lease handoff")
        if preserve_existing_links:
            for link, linked_target in requested_links.items():
                _check_preserved_link(link, linked_target)
        lease_path = _lease_path(materialized_root, dataset, snapshot_id)
        previous_links: list[str] = []
        previous_subtrees: dict[str, str] = {}
        if lease_path.exists():
            try:
                previous = _read_json(lease_path)
                _validated_lease_identity(materialized_root, previous)
                previous_links = [str(item) for item in previous.get("link_paths", [])]
                previous_subtrees = dict(previous.get("link_subtrees", {}))
            except SnapshotError:
                if preserve_existing_links:
                    raise
        ready_reused = _ready_matches(materialized_root, resolved)
        if ready_reused and paper_binding is not None and (
                _read_json(_ready_path(materialized_root,dataset,snapshot_id)).get('representation')!=paper.CONTRACT):
            raise SnapshotError('cached paper catalog is not an original-tree READY')
        recovered_corruption: dict[str, str] | None = None
        if verify_existing and ready_reused:
            try:
                if paper_binding is not None:paper.check_materialization(sync_root,paper_binding,target)
                else:verify_packed_snapshot(sync_root, resolved, materialized_path=target)
            except SnapshotError:
                with write_admission() if write_admission is not None else nullcontext():
                    recovered_corruption = _quarantine_corrupt_materialization(
                        materialized_root, dataset, snapshot_id
                    )
                    target = fetch()
            verification = "full"
        elif ready_reused:
            verification = "ready-marker"
        else:
            # Admission is inside the original cache lock. An earlier READY
            # hint can race with eviction; only this final check may skip the
            # write budget. Existing callers retain their original admission.
            with write_admission() if write_admission is not None else nullcontext():
                target = fetch()
            verification = "full"

        installed_links: list[str] = []
        for raw_link, linked_target in requested_links.items():
            link = (_preserved_link_path(Path(raw_link)) if preserve_existing_links
                    else _absolute_link_path(Path(raw_link)))
            if linked_target != target and (not linked_target.is_dir() or any(
                    part.is_symlink() for part in (linked_target, *linked_target.parents)
                    if part == target or target in part.parents)):
                raise SnapshotError("cache subtree alias must address a verified regular directory")
            if preserve_existing_links:
                _atomic_symlink(link, linked_target, replace_existing=False)
            else:
                _atomic_symlink(link, linked_target)
            installed_links.append(str(link))

        all_links = sorted(set(previous_links + installed_links))
        all_subtrees = {**{k: v for k, v in previous_subtrees.items() if k not in installed_links}, **{
            str(link): linked_target.relative_to(target).as_posix()
            for link, linked_target in requested_links.items() if linked_target != target}}
        expires_ns = current_ns + int(ttl_days * 86_400 * 1_000_000_000)
        lease = {
            "schema_version": (SUBTREE_CACHE_LEASE_SCHEMA_VERSION if all_subtrees
                               else CACHE_LEASE_SCHEMA_VERSION),
            "state": "hot",
            "dataset": dataset,
            "snapshot_id": snapshot_id,
            "manifest_sha256": resolved.manifest_sha256,
            "inventory_sha256": resolved.manifest["archive"]["inventory"]["sha256"],
            "sync_root": str(sync_root),
            "materialized_root": str(materialized_root),
            "target": str(target),
            "link_paths": all_links,
            "last_used_ns": current_ns,
            "last_used_at": _utc_iso_from_ns(current_ns),
            "expires_ns": expires_ns,
            "expires_at": _utc_iso_from_ns(expires_ns),
            "ttl_days": float(ttl_days),
            "source_files": int(resolved.manifest["source"]["files"]),
            "source_logical_bytes": int(
                resolved.manifest["source"]["logical_bytes"]
            ),
            "cold_stored_bytes": int(
                resolved.manifest["archive"]["stored_bytes"]
            ),
            "verification": verification,
        }
        if all_subtrees:
            lease["link_subtrees"] = all_subtrees
        if paper_binding is not None:
            cat=paper.load_catalog(sync_root,paper_binding)
            lease.update(representation=paper.CONTRACT,source_files=cat['files'],source_logical_bytes=cat['logical_bytes'])
        if recovered_corruption is not None:
            lease["recovered_corrupt_materialization"] = recovered_corruption
        atomic_write_json(lease_path, lease)
        return lease


def _load_leases(materialized_root: Path) -> list[tuple[Path, dict[str, Any]]]:
    leases: list[tuple[Path, dict[str, Any]]] = []
    for path in sorted(
        (_state_root(materialized_root) / "leases").glob("*/*.json")
    ):
        try:
            lease = _read_json(path)
        except SnapshotError:
            continue
        leases.append((path, lease))
    return leases


def _pinned_snapshot_ids(materialized_root: Path) -> set[str]:
    pinned: set[str] = set()
    for path in materialized_root.rglob("*.pin.json"):
        if _STATE_DIRECTORY in path.parts:
            continue
        try:
            value = _read_json(path)
            manifest = value.get("manifest", {})
            if not isinstance(manifest, Mapping) or not isinstance(manifest.get("snapshot_id"), str):
                raise SnapshotError(f"cache pin has unknown protection schema: {path}")
            pinned.add(validate_slug(manifest["snapshot_id"], "pinned snapshot"))
        except SnapshotError:
            # A broken pin is unknown protection, never evidence of no pin.
            raise
    return pinned


def _path_is_under(value: str, target: Path) -> bool:
    cleaned = value.removesuffix(" (deleted)")
    target_text = str(target)
    return cleaned == target_text or cleaned.startswith(target_text + os.sep)


def _reference_read_error(path: Path, error: OSError) -> None:
    """Allow exited processes/closed FDs, never turn lost visibility into no use."""

    if error.errno in (errno.ENOENT, errno.ESRCH):
        return
    raise SnapshotError(f"incomplete process-reference scan at {path}: {error}") from error


def _process_directories() -> list[Path]:
    # Path.glob can suppress directory-read errors. A missing/unmounted /proc
    # is also incomplete, unlike an individual process that exited mid-scan.
    try:
        return sorted(path for path in Path("/proc").iterdir() if path.name.isdecimal())
    except OSError as error:
        raise SnapshotError(f"incomplete process-reference scan at /proc: {error}") from error


def process_references(target: Path, *, limit: int = 20) -> list[str]:
    """Return bounded evidence that a running process still uses ``target``."""

    return process_references_many((target,), limit=limit)


def _reference_path_frontier(targets):
    """Minimal textual prefixes for negative checks; retain original evidence.

    A descendant match implies its selected ancestor match. The final positive
    maps loop still uses every original target in its original order. Keep the
    exact existing separator and deleted-name semantics, including root paths.
    """
    roots = []
    for name in sorted(str(target) for target in targets):
        if not roots or not name.startswith(roots[-1] + os.sep):
            roots.append(name)
    return set(roots)


def _reference_path_matches(value: str, frontier: set[str]) -> bool:
    """Test exact names and each component ancestor without scanning every target."""
    cleaned = value.removesuffix(" (deleted)")
    if cleaned in frontier:
        return True
    position = cleaned.find(os.sep, 1)
    while position != -1:
        if cleaned[:position] in frontier:
            return True
        position = cleaned.find(os.sep, position + 1)
    return False


def _maps_could_reference(maps: str, lines: list[str], common: str | None) -> bool:
    """Conservative negative filter; all positives still use original targets."""
    if common is None:
        return False
    prefix = " " + common.rstrip(os.sep) + os.sep
    return prefix in maps or any(line.endswith(" " + common) for line in lines)


def _mapped_target_names(lines, targets, common):
    """Match possible map paths once, preserving exact positive evidence."""
    marker = " " + common.rstrip(os.sep)
    found = set()
    for line in lines:
        offset = line.find(marker)
        while offset != -1:
            start = offset + 1
            tail = line[start:]
            if tail in targets:
                found.add(tail)
            separator = line.find(os.sep, start + len(common))
            while separator != -1:
                ancestor = line[start:separator]
                if ancestor in targets:
                    found.add(ancestor)
                separator = line.find(os.sep, separator + 1)
            offset = line.find(marker, offset + 1)
    return sorted(found, key=targets.__getitem__)


def _mapped_inode_keys(lines):
    for line in lines:
        columns = line.split(maxsplit=5)
        try:
            major, minor = (int(part, 16) for part in columns[3].split(':'))
            yield os.makedev(major, minor), int(columns[4])
        except (IndexError, ValueError):
            continue


def process_references_many(targets: Iterable[Path], *, limit: int = 20,
                            inode_keys: set[tuple[int, int]] | frozenset[tuple[int,int]] | None = None,
                            inode_matches=None,
                            include_current_process: bool = False,
                            immutable_regular_paths: bool = False) -> list[str]:
    """Return bounded positive references; unreadable live scope raises, not [].

    This is a fresh observation, not a lease or an exhaustive per-key pin list.
    Callers still need writer locks and their final retirement/recovery gates.
    """

    if type(limit) is not int or limit <= 0:
        raise ValueError("process-reference limit must be a positive integer")
    if type(immutable_regular_paths) is not bool:
        raise ValueError('immutable regular path mode must be an explicit boolean')
    if inode_matches is not None and (not callable(inode_matches) or inode_keys is not None
                                      or immutable_regular_paths):
        raise ValueError('inode predicate requires an exclusive reference lookup')
    # A generation-bound caller may provide millions of immutable inode
    # keys. Membership-only checks can share that frozenset; adding regular
    # path keys still gets its own mutable copy below.
    if not isinstance(inode_keys,frozenset) or immutable_regular_paths:
        inode_keys = set(inode_keys or ())
    if immutable_regular_paths:
        # Large packed-object plans commonly contain thousands of files in a
        # few hundred shared directories. Resolve each parent once, while
        # checking every leaf without following symlinks. Callers still own
        # the publication lock and must recheck generations before unlink.
        targets = tuple(sorted({Path(target) for target in targets}))
        if any(not path.is_absolute() or '..' in path.parts for path in targets):
            raise SnapshotError('packed process-reference path must be absolute')
        parents = {path.parent for path in targets}
        for parent in parents:
            if parent.resolve(strict=True) != parent:
                raise SnapshotError('packed process-reference parent is redirected')
        def identity(path):
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                raise SnapshotError('packed process-reference leaf is not a regular file')
            return info.st_dev, info.st_ino
        pending = iter(targets)
        with ThreadPoolExecutor(max_workers=16, thread_name_prefix='process-ref-metadata') as pool:
            while batch := tuple(itertools.islice(pending, 128)):
                inode_keys.update(pool.map(identity, batch))
    else:
        targets = tuple(sorted({target.resolve() for target in targets}))
    if inode_matches is None and inode_keys:
        inode_matches = inode_keys.__contains__
    if not targets and inode_matches is None:
        return []
    frontier = _reference_path_frontier(targets)
    common = os.path.commonpath(tuple(frontier)) if frontier else None
    only = next(iter(frontier)) if len(frontier) == 1 and common != os.sep else None
    prefix = only + os.sep if only else None
    def matches_path(value):
        if only:
            name = value.removesuffix(" (deleted)")
            return name == only or name.startswith(prefix)
        return _reference_path_matches(value, frontier)

    references: list[str] = []
    # For a few exact inodes, Linux maps must contain their decimal inode
    # text to match, including deleted names and mappings through other links.
    # A textual hit is only a candidate: the normal device/inode parser still
    # decides it. An arbitrary inode predicate still scans every mapping.
    short_inodes = (tuple(str(inode) for _, inode in inode_keys)
                    if type(inode_keys) in (set, frozenset) and 0 < len(inode_keys) <= 8 else ())
    path_marker = " " + common.rstrip(os.sep) if common else None
    target_names = tuple(map(str, targets))
    indexed_targets = ({name: index for index, name in enumerate(target_names)}
                       if len(target_names) >= 16 and all(name.splitlines() == [name] for name in target_names)
                       else None)
    own_pid = os.getpid()
    for process in _process_directories():
        try:
            pid = int(process.name)
        except ValueError:
            continue
        if pid == own_pid and not include_current_process:
            continue
        for name in ("cwd", "root", "exe"):
            try:
                value = os.readlink(process / name)
            except OSError as error:
                _reference_read_error(process / name, error)
                continue
            matches = matches_path(value)
            if inode_matches is not None and not matches:
                try:
                    info = (process / name).stat()
                    matches = inode_matches((info.st_dev, info.st_ino))
                except OSError as error:
                    _reference_read_error(process / name, error)
            if matches:
                references.append(f"pid={pid}:{name}:{value}")
                if len(references) >= limit:
                    return references
        try:
            descriptors = list((process / "fd").iterdir())
        except OSError as error:
            _reference_read_error(process / "fd", error)
            descriptors = []
        for descriptor in descriptors:
            try:
                value = os.readlink(descriptor)
            except OSError as error:
                _reference_read_error(descriptor, error)
                continue
            matches = matches_path(value)
            if inode_matches is not None and not matches:
                try:
                    info = descriptor.stat()
                    matches = inode_matches((info.st_dev, info.st_ino))
                except OSError as error:
                    _reference_read_error(descriptor, error)
            if matches:
                references.append(f"pid={pid}:fd={descriptor.name}:{value}")
                if len(references) >= limit:
                    return references
        try:
            maps = (process / "maps").read_text(
                encoding="utf-8", errors="replace"
            )
        except OSError as error:
            _reference_read_error(process / "maps", error)
            maps = ""
        possible_inode = inode_matches is not None and (not short_inodes or any(s in maps for s in short_inodes))
        if not possible_inode and (path_marker is None or path_marker not in maps):
            continue
        map_lines = maps.splitlines()
        if possible_inode:
            for key in _mapped_inode_keys(map_lines):
                if inode_matches(key):
                    references.append(f"pid={pid}:maps-inode:{key[0]}:{key[1]}")
                    if len(references) >= limit:
                        return references
        if not _maps_could_reference(maps, map_lines, common):
            continue
        if indexed_targets is not None:
            names = _mapped_target_names(map_lines, indexed_targets, common)
        else:
            names = (name for name in target_names
                     if f" {name}/" in maps or any(line.endswith(f" {name}") for line in map_lines))
        for name in names:
            references.append(f"pid={pid}:maps:{name}")
            if len(references) >= limit:
                return references
    return references


def prune_partial_materialization(
    sync_root: Path,
    materialized_root: Path,
    dataset: str,
    snapshot_id: str,
    partial_name: str,
    *,
    receipt_dir: Path,
    apply: bool = False,
    min_age_days: float = 7.0,
    manual_immediate: bool = False,
    d_primary_native_reads: bool = False,
) -> dict[str, Any]:
    """Prune one explicitly selected staging tree through the batch owner."""
    return prune_partial_materializations(
        sync_root, materialized_root, dataset, snapshot_id, [partial_name],
        receipt_dir=receipt_dir, apply=apply, min_age_days=min_age_days,
        manual_immediate=manual_immediate, d_primary_native_reads=d_primary_native_reads,
    )["results"][0]


def prune_partial_materializations(
    sync_root: Path,
    materialized_root: Path,
    dataset: str,
    snapshot_id: str,
    partial_names: Iterable[str],
    *,
    receipt_dir: Path,
    apply: bool = False,
    min_age_days: float = 7.0,
    manual_immediate: bool = False,
    d_primary_native_reads: bool = False,
    progress: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Prune explicit abandoned copies of ONE fixed release with one cold proof.

    Unlike lease GC this never discovers targets automatically. Unknown,
    changed, young and mismatched files stay. The original cache/fetch locks
    exclude restorers and the shared publication owner protects the fixed cold
    release throughout verification and unlink. Multiple interrupted attempts
    do not require repeatedly decoding the same immutable archive. No caller
    can supply a previous proof or delete sources, pins or complete readers.
    """
    import fcntl
    import stat
    from contextlib import ExitStack

    from stockagent.data_sync.desync_snapshots import sha256_file
    from stockagent.data_sync.packed_snapshots import (
        _existing_packed_publication_owner, _load_inventory,
    )

    if any(type(value) is not bool for value in (apply, manual_immediate, d_primary_native_reads)):
        raise SnapshotError("manual partial cleanup and native D reads require explicit booleans")
    if progress is not None and not callable(progress):
        raise SnapshotError("partial cleanup progress must be a callback")
    callback = progress
    last_report = 0.0
    last_stage = None
    def report(event):
        nonlocal last_report, last_stage
        now = time.monotonic()
        total = event.get("total_items")
        completed = event.get("completed_items")
        final = (isinstance(total, (int, float)) and total > 0
                 and isinstance(completed, (int, float)) and completed >= total)
        if event.get("stage") != last_stage or now-last_report >= 1 or final:
            callback(event)
            last_report, last_stage = now, event.get("stage")
    progress = report if callback is not None else None
    dataset = validate_slug(dataset, "dataset")
    snapshot_id = validate_slug(snapshot_id, "snapshot_id")
    prefix = f".{snapshot_id}.partial."
    if isinstance(partial_names, (str, bytes)):
        raise SnapshotError("partial cleanup requires explicit unique staging names")
    names = list(partial_names)
    if (not names or any(not isinstance(name, str) for name in names)
            or len(set(names)) != len(names)):
        raise SnapshotError("partial cleanup requires explicit unique staging names")
    for name in names:
        suffix = name.removeprefix(prefix) if isinstance(name, str) else ""
        if (not isinstance(name, str) or not name.startswith(prefix)
                or len(suffix) != 32 or any(c not in "0123456789abcdef" for c in suffix)):
            raise SnapshotError("not a canonical fetch staging name")
    if not math.isfinite(min_age_days) or min_age_days < 7:
        raise SnapshotError("partial cleanup requires at least seven days")
    sync_root = sync_root.absolute()
    materialized_root = materialized_root.absolute()
    targets = [materialized_root / dataset / name for name in names]
    if (_paths_overlap(sync_root.resolve(), materialized_root.resolve())
            or materialized_root.resolve() != materialized_root
            or any(target.resolve() != target or not target.is_dir() for target in targets)):
        raise SnapshotError("unsafe or redirected fetch staging target")
    if snapshot_id in _pinned_snapshot_ids(materialized_root):
        raise SnapshotError("staging release is pinned")
    for target in targets:
        if process_references(target):
            raise SnapshotError("staging tree is currently in use")
    effective_age_days = 0.0 if manual_immediate else min_age_days
    cutoff = time.time_ns() - int(effective_age_days * 86400 * 1e9)
    with ExitStack() as stack:
        lock_paths = (
            _lock_path(materialized_root, dataset),
            materialized_root / ".locks" / f"fetch-{dataset}-{snapshot_id}.lock",
        )
        for lock_path in lock_paths:
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            handle = stack.enter_context(lock_path.open("a+b"))
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        stack.enter_context(_existing_packed_publication_owner(sync_root, shared=True))
        resolved = resolve_packed_snapshot_id(sync_root, dataset, snapshot_id)
        entries = _load_inventory(sync_root, resolved.manifest)
        by_path = {row["path"]: row for row in entries}

        def signature(info):
            return (
                info.st_dev,
                info.st_ino,
                info.st_size,
                info.st_mtime_ns,
                info.st_ctime_ns,
                info.st_nlink,
                info.st_mode,
            )

        plans = []
        for target in targets:
            if target.resolve() != target or not target.is_dir() or process_references(target):
                raise SnapshotError("staging tree changed or became referenced")
            root_info = target.lstat()
            selected, kept = [], []
            for directory, dirs, files in os.walk(target, followlinks=False):
                dirs[:] = sorted(
                    name for name in dirs if not (Path(directory) / name).is_symlink()
                )
                for name in sorted(files):
                    path = Path(directory) / name
                    relative = path.relative_to(target).as_posix()
                    info = path.lstat()
                    row = by_path.get(relative)
                    reason = None
                    if not stat.S_ISREG(info.st_mode) or not row or row["kind"] != "file":
                        reason = "unknown-or-non-regular-preserve"
                    elif info.st_nlink != 1:
                        reason = "shared-inode-preserve"
                    elif info.st_mtime_ns > cutoff:
                        reason = "younger-than-seven-days"
                    elif info.st_size != int(row["size"]):
                        reason = "size-mismatch-preserve"
                    elif sha256_file(path) != row["sha256"]:
                        reason = "hash-mismatch-preserve"
                    elif signature(path.lstat()) != signature(info):
                        reason = "changed-during-audit"
                    if reason:
                        kept.append({"path": relative, "reason": reason})
                    else:
                        selected.append({"path": relative, "sha256": row["sha256"],
                            "size": info.st_size, "allocated_bytes": info.st_blocks * 512,
                            "signature": signature(info)})
            plans.append((target, (root_info.st_dev, root_info.st_ino), selected, kept))
            if progress is not None:
                progress({"stage": "partial-copy-audit", "completed_items": len(plans),
                          "total_items": len(targets)})
        # Mandatory even for the dry run: payload availability/manifest presence
        # alone isn't recoverability. This verifies SHA-256 and ZIP decoding.
        reconstruction = ({"reconstruct_all": True} if len(targets) > 1 else
                          {"reconstruct_paths": [item["path"] for item in plans[0][2]]})
        cold_proof = verify_packed_snapshot(
            sync_root, resolved, **reconstruction,
            d_primary_native_blob_reads=d_primary_native_reads,
            d_primary_native_pack_reads=d_primary_native_reads,
            **({"progress": progress} if progress is not None else {}),
        )
        decoded_files = cold_proof["independently_reconstructed_files"]
        receipt_dir.mkdir(parents=True, exist_ok=True)
        results = []
        retirement_files = sum(len(selected) for _, _, selected, _ in plans)
        retirement_bytes = sum(item["size"] for _, _, selected, _ in plans for item in selected)
        checked_files = checked_bytes = 0
        for target, root_key, selected, kept in plans:
            observed = time.time_ns()
            audit_path = receipt_dir / f"partial-audit-{observed}.json"
            result = {
                "schema_version": 1,
                "target": str(target),
                "dataset": dataset,
                "snapshot_id": snapshot_id,
                "apply": apply,
                "manual_immediate": manual_immediate,
                "configured_min_age_days": min_age_days,
                "effective_min_age_days": effective_age_days,
                "checked_at": _utc_iso_from_ns(observed),
                "manifest_sha256": resolved.manifest_sha256,
                "cold_proof": cold_proof,
                "independently_decoded_files": decoded_files,
                "selected": selected,
                "kept": kept,
                "would_free_allocated_bytes": sum(row["allocated_bytes"] for row in selected),
                "deleted_files": 0,
                "deleted_allocated_bytes": 0,
                "cold_files_removed": 0,
                "source_files_removed": 0,
            }
            atomic_write_json(audit_path, {**result, "apply": False})
            if apply:
                current = target.lstat()
                if (target.resolve() != target or (current.st_dev, current.st_ino) != root_key
                        or process_references(target)
                        or snapshot_id in _pinned_snapshot_ids(materialized_root)):
                    raise SnapshotError("staging tree became redirected, referenced or pinned")
                if sha256_file(resolved.manifest_path) != resolved.manifest_sha256:
                    raise SnapshotError("cold manifest changed")
                if progress is not None:
                    progress({"stage": "partial-copy-file-retirement",
                              "completed_items": checked_files, "total_items": retirement_files,
                              "completed_bytes": checked_bytes, "total_bytes": retirement_bytes})
                for item in selected:
                    path = target / item["path"]
                    if (path.resolve() != path or signature(path.lstat()) != tuple(item["signature"])
                            or sha256_file(path) != item["sha256"]):
                        result["kept"].append({"path": item["path"], "reason": "changed-before-unlink"})
                    else:
                        path.unlink()  # Exact audited names only; never recursive deletion.
                        result["deleted_files"] += 1
                        result["deleted_allocated_bytes"] += item["allocated_bytes"]
                    checked_files += 1
                    checked_bytes += item["size"]
                    if progress is not None:
                        progress({"stage": "partial-copy-file-retirement",
                                  "completed_items": checked_files, "total_items": retirement_files,
                                  "completed_bytes": checked_bytes, "total_bytes": retirement_bytes})
                for directory, dirs, files in os.walk(target, topdown=False, followlinks=False):
                    directory_path = Path(directory)
                    relative = directory_path.relative_to(target).as_posix()
                    if directory_path != target and by_path.get(relative, {}).get("kind") != "directory":
                        continue  # Preserve even empty unknown evidence directories.
                    try:
                        directory_path.rmdir()
                    except OSError:
                        pass  # Nonempty/unknown evidence remains.
            result["audit_receipt"] = str(audit_path)
            result_path = receipt_dir / f"partial-{'apply' if apply else 'result'}-{observed}.json"
            result["receipt"] = str(result_path)
            atomic_write_json(result_path, result)
            results.append(result)
            if progress is not None:
                progress({"stage": "partial-copy-retirement", "completed_items": len(results),
                          "total_items": len(targets)})
        batch = {"schema_version": 1, "dataset": dataset, "snapshot_id": snapshot_id,
                 "manifest_sha256": resolved.manifest_sha256, "apply": apply,
                 "cold_verification_passes": 1, "results": results,
                 "deleted_files": sum(row["deleted_files"] for row in results),
                 "deleted_allocated_bytes": sum(row["deleted_allocated_bytes"] for row in results)}
        batch_path = receipt_dir / f"partial-batch-{time.time_ns()}.json"
        batch["receipt"] = str(batch_path)
        atomic_write_json(batch_path, batch)
        return batch


def _validated_lease_identity(
    materialized_root: Path, lease: Mapping[str, Any]
) -> tuple[str, str, Path, Path]:
    schema = lease.get("schema_version")
    if type(schema) is not int or schema not in {CACHE_LEASE_SCHEMA_VERSION, SUBTREE_CACHE_LEASE_SCHEMA_VERSION}:
        raise SnapshotError("unsupported materialized cache lease schema")
    dataset = validate_slug(str(lease.get("dataset", "")), "lease dataset")
    snapshot_id = validate_slug(
        str(lease.get("snapshot_id", "")), "lease snapshot_id"
    )
    expected = _target_path(materialized_root, dataset, snapshot_id)
    recorded = Path(str(lease.get("target", ""))).resolve(strict=False)
    if recorded != expected:
        raise SnapshotError(
            f"cache lease target escapes its dataset root: {recorded}"
        )
    subtrees = lease.get("link_subtrees", {})
    if (not isinstance(subtrees, dict) or (schema == CACHE_LEASE_SCHEMA_VERSION and subtrees)
            or (schema == SUBTREE_CACHE_LEASE_SCHEMA_VERSION and not subtrees)):
        raise SnapshotError("invalid materialized cache subtree lease")
    for link, subtree in subtrees.items():
        relative = _safe_relative_path(subtree, "lease link subtree")
        if (not isinstance(subtree, str) or relative.as_posix() != subtree
                or relative.as_posix() in {"", "."} or "\\" in subtree or not isinstance(link, str)
                or link not in lease.get("link_paths", []) or not Path(link).is_absolute()
                or ".." in Path(link).parts or Path(link) == expected
                or Path(link) in expected.parents or expected in Path(link).parents):
            raise SnapshotError("invalid registered cache subtree link")
    ready_path = _ready_path(materialized_root, dataset, snapshot_id)
    return dataset, snapshot_id, expected, ready_path


def _unlink_registered_links(lease: Mapping[str, Any], target: Path) -> list[str]:
    removed: list[str] = []
    for value in lease.get("link_paths", []):
        link = _absolute_link_path(Path(str(value)))
        linked_target = target / lease.get("link_subtrees", {}).get(str(value), "")
        if _link_points_to(link, linked_target):
            link.unlink()
            removed.append(str(link))
    return removed


def _auto_renew_active_lease(
    lease_path: Path,
    lease: dict[str, Any],
    *,
    now_ns: int,
    dry_run: bool,
    references: list[str],
) -> dict[str, Any]:
    """Extend a managed hot lease after observing a live process reference."""

    try:
        ttl_days = float(lease.get("ttl_days", DEFAULT_CACHE_TTL_DAYS))
    except (TypeError, ValueError):
        ttl_days = 0.0
    if not math.isfinite(ttl_days) or ttl_days <= 0:
        return {
            "action": "keep",
            "reason": "in-use-invalid-lease-ttl",
            "process_references": references,
        }

    previous_expires_ns = int(lease.get("expires_ns", 0))
    renewed_expires_ns = max(
        previous_expires_ns,
        now_ns + int(ttl_days * 86_400 * 1_000_000_000),
    )
    result: dict[str, Any] = {
        "action": "would-renew" if dry_run else "renewed",
        "reason": "in-use-auto-renewed",
        "process_references": references,
        "previous_expires_at": lease.get("expires_at"),
        "expires_at": _utc_iso_from_ns(renewed_expires_ns),
    }
    if dry_run:
        return result

    lease.update(
        {
            "state": "hot",
            "last_used_ns": now_ns,
            "last_used_at": _utc_iso_from_ns(now_ns),
            "expires_ns": renewed_expires_ns,
            "expires_at": _utc_iso_from_ns(renewed_expires_ns),
            "auto_renewed_ns": now_ns,
            "auto_renewed_at": _utc_iso_from_ns(now_ns),
            "auto_renewal_count": int(lease.get("auto_renewal_count", 0)) + 1,
            "auto_renewal_evidence": references,
        }
    )
    atomic_write_json(lease_path, lease)
    return result


def _evict_one(
    sync_root: Path,
    materialized_root: Path,
    lease_path: Path,
    lease: dict[str, Any],
    *,
    now_ns: int,
    force: bool,
    dry_run: bool,
    pinned: set[str],
    external_cold_proof: Mapping[str, Any] | None,
    max_ttl_days: float | None,
    build_migration_waiver: str | None = None,
    build_progress: Callable[[dict], None] | None = None,
) -> dict[str, Any]:
    dataset, snapshot_id, target, ready_path = _validated_lease_identity(
        materialized_root, lease
    )
    result: dict[str, Any] = {
        "dataset": dataset,
        "snapshot_id": snapshot_id,
        "target": str(target),
        "action": "keep",
        "reason": "lease-active",
        "expires_at": lease.get("expires_at"),
    }
    if snapshot_id in pinned:
        result["reason"] = "pinned"
        return result

    # A full replica proves recoverability from local objects. An index-only
    # edge may instead provide a live, validated durable-peer proof assembled by
    # its Syncthing-aware controller. Metadata and READY identity checks remain
    # mandatory in both modes.
    try:
        resolved = resolve_packed_snapshot_id(
            sync_root,
            dataset,
            snapshot_id,
            require_objects=external_cold_proof is None,
        )
    except (OSError, SnapshotError) as exc:
        result["reason"] = f"cold-release-incomplete: {exc}"
        return result
    if resolved.manifest_sha256 != lease.get("manifest_sha256"):
        result["reason"] = "manifest-hash-mismatch"
        return result
    if build_migration_waiver:
        from stockagent.data_sync import build_restore_pressure as build
        if (lease.get('sync_root') != str(sync_root)
                or resolved.manifest.get('metadata',{}).get('storage_contract') == 'offline_paper_source_parts_v1'):
            result["reason"] = "outside-build-cache-contract"
            return result
        if not dry_run:
            resumed = build.resume(sync_root, materialized_root, resolved, lease_path, lease, build_migration_waiver)
            if resumed is not None:
                return resumed
    if external_cold_proof is not None:
        result["cold_proof"] = dict(external_cold_proof)

    if max_ttl_days is not None:
        try:
            lease_ttl_days = float(lease.get("ttl_days", DEFAULT_CACHE_TTL_DAYS))
        except (TypeError, ValueError):
            lease_ttl_days = 0.0
        if math.isfinite(lease_ttl_days) and lease_ttl_days > max_ttl_days:
            last_used_ns = int(lease.get("last_used_ns", 0))
            capped_expires_ns = last_used_ns + int(
                max_ttl_days * 86_400 * 1_000_000_000
            )
            lease["ttl_days"] = max_ttl_days
            lease["expires_ns"] = min(
                int(lease.get("expires_ns", capped_expires_ns)),
                capped_expires_ns,
            )
            lease["expires_at"] = _utc_iso_from_ns(int(lease["expires_ns"]))
            lease["ttl_clamped_from_days"] = lease_ttl_days
            result.update(
                {
                    "expires_at": lease["expires_at"],
                    "ttl_clamped_from_days": lease_ttl_days,
                    "ttl_days": max_ttl_days,
                }
            )
            if not dry_run:
                atomic_write_json(lease_path, lease)

    if not target.exists():
        if build_migration_waiver:
            result["reason"] = "build-source-already-absent"
            return result
        result["action"] = "would-mark-cold" if dry_run else "marked-cold"
        result["reason"] = "already-absent"
        if not dry_run:
            removed_links = _unlink_registered_links(lease, target)
            lease.update(
                {
                    "state": "cold-only",
                    "evicted_ns": now_ns,
                    "evicted_at": _utc_iso_from_ns(now_ns),
                    "eviction_reason": "already-absent",
                    "removed_links": removed_links,
                }
            )
            atomic_write_json(lease_path, lease)
        return result
    if not target.is_dir() or target.is_symlink():
        result["reason"] = "target-is-not-a-real-directory"
        return result
    try:
        ready = _read_json(ready_path)
    except SnapshotError as exc:
        result["reason"] = f"missing-ready-proof: {exc}"
        return result
    if (
        ready.get("snapshot_id") != snapshot_id
        or ready.get("manifest_sha256") != resolved.manifest_sha256
    ):
        result["reason"] = "ready-proof-mismatch"
        return result
    references = process_references(target)
    if references:
        if not force:
            result.update(
                _auto_renew_active_lease(
                    lease_path,
                    lease,
                    now_ns=now_ns,
                    dry_run=dry_run,
                    references=references,
                )
            )
        else:
            result["reason"] = "in-use"
            result["process_references"] = references
        return result
    if not force and int(lease.get("expires_ns", 0)) > now_ns:
        return result
    try:
        before_recovery = scan_tree(target)["stability_fingerprint_sha256"]
        if resolved.manifest.get('metadata',{}).get('storage_contract')=='offline_paper_source_parts_v1':
            from stockagent.data_sync import paper_candidate_stream as paper
            from stockagent.data_sync.offline_replay_policy import APPROVED_PAPER_REPAIR_CANDIDATES
            if (external_cold_proof is not None or dataset not in APPROVED_PAPER_REPAIR_CANDIDATES
                    or lease.get('representation')!=paper.CONTRACT):
                raise SnapshotError('paper originals require local D reconstruction before eviction')
            binding={'dataset':dataset,'snapshot_id':snapshot_id,'manifest_sha256':resolved.manifest_sha256}
            paper.restore_pin(sync_root,dataset,snapshot_id,resolved.manifest_sha256)
            fence=paper.dependencies(sync_root,binding)
            paper.decode(sync_root,binding,guard=lambda:None,progress=lambda _:None)
            paper.check_materialization(sync_root,binding,target)
            paper.check_fence(fence)
        elif external_cold_proof is None:
            from stockagent.data_sync.windows_cold_io import POWERSHELL

            # The scheduled owner has no interactive WSL environment. Both
            # enrolled D roots use the same guarded native byte adapter.
            native = sync_root in _NATIVE_IMMUTABLE_ROOTS and Path(POWERSHELL).is_file()
            if build_migration_waiver:
                checked = build.verify(sync_root, materialized_root, resolved, target, before_recovery,
                                       build_migration_waiver, native=native, progress=build_progress)
                result.update(full_D_decode=False, verified_object_bytes=checked['verified_object_bytes'])
            else:
                verify_packed_snapshot(sync_root, resolved, reconstruct_all=True, materialized_path=target,
                                       d_primary_native_blob_reads=native, d_primary_native_pack_reads=native,
                                       adaptive_inventory_memory=native, progress=build_progress)
        else:
            # Index-only edges retain their controller's durable-peer proof;
            # they must ALSO prove that no unique hot edits would be removed.
            with _open_inventory(sync_root, resolved.manifest) as entries:
                _validate_inventory(resolved.manifest, entries)
                _verify_materialized(target, resolved.manifest, entries)
    except (OSError, SnapshotError) as exc:
        result["reason"] = f"cold-recovery-failed: {exc}"
        return result
    # Cold I/O can take minutes. Recheck protection at the actual retirement
    # boundary, not just before the independent reconstruction started.
    if snapshot_id in _pinned_snapshot_ids(materialized_root):
        result["reason"] = "pinned"
        return result
    references = process_references(target)
    if references:
        result.update(reason="in-use", process_references=references)
        return result
    try:
        if scan_tree(target)["stability_fingerprint_sha256"] != before_recovery:
            result["reason"] = "hot-tree-changed-during-recovery"
            return result
    except (OSError, SnapshotError) as exc:
        result["reason"] = f"hot-stability-incomplete: {exc}"
        return result
    result["action"] = "would-evict" if dry_run else "evicted"
    result["reason"] = "forced" if force else "lease-expired"
    if dry_run:
        return result
    if build_migration_waiver:
        return build.retire(sync_root, materialized_root, resolved, lease_path, lease, checked, build_migration_waiver)

    removed_links = _unlink_registered_links(lease, target)
    shutil.rmtree(target)
    ready_path.unlink(missing_ok=True)
    lease.update(
        {
            "state": "cold-only",
            "evicted_ns": now_ns,
            "evicted_at": _utc_iso_from_ns(now_ns),
            "eviction_reason": result["reason"],
            "removed_links": removed_links,
        }
    )
    atomic_write_json(lease_path, lease)
    result["removed_links"] = removed_links
    return result


def evict_materialized_snapshots(
    sync_root: Path,
    materialized_root: Path,
    *,
    dataset: str | None = None,
    snapshot_id: str | None = None,
    force: bool = False,
    dry_run: bool = False,
    now_ns: int | None = None,
    external_cold_proof: Mapping[str, Any] | None = None,
    max_ttl_days: float | None = None,
    build_migration_waiver: str | None = None,
    build_progress: Callable[[dict], None] | None = None,
) -> dict[str, Any]:
    """Evict expired leases, or one explicitly selected lease with ``force``.

    ``external_cold_proof`` is reserved for a controller that has just verified
    a complete durable replica. Direct callers normally leave it unset so local
    packed object presence remains a fail-closed deletion prerequisite.
    """

    if build_migration_waiver is not None:
        from stockagent.data_sync import build_restore_pressure as build
        if not dataset or not snapshot_id or force or external_cold_proof is not None or max_ttl_days is not None:
            raise SnapshotError('build pressure requires one expired local lease and its original expiry')
        build.check_scope(sync_root, materialized_root, build_migration_waiver)
    sync_root = sync_root.resolve()
    materialized_root = materialized_root.resolve()
    if _paths_overlap(sync_root, materialized_root):
        raise SnapshotError("materialized root must be outside the packed sync root")
    if dataset is not None:
        dataset = validate_slug(dataset, "dataset")
    if snapshot_id is not None:
        snapshot_id = validate_slug(snapshot_id, "snapshot_id")
    if snapshot_id is not None and dataset is None:
        raise SnapshotError("snapshot_id requires dataset")
    if max_ttl_days is not None and (
        not math.isfinite(max_ttl_days) or max_ttl_days <= 0
    ):
        raise SnapshotError("max_ttl_days must be positive")
    if external_cold_proof is not None:
        required_proof = {
            "kind": "syncthing-durable-peer",
            "validated": True,
            "remote_state": "valid",
            "completion": 100,
        }
        if any(
            external_cold_proof.get(key) != value
            for key, value in required_proof.items()
        ):
            raise SnapshotError("external cold proof is not a validated durable peer")
        if not str(external_cold_proof.get("peer_name", "")).strip():
            raise SnapshotError("external cold proof has no peer name")
    current_ns = time.time_ns() if now_ns is None else int(now_ns)
    pinned = _pinned_snapshot_ids(materialized_root)
    candidates = [
        (path, lease)
        for path, lease in _load_leases(materialized_root)
        if (dataset is None or lease.get("dataset") == dataset)
        and (snapshot_id is None or lease.get("snapshot_id") == snapshot_id)
        and (lease.get("state") != "cold-only" or build_migration_waiver and build.is_retiring(materialized_root, lease))
    ]
    if force and dataset is not None and not candidates:
        raise SnapshotError(f"no hot cache lease found for dataset {dataset}")
    results: list[dict[str, Any]] = []
    for lease_path, lease in candidates:
        lease_dataset = validate_slug(str(lease.get("dataset", "")), "dataset")
        lock_path = _lock_path(materialized_root, lease_dataset)
        lease_window = _exclusive_lock(lock_path)
        if build_migration_waiver:
            from stockagent.data_sync.packed_snapshots import _source_publication_boundary
            wait = None
            if not dry_run and build_progress and build.has_checked_handoff(materialized_root, lease, build_migration_waiver):
                def wait():
                    build_progress({'stage':'waiting_catalog_retirement_turn'})
            # Acquisition retries release both locks. A proved build gets a short
            # turn instead of rescanning its tree on every contested lock attempt.
            lease_window = _source_publication_boundary(
                sync_root/'.local-state/locks/publish-retention-global.lock',lock_path,
                nonblocking=True,waiting=wait,wait_seconds=45)
        with lease_window:
            def check_lease(*, plan):
                return _evict_one(sync_root, materialized_root, lease_path, _read_json(lease_path),
                    now_ns=current_ns, force=force, dry_run=plan, pinned=pinned,
                    external_cold_proof=external_cold_proof, max_ttl_days=max_ttl_days,
                    build_migration_waiver=build_migration_waiver, build_progress=build_progress)
            if build_migration_waiver and not dry_run and not build.is_retiring(materialized_root, _read_json(lease_path)):
                # Keep the same D and dataset turns between the real dry run and
                # the atomic switch. The second pass rechecks the lease and files.
                decision = check_lease(plan=True)
                if decision['action'] != 'would-evict':
                    results.append(decision)
                    continue
            results.append(check_lease(plan=dry_run))
    return {
        "schema_version": 1,
        "checked_at": _utc_iso_from_ns(current_ns),
        "dry_run": dry_run,
        "force": force,
        "checked": len(results),
        "evicted": sum(item["action"] == "evicted" for item in results),
        "would_evict": sum(item["action"] == "would-evict" for item in results),
        "renewed": sum(item["action"] == "renewed" for item in results),
        "would_renew": sum(
            item["action"] == "would-renew" for item in results
        ),
        "kept": sum(item["action"] == "keep" for item in results),
        "results": results,
    }


def materialized_cache_status(
    sync_root: Path,
    materialized_root: Path,
    *,
    dataset: str | None = None,
    now_ns: int | None = None,
    require_objects: bool = True,
) -> dict[str, Any]:
    """Return cheap cold/hot state without rehashing materialized files."""

    sync_root = sync_root.resolve()
    materialized_root = materialized_root.resolve()
    if dataset is not None:
        dataset = validate_slug(dataset, "dataset")
        datasets = [dataset]
    else:
        manifest_root = sync_root / "manifests"
        datasets = sorted(
            path.name for path in manifest_root.iterdir() if path.is_dir()
        ) if manifest_root.is_dir() else []
    current_ns = time.time_ns() if now_ns is None else int(now_ns)
    pinned = _pinned_snapshot_ids(materialized_root)
    lease_by_target = {
        str(lease.get("target")): lease
        for _, lease in _load_leases(materialized_root)
    }
    rows: list[dict[str, Any]] = []
    for name in datasets:
        try:
            latest = resolve_latest_packed(
                sync_root,
                name,
                now_ns=current_ns,
                require_objects=require_objects,
            )
            latest_id = str(latest.manifest["snapshot_id"])
            cold = {
                "available": True,
                "snapshot_id": latest_id,
                "source_files": int(latest.manifest["source"]["files"]),
                "source_logical_bytes": int(
                    latest.manifest["source"]["logical_bytes"]
                ),
                "stored_bytes": int(latest.manifest["archive"]["stored_bytes"]),
                "objects": int(latest.manifest["archive"]["object_count"]) + 1,
            }
        except (OSError, SnapshotError) as exc:
            latest_id = None
            cold = {"available": False, "error": str(exc)}
        current_link = materialized_root / "current" / name
        hot: dict[str, Any] = {
            "state": "cold-only",
            "current_link": str(current_link),
            "target": None,
        }
        dataset_root = materialized_root / name
        materializations: list[dict[str, Any]] = []
        if dataset_root.is_dir():
            for target in sorted(dataset_root.iterdir()):
                if (
                    not target.is_dir()
                    or target.is_symlink()
                    or target.name.startswith(".")
                ):
                    continue
                snapshot = target.name
                lease = lease_by_target.get(str(target))
                try:
                    historical = resolve_packed_snapshot_id(
                        sync_root,
                        name,
                        snapshot,
                        require_objects=require_objects,
                    )
                    source_logical_bytes = int(
                        historical.manifest["source"]["logical_bytes"]
                    )
                except (OSError, SnapshotError):
                    source_logical_bytes = (
                        lease.get("source_logical_bytes") if lease else None
                    )
                materializations.append(
                    {
                        "snapshot_id": snapshot,
                        "target": str(target),
                        "managed": lease is not None,
                        "lease_state": lease.get("state") if lease else None,
                        "last_used_at": lease.get("last_used_at") if lease else None,
                        "expires_at": lease.get("expires_at") if lease else None,
                        "ready": _ready_path(
                            materialized_root, name, snapshot
                        ).is_file(),
                        "pinned": snapshot in pinned,
                        "source_logical_bytes": source_logical_bytes,
                    }
                )
        hot["materializations"] = materializations
        hot["materialized_count"] = len(materializations)
        if materializations:
            hot["state"] = "hot-unmanaged"
        if os.path.lexists(current_link):
            if not current_link.is_symlink():
                hot["state"] = "invalid-link"
            else:
                target = current_link.resolve(strict=False)
                lease = lease_by_target.get(str(target))
                snapshot = target.name
                hot.update(
                    {
                        "target": str(target),
                        "snapshot_id": snapshot,
                        "ready": target.is_dir()
                        and _ready_path(
                            materialized_root, name, snapshot
                        ).is_file(),
                        "pinned": snapshot in pinned,
                        "in_use": bool(process_references(target))
                        if target.is_dir()
                        else False,
                        "last_used_at": lease.get("last_used_at") if lease else None,
                        "expires_at": lease.get("expires_at") if lease else None,
                        "source_logical_bytes": lease.get("source_logical_bytes")
                        if lease
                        else None,
                    }
                )
                if not target.is_dir():
                    hot["state"] = "broken-link"
                elif lease is None:
                    hot["state"] = "hot-unmanaged"
                elif int(lease.get("expires_ns", 0)) <= current_ns:
                    hot["state"] = "hot-expired"
                elif snapshot == latest_id:
                    hot["state"] = "hot-current"
                else:
                    hot["state"] = "hot-outdated"
        rows.append({"dataset": name, "cold": cold, "hot": hot})
    return {
        "schema_version": 1,
        "checked_at": _utc_iso_from_ns(current_ns),
        "sync_root": str(sync_root),
        "materialized_root": str(materialized_root),
        "datasets": rows,
    }
