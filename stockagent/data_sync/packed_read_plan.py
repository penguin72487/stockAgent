"""Advisory batching for fixed packed snapshots. No data, lock or trust is cached.

Use the regular read_packed_files for each batch against the SAME resolution.
Only expose results after every requested batch has verified successfully.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
import hashlib
from itertools import groupby
import json
from pathlib import Path

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import _signature, read_stable_bytes


@dataclass(frozen=True, slots=True)
class ReadBatch:
    names: tuple[str, ...]
    output_bytes: int
    encoded_bytes: int
    object_count: int


@dataclass(frozen=True, slots=True)
class ReadPlan:
    manifest_sha256: str
    batches: tuple[ReadBatch, ...]


def _byte_count(value):
    if type(value) is not int or value < 0:
        raise SnapshotError("invalid packed byte count")
    return value


def _member_objects(manifest, row):
    """Use the same physical dependencies for planning and verified extraction."""
    if manifest["schema_version"] == 4:
        from stockagent.data_sync.packed_sqlite_delta import object_ids

        ids = set(object_ids(row))
    else:
        ids = {
            digest
            for digest, _ in packed._storage_extents(row["storage"], row["size"])
        }
    return tuple(sorted(ids))


def _clusters(rows, maximum_bytes):
    # Prefer a single checksum pass for a complete shared object set. If
    # that set cannot fit, split by member, never inside an original.
    ordered = sorted(rows, key=lambda r: (r[2], r[0]))
    for ids, members in groupby(ordered, key=lambda r: r[2]):
        names = []
        size = 0
        for name, length, _ in members:
            if names and (size + length > maximum_bytes or len(names) == 4096):
                yield names, size, ids
                names = []
                size = 0
            names.append(name)
            size += length
        yield names, size, ids


def _group(
    rows, sizes, maximum_bytes: int, maximum_object_bytes: int
) -> tuple[ReadBatch, ...]:
    """Keep shared objects adjacent, charging each distinct digest once per batch."""
    result = []
    names, charged = [], set()
    raw = encoded = 0
    for cluster, size, ids in _clusters(rows, maximum_bytes):
        if size > maximum_bytes or len(ids) > 256:
            raise SnapshotError(
                "single member exceeds original byte or object count bound"
            )
        cost = sum(sizes[digest] for digest in ids)
        if cost > maximum_object_bytes:
            raise SnapshotError("single member exceeds encoded byte bound")
        extra = sum(sizes[digest] for digest in ids if digest not in charged)
        if names and (
            raw + size > maximum_bytes
            or encoded + extra > maximum_object_bytes
            or len(charged.union(ids)) > 256
            or len(names) + len(cluster) > 4096
        ):
            result.append(ReadBatch(tuple(names), raw, encoded, len(charged)))
            names, charged = [], set()
            raw = encoded = 0
            extra = cost
        names.extend(cluster)
        charged.update(ids)
        raw += size
        encoded += extra
    if names:
        result.append(ReadBatch(tuple(names), raw, encoded, len(charged)))
    return tuple(result)


def plan_packed_reads(
    sync_root: Path,
    resolved: packed.ResolvedSnapshot,
    *,
    names: Iterable[str],
    maximum_bytes: int,
    maximum_object_bytes: int,
) -> ReadPlan:
    """Check a bounded selection against actual object lengths, without reading their data.

    This is a sizing estimate. Missing or corrupt payloads can still fail at read
    time. A single oversized member rejects the entire request, with no fallback
    to weaker verification. The caller controls total memory across calls.
    """
    if (
        type(maximum_bytes) is not int
        or not 0 < maximum_bytes <= 64 * 1024**2
        or type(maximum_object_bytes) is not int
        or not 0 < maximum_object_bytes <= 4 * 1024**3
        or isinstance(names, (str, bytes))
    ):
        raise SnapshotError("invalid packed read planning bounds")
    wanted = set()
    for name in names:
        if (
            not isinstance(name, str)
            or name in wanted
            or len(wanted) >= 4096
            or packed._safe_relative_path(name, "packed read plan").as_posix() != name
        ):
            raise SnapshotError("invalid, duplicate or excessive selection")
        wanted.add(name)
    if not wanted:
        raise SnapshotError("empty packed read plan")

    root = sync_root.absolute()
    packed._check_packed_read_authority(root)
    root = root.resolve(strict=True)
    packed._check_packed_read_authority(root)
    with packed._existing_packed_publication_owner(root, shared=True):
        manifest = resolved.manifest
        packed._validate_manifest(manifest)
        expected = packed._path_under(
            root,
            f"manifests/{manifest['dataset']}/{manifest['snapshot_id']}.json",
            "manifest",
        )
        if resolved.manifest_path.absolute() != expected:
            raise SnapshotError("packed read plan has an incompatible manifest path")
        before = _signature(expected)
        data = read_stable_bytes(expected, maximum=16 * 1024**2)
        digest = hashlib.sha256(data).hexdigest()
        if resolved.manifest_sha256 != digest or json.loads(data) != manifest:
            raise SnapshotError("packed read plan has a stale manifest")
        entry = manifest["archive"]["inventory"]
        inventory = packed._read_object_path(
            root, entry["relpath"], "inventory relpath"
        )
        generation = _signature(inventory)
        if generation[3] != _byte_count(entry["bytes"]):
            raise SnapshotError("inventory size differs from fixed manifest")
        sizes = {
            item["sha256"]: _byte_count(item["bytes"]) for item in manifest["archive"]["objects"]
        }
        rows = []
        with packed._open_inventory(
            root, manifest, validate=True, select=lambda row: row["path"] in wanted
        ) as selected:
            for row in selected:
                if row["kind"] != "file":
                    raise SnapshotError("packed read plan requires regular files")
                rows.append(
                    (row["path"], _byte_count(row["size"]), _member_objects(manifest, row))
                )
        if len(rows) != len(wanted) or {r[0] for r in rows} != wanted:
            raise SnapshotError("requested member missing or ambiguous")
        result = _group(rows, sizes, maximum_bytes, maximum_object_bytes)
        if (
            _signature(inventory) != generation
            or packed._read_object_path(root, entry["relpath"], "inventory relpath")
            != inventory
        ):
            raise SnapshotError("inventory changed during read planning")
        if (
            _signature(expected) != before
            or read_stable_bytes(expected, maximum=16 * 1024**2) != data
        ):
            raise SnapshotError("manifest changed during read planning")
        return ReadPlan(digest, result)
