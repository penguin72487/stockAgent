"""One authenticated inventory pass for a bounded, all-or-nothing read.

The scope lives only for this call. Retention may run between payload batches.
A shared lease, the fixed metadata and all earlier payload generations are
checked again before delivery. No caller-supplied index is accepted as proof.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import stat
import zipfile

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_read_plan import _byte_count, _group, _member_objects

_MANIFEST_LIMIT = 16 << 20


def _selection(names, maximum_bytes, maximum_object_bytes, batch_object_bytes):
    if (
        type(maximum_bytes) is not int
        or not 0 < maximum_bytes <= 64 << 20
        or type(maximum_object_bytes) is not int
        or not 0 < maximum_object_bytes <= 4 << 30
        or type(batch_object_bytes) is not int
        or not 0 < batch_object_bytes <= maximum_object_bytes
        or isinstance(names, (str, bytes))
    ):
        raise SnapshotError(
            "packed memory read requires explicit bounded byte and name selections"
        )
    selected = set()
    for name in names:
        if not isinstance(name, str):
            raise SnapshotError("packed memory read requires literal relative names")
        relative = packed._safe_relative_path(name, "packed memory read").as_posix()
        if relative != name or relative in selected or len(selected) >= 4096:
            raise SnapshotError(
                "packed memory read names are noncanonical, duplicated or exceed the bound"
            )
        selected.add(relative)
    if not selected:
        raise SnapshotError("packed memory read needs at least one original file")
    return selected


def _directory(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise SnapshotError(
            "packed memory read ancestor is redirected or not a directory"
        )
    # A legitimate immutable publisher may add unrelated siblings.
    return info.st_dev, info.st_ino, info.st_mode


def _identity(info):
    if not stat.S_ISREG(info.st_mode):
        raise SnapshotError(
            "packed memory read metadata/object is redirected or not regular"
        )
    return packed._source_stat(info), info.st_mode, info.st_nlink


class _Generation:
    """Track one caller's exact fixed metadata and the payloads actually read."""

    def __init__(self, root: Path, resolved: packed.ResolvedSnapshot):
        self.root = root
        self.directories = {}
        self.placements = {}
        self.files = {}
        self.owner = root / ".local-state/locks/publish-retention-global.lock"
        self.owner_before = self.remember(self.owner)
        self.path = resolved.manifest_path.absolute()
        self.digest = resolved.manifest_sha256
        before = self.remember(self.path)
        length = before[0][2]
        if not 0 < length <= _MANIFEST_LIMIT:
            raise SnapshotError(
                "packed memory read manifest exceeds its metadata bound"
            )
        fd = os.open(
            self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        )
        with os.fdopen(fd, "rb") as handle:
            if _identity(os.fstat(fd)) != before:
                raise SnapshotError("packed memory read manifest changed while opening")
            raw = handle.read(length + 1)
            if len(raw) != length or _identity(os.fstat(fd)) != before:
                raise SnapshotError("packed memory read manifest changed while reading")
        if (
            self.remember(self.path) != before
            or hashlib.sha256(raw).hexdigest() != self.digest
        ):
            raise SnapshotError("packed memory read manifest changed after resolution")
        self.manifest = json.loads(raw)
        packed._validate_manifest(self.manifest)
        self.check_resolution(resolved)
        dataset = self.manifest["dataset"]
        snapshot = self.manifest["snapshot_id"]
        expected = packed._path_under(
            root, f"manifests/{dataset}/{snapshot}.json", "manifest relpath"
        )
        if self.path != expected:
            raise SnapshotError(
                "packed memory read manifest is outside its fixed cold namespace"
            )
        entry = self.manifest["archive"]["inventory"]
        self.inventory = self.locate(entry["relpath"])
        if self.remember(self.inventory)[0][2] != _byte_count(entry["bytes"]):
            raise SnapshotError("packed memory read inventory size differs")
        # Metadata stays small even for many payloads. At lock boundaries
        # check it immediately and defer a full sweep of payloads to delivery.
        self.metadata = tuple(self.files)
        self.ancestors = tuple(self.directories)

    def check_resolution(self, resolved, *, identity_only=False):
        if (
            resolved.manifest_sha256 != self.digest
            or resolved.manifest_path.absolute() != self.path
            or (not identity_only and resolved.manifest != self.manifest)
        ):
            raise SnapshotError(
                "packed memory read resolved manifest differs from its fixed bytes"
            )

    def locate(self, relative):
        path = packed._read_object_path(self.root, relative)
        if self.placements.setdefault(path, relative) != relative:
            raise SnapshotError("packed memory read physical placement is ambiguous")
        return path

    def remember(self, path):
        boundary = self.root
        if not path.is_relative_to(boundary) and path in self.placements:
            from stockagent.data_sync.packed_object_placement import WORKSPACE

            if not path.is_relative_to(WORKSPACE / "archives"):
                raise SnapshotError(
                    "packed memory read placed path is not an E archive"
                )
            boundary = WORKSPACE
        try:
            relative = path.relative_to(boundary).as_posix()
        except ValueError as error:
            raise SnapshotError(
                "packed memory read path is outside cold authority"
            ) from error
        packed._safe_relative_path(relative, "packed memory read metadata/object")
        parent = path.parent
        while parent not in self.directories:
            self.directories[parent] = _directory(parent)
            if parent == boundary:
                break
            parent = parent.parent
        current = _identity(path.lstat())
        if self.files.setdefault(path, current) != current:
            raise SnapshotError(
                "packed memory read generation changed during original reconstruction"
            )
        return current

    def check(self, *, metadata_only=False):
        packed._check_packed_read_authority(self.root)
        if _identity(self.owner.lstat()) != self.owner_before:
            raise SnapshotError("packed memory read publication owner changed")
        paths = self.metadata if metadata_only else self.files
        ancestors = self.ancestors if metadata_only else self.directories
        for path in paths:
            if (
                _identity(path.lstat()) != self.files[path]
                or path in self.placements
                and packed._read_object_path(self.root, self.placements[path]) != path
            ):
                raise SnapshotError(
                    "packed memory read generation changed during original reconstruction"
                )
        if any(_directory(parent) != self.directories[parent] for parent in ancestors):
            raise SnapshotError(
                "packed memory read generation changed during original reconstruction"
            )


def _admit(manifest, selected, maximum_bytes, maximum_object_bytes, batch_object_bytes):
    """Charge the actual members, including extents repeated across batches."""
    objects = {item["sha256"]: item for item in manifest["archive"]["objects"]}
    rows = {row["path"]: row for row in selected}
    positions = {name: pos for pos, name in enumerate(rows)}
    ids = {name: _member_objects(manifest, row) for name, row in rows.items()}
    lengths = {key: _byte_count(item["bytes"]) for key, item in objects.items()}
    plan = _group(
        [(key, row["size"], ids[key]) for key, row in rows.items()],
        lengths,
        maximum_bytes,
        batch_object_bytes,
    )
    groups = [batch.names for batch in plan]
    batches, required = [], {}
    count = encoded = 0
    remaining = set(rows)
    for group in groups:
        if (
            not group
            or not remaining.issuperset(group)
            or len(set(group)) != len(group)
        ):
            raise SnapshotError("packed batch differs from planned selection")
        remaining.difference_update(group)
        digests = sorted({digest for key in group for digest in ids[key]})
        cost = sum(lengths[key] for key in digests)
        count += len(digests)
        encoded += cost
        if count > 256 or encoded > maximum_object_bytes or cost > batch_object_bytes:
            raise SnapshotError(
                "packed memory read selected encoded objects exceed admitted bytes/count"
            )
        required.update((key, objects[key]) for key in digests)
        # The legacy reader resolves a set of names in inventory order, even
        # when the planner has grouped them by object digest.
        members = [rows[key] for key in sorted(group, key=positions.__getitem__)]
        batches.append((members, digests))
    if remaining:
        raise SnapshotError("packed plan does not cover every requested original")
    return batches, required


def _read_batch(scope, batch, objects, result):
    members, digests = batch
    for digest in digests:
        item = objects[digest]
        path = scope.locate(item["relpath"])
        before = scope.remember(path)
        if (
            before[0][2] != item["bytes"]
            or packed.sha256_file(path) != digest
            or scope.remember(path) != before
        ):
            raise SnapshotError(
                "packed memory read selected object checksum/size/generation mismatch"
            )

    expected = {row["path"]: row for row in members}

    def consume(input_stream, row):
        if expected.pop(row["path"], None) != row or row["path"] in result:
            raise SnapshotError("packed memory read unexpected or duplicated member")
        with io.BytesIO() as output:
            for block in packed._verified_member_blocks(
                input_stream, row["size"], str(row["sha256"]), label=row["path"]
            ):
                output.write(block)
            result[row["path"]] = output.getvalue()

    # The decoder builds its own object lookup. Supply just the authenticated
    # descriptors charged to this batch. Keep the full manifest for validation
    # and generation checks. This projection is never published as a release.
    archive = {
        **scope.manifest["archive"],
        "objects": [objects[key] for key in digests],
    }
    try:
        packed._materialize_indexed_files(
            scope.root,
            {**scope.manifest, "archive": archive},
            members,
            None,
            d_primary_native_blob_reads=False,
            d_primary_native_pack_reads=False,
            durable=False,
            on_copy=None,
            durability_queue=None,
            consume_file=consume,
        )
    except (zipfile.BadZipFile, EOFError) as error:
        raise SnapshotError(
            "packed memory read selected original failed decoding"
        ) from error
    if expected:
        raise SnapshotError(
            "packed memory read did not reconstruct the exact selection"
        )


def read_verified(
    sync_root,
    resolved,
    *,
    names,
    maximum_bytes,
    maximum_object_bytes,
    batch_object_bytes,
) -> dict[str, bytes]:
    """Validate all inventory rows once. Keep only the bounded requested rows."""
    wanted = _selection(names, maximum_bytes, maximum_object_bytes, batch_object_bytes)
    root = sync_root.absolute()
    packed._check_packed_read_authority(root)
    root = root.resolve()
    packed._check_packed_read_authority(root)
    result = {}
    with packed._existing_packed_publication_owner(root, shared=True):
        scope = _Generation(root, resolved)
        with packed._open_inventory(
            root,
            scope.manifest,
            validate=True,
            select=lambda row: row["path"] in wanted,
        ) as entries:
            selected = tuple(entries)
        if (
            len(selected) != len(wanted)
            or {row["path"] for row in selected} != wanted
            or any(row["kind"] != "file" for row in selected)
            or sum(_byte_count(row["size"]) for row in selected) > maximum_bytes
        ):
            raise SnapshotError(
                "packed memory read selection is missing, non-file or exceeds admitted bytes"
            )
        batches, objects = _admit(
            scope.manifest,
            selected,
            maximum_bytes,
            maximum_object_bytes,
            batch_object_bytes,
        )

        def finish():
            if result.keys() != wanted:
                raise SnapshotError(
                    "packed memory read did not reconstruct the exact selection"
                )
            scope.check_resolution(resolved)
            scope.check()
            return result

        scope.check(metadata_only=True)
        if len(batches) == 1:
            _read_batch(scope, batches[0], objects, result)
            return finish()

    # Never monopolize the retention lock across batches. Reopen the exact
    # owner and reject a superseded generation rather than resolving latest.
    for number, batch in enumerate(batches, start=1):
        with packed._existing_packed_publication_owner(root, shared=True):
            scope.check_resolution(resolved, identity_only=True)
            scope.check(metadata_only=True)
            _read_batch(scope, batch, objects, result)
            if number == len(batches):
                return finish()
    raise SnapshotError("packed memory read did not produce a final batch")
