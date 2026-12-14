"""Replay a reviewed fixed-member ZIP in recipe order, retaining one donor window.

The caller verifies the original, recipe, envelope, donor and generation receipts
and holds the existing outer publication lease. Output is tentative until all
checks return and the caller authenticates the final original hash and length.
This is neither an encoded-object proof nor an independent retirement receipt.
"""

from __future__ import annotations

from contextlib import contextmanager
import fcntl
import gzip
import io
import json
import os
from pathlib import Path
import zipfile

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import staged_zip_recipe as recipe
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_read_plan import _member_objects
from stockagent.data_sync.packed_read_session import _Generation, _identity

_MAX_BYTES = 256 << 20
_MAX_REFERENCES = 131_072
_MAX_LOGICAL = 2 << 30
_MAX_WINDOW_MEMBERS = 4096


def _require(ok, reason):
    if not ok:
        raise SnapshotError(f"fixed ZIP replay: {reason}")


@contextmanager
def fixed_zip_owner(root: Path):
    """Borrow the existing owner without creating it or waiting on any writer."""
    root = Path(root).absolute()
    packed._check_packed_read_authority(root)
    owner = root / ".local-state/locks/publish-retention-global.lock"
    flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NONBLOCK | os.O_NOFOLLOW
    try:
        _require(owner.resolve(strict=True) == owner, "owner redirected")
        before = _identity(owner.lstat())
        _require(before[-1] == 1, "owner is not a single file")
        descriptor = os.open(owner, flags)
    except OSError as exc:
        raise SnapshotError("fixed ZIP replay: missing publication owner") from exc
    try:

        def check():
            packed._check_packed_read_authority(root)
            try:
                _require(
                    _identity(os.fstat(descriptor)) == before
                    and owner.resolve(strict=True) == owner
                    and _identity(owner.lstat()) == before,
                    "publication owner changed",
                )
            except OSError as exc:
                raise SnapshotError(
                    "fixed ZIP replay: publication owner disappeared"
                ) from exc

        check()
        try:
            fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            opened = os.fstat(descriptor)
            raise packed.PackedPublicationBusy(
                "publication owner busy",
                lock_path=owner,
                lock_identity=(opened.st_dev, opened.st_ino),
                shared=True,
            ) from None
        check()
        yield check
        check()
    finally:
        os.close(descriptor)


def read_catalog(stream):
    # A framing window does not otherwise limit a compressed catalog.
    limit = 64 << 20
    data = stream.read(limit + 1)
    _require(len(data) <= limit, "decoded witness catalog exceeds limit")
    return json.loads(data)


def _requests(compressed, witnesses, window_bytes):
    # The order and repetition count must come from the approved framing,
    # never from the (potentially much larger) witness catalog.
    order, required = [], {}
    logical = 0

    def visit(key):
        nonlocal logical
        _require(len(order) < _MAX_REFERENCES, "too many witness references")
        witness = witnesses.get(key)
        _require(type(witness) is dict, "missing witness")
        name, size = witness.get("member"), witness.get("size")
        _require(
            type(name) is str
            and len(name) <= 4096
            and packed._safe_relative_path(name, "ZIP member").as_posix() == name
            and type(size) is int
            and 0 <= size <= window_bytes,
            "invalid witness or window too small",
        )
        logical += size
        _require(logical <= _MAX_LOGICAL, "decoded request exceeds limit")
        _require(
            required.setdefault(name, (key, size)) == (key, size), "ambiguous member"
        )
        order.append(name)

    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream:
        refs = recipe.read_recipe(stream, on_witness=visit, block_bytes=1 << 20)[
            "witnesses"
        ]
    _require(len(refs) == len(required), "inconsistent catalog")
    return order, required


def _index(scope, required, approved_objects):
    rows = {}
    manifest = scope.manifest

    def capture():
        for row in packed._iter_inventory(scope.root, manifest):
            name = row["path"]
            if name in required:
                _require(
                    row["kind"] == "file"
                    and name not in rows
                    and type(row["size"]) is int
                    and (row["sha256"], row["size"]) == required[name],
                    "inventory differs from witness",
                )
                rows[name] = row
            yield row

    # Consume every row and authenticate totals even if only one file is needed.
    packed._validate_inventory(manifest, capture(), retain_object_members=False)
    _require(rows.keys() == required.keys(), "missing original")
    ids = {name: _member_objects(manifest, row) for name, row in rows.items()}
    objects = {item["sha256"]: item for item in manifest["archive"]["objects"]}
    needed = {key for values in ids.values() for key in values}
    _require(needed <= objects.keys(), "missing physical dependency")
    _require(
        needed <= approved_objects <= objects.keys(),
        "object outside reviewed generations",
    )
    for key in sorted(needed):
        item = objects[key]
        info = scope.remember(scope.locate(item["relpath"]))
        _require(
            type(item["bytes"]) is int and info[0][2] == item["bytes"],
            "object length differs",
        )
    scope.check()
    return rows, ids, objects


class _Windows:
    """Synchronous lookup for the canonical recipe decoder. Never expose a cache."""

    def __init__(self, scope, order, required, window_bytes, approved_objects):
        self.scope = scope
        self.order = order
        self.required = required
        self.window = window_bytes
        self.rows, self.ids, self.objects = _index(scope, required, approved_objects)
        self.payloads = {}
        self.cursor = self.stop = 0
        self.stats = dict(
            windows=0,
            references=len(order),
            unique_files=len(required),
            loaded_files=0,
            loaded_bytes=0,
            peak_window_bytes=0,
        )

    def _load(self):
        self.payloads.clear()
        wanted = {}
        total = 0
        while self.stop < len(self.order):
            name = self.order[self.stop]
            if name not in wanted:
                size = self.required[name][1]
                if total + size > self.window or len(wanted) >= _MAX_WINDOW_MEMBERS:
                    break
                wanted[name] = self.rows[name]
                total += size
            self.stop += 1
        _require(wanted and self.stop > self.cursor, "window made no progress")
        self.scope.check(metadata_only=True)
        selected = {key for name in wanted for key in self.ids[name]}
        descriptors = [self.objects[key] for key in sorted(selected)]
        for item in descriptors:
            self.scope.remember(self.scope.locate(item["relpath"]))

        manifest = self.scope.manifest
        projection = {**manifest["archive"], "objects": descriptors}
        rows = list(wanted.values())

        def consume(stream, row):
            name = row["path"]
            _require(wanted.pop(name, None) == row, "unexpected member")
            digest, size = self.required[name]
            with io.BytesIO() as raw:
                for block in packed._verified_member_blocks(
                    stream, size, digest, label=name
                ):
                    raw.write(block)
                data = raw.getvalue()
            self.payloads[digest] = recipe.Payload(data, data, zipfile.ZIP_STORED)

        try:
            # Keep the native codec and its physical pack ordering within a window.
            packed._materialize_indexed_files(
                self.scope.root,
                {**manifest, "archive": projection},
                rows,
                None,
                d_primary_native_blob_reads=False,
                d_primary_native_pack_reads=False,
                durable=False,
                on_copy=None,
                durability_queue=None,
                consume_file=consume,
            )
        except (zipfile.BadZipFile, EOFError) as exc:
            raise SnapshotError("fixed ZIP replay failed to decode original") from exc
        _require(not wanted and len(self.payloads) == len(rows), "incomplete window")
        self.stats["windows"] += 1
        self.stats["loaded_files"] += len(rows)
        self.stats["loaded_bytes"] += total
        self.stats["peak_window_bytes"] = max(self.stats["peak_window_bytes"], total)

    def __getitem__(self, key):
        _require(
            self.cursor < len(self.order)
            and self.required[self.order[self.cursor]][0] == key,
            "recipe order changed",
        )
        if self.cursor == self.stop:
            self._load()
        self.cursor += 1
        return self.payloads[key]


class _Output:
    def __init__(self, expected, sink):
        self.remaining, self.sink = expected, sink

    def write(self, data):
        _require(len(data) <= self.remaining, "output exceeds original")
        if self.sink is not None:
            written = self.sink.write(data)
            _require(
                type(written) is int and written == len(data), "short output write"
            )
        self.remaining -= len(data)


def replay_fixed_zip(
    authority: Path,
    release,
    witnesses: dict,
    compressed: bytes,
    *,
    approved_objects: frozenset[str],
    window_bytes: int,
    expected_bytes: int,
    sink=None,
) -> dict:
    """Replay only to a private, discardable sink (or hash with no output).

    At most 131,072 references and 2 GiB of logical donor requests, counting
    duplicates. The caller-supplied window limits retained original payloads,
    not framing, index entries, decoder temporaries or overall process memory.
    Supply object IDs from the reviewed donor generations, never infer them
    from the requested release. Every member must fit. No fallback.
    """
    _require(
        type(window_bytes) is int
        and 0 < window_bytes <= _MAX_BYTES
        and type(expected_bytes) is int
        and 0 < expected_bytes <= 2 << 40
        and type(compressed) is bytes
        and 0 < len(compressed) <= _MAX_BYTES
        and type(witnesses) is dict
        and type(approved_objects) is frozenset
        and approved_objects
        and all(type(key) is str for key in approved_objects),
        "invalid limits or framing",
    )
    root = Path(authority).absolute()
    packed._check_packed_read_authority(root)
    _require(root == root.resolve(strict=True), "authority redirected")
    order, required = _requests(compressed, witnesses, window_bytes)
    output = _Output(expected_bytes, sink)
    with fixed_zip_owner(root):
        scope = _Generation(root, release)
        windows = _Windows(scope, order, required, window_bytes, approved_objects)
        with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream:
            result = recipe.read_recipe(
                stream, payloads=windows, sink=output, block_bytes=1 << 20
            )
        _require(
            not output.remaining
            and result["bytes"] == expected_bytes
            and windows.cursor == len(order)
            and result["witnesses"] == {key for key, _ in required.values()},
            "replay coverage differs",
        )
        scope.check_resolution(release)
        scope.check()
        return dict(result, window_stats=windows.stats)
