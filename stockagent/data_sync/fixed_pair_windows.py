"""One-pass inventory selection for two fixed Binance Parquet generations.

This is a read-only comparison. It returns only the completed aggregate, and
does not store original bytes in SQLite. There is no restart checkpoint or
publication authority. Keep the resumable spool for interrupted comparisons.
"""

from __future__ import annotations

from contextlib import contextmanager
import fcntl
import io
import os
from pathlib import Path
import re
import zipfile
import zlib

from stockagent.data_sync import binance_generation_comparison as comparison
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_read_session import _Generation, _identity

__all__ = ["compare_fixed_parquet"]
_MIB = 1 << 20
_SHA = re.compile("[a-f0-9]{64}")
_SIDES = ("public", "private")


def _require(valid, reason):
    if not valid:
        raise SnapshotError("fixed Parquet comparison: " + reason)


def _digest(value):
    return type(value) is str and _SHA.fullmatch(value) is not None


def _admit(records, maximum):
    _require(type(maximum) is int and 0 < maximum <= 256 * _MIB, "invalid window")
    _require(type(records) is dict and 0 < len(records) <= 4096, "invalid worklist")
    expected = {side: {} for side in _SIDES}
    sizes = {}
    for name, row in records.items():
        _require(
            type(name) is str
            and packed._safe_relative_path(name, "comparison member").as_posix() == name
            and type(row) is dict
            and row.get("path", name) == name,
            "invalid path or row",
        )
        comparison.natural_key(name)
        size = 0
        for side in _SIDES:
            item = row.get(side)
            _require(type(item) is dict, "missing side")
            n, digest = item.get("size"), item.get("sha256")
            _require(
                type(n) is int and 0 < n <= 64 * _MIB and _digest(digest),
                "invalid length or SHA",
            )
            expected[side][name] = (n, digest)
            size += n
        _require(size <= maximum, "one pair exceeds its window")
        sizes[name] = size
    for side in _SIDES:
        _require(sum(n for n, _ in expected[side].values()) <= 4 << 30, "side budget")
    windows = []
    names = []
    used = 0
    for name in sorted(sizes):
        if used + sizes[name] > maximum:
            windows.append((tuple(names), used))
            names = []
            used = 0
        names.append(name)
        used += sizes[name]
    windows.append((tuple(names), used))
    return expected, windows


def _tick(guard):
    result = guard()
    _require(result is None or result is True, "owner revoked")


@contextmanager
def _lease(root):
    """Borrow an existing owner, without waiting, creating or replacing it."""
    packed._check_packed_read_authority(root)
    owner = root / ".local-state/locks/publish-retention-global.lock"
    try:
        before = _identity(owner.lstat())
        _require(
            before[2] == 1 and owner.resolve(strict=True) == owner, "invalid owner"
        )
        fd = os.open(owner, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError as exc:
        raise SnapshotError("fixed Parquet comparison owner unavailable") from exc
    try:

        def check():
            _require(
                owner.resolve(strict=True) == owner
                and _identity(owner.lstat()) == _identity(os.fstat(fd)) == before,
                "owner changed",
            )
            packed._check_packed_read_authority(root)

        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise packed.PackedPublicationBusy(
                "fixed comparison owner busy",
                lock_path=owner,
                lock_identity=before[0][:2],
                shared=True,
            ) from exc
        check()
        yield
        check()
    finally:
        os.close(fd)


class _Selection:
    def __init__(self, root, resolved, pin, expected):
        self.root = root
        self.resolved = resolved
        self.expected = expected
        self.rows = {}
        self.objects = {}
        self.locations = {}
        self.bytes = 0
        with _lease(root):
            scope = self.scope = _Generation(root, resolved)
            doc = scope.manifest
            _require(
                scope.digest == pin
                and type(doc.get("schema_version")) is int
                and doc["schema_version"] == 1,
                "wrong version",
            )
            descriptors = {o["sha256"]: o for o in doc["archive"]["objects"]}
            remaining = set(expected)

            def select(row):
                name = row["path"]
                if name not in expected:
                    return False
                _require(name in remaining, "duplicate inventory selection")
                remaining.remove(name)
                return True

            with packed._open_inventory(
                root, doc, validate=True, select=select
            ) as entries:
                for row in entries:
                    name = row["path"]
                    _require(
                        row["kind"] == "file"
                        and name in expected
                        and name not in self.rows
                        and type(row.get("size")) is int
                        and (row.get("size"), row.get("sha256")) == expected[name],
                        "inventory differs from worklist",
                    )
                    ref = row["storage"]
                    _require(ref["kind"] in ("pack", "blob"), "unsupported storage")
                    key = ref["object_sha256"]
                    item = descriptors[key]
                    if key not in self.objects:
                        path = scope.locate(item["relpath"])
                        _require(
                            scope.remember(path)[0][2] == item["bytes"], "object length"
                        )
                        self.objects[key] = item
                        self.locations[key] = path
                    self.rows[name] = row
            _require(self.rows.keys() == expected.keys(), "incomplete inventory")
            self.check()

    def check(self):
        self.scope.check_resolution(self.resolved)
        self.scope.check()

    def _check_objects(self, needed):
        for key in needed:
            path = self.scope.locate(self.objects[key]["relpath"])
            _require(path == self.locations[key], "object placement changed")
            self.scope.remember(path)

    def read(self, names, guard):
        rows = [self.rows[name] for name in names]
        needed = {row["storage"]["object_sha256"] for row in rows}
        doc = self.scope.manifest
        projected = {
            **doc,
            "archive": {
                **doc["archive"],
                "objects": [self.objects[key] for key in sorted(needed)],
            },
        }
        pending = {row["path"]: row for row in rows}
        payloads = {}

        def consume(stream, row):
            name = row["path"]
            _require(pending.pop(name, None) == row, "unexpected member")
            n, digest = self.expected[name]
            with io.BytesIO() as buf:
                for block in packed._verified_member_blocks(
                    stream, n, digest, label=name
                ):
                    buf.write(block)
                payloads[name] = buf.getvalue()
            _tick(guard)

        _tick(guard)
        with _lease(self.root):
            self.scope.check_resolution(self.resolved, identity_only=True)
            self.scope.check(metadata_only=True)
            self._check_objects(needed)
            try:
                packed._materialize_indexed_files(
                    self.root,
                    projected,
                    rows,
                    None,
                    d_primary_native_blob_reads=False,
                    d_primary_native_pack_reads=False,
                    durable=False,
                    on_copy=None,
                    durability_queue=None,
                    consume_file=consume,
                )
            except (zipfile.BadZipFile, EOFError, zlib.error) as exc:
                raise SnapshotError("invalid selected Parquet archive") from exc
            _require(not pending and payloads.keys() == set(names), "incomplete window")
            self._check_objects(needed)
            self.scope.check(metadata_only=True)
        self.bytes += sum(map(len, payloads.values()))
        return payloads

    def proof(self):
        _require(
            self.bytes == sum(n for n, _ in self.expected.values()),
            "incomplete selected bytes",
        )
        return dict(
            files=len(self.expected),
            logical_bytes=self.bytes,
            original_member_sha256_verified=True,
            whole_encoded_object_sha256_verified=False,
            independent_recovery_verified=False,
            packed_files_streamed_this_attempt=len(self.expected),
            reused_scratch_files=0,
        )


def compare_fixed_parquet(
    records,
    *,
    cold,
    current,
    private_root,
    private,
    public_manifest_sha256,
    private_manifest_sha256,
    maximum_window_bytes,
    guard,
):
    """Compare selected originals without a payload spool or public progress.

    Supply two independently pinned v1 snapshots and a trusted worklist of
    {path: {public: {size, sha256}, private: {size, sha256}}}. The order is
    public first in the comparison, even though private payloads are read
    first. The cap charges both sides of each window in original file bytes.
    Allow separately for the inventories, ZIP buffers, Parquet decoding and
    Polars joins. Restart the full comparison on interruption.

    guard must revalidate the caller's ownership and time window, returning
    None or True or raising. The caller still checks its current heads,
    catalog, mount and approvals before any use. No head is resolved here.
    Neither this aggregate nor individual file checks imply whole-object
    validation, independent recovery, publication or deletion authority.
    """
    _require(callable(guard), "guard required")
    expected, windows = _admit(records, maximum_window_bytes)
    pins = (public_manifest_sha256, private_manifest_sha256)
    _require(
        all(map(_digest, pins))
        and (current.manifest_sha256, private.manifest_sha256) == pins,
        "untrusted manifest",
    )
    roots = (Path(cold).absolute(), Path(private_root).absolute())
    _require(
        roots[0] != roots[1]
        and all(path.resolve(strict=True) == path for path in roots),
        "roots must be different canonical paths",
    )
    _tick(guard)
    hidden = _Selection(roots[1], private, pins[1], expected["private"])
    _tick(guard)
    visible = _Selection(roots[0], current, pins[0], expected["public"])
    _require(
        visible.scope.manifest["dataset"] == hidden.scope.manifest["dataset"],
        "different datasets",
    )

    categories = {}
    differences = []
    completed = 0
    for names, charge in windows:
        right = hidden.read(names, guard)
        left = visible.read(names, guard)
        _require(
            sum(map(len, left.values())) + sum(map(len, right.values())) == charge,
            "window charge",
        )
        # Hold no retention locks while running the existing semantic checks.
        for name in names:
            _tick(guard)
            item = comparison.compare_parquet(name, left.pop(name), right.pop(name))
            totals = categories.setdefault(item["category"], {"files": 0})
            totals["files"] += 1
            for key, value in item.items():
                if key != "category":
                    totals[key] = totals.get(key, 0) + value
            if (
                item["old_only_rows"]
                or item["new_only_rows"]
                or item["overlap_rows_with_any_change"]
            ):
                differences.append({"path": name, **item})
            completed += 1
        _require(not left and not right, "unconsumed pair")
    _tick(guard)
    _require(
        _admit(records, maximum_window_bytes) == (expected, windows)
        and completed == len(records),
        "worklist changed",
    )
    with _lease(roots[0]), _lease(roots[1]):
        visible.check()
        hidden.check()
        proofs = {"public": visible.proof(), "private": hidden.proof()}
    return dict(
        categories=categories,
        differences=differences,
        files_completed=completed,
        logical_bytes_completed=visible.bytes,
        windows=len(windows),
        proofs=proofs,
        peak_window_bytes=max(n for _, n in windows),
        spooled_payload_bytes=0,
        public_manifest_sha256=pins[0],
        private_manifest_sha256=pins[1],
        authorizes_publication=False,
    )
