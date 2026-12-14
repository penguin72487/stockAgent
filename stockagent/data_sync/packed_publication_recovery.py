"""Read-only classification of a guarded single-node v1/v2 publication.

Caller owns the dataset/retention locks, the original operation and attempt,
an independently pinned intent, and a private, stationary materialization.
An observation neither grants a retry nor acknowledges durability or transport.
Do not infer intent from an orphaned manifest or from the newest head.
"""

from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import stat

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import (
    SnapshotError,
    _canonical_json_bytes,
    validate_slug,
)


def _require(ok):
    if not ok:
        raise SnapshotError("cannot reconcile the guarded publication")


def _bytes(value):
    return sha256(value).hexdigest()


def _version(st):
    _require(stat.S_ISREG(st.st_mode))
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def _observe_head(path):
    initial = _version(path.lstat())
    _require(0 < initial[2] <= 65536)
    with path.open("rb") as src:
        _require(initial == _version(os.fstat(src.fileno())))
        data = src.read(65537)
        _require(
            len(data) == initial[2] and initial == _version(os.fstat(src.fileno()))
        )
    _require(initial == _version(path.lstat()))
    return initial, _bytes(data), data


@dataclass(frozen=True, slots=True)
class Transition:
    operation: str
    attempt: str
    dataset: str
    node: str
    old_id: str
    old_manifest: str
    old_head: str
    new_id: str
    new_manifest: str
    new_head: str

    def __post_init__(self):
        for value in (
            self.operation,
            self.attempt,
            self.dataset,
            self.node,
            self.old_id,
            self.new_id,
        ):
            _require(type(value) is str)
            validate_slug(value, "transition identity")
        for digest in (
            self.old_manifest,
            self.old_head,
            self.new_manifest,
            self.new_head,
        ):
            _require(type(digest) is str)
            packed._validate_hash(digest, "transition SHA-256")
        _require(
            self.old_id != self.new_id
            and self.old_manifest != self.new_manifest
            and self.old_head != self.new_head
        )

    @classmethod
    def prepare(cls, operation, attempt, previous, incoming):
        """Call inside the owner's publication boundary before replacing the head."""
        old = previous.manifest
        node = incoming["node_id"]
        _require(
            previous.head_path is not None and previous.head_path.name == node + ".json"
        )
        _require(
            old["publisher"]["node_id"] == node
            and old["dataset"] == incoming["dataset"]
        )
        _only_node(previous.head_path)
        stamp, old_hash, raw = _observe_head(previous.head_path)
        details = json.loads(raw)
        _require(details["manifest_sha256"] == previous.manifest_sha256)
        _require(
            details["snapshot_id"] == old["snapshot_id"]
            and details["dataset"] == old["dataset"]
        )
        _require(
            details["node_id"] == node
            and _observe_head(previous.head_path)[:2] == (stamp, old_hash)
        )
        return cls(
            operation,
            attempt,
            old["dataset"],
            node,
            old["snapshot_id"],
            previous.manifest_sha256,
            old_hash,
            incoming["snapshot_id"],
            incoming["manifest_sha256"],
            _bytes(_canonical_json_bytes(incoming)),
        )

    def encode(self):
        return _canonical_json_bytes(asdict(self))

    @classmethod
    def recover(cls, data, *, expected_sha256, operation, attempt, base, dataset, node):
        """A hash computed anew from the file being checked is not a trust anchor."""
        _require(
            type(data) is bytes
            and 0 < len(data) <= 4096
            and _bytes(data) == expected_sha256
        )
        try:
            value = cls(**json.loads(data))
        except (TypeError, ValueError) as error:
            raise SnapshotError("invalid prepared publication") from error
        _require(value.encode() == data)
        _require(
            (value.operation, value.attempt, value.dataset, value.node)
            == (operation, attempt, dataset, node)
        )
        _require((value.old_id, value.old_manifest) == base)
        return value


def _only_node(head):
    _require(head.resolve(strict=True) == head)
    before = head.parent.lstat()
    _require(stat.S_ISDIR(before.st_mode))
    # _head_candidates alone can also return a valid multi-node winner.
    seen = False
    with os.scandir(head.parent) as listing:
        for item in listing:
            if item.name.endswith(".json"):
                _require(not seen and item.name == head.name)
                seen = True
    _require(seen)
    return before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns


def _resolve(sync_root, event):
    _require(type(event) is Transition and sync_root.resolve(strict=True) == sync_root)
    head = sync_root / "heads" / event.dataset / (event.node + ".json")
    directory = _only_node(head)
    stamp, head_hash, _ = _observe_head(head)
    if head_hash == event.old_head:
        state, pin = "base_visible", (event.old_id, event.old_manifest)
    elif head_hash == event.new_head:
        state, pin = "candidate_visible", (event.new_id, event.new_manifest)
    else:
        raise SnapshotError("a different head is visible")
    fixed_path = sync_root / "manifests" / event.dataset / (pin[0] + ".json")
    _require(fixed_path.resolve(strict=True) == fixed_path)
    initial = _version(fixed_path.lstat())
    latest = packed.resolve_latest_packed(
        sync_root, event.dataset, require_objects=True
    )
    _require(latest.head_path == head and not latest.diagnostics)
    _require((latest.manifest["snapshot_id"], latest.manifest_sha256) == pin)
    fixed = packed.resolve_packed_snapshot_id(
        sync_root, event.dataset, pin[0], require_objects=True
    )
    _require(fixed.manifest_sha256 == pin[1] and latest.manifest == fixed.manifest)
    manifest = fixed.manifest
    _require(
        type(manifest["schema_version"]) is int
        and manifest["schema_version"] in (1, 2)
        and manifest["publisher"]["node_id"] == event.node
    )
    if state == "candidate_visible":
        archive = manifest["archive"]
        _require(archive["base_snapshot_id"] == event.old_id)
        _require(
            archive.get("daily_source_delta", {}).get("base_manifest_sha256")
            == event.old_manifest
        )
        delta = archive["daily_source_delta"]
        _require(delta.get("contract") == "stockagent.published_working_delta.v1")
        selection = manifest["source"]["selection"]
        if (
            "incremental_base" in selection
            or "incremental_base_union_contract" in selection
        ):
            _require(
                selection.get("incremental_base_union_contract")
                == "immutable_inventory_append_only_v1"
            )
            base = selection.get("incremental_base")
            _require(type(base) is dict and base.get("dataset") == event.dataset)
            _require(
                base.get("snapshot_id") == event.old_id
                and base.get("manifest_sha256") == event.old_manifest
            )
    _require((stamp, head_hash) == _observe_head(head)[:2])
    _require(
        fixed.manifest_path == fixed_path and _version(fixed_path.lstat()) == initial
    )
    _require(directory == _only_node(head))
    return state, fixed, (stamp, initial, directory)


def visible_state(sync_root: Path, event: Transition):
    """Metadata only. Never scans the mutable source or writes a head."""
    return _resolve(sync_root, event)[0]


def verify_visible(sync_root: Path, event: Transition, materialized: Path):
    """Check a pre-existing, stationary materialization without touching it."""
    return _check(sync_root, event, materialized, build=False)


def reconstruct_visible(sync_root: Path, event: Transition, scratch: Path):
    """Only for the lock owner's private, empty, admitted reconstruction scratch.

    Like verification_only, this returns a non-durable tree for further checks.
    Never write READY or change a head. Keep partial files on failure. The
    caller bounds the scratch lifetime and manages its removal. Files must
    be readable and directories must permit the owner's final tree audit.
    """
    return _check(sync_root, event, scratch, build=True)


def _directories(entries, *, descending):
    # The verified index is already ordered by unique relative path, so a
    # prefix always precedes its children. Read spilled directories through
    # the existing BLOB primary key. Do not decode the entire file index twice
    # or hold a Python list of directory names in a large reconstruction.
    if entries.spilled:
        order = "DESC" if descending else "ASC"
        yield from entries._query_rows(
            "SELECT path,data FROM entries WHERE kind='directory' ORDER BY path "
            + order,
            (),
        )
    else:
        rows = reversed(entries._rows) if descending else iter(entries)
        yield from (row for row in rows if row["kind"] == "directory")


def _restore_directory(scratch, row):
    # Stay within the original owner's private tree even when a component
    # has been replaced with a link. Never use chmod on a followed path.
    relative = Path(row["path"])
    parts = relative.parts
    _require(parts and not relative.is_absolute() and ".." not in parts)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
    fd = os.open(scratch, flags)
    try:
        for part in parts:
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        current = os.fstat(fd)
        _require(
            current.st_uid == os.geteuid() and stat.S_IMODE(current.st_mode) == 0o700
        )
        os.fchmod(fd, row["mode"])
    finally:
        os.close(fd)


def _populate(sync_root, fixed, entries, scratch):
    # Only new directories in the caller's empty, stationary scratch.
    # Retain owner write access until the last child has been installed.
    for row in _directories(entries, descending=False):
        path = scratch / row["path"]
        path.mkdir(mode=0o700)
        _require(stat.S_IMODE(path.lstat().st_mode) == 0o700)
    packed._materialize_regular_files(
        sync_root,
        fixed.manifest,
        entries,
        lambda row: scratch / row["path"],
        d_primary_native_blob_reads=False,
        d_primary_native_pack_reads=False,
        durable=False,
    )
    for row in _directories(entries, descending=True):
        _restore_directory(scratch, row)


def _audit_tree(target, manifest, entries):
    source = manifest["source"]
    modes = 0

    def checked():
        nonlocal modes
        for row in entries:
            mode = (target / row["path"]).lstat().st_mode
            _require(row["kind"] in ("file", "directory"))
            _require(
                (stat.S_ISDIR if row["kind"] == "directory" else stat.S_ISREG)(mode)
            )
            _require(stat.S_IMODE(mode) == row["mode"])
            modes += 1
            yield row

    packed._verify_materialized(target, manifest, checked(), file_workers=1)
    _require(modes == source["files"] + source["directories"])
    return modes


def _check(sync_root, event, path, *, build):
    from contextlib import nullcontext

    state, fixed, identity = _resolve(sync_root, event)
    _require(path.is_dir() and path.resolve(strict=True) == path)
    _require(not packed._paths_overlap(sync_root, path))
    expected = fixed.manifest["source"]
    _require(not expected["symlinks"])
    root = path.lstat()
    grant = nullcontext()
    if build:
        from stockagent.data_sync.cache_capacity import reserve_cache_write

        _require(
            root.st_uid == os.geteuid()
            and stat.S_IMODE(root.st_mode) == 0o700
            and not any(path.iterdir())
        )
        growth = (
            expected["logical_bytes"]
            + 8192 * (expected["files"] + expected["directories"])
            + 1024**2
        )
        grant = reserve_cache_write(
            path,
            key=fixed.manifest_sha256,
            maximum_growth_bytes=growth,
            family="materialized",
            enabled=True,
        )
    with (
        grant,
        packed._verified_packed_inventory(sync_root, fixed, reconstruct_all=True) as (
            entries,
            proof,
        ),
    ):
        _require(proof["independently_reconstructed_files"] == expected["files"])
        _require(
            proof["independently_reconstructed_bytes"] == expected["logical_bytes"]
        )
        _require(
            path.resolve(strict=True) == path and os.path.samestat(root, path.lstat())
        )
        if build:
            _require(not any(path.iterdir()))
            _populate(sync_root, fixed, entries, path)
        modes = _audit_tree(path, fixed.manifest, entries)
        _require(
            path.resolve(strict=True) == path and os.path.samestat(root, path.lstat())
        )
    again, latest, closed = _resolve(sync_root, event)
    _require(
        again == state
        and identity == closed
        and latest.manifest_sha256 == fixed.manifest_sha256
    )
    return dict(
        contract="stockagent.guarded_publication.observed.v1",
        operation=event.operation,
        attempt=event.attempt,
        dataset=event.dataset,
        node=event.node,
        intent_sha256=_bytes(event.encode()),
        snapshot_id=fixed.manifest["snapshot_id"],
        manifest_sha256=fixed.manifest_sha256,
        head_sha256=event.new_head if state == "candidate_visible" else event.old_head,
        inventory_sha256=fixed.manifest["archive"]["inventory"]["sha256"],
        state=state,
        files=expected["files"],
        logical_bytes=expected["logical_bytes"],
        modes=modes,
        scratch_created=build,
        verified_visible_only=True,
        transport_confirmed=False,
        durability_confirmed=False,
        retry_authorized=False,
    )
