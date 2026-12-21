"""Version 4 private SQLite releases: one sequential zlib bundle per change set.

Each release has its own complete logical index. A file can use a verified
member of one existing ZIP as its base. Indexed replacement frames address
immutable compressed bytes directly, including frames shared with older
releases. Restoring a release never needs to replay a sequence of manifests.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import os
from pathlib import Path
import shutil
import stat
import tempfile
import zipfile
import zlib

from stockagent.data_sync import packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError

SCHEMA = 4
FORMAT = "stockagent-frozen-sqlite-zlib-blocks-v1"
BLOCK = 1024**2
NAMES = {"snapshot.sqlite3", "snapshot.json", "backup-intent.json"}
MAX_BLOCKS = 1024**2
RAM_BUNDLE_LIMIT = 64 * BLOCK


class FrameScratchFull(SnapshotError):
    pass


class FrameInstallDeferred(SnapshotError):
    pass


def resident_memory_headroom():
    """Use available host RAM and every visible cgroup-v2 memory ceiling."""
    available = next(
        (
            int(x.split()[1]) * 1024
            for x in Path("/proc/meminfo").read_text().splitlines()
            if x.startswith("MemAvailable:")
        ),
        0,
    )
    cgroup = Path("/sys/fs/cgroup")
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            current = cgroup / line[3:].lstrip("/")
            for group in (current, *current.parents):
                if not group.is_relative_to(cgroup):
                    break
                if (group / "memory.max").is_file():
                    ceiling = (group / "memory.max").read_text().strip()
                    if ceiling != "max":
                        available = min(
                            available,
                            int(ceiling) - int((group / "memory.current").read_text()),
                        )
    return max(0, available)


def tmpfs_stage(limit):
    """Only a bounded codec buffer on genuine RAM can avoid an SSD scratch write."""
    root = Path("/dev/shm")
    if root.resolve() != root or not root.is_dir():
        return None
    mounts = Path("/proc/self/mountinfo").read_text().splitlines()
    if not any(
        line.split()[4] == "/dev/shm" and line.split(" - ", 1)[-1].startswith("tmpfs ")
        for line in mounts
    ):
        return None
    return (root if min(resident_memory_headroom(), shutil.disk_usage(root).free) >= 2 * limit + 16 * BLOCK
            else None)


# Fixed private observations with same-source evidence of block reuse. The
# writer also measures each real revision before switching its representation.
MEASURED = frozenset(
    {
        "finmind-free-state-c368b1aca9d7",
        "finmind-free-state-743680a7ff0d",
        "finmind-free-state-4dff4c1b107c",
        "local-openbb-state-9c17095fb2df",
    }
)


def reference_bytes(storage, size):
    refs = {}
    remainder = size
    for index, digest, _, _, _ in storage["frames"]:
        count = min(BLOCK, size - index * BLOCK)
        refs[digest] = refs.get(digest, 0) + count
        remainder -= count
    if storage["base"]:
        digest = storage["base"]["object_sha256"]
        refs[digest] = refs.get(digest, 0) + remainder
    return refs


def eligible(dataset, metadata):
    if not isinstance(metadata, dict):
        return False
    relative = metadata.get("source_relative")
    return (
        metadata.get("role") == "private_consistent_sqlite_state"
        and metadata.get("shared_export") == metadata.get("nas_export") == "false"
        and isinstance(relative, str)
        and bool(relative)
        and not Path(relative).is_absolute()
        and ".." not in Path(relative).parts
        and dataset.endswith(
            "-state-" + hashlib.sha256(relative.encode()).hexdigest()[:12]
        )
    )


def object_ids(row):
    storage = row["storage"]
    result = {frame[1] for frame in storage["frames"]}
    if storage["base"] is not None:
        result.add(storage["base"]["object_sha256"])
    return result


def validate_inventory(manifest, entries, **_):
    if (
        manifest.get("schema_version") != SCHEMA
        or manifest["archive"].get("format") != FORMAT
        or manifest["archive"].get("block_bytes") != BLOCK
        or not eligible(manifest["dataset"], manifest.get("metadata"))
    ):
        raise SnapshotError("unknown frozen SQLite block contract")
    objects = {o["sha256"]: o for o in manifest["archive"]["objects"]}
    for key, obj in objects.items():
        kind = obj["kind"]
        if kind not in ("pack", "blob") or obj["relpath"] != str(
            p._object_relpath(
                "packs" if kind == "pack" else "blobs",
                key,
                ".zip" if kind == "pack" else ".blob",
            )
        ):
            raise SnapshotError("invalid SQLite encoded object address")
    counts = {"files": 0, "directories": 0, "symlinks": 0, "logical_bytes": 0}
    names, seen = [], set()
    for row in entries:
        name, size = row["path"], row["size"]
        if (
            name not in NAMES
            or row["kind"] != "file"
            or type(row["mode"]) is not int
            or not 0 <= row["mode"] <= 0o7777
            or type(size) is not int
            or not 0 <= size <= BLOCK * MAX_BLOCKS
        ):
            raise SnapshotError("invalid frozen SQLite original file")
        p._validate_hash(row["sha256"], "original file")
        storage = row["storage"]
        if storage.get("kind") != "zlib-blocks-v1" or not isinstance(
            storage.get("frames"), list
        ):
            raise SnapshotError("invalid frozen SQLite frame index")
        base = storage["base"]
        if base is not None:
            if (
                name != "snapshot.sqlite3"
                or base.get("member") != name
                or type(base.get("bytes")) is not int
                or not 0 < base["bytes"] <= BLOCK * MAX_BLOCKS
                or objects.get(base.get("object_sha256"), {}).get("kind") != "pack"
            ):
                raise SnapshotError("invalid frozen SQLite base member")
            p._validate_hash(base["sha256"], "SQLite base")
        index = storage.get("base_index")
        if index is not None:
            if (
                not base
                or not isinstance(index, list)
                or len(index) != (base["bytes"] + BLOCK - 1) // BLOCK
            ):
                raise SnapshotError("SQLite base index size differs")
            for member in index:
                if (
                    not isinstance(member, list)
                    or len(member) != 2
                    or (
                        member[1] is not None
                        and (
                            type(member[1]) is not int
                            or not 0 < member[1] <= BLOCK + 4096
                        )
                    )
                ):
                    raise SnapshotError("invalid SQLite base block cost")
                p._validate_hash(member[0], "SQLite base block")
        previous = -1
        blocks = (size + BLOCK - 1) // BLOCK
        first_required = min(blocks, base["bytes"] // BLOCK) if base else 0
        if base and base["bytes"] == size:
            first_required = blocks
        required = blocks - first_required
        for frame in storage["frames"]:
            if not isinstance(frame, list) or len(frame) != 5:
                raise SnapshotError("invalid frozen SQLite frame")
            idx, obj, offset, length, digest = frame
            if (
                type(idx) is not int
                or not previous < idx < blocks
                or objects.get(obj, {}).get("kind") != "blob"
                or type(offset) is not int
                or offset < 0
                or type(length) is not int
                or not 0 < length <= BLOCK + 4096
                or offset + length > objects[obj]["bytes"]
            ):
                raise SnapshotError(
                    "SQLite frame range is outside its immutable bundle"
                )
            p._validate_hash(digest, "SQLite frame")
            previous = idx
            required -= int(idx >= first_required)
        if required:
            raise SnapshotError("SQLite delta leaves a file interval uncovered")
        seen.update(object_ids(row))
        names.append(name)
        counts["files"] += 1
        counts["logical_bytes"] += size
    if (
        names != sorted(set(names))
        or "snapshot.sqlite3" not in names
        or seen != set(objects)
        or any(manifest["source"].get(k) != v for k, v in counts.items())
    ):
        raise SnapshotError("SQLite delta inventory and manifest disagree")
    return {
        "counts": counts,
        "object_members": {},
        "chunked_files": 0,
        "chunked_logical_bytes": 0,
    }


@contextlib.contextmanager
def _base_stream(cold, objects, base, *, sequential=False, progress=None):
    if base is None:
        yield None
        return
    obj = objects[base["object_sha256"]]
    path = p._read_object_path(cold, obj["relpath"])
    before = path.lstat()
    signature = p._source_stat(before)
    if not stat.S_ISREG(before.st_mode) or before.st_size != obj["bytes"]:
        raise SnapshotError("SQLite base object changed before opening")
    scratch = tmpfs_stage(obj["bytes"] + RAM_BUNDLE_LIMIT) if sequential and cold in p._NATIVE_IMMUTABLE_ROOTS else None
    with contextlib.ExitStack() as stack:
        if scratch is None:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            source = stack.enter_context(os.fdopen(fd, "rb"))
            if p._source_stat(os.fstat(fd)) != signature:
                raise SnapshotError("SQLite base object changed before opening")
        else:
            source = stack.enter_context(tempfile.TemporaryFile(dir=scratch))
            digest, completed = hashlib.sha256(), 0
            with p._immutable_pack_stream(path, obj["bytes"]) as native:
                while block := native.read(8 * BLOCK):
                    completed += len(block)
                    if completed > obj["bytes"]:
                        raise SnapshotError("native SQLite base became longer than its archive")
                    digest.update(block)
                    source.write(block)
                    if progress:
                        progress("reading_base", completed, obj["bytes"])
            if (completed != obj["bytes"] or digest.hexdigest() != obj["sha256"]
                    or p._source_stat(path.lstat()) != signature):
                raise SnapshotError("native SQLite base encoded SHA or generation differs")
            source.seek(0)
        archive = stack.enter_context(zipfile.ZipFile(source))
        infos = [
            member for member in archive.infolist() if member.filename == base["member"]
        ]
        if len(infos) != 1 or infos[0].file_size != base["bytes"]:
            raise SnapshotError("SQLite base ZIP member identity differs")
        with archive.open(infos[0]) as member:
            yield member
    if p._source_stat(path.lstat()) != signature:
        raise SnapshotError("SQLite base generation changed during streaming")


def _decode(payload, size, digest):
    decoder = zlib.decompressobj()
    try:
        raw = decoder.decompress(payload, size + 1)
    except zlib.error as exc:
        raise SnapshotError("SQLite compressed frame is damaged") from exc
    if (
        not decoder.eof
        or decoder.unused_data
        or decoder.unconsumed_tail
        or len(raw) != size
        or hashlib.sha256(raw).hexdigest() != digest
    ):
        raise SnapshotError("SQLite frame length or checksum mismatch")
    return raw


class _BlockStream(io.RawIOBase):
    def __init__(self, blocks):
        self.blocks = blocks
        self.remaining = memoryview(b"")

    def readable(self):
        return True

    def readinto(self, output):
        if not self.remaining:
            self.remaining = memoryview(next(self.blocks, b""))
        count = min(len(output), len(self.remaining))
        output[:count] = self.remaining[:count]
        self.remaining = self.remaining[count:]
        return count


def _file_blocks(cold, objects, row):
    storage, size = row["storage"], row["size"]
    changes = iter(storage["frames"])
    patch = next(changes, None)
    base = storage["base"]
    original_hash, restored_hash = hashlib.sha256(), hashlib.sha256()
    with _base_stream(cold, objects, base) as legacy, contextlib.ExitStack() as stack:
        streams = {}
        base_index = storage.get("base_index")
        base_offset = 0

        def check_base(block):
            nonlocal base_offset
            if block:
                if (
                    base_index is not None
                    and hashlib.sha256(block).hexdigest() != base_index[base_offset][0]
                ):
                    raise SnapshotError(
                        "SQLite base block index differs from restored bytes"
                    )
                base_offset += 1
                original_hash.update(block)

        for index, start in enumerate(range(0, size, BLOCK)):
            count = min(BLOCK, size - start)
            raw = legacy.read(BLOCK) if legacy is not None else b""
            check_base(raw)
            if patch is not None and patch[0] == index:
                _, obj, offset, length, digest = patch
                if obj not in streams:
                    path = p._read_object_path(cold, objects[obj]["relpath"])
                    fd = os.open(
                        path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
                    )
                    stream = stack.enter_context(os.fdopen(fd, "rb"))
                    info = os.fstat(fd)
                    if (
                        not stat.S_ISREG(info.st_mode)
                        or info.st_size != objects[obj]["bytes"]
                    ):
                        raise SnapshotError("SQLite frame bundle length changed")
                    streams[obj] = stream
                stream = streams[obj]
                if stream.tell() != offset:
                    stream.seek(offset)
                raw = _decode(stream.read(length), count, digest)
                patch = next(changes, None)
            else:
                raw = raw[:count]
            if len(raw) != count:
                raise SnapshotError(
                    "short SQLite original or missing replacement frame"
                )
            restored_hash.update(raw)
            yield raw
        if legacy is not None:
            while tail := legacy.read(BLOCK):
                check_base(tail)
            if original_hash.hexdigest() != base["sha256"]:
                raise SnapshotError("SQLite base original SHA mismatch")
        if patch is not None or restored_hash.hexdigest() != row["sha256"]:
            raise SnapshotError("reconstructed SQLite original SHA mismatch")


def materialize(
    cold,
    manifest,
    entries,
    destination_for,
    *,
    durable=True,
    on_copy=None,
    durability_queue=None,
    consume_file=None,
):
    objects = {o["sha256"]: o for o in manifest["archive"]["objects"]}
    for row in entries:
        with (
            contextlib.closing(_file_blocks(cold, objects, row)) as blocks,
            io.BufferedReader(_BlockStream(blocks)) as stream,
        ):
            if consume_file is None:
                p._copy_member_and_verify(
                    stream,
                    destination_for(row),
                    expected_size=row["size"],
                    expected_sha256=row["sha256"],
                    mode=row["mode"],
                    durable=durable,
                    durability_queue=durability_queue,
                )
            else:
                consume_file(stream, row)
            if stream.read(1):
                raise SnapshotError("SQLite original was not completely consumed")
        if on_copy:
            on_copy(row)


def verify(
    cold,
    release,
    entries,
    *,
    materialized_path,
    reconstruct_all,
    reconstruct_paths,
    materialized_file_workers,
    progress,
):
    manifest = release.manifest
    validation = validate_inventory(manifest, entries)
    objects = {o["sha256"]: o for o in manifest["archive"]["objects"]}
    total_encoded = sum(obj["bytes"] for obj in objects.values())
    checked_bytes = 0
    if progress:
        progress({"stage":"checking_sqlite_encoded_objects", "completed_bytes":0, "total_bytes":total_encoded})
    for key, obj in objects.items():
        path = p._read_object_path(cold, obj["relpath"])
        if (
            path.stat().st_size != obj["bytes"]
            or p._installed_object_sha256(cold, path) != key
        ):
            raise SnapshotError("SQLite encoded object length or SHA mismatch")
        checked_bytes += obj["bytes"]
        if progress:
            progress({"stage":"checking_sqlite_encoded_objects", "completed_bytes":checked_bytes,
                      "total_bytes":total_encoded})
    proof = {
        "snapshot_id": manifest["snapshot_id"],
        "manifest_sha256": release.manifest_sha256,
        "inventory_sha256": manifest["archive"]["inventory"]["sha256"],
        "objects": len(objects),
        "verified_object_bytes": checked_bytes,
        "materialized_verified": False,
        "chunked_files_verified": 0,
    }
    if reconstruct_all or reconstruct_paths is not None:
        names = None if reconstruct_all else set(reconstruct_paths)
        reconstructed, byte_count = set(), 0
        total = (validation["counts"]["logical_bytes"] if names is None else
                 sum(row["size"] for row in entries if row["path"] in names))
        last_reported = -1

        def report():
            nonlocal last_reported
            if progress is not None and byte_count != last_reported:
                progress({"stage": "reconstructing_sqlite_blocks", "completed_bytes": byte_count,
                          "total_bytes": total, "acceptance": False})
                last_reported = byte_count

        report()
        for row in entries:
            if names is not None and row["path"] not in names:
                continue
            for raw in _file_blocks(cold, objects, row):
                byte_count += len(raw)
                if progress is not None and byte_count - last_reported >= 64 * BLOCK:
                    report()
            reconstructed.add(row["path"])
            report()
        if names is not None and reconstructed != names:
            raise SnapshotError("missing requested SQLite file")
        proof.update(
            independently_reconstructed_files=len(reconstructed),
            independently_reconstructed_bytes=byte_count,
        )
    if materialized_path is not None:
        p._verify_materialized(
            materialized_path,
            manifest,
            entries,
            progress=progress,
            file_workers=materialized_file_workers,
        )
        proof["materialized_verified"] = True
    return proof


def _basis(cold, prior):
    rows = p._load_inventory(cold, prior.manifest)
    p._validate_inventory(prior.manifest, rows)
    obj = {o["sha256"]: o for o in prior.manifest["archive"]["objects"]}
    db = next(
        (r for r in rows if r["path"] == "snapshot.sqlite3" and r["kind"] == "file"),
        None,
    )
    if not db:
        return None
    if prior.manifest["schema_version"] == SCHEMA:
        frames = {
            (f[4], min(BLOCK, r["size"] - f[0] * BLOCK)): f[1:4]
            for r in rows
            for f in r["storage"]["frames"]
        }
        return obj, db["storage"]["base"], frames, db["storage"].get("base_index")
    if db["storage"].get("kind") != "pack" or db["storage"].get("member") != db["path"]:
        return None
    return (
        obj,
        {
            "object_sha256": db["storage"]["object_sha256"],
            "member": db["path"],
            "sha256": db["sha256"],
            "bytes": db["size"],
        },
        {},
        None,
    )


def _encode(
    cold,
    source,
    entries,
    basis,
    bundle,
    *,
    guard,
    admit_growth,
    maximum=None,
    progress=None,
    retained_recovery=False,
):
    objects, base, known, authenticated_index = basis
    counters = {
        "full_frame_encoded_bytes": None if retained_recovery else 0,
        "reused_logical_bytes": 0,
        "logical_blocks": 0,
        "reused_blocks": 0,
    }
    introduced = {}
    last_growth = 0
    processed, total = 0, sum(e.size for e in entries)
    with bundle.open("xb") as output:
        for entry in entries:
            old = base if entry.path == "snapshot.sqlite3" else None
            whole, old_sha = hashlib.sha256(), hashlib.sha256()
            frames = []
            reused_base = 0
            use_index = bool(old and authenticated_index is not None)
            index = [list(x) for x in authenticated_index] if use_index else []
            with (
                p._open_source_entry(source, entry) as current,
                _base_stream(cold, objects, None if use_index else old,
                             sequential=retained_recovery, progress=progress) as legacy,
            ):
                for idx in range((entry.size + BLOCK - 1) // BLOCK):
                    count = min(BLOCK, entry.size - idx * BLOCK)
                    raw = current.read(count)
                    if len(raw) != count:
                        raise SnapshotError("frozen SQLite input became short")
                    whole.update(raw)
                    previous = legacy.read(BLOCK) if legacy else b""
                    old_sha.update(previous)
                    digest = hashlib.sha256(raw).hexdigest()
                    key = (digest, count)
                    reused = False
                    if previous:
                        index.append(
                            [
                                digest
                                if raw == previous
                                else hashlib.sha256(previous).hexdigest(),
                                None,
                            ]
                        )
                    base_match = (
                        use_index
                        and idx < len(index)
                        and index[idx][0] == digest
                        and min(BLOCK, old["bytes"] - idx * BLOCK) == count
                    )
                    if base_match or raw == previous:
                        reused_base += count
                        if not retained_recovery:
                            cost = index[idx][1] or len(zlib.compress(raw, 1))
                            index[idx][1] = cost
                        reused = True
                    elif key in known:
                        obj, off, cost = known[key]
                        frames.append([idx, obj, off, cost, digest])
                        reused = True
                    else:
                        if key not in introduced:
                            payload = zlib.compress(raw, 1)
                            if (
                                maximum is not None
                                and output.tell() + len(payload) > maximum
                            ):
                                raise FrameScratchFull(
                                    "SQLite frame bundle needs the admitted E workspace"
                                )
                            if output.tell() + len(payload) > last_growth:
                                guard()
                                credit = max(
                                    len(payload),
                                    min(32 * BLOCK, total - processed - idx * BLOCK),
                                )
                                admit_growth(credit)
                                last_growth = output.tell() + credit
                            introduced[key] = (output.tell(), len(payload))
                            output.write(payload)
                        off, cost = introduced[key]
                        frames.append([idx, None, off, cost, digest])
                    if not retained_recovery:
                        counters["full_frame_encoded_bytes"] += cost
                    counters["logical_blocks"] += 1
                    if reused:
                        counters["reused_logical_bytes"] += count
                        counters["reused_blocks"] += 1
                    if idx % 128 == 0:
                        guard()
                        if progress:
                            progress("encoding", processed + idx * BLOCK, total)
                if current.read(1):
                    raise SnapshotError("frozen SQLite input grew")
                if legacy:
                    while tail := legacy.read(BLOCK):
                        old_sha.update(tail)
                        index.append([hashlib.sha256(tail).hexdigest(), None])
                    if old_sha.hexdigest() != old["sha256"]:
                        raise SnapshotError(
                            "frozen SQLite comparison base checksum differs"
                        )
            entry.sha256 = whole.hexdigest()
            entry.storage = {
                "kind": "zlib-blocks-v1",
                "base": old if reused_base else None,
                "frames": frames,
            }
            if reused_base:
                entry.storage["base_index"] = index
            processed += entry.size
        output.flush()
        os.fsync(output.fileno())
    size = bundle.stat().st_size
    digest = p.sha256_file(bundle)
    for entry in entries:
        for frame in entry.storage["frames"]:
            if frame[1] is None:
                frame[1] = digest
    return digest, size, counters


def _logical(rows):
    return [{k: r[k] for k in ("path", "kind", "size", "mode", "sha256")} for r in rows]


def publish(
    cold,
    dataset,
    source,
    *,
    node_id,
    metadata,
    expected=None,
    consistent_state=None,
    guard=lambda: None,
    staging=None,
    admit_growth=None,
    admit_install=None,
    progress=None,
    retained_recovery=False,
    write_admission=None,
    migration_restore_waiver=None,
    journal_preparation=None,
):
    """Attempt a lossless generation at the original private publisher. None selects its normal ZIP writer."""
    if (dataset not in MEASURED and not retained_recovery) or not eligible(dataset, metadata):
        return None
    cold, source = Path(cold).absolute(), Path(source).absolute()
    if retained_recovery:
        from stockagent.data_sync.frozen_sqlite_workspace import require_recovery_publication
        require_recovery_publication(cold, dataset, source, metadata,
                                     (consistent_state or {}).get("snapshot_sha256"))
        if expected is not None or staging is not None:
            raise SnapshotError("retained SQLite recovery expects its own historical head and RAM scratch")
    if (
        source.resolve(strict=True) != source
        or cold.resolve(strict=True) != cold
        or cold.name != "private-history"
        or cold.parent.name != ".local-state"
    ):
        raise SnapshotError("private SQLite delta source or authority changed")
    marker = p._load_json(cold / "private-history.json")
    if any(
        marker.get(key) is not False
        for key in ("shared_export", "nas_export", "source_retirement")
    ):
        raise SnapshotError("SQLite delta requires its local-only private authority")
    if not (cold / "heads" / dataset).is_dir():
        return None
    guard()
    previous = p.resolve_latest_packed(cold, dataset, require_objects=False)
    node_id = p._resolve_node_id(cold, node_id)
    if previous.manifest["publisher"]["node_id"] != node_id:
        raise SnapshotError("SQLite delta writer differs from the original publisher")
    if expected and previous.manifest_sha256 != expected:
        raise SnapshotError("SQLite delta fixed head changed")
    if (
        previous.manifest.get("metadata", {}).get("source_relative")
        != metadata["source_relative"]
    ):
        raise SnapshotError("SQLite delta comparison source differs")
    donor = previous
    if expected:
        old_id = previous.manifest["archive"].get("base_snapshot_id")
        if not old_id:
            return None
        donor = p.resolve_packed_snapshot_id(
            cold, dataset, old_id, require_objects=False
        )
    if (
        not eligible(dataset, donor.manifest.get("metadata"))
        or donor.manifest["metadata"]["source_relative"] != metadata["source_relative"]
    ):
        return None
    locks = cold / ".local-state/locks"
    real = cold in p._NATIVE_IMMUTABLE_ROOTS
    if real:
        from stockagent.data_sync import (
            workspace_volume,
            packed_object_placement as placement,
        )
        from stockagent.data_sync.packed_archive_headroom import D_RESERVE_BYTES
        from shutil import disk_usage
        from stockagent.data_sync.frozen_sqlite_compaction import require_delta_readers

        try:
            require_delta_readers()
        except SnapshotError:
            if not expected and previous.manifest["schema_version"] != SCHEMA:
                return None
            raise

        def capacity(count):
            if disk_usage(placement.AUTHORITY).free < D_RESERVE_BYTES + count:
                raise FrameInstallDeferred(
                    "D capacity reserve prevents SQLite delta install"
                )

        workspace_check = workspace_volume.admit
        disk_check = capacity
    else:
        workspace_check = lambda _: None
        disk_check = lambda _: None

    def check_E(count):
        workspace_check(count)
        if admit_growth:
            admit_growth(count)

    def check_D(count):
        disk_check(count)
        if admit_install:
            admit_install(count)

    def waiting():
        if progress is not None:
            progress("waiting_D_publication_turn", 0, 0)

    # The operation owner pins the closed source. Drop the shared activity
    # and catalog fences during frame work. Exit the D locks before waiting
    # for either outer fence, including fallback and unchanged returns.
    turn = journal_preparation(waiting) if journal_preparation is not None else contextlib.nullcontext()
    with (
        turn as before_head,
        p._try_publication_lock(locks / "publish-retention-global.lock", shared=True),
        p._try_publication_lock(locks / ("publish-" + dataset + ".lock")),
    ):
        if (
            p.resolve_latest_packed(
                cold, dataset, require_objects=False
            ).manifest_sha256
            != previous.manifest_sha256
        ):
            raise SnapshotError("SQLite delta fixed head changed")
        base = _basis(cold, donor)
        if base is None:
            return None
        entries, summary = p._collect_entries(source)
        minimum = 0 if previous.manifest["schema_version"] == SCHEMA else 16 * BLOCK
        if (
            not entries
            or {x.path for x in entries} - NAMES
            or any(x.kind != "file" for x in entries)
            or not any(
                x.path == "snapshot.sqlite3" and x.size >= minimum for x in entries
            )
        ):
            if previous.manifest["schema_version"] == SCHEMA:
                raise SnapshotError("frozen SQLite logical layout changed")
            return None
        base_rows = p._load_inventory(cold, previous.manifest)
        base_objects = base[0]
        memory = False
        if real and retained_recovery:
            staging = tmpfs_stage(RAM_BUNDLE_LIMIT)
            if staging is None:
                return None
            memory = True
        elif real and staging is None:
            try:
                workspace_check(RAM_BUNDLE_LIMIT)
            except SnapshotError as error:
                if "physical/guest verification headroom" not in str(error):
                    raise
                staging = tmpfs_stage(RAM_BUNDLE_LIMIT)
                if staging is None:
                    raise
                memory = True
        scratch = staging or p._publication_staging_root(cold)
        scratch.mkdir(parents=True, mode=0o700, exist_ok=True)
        if not memory:
            check_E(BLOCK)
        with tempfile.TemporaryDirectory(
            dir=scratch, prefix="sqlite-frames-"
        ) as temporary:
            landing = Path(temporary)
            bundle = landing / "frames"
            digest, length, counters = _encode(
                cold,
                source,
                entries,
                base,
                bundle,
                guard=guard,
                admit_growth=(lambda _: None) if memory else check_E,
                maximum=RAM_BUNDLE_LIMIT if memory else None,
                progress=progress,
                retained_recovery=retained_recovery,
            )
            physical = _logical([e.inventory_row() for e in entries])
            if consistent_state is not None:
                db = next(e for e in entries if e.path == 'snapshot.sqlite3')
                if (consistent_state.get('contract') != 'sqlite_backup_api_consistent_state_v1'
                        or consistent_state.get('destination_connections_closed') is not True
                        or consistent_state.get('source_relative') != metadata['source_relative']
                        or consistent_state.get('snapshot_bytes') != db.size
                        or consistent_state.get('snapshot_sha256') != db.sha256):
                    raise SnapshotError('SQLite delta differs from the original native backup receipt')
            if expected and physical != _logical(base_rows):
                raise SnapshotError("SQLite delta original content or metadata differs")
            if previous.manifest["schema_version"] == SCHEMA and physical == _logical(
                base_rows
            ):
                if journal_preparation is not None:
                    if not callable(before_head):
                        raise SnapshotError("SQLite reuse lacks a valid catalog owner")
                    before_head()
                    if p.resolve_latest_packed(cold, dataset, require_objects=False).manifest_sha256 != previous.manifest_sha256:
                        raise SnapshotError("SQLite delta fixed head changed at reuse")
                    for entry in entries:
                        p._ensure_source_stat(source / entry.path, entry)
                    guard()
                return previous
            inv = landing / "inventory.gz"
            inventory_sha = p._write_inventory(inv, entries)
            inventory = {
                "format": p.INVENTORY_FORMAT,
                "sha256": inventory_sha,
                "bytes": inv.stat().st_size,
                "relpath": str(
                    p._object_relpath("inventories", inventory_sha, ".jsonl.gz")
                ),
            }
            # Use actual encoded bytes, including the new index, before adopting an existing ZIP history.
            standalone_cost = (previous.manifest["archive"]["stored_bytes"] if retained_recovery
                               else counters["full_frame_encoded_bytes"])
            if (
                previous.manifest["schema_version"] != SCHEMA
                and length + inventory["bytes"]
                >= standalone_cost * 0.85
            ):
                return None
            new_object = {
                "kind": "blob",
                "sha256": digest,
                "bytes": length,
                "relpath": str(p._object_relpath("blobs", digest, ".blob")),
            }
            objects = {}
            for entry in entries:
                for key, raw_bytes in reference_bytes(
                    entry.storage, entry.size
                ).items():
                    if key not in objects:
                        orig = (
                            new_object
                            if key == digest and length
                            else base_objects[key]
                        )
                        objects[key] = {**orig, "file_count": 0, "logical_bytes": 0}
                    objects[key]["file_count"] += 1
                    objects[key]["logical_bytes"] += raw_bytes
            growth = (
                inventory["bytes"]
                + sum(o["bytes"] for k, o in objects.items() if k == digest and length)
                + 64 * 1024
            )
            check_D(growth)
            new_stored = 0
            wrote = []
            for payload, obj in ([(bundle, new_object)] if length else []) + [
                (inv, inventory)
            ]:
                guard()
                target = cold / obj["relpath"]
                placed = p._read_object_path(cold, obj["relpath"])
                if placed != target:
                    if (
                        placed.stat().st_size != obj["bytes"]
                        or p._installed_object_sha256(cold, placed) != obj["sha256"]
                    ):
                        raise SnapshotError("registered SQLite frame object differs")
                    continue
                check_D(0 if target.exists() else obj["bytes"])
                reused = p._install_immutable_object(
                    cold,
                    payload,
                    target,
                    expected_sha256=obj["sha256"],
                    **({"write_admission": write_admission} if write_admission is not None else
                       {"native_reserve_bytes": D_RESERVE_BYTES} if real else {}),
                )
                if not reused:
                    wrote.append(obj["relpath"])
                    new_stored += obj["bytes"]
            now, stamp, identity = p._packed_version_identity(
                cold,
                dataset,
                node_id,
                inventory_sha,
                max_clock_skew_seconds=p.DEFAULT_MAX_CLOCK_SKEW_SECONDS,
                require_objects=False,
            )
            logical = {
                k: summary[k]
                for k in (
                    "files",
                    "directories",
                    "symlinks",
                    "logical_bytes",
                    "portable_fingerprint_sha256",
                    "omitted_files_above_maximum",
                    "omitted_bytes_above_maximum",
                )
            }
            logical.update(
                snapshot_root_name=previous.manifest["source"]["snapshot_root_name"]
                if expected
                else source.name,
                selection={"maximum_file_bytes": None, "symlinks": "included"},
                excluded_subtrees=[],
            )
            manifest = {
                "schema_version": SCHEMA,
                "dataset": dataset,
                "snapshot_id": identity,
                "published_at": p._utc_iso_from_ns(now),
                "hlc": stamp.to_dict(),
                "publisher": {"node_id": node_id},
                "metadata": dict(metadata),
                "source": logical,
                "archive": {
                    "format": FORMAT,
                    "block_bytes": BLOCK,
                    "compression": "zlib-frame-v1",
                    "compression_level": 1,
                    "inventory": inventory,
                    "objects": sorted(objects.values(), key=lambda o: o["sha256"]),
                    "object_count": len(objects),
                    "stored_bytes": sum(o["bytes"] for o in objects.values())
                    + inventory["bytes"],
                    "new_stored_bytes": new_stored,
                    "new_object_count": len(wrote),
                    "new_pack_layout": p.SOURCE_DATASET_PACK_LAYOUT,
                    "base_snapshot_id": previous.manifest["snapshot_id"],
                    "frame_statistics": counters,
                },
            }
            p._validate_manifest(manifest)
            validate_inventory(manifest, [e.inventory_row() for e in entries])
            relative = Path("manifests") / dataset / (identity + ".json")
            manifest_path = cold / relative
            head = cold / "heads" / dataset / (node_id + ".json")
            proof_path = landing / "candidate-manifest.json"
            manifest_sha = p.write_immutable_json(proof_path, manifest)
            proposed = p.ResolvedSnapshot(
                manifest=manifest,
                manifest_path=proof_path,
                manifest_sha256=manifest_sha,
                head_path=head,
            )
            defer_decode = retained_recovery
            if migration_restore_waiver and consistent_state is not None:
                from stockagent.data_sync.local_migration_window import restore_waiver
                # The immutable native SQLite observation was matched to the
                # full source SHA above. Recheck the live campaign at commit.
                defer_decode = defer_decode or restore_waiver() == migration_restore_waiver

            def report_verification(event):
                guard()
                if progress and event.get("stage") in {"checking_sqlite_encoded_objects", "reconstructing_sqlite_blocks"}:
                    progress(event["stage"], event["completed_bytes"], event["total_bytes"])

            p.verify_packed_snapshot(
                cold,
                proposed,
                reconstruct_all=not defer_decode,
                adaptive_inventory_memory=True,
                progress=report_verification,
            )
            if journal_preparation is not None:
                if not callable(before_head):
                    raise SnapshotError("SQLite publication lacks a valid catalog owner")
                # Rejoin before the final control checks and before any
                # manifest or head is made visible. Nothing in the data path
                # needs this short lease.
                before_head()
                if p.resolve_latest_packed(cold, dataset, require_objects=False).manifest_sha256 != previous.manifest_sha256:
                    raise SnapshotError("SQLite delta fixed head changed at handoff")
                if defer_decode and not retained_recovery and restore_waiver() != migration_restore_waiver:
                    raise SnapshotError("SQLite restoration scope changed before commit")
            for entry in entries:
                p._ensure_source_stat(source / entry.path, entry)
            if (
                p._collect_entries(source, retain_entries=False)[1][
                    "stability_fingerprint_sha256"
                ]
                != summary["stability_fingerprint_sha256"]
            ):
                raise SnapshotError("SQLite frozen source changed before commit")
            guard()
            p._ensure_shared_packed_directory(cold, manifest_path.parent)
            if p.write_immutable_json(manifest_path, manifest) != manifest_sha:
                raise SnapshotError("verified SQLite manifest changed at D commit")
            result = p.ResolvedSnapshot(
                manifest=manifest,
                manifest_path=manifest_path,
                manifest_sha256=manifest_sha,
                head_path=head,
            )
            p._archive_d_primary_head(cold, head)
            p.atomic_write_json(
                head,
                {
                    "schema_version": p.PACKED_HEAD_SCHEMA_VERSION,
                    "dataset": dataset,
                    "node_id": node_id,
                    "snapshot_id": identity,
                    "hlc": stamp.to_dict(),
                    "updated_at": p._utc_iso_from_ns(now),
                    "manifest_relpath": relative.as_posix(),
                    "manifest_sha256": manifest_sha,
                },
            )
    p._notify_packed_publication(
        cold,
        dataset,
        new_object_paths=tuple(wrote),
        new_manifest_paths=(relative.as_posix(),),
    )
    return result
