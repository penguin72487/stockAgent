"""Lossless recovery packs for private, quiesced paper-ledger cutovers.

Keep the live raw format and its readers. A caller holding the writer leases
may share three unchanged, unmanaged observations with its sibling candidate,
but ONLY after an independently read-back ZIP64 before-image exists elsewhere.
The old directory is then a convenience view, NOT an independent rollback.
Capacity admission, service control and financial acceptance remain the caller's.
"""
from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import zipfile

from downloader.artifact_io import atomic_write_bytes
from stockagent.data_sync.packed_snapshots import _SourceEntry, _open_source_entry, _source_stat, _write_pack

CONTRACT = "paper_ledger_lossless_recovery_pack_v1"
SPARSE_CONTRACT = "paper_ledger_sealed_prefix_recovery_pack_v2"
TAIL_BACKUP_CONTRACT = "paper_signal_fixed_base_and_tail_backup_v1"
SIGNALS = "signals.jsonl"
SIGNAL_TAIL_MEMBER = "signals-tail.jsonl"
SHARED_OBSERVATIONS = frozenset({
    "signals.jsonl", "opening_source_repair_latency.jsonl", "opening_signal_latency.jsonl",
})
# SQLite's WAL index contains host-local shared locks and read marks. Even a
# reader may change it. The database and its durable WAL remain in inventory.
BROKER_WAL_INDEX = "shioaji_simulation_execution.sqlite3-shm"
BLOCK = 8 * 1024**2
_PROGRESS_BYTES = 64 << 20


def _immutable_object(name, mode):
    path = PurePosixPath(name)
    return (len(path.parts) == 2 and path.parts[0] in {"journal_objects", "mode_snapshots"}
            and path.suffix in {".json", ".zst"} and len(path.stem) == 64
            and all(c in "0123456789abcdef" for c in path.stem) and not mode & 0o222)


def _hash(path, *, offset=0):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        stream.seek(offset)
        while block := stream.read(BLOCK):
            digest.update(block)
    return digest.hexdigest()


def _logical_signal_hash(path, *, expected_size, sealed, require_bound, restore_expected_sha256=None,
                         observe=None):
    from stockagent.live import paper_journal as journal

    snapshot = journal.JournalSnapshot(path)
    if snapshot.size != expected_size or snapshot.sealed_prefix_bytes != sealed:
        raise ValueError("restored signal archive does not match its logical range")
    digest = hashlib.sha256()
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        opened = os.fstat(fd)
        generation = journal._generation(opened)
        if (not stat.S_ISREG(opened.st_mode) or opened.st_size != expected_size
                or (require_bound and generation != snapshot.generation)):
            raise OSError("signal projection changed before recovery proof")
        journal._require_sparse_range(fd, sealed)
        def verify_chunk(block):
            digest.update(block)
            if observe is not None:
                observe(block)

        journal._check_raw_projection(path, fd, snapshot.chunks, sealed_prefix_bytes=sealed,
            observe=verify_chunk if observe is not None else digest.update)
        if (journal._generation(os.fstat(fd)) != generation or journal._generation(path.lstat()) != generation
                or journal._pointer(path) != snapshot.pointer):
            raise OSError("signal projection changed during recovery proof")
    finally:
        os.close(fd)
    content = digest.hexdigest()
    if restore_expected_sha256 is not None:
        if content != restore_expected_sha256:
            raise ValueError("restored sealed signal history differs from the original logical stream")
        if journal._generation(path.lstat()) != generation or journal._pointer(path) != snapshot.pointer:
            raise OSError("restored projection changed before its new inode binding")
        # This new private inode may now be opened by the canonical logical
        # reader. It still has NO live financial ACK or promotion permission.
        journal._write_projection_head(path, {**snapshot.pointer, "source_generation": list(generation)})
    return content


def _storage_length(entry):
    return entry["size"] - entry.get("stored_offset", 0)


def _storage_sha256(entry):
    return entry.get("stored_sha256", entry["sha256"])


def _generation_inventory(manifest):
    return {**manifest, "files": {key: {k: v for k, v in value.items() if k not in {"sha256", "stored_sha256"}}
                                 for key, value in manifest["files"].items()}}


def _file_observation(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("paper recovery member must be a regular file")
    return list(_source_stat(info))


def _before_image_identity(base):
    base = _private_root(base)
    manifest_path = base / "manifest.json"
    members = {name: _file_observation(base / name) for name in ("manifest.json", "original.zip")}
    body = manifest_path.read_bytes()
    manifest = json.loads(body)
    _validated_manifest(manifest)
    if (manifest["contract"] != CONTRACT or manifest.get("independent_archive_readback") is not True
            or SIGNALS not in manifest["files"] or members["original.zip"][2] != manifest["archive_bytes"]):
        raise ValueError("fixed backup is not a verified complete base member")
    signal = manifest["files"][SIGNALS]
    return (base, {"manifest_sha256": hashlib.sha256(body).hexdigest(),
                   "archive_sha256": manifest["archive_sha256"], "generations": members,
                   "signals": {"size": signal["size"], "sha256": signal["sha256"]}})


def _pinned_backup_files(directory, expected):
    for name, generation in expected.items():
        if _file_observation(directory / name) != generation:
            raise OSError("paper backup inputs changed during independent verification")


def verify_signal_tail_backup(base, supplement, *, manifest=None, progress=None, consume=None):
    """Stream decoded prefix + suffix in order, without the original inode.

    This verifies the complete logical signals member, not an account, order
    or fills snapshot. An optional consumer must stage its output privately
    and publish it only after this function returns a matching SHA.
    """
    base, observed = _before_image_identity(base)
    supplement = _private_root(supplement)
    durable_manifest = _file_observation(supplement / "manifest.json") if manifest is None else None
    payload = manifest if manifest is not None else json.loads((supplement / "manifest.json").read_bytes())
    if (payload.get("contract") != TAIL_BACKUP_CONTRACT
            or payload.get("base_manifest_sha256") != observed["manifest_sha256"]
            or payload.get("base_archive_sha256") != observed["archive_sha256"]
            or payload.get("prefix") != observed["signals"]
            or payload.get("tail_archive") != "signals-tail.zip"):
        raise ValueError("signal supplement is bound to another before-image")
    tail = payload["tail"]
    if (type(tail["size"]) is not int or tail["size"] <= 0
            or payload["logical_bytes"] != observed["signals"]["size"] + tail["size"]):
        raise ValueError("invalid signal recovery coverage")
    tail_file = supplement / payload["tail_archive"]
    tail_identity = _file_observation(tail_file)
    if (tail_identity[2] != payload["tail_archive_bytes"]
            or _hash(tail_file) != payload["tail_archive_sha256"]
            or _hash(base / "original.zip") != observed["archive_sha256"]):
        raise ValueError("signal recovery ZIP identity differs")
    whole, total = hashlib.sha256(), 0
    for archive_name, member, proof in (
        (base / "original.zip", SIGNALS, observed["signals"]),
        (tail_file, SIGNAL_TAIL_MEMBER, tail),
    ):
        with zipfile.ZipFile(archive_name) as archive:
            names = archive.namelist()
            if (names.count(member) != 1 or archive.getinfo(member).file_size != proof["size"]
                    or (archive_name == tail_file and names != [member])):
                raise ValueError("signal recovery ZIP has a different member set or size")
            digest, length = hashlib.sha256(), 0
            with archive.open(member) as stream:
                while block := stream.read(BLOCK):
                    digest.update(block)
                    whole.update(block)
                    length += len(block)
                    total += len(block)
                    if consume is not None:
                        consume(block)
                    if progress is not None:
                        progress({"phase": "independent_signal_restore", "completed_bytes": total,
                                  "logical_bytes": payload["logical_bytes"]})
            if length != proof["size"] or digest.hexdigest() != proof["sha256"]:
                raise ValueError("decoded signal base or tail differs")
    if total != payload["logical_bytes"] or whole.hexdigest() != payload["logical_sha256"]:
        raise ValueError("composed signal recovery differs from the original journal")
    _pinned_backup_files(base, observed["generations"])
    _pinned_backup_files(supplement, {tail_file.name: tail_identity,
                         **({"manifest.json": durable_manifest} if durable_manifest else {})})
    return {"verified_bytes": total, "logical_sha256": whole.hexdigest(),
            "restorable_without_original_signal_inode": True, "financial_commit_acknowledged": False}


def prepare_signal_tail_backup(source, base, destination, *, source_proof, base_proof, progress=None):
    """Pack only the proven appended suffix of an older, inactive journal.

    The caller admits capacity and supplies both complete, independently
    acquired checks: the physical source SHA and the original backup readback.
    Fresh file generations, prefix equivalence and independent composed-byte
    readback remain required. Never alter the before-image or source.
    """
    from stockagent.live.paper_journal import managed

    source, destination = Path(source), Path(destination)
    base, identity = _before_image_identity(base)
    _private_root(destination.parent)
    source_generation = _file_observation(source)
    prefix = identity["signals"]
    if (source.name != SIGNALS or source.resolve(strict=True) != source or managed(source)
            or destination == base or base in destination.parents
            or base_proof.get("contract") != "paper_base_archive_fresh_full_readback_v1"
            or base_proof.get("archive_directory") != str(base)
            or any(base_proof.get(key) != value for key, value in identity.items())
            or source_proof.get("contract") != "paper_prior_signal_original_sha_readonly_v1"
            or source_proof.get("source") != str(source)
            or source_proof.get("source_generation") != source_generation
            or source_proof.get("manifest_sha256") != identity["manifest_sha256"]
            or source_proof.get("observed_prefix_sha256") != prefix["sha256"]
            or source_proof.get("prefix_size") != prefix["size"]
            or source_proof.get("retained_source_size") != source_generation[2]):
        raise ValueError("independent proofs do not bind this exact original, prior image and common prefix")
    growth = source_generation[2] - prefix["size"]
    if not 0 < growth == source_proof.get("tail_bytes"):
        raise ValueError("no exact appended suffix to protect")
    destination.mkdir(mode=0o700)
    entry = _SourceEntry(path=SIGNAL_TAIL_MEMBER, kind="file", mode=0o600, size=growth,
                         source_stat=tuple(source_generation), sha256=source_proof["tail_sha256"], read_path=source)

    @contextmanager
    def open_suffix(root, member):
        with _open_source_entry(root, member) as stream:
            stream.seek(prefix["size"])
            yield stream

    pack = destination / "signals-tail.zip"
    digest = _write_pack(source.parent, [entry], pack, compression_level=1, read_member=open_suffix)
    os.chmod(pack, 0o600)
    with pack.open("rb") as handle:
        os.fsync(handle.fileno())
    receipt = {"contract": TAIL_BACKUP_CONTRACT, "source": str(source), "source_generation": source_generation,
               "base": str(base), "base_manifest_sha256": identity["manifest_sha256"],
               "base_archive_sha256": identity["archive_sha256"], "prefix": prefix,
               "tail": {"size": growth, "sha256": entry.sha256}, "tail_archive": pack.name,
               "tail_archive_bytes": pack.stat().st_size, "tail_archive_sha256": digest or _hash(pack),
               "logical_bytes": source_generation[2], "logical_sha256": source_proof["logical_sha256"]}
    if _file_observation(source) != source_generation:
        raise OSError("original signal generation changed after tail capture")
    proof = verify_signal_tail_backup(base, destination, manifest=receipt, progress=progress)
    if _file_observation(source) != source_generation:
        raise OSError("original signal generation changed during composed readback")
    receipt.update(independent_signal_restore=proof, retirement_authorized=False)
    atomic_write_bytes(destination / "manifest.json", json.dumps(receipt, allow_nan=False).encode(),
                       durable=True, mode=0o600)
    return receipt


def _private_root(path):
    path = Path(path)
    if path.resolve(strict=True) != path or not path.is_dir():
        raise ValueError("recovery directory must be an existing unredirected directory")
    if path.stat().st_uid != os.geteuid() or path.stat().st_mode & 0o022:
        raise ValueError("recovery directory has an untrusted owner or permissions")
    return path


def _ignored_root_name(name):
    # Match the canonical close clone's existing volatile/root-lock exclusions.
    return (name.startswith(".") or name.startswith("state.json.tmp.")
            or name in {"quote_broker", BROKER_WAL_INDEX})


def inventory(root):
    from stockagent.live.paper_journal import managed, sealed_projection_bytes
    root = _private_root(root)
    files, directories = {}, {}
    for parent, names, members in os.walk(root, followlinks=False):
        parent = Path(parent)
        if parent == root:
            names[:] = [n for n in names if not _ignored_root_name(n)]
            members = [n for n in members if not _ignored_root_name(n)]
        for name in names + members:
            path = parent / name
            info = path.lstat()
            key = path.relative_to(root).as_posix()
            if stat.S_ISDIR(info.st_mode):
                directories[key] = {"mode": stat.S_IMODE(info.st_mode), "mtime_ns": info.st_mtime_ns}
            elif stat.S_ISREG(info.st_mode):
                files[key] = {"size": info.st_size, "mode": stat.S_IMODE(info.st_mode),
                              "mtime_ns": info.st_mtime_ns, "generation": list(_source_stat(info))}
                if key == SIGNALS and (sealed := sealed_projection_bytes(path)):
                    files[key]["stored_offset"] = sealed
            else:
                raise ValueError(f"recovery member is not a regular file/directory: {key}")
    shareable = sorted(k for k, f in files.items() if _immutable_object(k, f["mode"])
                       or (k in SHARED_OBSERVATIONS and not managed(root / k)))
    return {"source": str(root), "files": files, "directories": directories,
            "logical_bytes": sum(f["size"] for f in files.values()),
            "stored_bytes": sum(_storage_length(f) for f in files.values()),
            "shareable_files": shareable, "shared_bytes": sum(files[k]["size"] for k in shareable)}


def _same_inventory(root, expected):
    current = inventory(root)
    # Directory mtimes are not financial evidence; a new/removed member is.
    files = {name: entry for name, entry in expected["files"].items() if name != BROKER_WAL_INDEX}
    if current["files"] != files or current["directories"].keys() != expected["directories"].keys():
        raise OSError("paper source changed during recovery preparation")


def recovery_growth_bounds(observation, *, allocation_unit):
    """Upper bounds for the compact pack and clone, not logical ledger length."""
    if type(allocation_unit) is not int or allocation_unit <= 0:
        raise ValueError("recovery allocation unit must be positive")
    files = observation["files"]
    shared = set(observation["shareable_files"])
    if not shared <= files.keys() or any(files[key].get("stored_offset") for key in shared):
        raise ValueError("unverified compact recovery shareable inventory")
    copy_bytes, data_bytes, headers = 0, 0, 0
    for name, entry in files.items():
        size = _storage_length(entry)
        if size < 0:
            raise ValueError("negative compact recovery member length")
        data_bytes += size
        # Local/central ZIP64 headers, both names, deflate block overhead,
        # inventory/digest JSON and a filesystem allocation per member.
        headers += 1024 + 10 * len(name.encode("utf-8"))
        if name not in shared:
            # A hole ending inside a filesystem block shares that block with
            # the first byte written. Do not omit it in the physical bound.
            offset = entry.get("stored_offset", 0)
            if size:
                copy_bytes += ((entry["size"] + allocation_unit - 1) // allocation_unit
                               - offset // allocation_unit) * allocation_unit
    if data_bytes != observation["stored_bytes"]:
        raise ValueError("compact recovery stored inventory changed")
    directory_bytes = sum(1024 + 10 * len(name.encode("utf-8")) for name in observation["directories"])
    # Use the same conservative deflate expansion allowance as the packer
    # and retain room for its sidecar manifest and new directory metadata.
    return {
        "archive_bytes": data_bytes + data_bytes // 10 + headers + directory_bytes + (1 << 30),
        "clone_bytes": copy_bytes + (len(files) + len(observation["directories"])) * allocation_unit + (1 << 30),
        "stored_bytes": data_bytes,
    }


def prepare_archive(root, destination, *, progress=None, expected_observation=None, fixed_signal_capture=None):
    """Caller admits worst-case capacity first. No live/source bytes are changed."""
    root, destination = _private_root(root), Path(destination)
    _private_root(destination.parent)
    if destination == root or root in destination.parents:
        raise ValueError("recovery archive must not be inside its source")
    before = inventory(root)
    if expected_observation is not None and (
            expected_observation["source"] != str(root) or before["files"] != expected_observation["files"]
            or before["directories"].keys() != expected_observation["directories"].keys()):
        raise OSError("paper recovery inventory changed after capacity admission")
    destination.mkdir(mode=0o700)  # never overwrite/reuse an unverified partial
    thin = before["files"].get(SIGNALS, {}).get("stored_offset", 0)
    if thin:
        signal = before["files"][SIGNALS]
        if fixed_signal_capture is None:
            signal["sha256"] = _logical_signal_hash(root / SIGNALS, expected_size=signal["size"],
                                                     sealed=thin, require_bound=True)
        else:
            from stockagent.live import paper_journal as journal

            origin = fixed_signal_capture["source_pointers"][SIGNALS]
            canonical = {**origin,"source_generation":signal["generation"],"sealed_prefix_bytes":thin}
            digest = fixed_signal_capture.get("signal_logical_sha256")
            if (fixed_signal_capture.get("contract") != "fixed_committed_paper_restore_v1"
                    or fixed_signal_capture.get("staged") != str(root) or thin != signal["size"]
                    or fixed_signal_capture["fence"]["journals"][SIGNALS] != origin["source_generation"]
                    or journal._pointer(root / SIGNALS) != canonical
                    or not isinstance(digest,str) or len(digest)!=64 or any(c not in "0123456789abcdef" for c in digest)):
                raise ValueError("fixed capture does not authenticate the detached signal head")
            # The original raw/CAS stream was already hashed under the
            # source ACK. The independent D restore still recomputes every
            # logical byte. Do not decode the same local snapshot twice.
            signal["sha256"] = digest
    elif fixed_signal_capture is not None:
        raise ValueError("fixed signal capture needs an entirely detached sparse projection")
    entries = [_SourceEntry(path=k, kind="file", mode=f["mode"], size=_storage_length(f),
                            source_stat=tuple(f["generation"]))
               for k, f in sorted(before["files"].items())]
    pack = destination / "original.zip"
    completed = 0
    active = None
    inflight = 0

    def report_block(size):
        nonlocal inflight
        if active is None or active.size <= _PROGRESS_BYTES:
            return
        previous, inflight = inflight, inflight + size
        if inflight < active.size and previous // _PROGRESS_BYTES != inflight // _PROGRESS_BYTES:
            progress({"phase":"packing", "completed_bytes":completed, "member_bytes":inflight,
                      "member_size":active.size, "logical_bytes":before["stored_bytes"],
                      "total_ledger_bytes":before["logical_bytes"], "path":active.path})

    def accepted(entry):
        nonlocal completed
        key = "stored_sha256" if thin and entry.path == SIGNALS else "sha256"
        before["files"][entry.path][key] = entry.sha256
        if _immutable_object(entry.path, entry.mode) and PurePosixPath(entry.path).stem != entry.sha256:
            raise ValueError("immutable recovery object address differs from complete bytes")
        completed += entry.size
        if progress is not None:
            progress({"phase": "packing", "completed_bytes": completed,
                      "logical_bytes": before["stored_bytes"], "total_ledger_bytes": before["logical_bytes"],
                      "path": entry.path})

    @contextmanager
    def open_member(source, entry):
        nonlocal active, inflight
        active, inflight = entry, 0
        with _open_source_entry(source, entry) as stream:
            if entry.path == SIGNALS:
                stream.seek(thin)
            yield stream

    digest = _write_pack(root, entries, pack, compression_level=1, on_entry=accepted,
                         **({"read_member": open_member} if thin or progress is not None else {}),
                         **({"on_read": report_block} if progress is not None else {}))
    os.chmod(pack, 0o600)
    with pack.open("rb") as stream:
        os.fsync(stream.fileno())
    # sha256 annotations are not part of the observed filesystem inventory.
    observation = _generation_inventory(before)
    _same_inventory(root, observation)
    manifest = {"contract": SPARSE_CONTRACT if thin else CONTRACT, **before, "archive": pack.name,
                "archive_sha256": digest or _hash(pack), "archive_bytes": pack.stat().st_size,
                "independent_archive_readback": False, "raw_format_changed": False,
                "original_data_deleted": False}
    verify_archive(destination, manifest, progress=progress)
    _same_inventory(root, observation)
    manifest["independent_archive_readback"] = True
    atomic_write_bytes(destination / "manifest.json",
                       json.dumps(manifest, ensure_ascii=False, allow_nan=False).encode(), durable=True, mode=0o600)
    return manifest


def _validated_manifest(manifest):
    if manifest.get("contract") not in (CONTRACT, SPARSE_CONTRACT) or manifest.get("archive") != "original.zip":
        raise ValueError("unsupported paper recovery archive")
    thin = manifest["contract"] == SPARSE_CONTRACT
    for key, entry in manifest["files"].items():
        path = PurePosixPath(key)
        if path.is_absolute() or ".." in path.parts or str(path) != key or not path.parts:
            raise ValueError("unsafe paper recovery member path")
        if type(entry.get("size")) is not int or entry["size"] < 0:
            raise ValueError("invalid recovery member size")
        has_range = "stored_offset" in entry or "stored_sha256" in entry
        if has_range != (thin and key == SIGNALS):
            raise ValueError("unexpected sparse recovery member")
        if has_range and (type(entry.get("stored_offset")) is not int
                or not 0 < entry["stored_offset"] <= entry["size"]
                or not isinstance(entry.get("stored_sha256"), str) or len(entry["stored_sha256"]) != 64):
            raise ValueError("invalid sparse recovery member range")
    if thin and (SIGNALS not in manifest["files"] or
            manifest.get("stored_bytes") != sum(_storage_length(entry) for entry in manifest["files"].values())):
        raise ValueError("sparse recovery inventory is incomplete")
    for key in manifest["directories"]:
        path = PurePosixPath(key)
        if path.is_absolute() or ".." in path.parts or str(path) != key or not path.parts:
            raise ValueError("unsafe paper recovery directory path")


def verify_archive(destination, manifest=None, *, progress=None):
    destination = _private_root(destination)
    manifest = manifest or json.loads((destination / "manifest.json").read_bytes())
    return verify_archive_file(destination / "original.zip", manifest, progress=progress)


def _authenticated_archive(pack, manifest):
    _validated_manifest(manifest)
    pack = Path(pack)
    if pack.resolve(strict=True) != pack or not stat.S_ISREG(pack.lstat().st_mode):
        raise ValueError("paper recovery pack is not an unredirected regular file")
    generation = _source_stat(pack.lstat())
    if (pack.is_symlink() or generation[2] != manifest["archive_bytes"]
            or _hash(pack) != manifest["archive_sha256"] or _source_stat(pack.lstat()) != generation):
        raise ValueError("paper recovery pack identity differs")
    return generation


def _archive_members(archive, manifest):
    # The manifest map order follows source discovery, not physical ZIP order.
    # A checked header set is required before writing any archive member.
    members = sorted(archive.infolist(), key=lambda member: member.header_offset)
    names = [member.filename for member in members]
    if len(names) != len(set(names)) or set(names) != set(manifest["files"]):
        raise ValueError("paper recovery pack member set differs")
    if any(member.file_size != _storage_length(manifest["files"][member.filename]) for member in members):
        raise ValueError("paper recovery member size differs")
    return members


def verify_archive_file(pack, manifest, *, progress=None):
    """Decode an exact paper envelope at its immutable CAS path as well."""
    pack = Path(pack)
    generation = _authenticated_archive(pack, manifest)
    total = 0
    with zipfile.ZipFile(pack) as archive:
        members = _archive_members(archive, manifest)
        for member in members:
            name = member.filename
            expected = manifest["files"][name]
            digest, size = hashlib.sha256(), 0
            with archive.open(member) as stream:
                while block := stream.read(BLOCK):
                    digest.update(block)
                    previous = size
                    size += len(block)
                    # Do not count a partial member as verified until its hash matches.
                    if (progress is not None and size < member.file_size
                            and previous // _PROGRESS_BYTES != size // _PROGRESS_BYTES):
                        progress({"phase":"independent_readback", "completed_bytes":total,
                                  "member_bytes":size, "member_size":member.file_size, "path":name,
                                  "logical_bytes":manifest.get("stored_bytes",manifest["logical_bytes"])})
            if size != _storage_length(expected) or digest.hexdigest() != _storage_sha256(expected):
                raise ValueError(f"paper recovery member hash differs: {name}")
            total += size
            if progress is not None:
                progress({"phase": "independent_readback", "completed_bytes": total,
                          "logical_bytes": manifest.get("stored_bytes", manifest["logical_bytes"]), "path": name})
    if (total != manifest.get("stored_bytes", manifest["logical_bytes"])
            or _source_stat(pack.lstat()) != generation):
        raise ValueError("paper recovery logical size differs")
    return {"verified_files": len(members), "verified_bytes": total, "logical_bytes": manifest["logical_bytes"]}


def _unpack_resume_members(target, manifest):
    """Only adopt ordinary members in the exact private unpack namespace."""
    _private_root(target)
    device = target.stat().st_dev
    members = set()

    def fail(error):
        raise error

    for parent, directories, files in os.walk(target, followlinks=False, onerror=fail):
        for names, expected, is_dir in ((directories, manifest["directories"], True),
                                        (files, manifest["files"], False)):
            for name in names:
                path = Path(parent) / name
                relative = path.relative_to(target).as_posix()
                info = path.lstat()
                if (relative not in expected or info.st_dev != device or info.st_uid != os.geteuid()
                        or (is_dir and (not stat.S_ISDIR(info.st_mode) or info.st_mode & 0o022))
                        or (not is_dir and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1))):
                    raise ValueError(f"unexpected or aliased member in partial paper restore: {relative}")
                if not is_dir:
                    members.add(relative)
    return members


def _sync_restored_member(path, expected, *, durable=True):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_size != expected["size"]):
            raise ValueError(f"restored paper member differs: {path.name}")
        stream.seek(expected.get("stored_offset", 0))
        digest = hashlib.sha256()
        while block := stream.read(BLOCK):
            digest.update(block)
        if (digest.hexdigest() != _storage_sha256(expected) or _source_stat(os.fstat(fd)) != _source_stat(info)
                or _source_stat(path.lstat()) != _source_stat(info)):
            raise ValueError(f"restored paper member differs: {path.name}")
        if stat.S_IMODE(info.st_mode) != expected["mode"]:
            os.fchmod(fd, expected["mode"])
        os.utime(fd, ns=(expected["mtime_ns"], expected["mtime_ns"]))
        if durable:
            os.fsync(fd)


def restore_archive(destination, target, *, observe_signal=None, resume_unpack=False, workers=1, progress=None):
    """Restore source bytes in a NEW private root. Runtime rebind is separate.

    Caller admits the complete uncompressed size. This never overwrites a live
    ledger; immutable journal/projection generations need ordinary revalidation
    before a restored root can be run or promoted. An optional observer of the
    decoded sparse signal must stage its output privately until verification
    of the entire archive and its logical journal has succeeded. A caller
    holding the exclusive private-output owner may resume an interrupted raw
    unpack (not a rebound tree). Existing members are read back and synced;
    no incomplete, unknown or corrupt member is accepted or overwritten.
    """
    destination = _private_root(destination)
    manifest = json.loads((destination / "manifest.json").read_bytes())
    return restore_archive_file(destination / "original.zip", manifest, target, observe_signal=observe_signal,
        resume_unpack=resume_unpack, workers=workers, progress=progress)


def restore_archive_file(pack, manifest, target, *, observe_signal=None, resume_unpack=False, workers=1,
                         progress=None, filesystem_commit=False):
    """Restore directly from a fixed carrier, without a second ZIP copy.

    The private Linux filesystem-commit path authenticates the complete
    compressed body and checks every decoded target member (including resumed
    members). It does not decompress the carrier once merely to repeat that
    same check during extraction. Success still requires a durability barrier
    for the whole target filesystem after directories and the sparse journal
    independently validate. A partial tree is not a recovery receipt.
    """
    pack, target = Path(pack), Path(target)
    if observe_signal is not None and manifest.get("contract") != SPARSE_CONTRACT:
        raise ValueError("logical signal observer requires a sparse signal archive")
    if type(workers) is not int or not 1 <= workers <= 8:
        raise ValueError("paper restore concurrency must be an integer between 1 and 8")
    if filesystem_commit:
        pack_generation = _authenticated_archive(pack, manifest)
    else:
        pack_generation = _source_stat(pack.lstat())
        verify_archive_file(pack, manifest, progress=progress)
    if _source_stat(pack.lstat()) != pack_generation:
        raise OSError("paper recovery pack changed before independent restore")
    _private_root(target.parent)
    if resume_unpack:
        existing = _unpack_resume_members(target, manifest)
    else:
        target.mkdir(mode=0o700)
        existing = set()
    pool = ThreadPoolExecutor(max_workers=workers) if workers > 1 else nullcontext()
    pending = deque()
    verified = 0
    total = len(manifest["files"])

    def advanced():
        nonlocal verified
        verified += 1
        if progress is not None and (verified % 2048 == 0 or verified == total):
            progress({"phase": "sync_and_verify_unpacked_members", "files": verified, "total_files": total,
                      "resumed_members": len(existing), "filesystem_commit_pending": filesystem_commit})

    with zipfile.ZipFile(pack) as archive, pool as executor:
        members = _archive_members(archive, manifest)
        for key in sorted(manifest["directories"], key=lambda k: (len(PurePosixPath(k).parts), k)):
            (target / key).mkdir(mode=0o700, parents=True, exist_ok=True)
        # Original ZIP order avoids one seek per member on HDD and is
        # independent of filesystem discovery order in the manifest.
        for member in members:
            key, expected = member.filename, manifest["files"][member.filename]
            path = target / key
            if key not in existing:
                with archive.open(member) as source, path.open("xb") as output:
                    offset = expected.get("stored_offset", 0)
                    output.seek(offset)
                    shutil.copyfileobj(source, output, length=BLOCK)
                    if offset:
                        output.truncate(expected["size"])
            if executor is None:
                _sync_restored_member(path, expected, durable=not filesystem_commit)
                advanced()
            else:
                pending.append(executor.submit(_sync_restored_member, path, expected, durable=not filesystem_commit))
                if len(pending) >= workers:
                    pending.popleft().result()
                    advanced()
        while pending:
            pending.popleft().result()
            advanced()
    if manifest["contract"] == SPARSE_CONTRACT:
        expected = manifest["files"][SIGNALS]
        logical_read = 0
        if progress is not None:
            progress({"phase": "decode_restored_logical_signal", "bytes": 0, "total_bytes": expected["size"]})

        def observe(block):
            nonlocal logical_read
            logical_read += len(block)
            if observe_signal is not None:
                observe_signal(block)
            if progress is not None and logical_read // (1024**3) != (logical_read - len(block)) // (1024**3):
                progress({"phase": "decode_restored_logical_signal", "bytes": logical_read,
                          "total_bytes": expected["size"]})

        _logical_signal_hash(target / SIGNALS, expected_size=expected["size"], sealed=expected["stored_offset"],
            require_bound=False, restore_expected_sha256=expected["sha256"],
            observe=observe if observe_signal is not None or progress is not None else None)
    for key, expected in sorted(manifest["directories"].items(), reverse=True):
        os.chmod(target / key, expected["mode"])
        os.utime(target / key, ns=(expected["mtime_ns"], expected["mtime_ns"]))
    if filesystem_commit:
        from stockagent.data_sync.workspace_relocation import sync_filesystem

        if progress is not None:
            progress({"phase":"restore_filesystem_durability", "files":verified, "total_files":total})
        sync_filesystem(target)
    if _source_stat(pack.lstat()) != pack_generation:
        raise OSError("D recovery carrier changed during the independent restore")
    return {"status": "source_bytes_restored_runtime_rebind_required", "verified_files": len(manifest["files"]),
            "verified_bytes": manifest["logical_bytes"], "target": str(target),
            "durability": "completed_private_filesystem_sync" if filesystem_commit else "member_fsync"}


def rebind_fixed_restore(root, manifest, original_pointers):
    """Complete a verified fixed restore using only its D-backed head identities."""
    from stockagent.live import paper_journal as journal

    root = _private_root(root)
    if manifest.get("contract") != SPARSE_CONTRACT or manifest.get("independent_archive_readback") is not True:
        raise ValueError("fixed journal rebind needs a verified sealed-prefix archive")
    plans, result = [], {}
    actual_names = {name for name in journal.FILENAMES if journal.managed(root / name)}
    if actual_names != original_pointers.keys():
        raise ValueError("independent restore lost an original journal head")
    for name, original in original_pointers.items():
        path = root / name
        snapshot = journal.JournalSnapshot(path)
        generation = journal._generation(path.lstat())
        if name == SIGNALS:
            expected_seal = manifest["files"][name]["stored_offset"]
            if snapshot.pointer != {**original, "source_generation":list(generation),
                                    "sealed_prefix_bytes":expected_seal} or expected_seal != snapshot.size:
                raise ValueError("restored signal pointer is not the original exact head")
            # restore_archive_file already independently decoded and hashed
            # the entire signal stream after binding this physical inode.
        else:
            comparable = {key:value for key,value in snapshot.pointer.items() if key!="source_generation"}
            if comparable != {key:value for key,value in original.items() if key!="source_generation"}:
                raise ValueError("restored mutable journal pointer differs from its D capture")
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as raw:
                if journal._generation(os.fstat(raw.fileno())) != generation:
                    raise OSError("restored paper journal changed before rebind")
                journal._check_raw_projection(path, raw.fileno(), snapshot.chunks,
                                              sealed_prefix_bytes=snapshot.sealed_prefix_bytes)
                if journal._generation(os.fstat(raw.fileno())) != generation:
                    raise OSError("restored paper journal changed during rebind")
            plans.append((path,snapshot.pointer,generation))
        result[name] = {"head_sha256":snapshot.head["sha256"], "logical_bytes":snapshot.size,
                        "target_generation":list(generation)}
    for path,pointer,generation in plans:
        if journal._pointer(path) != pointer or journal._generation(path.lstat()) != generation:
            raise OSError("restored journal changed before exact head publication")
        journal._write_projection_head(path,{**pointer,"source_generation":list(generation)})
    return result


def clone_candidate(root, target, manifest, *, verified_detached_signal=None, progress=None):
    """Only for this close's known write set, while both source writers are held.

    A previously decoded independent D image may authorize a sparse signal
    projection. All shared members then have to match their D-backed hashes;
    the writable journals are always separate inodes.
    """
    from stockagent.live import paper_journal as journal
    root, target = _private_root(root), Path(target)
    if target == root or root in target.parents or target.exists() or target.is_symlink():
        raise ValueError("paper candidate must be a new external sibling")
    if manifest.get("independent_archive_readback") is not True or manifest.get("source") != str(root):
        raise ValueError("space-efficient clone needs a verified independent before-image")
    expected = _generation_inventory(manifest)
    _same_inventory(root, expected)
    if verified_detached_signal is not None:
        signal = manifest["files"][SIGNALS]
        if (journal._pointer(root / SIGNALS) != verified_detached_signal
                or verified_detached_signal.get("source_generation") != signal["generation"]
                or journal.JournalSnapshot(root / SIGNALS).size != signal["size"]):
            raise ValueError("the independently decoded signal head is no longer current")
    shared, copied, count = {}, 0, 0

    def copy_file(source, destination):
        nonlocal copied, count
        source, destination = Path(source), Path(destination)
        name = source.relative_to(root).as_posix()
        proof = manifest["files"][name]
        if list(_source_stat(source.lstat())) != proof["generation"]:
            raise OSError("paper source changed before clone copy")
        if name == SIGNALS and verified_detached_signal is not None:
            with destination.open("xb") as copy:
                copy.truncate(proof["size"])
            shutil.copystat(source, destination, follow_symlinks=False)
        elif (_immutable_object(name, proof["mode"])
                or (name in SHARED_OBSERVATIONS and not journal.managed(source))):
            if _immutable_object(name, proof["mode"]) and source.stem != proof["sha256"]:
                raise ValueError("immutable clone object is not content-addressed")
            if verified_detached_signal is not None and (
                    _hash(source) != proof["sha256"] or list(_source_stat(source.lstat())) != proof["generation"]):
                raise ValueError(f"shared rollback member differs from independent D: {name}")
            os.link(source, destination, follow_symlinks=False)
            generation = list(_source_stat(source.lstat()))
            # Creating a hardlink changes ctime, not any byte, size or mtime.
            if generation[:4] != proof["generation"][:4] or _source_stat(destination.lstat()) != tuple(generation):
                raise OSError("shared observation changed during clone link")
            shared[name] = generation
        else:
            offset = proof.get("stored_offset", 0)
            if offset:
                entry = _SourceEntry(path=name, kind="file", mode=proof["mode"], size=proof["size"],
                                     source_stat=tuple(proof["generation"]))
                with _open_source_entry(root, entry) as raw, destination.open("xb") as copy:
                    raw.seek(offset)
                    copy.seek(offset)
                    shutil.copyfileobj(raw, copy, length=BLOCK)
                    copy.truncate(proof["size"])
                shutil.copystat(source, destination, follow_symlinks=False)
            else:
                shutil.copy2(source, destination, follow_symlinks=False)
            if (_hash(destination, offset=offset) != _storage_sha256(proof)
                    or list(_source_stat(source.lstat())) != proof["generation"]):
                raise OSError("copied paper member differs from original archive")
            copied += _storage_length(proof)
        count += 1
        if progress is not None and count % 8192 == 0:
            progress({"phase":"clone_canonical_recovery_members","files":count,"physically_copied_bytes":copied})
        return str(destination)

    shutil.copytree(root, target, copy_function=copy_file,
                    ignore=lambda directory, names: {n for n in names
                        if Path(directory) == root and _ignored_root_name(n)})
    if verified_detached_signal is not None:
        if (journal._pointer(root/SIGNALS) != verified_detached_signal
                or list(_source_stat((root/SIGNALS).lstat())) != signal["generation"]):
            raise OSError("live signal generation moved during compact adoption")
        projected = target / SIGNALS
        journal._write_projection_head(projected, {**verified_detached_signal,
            "source_generation":list(_source_stat(projected.lstat())), "sealed_prefix_bytes":signal["size"]})
    return {"shared_generations": shared, "physical_copy_bytes": copied,
            "shared_bytes": sum(manifest["files"][n]["size"] for n in shared),
            "rollback_directory_is_independent": False,
            "signal_detached_from_verified_D":verified_detached_signal is not None}


def validate_shared_observations(root, target, proof):
    for name, generation in proof["shared_generations"].items():
        if (list(_source_stat((Path(root) / name).lstat())) != generation
                or list(_source_stat((Path(target) / name).lstat())) != generation):
            raise OSError("close operation unexpectedly changed a shared observation")
