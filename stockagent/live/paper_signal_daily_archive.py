"""Bounded, private recovery deltas for the already managed paper signal journal."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import tempfile
import zipfile

from downloader.artifact_io import atomic_write_json
from stockagent.live import paper_journal as journal

CONTRACT = "paper_closed_signal_archive_delta_v1"
PACK = "objects.zip"
RECEIPT = "manifest.json"


def generation(path):
    info = path.lstat()
    if not path.is_file() or path.is_symlink():
        raise ValueError("archive member must be a regular non-redirected file")
    return list(journal._generation(info))


def _open_member(archive, reference, suffix):
    name = reference["sha256"] + suffix
    if archive.getinfo(name).file_size != reference["size_bytes"]:
        raise OSError("recovery object encoded size does not match its reference")
    body = archive.read(name)
    if hashlib.sha256(body).hexdigest() != reference["sha256"]:
        raise OSError("recovery object encoded digest differs")
    return body


def _node_references(node):
    for chunk in node["chunks"]:
        yield ({key: chunk[key] for key in ("sha256", "size_bytes")}, chunk)


def _digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_delta(directory, previous, *, consume=None):
    """Restore just this range from the E pack, with no live source path needed."""
    directory = Path(directory)
    pack, manifest = directory / PACK, directory / RECEIPT
    identity = {item: generation(item) for item in (pack, manifest)}
    manifest_bytes = manifest.read_bytes()
    value = json.loads(manifest_bytes)
    if (value.get("contract") != CONTRACT or value.get("parent") != previous
            or value.get("archive_bytes") != identity[pack][2] or value.get("archive_sha256") != _digest(pack)
            or not journal._reference(value.get("head")) or not isinstance(value.get("nodes"), list)
            or not 0 < len(value["nodes"]) <= journal.MAX_NODES):
        raise ValueError("archive delta is not the expected successor")
    parent = previous["head"]
    offset, names, raw_sha = previous["bytes"], set(), hashlib.sha256()
    import pyarrow as pa

    with zipfile.ZipFile(pack) as archive:
        listed = archive.namelist()
        if len(listed) != len(set(listed)):
            raise OSError("archive contains duplicate object entries")
        for reference in value["nodes"]:
            if not journal._reference(reference):
                raise ValueError("invalid archive node reference")
            node = json.loads(_open_member(archive, reference, ".json"))
            names.add(reference["sha256"] + ".json")
            if (node.get("contract") != journal.CONTRACT or node.get("operation") != "append"
                    or node.get("parent") != parent or node.get("epoch") != previous["epoch"]
                    or node.get("base_size") != offset or not isinstance(node.get("chunks"), list)):
                raise ValueError("archive nodes are not an exact append to the previous recoverable head")
            for encoded_reference, chunk in _node_references(node):
                if (not journal._reference(encoded_reference, maximum=journal.MAX_ENCODED_CHUNK_BYTES)
                        or type(chunk["raw_size_bytes"]) is not int
                        or not 0 < chunk["raw_size_bytes"] <= journal.CHUNK_BYTES):
                    raise ValueError("invalid archive chunk length")
                encoded = _open_member(archive, encoded_reference, ".zst")
                names.add(encoded_reference["sha256"] + ".zst")
                raw = pa.decompress(encoded, decompressed_size=chunk["raw_size_bytes"], codec="zstd", asbytes=True)
                if len(raw) != chunk["raw_size_bytes"] or hashlib.sha256(raw).hexdigest() != chunk["raw_sha256"]:
                    raise OSError("independently decoded journal chunk differs")
                raw_sha.update(raw)
                if consume is not None:
                    consume(offset, raw)
                offset += len(raw)
            if offset != node.get("size_bytes"):
                raise OSError("archive node range is not contiguous")
            parent = reference
        if set(listed) != names:
            raise OSError("archive object inventory is not exact")
    if (parent != value["head"] or offset != value["bytes"] or offset <= previous["bytes"]
            or any(generation(item) != pinned for item, pinned in identity.items())):
        raise OSError("archive delta size, head or file generations changed")
    return {"contract": CONTRACT, "bytes": offset, "head": parent, "epoch": previous["epoch"],
            "verified_new_bytes": offset - previous["bytes"], "decoded_sha256": raw_sha.hexdigest(),
            "archive_bytes": identity[pack][2], "archive": str(pack), "manifest": str(manifest),
            "archive_generation": identity[pack], "manifest_generation": identity[manifest],
            "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(), "readback_without_live_source": True}


def archive_delta(path, destination, previous, *, pointer):
    """Copy encoded CAS only for new node(s), then compare E's decoded range to C's hot bytes."""
    path, destination = Path(path), Path(destination)
    source = pointer["source_generation"]
    if (path.name != journal.SPARSE_JOURNAL or journal._pointer(path) != pointer or generation(path) != source
            or source[2] <= previous["bytes"] or previous["bytes"] < pointer.get("sealed_prefix_bytes", 0)
            or destination.parent.resolve(strict=True) != destination.parent
            or destination.parent.stat().st_dev == path.stat().st_dev):
        raise ValueError("independent backup and exact unsealed committed append are required")
    if destination.exists() or destination.is_symlink():
        if not destination.is_dir() or destination.is_symlink():
            raise ValueError("archive destination is redirected")
        work = destination
    else:
        work = Path(tempfile.mkdtemp(prefix=".pending-signal-delta-", dir=destination.parent))
        current, offset, chain = pointer["head"], source[2], []
        with journal._objects(path.parent) as objects:
            while current != previous["head"]:
                if offset <= previous["bytes"] or len(chain) >= journal.MAX_NODES:
                    raise ValueError("the current signal head does not extend the accepted E backup")
                node = journal._read_node(objects, current)
                if (node["operation"] != "append" or node["parent"] is None or node["size_bytes"] != offset
                        or node["epoch"] != previous["epoch"] or node["base_size"] >= offset):
                    raise ValueError("signal history was replaced or does not form an append range")
                chain.append((current, node))
                current, offset = node["parent"], node["base_size"]
            if offset != previous["bytes"]:
                raise ValueError("accepted parent has different byte coverage")
            chain.reverse()
            pack = work / PACK
            with zipfile.ZipFile(pack, "x", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
                published = set()
                for reference, node in chain:
                    entries = [(reference, ".json")] + [(ref, ".zst") for ref, _ in _node_references(node)]
                    for ref, suffix in entries:
                        name = ref["sha256"] + suffix
                        if name not in published:
                            archive.writestr(name, journal._read_object(objects, ref, cache=False, suffix=suffix))
                            published.add(name)
            pack.chmod(0o400)
            with pack.open("rb") as stream:
                os.fsync(stream.fileno())
        atomic_write_json(work / RECEIPT, {"contract": CONTRACT, "parent": previous, "head": pointer["head"],
             "bytes": source[2], "nodes": [ref for ref, _ in chain], "archive_bytes": pack.stat().st_size,
             "archive_sha256": _digest(pack)}, durable=True)

    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if list(journal._generation(os.fstat(fd))) != source or os.pread(fd, 1, previous["bytes"] - 1) != b"\n":
            # The preceding logical newline is not physically present after sealing.
            with journal.open_paper_journal_range(path, minimum_offset=previous["bytes"] - 1) as stream:
                if list(journal._generation(os.fstat(fd))) != source or stream.read(1) != b"\n":
                    raise OSError("previous backup does not end at a complete signal record")

        def compare(offset, raw):
            if os.pread(fd, len(raw), offset) != raw:
                raise OSError("E's independently restored bytes differ from the retained C tail")

        proof = verify_delta(work, previous, consume=compare)
        if (proof["head"] != pointer["head"] or proof["bytes"] != source[2]
                or os.pread(fd, 1, source[2] - 1) != b"\n" or list(journal._generation(os.fstat(fd))) != source
                or generation(path) != source or journal._pointer(path) != pointer):
            raise OSError("native signal head changed or the new boundary is not a complete record")
    finally:
        os.close(fd)
    if work != destination:
        os.rename(work, destination)
        journal._sync_directory(destination.parent)
        proof.update(archive=str(destination / PACK), manifest=str(destination / RECEIPT))
    proof["generation"] = source
    return proof


def reseal_intent(path):
    return journal._reseal_intent_path(path)


def _punch_verified_suffix(fd, start, end):
    import ctypes

    api = ctypes.CDLL(None, use_errno=True).fallocate
    api.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int64, ctypes.c_int64]
    api.restype = ctypes.c_int
    if api(fd, 0x01 | 0x02, start, end - start):  # KEEP_SIZE | PUNCH_HOLE
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))


def _assert_no_uncommitted_append(path, pointer):
    value = journal._read_append_intent(path)
    if value is not None:
        retained, node = value
        if retained["head"] != pointer["head"] or node["size_bytes"] != pointer["source_generation"][2]:
            raise OSError("a newer or unknown append intent blocks the signal layout change")


def _finish_reseal(path, intent):
    """Recover a physical-only change from the same accepted immutable head."""
    pending = reseal_intent(path)
    prior = intent["prior"]
    identity = prior["source_generation"]
    pointer = journal._pointer(path)
    actual = generation(path)
    closed = intent["end"]
    expected = {**prior, "source_generation": actual, "sealed_prefix_bytes": closed}
    if (intent.get("contract") != "verified_signal_projection_reseal_v1"
            or not journal._valid_pointer(prior, journal.SPARSE_JOURNAL)
            or not 0 < prior.get("sealed_prefix_bytes", 0) < closed == identity[2]
            or actual[1:3] != identity[1:3] or pointer not in (prior, expected)):
        raise OSError("signal reseal intent does not match the same immutable head and inode")
    _assert_no_uncommitted_append(path, pointer)
    if pointer == prior and actual != identity:
        # The physical operation may have completed before the pointer was
        # fsynced. Its already accepted CAS is the complete authority even
        # if the host died in the middle of removing redundant allocation.
        journal._write_projection_head(path, expected)
        pointer = expected
    if pointer == expected:
        with journal.open_paper_journal_range(path, minimum_offset=closed - 1) as stream:
            if stream.read(1) != b"\n" or generation(path) != actual:
                raise OSError("resealed journal terminal record could not be read back")
        atomic_write_json(pending.with_name("signals.jsonl.reseal-receipt.json"),
            {"contract": "accepted_same_head_signal_reseal_v1", "previous_generation": identity,
             "generation": actual, "head": expected["head"], "sealed_prefix_bytes": closed}, durable=True)
    journal._sync_directory(pending.parent)
    pending.unlink()
    journal._sync_directory(pending.parent)
    return {"state": "resealed" if pointer == expected else "no_physical_change", "journal": path.name,
            "head": pointer["head"], "generation": actual, "sealed_prefix_bytes": pointer["sealed_prefix_bytes"],
            "previous_sealed_bytes": prior["sealed_prefix_bytes"], "backup_manifest": intent["backup_manifest"]}


def recover_reseal(path):
    """Startup retry does not start a new destructive operation or need E online."""
    with journal._write_lock(path):
        pending = reseal_intent(path)
        if not pending.exists():
            return None
        generation(pending)
        return _finish_reseal(path, json.loads(pending.read_bytes()))


def seal_verified_projection(path, pointer, backup):
    """Remove only duplicate physical bytes after external incremental recovery succeeds.

    The caller holds the stopped native engine and the existing control lease.
    Logical byte offsets and the immutable head do not change. Startup can
    finish an interrupted pointer publication without depending on E.
    """
    path = Path(path)
    initial = pointer["source_generation"]
    start, end = pointer["sealed_prefix_bytes"], initial[2]
    pack, manifest = Path(backup["archive"]), Path(backup["manifest"])
    with journal._write_lock(path):
        pending = reseal_intent(path)
        if (path.name != journal.SPARSE_JOURNAL or journal._pointer(path) != pointer or generation(path) != initial
                or pending.exists()
                or backup.get("contract") != CONTRACT or backup.get("readback_without_live_source") is not True
                or backup.get("generation") != initial or backup.get("head") != pointer["head"]
                or backup.get("bytes") != end or backup.get("verified_new_bytes") != end - start
                or not 0 < start < end or pack.stat().st_dev == path.stat().st_dev
                or generation(pack) != backup.get("archive_generation") or generation(manifest) != backup.get("manifest_generation")
                or _digest(manifest) != backup.get("manifest_sha256")):
            raise ValueError("fresh complete independent proof for the exact unsealed range is required")
        _assert_no_uncommitted_append(path, pointer)
        intent = {"contract": "verified_signal_projection_reseal_v1", "prior": pointer, "end": end,
                  "backup_manifest": backup["manifest"], "backup_manifest_sha256": backup["manifest_sha256"]}
        fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            before = os.fstat(fd)
            if list(journal._generation(before)) != initial:
                raise OSError("live signal inode changed before reseal")
            atomic_write_json(pending, intent, durable=True)
            _punch_verified_suffix(fd, start, end)
            os.utime(fd, ns=(before.st_atime_ns, before.st_mtime_ns))
            os.fsync(fd)
            after = os.fstat(fd)
        finally:
            os.close(fd)
        receipt = _finish_reseal(path, intent)
        if receipt["state"] != "resealed":
            raise OSError("filesystem did not commit the sparse projection layout")
        return {**receipt, "newly_sealed_bytes": end - start,
                "reclaimed_allocated_bytes": max(0, before.st_blocks - after.st_blocks) * 512}
