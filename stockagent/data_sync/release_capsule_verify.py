"""Bounded, offline inspection of SACPIN01 service packages.

The release pilot produces classic ZIP files with no prefixes, descriptors,
comments, extras or unindexed entries. This checks the outer release controls
and hashes the inner ZIPs as opaque bytes. Only the service owner can attest
the extracted trees, code inventory, runtime behavior and release acceptance.
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Iterator
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import struct
import zipfile
import zlib

from .release_capsule_store import CapsulePin, CapsuleStore, _directories

_MIB = 1024**2
_RELEASE = re.compile(r"[0-9]{8}T[0-9]{6}Z-[a-f0-9]{12}")
_EOCD = struct.Struct("<4s4H2IH")
_LOCAL = struct.Struct("<4s5H3I2H")


def _require(ok: bool) -> None:
    if not ok:
        raise ValueError("invalid release package or controls")


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _digest(value: str) -> bool:
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value) is not None


def _encode(value: dict, *, ascii_only: bool = True) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=ascii_only,
        allow_nan=False,
    ).encode()


def _unique(items: list[tuple]) -> dict:
    doc = dict(items)
    _require(len(doc) == len(items))
    return doc


def _document(raw: bytes, *, canonical: bool = False) -> dict:
    doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    _require(isinstance(doc, dict) and (not canonical or _encode(doc) == raw))
    return doc


def _metadata(raw: bytes, pin: CapsulePin, size: int) -> dict:
    meta = _document(raw, canonical=True)
    _require(
        set(meta) == {"bytes", "sha256", "pins", "index_sha256"}
        and meta["sha256"] == pin.raw_sha256
        and type(meta["bytes"]) is int
        and meta["bytes"] == size
        and _digest(meta["index_sha256"])
    )
    pins = meta["pins"]
    _require(isinstance(pins, dict) and 1 <= len(pins) <= 16)
    for name, item in pins.items():
        _require(
            _RELEASE.fullmatch(name)
            and isinstance(item, dict)
            and set(item)
            == {
                "release",
                "source_sha256",
                "zip_sha256",
                "receipt_sha256",
                "ui_owner",
                "ui_sha256",
            }
            and item["release"] == name
            and all(
                _digest(item[k])
                for k in ("source_sha256", "zip_sha256", "receipt_sha256")
            )
        )
        owner = item["ui_owner"]
        _require(
            (owner is None and item["ui_sha256"] is None)
            or (
                isinstance(owner, str)
                and _RELEASE.fullmatch(owner)
                and _digest(item["ui_sha256"])
            )
        )
    return meta


class _View:
    """Seek over codec slices without allocating a second full archive."""

    def __init__(self, blocks: Iterator[memoryview], size: int):
        self.parts = []
        self.ends = []
        self.pos = 0
        end = 0
        for block in blocks:
            if block:
                end += len(block)
                self.parts.append(block)
                self.ends.append(end)
        _require(end == size)
        self.size = size

    def tell(self):
        return self.pos

    def seek(self, offset, whence=os.SEEK_SET):
        self.pos = (0, self.pos, self.size)[whence] + offset
        _require(0 <= self.pos <= self.size)
        return self.pos

    def read(self, length=-1):
        stop = self.size if length < 0 else min(self.size, self.pos + length)
        _require(stop - self.pos <= 8 * _MIB)
        parts = []
        while self.pos < stop:
            idx = bisect_right(self.ends, self.pos)
            begin = self.ends[idx - 1] if idx else 0
            limit = min(stop, self.ends[idx])
            parts.append(self.parts[idx][self.pos - begin : limit - begin])
            self.pos = limit
        return b"".join(parts)


def _directory(view: _View) -> dict:
    # Restrict the directory before ZipFile can allocate records or read ZIP64.
    view.seek(-_EOCD.size, os.SEEK_END)
    tag, disk, origin, count, total, length, start, comment = _EOCD.unpack(view.read())
    _require(
        tag == b"PK\x05\x06"
        and not (disk or origin or comment)
        and count == total
        and 1 <= count <= 1024
        and 0 < length <= _MIB
        and start + length + _EOCD.size == view.size
    )
    with zipfile.ZipFile(view) as archive:
        infos = archive.infolist()
        _require(len(infos) == count and archive.start_dir == start)
    result = {}
    cursor = expanded = 0
    for info in sorted(infos, key=lambda i: i.header_offset):
        name = info.filename
        _require(
            info.orig_filename == name
            and name not in result
            and info.header_offset == cursor
            and stat.S_IFMT(info.external_attr >> 16) in (0, stat.S_IFREG)
            and not (info.extra or info.comment or info.flag_bits & ~0x800)
            and info.compress_type in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
        )
        prefix = name.startswith("source/")
        if prefix:
            _require(
                info.compress_type == zipfile.ZIP_STORED
                and 0 < info.file_size <= 160 * _MIB
            )
        else:
            _require(max(info.compress_size, info.file_size) <= 8 * _MIB)
        expanded += info.file_size
        _require(expanded <= 512 * _MIB)
        view.seek(cursor)
        tag, _, flags, method, _, _, crc, compressed, size, n, extra = _LOCAL.unpack(
            view.read(_LOCAL.size)
        )
        _require(
            tag == b"PK\x03\x04"
            and flags == info.flag_bits
            and method == info.compress_type
            and (crc, compressed, size)
            == (info.CRC, info.compress_size, info.file_size)
            and not extra
            and 0 < n <= 1024
            and view.read(n) == name.encode("utf-8" if flags else "ascii")
        )
        _require(method != zipfile.ZIP_STORED or size == compressed)
        result[name] = (view.tell(), info)
        cursor = view.tell() + compressed
        _require(cursor <= start)
    _require(cursor == start and "index.json" in result)
    return result


def _member(view, entry):
    """Stream source bytes. Bound decompression and reject trailing DEFLATE data."""
    pos, info = entry
    view.seek(pos)
    if info.filename.startswith("source/"):
        digest = hashlib.sha256()
        left, crc = info.file_size, 0
        while left:
            block = view.read(min(left, _MIB))
            _require(bool(block))
            digest.update(block)
            crc = zlib.crc32(block, crc)
            left -= len(block)
        _require(crc == info.CRC)
        return digest.hexdigest(), None
    data = view.read(info.compress_size)
    if info.compress_type == zipfile.ZIP_DEFLATED:
        dec = zlib.decompressobj(-15)
        data = dec.decompress(data, info.file_size + 1)
        _require(dec.eof and not dec.unused_data and not dec.unconsumed_tail)
    _require(len(data) == info.file_size and zlib.crc32(data) == info.CRC)
    return _sha(data), data


def _files(files: dict) -> str:
    _require(isinstance(files, dict) and 0 < len(files) <= 8192)
    for path, digest in files.items():
        parts = path.split("/")
        _require(
            _digest(digest)
            and len(path) <= 1024
            and len(parts) <= 64
            and not re.search(r"[:\\\x00-\x1f]", path)
            and all(p not in {"", ".", ".."} for p in parts)
            and not any("/".join(parts[:i]) in files for i in range(1, len(parts)))
        )
    return _sha(_encode(files, ascii_only=False))


def _inventory(view: _View, meta: dict) -> int:
    directory = _directory(view)
    index = directory.pop("index.json")
    _require(index[1].file_size <= _MIB)
    digest, body = _member(view, index)
    _require(digest == meta["index_sha256"])
    hashes = _document(body, canonical=True)
    _require(
        hashes.keys() == directory.keys() and all(_digest(v) for v in hashes.values())
    )

    def take(name):
        digest, data = _member(view, directory.pop(name))
        _require(digest == hashes[name])
        return data

    owners = {}
    for rid, item in meta["pins"].items():
        key = "source/" + rid + ".zip"
        _require(
            hashes[key] == item["zip_sha256"]
            and hashes["receipts/" + rid] == item["receipt_sha256"]
        )
        take(key)
        take("attributes/" + rid)
        doc = _document(take("receipts/" + rid))
        code, bundle = doc["code"], doc["source_bundle"]
        _require(
            code["files"] == bundle["files"]
            and _files(code["files"]) == code["source_sha256"] == item["source_sha256"]
            and bundle["sha256"] == item["zip_sha256"]
        )
        ui = doc.get("public_ui")
        owner = item["ui_owner"]
        if owner is None:
            _require(ui is None)
        else:
            _require(
                isinstance(ui, dict)
                and set(ui) == {"owner", "sha256", "files"}
                and ui["owner"] == owner
                and len(ui["files"]) <= len(hashes)
                and _files(ui["files"]) == ui["sha256"] == item["ui_sha256"]
            )
            _require(owners.setdefault(owner, ui) == ui)
    for owner, spec in owners.items():
        if owner in meta["pins"]:
            _require(meta["pins"][owner]["ui_owner"] == owner)
        else:
            _require(_document(take("receipts/" + owner))["public_ui"] == spec)
        take("ui-attributes/" + owner)
        for path, sha in spec["files"].items():
            key = "ui/" + owner + "/" + path
            _require(hashes[key] == sha)
            take(key)
    _require(not directory)
    return len(owners)


def verify_release_capsule(
    store: CapsuleStore, *, pin: CapsulePin, restore_dir: Path | None = None
) -> dict:
    """Check pinned controls before optional no-replace publication of the ZIP."""
    # SACPIN01-specific adapter: reuse the store's guarded reads and verified
    # replay. Its public verify() intentionally returns only opaque controls.
    with _directories(store.objects, store.receipts) as (objects, receipts):
        control, blocks, entries = store._open(objects, receipts, pin)
        meta = _metadata(control.metadata, pin, control.raw_size)
        owners = _inventory(_View(blocks, control.raw_size), meta)
        for entry in entries:
            entry.check()
    if restore_dir is not None:
        _, metadata = store.restore(restore_dir, pin=pin)
        _require(metadata == control.metadata)
    return dict(
        scope="offline_capsule_only",
        raw_sha256=pin.raw_sha256,
        receipt_sha256=pin.receipt_sha256,
        raw_bytes=control.raw_size,
        metadata_sha256=_sha(control.metadata),
        index_sha256=meta["index_sha256"],
        releases=len(meta["pins"]),
        ui_owners=owners,
        archive_written_or_reused=restore_dir is not None,
    )
