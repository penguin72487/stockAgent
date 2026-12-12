"""Optional, lossless storage for a fixed set of service release ZIPs.

SACZIP01 stores each distinct compressed member payload once. The XZ recipe
preserves every remaining byte, including local headers, descriptors, offsets,
timestamps, UI, receipts and directory records. It reconstructs the original
outer ZIP and does not replace service release or namespace verification.

Only accept hashes from separately authenticated, immutable receipts. No
publication, path resolution, temporary files or service operations occur here.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
import hashlib
import io
import lzma
import re
import struct
import zipfile

_MAGIC = b"SACZIP01"
_HEADER = struct.Struct("<8sBIIQQQ")
_LENGTH = struct.Struct("<I")
_REFERENCE = struct.Struct("<II")
_NAME = re.compile(r"source/[0-9]{8}T[0-9]{6}Z-[a-f0-9]{12}\.zip")
_MIB = 1024**2
_MAX_RAW = 512 * _MIB
_MAX_ENCODED = 160 * _MIB
_MAX_RECIPE = 96 * _MIB
_MAX_PAYLOAD = 8 * _MIB
_MAX_OBJECTS = 100_000
_MAX_REFERENCES = 160_000


def _require(valid: bool, message: str) -> None:
    if not valid:
        raise ValueError(message)


def _digest(value: str) -> bool:
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def _offset(view: memoryview, info: zipfile.ZipInfo, end: int) -> int:
    # Extra field lengths in the central directory and local record may differ.
    pos = info.header_offset
    _require(
        0 <= pos <= end - 30 and view[pos : pos + 4] == b"PK\x03\x04",
        "bad local header",
    )
    name, extra = struct.unpack_from("<HH", view, pos + 26)
    flags, method = struct.unpack_from("<HH", view, pos + 6)
    local_name = bytes(view[pos + 30 : pos + 30 + name]).decode(
        "utf-8" if flags & 0x800 else "cp437"
    )
    _require(
        flags == info.flag_bits
        and method == info.compress_type
        and local_name == info.orig_filename == info.filename,
        "local ZIP member differs from directory",
    )
    payload = pos + 30 + name + extra
    _require(
        not info.flag_bits & 1 and payload + info.compress_size <= end <= len(view),
        "encrypted or out-of-range ZIP member",
    )
    return payload


def _spans(raw: bytes, members: dict[str, str]) -> Iterator[tuple[int, int]]:
    view = memoryview(raw)
    with zipfile.ZipFile(io.BytesIO(raw)) as outer:
        releases = [i for i in outer.infolist() if i.filename.startswith("source/")]
        _require(
            len(releases) == len(members)
            and {r.filename for r in releases} == members.keys(),
            "unexpected source ZIP inventory",
        )
        last = 0
        for item in sorted(releases, key=lambda r: r.header_offset):
            _require(
                item.compress_type == zipfile.ZIP_STORED
                and item.orig_filename == item.filename
                and 0 < item.compress_size == item.file_size <= _MAX_ENCODED
                and last <= item.header_offset,
                "invalid outer source member",
            )
            pos = _offset(view, item, outer.start_dir)
            last = pos + item.file_size
            data = view[pos:last]
            _require(
                hashlib.sha256(data).hexdigest() == members[item.filename],
                "source ZIP checksum mismatch",
            )
            with zipfile.ZipFile(io.BytesIO(data)) as nested:
                entries = nested.infolist()
                _require(0 < len(entries) <= 8192, "bad inner ZIP member count")
                previous = 0
                for entry in sorted(entries, key=lambda r: r.header_offset):
                    _require(
                        previous <= entry.header_offset
                        and entry.compress_size <= _MAX_PAYLOAD,
                        "overlapping or oversized inner member",
                    )
                    begin = _offset(data, entry, nested.start_dir)
                    previous = begin + entry.compress_size
                    yield pos + begin, pos + previous


def pack_capsule(
    raw: bytes, *, expected_sha256: str, members: Mapping[str, str]
) -> bytes:
    """Pack a verified outer ZIP. Map each source/<release>.zip to its pinned SHA."""
    _require(
        type(raw) is bytes
        and 0 < len(raw) <= _MAX_RAW
        and _digest(expected_sha256)
        and hashlib.sha256(raw).hexdigest() == expected_sha256,
        "invalid capsule or input digest",
    )
    _require(
        isinstance(members, Mapping) and 0 < len(members) <= 16, "invalid release count"
    )
    pins = dict(members)
    _require(
        all(
            isinstance(name, str) and _NAME.fullmatch(name) and _digest(digest)
            for name, digest in pins.items()
        ),
        "invalid release identity",
    )
    objects = []
    index = {}
    recipe = bytearray()
    view = memoryview(raw)
    cursor = count = unique_size = 0
    try:
        for begin, end in _spans(raw, pins):
            count += 1
            _require(
                count <= _MAX_REFERENCES and cursor <= begin <= end <= len(raw),
                "invalid capsule boundaries",
            )
            payload = view[begin:end]
            digest = hashlib.sha256(payload).digest()
            slot = index.get(digest)
            if slot is None:
                unique_size += _LENGTH.size + len(payload)
                _require(
                    len(objects) < _MAX_OBJECTS and unique_size <= _MAX_ENCODED,
                    "payload pool exceeds limit",
                )
                slot = index[digest] = len(objects)
                objects.append(payload)
            else:
                _require(objects[slot] == payload, "payload digest collision")
            _require(
                len(recipe) + _REFERENCE.size + begin - cursor <= _MAX_RECIPE,
                "recipe exceeds limit",
            )
            recipe.extend(_REFERENCE.pack(begin - cursor, slot))
            recipe.extend(view[cursor:begin])
            cursor = end
    except (
        zipfile.BadZipFile,
        NotImplementedError,
        struct.error,
        OverflowError,
    ) as exc:
        raise ValueError("malformed or unsupported service ZIP") from exc
    _require(len(recipe) + len(raw) - cursor <= _MAX_RECIPE, "recipe exceeds limit")
    recipe.extend(view[cursor:])
    compressed = lzma.compress(recipe, format=lzma.FORMAT_XZ, preset=5)
    _require(
        _HEADER.size + unique_size + len(compressed) <= _MAX_ENCODED,
        "encoded capsule exceeds limit",
    )
    header = _HEADER.pack(
        _MAGIC, 1, len(objects), count, len(raw), len(recipe), len(compressed)
    )
    blocks = [header]
    for item in objects:
        blocks.extend((_LENGTH.pack(len(item)), item))
    blocks.append(compressed)
    return b"".join(blocks)


def _replay(
    recipe: memoryview, objects: list[memoryview], total: int, raw_bytes: int
) -> Iterator[memoryview]:
    cursor = output = consumed = 0
    for _ in range(total):
        _require(cursor + _REFERENCE.size <= len(recipe), "truncated reference")
        gap, index = _REFERENCE.unpack_from(recipe, cursor)
        cursor += _REFERENCE.size
        _require(
            index < len(objects) and index <= consumed and cursor + gap <= len(recipe),
            "invalid reference",
        )
        if index == consumed:
            consumed += 1
        output += gap + len(objects[index])
        _require(output <= raw_bytes, "reconstructed capsule exceeds bound")
        yield recipe[cursor : cursor + gap]
        # A consumer may release a view before the same payload is reused.
        yield objects[index][:]
        cursor += gap
    _require(
        consumed == len(objects) and output + len(recipe) - cursor == raw_bytes,
        "incomplete capsule",
    )
    yield recipe[cursor:]


def iter_capsule(
    encoded: bytes, *, encoded_sha256: str, raw_sha256: str, raw_bytes: int
) -> Iterator[memoryview]:
    """Verify the entire reconstruction before releasing even the first block.

    The trusted encoded digest identifies the exact transport. The original
    digest and size must come from the pre-encoding generation. Two passes
    over immutable buffers avoid allocating a full additional uncompressed ZIP.
    """
    _require(
        type(encoded) is bytes
        and _HEADER.size <= len(encoded) <= _MAX_ENCODED
        and _digest(encoded_sha256)
        and hashlib.sha256(encoded).hexdigest() == encoded_sha256,
        "encoded capsule size or checksum mismatch",
    )
    _require(
        type(raw_bytes) is int and 0 < raw_bytes <= _MAX_RAW and _digest(raw_sha256),
        "invalid original identity",
    )
    magic, codec, count, total, size, plain, compressed = _HEADER.unpack_from(encoded)
    _require(
        magic == _MAGIC
        and codec == 1
        and size == raw_bytes
        and 0 < count <= min(total, _MAX_OBJECTS)
        and total <= _MAX_REFERENCES
        and total * _REFERENCE.size <= plain <= _MAX_RECIPE
        and 0 < compressed <= len(encoded) - _HEADER.size,
        "invalid capsule header",
    )
    data = memoryview(encoded)
    end = len(data) - compressed
    pos = _HEADER.size
    objects = []
    for _ in range(count):
        _require(pos + _LENGTH.size <= end, "truncated object header")
        (length,) = _LENGTH.unpack_from(data, pos)
        pos += _LENGTH.size
        _require(length <= _MAX_PAYLOAD and pos + length <= end, "invalid object size")
        objects.append(data[pos : pos + length])
        pos += length
    _require(pos == end, "invalid object boundary")
    decoder = lzma.LZMADecompressor(format=lzma.FORMAT_XZ, memlimit=80 * _MIB)
    try:
        recipe = memoryview(decoder.decompress(data[pos:], max_length=plain + 1))
    except lzma.LZMAError as exc:
        raise ValueError("invalid XZ recipe") from exc
    _require(
        decoder.eof and not decoder.unused_data and len(recipe) == plain,
        "invalid recipe length or trailer",
    )
    checksum = hashlib.sha256()
    for block in _replay(recipe, objects, total, raw_bytes):
        checksum.update(block)
    _require(
        checksum.hexdigest() == raw_sha256, "reconstructed capsule checksum mismatch"
    )
    return _replay(recipe, objects, total, raw_bytes)
