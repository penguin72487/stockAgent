"""Bounded byte verification for one caller-protected, independently pinned object.

The existing complete ZIP reader owns the full-pack path. An indexed subset
covers every encoded byte, but only current originals are decoded. No filesystem
access, permission grant, materialization or publication is performed here.
"""

from __future__ import annotations

from collections.abc import Callable
from hashlib import sha256
import stat

from stockagent.data_sync import packed_zip_selection as z
from stockagent.data_sync import packed_zip_verification as engine

__all__ = ["verify_object"]

_MAX_BLOB = 256 << 20


def _index_sha256(rows):
    # The ordered inventory contract excludes permissions. ZIP modes are
    # separately checked against the caller's authenticated inventory rows.
    result = sha256()
    for name, size, digest, _ in rows:
        raw = name.encode("utf8")
        result.update(len(raw).to_bytes(4, "big") + raw)
        result.update(bytes.fromhex(digest))
        result.update(size.to_bytes(8, "big"))
    return result.hexdigest()


def _blob_index(rows, size, logical, expected):
    z.require(len(rows) == 1 and size == logical and size <= _MAX_BLOB, "blob bounds")
    (row,) = rows
    z.require(type(row) is tuple and len(row) == 4, "blob row")
    name, length, digest, mode = row
    z.valid_name(name)
    z.require(
        engine._integer(mode, 0, 0o7777)
        and type(length) is int
        and length == size
        and type(digest) is str
        and digest == expected,
        "blob binding",
    )


def _blob(read_at, size, expected, block):
    actual = sha256()
    calls = 0
    for pos in range(0, size, block):
        length = min(block, size - pos)
        data = read_at(pos, length)
        z.require(type(data) is bytes and len(data) == length, "short or mutable range")
        calls += 1
        actual.update(data)
        del data
    z.require(actual.hexdigest() == expected, "encoded SHA")
    return dict(
        input_bytes=size,
        range_calls=calls,
        encoded_sha256=expected,
        decoded_bytes=size,
        members=None,
        directory_bytes=0,
    )


def _subset_modes(raw, entries, index):
    # parse_central validated the fields and order. Inactive names have no
    # expected permissions. They must still identify regular file entries.
    pos = 0
    for name in entries:
        row = z.CENTRAL.unpack_from(raw, pos)
        attrs = row[-2] >> 16
        z.require(stat.S_ISREG(attrs), "regular file")
        if name in index:
            z.require(stat.S_IMODE(attrs) == index[name][2], "indexed mode")
        pos += z.CENTRAL.size + row[10] + row[11] + row[12]
    z.require(pos == len(raw), "mode count")


def _subset(read_at, index, size, expected, logical, block, stored):
    stream = engine._Ranges(read_at, size, block)
    raw, count, offset, extended = z.directory(stream, stored, engine._TAIL)
    z.require(count == stored, "stored count")
    entries = z.parse_central(raw, count, index, "subset")
    _subset_modes(raw, entries, index)
    plan = z.layout(entries, set(entries), offset)
    z.require(len(plan) == count, "directory coverage")
    visible = decoded = opaque = 0
    for item, header, trailer in plan:
        z.require(item.offset == stream.offset, "local order")
        z.verify_local(stream.take(header), item)
        if item.name in index:
            decoded += engine._verify_body(stream, item, index[item.name][1])
            visible += 1
        else:
            # Authenticate the compressed wire only. No inflation, SHA of
            # plaintext, or ZIP CRC claim for entries outside the pinned index.
            opaque += item.compressed
            for pos in range(0, item.compressed, engine._LIMIT):
                for _ in stream.pieces(min(item.compressed - pos, engine._LIMIT)):
                    pass
        if trailer:
            fmt = z.DESC64 if trailer == z.DESC64.size else z.DESC
            z.require(
                fmt.unpack(stream.take(trailer))
                == (0x08074B50, item.crc, item.compressed, item.size),
                "data descriptor",
            )
    z.require(visible == len(index) and decoded == logical, "active coverage")
    stream.finish(expected)
    return dict(
        input_bytes=stream.charged,
        range_calls=stream.calls,
        directory_bytes=len(raw),
        directory_sha256=sha256(raw).hexdigest(),
        zip64_end=extended,
        encoded_sha256=expected,
        members=count,
        descriptors=sum(bool(t) for _, _, t in plan),
        offsets_over_u32=sum(e.offset > z.U32 for e, _, _ in plan),
        decoded_bytes=decoded,
        opaque_body_bytes=opaque,
    )


def verify_object(
    read_at: Callable[[int, int], bytes],
    *,
    kind: str,
    mode: str,
    stored_count: int,
    members: tuple | list,
    encoded_bytes: int,
    encoded_sha256: str,
    logical_bytes: int,
    block_size: int,
    indexed_sha256: str,
) -> dict:
    """Verify a full ZIP, active subset of a ZIP, or a single full blob.

    The caller authenticates the descriptor, kind, mode, counts, both SHA-256
    pins and ordered (name, size, SHA-256, mode) tuples from one generation.
    Keep that inventory immutable. Each callback must guard the lease and
    identity and charge the range before returning bytes. Revalidate after
    return. No path is opened and this result gives no downstream authority.

    The index digest covers each UTF-8 name prefixed by its four-byte length,
    binary SHA-256 and eight-byte size (both integers big endian), in strict
    ascending name order. The digest excludes mode. Only ZIP entries can
    verify indexed modes and CRCs. Inactive ZIP bodies remain opaque.
    ZIP limits are those of verify_pack. A blob is one object of 1 byte to
    256 MiB read sequentially, without ZIP fallback.
    """
    z.require(
        callable(read_at)
        and type(kind) is str
        and type(mode) is str
        and (kind, mode) in (("pack", "full"), ("pack", "subset"), ("blob", "full")),
        "object profile",
    )
    z.require(
        engine._integer(stored_count, 1, z.MAX_MEMBERS)
        and type(members) in (tuple, list)
        and 1 <= len(members) <= stored_count,
        "file count",
    )
    rows = tuple(members)
    z.require(
        1 <= len(rows) <= stored_count
        and (mode == "subset" or len(rows) == stored_count),
        "stored count",
    )
    z.require(
        engine._integer(block_size, 65536, engine._LIMIT)
        and engine._integer(encoded_bytes, 1, engine._MAX_INPUT)
        and engine._integer(logical_bytes, 0, engine._MAX_OUTPUT),
        "budget",
    )
    z.require(
        all(
            type(h) is str and engine._HEX.fullmatch(h)
            for h in (encoded_sha256, indexed_sha256)
        ),
        "trusted digest",
    )
    if kind == "blob":
        _blob_index(rows, encoded_bytes, logical_bytes, encoded_sha256)
    else:
        index = engine._index(rows, logical_bytes)
        z.require(list(index) == sorted(index), "inventory order")
    z.require(_index_sha256(rows) == indexed_sha256, "ordered inventory digest")
    if kind == "blob":
        result = _blob(read_at, encoded_bytes, encoded_sha256, block_size)
    elif mode == "full":
        del index
        result = engine.verify_pack(
            read_at,
            members=rows,
            encoded_bytes=encoded_bytes,
            logical_bytes=logical_bytes,
            encoded_sha256=encoded_sha256,
            block_size=block_size,
        )
    else:
        result = _subset(
            read_at,
            index,
            encoded_bytes,
            encoded_sha256,
            logical_bytes,
            block_size,
            stored_count,
        )
    z.require(
        len(members) == len(rows)
        and all(left is right for left, right in zip(members, rows)),
        "inventory changed",
    )
    z.require(
        result["decoded_bytes"] == logical_bytes
        and result["input_bytes"] == encoded_bytes
        and result["encoded_sha256"] == encoded_sha256
        and (kind == "blob" or result["members"] == stored_count),
        "object coverage",
    )
    return dict(
        result,
        indexed_sha256=indexed_sha256,
        indexed_files=len(rows),
        opaque_entries=stored_count - len(rows),
        crc32_files=len(rows) if kind == "pack" else 0,
        mode_checked=kind == "pack",
        invisible_claims=False,
        authorizes_publication=False,
    )
