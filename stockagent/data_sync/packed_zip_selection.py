"""Bounded selected-file verification for StockAgent's Linux ZIP profile.

Caller supplies an authenticated ordering and a pre-opened, stable, read-only
descriptor under an existing owner lease. This module never resolves a pathname.
Use the ordinary packed member stream for general source merges. This optional
reader supports a narrow writer profile when a hard pread byte budget and
cancellation between reads are required. Its evidence covers the supplied
index, central directory and selected originals. It cannot prove the entire
encoded object, unselected local headers, ownership, or independent recovery.
"""

from dataclasses import dataclass
import fcntl
from hashlib import sha256
import os
import re
import stat
import struct
import zlib


__all__ = ["Refused", "identity", "read_selected"]

END = struct.Struct("<I4H2IH")
LOCATOR = struct.Struct("<IIQI")
END64 = struct.Struct("<IQ2H2I4Q")
CENTRAL = struct.Struct("<I6H3I5H2I")
LOCAL = struct.Struct("<I5H3I2H")
DESC = struct.Struct("<4I")
DESC64 = struct.Struct("<2I2Q")
MAX_MEMBERS = 32768
MAX_BYTES = 64 << 20
U32 = (1 << 32) - 1


class Refused(ValueError):
    """No selected bytes may be used if the operation raises."""


def require(test, reason):
    if not test:
        raise Refused(reason)


def identity(info):
    """Capture the expected file generation from a trusted stat result."""
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
        info.st_nlink,
    )


def valid_name(name):
    require(
        type(name) is str
        and 0 < len(name) <= 4096
        and not re.search(r"[:\\\x00-\x1f\x7f]", name),
        "member name",
    )
    require(not any(p in ("", ".", "..") for p in name.split("/")), "noncanonical name")
    try:
        require(len(name.encode("utf-8")) <= 4096, "name length")
    except UnicodeError as exc:
        raise Refused("name encoding") from exc


def selection(members, names, mode, maximum_members, output_limit):
    require(type(mode) is str and mode in ("full", "subset"), "membership mode")
    require(
        type(members) in (list, tuple) and 0 < len(members) <= maximum_members,
        "index count",
    )
    require(
        type(names) in (list, tuple) and 0 < len(names) <= min(4096, len(members)),
        "request count",
    )
    index = {}
    for row in members:
        require(type(row) in (list, tuple) and len(row) == 3, "index row")
        name, size, digest = row
        valid_name(name)
        require(name not in index, "duplicate index")
        require(type(size) is int and 0 <= size < 1 << 63, "index size")
        require(
            type(digest) is str and re.fullmatch(r"[a-f0-9]{64}", digest),
            "index digest",
        )
        index[name] = size, digest
    requested, total = set(), 0
    for name in names:
        valid_name(name)
        require(name in index and name not in requested, "unknown or duplicate request")
        requested.add(name)
        total += index[name][0]
        require(total <= output_limit, "output budget")
    return index, requested, total


class Reader:
    def __init__(self, original, fd, expected, budget, tick):
        self.original = original
        self.fd = fd
        self.expected = expected
        self.limit = budget
        self.tick = tick
        self.size = expected[3]
        self.used = 0
        self.calls = 0
        self.check()

    def check(self):
        guard = self.tick()
        require(guard is None or guard is True, "owner guard")
        require(
            identity(os.fstat(self.fd))
            == self.expected
            == identity(os.fstat(self.original)),
            "file changed",
        )

    def read(self, offset, length):
        require(
            0 <= offset <= self.size and 0 <= length <= self.size - offset,
            "physical bounds",
        )
        require(self.used + length <= self.limit, "input budget")
        self.check()
        if not length:
            return b""
        # Never retry a short read. Charge the entire request before issuing it.
        self.used += length
        self.calls += 1
        block = os.pread(self.fd, length, offset)
        require(len(block) == length, "short pread")
        self.check()
        return block


def directory(reader, member_limit, directory_limit):
    # Neither enrolled writer emits a comment, prefix or trailing records.
    boundary = reader.size - END.size
    sig, disk, start, here, count, size, pos, comment = END.unpack(
        reader.read(boundary, END.size)
    )
    require(
        sig == 0x06054B50 and not (disk or start or comment) and here == count,
        "end record",
    )
    extended = count == 65535 or U32 in (pos, size) or pos + size != boundary
    if extended:
        locator = boundary - LOCATOR.size
        sig, disk, anchor, disks = LOCATOR.unpack(reader.read(locator, LOCATOR.size))
        require(
            sig == 0x07064B50
            and not disk
            and disks == 1
            and anchor + END64.size == locator,
            "ZIP64 locator",
        )
        sig, length, _, version, disk, start, here, n, span, base = END64.unpack(
            reader.read(anchor, END64.size)
        )
        require(
            sig == 0x06064B50
            and length == 44
            and version == 45
            and not (disk or start)
            and here == n,
            "ZIP64 end",
        )
        require(
            count in (65535, n) and size in (U32, span) and pos in (U32, base),
            "ZIP64 conflict",
        )
        boundary, count, size, pos = anchor, n, span, base
    require(0 < count <= member_limit, "central count")
    require(count * (CENTRAL.size + 1) <= size <= directory_limit, "directory budget")
    require(
        pos + size == boundary and pos >= count * (LOCAL.size + 1), "directory bounds"
    )
    return reader.read(pos, size), count, pos, extended


def expand(extra, *fields):
    """Only the canonical ZIP64 extra, with values in standard sentinel order."""
    amount = fields.count(U32)
    if not amount:
        require(not extra, "unexpected extra")
        return fields
    require(
        len(extra) == 4 + 8 * amount
        and struct.unpack_from("<HH", extra) == (1, 8 * amount),
        "ZIP64 extra",
    )
    values = iter(struct.unpack_from("<" + "Q" * amount, extra, 4))
    return tuple(next(values) if value == U32 else value for value in fields)


@dataclass(frozen=True, slots=True)
class Entry:
    name: str
    raw: bytes
    version: int
    flags: int
    method: int
    clock: int
    date: int
    crc: int
    compressed: int
    size: int
    offset: int


def parse_central(raw, count, index, mode):
    entries, pos = {}, 0
    for _ in range(count):
        require(pos + CENTRAL.size <= len(raw), "short central entry")
        (
            sig,
            made,
            version,
            flags,
            method,
            clock,
            day,
            crc,
            comp,
            size,
            nl,
            xl,
            cl,
            disk,
            _,
            attr,
            offset,
        ) = CENTRAL.unpack_from(raw, pos)
        require(
            sig == 0x02014B50 and made >> 8 == 3 and version in (20, 45),
            "central profile",
        )
        require(
            not (cl or disk or attr & 16)
            and stat.S_IFMT(attr >> 16) in (0, stat.S_IFREG),
            "member type",
        )
        require(
            flags in (0, 8, 0x800, 0x808) and method in (0, 8), "unsupported encoding"
        )
        pos += CENTRAL.size
        require(0 < nl <= 4096 and pos + nl + xl <= len(raw), "central name length")
        key = raw[pos : pos + nl]
        try:
            # Bit 3 means data descriptor. Only bit 11 declares a UTF-8 name.
            name = key.decode("utf-8" if flags & 0x800 else "ascii")
        except UnicodeError as exc:
            raise Refused("central encoding") from exc
        valid_name(name)
        require(name not in entries, "duplicate central member")
        pos += nl
        require(not xl or version == 45, "ZIP64 central version")
        size, comp, offset = expand(raw[pos : pos + xl], size, comp, offset)
        pos += xl
        require(
            (method == 0 and comp == size) or (method == 8 and comp >= 2),
            "encoded size",
        )
        if name in index:
            require(size == index[name][0], "manifest size")
        entries[name] = Entry(
            name, key, version, flags, method, clock, day, crc, comp, size, offset
        )
    require(pos == len(raw), "trailing directory data")
    visible = list(entries) if mode == "full" else [n for n in entries if n in index]
    require(visible == list(index), "membership or order")
    return entries


def layout(entries, requested, central_offset):
    ordered = sorted(entries.values(), key=lambda e: e.offset)
    require(ordered[0].offset == 0, "prefixed archive")
    picked = []
    for i, item in enumerate(ordered):
        stop = ordered[i + 1].offset if i + 1 < len(ordered) else central_offset
        span = stop - item.offset - item.compressed
        trailer = 0
        if item.flags & 8:
            # Non-seekable stream_repack writes signed data descriptors. ZIP64
            # also reserves 20 bytes for its zero-valued local size fields.
            trailer = DESC64.size if item.version == 45 else DESC.size
        header = span - trailer
        extra = header - LOCAL.size - len(item.raw)
        if trailer:
            require(extra == (20 if trailer == DESC64.size else 0), "descriptor extent")
        else:
            require(
                extra == 0 or (item.version == 45 and extra in (12, 20)), "local extent"
            )
        if item.name in requested:
            picked.append((item, header, trailer))
    return picked


def verify_local(raw, item):
    sig, version, flags, method, clock, day, crc, comp, size, nl, xl = (
        LOCAL.unpack_from(raw)
    )
    streamed = bool(item.flags & 8)
    require(
        (sig, version, flags, method, clock, day, crc)
        == (
            0x04034B50,
            item.version,
            item.flags,
            item.method,
            item.clock,
            item.date,
            0 if streamed else item.crc,
        ),
        "local metadata",
    )
    require(
        LOCAL.size + nl + xl == len(raw)
        and raw[LOCAL.size : LOCAL.size + nl] == item.raw,
        "local name",
    )
    expected = (0, 0) if streamed else (item.size, item.compressed)
    require(expand(raw[LOCAL.size + nl :], size, comp) == expected, "local sizes")


def decode(item, wire, digest):
    if item.method == 0:
        data = wire
    elif not item.size:
        # zlib max_length=0 is unlimited. Never invoke it for an empty claim.
        # A level-0 stream uses a final empty stored block.
        require(wire in (b"\x03\x00", b"\x01\x00\x00\xff\xff"), "empty DEFLATE")
        data = b""
    else:
        decoder = zlib.decompressobj(-zlib.MAX_WBITS)
        try:
            data = decoder.decompress(wire, item.size)
        except zlib.error as exc:
            raise Refused("invalid DEFLATE") from exc
        require(
            decoder.eof and not decoder.unconsumed_tail and not decoder.unused_data,
            "DEFLATE boundary",
        )
    require(len(data) == item.size and zlib.crc32(data) == item.crc, "size or CRC")
    require(sha256(data).hexdigest() == digest, "original digest")
    return data


def read_selected(
    fd,
    *,
    expected_identity,
    members,
    names,
    member_selection,
    maximum_input_bytes,
    maximum_output_bytes,
    maximum_directory_bytes=8 << 20,
    maximum_members=MAX_MEMBERS,
    tick,
):
    """Validate ordered inventory membership and return selected originals only after all checks.

    Pass the complete ordered (member name, byte length, lowercase SHA-256)
    index from an authenticated inventory, even in subset mode. Select the mode
    explicitly from the manifest. The caller retains its descriptor and must
    maintain the lease, placement and inventory identity through final return.
    The mandatory tick callback rechecks that state, returning None or True
    or raising to cancel. Reserve the entire input budget before calling.
    A failed call can consume up to that budget without yielding a report.

    Validation errors raise Refused. OS errors and tick exceptions propagate.
    Never retry under a weaker profile after a refusal. Only supports Linux.
    """
    for n, cap in (
        (maximum_input_bytes, MAX_BYTES),
        (maximum_output_bytes, MAX_BYTES),
        (maximum_directory_bytes, MAX_BYTES),
        (maximum_members, MAX_MEMBERS),
    ):
        require(type(n) is int and 0 < n <= cap, "invalid bound")
    require(type(fd) is int and fd >= 0 and callable(tick), "descriptor or guard")
    require(
        type(expected_identity) is tuple
        and len(expected_identity) == 7
        and all(type(x) is int for x in expected_identity)
        and stat.S_ISREG(expected_identity[2])
        and expected_identity[6] >= 1,
        "expected regular identity",
    )
    index, requested, total = selection(
        members, names, member_selection, maximum_members, maximum_output_bytes
    )
    handle = os.dup(fd)
    try:
        require(
            fcntl.fcntl(handle, fcntl.F_GETFL) & (os.O_ACCMODE | os.O_PATH)
            == os.O_RDONLY,
            "read-only FD required",
        )
        reader = Reader(fd, handle, expected_identity, maximum_input_bytes, tick)
        raw, count, offset, extended = directory(
            reader, maximum_members, maximum_directory_bytes
        )
        entries = parse_central(raw, count, index, member_selection)
        todo = layout(entries, requested, offset)
        required = reader.used + sum(
            header + e.compressed + tail for e, header, tail in todo
        )
        require(required <= maximum_input_bytes, "input budget")
        results = {}
        for item, header, tail in todo:
            verify_local(reader.read(item.offset, header), item)
            if tail:
                framing = DESC64 if tail == DESC64.size else DESC
                record = framing.unpack(
                    reader.read(item.offset + header + item.compressed, tail)
                )
                require(
                    record == (0x08074B50, item.crc, item.compressed, item.size),
                    "data descriptor",
                )
            wire = reader.read(item.offset + header, item.compressed)
            results[item.name] = decode(item, wire, index[item.name][1])
            del wire
        require(
            reader.used == required
            and sum(map(len, results.values())) == total
            and requested == set(results),
            "incomplete result",
        )
        report = dict(
            selection=member_selection,
            directory_entries=count,
            indexed_entries=len(index),
            selected=len(results),
            input_bytes=reader.used,
            decoded_bytes=total,
            pread_calls=reader.calls,
            directory_bytes=len(raw),
            directory_sha256=sha256(raw).hexdigest(),
            zip64_end=extended,
            selected_descriptors=sum(bool(tail) for _, _, tail in todo),
            membership_checked=True,
            selected_local_headers_checked=True,
            selected_sha256_verified=True,
            whole_object_sha256_verified=False,
            unselected_contents_verified=False,
        )
        reader.check()
        return results, report
    finally:
        os.close(handle)
