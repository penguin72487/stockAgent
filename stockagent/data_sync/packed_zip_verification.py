"""One-pass verification of a bounded, fully indexed packed ZIP.

Accepts a caller-protected range reader, not a path or an archive supplied by a
third party. The caller is responsible for source binding, current ownership,
leases, identity over all calls, resource reservation and final revalidation.
No member content, graph of paths, installation, acceptance or ACK is returned.
"""

from __future__ import annotations

from hashlib import sha256
import re
import stat
from collections.abc import Callable
import zlib

from stockagent.data_sync import packed_zip_selection as z

__all__ = ["verify_pack"]

_HEX = re.compile("[0-9a-f]{64}")
_MIB = 1024 * 1024
_LIMIT = 8 * _MIB
_CHUNK = 128 * 1024
_TAIL = 4 * _MIB
_MAX_INPUT = 8 * 1024 * _MIB
_MAX_OUTPUT = 16 * 1024 * _MIB


def _integer(x, lower, upper):
    return type(x) is int and lower <= x <= upper


def _index(members, logical):
    z.require(
        type(members) in (tuple, list) and 1 <= len(members) <= z.MAX_MEMBERS,
        "member count",
    )
    entries = {}
    size = 0
    names = 0
    for row in members:
        z.require(type(row) is tuple and len(row) == 4, "member tuple")
        name, length, digest, mode = row
        z.valid_name(name)
        names += len(name.encode("utf8"))
        z.require(names <= _TAIL and name not in entries, "duplicate or large index")
        z.require(_integer(length, 0, _LIMIT), "member limit")
        z.require(type(digest) is str and _HEX.fullmatch(digest), "member hash")
        z.require(_integer(mode, 0, 0o7777), "file mode")
        entries[name] = (length, digest, mode)
        size += length
    z.require(size == logical, "decoded total")
    return entries


class _Ranges:
    def __init__(self, source, size, block):
        self.size = size
        self._source = source
        self._block = block
        self._stop = size
        self._tail = []
        self._pos = 0
        self._buffer = b""
        self._used = 0
        self._sha = sha256()
        self.calls = 0
        self.charged = 0

    def _fetch(self, at, n):
        z.require(0 < n <= self._block and 0 <= at <= self.size - n, "range")
        self.charged += n
        self.calls += 1
        z.require(self.charged <= self.size, "read budget")
        b = self._source(at, n)
        z.require(type(b) is bytes and len(b) == n, "short or mutable range")
        return b

    def read(self, at, n):
        # directory() consumes an exact, gapless suffix in descending order.
        z.require(
            0 <= at < self._stop
            and at + n == self._stop
            and self.size - at <= _TAIL + 128,
            "directory boundary",
        )
        cells = [
            self._fetch(at + i, min(n - i, self._block))
            for i in range(0, n, self._block)
        ]
        data = b"".join(cells)
        self._tail.append(data)
        self._stop = at
        return data

    @property
    def offset(self):
        return self._pos - len(self._buffer) + self._used

    def pieces(self, n):
        z.require(
            0 <= n <= 2 * _LIMIT and self.offset + n <= self._stop, "payload range"
        )
        while n:
            if self._used == len(self._buffer):
                # Drop the previous block before asking a range reader to
                # allocate the next one. No caller receives the buffer.
                self._buffer = b""
                self._buffer = self._fetch(
                    self._pos, min(self._block, self._stop - self._pos)
                )
                self._sha.update(self._buffer)
                self._pos += len(self._buffer)
                self._used = 0
            count = min(n, len(self._buffer) - self._used, _CHUNK)
            start = self._used
            self._used += count
            n -= count
            yield self._buffer[start : self._used]

    def take(self, n):
        return b"".join(self.pieces(n))

    def finish(self, digest):
        z.require(
            self.offset == self._stop and self.charged == self.size, "incomplete ZIP"
        )
        for section in reversed(self._tail):
            self._sha.update(section)
        z.require(self._sha.hexdigest() == digest, "encoded SHA")


def _modes(raw, entries, index):
    # parse_central already checked the names, order, variable fields and flags.
    pos = 0
    for name in entries:
        row = z.CENTRAL.unpack_from(raw, pos)
        attrs = row[-2] >> 16
        z.require(
            stat.S_ISREG(attrs) and stat.S_IMODE(attrs) == index[name][2], "member mode"
        )
        pos += z.CENTRAL.size + row[10] + row[11] + row[12]
    z.require(pos == len(raw), "mode count")


def _plain_parts(chunks, item):
    if item.method == 0:
        yield from chunks
        return
    decoder = zlib.decompressobj(-zlib.MAX_WBITS)
    remaining = item.size
    # Never pass max_length=0 (unbounded). One spare byte detects overflow.
    parts = iter(chunks)
    wire = next(parts, b"")
    # max_length can leave output buffered in zlib even with no unconsumed_tail.
    # After the last input, drain with the same bound and require progress or EOF.
    while wire or not decoder.eof:
        z.require(not decoder.eof, "DEFLATE trailing data")
        try:
            plain = decoder.decompress(wire, min(_CHUNK, remaining + 1))
        except zlib.error as exc:
            raise z.Refused("invalid DEFLATE") from exc
        z.require(
            len(plain) <= remaining and not decoder.unused_data, "DEFLATE boundary"
        )
        remaining -= len(plain)
        z.require(
            decoder.eof or plain or len(decoder.unconsumed_tail) < len(wire),
            "stalled DEFLATE",
        )
        yield plain
        wire = decoder.unconsumed_tail or next(parts, b"")
    z.require(decoder.eof and remaining == 0, "DEFLATE boundary")


def _verify_body(stream, item, expected_sha):
    z.require(item.compressed <= _LIMIT + 65536, "compressed limit")
    if not item.size:
        z.require(item.compressed <= 5, "empty member length")
    if item.size <= _CHUNK and item.compressed <= _CHUNK:
        return len(z.decode(item, stream.take(item.compressed), expected_sha))
    length = crc = 0
    sha = sha256()
    for part in _plain_parts(stream.pieces(item.compressed), item):
        length += len(part)
        crc = zlib.crc32(part, crc)
        sha.update(part)
    z.require(length == item.size and crc == item.crc, "size or CRC")
    z.require(sha.hexdigest() == expected_sha, "original digest")
    return length


def verify_pack(
    read_at: Callable[[int, int], bytes],
    *,
    members: tuple | list,
    encoded_bytes: int,
    encoded_sha256: str,
    logical_bytes: int,
    block_size: int,
) -> dict:
    """Verify one complete pack without a second read or a full temporary copy.

    The input is an ordered list of (path, size, SHA-256, mode) tuples from
    an independently authenticated full index. Each range call must bind
    the same source, check the lease, and debit its budget before reading.
    A refusal or short read invalidates the whole result. Non-overlapping
    calls cover the suffix first, then the prefix in ascending order. The caller
    must check source identity again after return. No install or ACK is issued.

    The profile accepts 1–32,768 regular files (8 MiB each), a 4 MiB
    central directory, 8 GiB input and 16 GiB decompressed. The limit on
    each call is set by block_size (64 KiB–8 MiB). Budget separately for the index,
    directory, callback buffers and decoder. The API does not support
    arbitrary third-party ZIPs, subset releases, or untrusted digests.
    """
    z.require(callable(read_at), "missing read callback")
    z.require(_integer(block_size, 64 * 1024, _LIMIT), "block size")
    z.require(_integer(encoded_bytes, z.END.size, _MAX_INPUT), "encoded limit")
    z.require(_integer(logical_bytes, 0, _MAX_OUTPUT), "logical limit")
    z.require(
        type(encoded_sha256) is str and _HEX.fullmatch(encoded_sha256), "expected SHA"
    )
    index = _index(members, logical_bytes)
    stream = _Ranges(read_at, encoded_bytes, block_size)
    raw, count, offset, extended = z.directory(stream, len(index), _TAIL)
    entries = z.parse_central(raw, count, index, "full")
    _modes(raw, entries, index)
    plan = z.layout(entries, set(index), offset)
    z.require(len(plan) == len(index), "coverage")
    decoded = 0
    for item, header, trailer in plan:
        z.require(item.offset == stream.offset, "local order")
        z.verify_local(stream.take(header), item)
        decoded += _verify_body(stream, item, index[item.name][1])
        if trailer:
            fmt = z.DESC64 if trailer == z.DESC64.size else z.DESC
            z.require(
                fmt.unpack(stream.take(trailer))
                == (0x08074B50, item.crc, item.compressed, item.size),
                "data descriptor",
            )
    z.require(decoded == logical_bytes, "decoded bytes")
    stream.finish(encoded_sha256)
    return dict(
        encoded_sha256=encoded_sha256,
        input_bytes=stream.charged,
        decoded_bytes=decoded,
        range_calls=stream.calls,
        directory_bytes=len(raw),
        directory_sha256=sha256(raw).hexdigest(),
        zip64_end=extended,
        members=count,
        descriptors=sum(bool(t) for _, _, t in plan),
        offsets_over_u32=sum(e.offset > z.U32 for e, _, _ in plan),
    )
