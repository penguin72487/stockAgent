"""Verify whole ZIPs through a caller's bounded, lease-aware range reader."""

import io
from hashlib import sha256
import random
import stat
import struct
import zipfile
import zlib

import pytest

from stockagent.data_sync.packed_zip_selection import Refused
from stockagent.data_sync.packed_zip_verification import verify_pack


class _Pipe(io.BytesIO):
    def seek(self, *args):
        raise OSError("not seekable")


def _sha(b):
    return sha256(b).hexdigest()


def _archive(
    monkeypatch,
    *,
    pipe=False,
    large_offsets=False,
    level=6,
    shuffle=False,
    size=132047,
    force=None,
):
    out = _Pipe() if pipe else io.BytesIO()
    rows = []
    data = [
        ("early/a", b"a" * size, 8),
        ("later/空", b"", 8),
        ("index/1", random.Random(3108).randbytes(size), 0),
        ("misc/深度", random.Random(812).randbytes(size), 8),
        ("misc/footer", b"", 0),
    ]
    with monkeypatch.context() as m:
        if large_offsets:
            m.setattr(zipfile, "ZIP64_LIMIT", 65536)
        with zipfile.ZipFile(out, "w") as writer:
            for i, (name, body, method) in enumerate(data):
                mode = 0o600 + i
                entry = zipfile.ZipInfo(name)
                entry.create_system = 3
                entry.external_attr = (stat.S_IFREG | mode) << 16
                entry.compress_type = method
                entry.file_size = len(body)
                if hasattr(entry, "compress_level"):
                    entry.compress_level = level
                else:
                    entry._compresslevel = level
                with writer.open(
                    entry, "w", force_zip64=large_offsets if force is None else force
                ) as f:
                    assert f.write(body) == len(body)
                rows.append((name, len(body), _sha(body), mode))
            if shuffle:
                writer.filelist.sort(key=lambda e: e.filename)
                rows.sort()
    raw = out.getvalue()
    with zipfile.ZipFile(io.BytesIO(raw)) as independent:
        assert [x.filename for x in independent.infolist()] == [r[0] for r in rows]
        for name, body, _ in data:
            assert independent.read(name) == body
    return raw, dict(
        members=rows,
        encoded_bytes=len(raw),
        encoded_sha256=_sha(raw),
        logical_bytes=sum(r[1] for r in rows),
        block_size=65536,
    )


def _read(raw, kw, *, transform=lambda b: b, abort=None):
    intervals = []

    def read(off, n):
        assert 0 < n <= kw["block_size"]
        assert 0 <= off < len(raw) and off + n <= len(raw)
        intervals.append((off, off + n))
        if len(intervals) == abort:
            raise TimeoutError("lost reader")
        return transform(raw[off : off + n])

    r = verify_pack(read, **kw)
    order = sorted(intervals)
    assert len(order) == r["range_calls"]
    assert order[0][0] == 0 and order[-1][1] == len(raw)
    assert all(a[1] == b[0] for a, b in zip(order, order[1:]))
    assert r["input_bytes"] == len(raw) and r["decoded_bytes"] == kw["logical_bytes"]
    assert r["encoded_sha256"] == _sha(raw)
    assert r["members"] == len(kw["members"])
    return r


@pytest.mark.parametrize("pipe", [False, True])
@pytest.mark.parametrize("large_offsets", [False, True])
@pytest.mark.parametrize("level", [0, 1, 9])
def test_each_byte_once_with_store_deflate_and_different_directory_order(
    monkeypatch, pipe, large_offsets, level
):
    raw, kw = _archive(
        monkeypatch, pipe=pipe, large_offsets=large_offsets, level=level, shuffle=True
    )
    r = _read(raw, kw)
    assert r["descriptors"] == (5 if pipe else 0)
    assert r["zip64_end"] == large_offsets
    assert r["offsets_over_u32"] == 0
    for i in (1, r["range_calls"] // 2, r["range_calls"]):
        with pytest.raises(TimeoutError, match="lost reader"):
            _read(raw, kw, abort=i)


@pytest.mark.parametrize("size", [131071, 131072, 131073, 262144, 8388608])
def test_small_fast_path_and_streaming_boundaries(monkeypatch, size):
    raw, kw = _archive(monkeypatch, size=size)
    a = _read(raw, kw)
    b = _read(raw, kw | {"block_size": 8 << 20})
    assert (
        a["directory_sha256"] == b["directory_sha256"]
        and a["range_calls"] > b["range_calls"]
    )


def test_invalid_plan_never_opens_source(monkeypatch):
    _, kw = _archive(monkeypatch)
    rows = kw["members"]

    def never(off, n):
        pytest.fail("invalid BEFORE input")

    def swap(field, value):
        return [
            tuple(value if i == field else v for i, v in enumerate(rows[0])),
            *rows[1:],
        ]

    for k, v in [
        ("block_size", 65535),
        ("block_size", 8388609),
        ("block_size", True),
        ("encoded_bytes", 8589934593),
        ("encoded_bytes", 21),
        ("encoded_bytes", 1.5),
        ("logical_bytes", True),
        ("logical_bytes", kw["logical_bytes"] - 1),
        ("logical_bytes", 17179869185),
        ("encoded_sha256", "f" * 63),
        ("encoded_sha256", "A" * 64),
        ("members", []),
        ("members", [rows[0]] * 32769),
        ("members", [*rows, rows[-1]]),
        ("members", swap(0, "../a")),
        ("members", swap(0, "bad\\name")),
        ("members", swap(0, 42)),
        ("members", swap(1, True)),
        ("members", swap(1, 8388609)),
        ("members", swap(2, "bad")),
        ("members", swap(3, -1)),
        ("members", swap(3, False)),
        ("members", swap(3, 0o10000)),
        ("members", [list(r) for r in rows]),
    ]:
        with pytest.raises(Refused):
            verify_pack(never, **(kw | {k: v}))
    with pytest.raises(Refused):
        verify_pack(None, **kw)


def test_bound_index_and_callback(monkeypatch):
    raw, kw = _archive(monkeypatch)
    rows = kw["members"]
    for transform in [lambda b: b[:-1], lambda b: b + b"z", bytearray, memoryview]:
        with pytest.raises(Refused):
            _read(raw, kw, transform=transform)
    cases = [
        {"members": rows[:-1]},
        {"members": rows[::-1]},
        {"encoded_sha256": "0" * 64},
    ]
    for i in range(len(rows)):
        for field, value in ((2, "0" * 64), (3, 0o777)):
            row = tuple(value if k == field else old for k, old in enumerate(rows[i]))
            cases.append({"members": [*rows[:i], row, *rows[i + 1 :]]})
    for bad in cases:
        with pytest.raises(Refused):
            _read(raw, kw | bad)


@pytest.mark.parametrize("large_offsets", [False, True])
def test_rehashing_a_damaged_wire_does_not_hide_content_or_layout_changes(
    monkeypatch, large_offsets
):
    raw, kw = _archive(monkeypatch, pipe=True, large_offsets=large_offsets)
    positions = [
        0,
        6,
        8,
        30,
        -1,
        raw.index(b"PK\x07\x08") + 5,
        raw.index(b"PK\x01\x02") + 16,
        raw.index(b"PK\x01\x02") + 40,
    ]
    with zipfile.ZipFile(io.BytesIO(raw)) as r:
        for e in r.infolist():
            at = e.header_offset
            data = (
                at
                + 30
                + len(e.filename.encode())
                + int.from_bytes(raw[at + 28 : at + 30], "little")
            )
            if e.compress_size and not e.compress_type:
                positions.append(data + e.compress_size // 2)
            if e.compress_type:
                # A reserved block type invalidates the stream, regardless of
                # what the caller supplied as the new archive hash.
                wrong = bytearray(raw)
                wrong[data] |= 6
                with pytest.raises(Refused):
                    _read(bytes(wrong), kw | {"encoded_sha256": _sha(wrong)})
    for pos in positions:
        wrong = bytearray(raw)
        wrong[pos] ^= 1
        with pytest.raises(Refused):
            _read(bytes(wrong), kw | {"encoded_sha256": _sha(wrong)})


@pytest.mark.parametrize("large_offsets", [False, True])
def test_wire_identity_is_required_even_for_equivalent_content(
    monkeypatch, large_offsets
):
    # A different DEFLATE encoding can describe the same original. This is
    # why the full ZIP hash must also come from the trusted caller.
    raw, kw = _archive(monkeypatch, pipe=True, large_offsets=large_offsets, level=6)
    with zipfile.ZipFile(io.BytesIO(raw)) as f:
        item = f.infolist()[0]
        pos = (
            30
            + len(item.filename.encode())
            + int.from_bytes(raw[28:30], "little")
            + item.compress_size // 2
        )
    flipped = bytearray(raw)
    flipped[pos] ^= 1
    with pytest.raises(Refused):
        _read(bytes(flipped), kw)
    other, plan = _archive(monkeypatch, pipe=True, large_offsets=large_offsets, level=0)
    assert (
        plan["members"] == kw["members"]
        and plan["encoded_sha256"] != kw["encoded_sha256"]
    )
    with pytest.raises(Refused, match="encoded SHA"):
        _read(other, plan | {"encoded_sha256": kw["encoded_sha256"]})


@pytest.mark.parametrize("pipe", [False, True])
def test_inconsistent_version_on_generic_zip64_is_out_of_profile(monkeypatch, pipe):
    raw, kw = _archive(monkeypatch, pipe=pipe, large_offsets=True, force=False)
    with pytest.raises(Refused):
        _read(raw, kw)


def test_empty_stored_and_deflated_only(monkeypatch):
    for level in (0, 9):
        raw, kw = _archive(monkeypatch, pipe=True, level=level, size=0)
        assert _read(raw, kw)["decoded_bytes"] == 0


@pytest.mark.parametrize("fault", [None, "short", "suffix", "overflow", "crc"])
def test_bounded_deflate_drains_internal_output_and_still_checks_eof(fault):
    # At a capped output boundary zlib may already have consumed every wire
    # byte while still holding the final match and its end-of-block marker.
    body = bytes(131073 if fault is None else 131074)
    entry = zipfile.ZipInfo("q.txt")
    entry.create_system = 3
    entry.external_attr = (stat.S_IFREG | 0o600) << 16
    entry.compress_type = zipfile.ZIP_DEFLATED
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as writer:
        with writer.open(entry, "w", force_zip64=True) as stream:
            stream.write(body)
    raw = out.getvalue()
    with zipfile.ZipFile(io.BytesIO(raw)) as check:
        assert check.read(entry.filename) == body
        end = check.start_dir
    if fault is not None:
        # Keep the ZIP64 local sizes, central metadata and outer SHA consistent
        # so these faults must be detected when checking the DEFLATE member.
        start = end - entry.compress_size
        wire = raw[start:end]
        if fault == "short":
            wire = wire[:-1]
        elif fault == "suffix":
            wire += b"\0"
        elif fault == "overflow":
            body = body[:-1]
        crc = zlib.crc32(body) ^ (fault == "crc")
        buf = bytearray(raw[:start] + wire + raw[end:])
        end = start + len(wire)
        struct.pack_into("<I", buf, 14, crc)
        struct.pack_into("<QQ", buf, start - 16, len(body), len(wire))
        struct.pack_into("<III", buf, end + 16, crc, len(wire), len(body))
        struct.pack_into("<I", buf, len(buf) - 6, end)
        raw = bytes(buf)
    kw = dict(
        members=[(entry.filename, len(body), _sha(body), 0o600)],
        encoded_bytes=len(raw),
        encoded_sha256=_sha(raw),
        logical_bytes=len(body),
        block_size=65536,
    )
    if fault is None:
        assert _read(raw, kw)["decoded_bytes"] == len(body)
    else:
        with pytest.raises(
            Refused, match="size or CRC" if fault == "crc" else "DEFLATE"
        ):
            _read(raw, kw)
