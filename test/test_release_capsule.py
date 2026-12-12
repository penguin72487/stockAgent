"""Byte-for-byte offline release capsules, using only tiny in-memory ZIPs."""

import hashlib
import io
import lzma
import struct
import zipfile

import pytest

from stockagent.data_sync.release_capsule import iter_capsule, pack_capsule


# Keep the wire oracle independent of the implementation's parser.
HEADER = struct.Struct("<8sBIIQQQ")
PAIR = struct.Struct("<II")
WORD = struct.Struct("<I")
A = "source/20261201T010203Z-0123456789ab.zip"
B = "source/20261202T010203Z-abcdef012345.zip"
STORED = zipfile.ZIP_STORED
DEFLATED = zipfile.ZIP_DEFLATED


def sha(data):
    return hashlib.sha256(data).hexdigest()


def archive(entries):
    sink = io.BytesIO()
    with zipfile.ZipFile(sink, "w") as z:
        z.comment = b"preserve archive comment"
        for name, body, method in entries:
            info = zipfile.ZipInfo(name, (2026, 12, 1, 1, 2, 4))
            info.comment = b"entry"
            info.extra = struct.pack("<HH", 0xCAFE, 3) + b"abc"
            info.external_attr = 0o100444 << 16
            z.writestr(info, body, compress_type=method)
            # Legal central directory extra length differs from the local one.
            info.extra = b""
    return sink.getvalue()


@pytest.fixture(scope="module")
def pair():
    shared = b"same source bytes\n" * 30
    inner = [
        archive(
            [
                ("shared.py", shared, STORED),
                ("version.py", version, DEFLATED),
                ("empty.py", b"", STORED),
            ]
        )
        for version in (shared, b"changed source bytes\n" * 20)
    ]
    raw = archive(
        [
            (A, inner[0], STORED),
            ("index.json", b'{"version":1}', DEFLATED),
            (B, inner[1], STORED),
        ]
    )
    return raw, {B: sha(inner[1]), A: sha(inner[0])}


@pytest.fixture(scope="module")
def sample(pair):
    raw, members = pair
    return raw, pack_capsule(raw, expected_sha256=sha(raw), members=members)


def decode(raw, encoded, **changes):
    trust = dict(encoded_sha256=sha(encoded), raw_sha256=sha(raw), raw_bytes=len(raw))
    trust.update(changes)
    return iter_capsule(encoded, **trust)


def reject(raw, encoded, **changes):
    # A late checksum failure after even one yielded block is not acceptable.
    with pytest.raises(ValueError):
        next(iter(decode(raw, encoded, **changes)))


def test_shared_stored_bytes_distinct_compression_and_empty_members(sample):
    raw, encoded = sample
    assert isinstance(encoded, bytes)
    magic, codec, count, total, length, plain_size, packed_size = HEADER.unpack_from(
        encoded
    )
    assert (magic, codec, count, total, length) == (b"SACZIP01", 1, 4, 6, len(raw))
    control = lzma.decompress(encoded[-packed_size:], format=lzma.FORMAT_XZ)
    assert len(control) == plain_size
    pieces = list(decode(raw, encoded))
    assert all(isinstance(part, (bytes, memoryview)) for part in pieces)
    rebuilt = b"".join(pieces)
    assert rebuilt == raw and sha(rebuilt) == sha(raw)
    with zipfile.ZipFile(io.BytesIO(rebuilt)) as outer:
        assert outer.testzip() is None
        for name in (A, B):
            with zipfile.ZipFile(io.BytesIO(outer.read(name))) as inner:
                assert inner.testzip() is None and inner.read("empty.py") == b""


def test_each_repeated_reference_has_its_own_buffer_lifetime(sample):
    raw, encoded = sample
    rebuilt = bytearray()
    for block in decode(raw, encoded):
        rebuilt.extend(block)
        if isinstance(block, memoryview):
            block.release()
    assert rebuilt == raw


@pytest.mark.parametrize("layer", ["inner", "outer"])
@pytest.mark.parametrize("fault", ["name", "compression"])
def test_local_header_must_match_central_directory(layer, fault):
    def damage(body):
        local = bytearray(body)
        assert body.startswith(b"PK\x03\x04")
        if fault == "name":
            local[30] ^= 1
        else:
            struct.pack_into("<H", local, 8, DEFLATED)
        return bytes(local)

    body = archive([("one.py", b"one", STORED)])
    if layer == "inner":
        body = damage(body)
    raw = archive([(A, body, STORED)])
    if layer == "outer":
        raw = damage(raw)
    with pytest.raises(ValueError):
        pack_capsule(raw, expected_sha256=sha(raw), members={A: sha(body)})


@pytest.mark.parametrize("fault", ["outer", "swapped", "missing", "surplus", "none"])
def test_outer_bytes_and_exact_inner_identities_are_independent(pair, fault):
    raw, pins = pair
    members = pins.copy()
    if fault == "swapped":
        members[A], members[B] = members[B], members[A]
    elif fault == "missing":
        del members[A]
    elif fault == "surplus":
        members[A.replace("20261201", "20261203")] = pins[A]
    elif fault == "none":
        members.clear()
    with pytest.raises(ValueError):
        pack_capsule(
            raw,
            expected_sha256="0" * 64 if fault == "outer" else sha(raw),
            members=members,
        )


@pytest.mark.parametrize(
    "name",
    [
        "source/invalid.zip",
        A.replace("ab.zip", "AB.zip"),
        A.replace("source/", "source/../"),
        A.replace("source/", "other/"),
        A + ".old",
    ],
)
def test_invalid_release_name_even_with_matching_hash(name):
    body = archive([("one.py", b"one", STORED)])
    raw = archive([(name, body, STORED)])
    with pytest.raises(ValueError):
        pack_capsule(raw, expected_sha256=sha(raw), members={name: sha(body)})


@pytest.mark.parametrize(
    "fault", ["not_zip", "bad_inner", "empty_inner", "deflated", "duplicate"]
)
def test_bad_zip_layout_even_with_updated_hashes(fault):
    body = archive([("one.py", b"one", STORED)])
    if fault == "bad_inner":
        body = b"not a ZIP"
    elif fault == "empty_inner":
        body = archive([])
    entries = [(A, body, DEFLATED if fault == "deflated" else STORED)]
    if fault == "duplicate":
        with pytest.warns(UserWarning, match="Duplicate name"):
            raw = archive(entries * 2)
    else:
        raw = b"not a ZIP" if fault == "not_zip" else archive(entries)
    with pytest.raises(ValueError):
        pack_capsule(raw, expected_sha256=sha(raw), members={A: sha(body)})


def test_bad_bindings_never_yield(sample):
    raw, encoded = sample
    for key in ("raw_sha256", "encoded_sha256"):
        reject(raw, encoded, **{key: "0" * 64})
    for size in (0, -1, True, float(len(raw)), len(raw) - 1, len(raw) + 1):
        reject(raw, encoded, raw_bytes=size)


def test_release_limit_counts_generations_even_if_payloads_are_identical():
    body = archive([("empty.py", b"", STORED)])
    names = [f"source/20261201T010203Z-{i:012x}.zip" for i in range(17)]
    for count in (16, 17):
        pins = dict.fromkeys(names[:count], sha(body))
        raw = archive([(name, body, STORED) for name in pins])
        if count == 17:
            with pytest.raises(ValueError):
                pack_capsule(raw, expected_sha256=sha(raw), members=pins)
        else:
            encoded = pack_capsule(raw, expected_sha256=sha(raw), members=pins)
            assert b"".join(decode(raw, encoded)) == raw


def test_requires_immutable_input_and_well_formed_pins(pair, sample):
    raw, pins = pair
    _, encoded = sample
    with pytest.raises(ValueError):
        pack_capsule(bytearray(raw), expected_sha256=sha(raw), members=pins)
    for malformed in (
        None,
        list(pins.items()),
        {**pins, A: None},
        {**pins, A: "f" * 63},
    ):
        with pytest.raises(ValueError):
            pack_capsule(raw, expected_sha256=sha(raw), members=malformed)
    reject(raw, bytearray(encoded))


@pytest.mark.parametrize("first,last,raw", [(1, 0, b"ba"), (0, 0, b"aa")])
def test_forward_or_unused_object_rejected_even_with_matching_output(first, last, raw):
    # Pin both hashes to isolate the reference-order rule from corruption.
    table = WORD.pack(1) + b"a" + WORD.pack(1) + b"b"
    recipe = PAIR.pack(0, first) + PAIR.pack(0, last)
    compressed = lzma.compress(recipe)
    header = HEADER.pack(b"SACZIP01", 1, 2, 2, len(raw), len(recipe), len(compressed))
    reject(raw, header + table + compressed)


@pytest.mark.parametrize(
    "field,value",
    [
        (0, b"SACZIP02"),
        (1, 0),
        (1, 2),
        (2, 0),
        (2, 100001),
        (3, 0),
        (3, 160001),
        (4, 512 * 1024**2 + 1),
        (5, 1),
        (5, 96 * 1024**2 + 1),
        (6, 0),
        (6, 2**64 - 1),
    ],
)
def test_header_admission_before_output(sample, field, value):
    raw, encoded = sample
    fields = list(HEADER.unpack_from(encoded))
    fields[field] = value
    altered = HEADER.pack(*fields) + encoded[HEADER.size :]
    reject(raw, altered, raw_bytes=fields[4])


@pytest.mark.parametrize(
    "fault",
    [
        "short_header",
        "payload",
        "oversized_object",
        "xz_crc",
        "truncated",
        "trailing",
        "second_stream",
        "late_reference",
        "late_gap",
        "expansion",
    ],
)
def test_corruption_rejected_with_recomputed_encoded_sha(sample, fault):
    raw, encoded = sample
    fields = list(HEADER.unpack_from(encoded))
    table = bytearray(encoded[HEADER.size : -fields[-1]])
    packed = encoded[-fields[-1] :]
    if fault == "short_header":
        return reject(raw, encoded[: HEADER.size - 1])
    if fault == "payload":
        table[WORD.size] ^= 1
    elif fault == "oversized_object":
        WORD.pack_into(table, 0, (8 << 20) + 1)
    elif fault == "xz_crc":
        packed = packed[:-1] + bytes([packed[-1] ^ 1])
    elif fault == "truncated":
        packed = packed[:-1]
    elif fault == "trailing":
        packed += b"junk"
    elif fault == "second_stream":
        packed += lzma.compress(b"")
    else:
        plain = bytearray(lzma.decompress(packed))
        pos = 0
        for _ in range(fields[3] - 1):
            gap, _ = PAIR.unpack_from(plain, pos)
            pos += PAIR.size + gap
        gap, index = PAIR.unpack_from(plain, pos)
        if fault == "late_reference":
            PAIR.pack_into(plain, pos, gap, fields[2])
        elif fault == "late_gap":
            PAIR.pack_into(plain, pos, 2**32 - 1, index)
        else:
            plain.extend(b"x" * 4096)
        packed = lzma.compress(plain, format=lzma.FORMAT_XZ)
    fields[-1] = len(packed)
    reject(raw, HEADER.pack(*fields) + bytes(table) + packed)
