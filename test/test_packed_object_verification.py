"""Only authenticated inventory rows may be decoded by the object verifier."""

from hashlib import sha256
import io
import stat
import struct
import zipfile

import pytest

from stockagent.data_sync import packed_zip_verification as engine
from stockagent.data_sync.packed_object_verification import verify_object
from stockagent.data_sync.packed_zip_selection import Refused


def _sha(data):
    return sha256(data).hexdigest()


def _key(rows):
    return _sha(
        b"".join(
            struct.pack(">I", len(name.encode()))
            + name.encode()
            + bytes.fromhex(h)
            + struct.pack(">Q", n)
            for name, n, h, _ in rows
        )
    )


def _spec(raw, rows, *, kind="pack", count=None):
    return dict(
        members=rows,
        kind=kind,
        mode="full" if count is None else "subset",
        stored_count=len(rows) if count is None else count,
        encoded_bytes=len(raw),
        encoded_sha256=_sha(raw),
        indexed_sha256=_key(rows),
        logical_bytes=sum(row[1] for row in rows),
        block_size=65536,
    )


def _blob():
    raw = b"x" * 65537
    return raw, _spec(raw, [("a", len(raw), _sha(raw), 0o640)], kind="blob")


def _pack(*, shuffled=False, single=False):
    data = [("a", b"A" * 142000), ("hidden", b"opaque payload"), ("月", b"")]
    if single:
        data = data[:1]
    buf = io.BytesIO()
    rows = []
    with zipfile.ZipFile(buf, "w") as archive:
        # Directory order may differ from the order of local records.
        for name, body in reversed(data) if shuffled else data:
            item = zipfile.ZipInfo(name)
            item.create_system = 3
            item.external_attr = (stat.S_IFREG | 0o640) << 16
            archive.writestr(item, body)
            rows.append((name, len(body), _sha(body), 0o640))
        archive.filelist.sort(key=lambda entry: entry.filename)
    return buf.getvalue(), sorted(rows)


def _verify(raw, options):
    spans = []

    def read(pos, length):
        assert 0 < length <= options["block_size"]
        spans.append((pos, pos + length))
        return raw[pos : pos + length]

    result = verify_object(read, **options)
    end = 0
    for start, stop in sorted(spans):
        assert start == end < stop
        end = stop
    assert end == len(raw) == result["input_bytes"]
    assert len(spans) == result["range_calls"]
    assert result["encoded_sha256"] == _sha(raw)
    assert result["indexed_sha256"] == _key(options["members"])
    assert result["authorizes_publication"] is result["invisible_claims"] is False
    return result


@pytest.mark.parametrize("single", [False, True])
def test_full_zip_stays_native_even_with_one_row(single):
    raw, rows = _pack(shuffled=True, single=single)
    args = _spec(raw, tuple(rows))
    report = _verify(raw, args)
    base = engine.verify_pack(
        lambda i, n: raw[i : i + n],
        **{
            k: args[k]
            for k in (
                "members",
                "encoded_sha256",
                "encoded_bytes",
                "logical_bytes",
                "block_size",
            )
        },
    )
    assert base.items() <= report.items()
    assert report["mode_checked"] and report["crc32_files"] == len(rows)
    # An alias may retain subset semantics even when all rows are active.
    subset = _verify(raw, _spec(raw, rows, count=len(rows)))
    assert subset.pop("opaque_body_bytes") == 0 and subset == report


def test_subset_skips_body_but_binds_all_encoded_bytes(monkeypatch):
    raw, rows = _pack(shuffled=True)
    active = rows[::2]
    args = _spec(raw, active, count=3)
    decoded = []
    original = engine._verify_body

    def record(stream, item, digest):
        decoded.append(item.name)
        assert item.name != "hidden"
        return original(stream, item, digest)

    monkeypatch.setattr(engine, "_verify_body", record)
    r = _verify(raw, args)
    assert decoded == ["月", "a"]
    assert r["opaque_entries"] == 1 and r["opaque_body_bytes"] == len(b"opaque payload")
    assert r["crc32_files"] == r["indexed_files"] == 2 and r["members"] == 3
    assert r["decoded_bytes"] == 142000
    changed = raw.replace(b"opaque payload", b"Opaque payload")
    with pytest.raises(Refused):
        _verify(changed, args)
    # A newly pinned wire has no implicit CRC assertion for an inactive body.
    assert _verify(changed, _spec(changed, active, count=3))["opaque_entries"] == 1
    monkeypatch.undo()
    with pytest.raises(Refused):
        _verify(changed, _spec(changed, rows))


def test_blob_no_crc_no_mode_no_zip_fallback():
    raw, args = _blob()
    r = _verify(raw, args)
    assert r["range_calls"] == 2 and r["members"] is None
    assert not r["mode_checked"] and r["crc32_files"] == r["directory_bytes"] == 0
    with pytest.raises(Refused):
        _verify(raw, args | {"kind": "pack"})


@pytest.mark.parametrize("profile", ["blob", "full", "subset"])
def test_invalid_binding_and_member_mutation(profile):
    if profile == "blob":
        raw, args = _blob()
    else:
        raw, rows = _pack()
        args = _spec(raw, rows) if profile == "full" else _spec(raw, rows[::2], count=3)
    frozen = tuple(args["members"])

    def never(*args):
        pytest.fail("bad request was read")

    for invalid in (
        {"indexed_sha256": "0" * 64},
        {"stored_count": True},
        {"kind": "zip"},
        {"mode": "auto"},
        {"members": []},
        {"members": [list(row) for row in frozen]},
        {"members": [(*row[:3], False) for row in frozen]},
        {"block_size": 65535},
        {"logical_bytes": True},
        {"encoded_sha256": b"0" * 64},
    ):
        with pytest.raises(Refused):
            verify_object(never, **(args | invalid))
    if profile == "blob":
        for bad in (
            {"mode": "subset"},
            {"stored_count": 2},
            {"encoded_sha256": "0" * 64},
        ):
            with pytest.raises(Refused):
                verify_object(never, **(args | bad))
    else:
        wrong = list(reversed(frozen))
        with pytest.raises(Refused):
            verify_object(
                never, **(args | {"members": wrong, "indexed_sha256": _key(wrong)})
            )
        # The original index SHA omits modes. ZIP permissions are a separate check.
        changed = [(*row[:3], 0o600) for row in frozen]
        with pytest.raises(Refused):
            _verify(raw, args | {"members": changed})

    def mutate(pos, n):
        args["members"].clear()
        return raw[pos : pos + n]

    with pytest.raises(Refused, match="inventory changed"):
        verify_object(mutate, **args)
    with pytest.raises(Refused):
        verify_object(
            lambda i, n: bytearray(raw[i : i + n]), **(args | {"members": frozen})
        )

    def stop(pos, n):
        raise TimeoutError("lease")

    with pytest.raises(TimeoutError):
        verify_object(stop, **(args | {"members": frozen}))
