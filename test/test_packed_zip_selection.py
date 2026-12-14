"""Public contract of the optional bounded Linux ZIP reader."""

from hashlib import sha256
import io
import os
import zipfile

import pytest

from stockagent.data_sync.packed_zip_selection import Refused, identity, read_selected


class _Stream(io.BytesIO):
    def seek(self, *args):
        raise io.UnsupportedOperation("streaming writer")


@pytest.fixture
def pair(tmp_path, monkeypatch):
    # Exercise real ZIP64 end records and signed descriptors on tiny members.
    data = {"early": b"early-data", "skip": b"x" * 300, "late-月": b"last"}
    buf = _Stream()
    with monkeypatch.context() as patch:
        patch.setattr(zipfile, "ZIP64_LIMIT", 128)
        with zipfile.ZipFile(buf, "w") as archive:
            for name, body in data.items():
                with archive.open(name, "w", force_zip64=True) as writer:
                    writer.write(body)
    path = tmp_path / "pair.zip"
    path.write_bytes(buf.getvalue())
    with zipfile.ZipFile(path) as archive:
        _, skip, last = archive.infolist()
        assert all(i.flag_bits & 8 for i in archive.infolist())
        forbidden = (skip.header_offset, last.header_offset)
    with path.open("rb", buffering=0) as file:
        fd = file.fileno()
        file.seek(7)
        options = dict(
            expected_identity=identity(os.fstat(fd)),
            members=[
                (name, len(body), sha256(body).hexdigest())
                for name, body in data.items()
            ],
            names=["late-月", "early"],
            member_selection="full",
            maximum_input_bytes=len(buf.getvalue()) - (forbidden[1] - forbidden[0]),
            maximum_output_bytes=len(data["early"]) + len(data["late-月"]),
            tick=lambda: None,
        )
        yield fd, options, forbidden
        assert file.tell() == 7


@pytest.mark.parametrize("mode", ["full", "subset"])
def test_zip64_pair_reads_only_selected_extents_and_charges_once(
    pair, monkeypatch, mode
):
    fd, opts, (left, right) = pair
    if mode == "subset":
        opts["members"].pop(1)
    opts["member_selection"] = mode
    native = os.pread
    events = []
    calls = []

    def guard():
        events.append("tick")
        return True

    def observed(handle, length, offset):
        assert offset + length <= left or offset >= right
        assert os.lseek(handle, 0, os.SEEK_CUR) == 7
        block = native(handle, length, offset)
        assert os.lseek(handle, 0, os.SEEK_CUR) == 7
        events.append("read")
        calls.append((offset, offset + length))
        return block

    monkeypatch.setattr(os, "pread", observed)
    opts["tick"] = guard
    files, report = read_selected(fd, **opts)
    assert list(files.items()) == [("early", b"early-data"), ("late-月", b"last")]
    assert report["zip64_end"] and report["selected_descriptors"] == 2
    assert report["directory_entries"] == 3 and report["indexed_entries"] == len(
        opts["members"]
    )
    assert report["selection"] == mode and report["selected"] == 2
    assert report["membership_checked"] and report["selected_local_headers_checked"]
    assert (
        report["selected_sha256_verified"]
        and not report["whole_object_sha256_verified"]
    )
    assert not report["unselected_contents_verified"]
    assert report["decoded_bytes"] == opts["maximum_output_bytes"]
    assert (
        report["input_bytes"]
        == sum(b - a for a, b in calls)
        == opts["maximum_input_bytes"]
    )
    ordered = sorted(calls)
    assert all(a[1] <= b[0] for a, b in zip(ordered, ordered[1:]))
    assert report["pread_calls"] == len(calls) == 10
    assert events == ["tick"] + ["tick", "read", "tick"] * len(calls) + ["tick"]

    baseline = calls.copy()
    for key, limit, permitted in (
        ("maximum_output_bytes", report["decoded_bytes"], 0),
        ("maximum_input_bytes", report["input_bytes"], 4),
        ("maximum_directory_bytes", report["directory_bytes"], 3),
    ):
        schedule = baseline[:permitted]
        calls.clear()
        with pytest.raises(Refused, match="budget"):
            read_selected(fd, **{**opts, key: limit - 1})
        assert calls == schedule


def test_full_requires_every_entry_and_subset_still_requires_order(pair):
    fd, opts, _ = pair
    a, skip, b = opts["members"]
    for mode, rows in [
        ("full", [a, b]),
        ("full", [a, b, skip]),
        ("subset", [b, a]),
        ("subset", [a, ("extra", *skip[1:]), b]),
    ]:
        with pytest.raises(Refused, match="membership or order"):
            read_selected(fd, **{**opts, "member_selection": mode, "members": rows})
    opts["members"][1] = (skip[0], skip[1] + 1, skip[2])
    with pytest.raises(Refused, match="manifest size"):
        read_selected(fd, **opts)


def test_lease_guard_is_required_and_checks_exact_return_type(pair, monkeypatch):
    fd, opts, _ = pair
    monkeypatch.setattr(os, "pread", lambda *_: pytest.fail("unexpected read"))
    del opts["tick"]
    with pytest.raises(TypeError):
        read_selected(fd, **opts)
    with pytest.raises(Refused):
        read_selected(fd, **opts, tick=None)
    for value in (False, 0, 1, "ok"):
        with pytest.raises(Refused, match="owner guard"):
            read_selected(fd, **opts, tick=lambda: value)


def test_request_cap_is_separate_from_index_size(tmp_path):
    path = tmp_path / "many.zip"
    names = [str(i) for i in range(4097)]
    digest = sha256(b"x").hexdigest()
    with zipfile.ZipFile(path, "w") as archive:
        for name in names:
            archive.writestr(name, b"x")
    with path.open("rb") as file:
        fd = file.fileno()
        options = dict(
            expected_identity=identity(os.fstat(fd)),
            members=[(n, 1, digest) for n in names],
            member_selection="full",
            maximum_input_bytes=path.stat().st_size,
            maximum_output_bytes=len(names),
            tick=lambda: True,
        )
        result, report = read_selected(fd, names=names[:-1], **options)
        assert list(result) == names[:-1] and report["selected"] == 4096
        with pytest.raises(Refused, match="request count"):
            read_selected(fd, names=names, **options)


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("digest", "original digest"),
        ("short", "short pread"),
        ("lost", "file changed"),
        ("cancel", "owner guard"),
        ("deadline", "expired"),
    ],
)
def test_late_failure_returns_neither_data_nor_receipt(
    pair, monkeypatch, fault, reason
):
    fd, opts, _ = pair
    name, size, _ = opts["members"][-1]
    if fault == "digest":
        opts["members"][-1] = (name, size, "0" * 64)
    native = os.pread
    reads = 0
    ticks = 0

    def observe(handle, length, offset):
        nonlocal reads
        reads += 1
        block = native(handle, length, offset)
        if reads == 10:
            if fault == "short":
                return block[:-1]
            if fault == "lost":
                info = os.fstat(fd)
                os.utime(fd, ns=(info.st_atime_ns, info.st_mtime_ns + 2_000_000_000))
        return block

    def guard():
        nonlocal ticks
        ticks += 1
        if ticks == 22:
            if fault == "cancel":
                return False
            if fault == "deadline":
                raise TimeoutError("expired")

    opts["tick"] = guard
    monkeypatch.setattr(os, "pread", observe)
    outcome = None
    with pytest.raises(TimeoutError if fault == "deadline" else Refused, match=reason):
        outcome = read_selected(fd, **opts)
    assert outcome is None and reads == 10


@pytest.mark.parametrize("level", [0, 1, 9])
def test_empty_deflate_is_valid_only_for_the_enrolled_wire(tmp_path, level):
    path = tmp_path / "zero.zip"
    with zipfile.ZipFile(
        path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=level
    ) as zf:
        zf.writestr("empty", b"")
    raw = path.read_bytes()
    wire = b"\x01\x00\x00\xff\xff" if level == 0 else b"\x03\x00"
    with zipfile.ZipFile(path) as zf:
        assert zf.read("empty") == b""
        assert zf.getinfo("empty").compress_size == len(wire)
    start = 30 + len("empty")
    assert raw[start : start + len(wire)] == wire

    def check():
        with path.open("rb") as f:
            return read_selected(
                f.fileno(),
                expected_identity=identity(os.fstat(f.fileno())),
                members=[("empty", 0, sha256(b"").hexdigest())],
                names=["empty"],
                member_selection="full",
                maximum_input_bytes=len(raw),
                maximum_output_bytes=1,
                tick=lambda: True,
            )

    data, report = check()
    assert data == {"empty": b""} and report["decoded_bytes"] == 0
    for i in range(start, start + len(wire)):
        broken = bytearray(raw)
        broken[i] ^= 1
        path.write_bytes(broken)
        with pytest.raises(Refused, match="empty DEFLATE"):
            check()
