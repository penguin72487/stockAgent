"""One authenticated inventory for an ordered group of native object checks."""

from hashlib import sha256
import json

import pytest

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_inventory_group import verify_inventory_group
from stockagent.data_sync.packed_object_verification import _index_sha256, verify_object
from stockagent.data_sync.packed_zip_selection import Refused


GENERATION = sha256(b"lease and source generation").hexdigest()
OTHER = sha256(b"successor").hexdigest()
REFUSAL = (Refused, SnapshotError)


@pytest.fixture
def group(tmp_path):
    source, cold = tmp_path / "source", tmp_path / "cold"
    sub = source / "prices"
    sub.mkdir(parents=True)
    (sub / "月.txt").write_bytes(b"same")
    (sub / "empty").touch()
    (source / "large.bin").write_bytes(b"b" * 65537)

    # The second publication keeps a subset of the first pack and adds
    # a new full pack. The standalone blob spans two range reads.
    for value in (b"prior", b"revised"):
        (sub / "day").write_bytes(value)
        snap = packed.publish_packed_snapshot(
            cold,
            "example",
            source,
            node_id="test",
            loose_file_threshold_bytes=65536,
            pack_buckets=1,
        )

    archive = snap.manifest["archive"]
    inventory = archive["inventory"]
    objects = archive["objects"]
    assert snap.manifest["schema_version"] == 1
    assert sorted(item.get("member_selection", item["kind"]) for item in objects) == [
        "blob",
        "pack",
        "subset",
    ]
    data = {
        item["sha256"]: (cold / item["relpath"]).read_bytes()
        for item in [inventory, *objects]
    }
    members = {item["sha256"]: [] for item in objects}
    for row in packed._iter_inventory(cold, snap.manifest):
        if row["kind"] == "file":
            members[row["storage"]["object_sha256"]].append(
                (row["path"], row["size"], row["sha256"], row["mode"])
            )

    requests = tuple((key, _index_sha256(members[key])) for key in reversed(members))
    options = dict(
        manifest_sha256=snap.manifest_sha256,
        requests=requests,
        generation=GENERATION,
        witness=lambda: GENERATION,
        read_at=lambda key, start, size: data[key][start : start + size],
        maximum_inventory_bytes=inventory["bytes"],
        maximum_index_bytes=sum(
            44 + len(row[0].encode("utf-8"))
            for rows in members.values()
            for row in rows
        ),
        maximum_object_bytes=sum(item["bytes"] for item in objects),
        maximum_decoded_bytes=sum(item["logical_bytes"] for item in objects),
    )
    return snap.manifest_path.read_bytes(), options, members, inventory["sha256"]


def test_one_inventory_native_proofs_and_exact_group_limits(group):
    manifest, opts, rows, inventory = group
    read = opts["read_at"]
    objects = {
        item["sha256"]: item for item in json.loads(manifest)["archive"]["objects"]
    }
    proofs = []
    for key, index in opts["requests"]:
        item = objects[key]
        proofs.append(
            verify_object(
                lambda pos, n, k=key: read(k, pos, n),
                kind=item["kind"],
                mode=item.get("member_selection", "full"),
                stored_count=item.get("stored_file_count", item["file_count"]),
                members=rows[key],
                encoded_bytes=item["bytes"],
                encoded_sha256=key,
                logical_bytes=item["logical_bytes"],
                indexed_sha256=index,
                block_size=65536,
            )
        )
    assert sum(p["opaque_entries"] for p in proofs) == 1

    events = []
    spans = {key: [] for key in (inventory, *objects)}

    def witness():
        events.append("check")
        return GENERATION

    def observe(key, pos, n):
        assert events[-1] == "check" and 0 < n <= 65536
        events.append(key)
        spans[key].append((pos, pos + n))
        return read(key, pos, n)

    result = verify_inventory_group(
        manifest, **(opts | dict(witness=witness, read_at=observe))
    )
    assert result["objects"] == tuple(proofs)
    assert result["inventory_sha256"] == inventory
    for label in ("manifest_sha256", "generation"):
        assert result[label] == opts[label]
    for label in ("inventory_bytes", "index_bytes", "decoded_bytes"):
        assert result[label] == opts["maximum_" + label]
    assert result["input_bytes"] == opts["maximum_object_bytes"]
    assert result["authorizes_publication"] is False
    assert events[-2:] == ["check", "check"]
    assert events.count("check") >= 2 * sum(map(len, spans.values())) + 1
    for key, ranges in spans.items():
        offset = 0
        for start, stop in sorted(ranges):
            assert start == offset < stop
            offset = stop
        assert offset == (
            opts["maximum_inventory_bytes"]
            if key == inventory
            else objects[key]["bytes"]
        )


def test_unrequested_objects_skip_payload_but_not_inventory_validation(group):
    manifest, opts, _, inventory = group
    request = opts["requests"][-1:]
    selected = request[0][0]

    def only_selected(key, pos, n):
        assert key in (inventory, selected)
        return opts["read_at"](key, pos, n)

    args = opts | dict(requests=request, read_at=only_selected)
    report = verify_inventory_group(manifest, **args)
    assert [p["encoded_sha256"] for p in report["objects"]] == [selected]
    invalid = json.loads(manifest)
    invalid["source"]["directories"] += 1
    body = json.dumps(invalid).encode()
    with pytest.raises(REFUSAL):
        verify_inventory_group(
            body, **(args | dict(manifest_sha256=sha256(body).hexdigest()))
        )


def test_reject_budget_and_identity_mismatch(group):
    manifest, opts, _, _ = group
    for cap in (
        "maximum_inventory_bytes",
        "maximum_object_bytes",
        "maximum_index_bytes",
        "maximum_decoded_bytes",
    ):
        with pytest.raises(REFUSAL):
            verify_inventory_group(manifest, **(opts | {cap: opts[cap] - 1}))
    requests = opts["requests"]
    key, index = requests[-1]
    for wrong in (
        dict(manifest_sha256=OTHER),
        dict(requests=()),
        dict(requests=requests + requests[-1:]),
        dict(requests=((OTHER, index),)),
        dict(requests=((key, OTHER),)),
        dict(generation=GENERATION.upper(), witness=lambda: GENERATION.upper()),
        dict(block_size=65535),
        dict(maximum_decoded_bytes=True),
    ):
        with pytest.raises(REFUSAL):
            verify_inventory_group(manifest, **(opts | wrong))


def test_reject_changes_after_inventory_and_late_object_or_final_fence(group):
    manifest, opts, _, inventory = group

    def attempt(*, trip=None, after=None):
        checks = 0
        seen = set()

        def witness():
            nonlocal checks
            checks += 1
            return OTHER if checks == trip or after in seen else GENERATION

        def read(key, pos, n):
            assert after not in seen, "generation drift must stop subsequent reads"
            if not seen:
                assert key == inventory
            seen.add(key)
            return opts["read_at"](key, pos, n)

        verify_inventory_group(manifest, **(opts | dict(witness=witness, read_at=read)))
        return checks, seen

    checks, seen = attempt()
    for at in (1, checks):
        with pytest.raises(REFUSAL):
            attempt(trip=at)
    for key in seen:
        with pytest.raises(REFUSAL):
            attempt(after=key)


def test_bad_ranges_rejected_and_io_errors_propagate(group):
    manifest, opts, _, inventory = group
    for victim in (inventory, opts["requests"][-1][0]):
        for alter in (lambda b: b[:-1], bytearray, lambda b: bytes([b[0] ^ 1]) + b[1:]):

            def changed(key, pos, n, target=victim, mutate=alter):
                raw = opts["read_at"](key, pos, n)
                return mutate(raw) if key == target else raw

            with pytest.raises(REFUSAL):
                verify_inventory_group(manifest, **(opts | dict(read_at=changed)))

    error = OSError("read interrupted")

    def interrupted(key, pos, n):
        if key != inventory:
            raise error
        return opts["read_at"](key, pos, n)

    with pytest.raises(OSError) as caught:
        verify_inventory_group(manifest, **(opts | dict(read_at=interrupted)))
    assert caught.value is error


@pytest.mark.parametrize(
    "defect",
    ["foreign-member", "duplicate-field", "duplicate-path", "long-row", "bad-gzip"],
)
def test_unselected_damage_refuses_before_any_payload(group, defect):
    """The caller supplies a pinned but malformed inventory, not a bad outer SHA."""
    import gzip

    manifest, opts, _, inv = group
    doc = json.loads(manifest)
    info = doc["archive"]["inventory"]
    lines = gzip.decompress(opts["read_at"](inv, 0, info["bytes"])).splitlines(
        keepends=True
    )
    chosen = opts["requests"][0]
    i, hidden = next(
        (i, r)
        for i, line in enumerate(lines)
        if (r := json.loads(line))["kind"] == "file"
        and r["storage"]["object_sha256"] != chosen[0]
    )
    if defect == "foreign-member":
        hidden["storage"]["object_sha256"] = OTHER
        lines[i] = json.dumps(hidden).encode() + b"\n"
    elif defect == "duplicate-field":
        lines[i] = b'{"mode":0,' + lines[i][1:]
    elif defect == "duplicate-path":
        lines.insert(i, lines[i])
    elif defect == "long-row":
        lines[i] = lines[i].rstrip() + b" " * 16385 + b"\n"
    data = gzip.compress(b"".join(lines), mtime=0)
    if defect == "bad-gzip":
        data = data[:-1]
    info.update(bytes=len(data), sha256=sha256(data).hexdigest())
    body = json.dumps(doc).encode()
    calls = []

    def read(key, pos, n):
        calls.append(key)
        assert key == info["sha256"]
        return data[pos : pos + n]

    with pytest.raises(REFUSAL):
        verify_inventory_group(
            body,
            **(
                opts
                | dict(
                    manifest_sha256=sha256(body).hexdigest(),
                    requests=(chosen,),
                    maximum_inventory_bytes=len(data),
                    read_at=read,
                )
            ),
        )
    assert calls == [info["sha256"]]
