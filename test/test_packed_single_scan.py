"""End-to-end tests for the fixed-generation packed read session."""

from contextlib import contextmanager
from dataclasses import replace
import fcntl
import gzip
import hashlib
import json
import os

import pytest

from stockagent.data_sync import packed_read_session as session
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_batch_reader import read_packed_batches


@pytest.fixture
def release(tmp_path):
    source = tmp_path / "source"
    cold = tmp_path / "cold"
    source.mkdir()
    values = {f"asset-{i:03}.bin": bytes([i]) * 96 for i in range(12)}
    for name, raw in values.items():
        (source / name).write_bytes(raw)
    snap = packed.publish_packed_snapshot(
        cold,
        "fixture",
        source,
        node_id="test",
        pack_layout="source-dataset-v1",
        pack_buckets=1,
        pack_target_bytes=192,
    )
    objects = snap.manifest["archive"]["objects"]
    assert len(objects) == 6
    sizes = [item["bytes"] for item in objects]
    options = dict(
        maximum_bytes=sum(map(len, values.values())),
        maximum_object_bytes=sum(sizes),
        batch_object_bytes=max(sizes),
    )
    return cold, snap, values, options


def _read(release, **overrides):
    cold, snap, values, options = release
    params = {"names": reversed(values), "single_scan": True, **options, **overrides}
    return read_packed_batches(cold, snap, **params)


def _owner(cold):
    return cold / ".local-state/locks/publish-retention-global.lock"


def _swap(path):
    swap = path.with_name("replacement")
    swap.write_bytes(path.read_bytes())
    os.replace(swap, path)


def _observe_leases(monkeypatch, cold, callback):
    enter = packed._existing_packed_publication_owner
    completed = []

    @contextmanager
    def watch(root, *, shared):
        assert root == cold and shared
        with enter(root, shared=shared):
            with _owner(cold).open("r+") as owner:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
        with _owner(cold).open("r+") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            completed.append(len(completed) + 1)
            callback(completed[-1])

    monkeypatch.setattr(packed, "_existing_packed_publication_owner", watch)
    return completed


@pytest.mark.parametrize("single_scan,passes", [(True, 1), (False, 7)])
def test_inventory_scans_selection_and_shared_leases(
    release, monkeypatch, single_scan, passes
):
    cold, snap, expected, _ = release
    visits = []
    originals = []
    hashed = []
    iterator = packed._iter_inventory
    verify = packed._verified_member_blocks
    sha = packed.sha256_file

    def visit(*args, **kwargs):
        visits.append(0)
        for row in iterator(*args, **kwargs):
            visits[-1] += 1
            yield row

    def blocks(*args, **kwargs):
        originals.append(kwargs["label"])
        yield from verify(*args, **kwargs)

    def checksum(path):
        if "objects" in path.parts:
            hashed.append(path)
        return sha(path)

    leases = _observe_leases(monkeypatch, cold, lambda _: None)
    monkeypatch.setattr(packed, "_iter_inventory", visit)
    monkeypatch.setattr(packed, "_verified_member_blocks", blocks)
    monkeypatch.setattr(packed, "sha256_file", checksum)
    assert _read(release, single_scan=single_scan) == expected
    assert visits == [len(expected)] * passes
    assert sorted(originals) == sorted(expected)
    assert len(leases) == 7
    assert len(hashed) == len(set(hashed)) == len(snap.manifest["archive"]["objects"])


def test_unselected_tail_is_validated_but_not_indexed(release, monkeypatch):
    cold, snap, values, _ = release
    first = min(values)
    iterator = packed._iter_inventory
    real_open = packed._open_inventory
    counts = []

    @contextmanager
    def observed(*args, **kwargs):
        with real_open(*args, **kwargs) as index:
            counts.append(len(index))
            yield index

    def invalid_tail(*args, **kwargs):
        for row in iterator(*args, **kwargs):
            if row["path"] == max(values):
                row["mode"] = -1
            yield row

    monkeypatch.setattr(packed, "_open_inventory", observed)
    assert _read(release, names=[first]) == {first: values[first]}
    assert packed.read_packed_files(
        cold,
        snap,
        names=[first],
        maximum_bytes=96,
        maximum_object_bytes=4096,
    ) == {first: values[first]}
    assert counts == [1, len(values)]
    monkeypatch.setattr(packed, "_iter_inventory", invalid_tail)
    monkeypatch.setattr(packed, "sha256_file", lambda *_: pytest.fail("early payload"))
    with pytest.raises(SnapshotError):
        _read(release, names=[first])
    assert counts == [1, len(values)]


@pytest.mark.parametrize(
    "what",
    ["owner", "inventory", "manifest", "resolution", "completed", "late", "redirect"],
)
def test_interbatch_replacement_rejects_the_entire_selection(
    release, monkeypatch, what
):
    cold, snap, _, _ = release
    objects = sorted(snap.manifest["archive"]["objects"], key=lambda row: row["sha256"])
    inventory = cold / snap.manifest["archive"]["inventory"]["relpath"]

    def replace_after_first_payload(n):
        if n != 2:
            return
        if what == "resolution":
            snap.manifest["metadata"] = {"changed": True}
        elif what == "redirect":
            parent = snap.manifest_path.parent
            original = parent.with_name("original")
            parent.rename(original)
            parent.symlink_to(original, target_is_directory=True)
        elif what == "late":
            path = cold / objects[-1]["relpath"]
            path.write_bytes(b"!" * path.stat().st_size)
        else:
            path = {
                "owner": _owner(cold),
                "manifest": snap.manifest_path,
                "inventory": inventory,
                "completed": cold / objects[0]["relpath"],
            }[what]
            _swap(path)

    completed = _observe_leases(monkeypatch, cold, replace_after_first_payload)
    result = None
    with pytest.raises(SnapshotError):
        result = _read(release)
    assert result is None and len(completed) >= 2


def test_immutable_sibling_is_allowed(release, monkeypatch):
    cold, _, expected, _ = release
    _observe_leases(monkeypatch, cold, lambda n: (cold / f"sibling{n}").mkdir())
    assert _read(release) == expected


@pytest.mark.parametrize(
    "opt",
    [
        {"single_scan": 1},
        {"single_scan": None},
        {"maximum_bytes": True},
        {"batch_object_bytes": 0},
        {"maximum_object_bytes": 4 * 1024**3 + 1},
        {"names": ["./x"]},
        {"names": ["x", "x"]},
        {"names": []},
        {"names": "abc"},
        {"names": [f"n{i}" for i in range(4097)]},
    ],
    ids=[
        "int-switch",
        "none-switch",
        "bool-limit",
        "zero",
        "too-large",
        "noncanonical",
        "duplicate",
        "empty",
        "string",
        "excessive",
    ],
)
def test_invalid_bounds_fail_before_storage(opt, monkeypatch):
    monkeypatch.setattr(
        packed,
        "_check_packed_read_authority",
        lambda *_: pytest.fail("storage touched"),
    )
    bounds = dict(maximum_bytes=1, maximum_object_bytes=10, batch_object_bytes=10)
    with pytest.raises(SnapshotError):
        _read((None, None, ["x"], bounds), **opt)


@pytest.mark.parametrize(
    "field", ["maximum_bytes", "maximum_object_bytes", "batch_object_bytes"]
)
def test_aggregate_and_individual_admission_precede_payload_io(
    release, monkeypatch, field
):
    monkeypatch.setattr(
        packed, "sha256_file", lambda *_: pytest.fail("unadmitted payload")
    )
    with pytest.raises(SnapshotError):
        _read(release, **{field: release[-1][field] - 1})


def test_repeated_chunks_charged_on_each_lease(tmp_path):
    root = tmp_path / "cold"
    source = tmp_path / "src"
    source.mkdir()
    a, b, c = [letter * 64 for letter in (b"a", b"b", b"c")]
    files = {"left.bin": a + b, "right.bin": b + c}
    for name, raw in files.items():
        (source / name).write_bytes(raw)
    snap = packed.publish_packed_snapshot(
        root,
        "fixture",
        source,
        node_id="test",
        loose_file_threshold_bytes=1,
        file_chunk_bytes=64,
        pack_buckets=1,
    )
    opts = dict(maximum_bytes=256, maximum_object_bytes=256, batch_object_bytes=128)
    fixture = root, snap, files, opts
    with pytest.raises(SnapshotError):
        _read(fixture, maximum_object_bytes=255)
    assert _read(fixture) == files


@pytest.mark.parametrize(
    "defect", ["omitted", "incomplete", "duplicate", "undercharged"]
)
def test_never_trust_advisory_totals(release, monkeypatch, defect):
    planner = session._group

    def change(*args):
        batches = planner(*args)
        if defect == "omitted":
            return batches[1:]
        if defect == "incomplete":
            return ()
        if defect == "duplicate":
            return batches + batches[-1:]
        return tuple(replace(b, encoded_bytes=0, object_count=0) for b in batches)

    monkeypatch.setattr(session, "_group", change)
    monkeypatch.setattr(
        packed, "sha256_file", lambda *_: pytest.fail("read before admission")
    )
    with pytest.raises(SnapshotError):
        _read(release, maximum_object_bytes=release[-1]["maximum_object_bytes"] - 1)


def test_multi_lease_proof_is_not_transferable(release):
    cold, snap, values, opts = release
    # This reader returns only bytes. Issuing publication proofs remains the
    # existing single-lease reader's responsibility.
    with pytest.raises(TypeError, match="capture_read_proof"):
        session.read_verified(cold, snap, names=values, capture_read_proof=True, **opts)


def test_decode_cannot_drop_or_repeat_a_member(release, monkeypatch):
    extract = packed._materialize_indexed_files
    with monkeypatch.context() as patch:
        patch.setattr(packed, "_materialize_indexed_files", lambda *a, **k: None)
        with pytest.raises(SnapshotError):
            _read(release)

    def twice(*args, **kwargs):
        extract(*args, **kwargs)
        extract(*args, **kwargs)

    monkeypatch.setattr(packed, "_materialize_indexed_files", twice)
    with pytest.raises(SnapshotError):
        _read(release)


def test_insertion_order_matches_original_batch_materialization(tmp_path):
    source, root = tmp_path / "src", tmp_path / "cold"
    source.mkdir()
    # Logical order and object hash order disagree for these two blobs.
    values = {"a": b"a", "b": b"b", "c": b"c", "d": b"d"}
    assert hashlib.sha256(values["a"]).digest() > hashlib.sha256(values["b"]).digest()
    for name, raw in values.items():
        (source / name).write_bytes(raw)
    snap = packed.publish_packed_snapshot(
        root, "fixture", source, node_id="test", loose_file_threshold_bytes=1
    )
    for bound in (1, 2, 3, 4):
        opts = dict(maximum_bytes=4, maximum_object_bytes=4, batch_object_bytes=bound)
        fixture = root, snap, values, opts
        original = _read(fixture, single_scan=False)
        assert list(_read(fixture).items()) == list(original.items())


@pytest.mark.parametrize("single_scan", [True, False])
@pytest.mark.parametrize("field", ["inventory", "object", "member"])
@pytest.mark.parametrize("number", [str, lambda n: n + 0.5])
def test_sizes_cannot_be_coerced(release, single_scan, field, number, monkeypatch):
    cold, snap, values, options = release
    manifest = json.loads(snap.manifest_path.read_bytes())
    inventory = manifest["archive"]["inventory"]
    if field == "inventory":
        inventory["bytes"] = number(inventory["bytes"])
    elif field == "object":
        obj = manifest["archive"]["objects"][0]
        obj["bytes"] = number(obj["bytes"])
    else:
        rows = packed._load_inventory(cold, manifest)
        rows[0]["size"] = number(rows[0]["size"])
        content = gzip.compress(
            b"".join(
                json.dumps(row, sort_keys=True, separators=(",", ":")).encode() + b"\n"
                for row in rows
            )
        )
        sha = hashlib.sha256(content).hexdigest()
        path = packed._object_relpath("inventories", sha, ".jsonl.gz")
        (cold / path).parent.mkdir(parents=True, exist_ok=True)
        (cold / path).write_bytes(content)
        inventory.update(sha256=sha, relpath=path.as_posix(), bytes=len(content))
    data = packed._canonical_json_bytes(manifest)
    snap.manifest_path.write_bytes(data)
    malformed = replace(
        snap, manifest=manifest, manifest_sha256=hashlib.sha256(data).hexdigest()
    )
    monkeypatch.setattr(
        packed,
        "_materialize_indexed_files",
        lambda *a, **kw: pytest.fail("decoded malformed release"),
    )
    with pytest.raises(SnapshotError):
        _read((cold, malformed, values, options), single_scan=single_scan)


def test_decoder_indexes_only_the_batch_after_full_release_validation(
    release, monkeypatch
):
    _, snap, values, _ = release
    original = packed._materialize_indexed_files
    seen = []

    def observe(root, manifest, rows, *args, **kwargs):
        ids = [item["sha256"] for item in manifest["archive"]["objects"]]
        assert len(ids) == 1
        assert {row["storage"]["object_sha256"] for row in rows} == set(ids)
        seen.extend(ids)
        return original(root, manifest, rows, *args, **kwargs)

    monkeypatch.setattr(packed, "_materialize_indexed_files", observe)
    assert _read(release) == values
    expected = [item["sha256"] for item in snap.manifest["archive"]["objects"]]
    assert len(expected) == 6 and sorted(seen) == sorted(expected)
