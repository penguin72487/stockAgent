"""Integration checks for bounded reads across verified packed objects."""

from dataclasses import replace

import pytest

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_batch_reader import read_packed_batches
from stockagent.data_sync.packed_read_plan import plan_packed_reads


@pytest.fixture
def fixture(tmp_path):
    source = tmp_path / "src"
    root = tmp_path / "cold"
    source.mkdir()
    files = {
        "eur.parquet": b"eur" * 300,
        "usd.parquet": b"usd" * 300,
        "history.json": b'{"version":1}',
        "empty": b"",
    }
    for name, payload in files.items():
        (source / name).write_bytes(payload)
    snap = packed.publish_packed_snapshot(
        root,
        "fixture",
        source,
        node_id="test",
        pack_layout="source-dataset-v1",
        pack_buckets=1,
        pack_target_bytes=950,
    )
    sizes = [item["bytes"] for item in snap.manifest["archive"]["objects"]]
    assert len(sizes) == 2
    bounds = dict(
        maximum_bytes=sum(map(len, files.values())),
        maximum_object_bytes=sum(sizes),
        batch_object_bytes=max(sizes),
    )
    return root, snap, files, bounds


def test_verified_read_uses_shared_objects_once_and_keeps_resolution(
    fixture, monkeypatch
):
    root, snap, files, bounds = fixture
    calls = []
    original = packed.read_packed_files

    def observe(cold, resolved, **kwargs):
        assert cold == root and resolved is snap
        calls.append(kwargs)
        return original(cold, resolved, **kwargs)

    monkeypatch.setattr(packed, "read_packed_files", observe)
    assert read_packed_batches(root, snap, names=reversed(files), **bounds) == files
    assert len(calls) == 2
    assert (
        sum(row["maximum_object_bytes"] for row in calls)
        == bounds["maximum_object_bytes"]
    )
    assert all(
        row["maximum_object_bytes"] <= bounds["batch_object_bytes"] for row in calls
    )


def test_empty_original_and_one_call_case(fixture):
    root, snap, files, bounds = fixture
    assert read_packed_batches(root, snap, names=["empty"], **bounds) == {"empty": b""}
    bounds["batch_object_bytes"] = bounds["maximum_object_bytes"]
    assert read_packed_batches(root, snap, names=files, **bounds) == files


@pytest.mark.parametrize(
    "field", ["maximum_bytes", "maximum_object_bytes", "batch_object_bytes"]
)
def test_insufficient_budget_fails_before_payload_reads(fixture, field, monkeypatch):
    root, snap, files, bounds = fixture
    bounds[field] -= 1
    monkeypatch.setattr(packed, "read_packed_files", lambda *a, **k: pytest.fail())
    with pytest.raises(SnapshotError):
        read_packed_batches(root, snap, names=files, **bounds)


@pytest.mark.parametrize(
    "total,per_call", [(True, 1), (10, False), (1, 0), (1, 2), (4 * 1024**3 + 1, 1)]
)
def test_invalid_budgets_do_not_touch_storage(total, per_call):
    with pytest.raises(SnapshotError):
        read_packed_batches(
            None,
            None,
            names=["unused"],
            maximum_bytes=1,
            maximum_object_bytes=total,
            batch_object_bytes=per_call,
        )


def test_missing_duplicate_noncanonical_and_stale_fail(fixture):
    root, snap, files, bounds = fixture
    for bad in ([], ["unknown"], ["empty", "empty"], ["./empty"]):
        with pytest.raises(SnapshotError):
            read_packed_batches(root, snap, names=bad, **bounds)
    with pytest.raises(SnapshotError):
        read_packed_batches(
            root, replace(snap, manifest_sha256="0" * 64), names=files, **bounds
        )


def test_shared_chunk_is_charged_again_across_batches(tmp_path, monkeypatch):
    root, src = tmp_path / "cold", tmp_path / "src"
    src.mkdir()
    a, b, c = (letter * 64 for letter in (b"a", b"b", b"c"))
    files = {"left.bin": a + b, "right.bin": b + c}
    for name, data in files.items():
        (src / name).write_bytes(data)
    snap = packed.publish_packed_snapshot(
        root,
        "fixture",
        src,
        node_id="test",
        loose_file_threshold_bytes=1,
        file_chunk_bytes=64,
        pack_buckets=1,
    )
    assert sum(item["bytes"] for item in snap.manifest["archive"]["objects"]) == 192
    with monkeypatch.context() as patch:
        patch.setattr(packed, "read_packed_files", lambda *a, **k: pytest.fail())
        with pytest.raises(SnapshotError):
            read_packed_batches(
                root,
                snap,
                names=files,
                maximum_bytes=256,
                maximum_object_bytes=255,
                batch_object_bytes=128,
            )
    assert (
        read_packed_batches(
            root,
            snap,
            names=files,
            maximum_bytes=256,
            maximum_object_bytes=256,
            batch_object_bytes=128,
        )
        == files
    )


@pytest.mark.parametrize("fault", ["corrupt", "incomplete", "manifest"])
def test_failure_in_later_batch_never_returns_partial_data(fixture, monkeypatch, fault):
    root, snap, files, bounds = fixture
    calls = []
    original = packed.read_packed_files
    plan = plan_packed_reads(
        root,
        snap,
        names=files,
        maximum_bytes=bounds["maximum_bytes"],
        maximum_object_bytes=bounds["batch_object_bytes"],
    )
    first, last = plan.batches

    def intervene(cold, resolved, **kwargs):
        names = kwargs["names"]
        calls.append(names)
        if names == last.names:
            if fault == "incomplete":
                return {}
            if fault == "manifest":
                snap.manifest_path.write_bytes(snap.manifest_path.read_bytes() + b" ")
            else:
                with packed._open_inventory(root, snap.manifest) as entries:
                    member = next(
                        r for r in entries if r["path"] in names and r["size"]
                    )
                digest, _ = next(
                    iter(packed._storage_extents(member["storage"], member["size"]))
                )
                obj = next(
                    r
                    for r in snap.manifest["archive"]["objects"]
                    if r["sha256"] == digest
                )
                path = root / obj["relpath"]
                path.write_bytes(b"!" * obj["bytes"])
        return original(cold, resolved, **kwargs)

    monkeypatch.setattr(packed, "read_packed_files", intervene)
    result = None
    with pytest.raises(SnapshotError):
        result = read_packed_batches(root, snap, names=files, **bounds)
    assert result is None and calls == [first.names, last.names]


@pytest.mark.parametrize(
    "defect", ["missing", "empty", "duplicate", "other", "encoded", "objects"]
)
def test_refuse_inconsistent_plan_before_io(fixture, monkeypatch, defect):
    from stockagent.data_sync import packed_batch_reader as reader

    root, snap, files, bounds = fixture
    plan = plan_packed_reads(
        root,
        snap,
        names=files,
        maximum_bytes=bounds["maximum_bytes"],
        maximum_object_bytes=bounds["batch_object_bytes"],
    )
    a, b = plan.batches
    cases = {
        "missing": (a,),
        "empty": (),
        "duplicate": (replace(a, names=a.names * 2), b),
        "other": (replace(a, names=("other", *a.names[1:])), b),
        "encoded": (
            replace(a, encoded_bytes=bounds["batch_object_bytes"] + 1),
            replace(b, encoded_bytes=1),
        ),
        "objects": (replace(a, object_count=256), b),
    }
    monkeypatch.setattr(
        reader,
        "plan_packed_reads",
        lambda *a, **k: replace(plan, batches=cases[defect]),
    )
    monkeypatch.setattr(packed, "read_packed_files", lambda *a, **k: pytest.fail())
    with pytest.raises(SnapshotError):
        read_packed_batches(root, snap, names=iter(files), **bounds)


def test_reject_string_and_stop_consuming_excess_names(fixture):
    root, snap, _, bounds = fixture

    def excessive():
        yield from (str(i) for i in range(4097))
        pytest.fail("read beyond selection bound")

    for bad in ("empty", b"empty", excessive()):
        with pytest.raises(SnapshotError):
            read_packed_batches(root, snap, names=bad, **bounds)
