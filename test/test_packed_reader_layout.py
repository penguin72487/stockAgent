"""Boundary and failure checks for the optional fixed-release planner."""

from dataclasses import replace
import hashlib

import pytest

from stockagent.data_sync import packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_read_plan import _group, plan_packed_reads

MIB = 1024**2


def publish(cold, source, target=0, **kwargs):
    return p.publish_packed_snapshot(
        cold,
        "fixture",
        source,
        node_id="test",
        pack_layout="source-dataset-v1",
        pack_target_bytes=target,
        pack_buckets=1,
        loose_file_threshold_bytes=8 * MIB,
        **kwargs,
    )


def plan(root, snap, names, raw=64 * MIB, encoded=4096 * MIB):
    return plan_packed_reads(
        root, snap, names=names, maximum_bytes=raw, maximum_object_bytes=encoded
    )


def read(root, snap, names, raw=64 * MIB, encoded=4096 * MIB):
    return p.read_packed_files(
        root, snap, names=names, maximum_bytes=raw, maximum_object_bytes=encoded
    )


@pytest.fixture
def pair(tmp_path):
    cold, src = tmp_path / "cold", tmp_path / "src"
    src.mkdir()
    data = {f"{name}.parquet": bytes([n]) * 512 for n, name in enumerate("ab", 1)}
    for name, value in data.items():
        (src / name).write_bytes(value)
    return cold, src, data


def test_zip_overhead_shared_charge_and_exact_byte_limits(pair):
    cold, src, data = pair
    snap = publish(cold, src, target=1024)
    (obj,) = snap.manifest["archive"]["objects"]
    size = obj["bytes"]
    assert size > 1024
    result = plan(cold, snap, reversed(list(data)), 1024, size)
    (batch,) = result.batches
    assert (
        batch.encoded_bytes == size
        and batch.output_bytes == 1024
        and batch.object_count == 1
    )
    assert read(cold, snap, batch.names, 1024, size) == data
    for invoke in (plan, read):
        with pytest.raises(SnapshotError):
            invoke(cold, snap, ["a.parquet"], 512, size - 1)
        with pytest.raises(SnapshotError):
            invoke(cold, snap, ["a.parquet"], 511, size)
    split = plan(cold, snap, data, 1023, size)
    assert (
        len(split.batches) == 2
        and sum(b.encoded_bytes for b in split.batches) == 2 * size
    )


@pytest.mark.parametrize("bad", [True, -1, 0, 1.1, 64 * MIB + 1])
def test_invalid_output_cap(bad):
    with pytest.raises(SnapshotError):
        plan(None, None, ["x"], bad)


@pytest.mark.parametrize("bad", [True, 0, 4096 * MIB + 1])
def test_invalid_encoded_cap(bad):
    with pytest.raises(SnapshotError):
        plan(None, None, ["x"], encoded=bad)


@pytest.mark.parametrize(
    "bad",
    ["x", [], ["a", "a"], ["../x"], ["a//b"], ["x", 1], (f"m{i}" for i in range(4097))],
)
def test_invalid_names_rejected_before_io(bad):
    with pytest.raises(SnapshotError):
        plan(None, None, bad)


def test_object_count_and_real_four_gib_limit_without_large_allocations():
    cap = 4096 * MIB
    objects = tuple(f"{i:03}" for i in range(257))
    sizes = dict.fromkeys(objects, 1)
    rows = [("a", 1, objects[:256]), ("b", 1, objects[255:])]
    assert [b.object_count for b in _group(rows, sizes, 2, cap)] == [256, 2]
    with pytest.raises(SnapshotError):
        _group([("z", 1, objects)], sizes, 2, cap)
    assert (
        _group([("z", 64 * MIB, ("a",))], {"a": cap}, 64 * MIB, cap)[0].encoded_bytes
        == cap
    )
    with pytest.raises(SnapshotError):
        _group([("z", 1, ("a",))], {"a": cap + 1}, 64 * MIB, cap)
    assert (
        len(
            _group([(str(i), 1, ("a",)) for i in range(4096)], {"a": 1}, 4096, 1)[
                0
            ].names
        )
        == 4096
    )


def test_two_packs_split_by_encoded_bytes_and_reject_missing(pair):
    cold, src, data = pair
    snap = publish(cold, src, target=1)
    cap = max(o["bytes"] for o in snap.manifest["archive"]["objects"])
    batches = plan(cold, snap, data, encoded=cap).batches
    assert len(batches) == 2
    assert {
        n: v for b in batches for n, v in read(cold, snap, b.names, encoded=cap).items()
    } == data
    with pytest.raises(SnapshotError):
        plan(cold, snap, [*data, "absent"])
    with pytest.raises(SnapshotError):
        plan(cold, replace(snap, manifest_sha256="0" * 64), data)
    with pytest.raises(SnapshotError):
        plan(cold, replace(snap, manifest_path=src / "other"), data)


def test_valid_plan_does_not_authorize_corrupt_object(pair):
    cold, src, data = pair
    snap = publish(cold, src)
    selected = plan(cold, snap, ["a.parquet"]).batches[0]
    (obj,) = snap.manifest["archive"]["objects"]
    target = cold / obj["relpath"]
    assert target.stat().st_nlink == 1
    body = bytearray(target.read_bytes())
    body[-1] ^= 1
    target.write_bytes(body)
    assert hashlib.sha256(body).hexdigest() != obj["sha256"]
    with pytest.raises(SnapshotError, match="checksum"):
        read(cold, snap, selected.names)


def test_broken_inventory_rejected_even_if_selection_small(pair):
    cold, src, data = pair
    snap = publish(cold, src)
    path = cold / snap.manifest["archive"]["inventory"]["relpath"]
    assert path.stat().st_nlink == 1
    path.write_bytes(path.read_bytes()[:-4])
    with pytest.raises((SnapshotError, EOFError)):
        plan(cold, snap, ["a.parquet"])


@pytest.mark.parametrize("after", [False, True])
def test_retry_after_failure_at_head_boundary(pair, monkeypatch, after):
    cold, src, data = pair
    old = publish(cold, src)
    new = {**data, "c.parquet": b"third"}
    (src / "c.parquet").write_bytes(new["c.parquet"])
    write = p.atomic_write_json

    def interrupted(path, *args, **kwargs):
        if path != old.head_path:
            return write(path, *args, **kwargs)
        if after:
            write(path, *args, **kwargs)
        raise InterruptedError("injected head interruption")

    with monkeypatch.context() as patch:
        patch.setattr(p, "atomic_write_json", interrupted)
        with pytest.raises(InterruptedError, match="head interruption"):
            publish(cold, src)
    active = p.resolve_latest_packed(cold, "fixture")
    assert (active.manifest_sha256 != old.manifest_sha256) == after
    assert read(cold, active, new if after else data) == (new if after else data)
    resumed = publish(cold, src)
    if after:
        assert resumed.manifest_sha256 == active.manifest_sha256
    assert read(cold, resumed, new) == new and read(cold, old, data) == data
    assert publish(cold, src).manifest_sha256 == resumed.manifest_sha256


def test_same_object_group_that_fits_stays_together():
    rows = [("a", 7, ("A",)), ("b", 3, ("B",)), ("c", 4, ("B",))]
    batches = _group(rows, {"A": 10, "B": 10}, 10, 20)
    assert [b.names for b in batches] == [("a",), ("b", "c")]
    assert sum(b.encoded_bytes for b in batches) == 20


@pytest.mark.parametrize("which", ["inventory", "manifest"])
def test_equal_bytes_replacement_during_planning_rejected(pair, monkeypatch, which):
    from contextlib import contextmanager

    cold, src, data = pair
    snap = publish(cold, src)
    path = (
        cold / snap.manifest["archive"]["inventory"]["relpath"]
        if which == "inventory"
        else snap.manifest_path
    )
    original = p._open_inventory

    @contextmanager
    def swapped(*args, **kwargs):
        with original(*args, **kwargs) as rows:
            yield rows
        temp = path.with_name("new")
        temp.write_bytes(path.read_bytes())
        temp.replace(path)

    monkeypatch.setattr(p, "_open_inventory", swapped)
    with pytest.raises(SnapshotError, match=f"{which} changed"):
        plan(cold, snap, data)


@pytest.mark.parametrize("flaw", ["missing", "duplicate", "bytes"])
def test_benchmark_rejects_bad_coverage(pair, monkeypatch, flaw):
    from scripts import benchmark_packed_reader_layout as bench

    cold, src, data = pair
    snap = publish(cold, src)
    good = plan(cold, snap, data)
    (batch,) = good.batches
    if flaw == "missing":
        batches = (replace(batch, names=("a.parquet",), output_bytes=512),)
    elif flaw == "duplicate":
        batches = (batch, batch)
    else:
        batches = (replace(batch, output_bytes=batch.output_bytes + 1),)
    monkeypatch.setattr(
        bench, "plan_packed_reads", lambda *a, **kw: replace(good, batches=batches)
    )
    with pytest.raises(SnapshotError, match="coverage"):
        bench.compare_reads(cold, snap, data, repeat=1)


@pytest.mark.parametrize("profile", ["unsplit", "monthly", "budget"])
@pytest.mark.parametrize("incremental", [True, False])
def test_layout_reader_limits_match_actual_reader(
    tmp_path, monkeypatch, profile, incremental
):
    from scripts import benchmark_packed_reader_layout as bench

    monkeypatch.setattr(bench, "LIMIT", 3072)
    data = {f"{i}.parquet": bytes([i]) * 1024 for i in range(6)}
    proof = bench.run_trial(tmp_path, profile, data, 1, incremental)
    assert proof["verified_files"] == len(data) and proof["replay_same_manifest"]
    selection = proof["reads"]
    assert selection["single_call_exceeds_trial_cap"]
    if profile == "unsplit":
        assert selection["limited"]["oversized_member_rejected_by_reader"]
    else:
        assert len(selection["limited"]["batches"]) >= 2


def test_chunked_member_accounts_for_distinct_extents(tmp_path):
    src, root = tmp_path / "src", tmp_path / "cold"
    src.mkdir()
    data = bytes(range(128)) * 4
    (src / "a").write_bytes(data)
    snap = p.publish_packed_snapshot(
        root,
        "fixture",
        src,
        node_id="test",
        loose_file_threshold_bytes=32,
        file_chunk_bytes=64,
    )
    assert snap.manifest["schema_version"] == 2
    objects = snap.manifest["archive"]["objects"]
    assert len(objects) == 2
    limit = sum(o["bytes"] for o in objects)
    (batch,) = plan(root, snap, ["a"], len(data), limit).batches
    assert (batch.object_count, batch.encoded_bytes) == (2, limit)
    assert read(root, snap, batch.names, len(data), limit) == {"a": data}
    with pytest.raises(SnapshotError):
        plan(root, snap, ["a"], len(data), limit - 1)
