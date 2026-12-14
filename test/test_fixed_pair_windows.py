"""Windowed fixed-generation comparisons against the native SQLite baseline."""

from collections import Counter
from copy import deepcopy
import fcntl
from hashlib import sha256
from io import BytesIO

import polars as pl
import pytest

from scripts import audit_binance_archive_generation as audit
from stockagent.data_sync import binance_generation_comparison as comparison
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.fixed_pair_windows import compare_fixed_parquet
from stockagent.data_sync.fixed_snapshot_spool import FixedSnapshotSpool

PLAN = "archive_plan.parquet"
LIFE = "instrument_lifecycle.parquet"
FIRST = "partitions/spot/BTCUSDT/2026-10.parquet"
LAST = "partitions/spot/BTCUSDT/2026-11.parquet"
BAD = "partitions/duplicate.parquet"
SIDES = ("public", "private")


def candle(t, price=1.0):
    fields = dict.fromkeys(comparison.CANDLE_VALUES, 1.0)
    return dict(
        fields,
        market="spot",
        symbol="BTCUSDT",
        open_time=t,
        close_time=t + 59,
        close=price,
    )


def parquet(rows):
    output = BytesIO()
    pl.DataFrame(rows).write_parquet(output)
    return output.getvalue()


def binding(data):
    return dict(size=len(data), sha256=sha256(data).hexdigest())


@pytest.fixture
def pair(tmp_path, monkeypatch):
    monkeypatch.setattr(packed, "_notify_packed_publication", lambda *a, **kw: None)
    # Deliberately interleaved. In path order the two controls share a
    # window and each large candle pair needs one complete window.
    life = dict(market="spot", symbol="BTCUSDT")
    inputs = {
        LAST: ([candle(5), candle(6)], [candle(6), candle(5)]),
        PLAN: (
            [dict(key="a", state="pending")],
            [dict(key="a", state="complete"), dict(key="b", state="complete")],
        ),
        FIRST: ([candle(1), candle(2)], [candle(2, price=2.0), candle(3)]),
        LIFE: ([life], [life, dict(life, symbol="ETHUSDT")]),
    }
    records = {name: {} for name in inputs}
    options = dict(guard=lambda: None)
    for i, (side, root_key, snapshot_key) in enumerate(
        (("public", "cold", "current"), ("private", "private_root", "private"))
    ):
        root = tmp_path / side
        source = tmp_path / (side + "-source")
        bodies = {name: parquet(rows[i]) for name, rows in inputs.items()}
        for name, raw in bodies.items():
            records[name][side] = binding(raw)
        bodies[BAD] = parquet([candle(30), candle(30)])
        for name, raw in bodies.items():
            path = source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
        snap = packed.publish_packed_snapshot(
            root,
            "fixture",
            source,
            node_id="test",
            pack_layout="source-dataset-v1",
            loose_file_threshold_bytes=min(len(bodies[FIRST]), len(bodies[LAST])),
        )
        assert {row["kind"] for row in snap.manifest["archive"]["objects"]} == {
            "blob",
            "pack",
        }
        options[root_key] = root
        options[snapshot_key] = snap
        options[side + "_manifest_sha256"] = snap.manifest_sha256
        (source / PLAN).write_bytes(b"mutable source has advanced")

    sizes = {name: sum(row[s]["size"] for s in SIDES) for name, row in records.items()}
    limit = max(sizes.values())
    controls = sizes[PLAN] + sizes[LIFE]
    assert controls <= limit < min(controls + sizes[FIRST], sizes[FIRST] + sizes[LAST])
    options["maximum_window_bytes"] = limit
    return records, options


def baseline(tmp_path, records, options):
    spool = FixedSnapshotSpool(
        tmp_path / "scratch.sqlite",
        {"plan": "fixed"},
        records,
        maximum_file_bytes=64 << 20,
        maximum_side_bytes=4 << 30,
    )
    report = dict(
        categories={}, differences=[], files_completed=0, logical_bytes_completed=0
    )
    try:
        proofs = audit.compare_fixed_members(
            spool,
            records,
            cold=options["cold"],
            current=options["current"],
            private_root=options["private_root"],
            private=options["private"],
            report=report,
            guard=options["guard"],
            save_status=lambda *_: None,
        )
        return report, proofs
    finally:
        spool.remove()


def fingerprint(root):
    return {
        path: (path.stat().st_ino, path.stat().st_ctime_ns, binding(path.read_bytes()))
        for path in root.rglob("*")
        if path.is_file()
    }


def test_ordered_windows_match_spool_without_holding_locks(pair, tmp_path, monkeypatch):
    records, options = pair
    original = deepcopy(records)
    report, proofs = baseline(tmp_path, records, options)
    before = fingerprint(tmp_path)
    scans = Counter()
    compared = []
    inventory = packed._iter_inventory
    compare = comparison.compare_parquet

    def watch(root, manifest):
        total = sum(
            manifest["source"][key] for key in ("files", "directories", "symlinks")
        )
        count = 0
        for row in inventory(root, manifest):
            count += 1
            yield row
        assert count == total
        scans[root] += 1

    def unlocked(path, original, newer):
        assert binding(original) == records[path]["public"]
        assert binding(newer) == records[path]["private"]
        for root in (options["cold"], options["private_root"]):
            with (root / ".local-state/locks/publish-retention-global.lock").open(
                "rb"
            ) as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        compared.append(path)
        return compare(path, original, newer)

    monkeypatch.setattr(packed, "_iter_inventory", watch)
    monkeypatch.setattr(comparison, "compare_parquet", unlocked)
    monkeypatch.setattr(
        FixedSnapshotSpool, "__init__", lambda *a, **kw: pytest.fail("payload spool")
    )
    result = compare_fixed_parquet(records, **options)
    assert result["windows"] == 3
    assert compared == sorted(records)
    assert scans == {options["cold"]: 1, options["private_root"]: 1}
    for key in (
        "categories",
        "differences",
        "files_completed",
        "logical_bytes_completed",
    ):
        assert result[key] == report[key]
    assert [d["path"] for d in result["differences"]] == [PLAN, LIFE, FIRST]
    assert result["categories"]["candles"]["overlap_rows_with_price_change"] == 1
    for side in SIDES:
        proof = result["proofs"][side]
        for key in ("files", "logical_bytes"):
            assert proof[key] == proofs[side][key]
        assert proof["original_member_sha256_verified"] is True
        assert proof["whole_encoded_object_sha256_verified"] is False
        assert proof["independent_recovery_verified"] is False
    assert records == original and fingerprint(tmp_path) == before


def test_exact_combined_window_and_invalid_bounds(pair):
    records, options = pair
    total = sum(row[s]["size"] for row in records.values() for s in SIDES)
    for limit, count in ((total, 1), (total - 1, 2), (256 << 20, 1)):
        assert (
            compare_fixed_parquet(
                records,
                **(options | dict(maximum_window_bytes=limit, guard=lambda: True)),
            )["windows"]
            == count
        )
    for limit in (0, True, (256 << 20) + 1, options["maximum_window_bytes"] - 1):
        with pytest.raises(SnapshotError):
            compare_fixed_parquet(
                records, **(options | dict(maximum_window_bytes=limit))
            )


def test_worklist_and_manifest_bindings(pair):
    records, options = pair
    row = records[PLAN]
    invalid = [
        {},
        {"../archive_plan.parquet": row},
        {PLAN: {"private": row["private"]}},
        {f"partitions/{i}.parquet": row for i in range(4097)},
    ]
    for side in SIDES:
        for edit in (dict(size=True), dict(size=(64 << 20) + 1), dict(sha256="0" * 64)):
            invalid.append({PLAN: row | {side: row[side] | edit}})
        large = row | {side: row[side] | dict(size=64 << 20)}
        invalid.append({f"partitions/{i}.parquet": large for i in range(65)})
        with pytest.raises(SnapshotError):
            compare_fixed_parquet(
                records, **(options | {side + "_manifest_sha256": "0" * 64})
            )
    for bad in invalid:
        with pytest.raises(SnapshotError):
            compare_fixed_parquet(
                bad, **(options | dict(maximum_window_bytes=256 << 20))
            )

    # Two valid bindings to the same root cannot replace a version pair.
    same = {PLAN: {s: row["public"] for s in SIDES}}
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(
            same,
            **(
                options
                | dict(
                    private_root=options["cold"],
                    private=options["current"],
                    private_manifest_sha256=options["public_manifest_sha256"],
                )
            ),
        )


def test_matching_original_from_another_dataset_is_not_this_pair(pair, tmp_path):
    records, options = pair
    other = packed.publish_packed_snapshot(
        options["private_root"], "other", tmp_path / "private-source", node_id="test"
    )
    options.update(private=other, private_manifest_sha256=other.manifest_sha256)
    with pytest.raises(SnapshotError):
        compare_fixed_parquet({LAST: records[LAST]}, **options)


def test_guard_refuses_and_original_exception_survives(pair, monkeypatch):
    records, options = pair
    for value in (False, 1, "ok"):
        with pytest.raises(SnapshotError):
            compare_fixed_parquet(records, **(options | dict(guard=lambda v=value: v)))

    error = OSError("lease withdrawn")
    seen = []
    compare = comparison.compare_parquet

    def progress(name, old, new):
        seen.append(name)
        return compare(name, old, new)

    def guard():
        if len(seen) == len(records):
            raise error

    monkeypatch.setattr(comparison, "compare_parquet", progress)
    with pytest.raises(OSError) as caught:
        compare_fixed_parquet(records, **(options | dict(guard=guard)))
    assert caught.value is error


def blob(records, options, side):
    root, snapshot = (
        ("cold", "current") if side == "public" else ("private_root", "private")
    )
    key = records[FIRST][side]["sha256"]
    objects = options[snapshot].manifest["archive"]["objects"]
    return options[root] / next(
        o["relpath"] for o in objects if o["sha256"] == key and o["kind"] == "blob"
    )


@pytest.mark.parametrize("side", SIDES)
def test_corrupt_original_or_replaced_earlier_window(pair, monkeypatch, side):
    records, options = pair
    path = blob(records, options, side)
    compare = comparison.compare_parquet
    observed = []

    def replace_during_last(name, old, new):
        result = compare(name, old, new)
        if name == LAST:
            observed.append(name)
            replacement = path.with_suffix(".next")
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
        return result

    monkeypatch.setattr(comparison, "compare_parquet", replace_during_last)
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(records, **options)
    assert observed == [LAST]
    monkeypatch.setattr(comparison, "compare_parquet", compare)
    raw = path.read_bytes()
    path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(records, **options)


def test_valid_pins_do_not_waive_parquet_key_validation(pair, tmp_path):
    _, options = pair
    bad = {s: binding((tmp_path / (s + "-source") / BAD).read_bytes()) for s in SIDES}
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(
            {BAD: bad}, **(options | dict(maximum_window_bytes=256 << 20))
        )


@pytest.mark.parametrize("slot", ["cold", "private_root"])
def test_nonblocking_existing_owners_never_recreated(pair, slot):
    records, options = pair
    path = options[slot] / ".local-state/locks/publish-retention-global.lock"
    with path.open("rb") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(packed.PackedPublicationBusy) as error:
            compare_fixed_parquet(records, **options)
        assert error.value.shared and error.value.lock_path == path
        assert error.value.lock_identity == (path.stat().st_dev, path.stat().st_ino)
    path.rename(path.with_name("unused.lock"))
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(records, **options)
    assert not path.exists()


@pytest.mark.parametrize("slot", ["cold", "private_root"])
def test_early_metadata_swapped_after_comparison(pair, slot, monkeypatch):
    records, options = pair
    lock = options[slot] / ".local-state/locks/publish-retention-global.lock"
    calls = []
    before = comparison.compare_parquet

    def replace_owner(path, old, new):
        calls.append(path)
        if len(calls) == 1:
            lock.rename(lock.with_name("old.lock"))
            lock.touch()
        return before(path, old, new)

    monkeypatch.setattr(comparison, "compare_parquet", replace_owner)
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(records, **options)
    assert len(calls) <= 2


def test_caller_cannot_change_selected_worklist_midflight(pair, monkeypatch):
    records, options = pair
    before = comparison.compare_parquet
    seen = []

    def replace(path, old, new):
        seen.append(path)
        if len(seen) == len(records):
            records[PLAN]["public"]["sha256"] = "f" * 64
        return before(path, old, new)

    monkeypatch.setattr(comparison, "compare_parquet", replace)
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(records, **options)
    assert seen == sorted(records)


def test_changed_unselected_inventory_row_is_rejected_before_payload(pair, monkeypatch):
    records, options = pair
    base = packed._iter_inventory

    def damaged(root, manifest):
        for row in base(root, manifest):
            if row["path"] == BAD:
                yield {**row, "storage": {**row["storage"], "object_sha256": "a" * 64}}
            else:
                yield row

    monkeypatch.setattr(packed, "_iter_inventory", damaged)
    monkeypatch.setattr(
        packed, "_materialize_indexed_files", lambda *a, **kw: pytest.fail("payload")
    )
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(records, **options)


def test_location_changed_between_index_and_first_read(pair, monkeypatch):
    records, options = pair
    source = blob(records, options, "private")
    other = source.with_name("spare")
    other.write_bytes(source.read_bytes())
    normal = packed._read_object_path
    initial = packed._iter_inventory
    observed = []

    def remember(root, manifest):
        yield from initial(root, manifest)
        observed.append(root)

    def redirect(*args, **kw):
        path = normal(*args, **kw)
        if path == source and len(observed) == 2:
            return other
        return path

    monkeypatch.setattr(packed, "_iter_inventory", remember)
    monkeypatch.setattr(packed, "_read_object_path", redirect)

    def selected(*args, **kwargs):
        assert not any(r["path"] == FIRST for r in args[2])
        return read(*args, **kwargs)

    read = packed._materialize_indexed_files
    monkeypatch.setattr(packed, "_materialize_indexed_files", selected)
    with pytest.raises(SnapshotError):
        compare_fixed_parquet(records, **options)
    assert observed == [options["private_root"], options["cold"]]
