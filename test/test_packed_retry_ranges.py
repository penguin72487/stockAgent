"""Native journal parity for the disposable range index, never ZIP delivery."""

from contextlib import contextmanager
from hashlib import sha256
import json
from shutil import copy2

import pytest

from stockagent.data_sync import packed_metadata, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_retry_ranges import RangeHints
from stockagent.data_sync.packed_retry_runs import InvalidRun
from stockagent.data_sync.packing_checkpoint import SealedPackHints

GRANT = 1 << 20
NAMES = ("a/0", "a/8", 'b/"', "b/測", "日/2", "日/7")


@pytest.fixture
def scope(tmp_path, monkeypatch):
    # Even a zero-credit native spill stays in this test's private filesystem.
    monkeypatch.setattr(
        packed_metadata, "_metadata_scratch_location", lambda: (tmp_path, 0, False)
    )
    cold, source = tmp_path / "cold", tmp_path / "source"
    cold.mkdir()
    source.mkdir()
    return tmp_path / "journal", cold, source, "finmind-free"


def admit(scope, label, names):
    """Use the native writer with a same-size placeholder for the pack."""
    writer = SealedPackHints(*scope)
    raw = label.encode()
    digest = sha256(raw).hexdigest()
    rel = packed._object_relpath("packs", digest, ".zip")
    target = scope[1] / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(raw)
    rows = [
        dict(
            path=name,
            kind="file",
            size=i,
            mode=0o640,
            sha256=sha256((label + name).encode()).hexdigest(),
            storage=dict(kind="pack", member=name, object_sha256=digest),
        )
        for i, name in enumerate(names)
    ]
    obj = dict(
        kind="pack",
        bucket=0,
        sha256=digest,
        bytes=len(raw),
        relpath=rel.as_posix(),
        file_count=len(rows),
        logical_bytes=sum(r["size"] for r in rows),
    )
    key = writer.record_rows(obj, rows)
    assert key
    return writer.root / (key + ".json"), target


@pytest.fixture
def disjoint(scope):
    return [admit(scope, str(i), NAMES[i : i + 2])[0] for i in (4, 2, 0)]


@contextmanager
def loaded(scope, kind=RangeHints, *, credit=GRANT, staging=None):
    hints = kind(*scope)
    objects = {}
    with hints.member_index(credit) as rows:
        getattr(rows, "ordinary", rows)._limit = 3
        hints.load_into(rows, objects, staging=staging)
        yield hints, rows, objects


def compare(scope, names, *, strategy, ordered=True, staging=None):
    snapshots = []
    for kind in (SealedPackHints, RangeHints):
        with loaded(scope, kind, staging=staging) as (hints, rows, objects):
            if kind is RangeHints:
                assert rows.strategy == strategy
            if ordered:
                with rows.ordered_file_hints() as lookup:
                    values = [lookup(n) for n in names]
            else:
                values = [rows.take_file_hint(n) for n in names]
            snapshots.append(
                (
                    values,
                    len(rows),
                    rows.spilled,
                    objects,
                    hints.receipts,
                    hints.statistics,
                    hints.landings,
                )
            )
    assert snapshots[0] == snapshots[1]
    return snapshots[1]


@pytest.mark.parametrize("ordered", [True, False])
def test_disjoint_ranges_boundaries_holes_and_point_replay(scope, disjoint, ordered):
    names = sorted((*NAMES, "0", "a/5", "a/9", "c", "日/9"))
    if not ordered:
        names = [*reversed(names), NAMES[0], NAMES[-1]]
    values, count, spilled, *_ = compare(
        scope, names, strategy="ranges", ordered=ordered
    )
    assert count == len(NAMES) and spilled
    assert [v and v["path"] for v in values] == [
        n if n in NAMES else None for n in names
    ]


def test_interleaved_without_duplicate_names_still_uses_native(scope):
    admit(scope, "even", NAMES[::2])
    admit(scope, "odd", NAMES[1::2])
    values, count, spilled, *_ = compare(scope, NAMES, strategy="native")
    assert count == len(values) == 6 and spilled


@pytest.mark.parametrize("ordered", [True, False])
def test_touching_ranges_last_receipt_wins_even_at_boundary(scope, ordered):
    left, _ = admit(scope, "left", NAMES[:4])
    right, _ = admit(scope, "right", NAMES[3:])
    expected = json.loads(max(left, right).read_bytes())["object"]["sha256"]
    values, count, spilled, *_ = compare(
        scope, NAMES, strategy="native", ordered=ordered
    )
    assert count == len(NAMES) and spilled
    assert values[3]["storage"]["object_sha256"] == expected


def test_small_index_keeps_consuming_point_semantics(scope):
    admit(scope, "tiny", NAMES[:3])
    values, count, spilled, *_ = compare(
        scope, [NAMES[0]] * 2, strategy="native", ordered=False
    )
    assert count == 3 and not spilled
    assert values[0] and values[1] is None


@pytest.mark.parametrize("credit", [0, GRANT - 1])
def test_no_range_grant_keeps_native_spill(scope, disjoint, credit):
    with loaded(scope, credit=credit) as (_, rows, _objects):
        if not credit:
            assert type(rows) is packed_metadata.MetadataRows
        assert rows.spilled and len(rows) == len(NAMES)
        with rows.ordered_file_hints() as lookup:
            assert [lookup(n)["path"] for n in NAMES] == list(NAMES)


def test_staging_missing_rejected_and_preserved_journal(scope, tmp_path):
    stage = tmp_path / "stage"
    stage.mkdir()
    receipt, pack = admit(scope, "sealed", NAMES[:2])
    digest = json.loads(receipt.read_bytes())["object"]["sha256"]
    seal = stage / f"finmind-free-{digest}.sealed-pack"
    pack.replace(seal)
    admit(scope, "missing", NAMES[2:3])[1].unlink()
    admit(scope, "wrong-length", NAMES[3:4])[1].write_bytes(b"x")
    # Correct filename hash but invalid order: never route either row.
    data = json.loads(receipt.read_bytes())
    data["files"].reverse()
    raw = json.dumps(data).encode()
    bad = scope[0] / (sha256(raw).hexdigest() + ".json")
    bad.write_bytes(raw)
    values, _, _, _, _, stats, landings = compare(
        scope, NAMES, strategy="native", ordered=False, staging=stage
    )
    assert [v and v["path"] for v in values] == [*NAMES[:2], None, None, None, None]
    assert stats["missing_objects"] == 1 and stats["rejected"] == 2
    assert landings == {digest: seal}
    assert bad.read_bytes() == raw and seal.read_bytes() == b"sealed"


def test_changed_journal_permissions_cannot_be_used(scope, disjoint):
    hints = RangeHints(*scope)
    with hints.member_index(GRANT) as rows:
        getattr(rows, "ordinary", rows)._limit = 3
        hints.root.chmod(0o750)
        with pytest.raises(SnapshotError):
            hints.load_into(rows, {})


@pytest.mark.parametrize("next_key", ["c", "b/測"])
def test_ordered_requests_strict_even_after_a_miss(scope, disjoint, next_key):
    with loaded(scope) as (_, rows, _objects), rows.ordered_file_hints() as lookup:
        assert lookup("c") is None
        with pytest.raises(ValueError):
            lookup(next_key)


def test_mutable_lookup_result_cannot_poison_repeated_point_or_reload(scope, disjoint):
    with loaded(scope) as (_, rows, _objects):
        row = rows.take_file_hint(NAMES[0])
        row["sha256"] = "0" * 64
        row["storage"].clear()
        again = rows.take_file_hint(NAMES[0])
        assert again["sha256"] != "0" * 64 and again["storage"]["member"] == NAMES[0]
    # A changed receipt cannot seed a later retry from this index.
    disjoint[-1].write_bytes(b"{}")
    with loaded(scope) as (hints, rows, _objects):
        assert (
            rows.take_file_hint(NAMES[0]) is None and hints.statistics["rejected"] == 1
        )
        assert rows.take_file_hint(NAMES[-1])["path"] == NAMES[-1]


@pytest.mark.parametrize("ordered", [True, False])
def test_replaced_hint_inode_rejected_before_first_delivery(scope, disjoint, ordered):
    with loaded(scope) as (_, rows, _objects):
        assert rows.strategy == "ranges"
        path = disjoint[-1]
        replacement = path.with_suffix(".replacement")
        copy2(path, replacement)
        replacement.replace(path)
        with pytest.raises(InvalidRun):
            if ordered:
                with rows.ordered_file_hints() as lookup:
                    lookup(NAMES[0])
            else:
                rows.take_file_hint(NAMES[0])


@pytest.mark.parametrize("ordered,limit", [(True, 3), (False, 3), (False, 9)])
def test_replay_uses_canonical_digest_type(scope, disjoint, ordered, limit):
    path = disjoint[-1]
    doc = json.loads(path.read_bytes())
    doc["files"][0]["sha256"] = int("2" * 64)
    doc["files"][1]["path"] = doc["files"][1]["storage"]["member"] = "a/\udc80"
    body = json.dumps(doc, ensure_ascii=True).encode("ascii")
    path.rename(path.with_suffix(".original"))
    (scope[0] / (sha256(body).hexdigest() + ".json")).write_bytes(body)
    results = []
    for kind in (SealedPackHints, RangeHints):
        hints = kind(*scope)
        with hints.member_index(GRANT) as rows:
            getattr(rows, "ordinary", rows)._limit = limit
            hints.load_into(rows, {})
            names = [NAMES[0], "a/\udc80"]
            if ordered:
                with rows.ordered_file_hints() as get:
                    results.append([get(name) for name in names])
            else:
                results.append([rows.take_file_hint(name) for name in names])
    assert results[0][0]["sha256"] == "2" * 64
    assert results[0][1]["path"] == "a/\udc80"
    assert results[0] == results[1]


def test_release_last_decoded_page_at_end_of_routing(scope, disjoint, monkeypatch):
    import weakref

    class Page(list):
        pass

    read = SealedPackHints._read
    live = []

    def capture(self, path):
        doc = read(self, path)
        doc["files"] = Page(doc["files"])
        live.append(weakref.ref(doc["files"]))
        return doc

    with loaded(scope) as (_, rows, _objects):
        monkeypatch.setattr(SealedPackHints, "_read", capture)
        with rows.ordered_file_hints() as get:
            for name in NAMES:
                assert get(name)["path"] == name
                assert sum(ref() is not None for ref in live) <= 1
            assert len(live) == len(disjoint)
            rows.close()
            assert not any(ref() is not None for ref in live)
            with pytest.raises(InvalidRun):
                get("更晚")


def test_binding_change_refused_before_packing(scope, disjoint):
    with loaded(scope) as (owner, rows, _objects):
        with rows.ordered_file_hints() as get:
            assert get(NAMES[0])
            owner.binding["dataset"] = "different"
            with pytest.raises(InvalidRun):
                rows.close()
            assert rows.state == "closed"


def test_late_receipt_replacement_refused_on_next_page(scope, disjoint):
    with loaded(scope) as (_, rows, _objects):
        with rows.ordered_file_hints() as get:
            assert get(NAMES[0])
            disjoint[0].write_bytes(b"{}")
            with pytest.raises(InvalidRun):
                get(NAMES[-1])


def test_native_full_error_preserved_during_point_replay(scope, disjoint, monkeypatch):
    import sqlite3

    with loaded(scope) as (_, rows, _objects):
        full = sqlite3.OperationalError("synthetic test")
        full.sqlite_errorcode = sqlite3.SQLITE_FULL

        def stop(*_):
            raise full

        monkeypatch.setattr(rows.ordinary, "upsert", stop)
        with pytest.raises(sqlite3.Error) as caught:
            rows.take_file_hint(NAMES[0])
        assert caught.value is full
        assert rows.state == "closed"
