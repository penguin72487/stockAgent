"""Differential coverage for the read-only walk over a fixed metadata index."""

from contextlib import closing, contextmanager
from dataclasses import replace
from hashlib import sha256
import sqlite3

import pytest

from stockagent.data_sync import packed_metadata, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.portable_inventory_walk import in_portable_walk_order


@pytest.fixture(autouse=True)
def scratch(tmp_path, monkeypatch):
    root = tmp_path / "scratch"
    root.mkdir()
    monkeypatch.setattr(
        packed_metadata, "_metadata_scratch_location", lambda: (root, 0, False)
    )
    yield
    assert not list(root.iterdir())


def directory(name):
    return packed._SourceEntry(name, "directory", 0o750)


def file(name, size=0):
    return packed._SourceEntry(name, "file", 0o640, size=size)


@contextmanager
def inventory(items, limit=1):
    with packed_metadata.MetadataRows(
        packed._entry_record, packed._entry_from_record, memory_rows=limit
    ) as rows:
        rows.extend(items)
        rows.sort(key=lambda row: row.path)
        rows.require_directory_parents()
        yield rows


def walk(rows):
    with closing(in_portable_walk_order(rows)) as it:
        return list(it)


def match_native(rows):
    expected = list(rows.in_portable_walk_order())
    if not rows.spilled:
        assert walk(rows) == expected
        return
    db = rows._db
    path = rows.census_index()

    def state():
        return (
            db.total_changes,
            path.stat().st_ctime_ns,
            sha256(path.read_bytes()).digest(),
        )

    before = state()
    db.execute("PRAGMA query_only=ON")
    assert walk(rows) == expected
    assert not rows._cursors and state() == before


@pytest.mark.parametrize("limit", [1, 100])
def test_native_order_and_merged_fingerprint_match_real_census(tmp_path, limit):
    source = tmp_path / "tree"
    # Punctuation sorts on both sides of '/', and the surrogate represents
    # a non-UTF-8 POSIX byte. Sort keys and fingerprint bytes differ.
    for name in (
        "a/z/leaf",
        "a/z-",
        "a/z0",
        "a!/leaf",
        "a./leaf",
        "a0/leaf",
        "a/leaf",
        "A",
        "a-",
        "a~",
        "ß",
        "中/葉",
        "q/\udcff",
        "q/\ue000",
        "q/😀",
        "q/a\nb",
        'q/"',
        "q/é",
        "q/e\u0301",
    ):
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x" * len(name))
    (source / "empty").mkdir()
    items, census = packed._collect_entries(source)
    with inventory(reversed(items), limit) as rows:
        assert rows.spilled == (limit == 1)
        match_native(rows)
    # Rejoin a physical delta and virtual files. Preserve all payload
    # descriptors (v1 and v2 shapes) and the complete census fingerprint.
    current = [row for row in items if row.kind == "directory" or "/" not in row.path]
    previous = []
    for row in items:
        if row in current:
            continue
        digest = sha256((source / row.path).read_bytes()).hexdigest()
        storage = (
            dict(kind="chunks", chunks=[dict(bytes=row.size, object_sha256=digest)])
            if len(previous) % 2
            else dict(kind="blob", object_sha256=digest)
        )
        previous.append(
            replace(
                row,
                virtual_base_member=True,
                source_stat=None,
                storage=storage,
                sha256=digest,
            )
        )
    with inventory(current, limit) as rows:
        summary = {}
        packed._merge_virtual_base(rows, summary, reversed(previous))
        for key in (
            "files",
            "directories",
            "symlinks",
            "logical_bytes",
            "portable_fingerprint_sha256",
        ):
            assert summary[key] == census[key]
        assert list(rows) == sorted(current + previous, key=lambda row: row.path)
        match_native(rows)


def test_deep_path_does_not_use_the_python_recursion_stack():
    path = "d"
    levels = []
    for _ in range(1025):
        levels.append(directory(path))
        path += "/d"
    with inventory([*levels, file(path)]) as rows:
        match_native(rows)


def test_many_siblings_cross_native_admission_boundary(monkeypatch):
    # Including the directory gives 8,193 entries and one reserve check.
    entries = [directory("p"), *(file(f"p/{i:05}", i) for i in range(8192))]
    with inventory(reversed(entries)) as rows:
        visits = []
        monkeypatch.setattr(rows, "_check_space", lambda: visits.append(True))
        match_native(rows)
        assert visits == [True, True]  # original, then candidate
        failure = packed_metadata.MetadataWorkspaceCapacity(0, 1, 0)

        def stop():
            raise failure

        monkeypatch.setattr(rows, "_check_space", stop)
        with (
            closing(in_portable_walk_order(rows)) as it,
            pytest.raises(type(failure)) as caught,
        ):
            next(it)
        assert caught.value is failure


def test_wide_directory_frontier_and_close_midpass():
    names = [f"d{i:04}" for i in range(1031)]
    entries = (
        [directory(n) for n in names]
        + [file(n + "/shared") for n in names]
        + [file("d-")]
    )
    with inventory(reversed(entries)) as rows:
        expected = list(rows.in_portable_walk_order())
        for cut in (1, 257, len(names) + 2):
            with closing(in_portable_walk_order(rows)) as it:
                assert [next(it) for _ in range(cut)] == expected[:cut]
            assert not rows._cursors
        assert walk(rows) == expected


@pytest.mark.parametrize("path", ["missing/file", "not-dir/file"])
def test_merge_rejects_missing_or_non_directory_parent(path):
    with inventory([directory("ok"), file("not-dir")]) as rows:
        summary = {}
        with pytest.raises(SnapshotError):
            packed._merge_virtual_base(rows, summary, [file(path)])
        assert not summary


def test_spilled_index_rejects_duplicate_before_walk():
    with inventory([file("a"), directory("z")]) as rows:
        with pytest.raises(sqlite3.IntegrityError):
            rows.append(directory("a"))
        assert walk(rows) == [directory("z"), file("a")]


@pytest.mark.parametrize("damage", ["symlink", "invalid-byte", "missing-row"])
def test_precheck_rejects_invalid_tail_before_first_yield(damage):
    with inventory([file("a"), file("z")]) as rows:
        if damage == "symlink":
            rows.update(packed._SourceEntry("z", "symlink", 0o777, target="a"))
        elif damage == "invalid-byte":
            rows._db.execute("UPDATE entries SET path=? WHERE path=?", (b"z\xff", b"z"))
        else:
            rows._db.execute("DELETE FROM entries WHERE path=?", (b"z",))
        with closing(in_portable_walk_order(rows)) as it, pytest.raises(ValueError):
            next(it)


@pytest.mark.parametrize("mutation", ["same-count", "other-connection", "schema"])
def test_reject_generation_change_even_if_path_count_is_unchanged(mutation):
    with inventory([directory("root"), file("root/z"), file("a")]) as rows:
        path = rows.census_index()
        if mutation == "other-connection":
            rows._db.execute("PRAGMA journal_mode=WAL").fetchone()
        with closing(in_portable_walk_order(rows)) as it:
            assert next(it) == directory("root")
            if mutation == "same-count":
                rows.update(file("root/z", 123))
            elif mutation == "schema":
                rows._db.execute("CREATE TABLE extra(value INTEGER)")
            else:
                # Alter only the physical JSON encoding via a private writer.
                with closing(sqlite3.connect(path, timeout=0)) as other:
                    other.execute(
                        "UPDATE entries SET data=data||' ' WHERE path=?", (b"root/z",)
                    )
                    other.commit()
            with pytest.raises(ValueError):
                list(it)
        assert not rows._cursors
