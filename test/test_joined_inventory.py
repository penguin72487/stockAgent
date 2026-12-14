"""Read-only joined metadata must reproduce the native logical inventory."""

from contextlib import closing, contextmanager
from dataclasses import replace
from hashlib import sha256

import pytest

from stockagent.data_sync import packed_metadata, packed_snapshots as packed
from stockagent.data_sync.portable_inventory_walk import JoinedInventory


def member(name, virtual=False, chunked=False):
    if name.endswith("/"):
        return packed._SourceEntry(
            name[:-1], "directory", 0o750, virtual_base_member=virtual
        )
    data = name.encode("utf-8", "surrogateescape")
    digest = sha256(data).hexdigest()
    storage = (
        dict(kind="chunks", chunks=[dict(bytes=len(data), object_sha256=digest)])
        if chunked
        else dict(kind="blob", object_sha256=digest)
    )
    return packed._SourceEntry(
        name,
        "file",
        0o640,
        size=len(data),
        sha256=digest,
        storage=storage,
        virtual_base_member=virtual,
    )


def inputs(chunked=False):
    # Parent directories belong to both sides, even within a single branch.
    live = ("a/", "a/n/leaf", "a!/leaf", "a-", "a./", "empty/", "a0/", "中/é", 'q/"')
    old = (
        "a/n/",
        "a/leaf",
        "a!/",
        "a./leaf",
        "a0/leaf",
        "q/",
        "q/x\nz",
        "中/",
        "中/e\u0301",
    )
    return (
        [member(n, False, chunked) for n in live],
        [member(n, True, chunked) for n in old],
    )


def table(limit=1):
    return packed_metadata.MetadataRows(
        packed._entry_record,
        packed._entry_from_record,
        memory_rows=limit,
        volatile_index_bytes=16 << 20,
    )


@contextmanager
def pair(live, old):
    with table() as physical, table() as retained:
        for rows, items in ((physical, live), (retained, old)):
            rows.extend(reversed(items))
            rows.sort(key=lambda e: e.path)
        yield physical, retained


def portable(rows):
    with closing(rows.in_portable_walk_order()) as stream:
        return list(stream)


def fingerprint(ordered):
    digest = sha256()
    for entry in ordered:
        kind = b"D" if entry.kind == "directory" else b"F"
        digest.update(
            kind
            + b"\0"
            + entry.path.encode("utf-8", "surrogateescape")
            + b"\0"
            + str(entry.size).encode("ascii")
            + b"\0\n"
        )
    return digest.hexdigest()


@pytest.mark.parametrize("chunked", [False, True])
def test_join_preserves_every_row_fingerprint_and_gzip_bytes(tmp_path, chunked):
    live, old = inputs(chunked)
    original = tmp_path / "original.gz"
    summary = {}
    # The oracle uses the ordinary in-memory merge, independent of the
    # SQLite range walker and of either table in the new view.
    with table(len(live) + len(old) + 1) as native:
        native.extend(live)
        packed._merge_virtual_base(native, summary, old)
        expected, expected_walk = list(native), portable(native)
        pin = packed._write_inventory(original, native)
    assert expected != expected_walk
    with pair(live, old) as sides:
        for side in sides:
            assert side.spilled
            side._db.execute("PRAGMA query_only=ON")
        before = [side._db.total_changes for side in sides]
        view = JoinedInventory(*sides)
        view.require_directory_parents()
        assert view.spilled and len(view) == len(expected)
        for i in range(2):
            assert list(view) == expected
            ordered = portable(view)
            assert ordered == expected_walk
            assert fingerprint(ordered) == summary["portable_fingerprint_sha256"]
            path = tmp_path / f"joined-{i}.gz"
            assert (
                packed._write_inventory(path, view)
                == pin
                == sha256(path.read_bytes()).hexdigest()
            )
            assert path.read_bytes() == original.read_bytes()
        assert [side._db.total_changes for side in sides] == before
        for side, items in zip(sides, (live, old), strict=True):
            assert not side._cursors and list(side) == sorted(
                items, key=lambda e: e.path
            )


def test_deep_and_interleaved_prefixes_match_portable_order():
    live, old = inputs()
    # POSIX byte escapes have an ordering, even where the native JSON
    # writer cannot serialize them. Exercise only traversal in this case.
    live.extend([member("q/\udcff"), member("q/😀")])
    old.append(member("q/\ue000", True))
    path = ""
    for i in range(259):
        path += "x/"
        (old if i % 2 else live).append(member(path, bool(i % 2)))
    old.append(member(path + "leaf", True))
    for i in range(513):
        (old if i % 2 else live).append(member(f"a/n/s-{i:04}", bool(i % 2)))
    with table(len(live) + len(old) + 1) as native, pair(live, old) as sides:
        native.extend(live + old)
        native.sort(key=lambda e: e.path)
        native.require_directory_parents()
        view = JoinedInventory(*sides)
        view.require_directory_parents()
        assert portable(view) == portable(native)
        assert list(view) == list(native)


@pytest.mark.parametrize("ordered", [False, True])
def test_preflight_required_and_abandoned_stream_closes_its_cursors(ordered):
    live, old = inputs()
    with pair(live, old) as sides:
        view = JoinedInventory(*sides)

        def stream():
            return view.in_portable_walk_order() if ordered else iter(view)

        with pytest.raises(ValueError):
            next(stream())
        view.require_directory_parents()
        with closing(stream()) as it:
            first = next(it)
        assert all(not s._cursors for s in sides)
        with closing(stream()) as it:
            result = list(it)
        assert first == result[0] and len(result) == len(live) + len(old)


@pytest.mark.parametrize(
    "defect",
    [
        "same-path",
        "kind-collision",
        "kind-payload",
        "file-parent",
        "no-parent",
        "physical-flag",
        "retained-flag",
        "symlink",
        "empty",
        "not-spilled",
        "count",
    ],
)
def test_preflight_refuses_ineligible_inputs(defect):
    live, old = inputs()
    if defect == "same-path":
        old.append(member("a-", True))
    elif defect == "kind-collision":
        old.append(member("a-/", True))
    elif defect == "file-parent":
        old.append(member("a-/leaf", True))
    elif defect == "no-parent":
        live.append(member("absent/file"))
    elif defect == "physical-flag":
        live[-1] = replace(live[-1], virtual_base_member=True)
    elif defect == "retained-flag":
        old[-1] = replace(old[-1], virtual_base_member=False)
    elif defect == "symlink":
        old.append(
            packed._SourceEntry(
                "z", "symlink", 0o777, target="a", virtual_base_member=True
            )
        )
    elif defect == "empty":
        live = [member("a/"), member("a/live")]
        old = []
    elif defect == "not-spilled":
        old = [member("a/n/", True)]
        live = [member("a/"), member("a/n/file")]
    with pair(live, old) as sides:
        if defect == "kind-payload":
            sides[0]._db.execute(
                "UPDATE entries SET kind='directory' WHERE path=?", (b"a-",)
            )
        if defect == "count":
            sides[0]._db.execute("DELETE FROM entries WHERE path=?", (b"a-",))
        with pytest.raises(ValueError):
            JoinedInventory(*sides).require_directory_parents()


@pytest.mark.parametrize(
    "ordered,side,action",
    [
        (True, 0, "close"),
        (False, 1, "close"),
        (True, 1, "modify"),
        (False, 0, "modify"),
    ],
)
def test_do_not_finish_after_either_source_changes(ordered, side, action):
    live, old = inputs()
    with pair(live, old) as sides:
        view = JoinedInventory(*sides)
        view.require_directory_parents()
        with closing(view.in_portable_walk_order() if ordered else iter(view)) as it:
            next(it)
            if action == "close":
                sides[side].close()
            else:
                row = (live, old)[side][-1]
                sides[side].update(replace(row, mode=0o600))
            with pytest.raises(ValueError):
                list(it)
        assert all(not rows._cursors for rows in sides)


def test_recheck_between_fingerprint_and_inventory_passes():
    live, old = inputs()
    with pair(live, old) as sides:
        view = JoinedInventory(*sides)
        view.require_directory_parents()
        assert len(portable(view)) == len(live) + len(old)
        sides[1].update(replace(old[-1], mode=0o600))
        with pytest.raises(ValueError):
            list(view)


def test_many_single_file_directories_use_a_fixed_number_of_selects():
    # Two sides alternate roles so a parent is always on the other side.
    live, old = [], []
    for i in range(769):
        name = f"d{i:06}/"
        if i % 2:
            live.append(member(name))
            old.append(member(name + "leaf", True))
        else:
            old.append(member(name, True))
            live.append(member(name + "leaf"))
    with table(len(live) + len(old) + 1) as native, pair(live, old) as sides:
        native.extend(live + old)
        oracle = portable(native)
        queries = []
        for side in sides:
            side._db.execute("PRAGMA query_only=ON")
            side._db.set_trace_callback(queries.append)
        view = JoinedInventory(*sides)
        view.require_directory_parents()
        assert portable(view) == oracle
        assert sum(s.startswith("SELECT ") for s in queries) <= 8
        assert all(not s._cursors for s in sides)


@pytest.mark.parametrize(
    "names",
    [
        ("a/", "a/x", "a-/", "a-/x"),  # file parent order reverses
        ("z/", "z/a", "z/a!", "z/a0", "zz"),  # root file after child
        ("a/", "a/b/", "a/b/c/", "a/b/c/x", "a/b/x", "a/leaf"),
        ("a/", "a/b/", "a/x", "b/", "b/f", "c/"),  # ordered streams interleave
        ("a/", "a/b/", "a/b/f", "a-/", "a-/q/", "a-/q/f"),
        ("a/", "b/", "c/", "d/"),  # absent file stream
        ("a", "b", "c", "d"),  # absent directory stream
    ],
)
def test_sequential_plan_and_fallback_obey_component_order(names):
    live = [member(n) for n in names[::2]]
    old = [member(n, True) for n in names[1::2]]
    with table(len(names) + 1) as native, pair(live, old) as sides:
        native.extend(live + old)
        view = JoinedInventory(*sides)
        view.require_directory_parents()
        assert portable(view) == portable(native)
        assert all(not s._cursors for s in sides)
