"""Cursor tests with the native FinMind SQLite contract and no production inputs."""
from contextlib import closing
from hashlib import sha256
import json
import os
import sqlite3

import pytest

from tools import finmind_changes as f


def add(db, n, *, name="receipts/a.json", sha=None, sequence=None, writer="free", data="day/p.parquet"):
    rows = sorted([dict(path=k, bytes=n, sha256=format(n, "064x")) for k in (name, data)], key=lambda v: v["path"])
    payload = dict(contract="finmind_producer_batch_v1", writer=writer, receipt=name, members=rows)
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    with db:
        db.execute("INSERT OR IGNORE INTO writer_commits VALUES(?,?,?,?)",
                   (sequence, writer, sha or sha256(raw).hexdigest(), raw))


@pytest.fixture
def storage(tmp_path):
    p = tmp_path / "index.sqlite"
    with closing(f.source_seals._open(p, write=True)) as db:
        with db:
            db.execute(f._TABLE)
        yield p, db


def read(p, start=None, stop=None, limit=2, boot="first"):
    return f._page(p, boot, start, limit, stop)


def test_exact_window_and_revisions(storage):
    p, db = storage
    zero = read(p).end
    assert zero.sequence == 0 and f.Cursor.restore(zero.record()) == zero
    for i in (1, 2, 3, 4, 5):
        add(db, i)
    one = read(p, zero)
    add(db, 6)
    two = read(p, one.end, one.high_water)
    three = read(p, two.end, one.high_water)
    assert [c.sequence for page in [one, two, three] for c in page.changes] == [1, 2, 3, 4, 5]
    assert one.changes[0].members != one.changes[1].members
    assert one.paths() == ("day/p.parquet", "receipts/a.json")
    assert len(three.changes) == 1 and three.end == one.high_water
    assert read(p, three.end).end.sequence == 6
    assert read(p, three.end, one.high_water).changes == ()
    assert f._page(p, "first", None, 1, None, tail_only=True).end.sequence == 6
    assert db.execute("SELECT max(sequence) FROM writer_commits").fetchone() == (6,)


def test_identical_receipt_may_not_be_reissued(storage):
    p, db = storage
    add(db, 1)
    add(db, 2)
    end = read(p).end
    add(db, 1)
    assert read(p, end).changes == ()  # absence is not a certificate of equality


def test_anchor_or_boot_drift(storage):
    p, db = storage
    add(db, 1)
    end = read(p).end
    with pytest.raises(f.InvalidBatch):
        read(p, end, boot="second")
    with db:
        db.execute("DELETE FROM writer_commits")
    with pytest.raises(f.InvalidBatch):
        read(p, end)
    add(db, 7)
    with pytest.raises(f.InvalidBatch):
        read(p, end)


def test_new_and_old_names_in_same_batch(storage):
    p, db = storage
    add(db, 2, writer="complement", name="complement/working_incremental_v1/receipts/USStockPriceMinute/o.json",
        data="complement/closed/p.parquet")
    add(db, 3, writer="sponsor", name="sponsor/receipts/x.json", data="sponsor/p.parquet")
    assert [x.writer for x in read(p).changes] == ["complement", "sponsor"]


@pytest.mark.parametrize("params", [
    {"sha": "f" * 64}, {"sequence": 2}, {"writer": "other"}, {"name": "other/day.json"},
    {"data": "/absolute"}, {"data": "relative/../alias"}, {"data": "./alias"}, {"data": "x//nested"},
    {"data": "sponsor/receipts/a.json"}, {"data": "receipts/a.json"}, {"name": "receipts/x.txt"},
    {"name": "receipts/job.json", "writer": "sponsor"},
])
def test_untrusted_records_refused(storage, params):
    p, db = storage
    add(db, 3, **params)
    with pytest.raises(f.InvalidBatch):
        read(p)


def test_byte_limit_and_missing_stop(storage, monkeypatch):
    p, db = storage
    add(db, 1)
    add(db, 2)
    one = read(p, limit=1)
    monkeypatch.setattr(f, "_MAX_BYTES", one.encoded_bytes + 1)
    assert read(p, limit=2).end == one.end
    with db:
        db.execute("DELETE FROM writer_commits WHERE sequence=2")
    with pytest.raises(f.InvalidBatch):
        read(p, one.end, one.high_water)


def test_reader_leaves_no_lock(storage):
    p, db = storage
    add(db, 1)
    start = read(p).end
    db.execute("BEGIN EXCLUSIVE")
    try:
        with pytest.raises(sqlite3.OperationalError):
            read(p, start)
    finally:
        db.rollback()
    assert read(p, start).end == start


def test_symlink_hard_link_and_nonprivate_file(storage):
    p, db = storage
    other = p.with_suffix(".other")
    other.symlink_to(p)
    with pytest.raises(f.InvalidBatch):
        read(other)
    os.link(p, p.with_suffix(".link"))
    with pytest.raises(f.InvalidBatch):
        read(p)


def test_limit_and_cursor_are_strict(storage):
    p, db = storage
    with pytest.raises(f.InvalidBatch):
        read(p, limit=True)
    with pytest.raises(f.InvalidBatch):
        f.Cursor.restore(dict(source="f" * 64, sequence=False, batch_sha="0" * 64))
    with pytest.raises(f.InvalidBatch):
        f.Cursor.restore({"sequence": 1})
    with pytest.raises(f.InvalidBatch):
        read(p, limit=1025)


def test_lookup_is_keyed_by_sequence(storage):
    _, db = storage
    detail = db.execute("EXPLAIN QUERY PLAN SELECT sequence,writer,batch_sha,manifest FROM writer_commits "
                        "WHERE sequence>? AND sequence<=? ORDER BY sequence LIMIT ?", (1, 30, 5)).fetchone()[3]
    assert "SEARCH" in detail and "INTEGER PRIMARY KEY" in detail and "SCAN" not in detail
