"""Read newly registered FinMind receipt batches from the producer's local SQLite outbox.

This is a work selector, never proof of dataset equality. Receipt commits can be
missing (optional registration) or deduplicated (A -> B -> A). Members can also
name older objects. A consumer must verify the actual source before publishing,
and persist the returned cursor only with its own successful work. Never discard
the existing census or a pinned version on the strength of these hints.
"""
from __future__ import annotations

from contextlib import closing
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import stat

from stockagent.data_sync import source_seals


class InvalidBatch(ValueError):
    """Continuity or source identity changed. Keep the old cursor."""


_HASH = re.compile(r"[a-f0-9]{64}")
_OWNERS = {"sponsor", "complement", "free"}
_MAX_BLOB = 1 << 20
_MAX_BYTES = 4 << 20
_TABLE = ("CREATE TABLE writer_commits(sequence INTEGER PRIMARY KEY, writer TEXT NOT NULL, "
          "batch_sha TEXT NOT NULL UNIQUE, manifest BLOB NOT NULL)")


def _require(value):
    if not value:
        raise InvalidBatch("unusable receipt window or cursor")


def _digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _hash(value):
    return type(value) is str and _HASH.fullmatch(value)


@dataclass(frozen=True)
class Cursor:
    source: str
    sequence: int
    batch_sha: str

    def __post_init__(self):
        _require(_hash(self.source) and type(self.sequence) is int and 0 <= self.sequence < 2**63)
        _require(_hash(self.batch_sha) and (self.sequence == 0) == (self.batch_sha == "0" * 64))

    def record(self):
        return asdict(self)

    @classmethod
    def restore(cls, value):
        _require(type(value) is dict and set(value) == set(cls.__dataclass_fields__))
        return cls(**value)


@dataclass(frozen=True)
class Change:
    sequence: int
    writer: str
    batch_sha: str
    receipt: str
    # Preserve every historical reference, including revisions of the same name.
    members: tuple[tuple[str, int, str], ...]


@dataclass(frozen=True)
class Page:
    end: Cursor
    high_water: Cursor
    changes: tuple[Change, ...]
    encoded_bytes: int

    def paths(self):
        """Stable deduplication of candidate *names* for a future stat, not of revisions."""
        return tuple(dict.fromkeys(name for c in self.changes for name, _, _ in c.members))


def _name(path, writer):
    _require(type(path) is str and 0 < len(path) <= 4096 and "\\" not in path and
             all(ord(k) >= 32 for k in path))
    p = PurePosixPath(path)
    _require(p.parts and not p.is_absolute() and p.as_posix() == path and ".." not in p.parts)
    if writer == "free":
        _require(p.parts[0] not in ("sponsor", "complement"))
        return p.parts
    _require(p.parts[0] == writer and len(p.parts) >= 2)
    return p.parts[1:]


def _decode(sequence, writer, digest, raw):
    _require(writer in _OWNERS and _hash(digest) and type(raw) is bytes and
             0 < len(raw) <= _MAX_BLOB and sha256(raw).hexdigest() == digest)
    obj = json.loads(raw)
    # The canonical producer encoding also rules out duplicate keys.
    _require(type(obj) is dict and _digest(obj) == digest and
             set(obj) == {"contract", "writer", "receipt", "members"} and
             obj["contract"] == "finmind_producer_batch_v1" and obj["writer"] == writer)
    receipt = obj["receipt"]
    p = _name(receipt, writer)
    _require((p[0] == "receipts" or (writer == "complement" and
              p[:3] == ("working_incremental_v1", "receipts", "USStockPriceMinute"))) and
             p[-1].endswith(".json"))
    members = obj["members"]
    _require(type(members) is list and 0 < len(members) <= 4096)
    rows = []
    for item in members:
        _require(type(item) is dict and set(item) == {"path", "sha256", "bytes"})
        path, size, h = item["path"], item["bytes"], item["sha256"]
        _name(path, writer)
        _require(type(size) is int and 0 <= size < 2**63 and _hash(h) and (not rows or rows[-1][0] < path))
        rows.append((path, size, h))
    _require(any(name == receipt and size > 0 for name, size, _ in rows))
    return Change(sequence, writer, digest, receipt, tuple(rows))


def _identity(path, boot):
    _require(isinstance(boot, str) and bool(boot) and path.resolve(strict=True) == path)
    st = path.lstat()
    _require(stat.S_ISREG(st.st_mode) and st.st_uid == os.geteuid() and st.st_nlink == 1 and
             stat.S_IMODE(st.st_mode) == 0o600)
    return _digest(["finmind_producer_batch_v1", str(path), boot, st.st_dev, st.st_ino])


def _at(db, source, seq=None):
    if seq == 0:
        return Cursor(source, 0, "0" * 64)
    query = "SELECT sequence,batch_sha FROM writer_commits "
    if seq is None:
        row = db.execute(query + "ORDER BY sequence DESC LIMIT 1").fetchone()
        if row is None:
            return _at(db, source, 0)
    else:
        row = db.execute(query + "WHERE sequence=?", (seq,)).fetchone()
    _require(row and row[0] > 0)
    return Cursor(source, *row)


def _page(path, boot, cursor, limit, stop, *, tail_only=False):
    _require(type(limit) is int and 1 <= limit <= 1024 and
             (cursor is None or type(cursor) is Cursor) and (stop is None or type(stop) is Cursor))
    source = _identity(path, boot)
    # Do not hold the SQLite read lock while validating JSON, dispatching work or printing.
    with closing(source_seals._open(path, write=False)) as db:
        db.execute("PRAGMA query_only=ON")
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _MAX_BLOB + 4096)
        db.execute("BEGIN")
        schema = db.execute("SELECT sql FROM sqlite_schema WHERE type='table' AND name='writer_commits'").fetchone()
        _require(schema == (_TABLE,))
        top = _at(db, source)
        if stop is not None:
            _require(stop.sequence <= top.sequence and _at(db, source, stop.sequence) == stop)
            top = stop
        if tail_only:
            start = top
        else:
            start = cursor or _at(db, source, 0)
        _require(start.sequence <= top.sequence and _at(db, source, start.sequence) == start)
        rows, used = [], 0
        if start.sequence != top.sequence:
            for row in db.execute("SELECT sequence,writer,batch_sha,manifest FROM writer_commits "
                                  "WHERE sequence>? AND sequence<=? ORDER BY sequence LIMIT ?",
                                  (start.sequence, top.sequence, limit)):
                _require(row[0] == start.sequence + len(rows) + 1 and type(row[3]) is bytes)
                if used + len(row[3]) > _MAX_BYTES:
                    break
                rows.append(row)
                used += len(row[3])
            _require(rows)
        db.rollback()
    _require(_identity(path, boot) == source)
    changes = tuple(_decode(*r) for r in rows)
    end = Cursor(source, changes[-1].sequence, changes[-1].batch_sha) if changes else start
    _require(end.sequence != top.sequence or end == top)
    return Page(end, top, changes, used)


def _registered(root):
    root = Path(root)
    location = source_seals._location(root)
    _require(location is not None and root == location[0] and root.name == "data_finmind")
    _, path, boot, config = location
    from stockagent.data_sync import workspace_volume
    workspace_volume.check(c=config)
    source_seals._check_directory(path.parent)
    return path, boot


def observe_tail(root):
    """Start a prospective observation only. This never certifies earlier inventory."""
    return _page(*_registered(root), None, 1, None, tail_only=True).end


def read_changes(root, cursor, *, stop=None, limit=256):
    """Read at most one bounded page. Pass its high_water as stop to freeze a multi-page window."""
    _require(type(cursor) is Cursor)
    return _page(*_registered(root), cursor, limit, stop)
