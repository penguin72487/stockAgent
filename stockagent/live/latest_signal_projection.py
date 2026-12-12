"""Disposable per-mode signal detail, advanced only by a verified journal suffix.

The public request's acknowledged state chooses the exact (mode, ID, count)
roster. This store is not a paper journal or an execution/repair witness.
"""

from __future__ import annotations

from collections import defaultdict
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

from stockagent.live.paper_journal import head_for_source_generation, open_paper_journal_range, snapshot_of


_CONTRACT = "managed_latest_signal_mode_append_v1"
_MAX_DELTA_BYTES = 128 * 1024**2
_MAX_MEMBER_BYTES = 32 * 1024**2
_MAX_ROWS = 100_000
_CACHE_ERRORS = (OSError, ValueError, TypeError, KeyError, OverflowError, sqlite3.Error)


def _digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _json(value) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def _codec():
    try:
        from msgspec import msgpack
    except ImportError:
        return "json", _json, json.loads
    # The binary codec preserves JSON-parsed float64 values, signed zero and
    # NaN/Inf extensions. Neither pickle nor executable objects are accepted.
    return "msgpack", msgpack.encode, msgpack.decode


def _counts(rows, day, targets, fields):
    seen, counts = set(), dict.fromkeys(targets, 0)
    for row in rows:
        if not isinstance(row, dict) or not row.keys() <= fields:
            raise ValueError("invalid latest signal member schema")
        market, symbol = row.get("market"), row.get("symbol")
        if (market not in targets or row.get("session_date") != day
                or row.get("signal_id") != targets[market][0]
                or not isinstance(symbol, str) or not symbol or (market, symbol) in seen):
            raise ValueError("invalid latest signal row identity")
        seen.add((market, symbol))
        counts[market] += 1
    return counts


def _split(rows):
    members, runs = defaultdict(list), []
    for row in rows:
        market = row["market"]
        members[market].append(row)
        if runs and runs[-1][0] == market:
            runs[-1][1] += 1
        else:
            runs.append([market, 1])
    return dict(members), runs


def _assemble(members, runs):
    cursors = dict.fromkeys(members, 0)
    output = []
    for market, count in runs:
        cursor = cursors[market]
        if type(count) is not int or count <= 0 or cursor + count > len(members[market]):
            raise ValueError("invalid latest signal source order")
        output.extend(members[market][cursor:cursor + count])
        cursors[market] += count
    if any(cursors[market] != len(rows) for market, rows in members.items()):
        raise ValueError("incomplete latest signal source order")
    return output


class LatestSignalProjection:
    """One private database per source/date/roster, with atomic partial writes."""

    def __init__(self, path, cache, *, day, targets, fields, schema, generation, roster=None):
        self.path, self.day, self.targets = Path(path), day, dict(targets)
        self.fields, self.generation = frozenset(fields), tuple(generation)
        self.head = head_for_source_generation(self.path, self.generation)
        codec, self.encode, self.decode = _codec()
        roster = sorted(set(roster) if roster is not None else targets)
        if not self.targets.keys() <= set(roster):
            raise ValueError("latest signal targets lie outside the selected mode roster")
        self.identity = {"contract": _CONTRACT, "source": str(self.path.resolve()),
                         "day": day, "roster": roster, "schema": schema, "codec": codec}
        key = _digest(_json(self.identity))
        self.database = Path(cache).absolute() / "bounded-latest-mode-delta" / f"{key}.sqlite3"

    def _fence(self):
        if not self.head or head_for_source_generation(self.path, self.generation) != self.head:
            raise OSError("managed latest signal projection source changed")

    def _connect(self, *, write=False):
        if self.database.is_symlink():
            raise ValueError("symlink latest signal projection")
        if write:
            self.database.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        conn = sqlite3.connect(self.database.as_uri() + ("?mode=rwc" if write else "?mode=ro"),
                               uri=True, timeout=0.05)
        conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _MAX_MEMBER_BYTES + 1024**2)
        return closing(conn)

    def _metadata(self, conn):
        result = conn.execute("SELECT payload FROM commit_head WHERE id=1").fetchone()
        receipt = json.loads(result[0])
        if any(receipt.get(key) != value for key, value in self.identity.items()):
            raise ValueError("incorrect latest signal projection scope")
        previous = receipt["generation"]
        former = receipt["targets"]
        if (not isinstance(previous, list) or len(previous) != 5 or any(type(n) is not int for n in previous)
                or list(self.generation[:2]) != previous[:2] or not 0 < previous[2] <= self.generation[2]
                or not isinstance(receipt["head"], str) or len(receipt["head"]) != 64
                or not isinstance(former, dict) or not former or not former.keys() <= set(self.identity["roster"])
                or any(not isinstance(item, list) or len(item) != 2 or not isinstance(item[0], str)
                       or type(item[1]) is not int or item[1] <= 0 for item in former.values())
                or sum(item[1] for item in former.values()) > _MAX_ROWS
                or not isinstance(receipt["runs"], list) or len(receipt["runs"]) > _MAX_ROWS):
            raise ValueError("invalid latest signal projection parent receipt")
        return result[0], receipt

    def _member(self, conn, market):
        row = conn.execute("SELECT payload, sha256 FROM mode_rows WHERE market=?", (market,)).fetchone()
        if not row or not 0 < len(row[0]) <= _MAX_MEMBER_BYTES or _digest(row[0]) != row[1]:
            raise ValueError("latest signal projection member is missing or corrupt")
        return self.decode(row[0])

    def _write(self, parent, *, members, runs):
        self._fence()
        with self._connect(write=True) as conn, conn:
            # DELETE journal permits readers in separate processes while the
            # new member is prepared. A busy or corrupt cache is optional.
            conn.execute("CREATE TABLE IF NOT EXISTS commit_head (id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
            conn.execute("CREATE TABLE IF NOT EXISTS mode_rows (market TEXT PRIMARY KEY, "
                         "payload BLOB NOT NULL, sha256 TEXT NOT NULL) WITHOUT ROWID")
            conn.execute("BEGIN IMMEDIATE")
            old = conn.execute("SELECT payload FROM commit_head WHERE id=1").fetchone()
            if parent is not None and (old is None or old[0] != parent):
                return  # Another qualified reader won; don't combine their members.
            for market, rows in members.items():
                body = self.encode(rows)
                if not 0 < len(body) <= _MAX_MEMBER_BYTES:
                    raise ValueError("latest signal projection mode is too large")
                conn.execute("INSERT OR REPLACE INTO mode_rows VALUES (?,?,?)", (market, body, _digest(body)))
            receipt = self.identity | {"head": self.head, "generation": list(self.generation),
                                       "targets": self.targets, "runs": runs}
            self._fence()
            conn.execute("INSERT OR REPLACE INTO commit_head VALUES (1,?)", (_json(receipt),))

    def seed(self, rows):
        """Called only with a complete result from the strict journal reader."""
        if not self.head:
            return False
        try:
            if _counts(rows, self.day, self.targets, self.fields) != {
                    market: target[1] for market, target in self.targets.items()}:
                return False
            members, runs = _split(rows)
            self._write(None, members=members, runs=runs)
            return True
        except _CACHE_ERRORS:
            return False

    def read(self, decode_suffix):
        if not self.head or not self.database.is_file():
            return None
        try:
            with self._connect() as conn:
                conn.execute("BEGIN")  # Header and members from one atomic version.
                parent, receipt = self._metadata(conn)
                old_size = receipt["generation"][2]
                old_targets = {market: tuple(item) for market, item in receipt["targets"].items()}
                changed = {market for market, target in self.targets.items() if old_targets.get(market) != target}
                new_members, new_runs = {}, []
                if receipt["head"] == self.head:
                    if list(self.generation) != receipt["generation"] or old_targets != self.targets:
                        return None
                else:
                    size = self.generation[2] - old_size
                    if not 0 < size <= _MAX_DELTA_BYTES:
                        return None
                    with open_paper_journal_range(self.path, minimum_offset=old_size - 1) as source:
                        snapshot = snapshot_of(source)
                        if (snapshot is None or snapshot.generation != self.generation
                                or snapshot.head["sha256"] != self.head
                                or not snapshot.extends(receipt["head"], old_size)
                                or source.read(1) != b"\n"):
                            return None
                        suffix = source.read(size)
                    if len(suffix) != size or not suffix.endswith(b"\n"):
                        return None
                    # Read once. No reread/decode of unchanged source members.
                    # A repeated identity in the suffix might be a repair, not
                    # an ordinary new decision. Rebuild from the strict oracle.
                    rows = decode_suffix(suffix)
                    counts = _counts(rows, self.day, self.targets, self.fields)
                    if any(counts[key] != (target[1] if key in changed else 0)
                           for key, target in self.targets.items()):
                        return None
                    new_members, new_runs = _split(rows)
                retained = {key: self._member(conn, key) for key in self.targets if key not in changed}
                for key, rows in retained.items():
                    if (not isinstance(rows, list)
                            or _counts(rows, self.day, {key: self.targets[key]}, self.fields)[key] != self.targets[key][1]):
                        return None
                runs = [row for row in receipt["runs"] if row[0] in retained] + new_runs
                output = _assemble(retained | new_members, runs)
            self._fence()
            if self.head != receipt["head"]:
                try:
                    self._write(parent, members=new_members, runs=runs)
                except _CACHE_ERRORS:
                    pass  # Already qualified data; the read model is optional.
                self._fence()
            return output
        except (*_CACHE_ERRORS, IndexError, AttributeError):
            return None
