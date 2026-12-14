"""Optional ordered read of a finished, link-free MetadataRows inventory.

Use on a merged table after the native directory-parent check, or on a pair
of disjoint native tables after JoinedInventory.require_directory_parents().
The original owner must keep the same private connections and indexes,
with no mutations or concurrent writers, until the iterator is exhausted.
Use contextlib.closing if the caller might stop early. Ignore all partial
results on interruption or error; publish the digest only after exhaustion.

In-memory rows use the original implementation. Spilled rows use the existing
WITHOUT ROWID BLOB path key. No DDL, writes, commits, new indexes or new
connections. Generation checks detect owner changes and visible commits, not
path substitution, hidden writes or competing access outside the owner.
"""

from contextlib import ExitStack, closing, contextmanager
from functools import partial
from heapq import merge
from operator import itemgetter


@contextmanager
def _cursor(rows, db, sql, parameters=()):
    cursor = db.execute(sql, parameters)
    rows._cursors.add(cursor)
    try:
        yield cursor
    finally:
        # MetadataRows.close() may already have closed its active readers.
        if cursor in rows._cursors:
            rows._cursors.remove(cursor)
            cursor.close()


def _version(db):
    with closing(db.execute("PRAGMA main.data_version")) as data:
        version = data.fetchone()[0]
    with closing(db.execute("PRAGMA main.schema_version")) as schema:
        return version, schema.fetchone()[0]


def _parent_rank(parent):
    # The BLOB order of a path is not component order: "a-" sorts
    # before "a/child". NUL is forbidden in every component and sorts
    # before any legal byte. This encodes tuple(parent.split(b"/")),
    # with the empty root before all descendants.
    return parent.replace(b"/", b"\0")


def _by_kind(rows, db, kind):
    sql = "SELECT path,data FROM entries WHERE kind=? ORDER BY path"
    with _cursor(rows, db, sql, (kind,)) as cursor:
        for record in cursor:
            yield record


def _ranked(indexes, kind):
    with closing(_both(indexes, _by_kind, kind)) as records:
        for key, payload in records:
            parent = key.rpartition(b"/")[0]
            yield (_parent_rank(parent), kind, key), (key, payload)


class _WalkPlan:
    """Prove two sequential scans suffice, or use the general tree walk.

    Within one parent and kind, primary-key leaf order is already exact.
    Test the parent order separately for directories and files over the
    entire union. Only the previous rank per kind and a bounded directory
    cache for the fallback are needed, even for millions of siblings.
    """

    def __init__(self):
        self.last = {}
        self.parents = set()
        self.used = 0

    def observe(self, parent, kind):
        if self.last is not None:
            rank = _parent_rank(parent)
            if rank < self.last.get(kind, b""):
                self.last = None
            else:
                self.last[kind] = rank
        if kind == "directory" and self.parents is not None:
            prefix = parent + b"/" if parent else b""
            if prefix not in self.parents:
                self.used += len(prefix)
                if len(self.parents) >= 4096 or self.used > 512 * 1024:
                    self.parents = None
                else:
                    self.parents.add(prefix)

    def ordered(self, indexes):
        if self.last is None:
            yield from _walk(partial(_both, indexes, _children), self.parents)
            return
        # Directory comes before file at the same parent. The comparison
        # between ancestor and descendant parents always takes priority.
        with ExitStack() as stack:
            streams = [
                stack.enter_context(closing(_ranked(indexes, kind)))
                for kind in self.last
            ]
            for _, record in merge(*streams, key=itemgetter(0)):
                yield record


def _preflight(rows, db):
    """Keep the old key/type and reserve checks ahead of the first result."""
    plan = _WalkPlan()
    count = 0
    with _cursor(rows, db, "SELECT path,kind FROM entries ORDER BY path") as cursor:
        for count, (key, kind) in enumerate(cursor, 1):
            if count % 8192 == 0:
                rows._check_space()
            if not isinstance(key, bytes) or not key or b"\0" in key:
                raise ValueError("invalid portable inventory key")
            key.decode("utf-8", errors="surrogatepass")
            if kind not in ("directory", "file"):
                raise ValueError("portable virtual union does not support symlinks")
            plan.observe(key.rpartition(b"/")[0], kind)
    if count != len(rows):
        raise ValueError("portable inventory count changed")
    return plan


def _children(rows, db, prefix, start, want):
    """Yield immediate children in original BLOB order, skipping whole subtrees."""
    # '/' is 0x2f, so replacing the final separator by '0' gives the
    # exclusive bound. Every valid surrogatepass key sorts below ff.
    upper = prefix[:-1] + b"0" if prefix else b"\xff"
    sql = (
        "SELECT path,kind,CASE WHEN kind=? THEN data END FROM entries "
        "WHERE path>=? AND path<? ORDER BY path"
    )
    while True:
        with _cursor(rows, db, sql, (want, start, upper)) as cursor:
            for key, kind, payload in cursor:
                slash = key.find(b"/", len(prefix))
                if slash >= 0:
                    # Jump only on seeing an actual descendant of 'a'.
                    # Siblings 'a-' and 'a.' come before 'a/', 'a0' after.
                    start = key[:slash] + b"0"
                    break
                yield key, kind, payload
            else:
                return


def _walk(children, parents):
    """Iterative preorder. No open cursor or Python frame per ancestor."""
    prefix = b""
    resume = None
    while True:
        child = None
        if resume is None:
            # os.walk lists direct directories, then direct files, then
            # visits subtrees in the order of the directory names.
            files = True
            if parents is None or prefix in parents:
                files = False
                with closing(children(prefix, prefix, "directory")) as cursor:
                    for key, kind, payload in cursor:
                        if kind == "directory":
                            if child is None:
                                child = key
                            yield key, payload
                        else:
                            files = True
            if files:
                with closing(children(prefix, prefix, "file")) as cursor:
                    for key, kind, payload in cursor:
                        if kind == "file":
                            yield key, payload
        else:
            # Re-seek the next direct directory after a completed subtree.
            # The BLOB successor of the name itself retains prefix siblings.
            with closing(children(prefix, resume, None)) as cursor:
                child = next(
                    (key for key, kind, _ in cursor if kind == "directory"), None
                )
        if child is not None:
            prefix = child + b"/"
            resume = None
        elif prefix:
            done = prefix[:-1]
            prefix = done[: done.rfind(b"/") + 1]
            resume = done + b"\0"
        else:
            return


def in_portable_walk_order(rows):
    """Read the original row objects in portable order. Never retry partial work."""
    if not rows.spilled:
        yield from rows.in_portable_walk_order()
        return

    db = rows._db
    size, changes, transaction = len(rows), db.total_changes, db.in_transaction
    version = _version(db)

    def check(full):
        if (
            rows._db is not db
            or len(rows) != size
            or db.total_changes != changes
            or db.in_transaction != transaction
            or (full and _version(db) != version)
        ):
            raise ValueError("portable inventory generation changed")

    plan = _preflight(rows, db)
    check(True)
    count = 0
    with closing(plan.ordered(((rows, db),))) as cursor:
        for count, (key, payload) in enumerate(cursor, 1):
            yield rows._decode_record(key, payload)
            check(count % 8192 == 0)
    check(True)
    if count != size:
        raise ValueError("portable inventory has unreachable or missing members")


def _both(indexes, stream, *args):
    """Hold one cursor per input. Closing a merge also closes both inputs."""
    with ExitStack() as stack:
        inputs = [
            stack.enter_context(closing(stream(rows, db, *args)))
            for rows, db in indexes
        ]
        yield from merge(*inputs, key=itemgetter(0))


def _sorted(rows, db):
    with _cursor(rows, db, "SELECT path,data FROM entries ORDER BY path") as cursor:
        # The owner can close a reader early. Only _cursor owns its cleanup.
        # Delegating generator.close() to SQLite would close it twice.
        for record in cursor:
            yield record


def _inspect(rows, db):
    # The SQLite payload uses an absent marker for the physical side and
    # JSON true for retained rows. Do not parse or hold all descriptors here.
    sql = (
        "SELECT path,kind,json_type(data,'$.virtual_base_member'),json_extract(data,'$.kind') "
        "FROM entries ORDER BY path"
    )
    seen = 0
    with _cursor(rows, db, sql) as cursor:
        for seen, (key, kind, marker, stored_kind) in enumerate(cursor, 1):
            if kind != stored_kind:
                raise ValueError("inventory payload kind differs from its index")
            yield key, kind, marker, rows
    if seen != len(rows):
        raise ValueError("source inventory count changed")


class JoinedInventory:
    """An optional read-only view over two already-spilled SourceEntry tables.

    Both inputs stay open under the publisher's original authority. Do not
    pass a streaming compressed spool, an unfinished table, a checkpoint or
    a content-alias catalog. No membership is added to either table. The
    owner still verifies every source and payload. Exhaust every read, then
    check_generation() under that same owner before accepting its result.
    """

    def __init__(self, physical, retained):
        from stockagent.data_sync import packed_snapshots as packed
        from stockagent.data_sync.packed_metadata import MetadataRows

        if (
            not all(
                isinstance(rows, MetadataRows)
                and rows.spilled
                and len(rows)
                and rows._encode is packed._entry_record
                and rows._decode is packed._entry_from_record
                for rows in (physical, retained)
            )
            or physical._db is retained._db
        ):
            raise ValueError(
                "expected distinct, nonempty, complete SourceEntry indexes"
            )
        self._indexes = ((physical, physical._db), (retained, retained._db))
        self._initial = self._state()
        self._size = len(physical) + len(retained)
        self._plan = None
        self._ready = False

    def _state(self):
        return tuple(
            (len(rows), db.total_changes, db.in_transaction, _version(db))
            for rows, db in self._indexes
        )

    def check_generation(self):
        if (
            any(rows._db is not db for rows, db in self._indexes)
            or self._state() != self._initial
        ):
            raise ValueError("joined inventory generation changed")

    def _check(self, count):
        if count % 8192 == 0:
            self.check_generation()
        else:
            for (rows, db), (size, changes, transaction, _) in zip(
                self._indexes, self._initial
            ):
                if (
                    rows._db is not db
                    or len(rows) != size
                    or db.total_changes != changes
                    or db.in_transaction != transaction
                ):
                    raise ValueError("joined inventory generation changed")

    def __len__(self):
        return self._size

    @property
    def spilled(self):
        return True

    def _parent(self, key):
        for rows, db in self._indexes:
            with _cursor(
                rows, db, "SELECT kind FROM entries WHERE path=?", (key,)
            ) as cursor:
                if cursor.fetchone() == ("directory",):
                    return
        raise ValueError("logical inventory parent is not a directory")

    def require_directory_parents(self):
        """Check the union, including parents that only exist in the other table."""
        self.check_generation()
        self._ready = False
        last = last_kind = parent_seen = None
        physical = self._indexes[0][0]
        plan = _WalkPlan()
        count = 0
        with closing(_both(self._indexes, _inspect)) as cursor:
            for count, (key, kind, marker, rows) in enumerate(cursor, 1):
                if count % 8192 == 0:
                    for index, _ in self._indexes:
                        index._check_space()
                    self.check_generation()
                if (
                    not isinstance(key, bytes)
                    or not key
                    or b"\0" in key
                    or key.startswith(b"/")
                    or key.endswith(b"/")
                    or b"//" in key
                    or b"/./" in b"/" + key + b"/"
                    or b"/../" in b"/" + key + b"/"
                    or (last is not None and last >= key)
                ):
                    raise ValueError("invalid or duplicate joined inventory path")
                key.decode("utf8", "surrogatepass")
                if kind not in ("directory", "file") or marker != (
                    None if rows is physical else "true"
                ):
                    raise ValueError("invalid kind or source side in joined inventory")
                parent = key.rpartition(b"/")[0]
                if parent and parent != parent_seen:
                    # A direct predecessor is already authenticated by
                    # this pass. Do not seek back once for every leaf.
                    if parent != last or last_kind != "directory":
                        self._parent(parent)
                    parent_seen = parent
                plan.observe(parent, kind)
                last, last_kind = key, kind
        self.check_generation()
        if count != len(self):
            raise ValueError("joined inventory count changed")
        self._plan = plan
        self._ready = True

    def _read(self, portable):
        if not self._ready:
            raise ValueError("unverified joined inventory parents")
        self.check_generation()
        count = 0
        iterator = (
            self._plan.ordered(self._indexes)
            if portable
            else _both(self._indexes, _sorted)
        )
        decode = self._indexes[0][0]._decode_record
        with closing(iterator) as cursor:
            for count, (key, payload) in enumerate(cursor, 1):
                entry = decode(key, payload)
                if entry.path.encode("utf8", "surrogatepass") != key:
                    raise ValueError("inventory payload differs from its key")
                yield entry
                self._check(count)
        self.check_generation()
        if count != len(self):
            raise ValueError("unreachable or missing joined members")

    def __iter__(self):
        return self._read(False)

    def in_portable_walk_order(self):
        return self._read(True)
