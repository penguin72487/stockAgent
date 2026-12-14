"""Private single-attempt routing experiment. Never a census, resume point or authority.

The ordinary sealed journal validates every document, object and row first.
Only the private member_index used for locally budgeted retries changes. No
reuse across consecutive calls. Nothing is saved or read a second time.
"""
from __future__ import annotations

from bisect import bisect_left
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from heapq import merge
from os.path import commonprefix
from struct import Struct
import sys

from stockagent.data_sync.packing_checkpoint import SealedPackHints

# One pack SHA per block. Keep the whole per-member SHA. UTF-8 surrogatepass
# has the same byte order as the publisher's BLOB key, including POSIX names.
_REC = Struct(">IQH32s")
_ENDS = Struct(">I42xI")
_U32 = Struct(">I")
_BLOCK_SHIFT = 10
_BLOCK = 1 << _BLOCK_SHIFT
_ORDER_PAGE = 8192
_BLOCK_KEY_BYTES = 256 * 1024
_MIN_BYTES = 1024 * 1024


class InvalidRun(RuntimeError):
    """Do not let the native bad-receipt handler skip a partial index."""


class RunBudgetExceeded(InvalidRun):
    """Retry using the stock backend and its own fresh admission decision."""


def _key(path):
    return path.encode("utf-8", errors="surrogatepass")


def _tag(pack, prefix, pool, table):
    h = sha256(b"sealed-routing-run-v1\0" + bytes.fromhex(pack))
    for part in (prefix, pool, table):
        h.update(_U32.pack(len(part)))
        h.update(part)
    return h.digest()


@dataclass(frozen=True, slots=True)
class _Run:
    """Bounded sorted leaf with one pack, no mutable offsets or file handles."""

    pack: str
    prefix: bytes
    pool: bytes
    table: bytes
    tag: bytes

    @classmethod
    def build(cls, batch):
        # batch is already in strict path order and all rows share the pack.
        pack = batch[0][1]["storage"]["object_sha256"]
        prefix = commonprefix((batch[0][0], batch[-1][0]))
        skip = len(prefix)
        table = bytearray(_REC.size * len(batch) + _U32.size)
        suffixes = bytearray()
        for i, (key, row) in enumerate(batch):
            if not 0 <= row["size"] < 1 << 63:
                raise InvalidRun("size outside native SQLite range")
            digest = bytes.fromhex(row["sha256"])
            if len(digest) != 32 or len(pack) != 64 or key[:skip] != prefix:
                raise InvalidRun("validated key or digest changed")
            _REC.pack_into(table, i * _REC.size, len(suffixes), row["size"], row["mode"], digest)
            suffixes.extend(key[skip:])
        _U32.pack_into(table, len(batch) * _REC.size, len(suffixes))
        fields = (pack, prefix, bytes(suffixes), bytes(table))
        return cls(*fields, _tag(*fields))

    def __len__(self):
        return (len(self.table) - _U32.size) // _REC.size

    def verify(self):
        if _tag(self.pack, self.prefix, self.pool, self.table) != self.tag:
            raise InvalidRun("private retry block changed")

    @property
    def encoded_bytes(self):
        return len(self.prefix) + len(self.pool) + len(self.table) + 32 + 32

    @property
    def charged_bytes(self):
        # Count shared strings repeatedly. Reserve room per leaf for the
        # range endpoints, component directory and ordered merge iterators.
        return (
            2048 + sys.getsizeof(self)
            + sum(map(sys.getsizeof, (self.prefix, self.pool, self.table, self.pack, self.tag)))
            + len(self.key(0)) + len(self.key(len(self) - 1))
        )

    def key(self, i):
        first, end = _ENDS.unpack_from(self.table, _REC.size * i)
        return self.prefix + self.pool[first:end]

    def numbered(self, order):
        for i in range(len(self)):
            yield self.key(i), order, i

    def at(self, key):
        i = bisect_left(range(len(self)), key, key=self.key)
        return i if i < len(self) and self.key(i) == key else None

    def project(self, path, i):
        _, size, mode, digest = _REC.unpack_from(self.table, i * _REC.size)
        return {"path": path, "kind": "file", "mode": mode, "size": size, "sha256": digest.hex(),
                "storage": {"kind": "pack", "member": path, "object_sha256": self.pack}}


def _groups(runs):
    """Split by disjoint closed intervals. Never split equal endpoints."""
    ordered = sorted((r.key(0), r.key(len(r) - 1), i) for i, r in enumerate(runs))
    end = None
    indexes = []
    for start, last, i in ordered:
        if end is not None and end < start:
            yield end, tuple(sorted(indexes))
            indexes = []
        indexes.append(i)
        if end is None or end < last:
            end = last
    if indexes:
        yield end, tuple(sorted(indexes))


def _winners(runs, group):
    if len(group) == 1:
        yield from runs[group[0]].numbered(group[0])
        return
    # Blocks are appended in native callback order. A pack is strictly
    # sorted. For equal paths the last donor therefore has the highest rank.
    previous = None
    for entry in merge(*(runs[i].numbered(i) for i in group)):
        if previous is not None and previous[0] != entry[0]:
            yield previous
        previous = entry
    if previous is not None:
        yield previous



@dataclass(frozen=True, slots=True)
class _Page:
    """Non-overlapping leaf or bounded permutation of winner positions.

    Native callbacks are ordered by receipt. The consumer wants path order.
    Only interleaved intervals need an extra 32-bit position per unique key.
    """

    end: bytes
    direct: int | None
    positions: bytes
    tag: bytes

    def verify(self):
        if self.direct is None and sha256(self.positions).digest() != self.tag:
            raise InvalidRun("private merge order changed")

    def rows(self, runs):
        if self.direct is not None:
            yield from runs[self.direct].numbered(self.direct)
            return
        for (slot,) in _U32.iter_unpack(self.positions):
            rank, i = slot >> _BLOCK_SHIFT, slot & (_BLOCK - 1)
            yield runs[rank].key(i), rank, i

    def point(self, runs, key):
        if self.direct is not None:
            i = runs[self.direct].at(key)
            return None if i is None else (self.direct, i)

        def at(n):
            slot, = _U32.unpack_from(self.positions, _U32.size * n)
            return slot >> _BLOCK_SHIFT, slot & (_BLOCK - 1)

        def key_at(n):
            rank, i = at(n)
            return runs[rank].key(i)

        size = len(self.positions) // _U32.size
        n = bisect_left(range(size), key, key=key_at)
        return at(n) if n < size and key_at(n) == key else None


class _Index:
    def __init__(self, owner, ordinary, budget):
        self.owner = owner
        self.binding = owner.binding.copy()
        self.ordinary = ordinary
        self.budget = budget
        self.state = "empty"
        self.encoded_bytes = self.charged_bytes = 0
        self.runs = []
        self.groups = []
        self.batch = []
        self.batch_key_bytes = 0
        self.count = 0
        self.overlap_items = 0

    def _check(self):
        if self.state == "closed" or self.binding != self.owner.binding:
            raise InvalidRun("closed or rebound index")
        self.owner._recheck_root()

    def __enter__(self):
        self._check()
        return self

    def __exit__(self, kind, *exc):
        if kind is None:
            self.close()
        else:
            self._release()

    def _release(self):
        self.state = "closed"
        self.ordinary.close()
        self.groups.clear()
        self.runs.clear()
        self.batch.clear()

    def close(self):
        if self.state != "closed":
            try:
                self._check()
            finally:
                self._release()

    def _flush(self):
        if self.batch:
            block = _Run.build(self.batch)
            charge = block.charged_bytes
            if self.charged_bytes + charge > self.budget:
                raise RunBudgetExceeded("volatile run budget exhausted")
            self.charged_bytes += charge
            self.encoded_bytes += block.encoded_bytes
            self.runs.append(block)
            self.batch.clear()
            self.batch_key_bytes = 0

    def _append(self, value):
        key = _key(value["path"])
        if len(key) > _BLOCK_KEY_BYTES:
            raise RunBudgetExceeded("single path beyond the bounded leaf contract")
        if self.batch:
            last_key, last_row = self.batch[-1]
            if (len(self.batch) == _BLOCK or self.batch_key_bytes + len(key) > _BLOCK_KEY_BYTES
                    or key <= last_key
                    or value["storage"]["object_sha256"] != last_row["storage"]["object_sha256"]):
                self._flush()
        self.batch.append((key, value))
        self.batch_key_bytes += len(key)

    def upsert(self, row):
        if self.state not in ("admitting", "encoding"):
            raise InvalidRun("wrong lifetime for validated member")
        try:
            if self.state == "admitting":
                native = self.ordinary
                if len(native) < native._limit or native.lookup(row["path"]) is not None:
                    native.upsert(row)
                    return
                if native.spilled:
                    raise InvalidRun("unexpected early spill")
                # The bounded prefix has one latest row per path. Its order
                # is immaterial until later validated donors can supersede it.
                for older in sorted(native, key=lambda r: (r["storage"]["object_sha256"], r["path"])):
                    self._append(older)
                native.close()
                self.state = "encoding"
            self._append(row)
        except (KeyError, ValueError, TypeError, OverflowError, OSError) as exc:
            raise InvalidRun("cannot encode an admitted row") from exc

    def _page(self, end, slots):
        if not slots or len(slots) > _ORDER_PAGE * _U32.size:
            raise InvalidRun("invalid merge page")
        positions = bytes(slots)
        charge = len(positions) + len(end) + 512
        if self.charged_bytes + charge > self.budget:
            raise RunBudgetExceeded("volatile order budget exhausted")
        self.encoded_bytes += len(positions) + 32
        self.charged_bytes += charge
        self.groups.append(_Page(end, None, positions, sha256(positions).digest()))
        self.count += len(positions) // _U32.size
        slots.clear()

    def finish(self):
        self._check()
        self._flush()
        self.count = len(self.ordinary) if not self.runs else 0
        for end, group in _groups(self.runs):
            if len(group) == 1:
                self.count += len(self.runs[group[0]])
                self.groups.append(_Page(end, group[0], b"", b""))
                continue
            self.overlap_items += sum(len(self.runs[i]) for i in group)
            slots = bytearray()
            for key, rank, i in _winners(self.runs, group):
                if rank >= 1 << (32 - _BLOCK_SHIFT):
                    raise RunBudgetExceeded("block order exceeds 32-bit addressing")
                slots.extend(_U32.pack((rank << _BLOCK_SHIFT) | i))
                if len(slots) == _ORDER_PAGE * _U32.size:
                    self._page(key, slots)
            if slots:
                self._page(end, slots)
        if self.runs and self.count <= self.ordinary._limit:
            raise InvalidRun("lost a member during spill")
        self.state = "ready"

    def __len__(self):
        return self.count

    @property
    def spilled(self):
        # This is the native sorted-lookup predicate, not a storage metric.
        return bool(self.runs)

    def _begin(self, state):
        if self.state != "ready":
            raise InvalidRun("retry index reused")
        self._check()
        for run in self.runs:
            run.verify()
        for page in self.groups:
            page.verify()
        self.state = state

    def take_file_hint(self, path):
        if self.state != "point":
            self._begin("point")
        if not self.runs:
            return self.ordinary.take_file_hint(path)
        key = _key(path)
        g = bisect_left(self.groups, key, key=lambda page: page.end)
        if g < len(self.groups):
            pos = self.groups[g].point(self.runs, key)
            if pos is not None:
                rank, i = pos
                return self.runs[rank].project(path, i)
        return None

    @contextmanager
    def ordered_file_hints(self):
        if not self.runs:
            raise InvalidRun("not a spilled source")
        self._begin("ordered")
        stream = (row for page in self.groups for row in page.rows(self.runs))
        last = None
        current = next(stream, None)

        def lookup(path):
            nonlocal last, current
            if self.state != "ordered":
                raise InvalidRun("closed ordered lookup")
            key = _key(path)
            if last is not None and key <= last:
                raise ValueError("requests must be strictly increasing")
            last = key
            while current is not None and current[0] < key:
                current = next(stream, None)
            if current is None or current[0] != key:
                return None
            _, rank, i = current
            item = self.runs[rank].project(path, i)
            current = next(stream, None)
            return item

        try:
            yield lookup
        finally:
            stream.close()
            current = None
            if self.state == "ordered":
                self.state = "finished"


class RunHints(SealedPackHints):
    """Only for an explicitly opted-in, RAM-admitted native retry."""

    def member_index(self, volatile_index_bytes):
        native = super().member_index(volatile_index_bytes)
        if volatile_index_bytes < _MIN_BYTES:
            return native
        return _Index(self, native, volatile_index_bytes)

    def load_into(self, rows, objects, *, staging=None, progress=None):
        if not isinstance(rows, _Index):
            return super().load_into(rows, objects, staging=staging, progress=progress)
        if rows.owner is not self or rows.state != "empty":
            raise InvalidRun("unrelated or reused retry index")
        rows.state = "admitting"
        try:
            super().load_into(rows, objects, staging=staging, progress=progress)
            rows.finish()
        except BaseException:
            rows._release()
            raise
