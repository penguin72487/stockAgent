"""Per-attempt directory for dense ordered lookups of verified, sealed hints.

Opt in only for immutable, disjoint hint receipts with a volatile grant.
The native journal is still the sole authority for admitting a hint. Each
needed receipt is read and hashed a second time, at most once in an ordered
pass. Extra I/O and one live decoded receipt replace the per-member table.
No original or publication proof is issued. Abandon this whole attempt on
InvalidRun, including its owner, object table, and provisional receipts.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import re
import sys

from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_retry_runs import InvalidRun, RunBudgetExceeded
from stockagent.data_sync.packing_checkpoint import SealedPackHints, _signature


@dataclass(frozen=True, slots=True)
class _Span:
    receipt: str
    first: str
    last: str
    count: int
    stamp: tuple[int, ...]


def _commit(spans):
    tag = sha256(b"private-retry-spans-v1\0")
    for item in spans:
        for value in (
            item.receipt,
            item.first,
            item.last,
            str(item.count),
            str(item.stamp),
        ):
            tag.update(value.encode("utf8", "surrogatepass"))
            tag.update(b"\0")
    return tag.digest()


class _Index:
    def __init__(self, owner, ordinary, budget):
        self.owner = owner
        self.binding = owner.binding.copy()
        self.ordinary = ordinary
        self.budget = budget
        self.spans = []
        self.charged_bytes = self.rereads = self.count = 0
        self.pending = 0
        self.oversize = False
        self.strategy = None
        self.state = "empty"
        self.page = None

    def _check(self):
        if self.state == "closed" or self.owner.binding != self.binding:
            raise InvalidRun("closed or rebound hint directory")
        try:
            self.owner._recheck_root()
        except (OSError, SnapshotError) as exc:
            raise InvalidRun("hint journal changed") from exc

    def __enter__(self):
        self._check()
        return self

    def __exit__(self, exc_type, *_):
        if exc_type is None:
            self.close()
        else:
            self._release()

    def _release(self):
        if self.state != "closed":
            self.state = "closed"
            self.page = None
            self.spans.clear()
            self.ordinary.close()

    def close(self):
        # Native publication closes the index immediately after routing.
        # Drop even the last page here, before encoding or publishing.
        if self.state != "closed":
            try:
                self._check()
                for item in self.spans:
                    self._confirm(item)
            finally:
                self._release()

    def begin(self, path):
        self._flush()
        self.name = path.name
        self.stamp = _signature(path.lstat())

    def upsert(self, row):
        # This hook only runs after the native object, members and location
        # checks. Never turn an index error into a silently rejected donor.
        if self.state != "loading":
            raise InvalidRun("unexpected receipt row")
        if not self.pending:
            self.first = row["path"]
        self.last = row["path"]
        self.pending += 1
        if row["size"] >= 1 << 63:
            self.oversize = True

    def _flush(self):
        if self.pending:
            item = _Span(self.name, self.first, self.last, self.pending, self.stamp)
            # Include both endpoints, list and sorting references. Parsing
            # a whole native JSON receipt needs separate transient headroom.
            self.charged_bytes += (
                896
                + sys.getsizeof(item)
                + sum(map(sys.getsizeof, (item.first, item.last, item.receipt)))
            )
            if self.charged_bytes > self.budget:
                raise RunBudgetExceeded("retry directory grant exhausted")
            self.spans.append(item)
            self.count += item.count
            self.pending = 0

    def finish(self):
        self._check()
        self._flush()
        ordered = sorted(self.spans, key=lambda item: item.first)
        if self.count <= self.ordinary._limit or any(
            a.last >= b.first for a, b in zip(ordered, ordered[1:])
        ):
            # Replay in journal order, never sorted interval order: the last
            # valid donor wins. Only the native table decides unique counts.
            self._native()
        else:
            if self.oversize:
                raise InvalidRun("size outside native SQLite range")
            self.spans = ordered
            self.tag = _commit(ordered)
            self.strategy = "ranges"
        self.state = "ready"

    def _confirm(self, item):
        try:
            if _signature((self.owner.root / item.receipt).lstat()) != item.stamp:
                self._release()
                raise InvalidRun("admitted hint generation changed")
        except OSError as exc:
            self._release()
            raise InvalidRun("admitted hint disappeared") from exc

    def _read(self, item):
        # Same verified raw bytes and decoder as the completed admission
        # pass. No new directory enumeration or newly arrived donor.
        self._check()
        try:
            self._confirm(item)
            doc = SealedPackHints._read(self.owner, self.owner.root / item.receipt)
            self._confirm(item)
            members = doc["files"]
            # The file digest pins exactly the bytes validated on admission.
            # The canonical validator also normalizes legacy numeric SHA fields.
            if any(type(row["sha256"]) is not str for row in members):
                _, members = self.owner._validate(doc)
            if (
                doc["binding"] != self.binding
                or len(members) != item.count
                or members[0]["path"] != item.first
                or members[-1]["path"] != item.last
            ):
                raise InvalidRun("retry receipt changed")
        except (
            OSError,
            SnapshotError,
            KeyError,
            TypeError,
            ValueError,
            IndexError,
            RecursionError,
        ) as exc:
            raise InvalidRun("cannot reproduce admitted retry receipt") from exc
        self.rereads += 1
        return members

    def _native(self):
        try:
            for item in self.spans:
                for row in self._read(item):
                    self.ordinary.upsert(row)
        # Preserve native SQLITE_FULL and its allocation-specific handling.
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            raise InvalidRun("invalid native retry replay") from exc
        self.spans.clear()
        self.strategy = "native"
        self.count = len(self.ordinary)

    def __len__(self):
        return self.count

    @property
    def spilled(self):
        # Native lookup predicate. It does not measure allocation on disk.
        return self.strategy == "ranges" or self.ordinary.spilled

    def _begin(self, mode):
        if self.state != "ready":
            raise InvalidRun("invalid hint directory lifetime")
        self._check()
        if self.strategy == "ranges" and self.tag != _commit(self.spans):
            raise InvalidRun("damaged receipt directory")
        for item in self.spans:
            self._confirm(item)
        self.state = mode

    def take_file_hint(self, path):
        if self.state != "point":
            self._begin("point")
            if self.strategy == "ranges":
                # Arbitrary points could reopen a large receipt per query.
                # Promote once before answering the first one.
                try:
                    self._native()
                except BaseException:
                    self._release()
                    raise
        return self.ordinary.take_file_hint(path)

    @contextmanager
    def ordered_file_hints(self):
        self._begin("ordered")
        try:
            if self.strategy == "native":
                with self.ordinary.ordered_file_hints() as take:
                    yield take
                return
            last = None
            pos = offset = 0
            self.page = None

            def lookup(path):
                nonlocal last, pos, offset
                if self.state != "ordered":
                    raise InvalidRun("closed ordered lookup")
                if last is not None and path <= last:
                    raise ValueError(
                        "ordered hint requests must be strictly increasing"
                    )
                last = path
                while pos < len(self.spans) and self.spans[pos].last < path:
                    pos += 1
                    self.page = None
                if pos == len(self.spans) or path < self.spans[pos].first:
                    return None
                if self.page is None:
                    self.page = self._read(self.spans[pos])
                    offset = 0
                while offset < len(self.page) and self.page[offset]["path"] < path:
                    offset += 1
                if offset == len(self.page) or self.page[offset]["path"] != path:
                    return None
                item = self.page[offset]
                offset += 1
                # Project like the native spilled schema, including numeric
                # legacy SHA fields. Never return the backing document.
                return self.ordinary._decode(self.ordinary._encode(item))

            try:
                yield lookup
            finally:
                self.page = None
        finally:
            if self.state != "closed":
                self.state = "finished"


class RangeHints(SealedPackHints):
    """For ordered retries under explicit RAM admission and a fixed journal.

    Keep ordinary indexes for no grant, small tables, overlapping domains
    and unordered consumers. With a grant, reserve an eighth (up to 8 MiB)
    for the bounded directory. Remaining bytes limit SQLite replay pages.
    Reserve native JSON validation buffers separately. No cross-attempt reuse.
    """

    _collector = None

    def member_index(self, volatile_index_bytes):
        if type(volatile_index_bytes) is not int or volatile_index_bytes < 1 << 20:
            return super().member_index(volatile_index_bytes)
        budget = min(8 << 20, volatile_index_bytes // 8)
        ordinary = super().member_index(volatile_index_bytes - budget)
        return _Index(self, ordinary, budget)

    def _read(self, path):
        if self._collector is not None:
            self._collector.begin(path)
        return super()._read(path)

    def load_into(self, rows, objects, *, staging=None, progress=None):
        if self._collector is not None:
            raise InvalidRun("nested retry admission")
        if not isinstance(rows, _Index):
            return super().load_into(rows, objects, staging=staging, progress=progress)
        if rows.owner is not self or rows.state != "empty":
            raise InvalidRun("different or reused retry index")
        rows.state = "loading"
        pending = {}
        try:
            self._recheck_root()
            rows._check()
            self._collector = rows
            try:
                super().load_into(rows, pending, staging=staging, progress=progress)
            finally:
                self._collector = None
            rows.finish()
            objects.update(pending)
        except BaseException:
            rows._release()
            raise


class RetryDirectoryFull(SnapshotError):
    """An optional directory grant was insufficient. No D/E demand inferred."""


class RetryDirectoryInvalid(SnapshotError):
    """The current directory cannot be trusted. Do not recover in place."""


@contextmanager
def retry_hint_attempt(
    root, cold, source, dataset, *, attempt_id, exhausted_attempt_id=None
):
    """Enclose one entire publisher call after ordinary owner admission.

    Only the owner may supply the immediately preceding RetryDirectoryFull
    attempt ID for this exact work. It must issue a *new* attempt with fresh
    capacity, locks, receipts and object table. This helper never schedules a
    retry. Never wrap individual rows: the native journal skips SnapshotError
    for a bad donor, whereas index loss invalidates the entire attempt.
    """
    for value in [attempt_id] + (
        [] if exhausted_attempt_id is None else [exhausted_attempt_id]
    ):
        if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{32}", value):
            raise RetryDirectoryInvalid("invalid retry attempt identifier")
    if attempt_id == exhausted_attempt_id:
        raise RetryDirectoryInvalid("cannot fall back in the same attempt")
    hints = RangeHints if exhausted_attempt_id is None else SealedPackHints
    try:
        yield hints(root, cold, source, dataset)
    except RunBudgetExceeded as exc:
        raise RetryDirectoryFull("retry directory grant exhausted") from exc
    except InvalidRun as exc:
        raise RetryDirectoryInvalid("invalid retry directory") from exc
