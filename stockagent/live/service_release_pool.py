"""Offline SAPOOL01 transform over already approved immutable capsule bytes.

No issuer, archive store, extraction, restore or activation entry point. The caller
pins the ordered approval, pool digest and each selection independently. Keep one
selector only within that trust boundary, consume serially and discard on change.
Opening checks all framing. Every selected batch undergoes native full preflight.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path, PosixPath
from struct import Struct
from typing import Protocol

from stockagent.data_sync import release_capsule as codec
from stockagent.data_sync import release_capsule_store as store
from stockagent.data_sync import release_capsule_verify as wire
from stockagent.live import service_release_readback as reader
from stockagent.live import service_release_restore as restore

_FRAME = Struct("<8sI32s")
_ROW = Struct("<32s32s32s")
_RANGE = Struct("<II")
_WORD = codec._LENGTH
_REF = 1 << 31
_LIMIT = 64 << 20
_MAX_SAC = 32 << 20
_MAX_SLOTS = 100_000


def _require(valid: bool) -> None:
    if not valid:
        raise ValueError("inconsistent offline pool or approval")


@dataclass(frozen=True, slots=True)
class Batch:
    name: str
    request: str
    pin: store.CapsulePin
    ticket: str

    def __post_init__(self):
        _require(
            type(self.name) is str
            and bool(self.name)
            and type(self.pin) is store.CapsulePin
        )
        store._digest(self.request)
        store._digest(self.ticket)

    def _row(self) -> bytes:
        return _ROW.pack(
            *(
                bytes.fromhex(s)
                for s in (self.pin.receipt_sha256, self.request, self.ticket)
            )
        )


@dataclass(frozen=True, slots=True)
class Approval:
    generation: str
    ordered: tuple[Batch, ...]
    workspace: Path

    def __post_init__(self):
        store._digest(self.generation)
        _require(
            type(self.ordered) is tuple
            and 2 <= len(self.ordered) <= 4
            and all(type(b) is Batch for b in self.ordered)
        )
        p = self.workspace
        _require(
            type(p) is PosixPath
            and p.anchor == "/"
            and len(p.parts) > 1
            and ".." not in p.parts
        )
        for field in ("name", "request", "pin", "ticket"):
            _require(
                len({getattr(b, field) for b in self.ordered}) == len(self.ordered)
            )

    def _head(self) -> bytes:
        return _FRAME.pack(
            b"SAPOOL01", len(self.ordered), bytes.fromhex(self.generation)
        )


def _copy_pin(pin: store.CapsulePin) -> store.CapsulePin:
    _require(type(pin) is store.CapsulePin)
    return store.CapsulePin(pin.raw_sha256, pin.receipt_sha256)


def _copy(b: Batch) -> Batch:
    _require(type(b) is Batch)
    return Batch(b.name, b.request, _copy_pin(b.pin), b.ticket)


def _snapshot(a: Approval) -> Approval:
    _require(
        type(a) is Approval and type(a.ordered) is tuple and 2 <= len(a.ordered) <= 4
    )
    _require(type(a.workspace) is PosixPath)
    return Approval(
        a.generation, tuple(map(_copy, a.ordered)), PosixPath(str(a.workspace))
    )


class Selector(Protocol):
    def __call__(
        self,
        batch: Batch,
        receipt_bytes: bytes,
        *,
        pin: store.CapsulePin,
        expected_selection_sha256: str,
    ) -> tuple[store._Receipt, Iterator[memoryview]]: ...


def _check_digest(expected: str, **fields) -> None:
    store._digest(expected)
    _require(wire._sha(wire._encode(fields)) == expected)


def _verified(a: Approval, b: Batch, control: store._Receipt, sac: bytes):
    """Never emit a block, including a valid prefix, before native owner checks."""
    parts = tuple(control.replay(sac))
    meta = wire._metadata(control.metadata, b.pin, control.raw_size)
    package = restore._Package(
        wire._View(iter(parts), control.raw_size), meta, a.workspace
    )
    reader._request(package, b.request)
    proof = dict(
        scope="offline_capsule_only",
        request_sha256=b.request,
        raw_sha256=b.pin.raw_sha256,
        receipt_sha256=b.pin.receipt_sha256,
        raw_bytes=control.raw_size,
        blob_sha256=control.blob,
        blob_bytes=control.size,
        receipt_bytes=store._HEADER.size + len(control.metadata),
        metadata_sha256=wire._sha(control.metadata),
        index_sha256=meta["index_sha256"],
        releases=len(package.pins),
        ui_owners=len(package.owners),
        archive_written_or_reused=False,
    )
    _check_digest(
        b.ticket,
        definition="new_readonly_issuance_v1",
        generation=a.generation,
        batch=b.name,
        approval=proof,
    )
    package.preflight()
    return control, iter(parts)


def seal(
    approval: Approval,
    items: dict[Batch, tuple[bytes, bytes]],
    *,
    expected_pool_sha256: str,
) -> tuple[bytes, dict]:
    """Reproduce one pre-approved pool, preserving native SAC payload and recipe bytes."""
    store._digest(expected_pool_sha256)
    a = _snapshot(approval)
    _require(type(items) is dict and len(items) == len(a.ordered))
    pairs = tuple(items.items())
    overhead = _FRAME.size + _ROW.size * len(pairs)
    budget = overhead
    for expected, (key, pair) in zip(a.ordered, pairs, strict=True):
        _require(_copy(key) == expected and type(pair) is tuple and len(pair) == 2)
        body, sac = pair
        _require(
            type(body) is bytes
            and type(sac) is bytes
            and codec._HEADER.size <= len(sac) <= _MAX_SAC
        )
        budget += len(sac)
    _require(budget <= _LIMIT)
    out = bytearray(a._head())
    seen = {}
    by_batch = {}
    slots = saved = receipts = 0
    for b, (_, (body, sac)) in zip(a.ordered, pairs, strict=True):
        count = codec._HEADER.unpack_from(sac)[2]
        slots += count
        _require(slots <= _MAX_SLOTS)
        _verified(a, b, store._parse(body, b.pin), sac)
        receipts += len(body)
        out.extend(b._row())
        pos = codec._HEADER.size
        out.extend(sac[:pos])
        before = saved
        used = set()
        prior_count = len(seen)
        data = memoryview(sac)
        for _ in range(count):
            (n,) = _WORD.unpack_from(sac, pos)
            frame = data[pos : pos + _WORD.size + n]
            digest = wire._sha(frame)
            if digest in seen:
                i, previous = seen[digest]
                _require(i < prior_count and i not in used and previous == frame)
                used.add(i)
                out.extend(_WORD.pack(_REF | i))
                saved += n
            else:
                seen[digest] = (len(seen), frame)
                out.extend(frame)
            pos += len(frame)
        out.extend(data[pos:])
        by_batch[b.name] = dict(slots=count, duplicate_payload_bytes=saved - before)
    _require(len(out) == budget - saved and wire._sha(out) == expected_pool_sha256)
    return bytes(out), dict(
        native_bytes=budget - overhead + receipts,
        pooled_bytes=len(out) + receipts,
        duplicate_payload_bytes=saved,
        frame_overhead=overhead,
        duplicate_references=slots - len(seen),
        total_slots=slots,
        distinct_slots=len(seen),
        by_batch=by_batch,
    )


def _index(data: bytes, a: Approval):
    """Packed offset pairs. Each donor must be from an earlier batch and used once per row."""
    pos = slots = 0
    budget = _FRAME.size + len(a.ordered) * _ROW.size
    seen = bytearray()
    sections = []

    def take(n):
        nonlocal pos
        _require(0 <= n <= len(data) - pos)
        pos += n
        return pos - n

    def append(start, stop):
        if ranges:
            at = len(ranges) - _RANGE.size
            old, end = _RANGE.unpack_from(ranges, at)
            if end == start:
                _RANGE.pack_into(ranges, at, old, stop)
                return
        ranges.extend(_RANGE.pack(start, stop))

    start = take(_FRAME.size)
    _require(data[start:pos] == a._head())
    for b in a.ordered:
        start = take(_ROW.size)
        _require(data[start:pos] == b._row())
        start = take(codec._HEADER.size)
        magic, fmt, count, total, raw, plain, recipe = codec._HEADER.unpack_from(
            data, start
        )
        slots += count
        _require(
            magic == codec._MAGIC
            and fmt == 1
            and 0 < count <= min(total, codec._MAX_OBJECTS)
        )
        _require(total <= codec._MAX_REFERENCES and slots <= _MAX_SLOTS)
        _require(
            0 < raw <= codec._MAX_RAW
            and total * codec._REFERENCE.size <= plain <= codec._MAX_RECIPE
        )
        size = codec._HEADER.size + recipe
        _require(recipe > 0 and size <= _MAX_SAC)
        ranges = bytearray()
        append(start, pos)
        used = bytearray(len(seen) // _RANGE.size)
        for _ in range(count):
            start = take(_WORD.size)
            (token,) = _WORD.unpack_from(data, start)
            if token & _REF:
                i = token ^ _REF
                _require(i < len(used) and not used[i])
                used[i] = 1
                first, end = _RANGE.unpack_from(seen, i * _RANGE.size)
            else:
                _require(token <= codec._MAX_PAYLOAD)
                take(token)
                first, end = start, pos
                seen.extend(_RANGE.pack(first, end))
            size += end - first
            _require(size <= _MAX_SAC)
            append(first, end)
        budget += size
        _require(budget <= _LIMIT)
        start = take(recipe)
        append(start, pos)
        sections.append((bytes(ranges), size))
    _require(pos == len(data))
    return tuple(sections), slots, len(seen) // _RANGE.size


def open_once(
    frozen: bytes, expected_pool_sha256: str, approval: Approval
) -> tuple[Selector, dict]:
    """Authenticate once per immutable pool, with a separate externally pinned selection per use."""
    store._digest(expected_pool_sha256)
    _require(type(frozen) is bytes and 0 < len(frozen) <= _LIMIT)
    a = _snapshot(approval)
    _require(wire._sha(frozen) == expected_pool_sha256)
    sections, slots, unique = _index(frozen, a)

    def select(batch, receipt_bytes, *, pin, expected_selection_sha256):
        b = _copy(batch)
        _require(_copy_pin(pin) == b.pin and b in a.ordered)
        _check_digest(
            expected_selection_sha256,
            purpose="offline_whole_batch_v1",
            pool=expected_pool_sha256,
            generation=a.generation,
            workspace=str(a.workspace),
            name=b.name,
            request=b.request,
            raw=b.pin.raw_sha256,
            receipt=b.pin.receipt_sha256,
            ticket=b.ticket,
        )
        control = store._parse(receipt_bytes, b.pin)
        ranges, size = sections[a.ordered.index(b)]
        _require(control.size == size)
        view = memoryview(frozen)
        sac = b"".join(view[i:j] for i, j in _RANGE.iter_unpack(ranges))
        return _verified(a, b, control, sac)

    return select, dict(
        pool_bytes=len(frozen),
        slots=slots,
        unique=unique,
        packed_offset_bytes=sum(len(r) for r, _ in sections),
        sections={
            b.name: dict(sac_bytes=n, ranges=len(r) // _RANGE.size)
            for b, (r, n) in zip(a.ordered, sections, strict=True)
        },
    )
