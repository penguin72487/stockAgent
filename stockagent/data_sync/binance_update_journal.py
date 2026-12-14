"""Opt-in evidence for one bounded spot-month stream.

The owner supplies a *separate* private journal and retains its approved input
pins and returned Head outside all mutable trees. Its existing source, journal
and retention locks must cover the entire operation. This module never claims
a job, retries a write, updates the downloader DB or authorizes publication.
An incomplete pair, even beside the expected new reference, is unresolved.
"""

from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat

from stockagent.data import working_parquet as working
from stockagent.data.partitioned_parquet import manifest_path
from stockagent.data_sync import binance_closed_month as closed
from stockagent.data_sync import binance_month_history as history
from stockagent.data_sync import binance_working_month as managed
from stockagent.data_sync import binance_restored_months as restored
from stockagent.data_sync.binance_restored_months import exact, require
from stockagent.data_sync.binance_source_days import Day, SourceReader, check_batch
from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash

_FORMAT = "stockagent.spot_daily_evidence.v1"
# 31 fully escaped listings (including 256 non-BMP tag characters)
# plus one 16 KiB reference. Also preflight the actual serialization.
_LIMIT = 192 << 10


def _sha(raw):
    return sha256(raw).hexdigest()


def _name(value):
    require(
        type(value) is str and re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", value),
        "identifier",
    )


@dataclass(frozen=True, slots=True)
class Request:
    """Approved before acquisition. Preserve order, including unchanged days.

    base pins the selected manifest bytes or first flat file. before pins the
    raw working reference. Both may be None only for an approved empty start.
    """

    operation: str
    attempt: str
    symbol: str
    month: str
    base: str | None
    before: str | None
    legacy: str | None
    days_sha256: str
    days: tuple[Day, ...]

    def __post_init__(self):
        _name(self.operation)
        _name(self.attempt)
        require(type(self.symbol) is type(self.month) is str, "scope")
        check_batch(self.days, month=self.month, symbol=self.symbol)
        exact(self.days_sha256)
        for value in (self.base, self.before, self.legacy):
            if value is not None:
                exact(value)
        require(
            self.base == self.legacy if self.before is None else self.base is not None,
            "initial base",
        )

    def digest(self):
        return _sha(closed._json([_FORMAT, asdict(self)]))


@dataclass(frozen=True, slots=True)
class Head:
    """Independently keep this checkpoint, never obtain it by listing a directory."""

    approvals: tuple[tuple[str, str], ...]
    tip: str

    def __post_init__(self):
        exact(self.tip)
        require(
            type(self.approvals) is tuple
            and 1 <= len(self.approvals) <= history._MAX_UPDATES,
            "event count",
        )
        ids = set()
        for pair in self.approvals:
            require(type(pair) is tuple and len(pair) == 2, "approval")
            attempt, pin = pair
            _name(attempt)
            exact(pin)
            require(attempt not in ids, "duplicate attempt")
            ids.add(attempt)


def _slot(log, index, kind):
    return log / f"{index:02d}.{kind}.json"


def _members(log, count):
    remaining = {
        _slot(log, i, kind).name
        for i in range(1, count + 1)
        for kind in ("begin", "return")
    }
    with os.scandir(log) as names:
        for entry in names:
            require(entry.name in remaining, "unresolved or unexpected journal entry")
            remaining.remove(entry.name)
    require(not remaining, "incomplete journal")


def _roots(root, log):
    left = restored._private(root)[:2]
    right = restored._private(log)[:2]
    require(
        left != right and not root.is_relative_to(log) and not log.is_relative_to(root),
        "journal overlaps tree",
    )
    return left, right


def _read(path, pins):
    st = path.lstat()
    require(
        stat.S_ISREG(st.st_mode)
        and stat.S_IMODE(st.st_mode) == 0o400
        and st.st_uid == os.geteuid()
        and st.st_nlink == 1
        and 0 < st.st_size <= _LIMIT,
        "private evidence",
    )
    sig = payload_info(path)
    history._capture(pins, path, sig)
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as f:
        raw = f.read(_LIMIT + 1)
    require(len(raw) == st.st_size and sig == payload_info(path), "evidence changed")
    return raw


def _write(path, raw, pins):
    # Create once. A partial file is retained, never repaired or overwritten.
    require(0 < len(raw) <= _LIMIT, "evidence length")
    with path.open("xb") as f:
        os.fchmod(f.fileno(), 0o400)
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    require(_read(path, pins) == raw, "evidence readback")


def _reference(logical, legacy, base, digest, checked):
    ref = working.reference_path(logical)
    require(
        logical.parent.resolve(strict=True) == logical.parent
        and not os.path.lexists(manifest_path(logical)),
        "ambiguous source",
    )
    if legacy is None:
        require(not os.path.lexists(logical), "unexpected flat file")
    else:
        sig = payload_info(logical)
        if not checked:
            require(
                0 < sig["size"] <= managed._MAX_BYTES
                and stable_payload_hash(logical, sig) == legacy,
                "legacy SHA",
            )
            checked[logical] = (sig, legacy)
        require(checked.get(logical) == (sig, legacy), "legacy changed")
    if digest is None:
        require(not os.path.lexists(ref) and base == legacy, "unexpected reference")
        return None
    sig = payload_info(ref)
    require(0 < sig["size"] <= 16384, "reference length")
    raw = ref.read_bytes()
    require(
        history._pin(raw) == digest and sig == payload_info(ref), "reference changed"
    )
    record = json.loads(raw, object_pairs_hook=history._unique)
    require(record["source_sha256"] == base, "reference base")
    original = record.get("preserved_legacy")
    require(
        original is None
        if legacy is None
        else type(original) is dict and original["sha256"] == legacy,
        "legacy mismatch",
    )
    working.resolve_working_source(logical)
    require(sig == payload_info(ref), "reference moved")
    return raw


def _expected_head(logical, frame):
    # Mirror working.store_stream's layout binding so even an approved
    # empty/legacy start cannot silently consume a leftover inner head.
    schema = frame.to_arrow().schema.remove_metadata()
    key = dict(
        schema=_sha(schema.serialize().to_pybytes())[:24],
        layout=managed._LAYOUT,
        partition_rows=closed._DAY,
    )
    namespace = _sha(json.dumps(key, sort_keys=True).encode())[:24]
    return (
        logical.parent
        / working.DIRECTORY
        / namespace
        / (logical.name + ".manifest.json")
    )


def _head_token(head):
    require(
        head.resolve() == head and not os.path.lexists(working.reference_path(head)),
        "ambiguous inner head",
    )
    return payload_info(head) if os.path.lexists(head) else None


def _matched(logical, head, raw, legacy_hash, base):
    legacy = None
    if legacy_hash is not None:
        legacy = dict(
            path=logical.name, bytes=payload_info(logical)["size"], sha256=legacy_hash
        )
    sig = _head_token(head)
    selected, record = history._sealed(logical, raw, legacy)
    require(
        selected.parent.with_suffix("") == head
        and sig is not None
        and 0 < sig["size"] == selected.stat().st_size <= _LIMIT
        and _sha(head.read_bytes()) == base,
        "unresolved inner head",
    )
    return selected, record, sig, legacy


def _admit(logical, head, raw, request, first_call):
    """One verified input lineage under the owner's exclusive locks.

    Decode a pre-existing managed source once per writer session. Subsequent
    generations are derived by this same writer from the checked input. A
    crash-ahead inner pointer requires independent owner reconciliation.
    """
    if raw is None:
        require(_head_token(head) is None, "unresolved inner head")
        return
    _, _, sig, legacy = _matched(logical, head, raw, request.legacy, request.base)
    if first_call:
        pins = {}
        history._generation(logical, raw, legacy, request, None, {}, None, pins, False)
        restored._stationary(pins.items())
    restored._stationary([(head, sig)])


def _published(logical, head, observed, request, step, result, created):
    """Snapshot the native return before another callback can observe it."""
    from stockagent.data.partitioned_parquet import ParquetSource

    selected, record, sig, _ = _matched(
        logical, head, step.reference, request.legacy, result["source_sha256"]
    )
    require(selected == Path(result["source_path"]), "returned manifest")
    _, n = closed._period(request.month, request.symbol)
    with ParquetSource(logical, verify_cache=False) as source:
        require(source.path == selected, "selected generation")
        days = history._identity(source, record, request, step if created else None, n)
        require(len(days) == result["days"], "returned days")
        pins = [
            (logical, payload_info(logical) if request.legacy is not None else None),
            (working.reference_path(logical), observed),
            (manifest_path(logical), None),
            (head, sig),
            (working.reference_path(head), None),
            (selected, source.before),
            (working.reference_path(selected), None),
            (manifest_path(selected), None),
            *zip(source.members, source.signatures, strict=True),
        ]
    restored._stationary(pins)
    return pins


def _begin(request, previous, initial):
    return closed._json(
        [
            _FORMAT,
            previous,
            asdict(request),
            None if initial is None else initial.decode(),
        ]
    )


def _finish(request, prepared, raw, source, changes):
    require(type(changes) is int and 0 <= changes <= len(request.days), "change count")
    exact(source)
    signature = history._pin(raw)
    created = request.before is None or changes > 0
    require(
        created == (signature != request.before)
        and created == (source != request.base),
        "return transition",
    )
    require(
        json.loads(raw, object_pairs_hook=history._unique)["source_sha256"] == source,
        "return source",
    )
    return closed._json(
        [
            _FORMAT,
            _sha(prepared),
            request.symbol,
            request.month,
            request.legacy,
            signature,
            source,
            changes,
            raw.decode() if created else None,
        ]
    )


def _request(payload):
    from downloader.download_binance_public_archive import ArchiveObject

    days = tuple(
        Day(ArchiveObject(**item["item"]), item["sha256"]) for item in payload["days"]
    )
    return Request(**dict(payload, days=days))


def _continuity(a, b, previous):
    require(
        (a.symbol, a.month, a.legacy) == (b.symbol, b.month, b.legacy), "stream scope"
    )
    require(
        b.before == history._pin(previous)
        and b.base == json.loads(previous)["source_sha256"],
        "previous reference",
    )


@dataclass(frozen=True, slots=True)
class Entry:
    request: Request
    update: history.Update
    changes: int


def _load(log, head, pins):
    """Check every pair against the owner's final tip and ordered approvals."""
    require(type(head) is Head, "missing owner checkpoint")
    anchor = restored._private(log)
    _members(log, len(head.approvals))
    entries = []
    tip = first = prior = None
    for i, (attempt, approved) in enumerate(head.approvals, 1):
        start = _read(_slot(log, i, "begin"), pins)
        end = _read(_slot(log, i, "return"), pins)
        _, _, payload, origin = json.loads(start, object_pairs_hook=history._unique)
        require(_sha(closed._json([_FORMAT, payload])) == approved, "approval")
        request = _request(payload)
        require(request.attempt == attempt, "attempt order")
        if i == 1:
            if origin is not None:
                first = origin.encode()
                require(history._pin(first) == request.before, "initial reference")
                require(
                    json.loads(first, object_pairs_hook=history._unique)[
                        "source_sha256"
                    ]
                    == request.base,
                    "initial manifest",
                )
            else:
                require(request.before is None, "missing initial reference")
            prior = first
        else:
            _continuity(entries[-1].request, request, prior)
        require(
            start == _begin(request, tip, first if i == 1 else None), "begin mismatch"
        )
        *_, source, changes, reference = json.loads(
            end, object_pairs_hook=history._unique
        )
        after = prior if reference is None else reference.encode()
        require(
            end == _finish(request, start, after, source, changes), "return mismatch"
        )
        update = history.Update(attempt, request.base, request.days_sha256, after)
        entries.append(Entry(request, update, changes))
        tip = _sha(end)
        prior = after
    require(head.tip == tip, "checkpoint mismatch")
    restored._stationary(pins.items())
    require(anchor == restored._private(log), "journal moved")
    return first, tuple(entries)


def _guarded(reader, permit):
    require(callable(reader), "source reader")

    def read(pin):
        permit()
        raw = reader(pin)
        permit()
        return raw

    return read


class Recorder:
    """One exclusive writer. Resume only through a separately retained Head.

    Each successful call returns a checkpoint for independent retention. A
    partial pair, extra name, stale checkpoint or mismatch stops the stream.
    Keep approved ZIPs separately available throughout recovery.
    """

    def __init__(
        self, root: Path, log: Path, *, read_zip, guard, previous=None, share=True
    ):
        self._root, self._log = root, log
        self._guard = guard
        self._roots = _roots(root, log)
        self._reader = SourceReader(_guarded(read_zip, self._permit), share=share)
        self._flat = {}
        self._pins = {}
        self._check()
        self._pending = False
        self._first_call = True
        self._head = previous
        self.initial, self.entries = None, ()
        if previous is None:
            _members(log, 0)
        else:
            self.initial, self.entries = _load(log, previous, self._pins)
        self._anchor = restored._private(log)

    def counts(self):
        return self._reader.counts()

    def _permit(self):
        require(self._guard() is None, "owner guard")
        require(_roots(self._root, self._log) == self._roots, "stream roots moved")
        for f, (sig, _) in self._flat.items():
            restored._stationary(((f, sig),))

    def _check(self):
        self._permit()
        restored._stationary(self._pins.items())

    def _ready(self):
        self._check()
        require(restored._private(self._log) == self._anchor, "journal moved")

    def publish(self, request, *, expected):
        """Invoke the native writer once, with a durable begin before entry."""
        require(not self._pending, "unresolved publication")
        exact(expected)
        require(type(request) is Request and expected == request.digest(), "approval")
        self._ready()
        accepted = self._head.approvals if self._head else ()
        i = len(accepted) + 1
        require(
            i <= history._MAX_UPDATES
            and all(a != request.attempt for a, _ in accepted),
            "attempt",
        )
        if self.entries:
            last = self.entries[-1]
            _continuity(last.request, request, last.update.reference)
        logical = self._root / "spot" / request.symbol / (request.month + ".parquet")

        def before():
            return _reference(
                logical, request.legacy, request.base, request.before, self._flat
            )

        origin = before()
        token = (
            payload_info(working.reference_path(logical))
            if origin is not None
            else None
        )
        prepared = _begin(
            request, self._head.tip if self._head else None, origin if i == 1 else None
        )
        require(len(prepared) <= _LIMIT, "evidence length")
        frames = self._reader.frames(
            request.days, month=request.month, symbol=request.symbol
        )
        require(
            managed.day_batch_sha256(frames, month=request.month, symbol=request.symbol)
            == request.days_sha256,
            "approved batch",
        )
        self._ready()
        head = _expected_head(logical, frames[0])
        _admit(logical, head, origin, request, self._first_call)
        self._pending = True
        _write(_slot(self._log, i, "begin"), prepared, self._pins)
        self._anchor = restored._private(self._log)

        def check():
            prior = _head_token(head)
            self._ready()
            require(_head_token(head) == prior, "inner head changed in owner guard")
            restored._stationary(
                [
                    (working.reference_path(logical), token),
                    (manifest_path(logical), None),
                ]
            )
            if request.legacy is None:
                require(not os.path.lexists(logical), "unexpected flat file")

        # A failed or interrupted call must not reuse this in-memory writer.
        check()
        require(before() == origin, "initial reference changed")
        result = managed.publish_spot_days(
            logical,
            frames,
            month=request.month,
            symbol=request.symbol,
            expected_base_sha256=request.base,
            expected_days_sha256=request.days_sha256,
            before_commit=check,
        )
        ref = working.reference_path(logical)
        observed = payload_info(ref)
        require(0 < observed["size"] <= 16384, "returned reference length")
        current = _reference(
            logical,
            request.legacy,
            result["source_sha256"],
            history._pin(ref.read_bytes()),
            self._flat,
        )
        changes = result["changed_days"]
        require(
            result["base_sha256"] == request.base
            and result["days_sha256"] == request.days_sha256,
            "result",
        )
        require(current != origin or token == observed, "rewritten no-op reference")
        step = history.Update(
            request.attempt, request.base, request.days_sha256, current
        )
        pins = _published(
            logical, head, observed, request, step, result, current != origin
        )
        self._ready()
        restored._stationary(pins)
        finish = _finish(request, prepared, current, result["source_sha256"], changes)
        self._ready()
        restored._stationary(pins)
        _write(_slot(self._log, i, "return"), finish, self._pins)
        self._check()
        restored._stationary(pins)
        _members(self._log, i)
        self._anchor = restored._private(self._log)
        if i == 1:
            self.initial = origin
        self.entries += (Entry(request, step, changes),)
        self._first_call = False
        self._head = Head(accepted + ((request.attempt, expected),), _sha(finish))
        self._pending = False
        return self._head


def binding(head, target, initial, updates, *, scope):
    """Use at the owner before readback. Bind the stream to one approved selection."""
    require(type(head) is Head, "checkpoint")
    digest = history.history_digest(target, initial, updates, scope=scope)
    require(
        [a for a, _ in head.approvals] == [u.attempt for u in updates], "attempt order"
    )
    return _sha(closed._json([_FORMAT, asdict(head), digest]))


def verify_journal(
    root, log, target, head, *, scope, expected, read_zip, guard, share=True
):
    """Replay only after verify_selected, under the same locks on the same tree.

    expected is the owner's independent binding. Raw archives must still be
    supplied and checked, even if the return was a no-op. A local receipt
    cannot authenticate upstream, account for an unrecorded call or certify
    the separate downloader ledger.
    """
    exact(expected)
    exact(scope)
    pins = {}
    roots = _roots(root, log)
    anchor = restored._private(log)

    def check():
        require(guard() is None, "owner guard")
        require(
            roots == _roots(root, log) and restored._private(log) == anchor,
            "journal moved",
        )

    check()
    initial, entries = _load(log, head, pins)
    updates = tuple(e.update for e in entries)
    require(
        binding(head, target, initial, updates, scope=scope) == expected,
        "owner binding",
    )
    first = entries[0].request
    require(
        (first.symbol, first.month, first.legacy)
        == (target.symbol, target.month, target.legacy),
        "target scope",
    )
    reader = SourceReader(_guarded(read_zip, check), share=share)
    sequence = iter(entries)

    def inputs(attempt):
        check()
        request = next(sequence).request
        require(request.attempt == attempt, "unexpected attempt")
        return reader.frames(request.days, month=target.month, symbol=target.symbol)

    report = history.verify_history(
        root,
        target,
        initial,
        updates,
        scope=scope,
        expected_history=history.history_digest(target, initial, updates, scope=scope),
        read_days=inputs,
        guard=check,
    )
    for entry, row in zip(entries, report["updates"], strict=True):
        require(
            entry.changes == len(row["changed"])
            and entry.request.attempt == row["attempt"],
            "return accounting",
        )
    # The last external guard has already run before verify_history's
    # source fence. Never invoke the caller again after that fence.
    require(roots == _roots(root, log), "stream roots moved")
    restored._stationary(pins.items())
    require(anchor == restored._private(log), "journal moved")
    return dict(
        contract=_FORMAT,
        binding=expected,
        history=report,
        source=reader.counts(),
        returns=len(entries),
        unchanged_returns=sum(not r["created"] for r in report["updates"]),
        approval_chain_checked=True,
        upstream_authenticated=False,
        downloader_ledger_verified=False,
        deployment_approved=False,
        retirement_approved=False,
    )
