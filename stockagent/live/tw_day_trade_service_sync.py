"""Compact receipts for the Discord -> paper engine -> dashboard pipeline.

The large simulation state is intentionally not a synchronization primitive.
The paper engine publishes this small receipt only after every related state
file has been atomically replaced.  Readers can therefore acknowledge one
committed revision without repeatedly parsing multi-megabyte ledgers.
"""

from __future__ import annotations

from contextlib import contextmanager, ExitStack
from contextvars import ContextVar
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
import threading
import time
from typing import Any, Final, Mapping
from stockagent.live.paper_mode_snapshot import (
    CONTRACT as MODE_SNAPSHOT_CONTRACT, MAX_SNAPSHOT_BYTES, mode_object_generations,
    MANIFEST_KEY, _generation,
)
from stockagent.live.paper_journal import HEADS as JOURNAL_HEADS, layout_generations
from stockagent.private_json import loads as private_json_loads


SERVICE_SYNC_FILENAME: Final[str] = "service_sync.json"
SERVICE_SYNC_DURABLE_ACK_FILENAME: Final[str] = "service_sync_durable_ack.json"
SERVICE_SYNC_DURABLE_ACK_CONTRACT: Final[str] = "post_commit_directory_fsync_v1"
DISCORD_SERVICE_STATUS_FILENAME: Final[str] = "service_status.json"
SERVICE_SYNC_SCHEMA_VERSION: Final[int] = 1
PAPER_JOURNAL_FILENAMES: Final[tuple[str, ...]] = (
    "signals.jsonl", "orders.jsonl", "fills.jsonl", "events.jsonl",
    "marks.jsonl", "benchmark_marks.jsonl",
)


def paper_journal_generations(root: Path, *, names: tuple[str, ...] = PAPER_JOURNAL_FILENAMES) -> dict[str, list[int] | None]:
    """Bind the commit to exact local journal metadata, not size alone.

    This is a read-consistency fence, NOT a prefix-integrity proof. It cannot
    authorize skipping the canonical reader's rewrite detection or hashing.
    Missing files are explicit, and permission/I/O errors remain errors.
    """
    if len(set(names)) != len(names) or not set(names) <= set(PAPER_JOURNAL_FILENAMES):
        raise ValueError("invalid paper journal dependency scope")
    return {**_paper_file_generations(root, names),
            **layout_generations(Path(root), names=names)}


def scoped_paper_journal_generations(generations: Mapping, names: tuple[str, ...]) -> dict:
    """Select raw files AND their complete head/enrollment dependency keys."""
    if (not isinstance(generations, Mapping) or len(set(names)) != len(names)
            or not set(names) <= set(PAPER_JOURNAL_FILENAMES) or not set(names) <= generations.keys()):
        raise PaperReadChanged("committed journal dependency scope unavailable")
    keys = set(names) | {str(Path(JOURNAL_HEADS) / (name + suffix))
                         for name in names for suffix in (".json", ".enrolled")}
    return {key: value for key, value in generations.items() if key in keys}


def paper_projection_generations(root: Path) -> dict[str, list[int] | None]:
    return _paper_file_generations(root, ("state.json", "positions.json", "status.json"))


def _paper_file_generations(root: Path, names) -> dict[str, list[int] | None]:
    result = {}
    for name in names:
        try:
            stat = (Path(root) / name).stat()
        except FileNotFoundError:
            result[name] = None
        else:
            result[name] = [stat.st_dev, stat.st_ino, stat.st_size,
                            stat.st_mtime_ns, stat.st_ctime_ns]
    return result


class PaperReadChanged(OSError):
    """The requested projection is not one stable committed paper view."""


class CapturedPaperUnsupported(Exception):
    """Use the strict reader for legacy and immutable mode-object layouts."""


def paper_commit_identity(payload: Mapping[str, Any] | None, *, state: bool = False) -> tuple:
    payload = payload or {}
    return (payload.get("engine_run_id"), payload.get("state_revision"),
            payload.get("dashboard_content_revision" if state else "content_revision"))


def require_paper_commit_identity(state, status, receipt) -> tuple:
    identity = paper_commit_identity(receipt)
    run, revision, content = identity
    if (not isinstance(run, str) or not run or type(revision) is not int or revision <= 0
            or type(content) is not int or content < 0
            or paper_commit_identity(state, state=True) != identity
            or paper_commit_identity(status) != identity):
        raise PaperReadChanged("dashboard commit is missing, incomplete or inconsistent")
    return identity


def capture_committed_paper_inputs_once(root: Path, *, _pins: ExitStack | None = None) -> tuple[dict, dict, dict]:
    """Canonical FD capture shared by status and paginated detail readers."""
    receipt = load_service_sync(root)
    if not isinstance(receipt, dict):
        raise PaperReadChanged("durable captured snapshot is unavailable")
    if "durability_ack" not in receipt or receipt.get("state_storage_contract") == MODE_SNAPSHOT_CONTRACT:
        raise CapturedPaperUnsupported("use the strict reader for this storage layout")
    if (not isinstance(receipt.get("durability_ack"), dict) or receipt.get("state_storage_contract") is not None
            or receipt.get("simulation_only") is not True or receipt.get("production_order_possible") is not False
            or not isinstance(receipt.get("projection_generations"), dict)
            or not isinstance(receipt.get("journal_generations"), dict)):
        raise PaperReadChanged("durable captured snapshot is unavailable")
    opened = []
    limits = {"state.json": 128 * 1024 * 1024, "status.json": 2 * 1024 * 1024}
    verified = False
    try:
        for name, maximum in limits.items():
            fd = os.open(root / name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
            stream = os.fdopen(fd, "rb")
            if _pins is not None:
                _pins.enter_context(stream)
            opened.append((name, stream))
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_size > maximum
                    or list(_generation(info)) != receipt["projection_generations"].get(name)):
                raise PaperReadChanged("projection differs from captured commit")
        values = {}
        for name, stream in opened:
            signature = receipt["projection_generations"][name]
            raw = stream.read(limits[name] + 1)
            if len(raw) != signature[2] or list(_generation(os.fstat(stream.fileno()))) != signature:
                raise PaperReadChanged("captured projection changed while reading")
            value = private_json_loads(raw)
            if (not isinstance(value, dict) or MANIFEST_KEY in value
                    or value.get("simulation_only") is not True
                    or value.get("production_order_possible") is not False):
                raise PaperReadChanged("captured projection has unsupported state storage")
            values[name] = value
        require_paper_commit_identity(values["state.json"], values["status.json"], receipt)
        verified = True
        return receipt, values["state.json"], values["status.json"]
    except (OSError, ValueError, TypeError, UnicodeError) as error:
        if isinstance(error, PaperReadChanged):
            raise
        raise PaperReadChanged("captured projection could not be verified") from error
    finally:
        if not verified or _pins is None:
            for _, stream in opened:
                stream.close()


def capture_committed_paper_inputs(root: Path, *, capture_once=None, _pins: ExitStack | None = None) -> tuple[dict, dict, dict]:
    for attempt in range(16):
        try:
            if capture_once is not None or _pins is None:
                return (capture_once or capture_committed_paper_inputs_once)(root)
            return capture_committed_paper_inputs_once(root, _pins=_pins)
        except OSError:
            if attempt == 15:
                raise
            time.sleep(.02)
    raise AssertionError("bounded capture retry exhausted")


_CAPTURED_PAPER_OBJECTS: ContextVar[dict | None] = ContextVar("captured_paper_objects", default=None)
_CAPTURED_PAPER_READS: ContextVar[dict | None] = ContextVar("captured_paper_reads", default=None)
_VALIDATING_PAPER_READS: ContextVar[bool] = ContextVar("validating_paper_reads", default=False)
_CAPTURED_PAPER_VALIDATION: ContextVar[Any] = ContextVar("captured_paper_validation", default=None)
_CAPTURED_PAPER_TAILS: ContextVar[dict | None] = ContextVar("captured_paper_tails", default=None)
_COPYING_PAPER_TAIL: ContextVar[bool] = ContextVar("copying_paper_tail", default=False)
# At most two already-validated read sets; never a journal-prefix admission.
# Each descriptor pins its original inode against ABA until eviction.
_VERIFIED_SIGNAL_TAILS: list[dict] = []
_VERIFIED_SIGNAL_TAILS_LOCK = threading.Lock()


def _signal_tail_cache_candidates(context: dict) -> list[dict]:
    expected = context["expected"].get("signals.jsonl")
    if not isinstance(expected, list):
        return []
    with _VERIFIED_SIGNAL_TAILS_LOCK:
        return [entry for entry in reversed(_VERIFIED_SIGNAL_TAILS)
            if entry["root"] == context["root"] and entry["run"] == context["run"]
            and entry["revision"] <= context["revision"]
            and tuple(expected[:2]) == (entry["info"].st_dev, entry["info"].st_ino)
            and entry["info"].st_size <= expected[2]]


def _reuse_verified_signal_tail(context: dict, path: Path, *, maximum_bytes: int, required_markers: tuple[bytes, ...]):
    for entry in _signal_tail_cache_candidates(context):
        data = entry["data"][-maximum_bytes:]
        start = entry["start"] + len(entry["data"]) - len(data)
        if not all(marker in data for marker in required_markers):
            continue  # A different retained read-set may contain this decision.
        with _VERIFIED_SIGNAL_TAILS_LOCK:
            if not any(item is entry for item in _VERIFIED_SIGNAL_TAILS):
                continue
            descriptor = os.dup(entry["descriptor"])
        stream = context["pins"].enter_context(os.fdopen(descriptor, "rb"))
        info, actual = entry["info"], path.stat()
        if ((actual.st_dev, actual.st_ino) != (info.st_dev, info.st_ino)
                or actual.st_size < info.st_size
                or os.pread(descriptor, len(data), start) != data):
            raise PaperReadChanged("cached paper journal read-set was replaced or rewritten")
        return {"data":data, "start":start, "info":info, "stream":stream,
            "accepted":False, "invalidated":False, "verified_generation":list(_generation(actual)),
            "reused":True}
    return None


def _remember_verified_signal_tail(context: dict) -> None:
    copy = context["copies"].get("signals.jsonl")
    if copy is None or not copy["accepted"] or copy["invalidated"] or copy.get("reused"):
        return
    entry = {key:copy[key] for key in ("data", "start", "info")}
    entry.update(root=context["root"], run=context["run"], revision=context["revision"])
    entry["descriptor"] = os.dup(copy["stream"].fileno())
    with _VERIFIED_SIGNAL_TAILS_LOCK:
        _VERIFIED_SIGNAL_TAILS.append(entry)
        while len(_VERIFIED_SIGNAL_TAILS) > 2:
            os.close(_VERIFIED_SIGNAL_TAILS.pop(0)["descriptor"])


def capture_committed_journal_tail(path: Path, *, maximum_bytes: int = 64 * 1024**2,
        reuse_verified: bool = True, required_markers: tuple[bytes, ...] = ()):
    """Copy a bounded exact committed read-set BEFORE expensive JSON decoding.

    This is not an append proof for the whole legacy journal. Only a complete
    latest-decision query may accept the copy; fallback readers stay strict.
    """
    context = _CAPTURED_PAPER_TAILS.get()
    path = Path(path).resolve()
    if context is None or path.parent != context["root"] or path.name not in context["expected"]:
        return None
    from stockagent.live.paper_journal import managed, open_paper_journal
    if managed(path):
        return None  # Existing immutable readers retain their lineage fence.
    prior = context["copies"].get(path.name)
    if prior is not None:
        if reuse_verified or not prior.get("reused"):
            return prior if not prior["invalidated"] else None
        del context["copies"][path.name]  # Cached bytes lacked this decision; use the exact new commit.
    if type(maximum_bytes) is not int or not 0 < maximum_bytes <= 256 * 1024**2:
        raise ValueError("committed journal copy needs a bounded read-set")
    if reuse_verified and path.name == "signals.jsonl":
        cached = _reuse_verified_signal_tail(context, path, maximum_bytes=maximum_bytes, required_markers=required_markers)
        if cached is not None:
            context["copies"][path.name] = cached
            return cached
    token = _COPYING_PAPER_TAIL.set(True)
    try:
        stream = context["pins"].enter_context(open_paper_journal(path, "rb"))
        info = os.fstat(stream.fileno())
        signature = list(_generation(info))
        if signature != context["expected"][path.name]:
            raise PaperReadChanged("journal differs before committed tail capture")
        start = max(0, info.st_size - maximum_bytes)
        stream.seek(start)
        data = stream.read(info.st_size - start)
        if (len(data) != info.st_size - start or list(_generation(os.fstat(stream.fileno()))) != signature
                or list(_generation(path.stat())) != signature):
            raise PaperReadChanged("journal changed during committed tail capture")
        copy = {"data":data,"start":start,"info":info,"stream":stream,
                "accepted":False,"invalidated":False,"verified_generation":signature}
        context["copies"][path.name] = copy
        return copy
    finally:
        _COPYING_PAPER_TAIL.reset(token)


def accept_committed_journal_tail(path: Path, copy: dict, *, relative_start: int = 0) -> None:
    context = _CAPTURED_PAPER_TAILS.get()
    if context is None or context["copies"].get(Path(path).name) is not copy or copy["invalidated"]:
        raise PaperReadChanged("unbound committed journal copy")
    if type(relative_start) is not int or not 0 <= relative_start <= len(copy["data"]):
        raise ValueError("invalid committed journal read-set boundary")
    if relative_start:
        copy["data"] = copy["data"][relative_start:]
        copy["start"] += relative_start
    copy["accepted"] = True


def record_uncaptured_journal_read(path: Path) -> None:
    context = _CAPTURED_PAPER_TAILS.get()
    if context is not None and not _COPYING_PAPER_TAIL.get():
        copy = context["copies"].get(Path(path).name) if Path(path).resolve().parent == context["root"] else None
        if copy is not None:
            copy["invalidated"] = True


def captured_paper_source_stat(path: Path):
    context = _CAPTURED_PAPER_TAILS.get()
    if context is not None and Path(path).resolve().parent == context["root"]:
        copy = context["copies"].get(Path(path).name)
        if copy is not None and copy["accepted"] and not copy["invalidated"]:
            return copy["info"]
    return Path(path).stat()


def _copied_journal_sources(context: dict) -> set[str]:
    accepted = set()
    for name, copy in context["copies"].items():
        if not copy["accepted"] or copy["invalidated"]:
            continue
        path = context["root"] / name
        current = path.stat()
        generation = list(_generation(current))
        original = copy["info"]
        if (not stat.S_ISREG(current.st_mode) or (current.st_dev,current.st_ino) != (original.st_dev,original.st_ino)
                or current.st_size < original.st_size):
            raise PaperReadChanged("copied paper journal disappeared, replaced or truncated")
        if generation != copy["verified_generation"]:
            # Check only the actual captured read-set, not 134 GB of unrelated
            # history. Rewrites of consumed bytes still fail; growth alone is
            # never accepted as a prefix proof or financial admission.
            stream = copy["stream"]
            if (os.pread(stream.fileno(), len(copy["data"]), copy["start"]) != copy["data"]
                    or (os.fstat(stream.fileno()).st_dev,os.fstat(stream.fileno()).st_ino)
                    != (original.st_dev,original.st_ino)):
                raise PaperReadChanged("copied paper journal read-set was rewritten")
            copy["verified_generation"] = generation
        accepted.add(name)
    return accepted


def record_captured_paper_dependency(key: tuple, expected, observe) -> None:
    """Fence the sources a DTO actually consumed, not unrelated archives."""
    reads = _CAPTURED_PAPER_READS.get()
    if reads is None or _VALIDATING_PAPER_READS.get():
        return
    prior = reads.get(key)
    if prior is not None and prior[0] != expected:
        raise PaperReadChanged("captured paper dependency changed between reads")
    reads[key] = (expected, observe)


def validate_captured_paper_read() -> None:
    """Validate before publishing a cache entry, as well as on guard exit."""
    validate = _CAPTURED_PAPER_VALIDATION.get()
    if validate is not None:
        validate()


def captured_paper_object(path: Path) -> dict | None:
    """Only request-local, verified state/status; never a cross-request cache."""
    values = _CAPTURED_PAPER_OBJECTS.get()
    value = values.get(Path(path).resolve()) if values is not None else None
    return dict(value) if value is not None else None


@contextmanager
def captured_paper_read_guard(root: Path, *, projection_names: tuple[str, ...] | None = None,
                              reads_journals: bool = True, journal_names: tuple[str, ...] | None = None):
    """Hold captured inodes until DTO completion; prevent recycled-inode ABA."""
    with ExitStack() as pins:
        with _captured_paper_read_guard(root, projection_names=projection_names,
                reads_journals=reads_journals, journal_names=journal_names, _pins=pins) as receipt:
            yield receipt


@contextmanager
def _captured_paper_read_guard(root: Path, *, projection_names: tuple[str, ...] | None = None,
                              reads_journals: bool = True, journal_names: tuple[str, ...] | None = None,
                              _pins: ExitStack | None = None):
    """Pin a durable inline commit while permitting later atomic commits.

    Consumed journals and uncaptured projections must remain EXACT. This does not bless
    append-only prefixes, skip rewrite detection or change the strict reader.
    A projection-only DTO must explicitly declare that it never reads journals.
    Unsupported/legacy layouts retain that strict guard and yield None.
    """
    root = Path(root).resolve()
    current = load_service_sync(root)
    if (not isinstance(current, dict) or "durability_ack" not in current
            or current.get("state_storage_contract") is not None):
        with committed_paper_read_guard(root):
            yield None
        return
    try:
        receipt, state, status = capture_committed_paper_inputs(root, _pins=_pins)
    except CapturedPaperUnsupported:
        with committed_paper_read_guard(root):
            yield None
        return
    generations = receipt["projection_generations"]
    captured_names = {"state.json", "status.json"}
    consumed = set(generations) if projection_names is None else set(projection_names)
    if not captured_names <= consumed <= set(generations):
        raise ValueError("invalid captured projection dependency scope")
    names = PAPER_JOURNAL_FILENAMES if journal_names is None else journal_names
    expected_journals = (scoped_paper_journal_generations(receipt["journal_generations"], names)
                         if reads_journals else {})
    tail_context = {"root":root,"expected":expected_journals,"copies":{},"pins":_pins,
        "run":receipt["engine_run_id"],"revision":receipt["state_revision"]}

    def validate(*, check_journals=True):
        if reads_journals and check_journals:
            copied = _copied_journal_sources(tail_context)
            observed = paper_journal_generations(root, names=names)
            if (observed.keys() != expected_journals.keys()
                    or any(observed.get(key) != expected for key, expected in expected_journals.items() if key not in copied)):
                raise PaperReadChanged("captured paper journals changed")
        actual = paper_projection_generations(root)
        for name, expected in generations.items():
            if name not in consumed:
                continue  # A dependency not read by this declared DTO.
            if name not in captured_names:
                if actual.get(name) != expected:
                    raise PaperReadChanged("uncaptured paper projection changed")
            elif actual.get(name) is None:
                raise PaperReadChanged("captured paper projection disappeared")
            elif actual[name][:2] == expected[:2] and actual[name] != expected:
                raise PaperReadChanged("captured paper projection rewritten in place")
        # A newer in-progress commit may not have its durable ACK yet. Its
        # unacknowledged VALUES are not consumed; only fence writer identity.
        head = read_json_object(root / SERVICE_SYNC_FILENAME)
        if not isinstance(head, Mapping) or head.get("engine_run_id") != receipt.get("engine_run_id"):
            raise PaperReadChanged("captured paper owner changed")

    # Defer only this initial check when a previously acknowledged, pinned
    # signal read-set can prove the consumed bytes. Publication/exit still
    # require a complete accepted copy, or EXACT ordinary journal metadata.
    reusable = names == ("signals.jsonl",) and bool(_signal_tail_cache_candidates(tail_context))
    validate(check_journals=not reusable)
    token = _CAPTURED_PAPER_OBJECTS.set({root / "state.json": state, root / "status.json": status})
    reads_token = _CAPTURED_PAPER_READS.set({})
    tails_token = _CAPTURED_PAPER_TAILS.set(tail_context)
    def validate_read():
        validate()
        validating = _VALIDATING_PAPER_READS.set(True)
        try:
            for key, (expected, observe) in _CAPTURED_PAPER_READS.get().items():
                if observe() != expected:
                    raise PaperReadChanged("captured paper dependency changed: " + str(key[0]))
        finally:
            _VALIDATING_PAPER_READS.reset(validating)

    validation_token = _CAPTURED_PAPER_VALIDATION.set(validate_read)
    try:
        yield receipt
        validate_read()
        _remember_verified_signal_tail(tail_context)
    finally:
        _CAPTURED_PAPER_TAILS.reset(tails_token)
        _CAPTURED_PAPER_VALIDATION.reset(validation_token)
        _CAPTURED_PAPER_READS.reset(reads_token)
        _CAPTURED_PAPER_OBJECTS.reset(token)


def _history_state_at_receipt(root: Path, receipt: Mapping[str, Any]) -> dict[str, Any]:
    """Read a bounded state header from the exact durably acknowledged inode."""
    expected = (receipt.get("projection_generations") or {}).get("state.json")
    if not isinstance(expected, list) or len(expected) != 5:
        raise PaperReadChanged("paper history state generation is unavailable")
    try:
        fd = os.open(root / "state.json", os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(fd, "rb") as source:
            info = os.fstat(source.fileno())
            signature = [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_SNAPSHOT_BYTES or signature != expected:
                raise PaperReadChanged("paper history state is ahead of its commit marker")
            raw = source.read(MAX_SNAPSHOT_BYTES + 1)
            after = os.fstat(source.fileno())
            if (len(raw) != expected[2]
                    or [after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns] != expected):
                raise PaperReadChanged("paper history state changed during scope capture")
        state = private_json_loads(raw)
        if (not isinstance(state, dict) or state.get("engine_run_id") != receipt.get("engine_run_id")
                or state.get("state_revision") != receipt.get("state_revision")
                or state.get("dashboard_content_revision") != receipt.get("content_revision")):
            raise PaperReadChanged("paper history state differs from its commit identity")
        return state
    except (OSError, ValueError, TypeError, UnicodeError) as error:
        if isinstance(error, PaperReadChanged):
            raise
        raise PaperReadChanged("paper history state could not be captured") from error


@contextmanager
def committed_paper_read_guard(root: Path):
    """Bracket financial readers without locking or parsing large state.

    New receipts bind BOTH journals and replaced projections. A matching
    journal size alone cannot validate a state rename before the commit marker.
    Legacy receipts retain their prior diagnostic semantics, not this proof.
    """
    receipt = load_service_sync(root)
    if receipt is None and (Path(root) / SERVICE_SYNC_FILENAME).exists():
        # An absent historical marker is legacy diagnostic input; a present
        # corrupt/unsupported marker is not. Never downgrade known commit
        # corruption into permission to publish an unfenced financial view.
        raise PaperReadChanged("paper commit marker is invalid or unreadable")
    if not isinstance(receipt, Mapping) or "projection_generations" not in receipt:
        yield
        return
    identity = tuple(receipt.get(key) for key in ("engine_run_id", "state_revision", "content_revision"))
    if (not isinstance(identity[0], str) or not identity[0]
            or type(identity[1]) is not int or identity[1] <= 0
            or type(identity[2]) is not int or identity[2] < 0):
        raise PaperReadChanged("invalid committed paper identity")

    def matches():
        try:
            return (paper_projection_generations(root) == receipt.get("projection_generations")
                    and paper_journal_generations(root) == receipt.get("journal_generations")
                    and (receipt.get("state_storage_contract") is None
                         or (receipt.get("state_storage_contract") == MODE_SNAPSHOT_CONTRACT
                             and mode_object_generations(root) == receipt.get("mode_object_generations"))))
        except (OSError, ValueError, TypeError):
            return False

    if not matches():
        raise PaperReadChanged("paper files are ahead of their commit marker")
    yield
    after = load_service_sync(root) or {}
    if (tuple(after.get(key) for key in ("engine_run_id", "state_revision", "content_revision"))
            != identity or not matches()):
        raise PaperReadChanged("paper commit changed during view construction")


@contextmanager
def committed_paper_history_read_guard(root: Path, *, captured_commit_as_of: bool = False):
    """Fence only the complete curve's inputs, not unrelated order traffic.

    Curves read product/roster from state, marks and benchmark journals. An
    order/fill/valuation commit may advance while those inputs stay identical.
    Relevant bytes still need their own canonical integrity checks; this scope
    fence grants neither an append-prefix shortcut nor an unacknowledged mark.
    """
    root = Path(root)
    if captured_commit_as_of:
        # Reuse the same pinned durable snapshot as detail DTOs. A newer
        # unrelated position commit need not finish its ACK before we publish
        # an already acknowledged curve whose consumed marks did not change.
        # Default/history-export callers retain the independent strict guard.
        with captured_paper_read_guard(root, projection_names=("state.json", "status.json"),
                journal_names=("marks.jsonl", "benchmark_marks.jsonl")) as captured:
            if captured is None:
                with committed_paper_history_read_guard(root) as scope:
                    yield scope
                return
            state = captured_paper_object(root / "state.json")
            markets = state.get("enabled_markets")
            registered = captured.get("enabled_markets")
            if not isinstance(registered, list) or any(not isinstance(m, str) or not m for m in registered):
                raise PaperReadChanged("invalid committed paper history identity")
            if markets is not None and markets != captured.get("enabled_markets"):
                raise PaperReadChanged("paper history state owner or roster differs from its commit")
            yield {"product": state.get("product") or "tw_day_trade", "enabled_markets": None if markets is None else list(markets)}
            head = read_json_object(root / SERVICE_SYNC_FILENAME)
            if head.get("enabled_markets") != captured.get("enabled_markets"):
                raise PaperReadChanged("paper history state owner or roster differs from its commit")
        return
    receipt = load_service_sync(root)
    if receipt is None and (root / SERVICE_SYNC_FILENAME).exists():
        raise PaperReadChanged("paper history commit marker is invalid or unreadable")
    if not isinstance(receipt, Mapping) or "projection_generations" not in receipt:
        yield
        return
    run = receipt.get("engine_run_id")
    markets = receipt.get("enabled_markets")
    if (not isinstance(run, str) or not run or not isinstance(markets, list)
            or any(not isinstance(market, str) or not market for market in markets)
            or type(receipt.get("state_revision")) is not int or receipt["state_revision"] <= 0
            or type(receipt.get("content_revision")) is not int or receipt["content_revision"] < 0):
        raise PaperReadChanged("invalid committed paper history identity")
    names = ("marks.jsonl", "benchmark_marks.jsonl")

    def generations():
        try:
            return {**_paper_file_generations(root, names), **layout_generations(root, names=names)}
        except (OSError, ValueError, TypeError) as exc:
            raise PaperReadChanged("history journal generation is unavailable") from exc

    def acknowledged(actual, committed):
        expected = committed.get("journal_generations")
        if not isinstance(expected, dict) or any(name not in expected for name in names):
            return False
        scoped = {key: value for key, value in expected.items()
                  if key in names or any(key.startswith(f"journal_heads/{name}.") for name in names)}
        return scoped == actual

    def state_scope(initial, expected_journals):
        # Opening a handle bound to the acknowledged generation makes a later
        # atomic state rename irrelevant. If admission lands between renames,
        # retry against a NEW receipt, never accept the uncommitted pathname.
        candidate = initial
        last_error = None
        for attempt in range(16):
            if attempt:
                time.sleep(0.02)
                candidate = load_service_sync(root)
            if not isinstance(candidate, Mapping):
                last_error = PaperReadChanged("paper history commit marker is invalid or unreadable")
                continue
            if candidate.get("engine_run_id") != run or candidate.get("enabled_markets") != markets:
                raise PaperReadChanged("paper history state owner or roster differs from its commit")
            if not acknowledged(expected_journals, candidate):
                raise PaperReadChanged("history journals are ahead of their commit marker")
            try:
                state = _history_state_at_receipt(root, candidate)
            except PaperReadChanged as error:
                last_error = error
                continue
            roster = state.get("enabled_markets")
            if roster is not None and roster != markets:
                raise PaperReadChanged("paper history state owner or roster differs from its commit")
            return state.get("product") or "tw_day_trade", None if roster is None else tuple(roster)
        raise last_error or PaperReadChanged("paper history state capture failed")

    before = generations()
    if not acknowledged(before, receipt):
        raise PaperReadChanged("history journals are ahead of their commit marker")
    scope = state_scope(receipt, before)
    yield {"product": scope[0], "enabled_markets": None if scope[1] is None else list(scope[1])}
    after = load_service_sync(root)
    if generations() != before:
        raise PaperReadChanged("paper history inputs changed during view construction")
    if state_scope(after, before) != scope or generations() != before:
        raise PaperReadChanged("paper history inputs changed during view construction")


@contextmanager
def committed_tw_curve_read_guard(root: Path):
    """TW public chart: acknowledge the roster and only the two mark journals.

    The fixed TW route/product and the roster are already bound by the engine's
    durable marker. Neither 8 MiB of unrelated positions nor a fresh order
    commit is required to read marks from that acknowledged generation.
    """
    receipt = load_service_sync(root)
    if not isinstance(receipt, dict) or "durability_ack" not in receipt:
        with committed_paper_history_read_guard(root) as state:
            yield state
        return
    run, markets = receipt.get("engine_run_id"), receipt.get("enabled_markets")
    if (not isinstance(run, str) or not run or not isinstance(markets, list) or not markets
            or not all(isinstance(m, str) and m for m in markets)
            or len(set(markets)) != len(markets) or type(receipt.get("state_revision")) is not int
            or receipt["state_revision"] <= 0 or receipt.get("simulation_only") is not True
            or receipt.get("production_order_possible") is not False):
        raise PaperReadChanged("invalid committed Taiwan curve scope")
    names = ("marks.jsonl", "benchmark_marks.jsonl")
    expected = scoped_paper_journal_generations(receipt.get("journal_generations"), names)
    if paper_journal_generations(root, names=names) != expected:
        raise PaperReadChanged("history journals are ahead of their commit marker")
    yield {"product": "tw_day_trade", "enabled_markets": list(markets)}
    head = read_json_object(root / SERVICE_SYNC_FILENAME)
    if (head.get("engine_run_id") != run or head.get("enabled_markets") != markets
            or head.get("simulation_only") is not True or head.get("production_order_possible") is not False
            or paper_journal_generations(root, names=names) != expected):
        raise PaperReadChanged("paper history inputs changed during view construction")


def read_json_object(path: Path) -> dict[str, Any]:
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"JSON root is not an object: {path}")
    return payload


def read_service_ack_pair(engine_path: Path, discord_path: Path, *,
                          timeout_seconds: float = 2., poll_seconds: float = .05,
                          reader=None):
    """Observe one stable committed engine revision and its exact Discord ACK.

    Whole-second retries can phase-lock with the independent one-second owners
    and report a perpetual one-revision lag. Short bounded observation is not a
    looser ACK: require exact run/revision equality and bracket the bot read
    with the same engine revision. Freshness/source/market checks stay with the
    caller. This reads compact receipts only, never state, quotes or orders.
    """
    if not 0 < poll_seconds <= timeout_seconds <= 10:
        raise ValueError("ACK observation requires 0 < poll <= timeout <= 10 seconds")
    def committed_read(path):
        if Path(path).name == SERVICE_SYNC_FILENAME:
            receipt = load_service_sync(Path(path).parent)
            if receipt is None:
                raise ValueError("engine receipt is not durably acknowledged")
            return receipt
        return read_json_object(path)

    read = reader or committed_read
    started = time.monotonic()
    deadline = started + timeout_seconds
    attempts = 0
    while True:
        attempts += 1
        try:
            before, bot, engine = read(engine_path), read(discord_path), read(engine_path)
            if not all(isinstance(value, dict) for value in (before, bot, engine)):
                raise ValueError("object service receipts required")
        except (OSError, ValueError, TypeError):
            before, bot, engine = {}, {}, {}
        revision, acknowledged = engine.get("state_revision"), bot.get("engine_state_revision")
        valid = type(revision) is int and revision > 0 and type(acknowledged) is int and acknowledged > 0
        lag = revision - acknowledged if valid else None
        run = engine.get("engine_run_id")
        stable = bool(isinstance(run, str) and run and before.get("engine_run_id") == run
                      and before.get("state_revision") == revision and type(before.get("state_revision")) is int)
        matched = bool(valid and stable and lag == 0 and bot.get("engine_run_id") == run)
        remaining = deadline - time.monotonic()
        if matched or remaining <= 0:
            return engine, bot, {"matched": matched, "stable_engine_pair": stable,
                                 "revision_lag": lag, "attempts": attempts,
                                 "elapsed_ms": round((time.monotonic() - started) * 1000, 3),
                                 "policy": "bounded_stable_exact_run_revision_ack_v1"}
        time.sleep(min(poll_seconds, remaining))


def load_service_sync(state_dir: Path) -> dict[str, Any] | None:
    """Load the paper engine's compact commit receipt, if one exists."""

    path = Path(state_dir) / SERVICE_SYNC_FILENAME
    try:
        payload = read_json_object(path)
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None
    try:
        supported = int(payload.get("schema_version") or 0) == SERVICE_SYNC_SCHEMA_VERSION
    except (TypeError, ValueError, OverflowError):
        return None
    if not supported:
        return None
    if "durability_ack" in payload:
        # A marker rename may be visible before its directory fsync returns.
        # Only the canonical writer, AFTER that barrier succeeds, may publish
        # this separate admission hint. It is not another financial ledger.
        # A missing/lost hint after a crash fails closed until the engine's
        # ordinary next commit; legacy receipts retain diagnostic semantics.
        expected = payload["durability_ack"]
        if (not isinstance(expected, dict)
                or expected.get("contract") != SERVICE_SYNC_DURABLE_ACK_CONTRACT
                or not isinstance(expected.get("commit_id"), str)
                or not expected["commit_id"]):
            return None
        try:
            ack = read_json_object(Path(state_dir) / SERVICE_SYNC_DURABLE_ACK_FILENAME)
            generation = _paper_file_generations(state_dir, (SERVICE_SYNC_FILENAME,))
        except (OSError, TypeError, ValueError):
            return None
        if (ack.get("schema_version") != 1 or ack.get("durability_ack") != expected
                or ack.get("recent_paper_events") != payload.get("recent_paper_events")
                or ack.get("marker_generation") != generation[SERVICE_SYNC_FILENAME]
                or any(ack.get(key) != payload.get(key) for key in
                       ("engine_run_id", "state_revision", "content_revision"))):
            return None
    return payload


def mode_from_service_sync(
    receipt: Mapping[str, Any] | None,
    market: str,
) -> dict[str, Any] | None:
    if not isinstance(receipt, Mapping):
        return None
    row = (receipt.get("modes") or {}).get(str(market))
    return dict(row) if isinstance(row, Mapping) else None


def parse_timestamp(value: object) -> datetime | None:
    text = str(value or "").strip().replace("Z", "+00:00")
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def age_seconds(value: object, *, now: datetime | None = None) -> float | None:
    parsed = parse_timestamp(value)
    if parsed is None:
        return None
    observed = now or datetime.now(timezone.utc)
    if observed.tzinfo is None:
        observed = observed.replace(tzinfo=timezone.utc)
    return max(0.0, (observed.astimezone(timezone.utc) - parsed).total_seconds())


__all__ = [
    "DISCORD_SERVICE_STATUS_FILENAME",
    "SERVICE_SYNC_FILENAME",
    "SERVICE_SYNC_DURABLE_ACK_FILENAME",
    "SERVICE_SYNC_DURABLE_ACK_CONTRACT",
    "SERVICE_SYNC_SCHEMA_VERSION",
    "age_seconds",
    "load_service_sync",
    "PaperReadChanged",
    "CapturedPaperUnsupported",
    "paper_commit_identity",
    "require_paper_commit_identity",
    "capture_committed_paper_inputs_once",
    "capture_committed_paper_inputs",
    "captured_paper_object",
    "captured_paper_read_guard",
    "record_captured_paper_dependency",
    "validate_captured_paper_read",
    "scoped_paper_journal_generations",
    "committed_paper_read_guard",
    "committed_paper_history_read_guard",
    "paper_journal_generations",
    "paper_projection_generations",
    "mode_from_service_sync",
    "parse_timestamp",
    "read_json_object",
    "read_service_ack_pair",
]
