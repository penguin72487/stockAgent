"""Bounded recent paper events at one acknowledged journal generation."""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import time
from typing import Any, Mapping

from stockagent.live.public_dashboards import sanitize_tw_events
from stockagent.live.paper_journal import managed, open_paper_journal_range, snapshot_of
from stockagent.live.tw_day_trade_service_sync import (
    PaperReadChanged, load_service_sync, paper_journal_generations,
    read_json_object, SERVICE_SYNC_FILENAME, SERVICE_SYNC_DURABLE_ACK_CONTRACT,
    SERVICE_SYNC_DURABLE_ACK_FILENAME, scoped_paper_journal_generations,
)

_FILES = {"orders.jsonl": "order", "fills.jsonl": "fill", "events.jsonl": "notice"}
_MAX_TAIL_BYTES = 1024 * 1024
_INITIAL_TAIL_BYTES = 64 * 1024
_MAX_ROWS_PER_FILE = 50
_CODE = re.compile(r"^[a-zA-Z0-9_]{1,96}$")
_ACK_FIELD = "recent_paper_events"
_CONTRACT = "paper_recent_event_commit_projection_v1"
_SLOTS = (".recent-paper-events-a.json", ".recent-paper-events-b.json")
_MAX_VIEW_BYTES = 1024 * 1024
_FIELDS = ("recorded_at", "fill_at", "exchange_match_at", "session_date", "market", "symbol", "side",
           "purpose", "order_type", "price", "quantity", "status", "fill_contract", "pricing_rule",
           "depth_assumption", "odd_lot_execution_policy", "simulation_only", "simulation_replay")


def _signature(info: os.stat_result) -> list[int]:
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def _capture(root: Path, *, allow_newer_commit: bool = False,
             prepared: tuple[dict[str, Any], Mapping[str, Any]] | None = None
             ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    receipt = load_service_sync(root) if prepared is None else prepared[0]
    if (not isinstance(receipt, dict) or (prepared is None and not isinstance(receipt.get("durability_ack"), dict))
            or receipt.get("simulation_only") is not True or receipt.get("production_order_possible") is not False
            or not isinstance(receipt.get("engine_run_id"), str) or not receipt["engine_run_id"]
            or type(receipt.get("state_revision")) is not int or receipt["state_revision"] <= 0
            or type(receipt.get("content_revision")) is not int or receipt["content_revision"] < 0):
        raise PaperReadChanged("journal commit is not durably acknowledged")
    generations = receipt.get("journal_generations")
    markets = receipt.get("enabled_markets")
    if (not isinstance(generations, dict) or not isinstance(markets, list)
            or any(not isinstance(market, str) or not market for market in markets)):
        raise PaperReadChanged("committed journal scope unavailable")
    # Bind both legacy files and immutable heads to the same durable commit.
    # Metadata is a consistency fence, not a replacement for the canonical
    # reader's verified immutable chunks.
    names = tuple(_FILES)
    scoped = allow_newer_commit or prepared is not None
    expected_journals = scoped_paper_journal_generations(generations, names) if scoped else generations
    def observed_journals():
        return (paper_journal_generations(root, names=names) if scoped
                else paper_journal_generations(root))
    if observed_journals() != expected_journals:
        raise PaperReadChanged("journals are ahead of their acknowledged generation")
    opened = []
    copied = []
    initial_window = min(_INITIAL_TAIL_BYTES, _MAX_TAIL_BYTES)
    try:
        for name, kind in _FILES.items():
            if name not in generations:
                raise PaperReadChanged("journal generation missing from receipt")
            expected = generations.get(name)
            if expected is None:
                continue
            path = root / name
            stream = (open_paper_journal_range(path, minimum_offset=max(0, expected[2]-initial_window)) if managed(path) else
                      os.fdopen(os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)), "rb"))
            info = os.fstat(stream.fileno())
            sig = _signature(info)
            opened.append((name, kind, stream, sig))
            if not stat.S_ISREG(info.st_mode) or sig != expected:
                raise PaperReadChanged("journal is ahead of acknowledged commit")
        for name, kind, stream, sig in opened:
            window = initial_window
            original = snapshot_of(stream)
            start, data = sig[2], b""
            while True:
                earlier = max(0, sig[2] - window)
                if original is not None and earlier < original.covered_start:
                    # Widen only if the already verified suffix lacked 50 complete rows.
                    # A new FD may not silently substitute a different acknowledged head.
                    with open_paper_journal_range(root / name, minimum_offset=earlier) as wider:
                        other = snapshot_of(wider)
                        if (other is None or original.head != other.head
                                or _signature(os.fstat(wider.fileno())) != sig):
                            raise PaperReadChanged("recent-event head changed while widening")
                        prefix = wider.read(start - earlier)
                else:
                    stream.seek(earlier)
                    prefix = stream.read(start - earlier)
                if (len(prefix) != start - earlier
                        or _signature(os.fstat(stream.fileno())) != sig):
                    raise PaperReadChanged("journal changed during recent-event capture")
                # Prepend only unseen bytes: even wide rows never cause more
                # than the original 1 MiB of journal I/O per file.
                data, start = prefix + data, earlier
                if data and not data.endswith(b"\n"):
                    raise PaperReadChanged("journal changed during recent-event capture")
                lines = data.splitlines()
                if start:
                    lines = lines[1:]  # discard a possibly partial first line
                if not start or len(lines) >= _MAX_ROWS_PER_FILE or window == _MAX_TAIL_BYTES:
                    break
                window = min(_MAX_TAIL_BYTES, window * 2)
            # Preserve the exact validated bytes before JSON parsing/sorting.
            # A later append is not a reason to discard this acknowledged view.
            copied.append((name, kind, os.dup(stream.fileno()) if allow_newer_commit else None,
                           sig, start, data, lines))
        if observed_journals() != expected_journals:
            raise PaperReadChanged("journals changed during recent-event byte capture")
        for _, _, stream, _ in opened:
            stream.close()  # immutable readers still validate the capture epoch
        rows = []
        from stockagent.live.paper_mode_commit import recognized_rows, recognized_event
        recognition = recognized_rows(root, state=prepared[1] if prepared is not None else None)
        for name, kind, _, _, _, _, lines in copied:
            for line in lines[-_MAX_ROWS_PER_FILE:]:
                value = json.loads(line)
                if not isinstance(value, dict) or value.get("simulation_only") is False:
                    raise PaperReadChanged("invalid paper event")
                if value.get("market") not in markets:
                    continue
                if not recognized_event(recognition.get(name, {}), value):
                    continue
                row = {key: value[key] for key in _FIELDS if key in value}
                row["event_kind"] = kind
                if kind == "fill":
                    row.update(order_type="FILL", status="filled")
                elif kind == "notice":
                    code = value.get("event")
                    row["purpose"] = code if isinstance(code, str) and _CODE.fullmatch(code) else "notice"
                    row["status"] = "notice"
                row["replay"] = value.get("simulation_replay") is True or value.get("counterfactual_open_replay") is True
                rows.append(row)
        def event_time(row):
            try:
                value = datetime.fromisoformat(str(row.get("recorded_at") or row.get("fill_at") or "").replace("Z", "+00:00"))
                return value.timestamp() if value.tzinfo is not None else float("-inf")
            except (TypeError, ValueError, OverflowError):
                return float("-inf")
        rows.sort(key=event_time, reverse=True)
        if prepared is not None:
            # The single engine writer has not committed these values yet.
            # Only its later directory barrier and ACK can expose the frame.
            if observed_journals() != expected_journals:
                raise PaperReadChanged("paper journals changed before projection publication")
            return receipt, rows
        after = ((read_json_object(root / SERVICE_SYNC_FILENAME) or {}) if allow_newer_commit
                 else (load_service_sync(root) or {}))
        identity = ("engine_run_id", "state_revision", "content_revision", "durability_ack")
        changed_commit = (after.get("engine_run_id") != receipt.get("engine_run_id") if allow_newer_commit
                          else any(after.get(key) != receipt.get(key) for key in identity))
        after_journals = after.get("journal_generations")
        if allow_newer_commit:
            after_journals = scoped_paper_journal_generations(after_journals, names)
        if allow_newer_commit:
            for name, _, descriptor, signature, start, data, _ in copied:
                actual = (root / name).stat()
                if ((actual.st_dev,actual.st_ino) != tuple(signature[:2])
                        or actual.st_size < signature[2]
                        or os.pread(descriptor,len(data),start) != data):
                    raise PaperReadChanged("copied recent-event read-set was replaced or rewritten")
        if (changed_commit or (not allow_newer_commit
                and (after_journals != expected_journals or observed_journals() != expected_journals))):
            raise PaperReadChanged("paper commit changed during recent-event capture")
        return receipt, rows
    finally:
        for _, _, descriptor, _, _, _, _ in copied:
            if descriptor is not None:
                os.close(descriptor)
        for _, _, stream, _ in opened:
            stream.close()


def _encode(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def paper_event_scope(run: str, markets, sessions) -> str:
    return hashlib.sha256(_encode({"run": run, "markets": list(markets), "sessions": list(sessions)})).hexdigest()


class CommittedRecentEventsProjection:
    """Prepare one inactive bounded slot; the existing ACK is its only pointer."""

    def __init__(self) -> None:
        self._identity = self._head = None
        self._slot_generation = None

    def prepare(self, root: Path, receipt: dict[str, Any], state: Mapping[str, Any], write) -> dict:
        from stockagent.live.paper_mode_commit import RECOGNIZED

        markets = receipt["enabled_markets"]
        sessions = [receipt["modes"][market]["session_date"] for market in markets]
        scope = paper_event_scope(receipt["engine_run_id"], markets, sessions)
        recognized = sorted(row["operation_id"] for mode in (state.get("modes") or {}).values()
                            for row in mode.get("retained_terminal_reconciliations", ()))
        recognition_generation = _signature((root / RECOGNIZED).stat()) if recognized else None
        identity = (scope, scoped_paper_journal_generations(receipt["journal_generations"], tuple(_FILES)),
                    recognized, recognition_generation)
        if identity == self._identity:
            try:
                if _signature((root / self._head["file"]).lstat()) == self._slot_generation:
                    return self._head
            except FileNotFoundError:
                pass  # A derived member can be rebuilt from the same journals.
        try:
            previous = read_json_object(root / SERVICE_SYNC_DURABLE_ACK_FILENAME).get(_ACK_FIELD)
        except FileNotFoundError:
            previous = None
        slot = _SLOTS[1] if isinstance(previous, dict) and previous.get("file") == _SLOTS[0] else _SLOTS[0]
        _, rows = _capture(root, prepared=(receipt, state))
        if recognized and _signature((root / RECOGNIZED).stat()) != recognition_generation:
            raise PaperReadChanged("recent-event recognition changed during capture")
        view = {"contract": _CONTRACT, "scope_sha256": scope, "state_revision": receipt["state_revision"],
                "published_at": receipt["published_at"], "rows": rows}
        data = _encode(view)
        if len(data) > _MAX_VIEW_BYTES:
            raise ValueError("recent-event view exceeds bounded size")
        write(root / slot, data)
        head = {"contract": _CONTRACT, "scope_sha256": scope, "file": slot,
                "state_revision": view["state_revision"], "size": len(data),
                "sha256": hashlib.sha256(data).hexdigest()}
        self._slot_generation = _signature((root / slot).lstat())
        self._identity, self._head = identity, head
        return head


def committed_recent_events_head(root: Path, *, scope_sha256: str) -> dict | None:
    try:
        ack = read_json_object(root / SERVICE_SYNC_DURABLE_ACK_FILENAME)
    except FileNotFoundError:
        return None
    head = ack.get(_ACK_FIELD)
    if head is None:  # Compatible with an old native writer during rollout.
        return None
    witness = ack.get("durability_ack")
    if (ack.get("schema_version") != 1 or not isinstance(witness, dict)
            or witness.get("contract") != SERVICE_SYNC_DURABLE_ACK_CONTRACT
            or not isinstance(witness.get("commit_id"), str) or not witness["commit_id"]
            or not isinstance(head, dict) or head.get("contract") != _CONTRACT
            or head.get("scope_sha256") != scope_sha256 or head.get("file") not in _SLOTS
            or type(head.get("size")) is not int or not 0 < head["size"] <= _MAX_VIEW_BYTES
            or not isinstance(head.get("sha256"), str) or not re.fullmatch(r"[a-f0-9]{64}", head["sha256"])
            or type(ack.get("state_revision")) is not int or type(head.get("state_revision")) is not int
            or not 0 < head["state_revision"] <= ack["state_revision"]):
        raise PaperReadChanged("recent-event projection ACK is invalid or out of scope")
    return head


def build_committed_recent_events(root: Path, head: dict, *, quote_source=None, private_prices=False) -> dict:
    with os.fdopen(os.open(root / head["file"], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size != head["size"]:
            raise PaperReadChanged("recent-event projection member changed")
        data = handle.read(head["size"] + 1)
    if len(data) != head["size"] or hashlib.sha256(data).hexdigest() != head["sha256"]:
        raise PaperReadChanged("recent-event projection content differs from ACK")
    view = json.loads(data)
    if (not isinstance(view, dict) or any(view.get(key) != head[key]
            for key in ("contract", "scope_sha256", "state_revision"))
            or not isinstance(view.get("rows"), list) or len(view["rows"]) > _MAX_ROWS_PER_FILE * len(_FILES)):
        raise PaperReadChanged("recent-event projection identity differs from ACK")
    return _project(view, view["rows"], quote_source=quote_source, private_prices=private_prices,
                    captured_commit_as_of=True)


def build_live_paper_events(*, state_dir: Path, quote_source=None, private_prices: bool = False,
                            captured_commit_as_of: bool = False, retry_limit: int = 16) -> dict[str, Any]:
    if type(retry_limit) is not int or not 1 <= retry_limit <= 16:
        raise ValueError("recent event retry limit must be between 1 and 16")
    for attempt in range(retry_limit):
        try:
            receipt, rows = (_capture(Path(state_dir), allow_newer_commit=True) if captured_commit_as_of
                             else _capture(Path(state_dir)))
            break
        except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
            if attempt + 1 == retry_limit:
                raise PaperReadChanged("committed recent events unavailable") from exc
            # Directory fsync / the durable-ACK publication can exceed the
            # old 16 x 20 ms total window on this host. Keep the same bounded
            # attempt count, but wait adaptively for that real commit barrier;
            # never admit unacknowledged rows or retry the CPU-heavy build in
            # a tight loop. The successful first attempt has no added delay.
            time.sleep(min(0.2, 0.02 * 1.6**attempt))
    return _project(receipt, rows, quote_source=quote_source, private_prices=private_prices,
                    captured_commit_as_of=captured_commit_as_of)


def _project(receipt, rows, *, quote_source, private_prices, captured_commit_as_of):
    envelope = {"schema_version": 1, "simulation_only": True, "production_order_possible": False}
    safe = sanitize_tw_events({**envelope, "rows": rows}, quote_source=quote_source, private_prices=private_prices)
    # Replay is a derived non-price label, intentionally restored after the
    # canonical event allowlist so a replay is never described as a live fill.
    for safe_row, source_row in zip(safe["rows"], rows, strict=True):
        safe_row["replay"] = source_row["replay"]
    return {**envelope, "scope": "recent_committed_events_only", "as_of": receipt.get("published_at"),
            **({"as_of_committed_version": True} if captured_commit_as_of else {}),
            "state_revision": receipt["state_revision"], "limit_per_journal": _MAX_ROWS_PER_FILE,
            "rows": safe["rows"]}
