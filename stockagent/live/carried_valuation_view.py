"""Read-only supplement for closed-session account valuations, never an execution source."""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta
from functools import lru_cache
import fcntl
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_bytes
from stockagent.live.tw_day_trade_service_sync import paper_journal_generations, scoped_paper_journal_generations

CONTRACT = "paper_carried_book_minute_valuation_without_execution_v1"
ECONOMIC = ("orders.jsonl", "fills.jsonl", "events.jsonl")
EMPTY_ACTIVITY_SHA256 = hashlib.sha256(b"[]").hexdigest()
_ECONOMIC_PROOF_ABI = "carried_economic_window_v1"
_MAX_ECONOMIC_PROOFS = 256
_MAX_PROOF_BYTES = 128 << 10
TAIPEI = ZoneInfo("Asia/Taipei")


def head_path(root):
    root = Path(root)
    return root.parent / (root.name + "_valuation_history") / "head.json"


def closed_for_display(day, observed):
    """A daily close is never a pre-open or still-in-session measurement."""
    try:
        close = datetime.combine(date.fromisoformat(day), time(13, 30), TAIPEI)
        return (close.date().isoformat() == day and isinstance(observed, datetime)
                and observed.tzinfo is not None and close <= observed)
    except (TypeError, ValueError):
        return False


@lru_cache(maxsize=16)
def _cash_closes(root, day, generation):
    from stockagent.live.tw_day_trade_dashboard import _rows_for_sessions

    path = root / "marks.jsonl"
    rows = _rows_for_sessions(path, [day], None, recorded_at_fallback=True).get(day, ())
    result = verified_cash_closes(rows, day)
    if _signature(path) != generation:
        raise OSError("cash marks changed during close lookup")
    return result


def verified_cash_closes(rows, day):
    """One exact cash observation per clock; duplicates are not a complete grid."""
    grouped = defaultdict(dict)
    bad = set()
    for r in rows:
        if r.get("session_date") != day or r.get("valuation_source") != "observed_paper_cash_waiting_execution_v1":
            continue
        market, minute = r.get("market"), r.get("minute")
        values = tuple(r.get(k) for k in ("total_equity_twd", "cumulative_realized_net_pnl_twd",
                                          "open_net_liquidation_pnl_twd", "initial_capital_twd", "open_position_count"))
        if not isinstance(market, str) or not isinstance(minute, str):
            continue
        if type(values[-1]) is not int or values[-1] != 0 or any(
            type(v) not in (int, float) or not math.isfinite(v) for v in values[:-1]
        ) or values[2] != 0 or minute in grouped[market]:
            bad.add(market)
        grouped[market][minute] = values
    first = datetime.combine(date.fromisoformat(day), time(9, 1), TAIPEI)
    grid = {(first + timedelta(minutes=i)).isoformat(timespec="minutes") for i in range(270)}
    last = (first + timedelta(minutes=269)).isoformat(timespec="minutes")
    return {m: values[last] for m, values in grouped.items() if m not in bad and values.keys() == grid}


def closed_mode_summaries(root, day, modes, *, observed):
    """Supplement prior books with the selected day's verified valuation, never a fill or ledger mutation."""
    root = Path(root)
    if not closed_for_display(day, observed):
        return {}
    old = {m["market"]:m for m in modes if isinstance(m, Mapping) and m.get("market")
           and isinstance(m.get("session_date"),str) and len(m["session_date"]) == 10 and m["session_date"] < day
           and type(m.get("open_position_count")) is int and m["open_position_count"] >= 0}
    if not old:
        return {}
    out = {k:{"session_date":day, "state":"unverified", "valuation_only":True} for k in old}
    held = {k for k,v in old.items() if v["open_position_count"]}
    cash = {}
    if old.keys() - held:
        try:
            cash = _cash_closes(root, day, _signature(root / "marks.jsonl"))
        except (OSError, ValueError):
            pass
    try:
        pins = accepted(root, start=day, end=day, markets=held).get(day,{}) if held else {}
    except (OSError, ValueError):
        pins = {}
    for market, mode in old.items():
        if market in pins:
            try:
                row = read_rows(root, day, market, pins[market])[-1]
            except (OSError, ValueError, KeyError, IndexError):
                continue
            if (row.get("open_position_count") != mode["open_position_count"]
                    or row.get("initial_capital_twd") != mode.get("initial_capital_twd")):
                continue
            values = tuple(row.get(k) for k in ("total_equity_twd","cumulative_realized_net_pnl_twd","open_net_liquidation_pnl_twd"))
            kind = "carried_inventory"
        elif market not in held and market in cash:
            eq,real,unreal,cap,_ = cash[market]
            if cap != mode.get("initial_capital_twd") or eq != mode.get("total_equity_twd"):
                continue
            values, kind = (eq,real,unreal), "observed_cash"
        else:
            continue
        if all(type(v) in (float,int) and math.isfinite(v) for v in values):
            out[market].update(state="verified", basis=kind, minute=day+"T13:30+08:00",
                total_equity_twd=values[0], cumulative_realized_net_pnl_twd=values[1],
                open_net_liquidation_pnl_twd=values[2])
    return out


def _bytes(obj):
    return json.dumps(obj, allow_nan=False, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def digest(obj):
    return hashlib.sha256(_bytes(obj)).hexdigest()


def source_token(root, captured=None):
    pins = (paper_journal_generations(root, names=ECONOMIC) if captured is None
            else scoped_paper_journal_generations(captured, ECONOMIC))
    return digest(pins)


def _signature(path):
    s = path.stat()
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _anchors(root, prior, market, item):
    if "financial_decision_id" not in item:
        return [(Path(root)/"position_history"/prior/(market+".json"), item["archive_sha256"])]
    decision, sha = item["financial_decision_id"], item.get("financial_decision_sha256")
    if not re.fullmatch("[0-9a-f]{32}",decision) or not re.fullmatch("[0-9a-f]{64}",str(sha)):
        raise ValueError("invalid native decision references")
    return [(Path(root)/"financial_commits"/(decision+".json"),item["archive_sha256"]),
            (Path(root)/"mode_snapshots"/(sha+".json"),sha)]


@lru_cache(maxsize=128)
def _warn(identity, error):
    logging.getLogger(__name__).warning("Carried valuation not admitted: %s (%s)", identity, error)


@lru_cache(maxsize=128)
def _archive_hash(path, signature):
    if path.is_symlink() or signature[2] > 32 << 20:
        raise ValueError("invalid prior archive")
    with path.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    if _signature(path) != signature:
        raise OSError("prior archive changed")
    return sha


@lru_cache(maxsize=64)
def _read(path, signature, limit):
    if signature[2] > limit or path.is_symlink() or not path.is_file():
        raise ValueError("invalid retained valuation object")
    raw = path.read_bytes()
    if _signature(path) != signature:
        raise OSError("valuation object changed during read")
    return raw


def head(root):
    path = head_path(root)
    try:
        value = json.loads(_read(path, _signature(path), 4 << 20))
    except FileNotFoundError:
        return {}
    if not isinstance(value, dict) or value.get("contract") != CONTRACT or not isinstance(value.get("sessions"), dict):
        raise ValueError("unknown carried valuation head")
    for d, group in value["sessions"].items():
        if date.fromisoformat(d).isoformat() != d or not isinstance(group, dict):
            raise ValueError("invalid closed session")
        for m, entry in group.items():
            if (not re.fullmatch(r"tw_day_trade_[a-z0-9_]+", m) or not isinstance(entry, dict)
                    or any(not re.fullmatch(r"[a-f0-9]{64}", str(entry.get(k) or "")) for k in
                           ("sha256", "archive_sha256", "source_token"))
                    or not isinstance(entry.get("activity"), dict) or set(entry["activity"]) != set(ECONOMIC)
                    or not isinstance(entry.get("previous_session"), str)
                    or date.fromisoformat(entry["previous_session"]) >= date.fromisoformat(d)):
                raise ValueError("invalid retained chart scope")
    return value["sessions"]


def revision_scope(root):
    """Account-source revisions cannot reuse a cached estimate after a correction."""
    path = head_path(root)
    try:
        sig = _signature(path)
    except FileNotFoundError:
        return ()
    try:
        sessions = head(root)
    except (ValueError, OSError) as exc:
        _warn(("head", sig), type(exc).__name__)
        return (("invalid_closed_valuation_view", sig),)
    archives = []
    for entries in sessions.values():
        for market, item in entries.items():
            prior = date.fromisoformat(item["previous_session"]).isoformat()
            if not re.fullmatch(r"tw_day_trade_[a-z0-9_]+", market):
                raise ValueError("invalid chart market")
            for archive,_ in _anchors(root,prior,market,item):
                try:
                    archives.append(_signature(archive))
                except FileNotFoundError:
                    archives.append(None)
            sha = item["sha256"]
            if re.fullmatch(r"[a-f0-9]{64}", sha):
                try:
                    archives.append(_signature(path.parent / (sha + ".json")))
                except FileNotFoundError:
                    archives.append(None)
    return (("closed_valuation_view", sig, source_token(root), tuple(archives)),)


def _validate_rows(rows, day, market):
    start = datetime.combine(date.fromisoformat(day), time(9, 1), TAIPEI)
    if not re.fullmatch(r"tw_day_trade_[a-z0-9_]+", market) or len(rows) != 270:
        raise ValueError("invalid retained valuation scope")
    for i, r in enumerate(rows):
        if (r.get("market") != market or r.get("session_date") != day
                or r.get("minute") != (start + timedelta(minutes=i)).isoformat(timespec="minutes")
                or not all(r.get(name) is True for name in ("simulation_only", "valuation_only", "historical_minute_replay"))
                or not all(r.get(name) is False for name in ("production_order_possible", "broker_fill", "exchange_fill",
                                                             "valuation_executable", "execution_evidence_complete"))
                or r.get("valuation_source") != CONTRACT
                or not math.isfinite(r["total_equity_twd"]) or not r["initial_capital_twd"] > 0
                or not math.isfinite(r["initial_capital_twd"])):
            raise ValueError("retained valuation is not an exact non-executable 270-point series")


def publish(root, proof, rows, activity):
    """Called only by the canonical producer after its source/holdings/NAV fences."""
    day, market = proof["session_date"], proof["market"]
    _validate_rows(rows, day, market)
    if (proof.get("status") != "retained_carry_candidate_validated_not_applied"
            or proof.get("contract") != CONTRACT or proof.get("orders") != 0 or proof.get("fills") != 0
            or proof.get("execution_evidence_complete") is not False or set(activity) != set(ECONOMIC)):
        raise ValueError("unaudited retained valuation")
    payload = _bytes(rows)
    sha = hashlib.sha256(payload).hexdigest()
    target = head_path(root)
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    entry = {"sha256": sha, "previous_session": proof["previous_session"], "archive_sha256": proof["archive_sha256"],
             "source_token": source_token(root, proof["source_generation"]), "activity": activity,
             "constructed_at": proof["constructed_at"], "private_proof_sha256": digest(proof)}
    entry.update({k: proof[k] for k in ("financial_decision_id","financial_decision_sha256") if k in proof})
    entry["activity_sessions"] = proof.get("activity_sessions") or [entry["previous_session"], day]
    if not all(_archive_hash(p,_signature(p))==h for p,h in _anchors(root,entry["previous_session"],market,entry)):
        raise ValueError("historical holding anchor changed at chart publication")
    with (target.parent / ".publish.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if source_token(root) != entry["source_token"]:
            raise OSError("economic journal changed before chart publication")
        sessions = head(root)
        semantic = digest([{k: v for k, v in row.items() if k not in ("valuation_reconstructed_at", "recorded_at")}
                           for row in rows])
        previous = sessions.get(day, {}).get(market)
        entry["semantic_sha256"] = semantic
        if previous and all(previous.get(k) == entry[k] for k in
                            ("semantic_sha256", "previous_session", "archive_sha256", "source_token", "activity")):
            read_rows(root, day, market, previous["sha256"])
            return previous["sha256"]
        asset = target.parent / (sha + ".json")
        if not asset.exists():
            atomic_write_bytes(asset, payload, durable=True, mode=0o600)
        if _read(asset, _signature(asset), 2 << 20) != payload:
            raise OSError("retained valuation failed immutable readback")
        sessions.setdefault(day, {})[market] = entry
        atomic_write_bytes(target, _bytes({"contract": CONTRACT, "sessions": sessions}), durable=True, mode=0o600)
    return sha


@lru_cache(maxsize=32)
def _dated_activity(root, dates, markets, token):
    from stockagent.live.tw_day_trade_dashboard import _rows_for_sessions

    result = {market: {} for market in markets}
    for name in ECONOMIC:
        by_day = _rows_for_sessions(root / name, dates, None,
                                   recorded_at_fallback=name == "events.jsonl")
        grouped = defaultdict(list)
        selected = frozenset(markets)
        for day in dates:
            for row in by_day.get(day, ()):
                market = row.get("market")
                if market in selected:
                    grouped[market].append(row)
        for market in markets:
            result[market][name] = digest(grouped[market]) if market in grouped else EMPTY_ACTIVITY_SHA256
    if source_token(root) != token:
        raise OSError("economic journal changed during dated readback")
    return result


def _proof_path(root):
    from stockagent.live.tw_day_trade_dashboard import _LEDGER_SESSION_INDEX_CACHE_ENV

    location = os.environ.get(_LEDGER_SESSION_INDEX_CACHE_ENV, "").strip()
    if not location or not Path(location).is_dir():
        return None
    return Path(location) / f"{_ECONOMIC_PROOF_ABI}-{digest(str(root.resolve()))}.json"


def _load_economic_proofs(path):
    try:
        payload = json.loads(_read(path, _signature(path), _MAX_PROOF_BYTES))
        entries = payload["proofs"]
        if (payload["contract"] == _ECONOMIC_PROOF_ABI and isinstance(entries, dict)
                and len(entries) <= _MAX_ECONOMIC_PROOFS):
            return {key: activity for key, activity in entries.items()
                    if re.fullmatch(r"[a-f0-9]{64}", key) and isinstance(activity, dict)
                    and set(activity) == set(ECONOMIC)
                    and all(re.fullmatch(r"[a-f0-9]{64}", str(sha)) for sha in activity.values())}
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return {}


def _window_sources(root):
    from stockagent.live.tw_day_trade_dashboard import _ledger_session_index

    # Pass the pre-observed generation into the canonical index handoff.
    # A preserved lineage already proves the exact retained prefix/ancestor.
    sources = {}
    for name in ECONOMIC:
        path = root / name
        try:
            signature = _signature(path)
        except FileNotFoundError:
            sources[name] = None
            continue
        index = _ledger_session_index(path, recorded_at_fallback=name == "events.jsonl",
                                     observed_signature=signature)
        if index is None or index.scanned_offset != index.observed_size:
            raise OSError("unavailable complete economic journal session index")
        sources[name] = index
    return sources


def _window_source_key(sources, dates):
    from stockagent.live.tw_day_trade_dashboard import (
        _COLUMNAR_LEDGER_MAX_BYTES, _COLUMNAR_LEDGER_MIN_BYTES,
    )
    try:
        from polars import __version__ as decoder
    except ImportError:
        decoder = "stdlib"

    items = []
    for name, index in sources.items():
        if index is None:
            items.append((name, None))
            continue
        dated_spans = [(day, index.spans.get(day, ())) for day in dates]
        # For unmanaged logs the native reader can switch from an entire file
        # to stitched input after an append. Keep this decoder input boundary
        # in the proof, in addition to the actual ordered byte ranges.
        byte_count = sum(end - start for _, spans in dated_spans for start, end in spans)
        whole_file = (index.journal_head is None and byte_count == index.observed_size)
        items.append((name, index.lineage, whole_file, dated_spans))
    return digest((_ECONOMIC_PROOF_ABI, decoder, _COLUMNAR_LEDGER_MIN_BYTES,
                   _COLUMNAR_LEDGER_MAX_BYTES, items))


def _resolve_window_activity(root, pending, token):
    path = _proof_path(root)
    saved = _load_economic_proofs(path) if path is not None else {}
    try:
        sources = _window_sources(root) if path is not None else None
    except (OSError, ValueError):
        # An unavailable optional index cannot admit a proof. The exact
        # window reader and final generation recheck still govern admission.
        sources = None
    new = {}
    results = {}
    for dates, entries in pending.items():
        requested = sorted({market for _, market, _, _ in entries})
        source_key = _window_source_key(sources, dates) if sources is not None else None
        keys = {market: digest((source_key, market)) for market in requested} if sources is not None else {}
        missing = tuple(market for market in requested if keys.get(market) not in saved)
        fresh = _dated_activity(root, dates, missing, token) if missing else {}
        results[dates] = {market: saved[keys[market]] if market not in fresh else fresh[market]
                          for market in requested}
        if sources is not None:
            new.update((keys[market], activity) for market, activity in fresh.items())
    if source_token(root) != token:
        raise OSError("economic journal changed during carried valuation acceptance")
    if path is not None and new:
        proofs = dict(list((saved | new).items())[-_MAX_ECONOMIC_PROOFS:])
        try:
            encoded = _bytes({"contract": _ECONOMIC_PROOF_ABI, "proofs": proofs})
            if len(encoded) <= _MAX_PROOF_BYTES:
                atomic_write_bytes(path, encoded, durable=False, mode=0o600)
        except OSError:
            pass  # Disposable proof cache; original checked result remains valid.
    return results


def accepted(root, *, start=None, end=None, markets=None):
    """A changed unrelated date is harmless. A revised source day withdraws the whole estimate."""
    result = {}
    root = Path(root)
    try:
        sessions = head(root)
    except (ValueError, OSError) as exc:
        _warn(str(head_path(root)), type(exc).__name__)
        return result
    selected = {d: entries for d, entries in sessions.items()
                if (start is None or d >= str(start)) and (end is None or d <= str(end))}
    if not selected:
        return result
    token = source_token(root)
    pending = defaultdict(list)
    for d, entries in selected.items():
        for market, item in entries.items():
            if markets is not None and market not in markets:
                continue
            prior, sha = item["previous_session"], item["sha256"]
            if (date.fromisoformat(prior) >= date.fromisoformat(d) or not re.fullmatch(r"[a-f0-9]{64}", sha)
                    or not re.fullmatch(r"tw_day_trade_[a-z0-9_]+", market)):
                raise ValueError("invalid retained valuation pointer")
            try:
                if not all(_archive_hash(p,_signature(p))==h for p,h in _anchors(root,prior,market,item)):
                    continue
                read_rows(root, d, market, sha)
            except (ValueError, OSError, KeyError, TypeError) as exc:
                _warn((d, market, sha), type(exc).__name__)
                continue
            if item["source_token"] != token:
                dates = tuple(item.get("activity_sessions") or (prior,d))
                if dates != tuple(sorted(set(dates))) or dates[0] != prior or dates[-1] != d:
                    raise ValueError("invalid retained activity window")
                pending[dates].append((d, market, sha, item["activity"]))
            else:
                result.setdefault(d, {})[market] = sha
    activity_by_window = _resolve_window_activity(root, pending, token) if pending else {}
    for dates, entries in pending.items():
        activities = activity_by_window[dates]
        for day, market, sha, expected in entries:
            if activities[market] == expected:
                result.setdefault(day, {})[market] = sha
    if not pending and source_token(root) != token:
        raise OSError("economic journal changed during carried valuation acceptance")
    return result


@lru_cache(maxsize=64)
def _rows(path, sha, signature, day, market):
    raw = _read(path, signature, 2 << 20)
    if hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError("retained chart failed SHA verification")
    values = json.loads(raw)
    _validate_rows(values, day, market)
    return values


def read_rows(root, day, market, sha):
    path = head_path(root).parent / (sha + ".json")
    return _rows(path, sha, _signature(path), day, market)
