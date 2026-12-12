"""Opt-in independent day-session quotes for the existing futures preview owner.

Read one dated instrument list before the auction. Subscribe to one aggregate
channel per selected physical contract; snapshots can recover its true open
after reconnect, but never inherit a more favorable receipt clock.
"""
from __future__ import annotations

from datetime import date, datetime, time, timezone
import json
import os
from pathlib import Path
import re
from threading import Thread
from time import monotonic, sleep

from stockagent.live.tw_day_trade_futures_preview import (
    FUGLE_SOURCE, FUTURES_OPEN, OBSERVATION_END, SUBSCRIPTION_LAST_START, TAIPEI,
    DailyAnchor, FirstPrint, FuturesOpeningCut, Subscription, _positive, fugle_cut_path,
)
from stockagent.live.tw_day_trade_daily_references import clock, generation_digest

_LIST_URL = "https://api.fugle.tw/marketdata/v1.0/futopt/intraday/tickers"
_STREAM_URL = "wss://api.fugle.tw/marketdata/v1.1/futopt/streaming"
_LIST_PARAMS = {"type": "FUTURE", "exchange": "TAIFEX", "session": "REGULAR"}
# Some foreign-underlying ETF futures have a later regular-session close.
# The provider's FUTURE (not FUTURE_AH) and trade clocks still gate every row.
_CLOSE = time(16, 15)
_PLAN_BUDGET = 300  # One documented 300-subscription lane; never multiply account limits.
_CHANNEL = "aggregates"
_COVERAGE_CHECKPOINT_SECONDS = 30


def fugle_requested_slots() -> int:
    # Presence of an old API key is not proof of 300 paid futures slots.
    try:
        configured = int(os.getenv("STOCKAGENT_TW_FUGLE_FUTURES_SLOTS", "0"))
    except ValueError:
        return 0
    return configured if os.getenv("FUGLE_API_KEY", "").strip() and 0 < configured <= _PLAN_BUDGET else 0


def bind_regular_contracts(payload, *, session: date, previous: date, products_by_symbol,
                           anchors: dict[tuple[str, str], DailyAnchor], capacity: int) -> tuple[Subscription, ...]:
    if (not isinstance(payload, dict) or any(payload.get(k) != v for k, v in _LIST_PARAMS.items())
            or payload.get("date") != session.isoformat() or not isinstance(payload.get("data"), list)):
        raise ValueError("Fugle instrument list is not this regular TAIFEX session")
    if not 0 < capacity <= _PLAN_BUDGET:
        raise ValueError("invalid authorized Fugle futures slot count")
    roots = {f"{family}F": symbol for symbol, families in products_by_symbol.items() for family in families}
    families, seen = {}, set()
    for row in payload["data"]:
        if not isinstance(row, dict) or row.get("type") != "FUTURE" or row.get("isSpread") is True:
            continue
        code = row.get("symbol")
        if not isinstance(code, str) or not re.fullmatch(r"[A-Z0-9]+[A-L][0-9]", code):
            continue
        root = code[:-2]
        if root not in roots:
            continue
        try:
            starts = date.fromisoformat(row["startDate"])
            expires = date.fromisoformat(row["settlementDate"])
            trading_ends = date.fromisoformat(row["endDate"])
            opening = clock(row["openDatetime"])
        except (AttributeError, KeyError, TypeError, ValueError):
            continue
        if (not starts <= session <= min(trading_ends, expires) or opening.date() != session
                or opening.time() != FUTURES_OPEN
                or code[-2:] != chr(64 + expires.month) + str(expires.year % 10)):
            continue
        if code in seen:
            raise ValueError("ambiguous duplicated Fugle physical contract")
        seen.add(code)
        month = expires.strftime("%Y%m")
        anchor = anchors.get((root, month))
        # The official prior close is the model denominator. Reference parity
        # only protects it from changes of contract basis; it is not a price.
        if (starts > previous or expires == session
                or (anchor is not None and _positive(row.get("referencePrice")) != anchor.settlement)):
            anchor = None
        item = Subscription(roots[root], root, month, code, anchor)
        families.setdefault(root, []).append((expires, item))
    # Bind one front non-expiring month per family, then use the same prior
    # volume ordering as Shioaji across standard/mini contract families.
    # Today's expiring contract is collection-only if it is the only choice.
    candidates = {}
    for rows in families.values():
        _, item = min(rows, key=lambda pair: (pair[0] == session, pair[0], pair[1].code))
        candidates.setdefault(item.symbol, []).append(item)
    chosen = [min(rows, key=lambda x: (-(x.anchor.volume if x.anchor else 0), x.month, x.code))
              for rows in candidates.values()]
    return tuple(sorted(chosen, key=lambda x: (-(x.anchor.volume if x.anchor else 0), x.symbol))[:capacity])


def _microseconds(value) -> datetime:
    if type(value) is not int or not 10**15 <= value < 10**16:
        raise ValueError("expected a Unix microsecond source clock")
    seconds, micros = divmod(value, 1_000_000)
    return datetime.fromtimestamp(seconds, timezone.utc).replace(microsecond=micros).astimezone(TAIPEI)


def regular_open_from_aggregate(row, *, binding: Subscription, session: date,
                                received_at: datetime) -> FirstPrint | None:
    """Use the documented actual-open fields; no trial, last price or book fallback."""
    if (received_at.utcoffset() is None or not isinstance(row, dict)
            or row.get("exchange") != "TAIFEX" or row.get("type") != "FUTURE"
            or row.get("symbol") != binding.code or row.get("date") != session.isoformat()
            or row.get("isTrial", False) is not False or row.get("afterHours", False) is not False):
        return None
    try:
        price = _positive(row["openPrice"])
        open_at = _microseconds(row["openTime"])
        trade = row["lastTrade"]
        last_at = _microseconds(trade["time"])
        size, cumulative = trade["size"], row["total"]["tradeVolume"]
        start, end = datetime.combine(session, FUTURES_OPEN, TAIPEI), datetime.combine(session, _CLOSE, TAIPEI)
        if (price is None or not start <= open_at <= last_at <= min(received_at, end)
                or type(cumulative) is not int or type(size) is not int or not 0 < size <= cumulative
                or _positive(trade["price"]) is None
                or (last_at == open_at and _positive(trade["price"]) != price)):
            return None
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError, OSError):
        return None
    # If this is a later aggregate snapshot, it gives the opening price/clock
    # but NOT the first trade's size. Never substitute its cumulative volume.
    return FirstPrint(binding, price, size if last_at == open_at and size == cumulative else None,
                      open_at, received_at, FUGLE_SOURCE)


class _StreamDenied(PermissionError):
    pass


class _FugleEvidence:
    def __init__(self, targets, expected, session, previous):
        self.targets = {x.code: x for x in targets}
        self.expected = tuple(sorted(expected))
        self.session, self.previous = session, previous
        self.cut_at = datetime.combine(session, OBSERVATION_END, TAIPEI)
        self.seen_ack = {}
        self.opens = {}
        self.price_conflicts = {}
        self.conflicting_witnesses = {}

    def accept(self, message, at, channel_ids):
        event, data = message.get("event"), message.get("data")
        if event == "subscribed":
            for row in data if isinstance(data, list) else [data]:
                if (isinstance(row, dict) and row.get("channel") == _CHANNEL
                        and isinstance(row.get("symbol"), str) and row["symbol"] in self.targets
                        and isinstance(row.get("id"), str) and row["id"]
                        and (row["id"] not in channel_ids or channel_ids[row["id"]].code == row["symbol"])):
                    channel_ids[row["id"]] = self.targets[row["symbol"]]
                    self.seen_ack.setdefault(row["symbol"], at)
        elif (event in ("data", "snapshot") and message.get("channel") == _CHANNEL
              and isinstance(message.get("id"), str)):
            binding = channel_ids.get(message.get("id"))
            if binding is None:
                return
            view = regular_open_from_aggregate(data, binding=binding, session=self.session, received_at=at)
            if view is not None:
                previous = self.opens.setdefault(binding.code, view)
                if (view.price, view.exchanged_at) != (previous.price, previous.exchanged_at):
                    self.price_conflicts.setdefault(binding.code, at)
                    self.conflicting_witnesses.setdefault(binding.code, view)

    def early_cut(self) -> FuturesOpeningCut:
        covered = tuple(sorted(self.targets[code].symbol for code, at in self.seen_ack.items() if at < self.cut_at))
        conflicts_in_cut = {code for code, at in self.price_conflicts.items() if at < self.cut_at}
        rows = tuple(sorted((p for code, p in self.opens.items() if p.received_at < self.cut_at
                             and code not in conflicts_in_cut), key=lambda p: p.subscription.symbol))
        conflicts = tuple(sorted(self.targets[c].symbol for c in self.price_conflicts
                                 if c in conflicts_in_cut))
        return FuturesOpeningCut(self.session, self.previous, self.cut_at, len(covered),
                                 rows, self.expected, covered, conflicts)

    def session_receipt(self, status: str, captured_at: datetime) -> dict:
        body = {"contract": "fugle_taifex_regular_open_capture_v1", "session": self.session.isoformat(),
                "observed_at": captured_at.isoformat(), "status": status,
                "expected_symbols": list(self.expected),
                "planned_contracts": {item.symbol: item.code for item in self.targets.values()},
                "acknowledged_symbols": sorted(self.targets[c].symbol for c in self.seen_ack),
                "preopen_ack_count": sum(at < datetime.combine(self.session, FUTURES_OPEN, TAIPEI)
                                         for at in self.seen_ack.values()),
                "conflicting_symbols": sorted(self.targets[c].symbol for c in self.price_conflicts),
                "conflicting_observations": [self.conflicting_witnesses[c].source_payload()
                                             for c in sorted(self.conflicting_witnesses)],
                "opening_observations": [self.opens[c].source_payload() for c in sorted(self.opens)],
                "missing_is_not_no_trade": True}
        return {**body, "receipt_sha256": generation_digest(body)}


def _authenticate(socket, key):
    socket.send(json.dumps({"event": "auth", "data": {"apikey": key}}))
    deadline = monotonic() + 4
    while (remaining := deadline - monotonic()) > 0:
        message = json.loads(socket.recv(timeout=remaining))
        if not isinstance(message, dict):
            continue
        if message.get("event") == "authenticated":
            return
        if message.get("event") == "error":
            if message.get("code") in (1000, 1002, 1003):
                raise _StreamDenied("Fugle futures stream did not authorize this channel")
            raise OSError("Fugle futures authentication temporarily unavailable")
    raise TimeoutError("Fugle futures authentication timed out")


def _publish_cut(path: Path, cut: FuturesOpeningCut) -> None:
    from downloader.artifact_io import atomic_write_json
    if not path.exists():
        atomic_write_json(path, {**cut.source_payload(), "input_generation": cut.generation},
                          compact=True, durable=True)


def _capture_fugle(open_path, *, session, previous, products_by_symbol, anchors, capacity, key):
    from downloader.artifact_io import atomic_write_json
    from requests import get
    from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException
    from websockets.sync.client import connect

    status = "transport_unavailable"
    deadline = datetime.combine(session, _CLOSE, TAIPEI)
    evidence = _FugleEvidence((), products_by_symbol, session, previous)
    cut_published = False
    coverage_path = open_path.with_suffix(".coverage.json")
    last_checkpoint = None
    next_checkpoint = 0.0
    try:
        with get(_LIST_URL, params=_LIST_PARAMS, headers={"X-API-KEY": key},
                 timeout=(2, 4), allow_redirects=False) as response:
            status = f"instrument_http_{response.status_code}"
            if response.status_code != 200:
                return
            targets = bind_regular_contracts(response.json(), session=session, previous=previous,
                products_by_symbol=products_by_symbol, anchors=anchors, capacity=capacity)
        status = "no_bound_contracts"
        evidence = _FugleEvidence(targets, products_by_symbol, session, previous)
        if not targets or datetime.now(TAIPEI).time() >= SUBSCRIPTION_LAST_START:
            return
        # Bounded reconnect on network faults, with a cooldown that spans the
        # opening rather than spending every retry before the first trade.
        for retry_delay in (1, 3, 10, 30, 60, 120, 240, 300, 300, 300, 300, 0):
            if datetime.now(TAIPEI) >= deadline:
                break
            try:
                with connect(_STREAM_URL, open_timeout=3, close_timeout=1, max_size=2**21) as socket:
                    _authenticate(socket, key)
                    socket.send(json.dumps({"event": "subscribe", "data": {
                        "channel": _CHANNEL, "symbols": list(evidence.targets), "afterHours": False}}))
                    channel_ids = {}
                    while (observed := datetime.now(TAIPEI)) < deadline:
                        if observed >= evidence.cut_at:
                            if not cut_published:
                                _publish_cut(open_path, evidence.early_cut())
                                cut_published = True
                            if len(evidence.opens) == len(evidence.targets) and not evidence.price_conflicts:
                                status = "all_planned_opens_observed"
                                return
                            if monotonic() >= next_checkpoint:
                                changed = (len(evidence.seen_ack), len(evidence.opens), len(evidence.price_conflicts))
                                if changed != last_checkpoint:
                                    atomic_write_json(coverage_path, evidence.session_receipt("monitoring", observed),
                                                      compact=True, durable=True)
                                    last_checkpoint = changed
                                next_checkpoint = monotonic() + _COVERAGE_CHECKPOINT_SECONDS
                        try:
                            raw = socket.recv(timeout=max(0.01, min(1.0, (deadline - observed).total_seconds())))
                        except TimeoutError:
                            continue
                        received_at = datetime.now(TAIPEI)
                        message = json.loads(raw)
                        if not isinstance(message, dict):
                            continue
                        if message.get("event") == "error":
                            status = f"stream_denied_{message.get('code')}" if type(message.get("code")) is int else "stream_denied"
                            # Already ACKed peers still provide useful prices.
                            # An entitlement or capacity rejection cannot be
                            # fixed by hammering the same request.
                            if not channel_ids:
                                if message.get("code") in (1000, 1001, 1002, 1003):
                                    return
                                raise OSError("Fugle futures subscription temporarily unavailable")
                            continue
                        evidence.accept(message, received_at, channel_ids)
                    status = "session_ended"
                    break
            except _StreamDenied:
                status = "stream_entitlement_unavailable"
                break
            except InvalidStatus as exc:
                status = f"stream_http_{exc.response.status_code}"
                if exc.response.status_code in {400, 401, 402, 403, 404, 429}:
                    break
            except ConnectionClosed as exc:
                status = "stream_interrupted"
                if exc.rcvd and exc.rcvd.code in (1008, 1013):
                    status = f"stream_closed_{exc.rcvd.code}"
                    break
            except (OSError, TimeoutError, WebSocketException, ValueError):
                status = "stream_interrupted"
            delay = min(retry_delay, (deadline - datetime.now(TAIPEI)).total_seconds())
            if delay > 0:
                # Emit the immutable early evidence even if reconnect backoff
                # straddles the cut; reconnect only updates the late evidence.
                until_cut = (evidence.cut_at - datetime.now(TAIPEI)).total_seconds()
                if not cut_published and evidence.seen_ack and until_cut < delay:
                    if until_cut > 0:
                        sleep(until_cut)
                    _publish_cut(open_path, evidence.early_cut())
                    cut_published = True
                    delay -= max(until_cut, 0)
                sleep(delay)
    except Exception as exc:
        status = f"capture_failed_{type(exc).__name__}"
    finally:
        observed = datetime.now(TAIPEI)
        if not cut_published and evidence.seen_ack and observed >= evidence.cut_at:
            _publish_cut(open_path, evidence.early_cut())
        # A separate readback for receipts received AFTER the one immutable
        # model cut. Never project that evidence backwards into the preview.
        atomic_write_json(coverage_path, evidence.session_receipt(status, observed), compact=True, durable=True)
        print(f"[futures-preopen] source=fugle session={session} status={status} "
              f"acks={len(evidence.seen_ack)} opens={len(evidence.opens)}", flush=True)


def start_fugle_futures_capture(state_dir: Path, session: date, previous: date, products_by_symbol,
                                anchors) -> Thread | None:
    slots = fugle_requested_slots()
    path = fugle_cut_path(state_dir, session)
    if not slots or path.exists() or path.with_suffix(".coverage.json").exists():
        return None
    worker = Thread(target=_capture_fugle, args=(path,), kwargs={
        "session": session, "previous": previous, "products_by_symbol": products_by_symbol,
        "anchors": anchors, "capacity": slots, "key": os.environ["FUGLE_API_KEY"].strip()},
        name="tw-fugle-futures-opening", daemon=True)
    worker.start()
    return worker
