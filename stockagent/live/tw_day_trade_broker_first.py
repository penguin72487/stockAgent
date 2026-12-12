"""Per-intent simulation routing and disclosure, not a second trade ledger.

StockDeal receipts from the existing account journal own broker inventory.
Local and official-price paper results are estimates for the residual quantity
only. They never submit a replacement order or mutate that journal.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from stockagent.live.tw_stock_simulation_execution import (
    BROKER_FILL,
    BrokerInventoryUnverified,
    BrokerRouteWaiting,
    ExecutionEvidenceError,
    ShioajiStockSimulationSession,
    StockSimulationIntent,
    StockSimulationJournal,
    _dated_timestamp,
    _source_price,
)

CONTRACT = "shioaji_stock_simulation_first_paper_residual_v1"
LEDGER_FIELD = "broker_first_execution_book"
LEDGER_CONTRACT = "shioaji_simulation_execution_book_v1"
OFFICIAL_ESTIMATE = "official_session_open_close_counterfactual_v1"
LOCAL_ESTIMATE = "canonical_local_paper_residual_v1"
_ENTRY = frozenset({"entry", "rebalance_entry"})
_CLOSING = {
    "passive_exit": (time(13, 20), time(13, 24)),
    "force_exit": (time(13, 24), time(13, 25)),
    "closing_auction": (time(13, 25), time(13, 30)),
}
_REQUIRED_ORDER = {
    "entry": ("MKT", "IOC"), "rebalance_entry": ("MKT", "IOC"), "rebalance_exit": ("MKT", "IOC"),
    "passive_exit": ("LMT", "ROD"), "force_exit": ("MKT", "IOC"), "closing_auction": ("LMT", "ROD"),
}
_EARLY = _ENTRY | {"rebalance_exit", "take_profit", "stop_loss"}
_CONTINUOUS = frozenset({"submitting", "submitted", "partially_filled", "unknown"})
_FAULTS = frozenset({"simulation_unavailable", "broker_inventory_unverified",
                    "send_window_missed", "submission_uncertain", "decision_superseded_before_send"})
_OUTCOMES = _FAULTS | {
    "broker_fully_confirmed", "broker_rejected", "broker_cancelled_unfilled_remainder",
    "broker_outcome_unknown", "partial_broker_report_by_deadline",
    "broker_no_deal_report_by_deadline", "broker_not_sent_by_deadline", "broker_pre_send_failure",
    "broker_partial_owned_inventory", "waiting_for_broker",
}


@dataclass(frozen=True)
class BrokerFirstDecision:
    intent: StockSimulationIntent
    phase: str
    send_by: datetime
    report_by: datetime

    def validate(self) -> None:
        payload = self.intent.payload()
        proposed, send_by, by = map(_dated_timestamp,
            (self.intent.signal_at, self.send_by, self.report_by))
        if self.phase not in _EARLY and self.phase not in _CLOSING:
            raise ValueError("unknown day-trade decision phase")
        if (not proposed < send_by <= by or send_by.date() != proposed.date()
                or by.date() != proposed.date()):
            raise ValueError("decision and cutoff clocks must be increasing and same-session")
        minimum, maximum = _CLOSING.get(
            self.phase, (time(9), time(13, 25) if self.phase in {"take_profit", "stop_loss"} else time(13, 20)))
        if not minimum <= proposed.time() < send_by.time() <= maximum:
            raise ValueError("decision is outside its stock execution window")
        required = _REQUIRED_ORDER.get(self.phase)
        if required is not None and (payload["price_type"], payload["order_type"]) != required:
            raise ValueError(f"stock {self.phase} requires {'/'.join(required)}")
        if self.phase not in _ENTRY and self.intent.daytrade_short:
            raise ValueError("a close/reduction cannot start a sell-first position")

    def ledger_payload(self) -> dict:
        self.validate()
        return {"intent": self.intent.payload(), "phase": self.phase,
                "send_by": _dated_timestamp(self.send_by).isoformat(),
                "report_by": _dated_timestamp(self.report_by).isoformat()}

    @classmethod
    def from_ledger_payload(cls, value: Mapping) -> BrokerFirstDecision:
        raw = dict(value["intent"])
        day = raw.pop("session_date")
        raw["signal_at"] = datetime.fromisoformat(raw["signal_at"])
        if _dated_timestamp(raw["signal_at"]).date().isoformat() != day:
            raise ExecutionEvidenceError("stored decision has a mismatched session")
        decision = cls(StockSimulationIntent(**raw), value["phase"],
                       datetime.fromisoformat(value["send_by"]), datetime.fromisoformat(value["report_by"]))
        if decision.ledger_payload() != value:
            raise ExecutionEvidenceError("stored broker-first decision is not canonical")
        return decision


@dataclass(frozen=True)
class LocalPaperResult:
    intent_key: str
    shares: int
    price: str
    modeled_at: datetime
    source: str
    terminal_receipt: dict | None = None

    def ledger_payload(self, decision: BrokerFirstDecision, *, observed_at: datetime) -> dict:
        intent = decision.intent
        modeled = _dated_timestamp(self.modeled_at)
        issued = _dated_timestamp(intent.signal_at)
        if (self.intent_key != intent.key or type(self.shares) is not int or not 0 < self.shares <= intent.shares
                or not issued <= modeled <= observed_at or issued.date() != modeled.date()
                or not isinstance(self.source, str) or not self.source):
            raise ExecutionEvidenceError("paper candidate does not belong to the admitted decision")
        result = {"intent_key": self.intent_key, "shares": self.shares,
                  "price": _source_price(self.price, issued.date(), intent.security_type),
                  "modeled_at": modeled.isoformat(), "source": self.source}
        if self.terminal_receipt is not None:
            receipt = self.terminal_receipt
            proof = receipt.get("source_evidence") or {}
            effective = _dated_timestamp(datetime.fromisoformat(receipt["effective_at"]))
            if (decision.phase in _ENTRY or effective.date() != issued.date()
                    or effective.time() < time(13, 30) or not effective <= modeled
                    or receipt.get("broker_fill") is not False
                    or proof.get("session_date") != issued.date().isoformat() or proof.get("source") != self.source
                    or _source_price(proof.get("price"), issued.date(), intent.security_type) != result["price"]):
                raise ExecutionEvidenceError("terminal paper settlement differs from retained close evidence")
            result["terminal_receipt"] = json.loads(json.dumps(receipt, allow_nan=False))
        return result

    @classmethod
    def from_ledger_payload(cls, value: Mapping, decision: BrokerFirstDecision, *, observed_at: datetime) -> LocalPaperResult:
        result = cls(**(dict(value) | {"modeled_at": datetime.fromisoformat(value["modeled_at"])}))
        if result.ledger_payload(decision, observed_at=observed_at) != value:
            raise ExecutionEvidenceError("stored paper candidate changed")
        return result


@dataclass(frozen=True)
class OfficialOpenClose:
    session_date: date
    symbol: str
    opening: str | None
    closing: str | None
    venue: str
    source_sha256: str


def _positive_decimal(value):
    try:
        amount = Decimal(str(value).replace(",", "").strip())
        return format(amount, "f") if amount.is_finite() and amount > 0 else None
    except ArithmeticError:
        return None


def load_official_open_close(raw_root: Path, *, day: date, symbols: set[str]) -> dict[str, OfficialOpenClose]:
    """Reuse dated TWSE/TPEx source parser and immutable raw receipts.

    A zero-volume/reference-only row is not an observed opening/closing price.
    TWSE and TPEx failures remain independent; cross-venue duplicates conflict.
    """
    from scripts.settle_tw_day_trade_official_close import official_closes

    result, seen = {}, set()
    for exchange in ("twse", "tpex"):
        try:
            prices, _ = official_closes(raw_root, day, exchanges=(exchange,), pin_sources=True)
        except (OSError, ValueError):
            continue
        for symbol in symbols & prices.keys():
            if symbol in seen:
                result.pop(symbol, None)
                continue
            seen.add(symbol)
            price = prices[symbol]
            raw = price["official_row"]
            volume = _positive_decimal(raw.get("成交股數", raw.get("成交量")))
            if volume is None or Decimal(volume) != Decimal(volume).to_integral_value():
                continue
            opening = _positive_decimal(raw.get("開盤價", raw.get("開盤")))
            closing = _positive_decimal(raw.get("收盤價", raw.get("收盤")))
            if opening or closing:
                result[symbol] = OfficialOpenClose(day, symbol, opening, closing, exchange,
                                                    price["source_sha256"])
    return result


def project_broker_first_outcome(
    journal: StockSimulationJournal,
    decision: BrokerFirstDecision,
    *,
    observed_at: datetime,
    routing_fault: str | None = None,
    local: LocalPaperResult | None = None,
    official: OfficialOpenClose | None = None,
) -> dict:
    """Select a broker-first view without changing either book.

    An unknown in-flight order stays unresolved even with a local estimate.
    A late genuine deal can shrink the estimate in this view; it is never
    discarded or counted again as paper execution. No account or trade IDs
    are returned, and no order is sent here.
    """
    decision.validate()
    now = _dated_timestamp(observed_at)
    intent = decision.intent
    day = _dated_timestamp(intent.signal_at).date()
    if now < _dated_timestamp(intent.signal_at) or (routing_fault is not None and routing_fault not in _FAULTS):
        raise ValueError("invalid execution observation or routing fault")
    evidence = journal.outcome_evidence(intent)
    route = evidence.get("route")
    if route is not None and (route.get("phase") != decision.phase
            or route.get("send_by") != _dated_timestamp(decision.send_by).isoformat()
            or route.get("report_by") != _dated_timestamp(decision.report_by).isoformat()):
        raise ExecutionEvidenceError("broker-first outcome differs from the durable route")
    state = evidence["state"]
    native_shares = evidence["native_order_shares"]
    count = late = unclocked = 0
    total = Decimal(0)
    for fill in evidence["fills"]:
        shares = fill["shares"]
        if (fill.get("fill_contract") != BROKER_FILL or fill.get("broker_confirmed") is not True
                or fill.get("simulation_only") is not True or type(shares) is not int or shares <= 0):
            raise ExecutionEvidenceError("untrusted broker simulation receipt")
        count += shares
        total += shares * Decimal(fill["price"])
        received = fill["first_received_at"]
        if received is None:
            unclocked += shares
        else:
            received_at = _dated_timestamp(datetime.fromisoformat(received))
            if received_at > now:
                raise ExecutionEvidenceError("view cannot consume a future report")
            if received_at > _dated_timestamp(decision.report_by):
                late += shares
    residual = intent.shares - count
    if residual == 0:
        status = "broker_fully_confirmed"
    elif state == "send_failed":
        status = "broker_pre_send_failure"
    elif state in {"rejected", "cancelled"}:
        status = "broker_rejected" if state == "rejected" else "broker_cancelled_unfilled_remainder"
    elif state == "unknown" or routing_fault == "submission_uncertain":
        status = "broker_outcome_unknown"
    elif state == "filled" and count < intent.shares:
        status = "broker_partial_owned_inventory"
    elif routing_fault is not None:
        status = routing_fault
    elif now >= _dated_timestamp(decision.report_by):
        status = ("partial_broker_report_by_deadline" if count else
                  "broker_no_deal_report_by_deadline" if state != "not_sent" else
                  "broker_not_sent_by_deadline")
    else:
        status = "waiting_for_broker"
    pending = (native_shares - count - evidence["cancelled_shares"]
               if state in _CONTINUOUS or routing_fault == "submission_uncertain" else 0)
    fallback = None
    if residual and status != "waiting_for_broker":
        if local is not None:
            modeled = _dated_timestamp(local.modeled_at)
            if (local.intent_key != intent.key or type(local.shares) is not int or local.shares <= 0
                    or not _dated_timestamp(intent.signal_at) <= modeled <= now or modeled.date() != day
                    or not isinstance(local.source, str) or not local.source):
                raise ExecutionEvidenceError("local paper result does not belong to this intent")
            fallback = dict(contract=LOCAL_ESTIMATE, shares=min(local.shares, residual),
                price=_source_price(local.price, day, intent.security_type),
                modeled_at=modeled.isoformat(), broker_confirmed=False)
        elif (official is not None and (decision.phase == "entry" or decision.phase in _CLOSING)
              and (now.date() > day or now.time() >= time(13, 34))):
            if (official.symbol != intent.symbol or official.session_date != day
                    or official.venue not in {"twse", "tpex"} or len(official.source_sha256) != 64
                    or not all(c in "0123456789abcdef" for c in official.source_sha256)):
                raise ExecutionEvidenceError("official paper reference identity differs")
            leg = "opening" if decision.phase == "entry" else "closing"
            price = getattr(official, leg)
            if price is not None:
                fallback = dict(contract=OFFICIAL_ESTIMATE, shares=residual,
                    price=_source_price(price, day, intent.security_type),
                    reference=leg, reference_session=day.isoformat(), official_venue=official.venue,
                    source_sha256=official.source_sha256,
                    modeled_at=None, assumed_quantity=True, broker_confirmed=False)
    total_paper = fallback["shares"] if fallback else 0
    effective_notional = total + (total_paper * Decimal(fallback["price"]) if fallback else Decimal(0))
    return {"contract": CONTRACT, "market": intent.market, "symbol": intent.symbol, "phase": decision.phase,
        "session_date": day.isoformat(), "status": status, "simulation_only": True,
        "production_order_possible": False, "requested_shares": intent.shares,
        "broker_confirmed_shares": count, "broker_average_price": str(total / count) if count else None,
        "broker_receipt_ids": [fill["receipt_id"] for fill in evidence["fills"]],
        "broker_receipt_terms": [{key: fill[key] for key in ("receipt_id", "shares", "price", "fill_at", "first_received_at")}
                                 for fill in evidence["fills"]],
        "broker_notional_twd": str(total), "effective_notional_twd": str(effective_notional),
        "late_broker_shares": late, "unknown_receipt_clock_shares": unclocked,
        "unresolved_broker_order_shares": pending, "paper_fallback": fallback,
        "unpriced_shares": residual - total_paper, "observed_at": now.isoformat()}


def advance_broker_first_execution(
    journal: StockSimulationJournal,
    decision: BrokerFirstDecision,
    *,
    session: ShioajiStockSimulationSession | None,
    local: LocalPaperResult | None = None,
    official: OfficialOpenClose | None = None,
) -> dict:
    """One scheduler step: advance the existing order, or try an unused key.

    Calling again only consumes new reports or republishes the residual view.
    A lost or delayed broker result never authorizes a second wire operation.
    """
    from stockagent.live.tw_stock_simulation_execution import _now

    decision.validate()
    if session is not None and (not isinstance(session, ShioajiStockSimulationSession) or session.journal is not journal):
        raise ExecutionEvidenceError("broker-first service session and evidence owner differ")
    if _now() < _dated_timestamp(decision.intent.signal_at):
        raise ValueError("cannot route a future strategy decision")
    if session is not None:
        session.drain()
    evidence = journal.outcome_evidence(decision.intent)
    fault = None
    now = _now()
    if evidence["state"] == "not_sent":
        if now >= _dated_timestamp(decision.send_by):
            fault = "send_window_missed"
        elif session is None or evidence["route"] is not None:
            fault = "simulation_unavailable"
        else:
            try:
                # This method has its own native clock, preopen admission,
                # durable key/ownership reservation and last-before-send gate.
                session.submit_broker_first(decision)
            except BrokerInventoryUnverified:
                fault = "broker_inventory_unverified"
            except BrokerRouteWaiting:
                # A cancel request or other pending operation is not a reason
                # to give up before this decision's original send window.
                pass
            except ExecutionEvidenceError:
                evidence = journal.outcome_evidence(decision.intent)
                fault = ("submission_uncertain" if evidence["state"] in {"unknown", "submitting"}
                         else "simulation_unavailable")
    return project_broker_first_outcome(journal, decision, observed_at=_now(), routing_fault=fault,
                                       local=local, official=official)


_PUBLIC_SHARE_FIELDS = ("requested_shares", "broker_confirmed_shares", "late_broker_shares",
                        "unknown_receipt_clock_shares", "unresolved_broker_order_shares", "unpriced_shares")


def sanitize_broker_first_projection(projection) -> dict | None:
    """Validate the public wire DTO and keep only recognized count fields."""
    if not isinstance(projection, Mapping) or projection.get("contract") != CONTRACT:
        return None
    status, phase = projection.get("status"), projection.get("phase")
    if (not isinstance(status, str) or status not in _OUTCOMES
            or not isinstance(phase, str) or (phase not in _EARLY and phase not in _CLOSING)):
        return None
    counts = [projection.get(name) for name in _PUBLIC_SHARE_FIELDS]
    paper, basis = projection.get("paper_fallback_shares"), projection.get("paper_fallback_basis")
    if any(type(value) is not int or value < 0 for value in [*counts, paper]):
        return None
    requested, confirmed, late, unclocked, pending, unpriced = counts
    if (requested <= 0 or confirmed > requested or late + unclocked > confirmed
            or pending > requested - confirmed or confirmed + paper + unpriced != requested
            or ((confirmed == requested) != (status == "broker_fully_confirmed"))
            or (paper and status == "waiting_for_broker")
            or (paper and basis not in ("local_paper", "official_open", "official_close"))
            or (not paper and basis is not None)
            or (basis == "official_open" and phase != "entry")
            or (basis == "official_close" and phase not in _CLOSING)):
        return None
    return {"contract": CONTRACT, "status": status, "phase": phase, **dict(zip(_PUBLIC_SHARE_FIELDS, counts)),
            "paper_fallback_shares": paper, "paper_fallback_basis": basis}


def public_broker_first_outcome(outcome, *, market, symbol, session_date) -> dict | None:
    """Redact private broker prices, account keys, raw reports and source pins."""
    if (not all(isinstance(value, str) and bool(value) for value in (market, symbol, session_date))
            or not isinstance(outcome, Mapping) or outcome.get("contract") != CONTRACT
            or outcome.get("simulation_only") is not True
            or outcome.get("production_order_possible") is not False
            or outcome.get("market") != market or outcome.get("symbol") != symbol
            or outcome.get("session_date") != session_date):
        return None
    phase = outcome.get("phase")
    if not isinstance(phase, str):
        return None
    fallback = outcome.get("paper_fallback")
    paper = 0
    basis = None
    if fallback is not None:
        if (not isinstance(fallback, Mapping) or fallback.get("broker_confirmed") is not False
                or type(fallback.get("shares")) is not int or fallback["shares"] <= 0):
            return None
        if fallback.get("contract") == OFFICIAL_ESTIMATE:
            if phase != "entry" and phase not in _CLOSING:
                return None
            expected = "opening" if phase == "entry" else "closing"
            if (fallback.get("reference") != expected or fallback.get("reference_session") != session_date
                    or fallback.get("assumed_quantity") is not True):
                return None
            basis = "official_open" if phase == "entry" else "official_close"
        elif fallback.get("contract") == LOCAL_ESTIMATE:
            basis = "local_paper"
        else:
            return None
        paper = fallback["shares"]
    return sanitize_broker_first_projection({"contract": CONTRACT, "status": outcome.get("status"), "phase": phase,
        **{name: outcome.get(name) for name in _PUBLIC_SHARE_FIELDS},
        "paper_fallback_shares": paper, "paper_fallback_basis": basis})


def overlay_broker_first_execution(page, state):
    """Attach the latest redacted receipt for the exact requested decision."""
    rows = page.get("rows") or []
    if not rows:
        return page
    books = {market: mode.get(LEDGER_FIELD) for market, mode in (state.get("modes") or {}).items()
             if isinstance(mode, Mapping) and mode.get(LEDGER_FIELD)}
    if not books:
        return page

    def identity(row):
        return tuple(row.get(key) for key in ("market", "session_date", "symbol", "signal_id"))

    requested = {identity(row) for row in rows if row.get("market") in books}
    matched = {}
    for market, book in books.items():
        if not isinstance(book, Mapping) or book.get("contract") != LEDGER_CONTRACT:
            continue
        intents = book.get("intents")
        if not isinstance(intents, Mapping):
            continue
        for record in intents.values():
            outcome = record.get("outcome") if isinstance(record, Mapping) else None
            if not isinstance(outcome, Mapping):
                continue
            day, symbol, signal = outcome.get("session_date"), outcome.get("symbol"), record.get("signal_id")
            if not all(isinstance(value, str) and value for value in (day, symbol, signal)):
                continue
            key = (market, day, symbol, signal)
            clock = outcome.get("observed_at")
            if key not in requested or not isinstance(clock, str) or clock <= matched.get(key, ("", None))[0]:
                continue
            dto = public_broker_first_outcome(outcome, market=market, symbol=symbol, session_date=day)
            if dto is not None:
                matched[key] = (clock, dto)
    if not matched:
        return page
    return dict(page, rows=[dict(row, broker_first_execution=matched[key][1])
                            if (key := identity(row)) in matched else row for row in rows])


def execution_book(mode: Mapping, journal: StockSimulationJournal) -> dict:
    """The book references the one signed-account journal, never its cache."""
    book = mode.get(LEDGER_FIELD)
    identity = {"contract": LEDGER_CONTRACT, "journal_id": journal.journal_id, "account": journal.account_key}
    if book is None:
        return identity | {"intents": {}}
    if (not isinstance(book, dict) or any(book.get(key) != value for key, value in identity.items())
            or not isinstance(book.get("intents"), dict)):
        raise ExecutionEvidenceError("paper mode and authoritative broker evidence journal disagree")
    return book


def book_observation_event(market: str, key: str, record: Mapping, *, at: datetime, admitted: bool) -> dict:
    intent = record["decision"]["intent"]
    row = {"recorded_at": _dated_timestamp(at).isoformat(), "market": market, "symbol": intent["symbol"],
            "session_date": intent["session_date"], "signal_id": record["signal_id"],
            "intent_id": _intent_digest(key),
            "result_sha256": hashlib.sha256(json.dumps(record, sort_keys=True, allow_nan=False,
                separators=(",", ":")).encode()).hexdigest(),
            "event": "broker_first_intent_admitted" if admitted else "broker_first_outcome_replaced",
            "contract": LEDGER_CONTRACT, "simulation_only": True, "production_order_possible": False,
            "snapshot_not_additive_fill": True}
    if not admitted:
        row["broker_first_execution"] = public_broker_first_outcome(record["outcome"], market=market,
            symbol=intent["symbol"], session_date=intent["session_date"])
    return row


def _intent_digest(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def validate_execution_book_transition(market: str, before: Mapping, after: Mapping, rows: list) -> None:
    """Independent exact redo validation of append-only assertions + replaceable outcomes.

    Neither a status revision nor a late receipt can append a second financial
    fill. Original signals, position quantities, costs, realized P&L and journal
    fill rows remain untouched by this evidence projection.
    """
    if (before.get("market") != market or after.get("market") != market
            or {k: v for k, v in before.items() if k != LEDGER_FIELD}
            != {k: v for k, v in after.items() if k != LEDGER_FIELD}):
        raise ExecutionEvidenceError("execution evidence must not change the baseline financial book")
    new = after[LEDGER_FIELD]
    old = before.get(LEDGER_FIELD) or (dict(new) | {"intents": {}})
    if (not rows or new.get("contract") != LEDGER_CONTRACT
            or any(new.get(key) != old.get(key) for key in ("contract", "journal_id", "account"))
            or any(not isinstance(new.get(key), str) or len(new[key]) != length
                   or any(c not in "0123456789abcdef" for c in new[key])
                   for key, length in (("journal_id", 32), ("account", 64)))):
        raise ExecutionEvidenceError("invalid broker-first book identity")
    expected = dict(old["intents"])
    changes = {_intent_digest(key): (key, record) for key, record in new["intents"].items()
               if expected.get(key) != record}
    for row in rows:
        if row.get("intent_id") not in changes:
            raise ExecutionEvidenceError("event is not an exact change to a durable intent")
        key, record = changes.pop(row["intent_id"])
        plan = BrokerFirstDecision.from_ledger_payload(record["decision"])
        at = _dated_timestamp(datetime.fromisoformat(row["recorded_at"]))
        previous, outcome = expected.get(key), record.get("outcome")
        if (plan.intent.key != key or plan.intent.market != market
                or not isinstance(record.get("signal_id"), str) or not record["signal_id"]
                or _dated_timestamp(plan.intent.signal_at) > at
                or row != book_observation_event(market, key, record, at=at, admitted=previous is None)):
            raise ExecutionEvidenceError("mode execution event has the wrong identity or clock")
        if record.get("local_paper") is not None:
            LocalPaperResult.from_ledger_payload(record["local_paper"], plan, observed_at=at)
        if previous is None:
            if outcome is not None or plan.intent.payload()["session_date"] != at.date().isoformat():
                raise ExecutionEvidenceError("intent must precede submission in its actual session")
        else:
            projection = public_broker_first_outcome(outcome, market=market, symbol=plan.intent.symbol,
                session_date=plan.intent.payload()["session_date"])
            if (projection is None or projection["requested_shares"] != plan.intent.shares
                    or projection["phase"] != plan.phase
                    or (previous.get("local_paper") is not None and previous.get("local_paper") != record.get("local_paper"))
                    or {k: v for k, v in previous.items() if k not in {"outcome", "local_paper"}}
                    != {k: v for k, v in record.items() if k not in {"outcome", "local_paper"}}):
                raise ExecutionEvidenceError("route outcome changed its original decision or quantity")
            prior = previous.get("outcome") or {}
            ids = outcome.get("broker_receipt_ids")
            if (not isinstance(ids, list) or any(not isinstance(i, str) or len(i) != 64
                    or any(c not in "0123456789abcdef" for c in i) for i in ids)
                    or len(ids) != len(set(ids)) or bool(ids) != bool(projection["broker_confirmed_shares"])
                    or ids[:len(prior.get("broker_receipt_ids", []))] != prior.get("broker_receipt_ids", [])
                    or projection["broker_confirmed_shares"] < prior.get("broker_confirmed_shares", 0)
                    or _dated_timestamp(datetime.fromisoformat(outcome["observed_at"])) != at):
                raise ExecutionEvidenceError("receipt view cannot lose or double-count evidence")
            if prior and _dated_timestamp(datetime.fromisoformat(prior["observed_at"])) > at:
                raise ExecutionEvidenceError("execution observation clock went backwards")
            broker = Decimal(outcome["broker_notional_twd"])
            fallback = outcome.get("paper_fallback") or {}
            notional = Decimal(outcome["effective_notional_twd"])
            if (not broker.is_finite() or not notional.is_finite() or broker < 0
                    or bool(broker) != bool(projection["broker_confirmed_shares"])
                    or notional != broker + Decimal(fallback.get("price", 0)) * projection["paper_fallback_shares"]):
                raise ExecutionEvidenceError("execution notional must replace, not add to, previous paper coverage")
        expected[key] = record
    if changes or new["intents"] != expected:
        raise ExecutionEvidenceError("mode execution checkpoint differs from its exact journal events")


def retained_official_reference(outcome: Mapping, decision: BrokerFirstDecision) -> OfficialOpenClose | None:
    """Keep the already selected official evidence through restart and late deals."""
    fallback = outcome.get("paper_fallback") or {}
    if fallback.get("contract") != OFFICIAL_ESTIMATE:
        return None
    return OfficialOpenClose(date.fromisoformat(fallback["reference_session"]), decision.intent.symbol,
        fallback["price"] if fallback["reference"] == "opening" else None,
        fallback["price"] if fallback["reference"] == "closing" else None,
        fallback["official_venue"], fallback["source_sha256"])


def cutover_broker_first_proof(modes: Mapping, state_dir: Path | None) -> dict | None:
    """The legacy flat paper book is not proof of a terminal simulated account."""
    from stockagent.live.tw_stock_simulation_execution import BROKER_JOURNAL_NAME
    from stockagent.live.tw_day_trade_hybrid_accounting import CURSORS, allocation_change

    books = [mode for mode in modes.values() if isinstance(mode, Mapping) and LEDGER_FIELD in mode]
    if not books:
        return None
    if state_dir is None:
        raise ValueError("broker-first cutover requires the original simulation evidence journal")
    try:
        owners = {(mode[LEDGER_FIELD]["account"], mode[LEDGER_FIELD]["journal_id"]) for mode in books}
        if len(owners) != 1:
            raise ValueError("broker-first modes do not share one attributable simulation journal")
        account, journal_id = owners.pop()
    except (KeyError, TypeError) as exc:
        raise ValueError("broker-first cutover provenance is incomplete") from exc
    read = StockSimulationJournal.open_retained_evidence(state_dir / BROKER_JOURNAL_NAME,
                                                         account_key=account, journal_id=journal_id)
    try:
        if any(read.preflight_summary().values()) or read.broker_first_inventory():
            raise ValueError("broker-first simulated account still has exposure or unresolved reports")
        checked = 0
        for mode in books:
            for record in execution_book(mode, read)["intents"].values():
                decision = BrokerFirstDecision.from_ledger_payload(record["decision"])
                if decision.intent.market != mode.get("market"):
                    raise ValueError("broker-first decision is attributed to the wrong mode")
                evidence = read.outcome_evidence(decision.intent)
                outcome = record.get("outcome") or {}
                if (outcome.get("unresolved_broker_order_shares") != 0
                        or outcome.get("status") == "waiting_for_broker"
                        or (evidence["state"] != "not_sent" and evidence["route"] is None)
                        or outcome.get("broker_receipt_ids") != [fill["receipt_id"] for fill in evidence["fills"]]):
                    raise ValueError("broker-first original order has no reconciled terminal snapshot")
                if record.get("booking"):
                    allocation = allocation_change(outcome)
                    if allocation.shares and (mode.get(CURSORS) or {}).get(decision.intent.key) != allocation.cursor():
                        raise ValueError("broker-first terminal result has not been booked in the canonical ledger")
                checked += 1
        return {"simulation_only": True, "mode_count": len(books), "reconciled_intents": checked,
                "open_inventory": 0, "unresolved_broker_orders": 0}
    finally:
        read.close()
