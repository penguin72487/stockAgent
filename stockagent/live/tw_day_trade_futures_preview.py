"""08:45 stock/ETF futures observation for the non-executable TW preview.

No order API, historical polling, second login, or cash PriceSnapshot. The
only model feature this source supplies is a same-contract daily log return.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta
from functools import cached_property, lru_cache
from math import isfinite, log
from pathlib import Path
import re
from threading import Lock
import time as time_module
from typing import Any, Mapping

from stockagent.live.tw_day_trade_daily_references import TAIPEI, clock, generation_digest

SUBSCRIPTION_START = time(8, 33)
SUBSCRIPTION_LAST_START = time(8, 42)
FUTURES_OPEN = time(8, 45)
OBSERVATION_END = time(8, 45, 8)
PREVIEW_LAST_START = time(8, 51)
PREVIEW_COMMIT_END = time(8, 53)
CONTRACT = "tw_stock_futures_first_day_print_relative_to_prior_day_close_v1"
FUTURES_PHASE = "futures_preopen"
SHIOAJI_SOURCE = "shioaji_tick"
FUGLE_SOURCE = "fugle_regular_aggregates"
# Serialization/validation guard, not a subscription entitlement.
MAX_REFERENCE_SYMBOLS = 1024

# Local paper intents in these states will not poll or submit again.  Native
# order ownership is an independent veto at the existing quote client.
_FINISHED_CASH_INTENTS = frozenset({
    "filled", "cancelled", "cancelled_entry_price_guard", "cancelled_exit_priority",
    "inventory_target_retained",
})


def _local(value: datetime) -> datetime:
    if value.utcoffset() is None:
        raise ValueError("futures preview clock must be timezone-aware")
    return value.astimezone(TAIPEI)


def futures_preview_window(at: datetime, *, admit: bool = True) -> bool:
    return FUTURES_OPEN <= _local(at).time() < (
        PREVIEW_LAST_START if admit else PREVIEW_COMMIT_END
    )


def cash_lane_blockers_for_futures_preview(modes: Mapping[str, Any], session: date) -> tuple[str, ...]:
    """Prior-session paper inventory is not a live 08:45 cash quote request.

    This gate only decides whether to ask the existing quote owner for its
    idle, read-only preopen lane. It does not retire an order or change any
    position. Unknown clocks/intents, current exposure, or divergence veto it.
    The provider separately rejects current stock subscriptions and native
    simulation order ownership; 09:00 still honors the unchanged ledger gate.
    """
    if not modes:
        return ("cash_inventory_unavailable",)
    reasons = set()
    for mode in modes.values():
        if not isinstance(mode, Mapping) or not isinstance(mode.get("positions"), Mapping):
            reasons.add("cash_inventory_unavailable")
            continue
        if mode.get("ledger_state_divergence"):
            reasons.add("cash_ledger_divergence")
        for position in mode["positions"].values():
            if not isinstance(position, Mapping) or type(position.get("signed_shares")) is not int:
                reasons.add("cash_inventory_unavailable")
                continue
            if not position["signed_shares"]:
                continue
            try:
                opened = date.fromisoformat(position.get("session_date") or "")
            except (ValueError, TypeError):
                reasons.add("cash_inventory_clock_unverified")
            else:
                if opened >= session:
                    reasons.add("cash_inventory_current_or_future")
        for field in ("pending_entry_orders", "pending_reduction_orders"):
            orders = mode.get(field, {})
            if not isinstance(orders, Mapping) or any(
                not isinstance(order, Mapping) or order.get("status") not in _FINISHED_CASH_INTENTS
                for order in orders.values()
            ):
                reasons.add("cash_work_pending_or_unverified")
    return tuple(sorted(reasons))


def _positive(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if not isinstance(value, bool) and isfinite(number) and number > 0 else None


@dataclass(frozen=True)
class DailyAnchor:
    close: float
    settlement: float   # Identity/adjustment check only; never a model operand.
    volume: int
    source_sha256: str


def load_daily_anchors(path: Path, previous: date, products: set[str]) -> dict[tuple[str, str], DailyAnchor]:
    """Read one local TAIFEX date via its canonical manifest-aware reader."""
    from stockagent.data import parquet_io
    from stockagent.data.tw_index_futures import TAIFEX_DAY_SESSION_LABEL

    if not products:
        return {}
    table = parquet_io.read_table(
        path, columns=["product", "contract", "close", "settlement", "volume", "source_sha256"],
        filters=[
            ("date", "=", previous), ("product", "in", sorted(products)),
            ("session", "=", TAIFEX_DAY_SESSION_LABEL), ("session_reported", "=", True),
            ("series_type", "=", "monthly"),
        ],
    )
    anchors, seen = {}, set()
    for row in table.to_pylist():
        key = row["product"], row["contract"]
        if key in seen:
            raise ValueError("ambiguous previous TAIFEX physical contract")
        seen.add(key)
        close, settlement = _positive(row["close"]), _positive(row["settlement"])
        if (close and settlement and type(row["volume"]) is int and row["volume"] > 0
                and re.fullmatch(r"[0-9]{6}", str(key[1]))
                and re.fullmatch(r"[a-f0-9]{64}", str(row["source_sha256"]))):
            anchors[key] = DailyAnchor(close, settlement, row["volume"], row["source_sha256"])
    return anchors


@dataclass(frozen=True)
class Subscription:
    symbol: str
    product: str
    month: str
    code: str
    anchor: DailyAnchor | None


def _date(value: Any) -> date:
    return date.fromisoformat(str(value).replace("/", "-"))


def resolve_subscriptions(api, *, products_by_symbol, anchors, session: date, previous: date, capacity: int):
    """Choose a single locally resolved, evidence-backed front month per stock.

    Official roots are mapped to regular monthly futures, not adjusted series,
    calendar spreads or a continuous alias. The same physical month must have
    a positive-volume prior close. Current reference parity is a conservative
    guard against an intervening adjustment or an unrefreshed contract file.
    """
    pairs = []
    if capacity <= 0:
        return pairs
    rooted = {product for product, _ in anchors}
    for symbol, families in sorted(products_by_symbol.items()):
        for family in sorted(set(families)):
            product = f"{family}F"
            if product not in rooted:
                continue
            alias = api.contracts.get(f"{product}R1")
            code = str(getattr(alias, "target_code", "") or "")
            if not re.fullmatch(re.escape(product) + r"[A-L][0-9]", code):
                continue
            physical = api.contracts.get(code)
            if physical is None or getattr(physical, "target_code", None):
                continue
            try:
                info = api.contracts.info(physical)
            except (LookupError, ValueError, RuntimeError):
                continue
            month = str(getattr(info, "delivery_month", ""))
            anchor = anchors.get((product, month))
            if (anchor is None or str(getattr(info, "code", "")) != code
                    or getattr(info, "root", None) != product
                    or getattr(info, "underlying_code", None) != symbol
                    or getattr(info, "quote_ccy", None) != "TWD"
                    or getattr(info, "spec_kind", None) not in {"stock_fut", "etf_fut"}
                    or not 1 <= int(month[-2:]) <= 12
                    or code[-2:] != chr(ord("A") + int(month[-2:]) - 1) + month[3]
                    or _positive(getattr(info, "reference", None)) != anchor.settlement):
                continue
            try:
                if not (_date(info.update_date) == session and _date(info.begin_date) <= previous
                        and _date(info.last_trading_date) > session):
                    continue
            except (AttributeError, ValueError):
                continue
            pairs.append((Subscription(symbol, product, month, code, anchor), physical))
    # Liquid contracts first. Multiple futures on one cash security do not
    # receive multiple slots or multiple observations. No rotation at the open.
    selected, symbols, codes = [], set(), set()
    for item, physical in sorted(pairs, key=lambda pair: (
            -pair[0].anchor.volume, pair[0].symbol, pair[0].product)):
        if item.symbol not in symbols and item.code not in codes:
            selected.append((item, physical))
            symbols.add(item.symbol)
            codes.add(item.code)
            if len(selected) >= capacity:
                break
    return selected


@dataclass(frozen=True)
class FirstPrint:
    subscription: Subscription
    price: float
    volume: int | None
    exchanged_at: datetime
    received_at: datetime
    source: str = SHIOAJI_SOURCE

    @property
    def gap(self) -> float | None:
        anchor = self.subscription.anchor
        return None if anchor is None else log(self.price) - log(anchor.close)

    def source_payload(self) -> dict[str, Any]:
        row = {"subscription": asdict(self.subscription), "price": self.price, "volume": self.volume,
               "exchanged_at": self.exchanged_at.isoformat(), "received_at": self.received_at.isoformat()}
        if self.source != SHIOAJI_SOURCE:
            row["source"] = self.source
        return row


@dataclass(frozen=True)
class FuturesOpeningCut:
    session: date
    previous: date
    cut_at: datetime
    subscribed_count: int
    prints: tuple[FirstPrint, ...]
    expected_symbols: tuple[str, ...] = ()
    covered_symbols: tuple[str, ...] = ()
    price_conflicts: tuple[str, ...] = ()
    different_contracts: tuple[str, ...] = ()
    matching_count: int = 0

    def __post_init__(self):
        start = datetime.combine(self.session, FUTURES_OPEN, TAIPEI)
        end = datetime.combine(self.session, OBSERVATION_END, TAIPEI)
        observed = {p.subscription.symbol for p in self.prints}
        expected, covered = set(self.expected_symbols), set(self.covered_symbols)
        if (self.previous >= self.session or _local(self.cut_at) != end
                or not 0 <= len(self.prints) <= self.subscribed_count <= MAX_REFERENCE_SYMBOLS
                or len(observed) != len(self.prints)
                or type(self.matching_count) is not int or not 0 <= self.matching_count <= len(observed)
                or (self.expected_symbols and (
                    not len(expected) == len(self.expected_symbols) <= MAX_REFERENCE_SYMBOLS
                    or not len(covered) == len(self.covered_symbols) == self.subscribed_count
                    or not observed <= covered <= expected
                    or not set(self.price_conflicts) <= covered - observed
                    or not set(self.different_contracts) <= observed))
                or not all(start <= p.exchanged_at <= p.received_at < end
                           and p.source in {SHIOAJI_SOURCE, FUGLE_SOURCE}
                           and _positive(p.price)
                           and (p.subscription.anchor is None or _positive(p.subscription.anchor.close))
                           and ((p.volume is None and p.source == FUGLE_SOURCE)
                                or (type(p.volume) is int and p.volume > 0)) for p in self.prints)):
            raise ValueError("invalid futures opening cut")

    @cached_property
    def generation(self) -> str:
        return generation_digest(self.source_payload())

    def source_payload(self) -> dict[str, Any]:
        value = {
            "contract": CONTRACT, "session": self.session.isoformat(), "previous": self.previous.isoformat(),
            "cut_at": self.cut_at.isoformat(), "subscribed_count": self.subscribed_count,
            "prints": [p.source_payload() for p in self.prints],
        }
        if self.expected_symbols:
            value.update(evidence_schema_version=2, expected_symbols=list(self.expected_symbols),
                         covered_symbols=list(self.covered_symbols), price_conflicts=list(self.price_conflicts),
                         different_contracts=list(self.different_contracts), matching_count=self.matching_count)
        return value

    @classmethod
    def from_receipt(cls, value: dict[str, Any]) -> FuturesOpeningCut:
        if (value.get("contract") != CONTRACT
                or value.get("evidence_schema_version", 1) not in (1, 2)
                or not isinstance(value.get("prints"), list) or len(value["prints"]) > MAX_REFERENCE_SYMBOLS
                or type(value.get("subscribed_count")) is not int):
            raise ValueError("wrong futures opening cut contract")
        prints = []
        for row in value["prints"]:
            binding = row["subscription"]
            anchor = DailyAnchor(**binding["anchor"]) if binding["anchor"] is not None else None
            subscription = Subscription(**{**binding, "anchor": anchor})
            prints.append(FirstPrint(subscription, row["price"], row["volume"],
                                     clock(row["exchanged_at"]), clock(row["received_at"]),
                                     row.get("source", SHIOAJI_SOURCE)))
        result = cls(date.fromisoformat(value["session"]), date.fromisoformat(value["previous"]),
                     clock(value["cut_at"]), value["subscribed_count"], tuple(prints),
                     tuple(value.get("expected_symbols", ())), tuple(value.get("covered_symbols", ())),
                     tuple(value.get("price_conflicts", ())), tuple(value.get("different_contracts", ())),
                     value.get("matching_count", 0))
        if result.generation != value.get("input_generation"):
            raise ValueError("futures opening cut digest mismatch")
        return result


class FirstPrintCapture:
    """Freeze one small market cut; neither a late tick nor retry can move it."""

    def __init__(self, *, session: date, previous: date):
        if previous >= session:
            raise ValueError("invalid previous futures session")
        self.session, self.previous = session, previous
        self.start = datetime.combine(session, FUTURES_OPEN, TAIPEI)
        self.end = datetime.combine(session, OBSERVATION_END, TAIPEI)
        self._lock = Lock()
        self._armed: dict[str, Subscription] = {}
        self._prints: dict[str, FirstPrint] = {}
        self._cut: FuturesOpeningCut | None = None

    def arm(self, item: Subscription, at: datetime) -> bool:
        if not datetime.combine(self.session, SUBSCRIPTION_START, TAIPEI) <= _local(at) < self.start:
            return False
        with self._lock:
            self._armed[item.code] = item
        return True

    def disarm(self, code: str) -> None:
        with self._lock:
            self._armed.pop(code, None)
            self._prints.pop(code, None)

    def on_tick(self, tick: Any, *, received_at: datetime) -> None:
        received = _local(received_at)
        if not self.start <= received < self.end:
            return
        code = getattr(tick, "code", "")
        event = getattr(tick, "datetime", None)
        if getattr(tick, "simtrade", None) is not False or not isinstance(event, datetime):
            return
        event = event.replace(tzinfo=TAIPEI) if event.utcoffset() is None else _local(event)
        if not self.start <= event <= received:
            return
        volume = getattr(tick, "volume", None)
        total = getattr(tick, "total_volume", None)
        price = _positive(getattr(tick, "close", None))
        # Do not infer the first print from arrival order, which is unsafe on
        # reconnect or if a derivative's total includes the preceding night.
        if (type(volume) is not int or volume <= 0 or type(total) is not int or total != volume
                or price is None or price != _positive(getattr(tick, "open", None))):
            return
        with self._lock:
            item = self._armed.get(code)
            if item is not None and code not in self._prints and self._cut is None:
                self._prints[code] = FirstPrint(item, price, volume, event, received)

    def seal(self, at: datetime, *, expected_symbols: tuple[str, ...] = ()) -> FuturesOpeningCut | None:
        at = _local(at)
        if not self.end <= at or at.date() != self.session:
            return None
        with self._lock:
            if self._cut is None:
                self._cut = FuturesOpeningCut(self.session, self.previous, self.end, len(self._armed),
                    tuple(sorted(self._prints.values(), key=lambda p: p.subscription.symbol)), expected_symbols,
                    tuple(sorted(item.symbol for item in self._armed.values())) if expected_symbols else ())
            return self._cut


class ShioajiPreviewStream:
    """Short-lived subscriptions on the canonical, already logged-in client."""

    def __init__(self, api, capture: FirstPrintCapture):
        self.api, self.capture = api, capture
        self.contracts = []

    def subscribe(self, pairs, *, quote_type, version, now, pace):
        if now().date() != self.capture.session or not (
                SUBSCRIPTION_START <= now().time() < SUBSCRIPTION_LAST_START):
            return 0
        self.api.set_on_tick_fop_v1_callback(
            lambda *args: self.capture.on_tick(args[-1], received_at=now()))
        consecutive_errors, submitted = 0, 0
        for item, contract in pairs[:200]:
            at = now()
            if not at.time() < SUBSCRIPTION_LAST_START or not self.capture.arm(item, at):
                break
            # A failed submit also has an uncertain remote outcome; retire
            # that specific attempted contract without accepting its prices.
            self.contracts.append(contract)
            try:
                self.api.subscribe(contract, quote_type=quote_type, version=version)
            except Exception:
                self.capture.disarm(item.code)
                consecutive_errors += 1
                if consecutive_errors == 3:
                    break
            else:
                submitted += 1
                consecutive_errors = 0
            pace(0.04)
        return submitted

    def unsubscribe(self, *, quote_type, version, pace) -> int:
        remaining = []
        for contract in self.contracts:
            try:
                self.api.unsubscribe(contract, quote_type=quote_type, version=version)
            except Exception:
                remaining.append(contract)
            pace(0.04)
        self.contracts = remaining
        return len(remaining)


def opening_cut_path(state_dir: Path, session: date) -> Path:
    # Same native producer state root as the shared stock quote broker, not
    # the dashboard asset directory or one file per model/contract.
    return state_dir / "futures_opening_preview" / f"{session.isoformat()}.json"


def fugle_cut_path(state_dir: Path, session: date) -> Path:
    return opening_cut_path(state_dir, session).parent / "fugle" / f"{session.isoformat()}.json"


_ATTEMPT_CONTRACT = "tw_stock_futures_native_capture_attempt_v1"
ATTEMPT_STARTED_NO_TERMINAL = "started_no_terminal_receipt"
_ATTEMPT_STAGES = frozenset({"calendar", "catalog", "daily_anchors", "fugle_setup",
                            "shared_quote_lane", "subscriptions", "first_prints"})
_ATTEMPT_STATES = frozenset({
    "previous_completed_session_unverified", "official_catalog_unverified",
    "shioaji_lane_not_admitted", "same_contract_daily_anchors_unavailable",
    "shared_quote_lane_unavailable", "no_matching_physical_contracts",
    "no_subscriptions_submitted", "opening_cut_not_sealed",
    "opening_cut_window_closed", "cut_published", "cut_published_without_verified_print", "capture_error",
})


def _attempt_path(state_dir: Path, session: date) -> Path:
    return opening_cut_path(state_dir, session).with_suffix(".native-attempt.json")


def read_native_futures_capture_attempt(state_dir: Path, session: date, observed: datetime) -> dict | None:
    from stockagent.live.tw_day_trade_daily_references import read_bounded_object

    try:
        at = _local(observed)
        attempt = read_bounded_object(_attempt_path(state_dir, session), 4096)
        started = clock(attempt["started_at"])
        if (attempt["contract"] != _ATTEMPT_CONTRACT or attempt["session_date"] != session.isoformat()
                or started.date() != session or started > at
                or not SUBSCRIPTION_START <= started.time() < SUBSCRIPTION_LAST_START
                or at.date() != session):
            return None
        finished = None
        if attempt["state"] == ATTEMPT_STARTED_NO_TERMINAL:
            if attempt["finished_at"] is not None:
                return None
        else:
            finished = clock(attempt["finished_at"])
            if (attempt["state"] not in _ATTEMPT_STATES or not started <= finished <= at
                    or finished.date() != session):
                return None
        result = {key: attempt[key] for key in ("state", "started_at", "finished_at")}
        if "stage" in attempt:
            stage_at = clock(attempt["stage_at"])
            if (attempt["stage"] not in _ATTEMPT_STAGES or not started <= stage_at <= at
                    or stage_at.date() != session
                    or (finished is not None and stage_at > finished)):
                return None
            result.update(stage=attempt["stage"], stage_at=attempt["stage_at"])
        return result
    except (OSError, ValueError, KeyError, TypeError):
        return None


@lru_cache(maxsize=8)
def _read_source_cut(path: Path, generation: tuple) -> FuturesOpeningCut:
    from stockagent.live.tw_day_trade_daily_references import read_bounded_object

    value = FuturesOpeningCut.from_receipt(read_bounded_object(path, 1024 * 1024))
    stat = path.stat()
    if (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns) != generation:
        raise ValueError("futures opening receipt changed during read")
    return value


@lru_cache(maxsize=4)
def _merge_source_cuts(primary: FuturesOpeningCut, backup: FuturesOpeningCut) -> FuturesOpeningCut:
    if (primary.session, primary.previous, primary.cut_at) != (backup.session, backup.previous, backup.cut_at):
        raise ValueError("futures sources refer to different opening cuts")
    winners = {row.subscription.symbol: row for row in primary.prints}
    conflicts, different = [], []
    matching = 0
    for row in backup.prints:
        symbol = row.subscription.symbol
        prior = winners.get(symbol)
        if prior is None:
            winners[symbol] = row
        elif prior.subscription.code != row.subscription.code:
            # Mini/standard or different expiry prices are not two witnesses
            # of one trade. Keep the primary bound contract where available.
            different.append(symbol)
        elif prior.price != row.price:
            conflicts.append(symbol)
            del winners[symbol]  # Never average two inconsistent opens.
        else:
            matching += 1
            if prior.subscription.anchor is None and row.subscription.anchor is not None:
                winners[symbol] = row
    covered = (set(primary.covered_symbols) | set(backup.covered_symbols)
               | {row.subscription.symbol for cut in (primary, backup) for row in cut.prints})
    expected = covered | set(primary.expected_symbols) | set(backup.expected_symbols)
    return FuturesOpeningCut(primary.session, primary.previous, primary.cut_at, len(covered),
                            tuple(winners[symbol] for symbol in sorted(winners)), tuple(sorted(expected)),
                            tuple(sorted(covered)), tuple(sorted(conflicts)), tuple(sorted(different)), matching)


def _read_provider_cuts(state_dir: Path, session: date) -> dict[str, FuturesOpeningCut]:
    cuts = {}
    for path, source in ((opening_cut_path(state_dir, session), SHIOAJI_SOURCE),
                         (fugle_cut_path(state_dir, session), FUGLE_SOURCE)):
        try:
            stat = path.stat()
            cut = _read_source_cut(path, (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns))
            if cut.session == session and all(row.source == source for row in cut.prints):
                cuts[source] = cut
        except (OSError, ValueError, KeyError, TypeError):
            continue  # An optional bad/missing receipt cannot erase the healthy one.
    return cuts


def _best_cut(cuts: dict[str, FuturesOpeningCut]) -> FuturesOpeningCut | None:
    primary, alternate = cuts.get(SHIOAJI_SOURCE), cuts.get(FUGLE_SOURCE)
    if (primary is not None and alternate is not None and primary.previous == alternate.previous
            and (not primary.expected_symbols or not alternate.expected_symbols
                 or primary.expected_symbols == alternate.expected_symbols)):
        return _merge_source_cuts(primary, alternate)
    return primary or alternate


def read_opening_cut(state_dir: Path, session: date) -> FuturesOpeningCut | None:
    return _best_cut(_read_provider_cuts(state_dir, session))


def _elapsed_after_futures_open(at: datetime, session: date) -> float:
    return round((at - datetime.combine(session, FUTURES_OPEN, TAIPEI)).total_seconds() * 1000, 3)


def opening_coverage_summary(state_dir: Path, *, session: date, observed: datetime) -> dict:
    """Price-free evidence for the existing audit; absence is never a zero."""
    from stockagent.live.tw_day_trade_daily_references import read_bounded_object

    at = _local(observed)
    ready_cuts = {source: cut for source, cut in _read_provider_cuts(state_dir, session).items()
                  if cut.cut_at <= at}
    cut = _best_cut(ready_cuts)
    result = {"contract": "tw_stock_futures_opening_coverage_v1",
              "state": "cut_observed" if cut else "cut_not_observed",
              "session": session.isoformat(), "verified_open_count": None,
              "expected_stock_or_etf_count": None, "source_counts": {},
              "meaning": "selected_physical_contract_open_not_execution_or_no_trade"}
    attempt = read_native_futures_capture_attempt(state_dir, session, at)
    if attempt is not None:
        result["native_attempt"] = attempt
    if cut:
        result.update(cut_at=cut.cut_at.isoformat(), verified_open_count=len(cut.prints),
                      expected_stock_or_etf_count=len(cut.expected_symbols) if cut.expected_symbols else None,
                      union_subscription_count=cut.subscribed_count,
                      unresolved_count=len(cut.expected_symbols)-len(cut.prints) if cut.expected_symbols else None,
                      model_basis_count=sum(p.subscription.anchor is not None for p in cut.prints),
                      same_contract_price_match_count=cut.matching_count,
                      same_contract_price_conflict_count=len(cut.price_conflicts),
                      different_physical_contract_count=len(cut.different_contracts))
        arrivals = [_elapsed_after_futures_open(p.received_at, session) for p in cut.prints]
        result["verified_open_milestones"] = {str(ms): sum(at < ms for at in arrivals)
                                             for ms in (1_000, 5_000, 8_000)}
        for provider, view in ready_cuts.items():
            receipts = [_elapsed_after_futures_open(p.received_at, session) for p in view.prints]
            result["source_counts"][provider] = {
                "subscription_count": view.subscribed_count,
                "subscription_evidence": "sdk_submit" if provider == SHIOAJI_SOURCE else "provider_ack",
                "verified_open_count": len(view.prints),
                "source_conflict_count": len(view.price_conflicts),
                "first_receipt_ms": min(receipts) if receipts else None,
                "last_receipt_in_cut_ms": max(receipts) if receipts else None,
            }
        if len(ready_cuts) == 2 and any(cut is candidate for candidate in ready_cuts.values()):
            result["merge_state"] = "different_session_basis_or_scope"
    try:
        # This is the independent feed's eventual receipt, NOT a correction
        # to the immutable early model cut. It may be written after 09:00.
        packet = read_bounded_object(fugle_cut_path(state_dir, session).with_suffix(".coverage.json"), 1024 * 1024)
        digest = packet.pop("receipt_sha256")
        if (packet["contract"] != "fugle_taifex_regular_open_capture_v1"
                or packet["session"] != session.isoformat() or clock(packet["observed_at"]) > at
                or not isinstance(digest, str) or generation_digest(packet) != digest):
            raise ValueError("futures closing receipt failed verification")
        result["fugle_eventual_capture"] = {
            "state": packet["status"], "observed_at": packet["observed_at"],
            "expected_stock_or_etf_count": len(packet["expected_symbols"]),
            "planned_count": len(packet["planned_contracts"]),
            "acknowledged_count": len(packet["acknowledged_symbols"]),
            "preopen_acknowledged_count": packet.get("preopen_ack_count"),
            "observed_count": len(packet["opening_observations"]),
            "conflicting_count": len(packet["conflicting_symbols"]),
        }
    except FileNotFoundError:
        pass
    except (OSError, ValueError, KeyError, TypeError):
        result["fugle_eventual_capture"] = {"state": "unverified"}
    return result


def _now() -> datetime:
    return datetime.now(TAIPEI)


def _previous_completed_cash_session(parquet_root: Path, observed: datetime) -> date | None:
    from stockagent.live.market_status import tw_stock_day_decision

    # The browser intentionally depends on *both* its display day and next
    # rollover. A physical same-contract anchor only needs the last verified
    # actual session. Never skip a scheduled/missing weekday to an older close.
    for offset in range(1, 41):
        day = observed.date() - timedelta(days=offset)
        decision = tw_stock_day_decision(day, parquet_root=parquet_root, observed=observed)
        if decision.status == "actual_open":
            return day
        if decision.status != "closed":
            break
    return None


def capture_native_futures_opening(*, repo: Path, state_dir: Path, session: date,
                                   allow_shioaji: bool = True) -> None:
    """Native quote owner's optional off-loop producer; one immutable cut/day."""
    from downloader.artifact_io import atomic_write_json
    started = _now()
    path = opening_cut_path(state_dir, session)
    if (started.date() != session or not SUBSCRIPTION_START <= started.time() < SUBSCRIPTION_LAST_START
            or path.exists()):
        return
    stage_name, stage_at = "calendar", started

    def note_attempt(state, finished):
        receipt = {"contract": _ATTEMPT_CONTRACT, "session_date": session.isoformat(),
                   "state": state, "started_at": started.isoformat(),
                   "stage": stage_name, "stage_at": stage_at.isoformat(),
                   "finished_at": finished.isoformat() if finished is not None else None}
        try:
            atomic_write_json(_attempt_path(state_dir, session), receipt, compact=True, durable=True)
        except OSError as exc:
            # Diagnostics must not prevent or erase a valid materialized cut.
            print(f"[futures-preopen] session={session} attempt_receipt_error={type(exc).__name__}", flush=True)

    def note_stage(name):
        nonlocal stage_name, stage_at
        stage_name, stage_at = name, _now()
        note_attempt(ATTEMPT_STARTED_NO_TERMINAL, None)

    state = "capture_error"
    note_attempt(ATTEMPT_STARTED_NO_TERMINAL, None)
    try:
        state = _produce_native_futures_cut(repo, state_dir, session, started, path, allow_shioaji, note_stage)
    finally:
        print(f"[futures-preopen] session={session} status={state}", flush=True)
        note_attempt(state, _now())


def _produce_native_futures_cut(repo: Path, state_dir: Path, session: date, observed: datetime,
                                path: Path, allow_shioaji: bool, note_stage) -> str:
    from downloader.artifact_io import atomic_write_json
    from stockagent.data.tw_stock_futures_catalog import load_stock_futures_catalog
    from stockagent.live.quote_provider import (
        prepare_shioaji_futures_preview_client, reserve_shioaji_futures_preview_slots,
    )

    previous = _previous_completed_cash_session(repo / "data_tw_public", observed)
    if previous is None:
        return "previous_completed_session_unverified"
    note_stage("catalog")
    catalog = load_stock_futures_catalog(now=observed)
    if catalog.reason or not catalog.observed_at or clock(catalog.observed_at) > observed:
        return "official_catalog_unverified"
    note_stage("daily_anchors")
    try:
        anchors = load_daily_anchors(
            repo / "data_tw_index_futures/all_futures_daily_sessions.parquet", previous,
            {f"{root}F" for roots in catalog.products.values() for root in roots},
        )
    except (OSError, ValueError) as exc:
        print(f"[futures-preopen] session={session} status=previous_daily_anchor_unavailable "
              f"error_type={type(exc).__name__}", flush=True)
        anchors = {}
    # The independent stream may still collect a valid opening price with no
    # comparable baseline. Such a price never becomes a model gap.
    from stockagent.live.fugle_futures_opening import start_fugle_futures_capture
    note_stage("fugle_setup")
    try:
        start_fugle_futures_capture(state_dir, session, previous, catalog.products, anchors)
    except (OSError, ValueError, KeyError, RuntimeError) as exc:
        print(f"[futures-preopen] source=fugle session={session} start_error={type(exc).__name__}", flush=True)
    if not allow_shioaji:
        return "shioaji_lane_not_admitted"
    if not anchors:
        return "same_contract_daily_anchors_unavailable"
    note_stage("shared_quote_lane")
    api = prepare_shioaji_futures_preview_client(session, now=_now)
    if api is None:
        return "shared_quote_lane_unavailable"
    targets = resolve_subscriptions(api, products_by_symbol=catalog.products, anchors=anchors,
        session=session, previous=previous, capacity=200)
    if not targets:
        return "no_matching_physical_contracts"
    import shioaji as sj

    stream = ShioajiPreviewStream(api, FirstPrintCapture(session=session, previous=previous))
    args = {"quote_type": sj.QuoteType.Tick, "version": sj.QuoteVersion.v1, "pace": time_module.sleep}
    note_stage("subscriptions")
    reserve_shioaji_futures_preview_slots(api, len(targets))
    try:
        count = stream.subscribe(targets, now=_now, **args)
        print(f"[futures-preopen] session={session} candidate_symbols={len(catalog.products)} "
              f"same_contract_prior_bars={len(anchors)} subscriptions_submitted={count}", flush=True)
        if not count:
            return "no_subscriptions_submitted"
        note_stage("first_prints")
        while (delay := (stream.capture.end - _now()).total_seconds()) > 0:
            time_module.sleep(min(0.5, delay))
        observed = _now()
        cut = stream.capture.seal(observed, expected_symbols=tuple(sorted(catalog.products)))
        if cut is None:
            return "opening_cut_not_sealed"
        if not futures_preview_window(observed):
            return "opening_cut_window_closed"
        if not path.exists():
            atomic_write_json(path, {**cut.source_payload(), "input_generation": cut.generation},
                              compact=True, durable=True)
            print(f"[futures-preopen] session={session} first_prints={len(cut.prints)}/{cut.subscribed_count} "
                  f"cut_at={cut.cut_at.isoformat()}", flush=True)
        return "cut_published" if cut.prints else "cut_published_without_verified_print"
    finally:
        remaining = stream.unsubscribe(**args)
        deadline = datetime.combine(session, PREVIEW_COMMIT_END, TAIPEI)
        for _ in range(3):
            if not remaining or _now() >= deadline:
                break
            time_module.sleep(0.25)
            remaining = stream.unsubscribe(**args)
        reserve_shioaji_futures_preview_slots(api, remaining)
        if not remaining:
            # This connection's optional FOP callback has no other consumer.
            api.set_on_tick_fop_v1_callback(lambda *_: None)
        print(f"[futures-preopen] session={session} subscription_cleanup_remaining={remaining}", flush=True)
