"""Source replacement arithmetic for the existing Taiwan day-trade book.

Reports replace paper coverage of the same intent, in durable receipt order.
Keep quantities, economic notional, and fees distinct: a changed source can
change value but cannot add the shares that were already booked.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from math import isfinite
from typing import Mapping

CONTRACT = "tw_day_trade_single_book_simulation_allocation_v1"
CURSORS = "broker_first_accounting_cursors"


def amount_digest(value: Decimal) -> str:
    return sha256(format(value.normalize(), "f").encode()).hexdigest()


def _decimal(value):
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("nonfinite execution accounting value")
    return result


@dataclass(frozen=True, slots=True)
class AllocationChange:
    shares: int
    added_shares: int
    added_notional: Decimal
    replacement_notional: Decimal
    total_notional: Decimal
    broker_shares: int
    paper_shares: int
    added_paper_shares: int

    def cursor(self) -> dict:
        return {"contract": CONTRACT, "shares": self.shares, "notional_twd": str(self.total_notional),
                "broker_shares": self.broker_shares, "paper_shares": self.paper_shares}


def allocation_change(outcome: Mapping, before: Mapping | None = None) -> AllocationChange:
    """Compute exactly the newly priced suffix and the replacement of the old prefix."""
    prior = before or {"contract": CONTRACT, "shares": 0, "notional_twd": "0", "broker_shares": 0, "paper_shares": 0}
    if prior.get("contract") != CONTRACT:
        raise ValueError("unknown execution allocation cursor")
    fallback = outcome.get("paper_fallback") or {}
    receipts = outcome["broker_receipt_terms"]
    broker_shares = sum(item["shares"] for item in receipts)
    paper_shares = fallback.get("shares", 0)
    shares = broker_shares + paper_shares
    old_shares = prior["shares"]
    if (not all(type(value) is int and value >= 0 for value in (
            shares, old_shares, broker_shares, paper_shares, prior["broker_shares"], prior["paper_shares"]))
            or not (prior["broker_shares"] + prior["paper_shares"] == old_shares <= shares <= outcome["requested_shares"])
            or broker_shares != outcome["broker_confirmed_shares"] or broker_shares < prior["broker_shares"]
            or outcome["broker_receipt_ids"] != [item["receipt_id"] for item in receipts]
            or len(set(outcome["broker_receipt_ids"])) != len(receipts)):
        raise ValueError("execution allocation does not conserve shares or evidence identity")
    broker_total = overlap = Decimal(0)
    remaining = old_shares
    for item in receipts:
        quantity, price = item["shares"], _decimal(item["price"])
        if type(quantity) is not int or quantity <= 0 or price <= 0:
            raise ValueError("invalid broker allocation slice")
        covered = min(remaining, quantity)
        overlap += covered * price
        remaining -= covered
        broker_total += quantity * price
    paper_price = _decimal(fallback.get("price", 0))
    if (paper_shares and paper_price <= 0) or remaining > paper_shares:
        raise ValueError("invalid paper allocation remainder")
    overlap += remaining * paper_price
    notional = broker_total + paper_shares * paper_price
    previous_value = _decimal(prior["notional_twd"])
    if (notional != _decimal(outcome["effective_notional_twd"])
            or broker_total != _decimal(outcome["broker_notional_twd"])
            or bool(previous_value) != bool(old_shares) or previous_value < 0):
        raise ValueError("execution allocation does not conserve notional")
    return AllocationChange(shares, shares - old_shares, notional - overlap,
                            overlap - previous_value, notional, broker_shares, paper_shares,
                            min(shares - old_shares, paper_shares))


def _add(row: dict, key: str, value: float):
    if not isfinite(value):
        raise ValueError("nonfinite financial delta")
    row[key] = float(row.get(key) or 0.0) + value


def apply_source_replacement(mode: dict, position: dict, *, side: str, opening: bool,
                             order_id: str, original_shares: int, notional_delta: Decimal,
                             fee_rate: float, rebate_rate: float, research_fee_delta: float = 0.0) -> dict:
    """Append-time correction of the affected cohort only; never change shares.

    Earlier fills and minute marks retain their original observation. The
    current book recognizes the fee and cash-basis difference once. Entry
    cohorts use the existing proportional allocation of entry fees across
    realized and still-open shares; exits adjust only their own proceeds.
    """
    signed = int(position.get("signed_shares") or 0)
    direction = {"long": 1, "short": -1}[side]
    amount = float(notional_delta)
    if (position.get("side") != side or not 0 <= signed * direction
            or not 0 < original_shares <= int(position.get("filled_shares") or 0)
            or not all(isfinite(x) and x >= 0 for x in (fee_rate, rebate_rate))):
        raise ValueError("replacement does not belong to this acquisition cohort")
    gross_fee = amount * fee_rate
    rebate = amount * rebate_rate
    fee = gross_fee - rebate
    if opening:
        if original_shares != position["filled_shares"] or position.get("inventory_basis_price") not in (None, position["entry_price"]):
            raise ValueError("acquisition basis changed after the original routed order")
        open_fraction = abs(signed) / original_shares
        closed_fraction = 1.0 - open_fraction
        gross = -direction * amount * closed_fraction
        realized_fee = fee * closed_fraction
        _add(position, "entry_price", amount / original_shares)
        if "inventory_basis_price" in position:
            position["inventory_basis_price"] = position["entry_price"]
        for name, delta in (("entry_fee_twd", fee), ("entry_gross_fee_and_tax_twd", gross_fee),
                            ("entry_commission_rebate_accrued_twd", rebate), ("remaining_entry_fee_twd", fee * open_fraction)):
            _add(position, name, delta)
    else:
        gross = direction * amount
        realized_fee = fee
        _add(position, "realized_exit_fee_twd", fee)
        _add(position, "exit_fee_twd", fee)
        if research_fee_delta:
            _add(position, "research_close_expense_twd", research_fee_delta)
            _add(mode, "cumulative_research_close_expense_twd", research_fee_delta)
    net = gross - realized_fee - research_fee_delta
    for name, delta in (("realized_gross_pnl_twd", gross), ("gross_pnl_twd", gross),
                        ("realized_net_pnl_twd", net), ("net_pnl_twd", net)):
        _add(position, name, delta)
    _add(mode, "cumulative_realized_net_pnl_twd", net)
    _add(mode, "cumulative_commission_rebate_accrued_twd", rebate)
    if not signed:
        position["total_net_pnl_twd"] = position["realized_net_pnl_twd"]
    return {"notional_delta_twd": str(notional_delta), "fee_delta_twd": fee + research_fee_delta,
            "commission_rebate_delta_twd": rebate, "realized_pnl_delta_twd": net,
            "open_quantity_delta": 0}


def validate_booking_commit(decision: Mapping) -> None:
    """Recovery checks the exact covered notional and added shares in the WAL."""
    from stockagent.live.tw_day_trade_broker_first import LEDGER_FIELD, _intent_digest

    before, after, rows = decision["before_mode"], decision["after_mode"], decision["rows"]
    old, new = before.get(CURSORS) or {}, after[CURSORS]
    book = before[LEDGER_FIELD]
    if before.get("market") != decision["market"] or after.get("market") != decision["market"] or after.get(LEDGER_FIELD) != book:
        raise ValueError("accounting cannot replace its original decision or evidence")
    required = {key for key, value in new.items() if old.get(key) != value}
    entries = rows.get("events.jsonl") or []
    if not required or set(old) - new.keys() or len(entries) != len(required):
        raise ValueError("incomplete broker-first booking delta")
    by_id = {_intent_digest(key): key for key in required}
    expected_fills, inventory_delta = {}, {}
    for event in entries:
        key = by_id.pop(event["intent_id"])
        intent = book["intents"][key]
        change = allocation_change(intent["outcome"], old.get(key))
        if (new[key] != change.cursor() or event["contract"] != CONTRACT
                or event["event"] != "broker_first_allocation_posted"
                or event.get("market") != decision["market"] or event.get("simulation_only") is not True
                or event.get("new_quantity") != change.added_shares
                or event["replacement_notional_sha256"] != amount_digest(change.replacement_notional)):
            raise ValueError("broker-first booking event and cursor differ")
        correction = event.get("private_financial_adjustment")
        if ((correction is None and change.replacement_notional)
                or (correction is not None and (correction.get("open_quantity_delta") != 0
                    or _decimal(correction["notional_delta_twd"]) != change.replacement_notional
                    or not all(isfinite(correction[name]) for name in ("fee_delta_twd",
                        "commission_rebate_delta_twd", "realized_pnl_delta_twd"))))):
            raise ValueError("source replacement differs from known, quantity-neutral economics")
        order = intent["decision"]["intent"]
        position_id = intent["booking"]["position_id"]
        inventory_delta[position_id] = inventory_delta.get(position_id, 0) + (
            change.added_shares if order["action"] == "Buy" else -change.added_shares)
        legs = event.get("addition_orders") or []
        if (sum(leg["quantity"] for leg in legs) != change.added_shares
                or any(leg["order_id"] in expected_fills or type(leg["quantity"]) is not int
                       or leg["quantity"] <= 0 for leg in legs)
                or len(legs) != len({leg["order_id"] for leg in legs})):
            raise ValueError("source replacement must not post a new fill")
        expected_fills.update((leg["order_id"], leg["quantity"]) for leg in legs)
    for name in ("orders.jsonl", "fills.jsonl"):
        material = rows.get(name) or []
        if (len(material) != len(expected_fills)
                or {row["order_id"]: row["quantity"] for row in material} != expected_fills
                or any(row.get("market") != decision["market"] or row.get("simulation_only") is not True
                       or row.get("broker_first_accounting_contract") != CONTRACT for row in material)):
            raise ValueError("broker-first booking emitted a duplicate or incomplete financial posting")
    old_positions, new_positions = before.get("positions") or {}, after.get("positions") or {}
    for key in old_positions.keys() | new_positions.keys():
        old_shares = (old_positions.get(key) or {}).get("signed_shares", 0)
        new_shares = (new_positions.get(key) or {}).get("signed_shares", 0)
        if type(old_shares) is not int or type(new_shares) is not int or new_shares - old_shares != inventory_delta.get(key, 0):
            raise ValueError("inventory change does not match exact newly covered shares")
