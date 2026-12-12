from dataclasses import replace
from datetime import datetime, timedelta
import json
import sqlite3
import subprocess
from types import SimpleNamespace
import sys
import threading

import pytest

from stockagent.live import tw_stock_simulation_execution as execution
from stockagent.live.tw_stock_simulation_execution import (
    BROKER_FILL, LOCAL_ODD_FILL, TAIPEI, ExecutionEvidenceError,
    ShioajiStockSimulationSession, StockSimulationIntent, StockSimulationJournal,
    account_fingerprint, odd_lot_residual_fill,
    legacy_inventory_cutover_gate,
)
from stockagent.live.tw_day_trade_broker_first import (
    LEDGER_FIELD, BrokerFirstDecision, LocalPaperResult, OfficialOpenClose, advance_broker_first_execution,
    load_official_open_close, project_broker_first_outcome, public_broker_first_outcome,
)
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine


NOW = datetime(2026, 9, 10, 9, 1, tzinfo=TAIPEI)
ACCOUNT = account_fingerprint("simulation-broker", "simulation-account")


def intent(**changes):
    return replace(StockSimulationIntent("signal:entry:2330", "test-mode", "2330",
                   NOW - timedelta(seconds=1), 2000, "Buy"), **changes)


@pytest.fixture
def journal(tmp_path, monkeypatch):
    monkeypatch.setenv("STOCKAGENT_SHIOAJI_SIMULATION_OWNER_DIR", str(tmp_path / "owner"))
    store = StockSimulationJournal(tmp_path / "sim.sqlite", account_key=ACCOUNT)
    store._test_sessions = []
    yield store
    for session in store._test_sessions:
        session.logout()
    store.close()


def claim(journal, order=None):
    order = order or intent()
    row = journal.prepare(order)
    journal.claim(order.key)
    return row


def deal(tag="S00001", **changes):
    return {"custom_field": tag, "trade_id": "broker-trade-1", "exchange_seq": "1",
            "broker_id": "simulation-broker", "account_id": "simulation-account",
            "code": "2330", "action": "Buy", "order_cond": "Cash", "order_lot": "Common",
            "price": 1000, "quantity": 1, "ts": NOW.timestamp()} | changes


def odd(**changes):
    return odd_lot_residual_fill(**(dict(position_id="carried-position-1", symbol="2330",
        signed_inventory=1500, shares=500, action="Sell", decision_at=NOW - timedelta(seconds=2),
        observed_at=NOW, quote_at=NOW - timedelta(seconds=1), bid=999, ask=1000,
        source="shioaji_bidask", regular_trade=True) | changes))


@pytest.mark.parametrize("quantity", [1, 500, 1500, True, 1.5, float("nan"), -1000, 0])
def test_no_non_board_lot_broker_order(quantity):
    with pytest.raises(ValueError):
        intent(shares=quantity).payload()


@pytest.mark.parametrize("changes", [dict(price_type="MKT", price="1000"),
    dict(price_type="MKT", order_type="ROD"), dict(action="Sell", order_cond="ShortSelling", daytrade_short=True),
    dict(price_type="LMT", price="1001"), dict(signal_at=NOW.replace(tzinfo=None))])
def test_invalid_broker_intent_cannot_be_prepared(journal, changes):
    with pytest.raises(ValueError):
        journal.prepare(intent(**changes))
    assert journal.status()["orders"] == []


def test_source_price_is_product_and_date_specific():
    assert intent(price_type="LMT", price="50.05", security_type="etf").payload()["price"] == "50.05"
    with pytest.raises(ValueError, match="tick"):
        intent(price_type="LMT", price="50.05", security_type="stock").payload()
    # Before 2005-03-01 a stock at 10.01 was not on the old 0.05 grid.
    with pytest.raises(ValueError, match="tick"):
        intent(price_type="LMT", price="10.01", signal_at=NOW.replace(year=2004)).payload()
    assert intent(price_type="LMT", price="9.99").payload()["price"] == "9.99"


def test_odd_residual_keeps_board_lots_and_exact_source_identity():
    receipt = odd()
    assert receipt["shares"] == 500
    assert receipt["price"] == "999"
    assert receipt["inventory_after"] == 1000
    assert receipt["fill_contract"] == LOCAL_ODD_FILL
    assert receipt["broker_confirmed"] is False
    short = odd(signed_inventory=-1500, action="Buy")
    assert short["price"] == "1000"
    assert short["inventory_after"] == -1000


@pytest.mark.parametrize("changes", [dict(signed_inventory=1000), dict(signed_inventory=0),
    dict(shares=501), dict(shares=1000), dict(shares=1500), dict(action="Buy"),
    dict(signed_inventory=1500.5), dict(regular_trade=False), dict(bid=1001),
    dict(quote_at=NOW + timedelta(seconds=1)), dict(quote_at=NOW - timedelta(minutes=1)),
    dict(quote_at=NOW - timedelta(seconds=2)), dict(bid=1005, ask=1000),
    dict(observed_at=NOW.replace(hour=13, minute=25)), dict(source=""),
    dict(security_type="warrant"), dict(position_id="")])
def test_local_exception_never_becomes_general_fallback(changes):
    with pytest.raises((ValueError, ExecutionEvidenceError)):
        odd(**changes)


def test_acknowledgement_cannot_create_any_fill(journal):
    row = claim(journal)
    assert journal.order_ack(tag=row["tag"], trade_id="broker-trade-1", account_key=ACCOUNT,
                             symbol="2330", action="Buy")
    assert journal.receipts() == []
    assert journal.status()["orders"][0]["state"] == "submitted"
    with pytest.raises(ExecutionEvidenceError, match="already claimed"):
        journal.claim(intent().key)


def test_deal_before_ack_duplicates_and_restart_are_idempotent(tmp_path):
    path = tmp_path / "sim.sqlite"
    journal = StockSimulationJournal(path, account_key=ACCOUNT)
    row = claim(journal)
    assert journal.stock_deal(deal(row["tag"]), received_at=NOW)
    assert not journal.stock_deal(deal(row["tag"]), received_at=NOW + timedelta(seconds=1))
    assert journal.status()["orders"][0]["state"] == "partially_filled"
    journal.close()
    journal = StockSimulationJournal(path, account_key=ACCOUNT)
    assert not journal.stock_deal(deal(row["tag"]), received_at=NOW)
    assert journal.stock_deal(deal(row["tag"], exchange_seq="2"), received_at=NOW)
    assert journal.order_ack(tag=row["tag"], trade_id="broker-trade-1", account_key=ACCOUNT,
                             symbol="2330", action="Buy")
    receipts = journal.receipts()
    assert len(receipts) == 2
    assert sum(r["shares"] for r in receipts) == 2000
    assert all(r["fill_contract"] == BROKER_FILL and r["broker_confirmed"] for r in receipts)
    assert journal.receipts(after_sequence=receipts[0]["sequence"]) == receipts[1:]
    assert journal.status()["orders"][0]["state"] == "filled"
    journal.close()


def test_broker_simulation_uses_reported_deals_without_local_capacity_limit(journal):
    # Shioaji simulation owns fill decisions. Local L1 depth and completed-minute
    # volume are deliberately absent from the broker order/receipt contract.
    large = intent(shares=200_000)
    row = claim(journal, large)
    assert journal.stock_deal(deal(row["tag"], quantity=1), received_at=NOW)
    assert journal.status()["orders"][0]["filled_shares"] == 1_000
    assert journal.status()["orders"][0]["state"] == "partially_filled"
    assert journal.stock_deal(
        deal(row["tag"], quantity=199, exchange_seq="2"), received_at=NOW
    )
    assert journal.status()["orders"][0]["filled_shares"] == 200_000
    assert journal.status()["orders"][0]["state"] == "filled"
    assert sum(receipt["shares"] for receipt in journal.receipts()) == 200_000
    assert all(receipt["broker_confirmed"] for receipt in journal.receipts())


def hybrid_decision(*, at=NOW, phase="entry", key="hybrid", shares=3000, action="Buy",
                    price_type="MKT", order_type="IOC", **changes):
    price = "995" if price_type == "LMT" else "0"
    order = intent(key=key, signal_at=at - timedelta(seconds=1), shares=shares, action=action,
                   price_type=price_type, order_type=order_type, price=price, **changes)
    return BrokerFirstDecision(order, phase, at + timedelta(seconds=2), at + timedelta(seconds=4))


@pytest.mark.parametrize("receipt_delay", [timedelta(seconds=1), timedelta(days=1)],
                         ids=["intraday", "next-session-same-original-deal"])
def test_broker_priority_projects_only_residual_and_accepts_late_deals(journal, receipt_delay):
    plan = hybrid_decision()
    row = claim(journal, plan.intent)
    assert journal.stock_deal(deal(row["tag"]), received_at=NOW)
    paper = LocalPaperResult(plan.intent.key, 3_000, "995", NOW, "causal_best_book")
    early = project_broker_first_outcome(journal, plan, observed_at=NOW, local=paper)
    assert early["broker_confirmed_shares"] == 1_000
    assert early["paper_fallback"] is None and early["status"] == "waiting_for_broker"
    cutoff = project_broker_first_outcome(journal, plan, observed_at=plan.report_by, local=paper)
    assert cutoff["status"] == "partial_broker_report_by_deadline"
    assert cutoff["paper_fallback"]["shares"] == cutoff["unresolved_broker_order_shares"] == 2_000
    assert cutoff["paper_fallback"]["broker_confirmed"] is False
    assert set(cutoff).isdisjoint({"account_id", "trade_id", "receipt_id", "order_id"})
    later = plan.report_by + receipt_delay
    assert not journal.stock_deal(deal(row["tag"]), received_at=later)
    assert journal.stock_deal(deal(row["tag"], exchange_seq="late", quantity=2, price=1005), received_at=later)
    result = project_broker_first_outcome(journal, plan, observed_at=later, local=paper)
    assert result["status"] == "broker_fully_confirmed"
    assert result["broker_confirmed_shares"] == 3_000 and result["late_broker_shares"] == 2_000
    assert float(result["broker_average_price"]) == pytest.approx(1003.33333333333)
    assert result["paper_fallback"] is None and result["unresolved_broker_order_shares"] == 0


@pytest.mark.parametrize("phase,hour,minute,kind,tif", [
    ("entry", 9, 1, "LMT", "ROD"), ("rebalance_exit", 9, 4, "LMT", "IOC"),
    ("passive_exit", 13, 20, "MKT", "IOC"), ("force_exit", 13, 24, "LMT", "ROD"),
    ("closing_auction", 13, 25, "MKT", "IOC"),
])
def test_broker_first_stage_rejects_wrong_order_type(phase, hour, minute, kind, tif):
    clock = NOW.replace(hour=hour, minute=minute, second=2)
    with pytest.raises(ValueError, match="requires"):
        hybrid_decision(at=clock, phase=phase, price_type=kind, order_type=tif).validate()


@pytest.mark.parametrize("phase,at,action,price_type,order_type,reference,price", [
    ("entry", NOW, "Buy", "MKT", "IOC", "opening", "985"),
    ("closing_auction", NOW.replace(hour=13, minute=25, second=2), "Sell", "LMT", "ROD", "closing", "995"),
])
def test_official_price_is_after_close_only_and_does_not_clear_unknown(
    journal, phase, at, action, price_type, order_type, reference, price
):
    plan = hybrid_decision(phase=phase, at=at, action=action, price_type=price_type, order_type=order_type)
    claim(journal, plan.intent)
    journal.unknown(plan.intent.key)
    same = OfficialOpenClose(NOW.date(), "2330", "985", "995", "twse", "a" * 64)
    before = project_broker_first_outcome(journal, plan, observed_at=at, official=same)
    assert before["paper_fallback"] is None and before["status"] == "broker_outcome_unknown"
    after = project_broker_first_outcome(journal, plan, observed_at=at.replace(hour=14), official=same)
    assert after["paper_fallback"]["reference"] == reference
    assert after["paper_fallback"]["price"] == price
    assert after["paper_fallback"]["modeled_at"] is None and after["paper_fallback"]["assumed_quantity"]
    assert after["unresolved_broker_order_shares"] == 3_000 and after["broker_confirmed_shares"] == 0
    assert journal.receipts() == []
    with pytest.raises(ExecutionEvidenceError, match="identity"):
        project_broker_first_outcome(journal, plan, observed_at=at.replace(hour=14),
            official=replace(same, session_date=NOW.date() - timedelta(days=1)))


def test_official_price_fallback_reuses_dated_report_and_rejects_reference_only(tmp_path):
    import json

    day = NOW.date()
    directory = tmp_path / "twse_daily_ohlcv"
    directory.mkdir()
    raw = {"date": day.strftime("%Y%m%d"), "stat": "OK", "tables": [{
        "fields": ["證券代號", "開盤價", "收盤價", "成交股數"],
        "data": [["2330", "985", "995", "2,000"], ["2317", "180", "185", "0"],
                 ["2454", "--", "1,000", "1.5"]]}]}
    (directory / f"{day}.json").write_text(json.dumps(raw), encoding="utf8")
    accepted = load_official_open_close(tmp_path, day=day, symbols={"2330", "2317", "2454"})
    assert set(accepted) == {"2330"}
    assert accepted["2330"].opening == "985" and accepted["2330"].closing == "995"
    assert len(accepted["2330"].source_sha256) == 64


def test_official_market_reports_are_independent_but_cannot_disagree_on_venue(tmp_path):
    import json

    day = NOW.date()
    fields = ["代號", "開盤", "收盤", "成交量"]

    def report(venue, symbols, *, session=day):
        path = tmp_path / f"{venue}_daily_ohlcv"
        path.mkdir(exist_ok=True)
        payload = {"date": session.strftime("%Y%m%d"), "stat": "ok", "tables": [{
            "fields": fields, "data": [[symbol, "19.5", "20", "10,000"] for symbol in symbols]}]}
        (path / f"{day}.json").write_text(json.dumps(payload), encoding="utf8")

    report("twse", ["1111", "2222"])
    report("tpex", ["2222", "3333"])
    accepted = load_official_open_close(tmp_path, day=day, symbols={"1111", "2222", "3333"})
    assert {symbol: item.venue for symbol, item in accepted.items()} == {"1111": "twse", "3333": "tpex"}
    report("twse", ["1111", "2222"], session=day - timedelta(days=1))
    accepted = load_official_open_close(tmp_path, day=day, symbols={"1111", "3333"})
    assert set(accepted) == {"3333"}


@pytest.mark.parametrize("phase,action", [("rebalance_entry", "Buy"), ("rebalance_exit", "Sell"),
                                          ("take_profit", "Sell"), ("stop_loss", "Sell")])
def test_session_open_close_does_not_recreate_intraday_decisions(journal, phase, action):
    plan = hybrid_decision(phase=phase, action=action)
    clock = NOW.replace(hour=14)
    prices = OfficialOpenClose(NOW.date(), "2330", "985", "995", "twse", "a" * 64)
    missing = project_broker_first_outcome(journal, plan, observed_at=clock, official=prices)
    assert missing["paper_fallback"] is None and missing["unpriced_shares"] == 3000
    result = LocalPaperResult(plan.intent.key, 1000, "990", NOW, "observed_stock_trade")
    present = project_broker_first_outcome(journal, plan, observed_at=clock, official=prices, local=result)
    assert present["paper_fallback"]["shares"] == 1000 and present["unpriced_shares"] == 2000


def _engine_with_admitted_signal(tmp_path, *, market="test-mode", clock=lambda: NOW):
    from test_tw_day_trade_simulation import _spec

    engine = TwDayTradeSimulationEngine(tmp_path / "paper", publication_clock=clock,
                                       allow_research_commit_repair=True)
    spec = replace(_spec(tmp_path), market=market)
    engine._mode(spec).update(session_date=NOW.date().isoformat(), signal_id="accepted-signal")
    engine.state["enabled_markets"] = [market]
    engine._persist(clock())
    return engine, spec


def _booked_entry_terms(market, *, side="long", key="position-1"):
    return dict(position_id=key, opening=True, reason="entry", order_type="MKT", position={
        "position_id": key, "market": market, "session_date": NOW.date().isoformat(),
        "symbol": "2330", "side": side, "lot_size": 1000, "target_weight": 0.2,
        "buy_fee_rate": 0.001, "sell_fee_rate": 0.0025, "commission_rebate_rate": 0.0003,
        "upper_limit": 1090, "lower_limit": 900, "take_profit_price": 1085,
        "stop_trigger_price": 905,
    })


def test_official_book_replaces_late_entry_notional_and_fees_after_partial_exit(journal, tmp_path):
    from stockagent.live.tw_day_trade_hybrid_accounting import CURSORS

    now = [NOW]
    engine, spec = _engine_with_admitted_signal(tmp_path, clock=lambda: now[0])
    market = spec.market
    entry = hybrid_decision()
    key = entry.intent.key
    account = _booked_entry_terms(market)
    instance = dict(journal=journal, keys=[key])
    local = LocalPaperResult(key, 3_000, "995", NOW, "fenced_quote")
    engine.admit_broker_first_intents(market, now=NOW, journal=journal,
                                    candidates=[(entry, "accepted-signal", local, account)])
    wire = journal.reserve_broker_first_route(entry.intent, phase=entry.phase, send_by=entry.send_by, report_by=entry.report_by)
    row = claim(journal, wire)
    assert journal.stock_deal(deal(row["tag"]), received_at=NOW)
    engine.reconcile_broker_first_intents(market, now=NOW, **instance)
    assert engine.apply_broker_first_bookings(market, keys=[key], now=NOW) == 0
    now[0] = entry.report_by
    engine.reconcile_broker_first_intents(market, now=now[0], **instance)
    assert engine.apply_broker_first_bookings(market, keys=[key], now=now[0]) == 1
    mode = engine.state["modes"][market]
    position = mode["positions"][account["position_id"]]
    assert position["signed_shares"] == 3000
    assert position["entry_price"] == pytest.approx(2_990_000 / 3000)
    assert mode[CURSORS][key]["paper_shares"] == 2000
    now[0] += timedelta(seconds=1)
    exit = hybrid_decision(at=now[0], phase="rebalance_exit", key="book-exit", action="Sell", shares=1000)
    locals = [(exit, "accepted-signal", LocalPaperResult(exit.intent.key, 1000, "1020", now[0], "fenced_quote"),
               dict(position_id=account["position_id"], opening=False, reason="next_signal_inventory_delta", order_type="MKT"))]
    engine.admit_broker_first_intents(market, now=now[0], journal=journal, candidates=locals)
    now[0] = exit.report_by
    engine.reconcile_broker_first_intents(market, now=now[0], journal=journal, keys=[exit.intent.key])
    assert engine.apply_broker_first_bookings(market, keys=[exit.intent.key], now=now[0]) == 1
    assert position["signed_shares"] == 2000
    before_pnl = position["realized_net_pnl_twd"]
    trails = {path: path.read_bytes() for path in (engine.fills_path, engine.orders_path)}
    now[0] += timedelta(seconds=1)
    late = deal(row["tag"], exchange_seq="late", quantity=2, price=1005)
    assert journal.stock_deal(late, received_at=now[0])
    assert not journal.stock_deal(late, received_at=now[0])
    engine.reconcile_broker_first_intents(market, now=now[0], **instance)
    assert engine.apply_broker_first_bookings(market, keys=[key], now=now[0]) == 1
    assert engine.apply_broker_first_bookings(market, keys=[key], now=now[0]) == 0
    assert position["signed_shares"] == 2000 and position["filled_shares"] == 3000
    assert position["entry_price"] == pytest.approx(3_010_000 / 3000)
    assert position["realized_net_pnl_twd"] == pytest.approx(before_pnl - (20_000 * 1.0007) / 3)
    assert position["remaining_entry_fee_twd"] == pytest.approx(3_010_000 * 0.0007 * 2 / 3)
    assert mode[CURSORS][key]["paper_shares"] == 0
    assert all(path.read_bytes() == contents for path, contents in trails.items())


def test_native_recovery_advances_unposted_booking_without_a_broker_login(tmp_path):
    engine, spec = _engine_with_admitted_signal(tmp_path)
    owned = StockSimulationJournal(engine.state_dir / execution.BROKER_JOURNAL_NAME, account_key=ACCOUNT)
    plan = hybrid_decision(shares=1000)
    key = plan.intent.key
    try:
        engine.admit_broker_first_intents(spec.market, now=NOW, journal=owned,
            candidates=[(plan, "accepted-signal", None, _booked_entry_terms(spec.market))])
        wire = owned.reserve_broker_first_route(plan.intent, phase=plan.phase, send_by=plan.send_by, report_by=plan.report_by)
        assert owned.stock_deal(deal(claim(owned, wire)["tag"]), received_at=NOW)
        engine.reconcile_broker_first_intents(spec.market, now=NOW, journal=owned, keys=[key])
    finally:
        owned.close()
    engine = TwDayTradeSimulationEngine(engine.state_dir, publication_clock=lambda: NOW,
                                        allow_research_commit_repair=True)
    assert engine.recover_retained_broker_first_receipts(now=NOW) == 1
    assert engine.recover_retained_broker_first_receipts(now=NOW) == 0
    assert engine.state["modes"][spec.market]["positions"]["position-1"]["signed_shares"] == 1000
    assert len(engine.fills_path.read_text().splitlines()) == 1


def test_terminal_auction_preserves_actual_and_paper_legs_and_replaces_late_exit(journal, tmp_path):
    from stockagent.live.tw_day_trade_hybrid_accounting import CURSORS
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT

    now = [NOW]
    engine, spec = _engine_with_admitted_signal(tmp_path, clock=lambda: now[0])
    market = spec.market
    mode = engine.state["modes"][market]
    mode["terminal_close_contract"] = TERMINAL_CLOSE_UNLIMITED_CONTRACT
    engine._broker_first_owner = (NOW.date(), None, None)  # exercise native planning without a transport
    entry = hybrid_decision()
    engine.admit_broker_first_intents(market, now=NOW, journal=journal,
        candidates=[(entry, "accepted-signal", None, _booked_entry_terms(market))])
    wire = journal.reserve_broker_first_route(entry.intent, phase=entry.phase, send_by=entry.send_by, report_by=entry.report_by)
    journal.stock_deal(deal(claim(journal, wire)["tag"], quantity=3), received_at=NOW)
    engine.reconcile_broker_first_intents(market, now=NOW, journal=journal, keys=[entry.intent.key])
    engine.apply_broker_first_bookings(market, keys=[entry.intent.key], now=NOW)
    now[0] = NOW.replace(hour=13, minute=25, second=1)
    engine._submit_closing_auction_limits(market, mode, now[0])
    staged, _ = engine._broker_first_drafts.pop(market)
    ((key, draft),) = staged.items()
    auction = draft[0]
    assert auction.intent.price_type == "LMT" and auction.intent.order_type == "ROD"
    assert auction.intent.action == "Sell" and auction.intent.shares == 3000
    engine.admit_broker_first_intents(market, now=now[0], journal=journal, candidates=[draft])
    wire = journal.reserve_broker_first_route(auction.intent, phase=auction.phase,
                                             send_by=auction.send_by, report_by=auction.report_by)
    tag = claim(journal, wire)["tag"]
    now[0] = NOW.replace(hour=13, minute=30)
    assert journal.stock_deal(deal(tag, trade_id="auction", action="Sell", price=1025,
                                  ts=now[0].timestamp()), received_at=now[0])
    official = {"2330": {"session_close_evidence": {"source": "twse_official_daily_close",
        "source_sha256": "a" * 64, "session_date": NOW.date().isoformat(),
        "price": 1020, "price_basis": "official_session_close"}}}
    engine._settle_unlimited_close(market, mode, official, now[0])
    pending = mode["positions"]["position-1"]
    assert pending["signed_shares"] == 3000
    assert pending["closing_auction_order_status"] == "waiting_broker_first_reconciliation"
    assert len(engine.fills_path.read_text().splitlines()) == 1
    _, local = engine._broker_first_drafts.pop(market)
    now[0] = auction.report_by
    engine.reconcile_broker_first_intents(market, now=now[0], journal=journal, keys=[key], local_candidates=local)
    assert engine.apply_broker_first_bookings(market, keys=[key], now=now[0]) == 1
    assert pending["signed_shares"] == 0 and mode[CURSORS][key]["paper_shares"] == 2000
    source = engine.fills_path.read_bytes()
    added = [json.loads(line) for line in source.splitlines()[1:]]
    assert [(row["quantity"], row["price"]) for row in added] == [(1000, 1025), (2000, 1020)]
    assert added[-1]["terminal_close_receipt"]["broker_fill"] is False
    assert added[-1]["recorded_at"] == auction.report_by.isoformat()
    before = pending["realized_net_pnl_twd"]
    now[0] += timedelta(seconds=1)
    assert journal.stock_deal(deal(tag, trade_id="auction", exchange_seq="late", action="Sell", price=1030,
        ts=NOW.replace(hour=13, minute=30).timestamp(), quantity=2), received_at=now[0])
    engine.reconcile_broker_first_intents(market, now=now[0], journal=journal, keys=[key])
    assert engine.apply_broker_first_bookings(market, keys=[key], now=now[0]) == 1
    assert engine.fills_path.read_bytes() == source
    assert pending["signed_shares"] == 0 and pending["realized_net_pnl_twd"] == pytest.approx(before + 20_000 * (1 - 0.0022))
    assert mode[CURSORS][key]["paper_shares"] == 0


def test_research_terminal_charges_only_paper_remainder_and_refunds_only_replaced_cost(journal, tmp_path):
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT
    from test_day_trade_research_close import _source_verified_close_fixture

    now = [NOW.replace(month=8, day=13)]
    engine, spec = _engine_with_admitted_signal(tmp_path, clock=lambda: now[0])
    market = spec.market
    mode = engine.state["modes"][market]
    day = now[0].date().isoformat()
    mode.update(session_date=day, terminal_close_contract=TERMINAL_CLOSE_UNLIMITED_CONTRACT,
                research_short_limit_up_close_penalty_rate=0.07)
    engine._broker_first_owner = (now[0].date(), None, None)
    start = hybrid_decision(at=now[0], action="Sell", daytrade_short=True)
    terms = _booked_entry_terms(market, side="short")
    terms["position"].update(session_date=day, upper_limit=1100.0)
    engine.admit_broker_first_intents(market, now=now[0], journal=journal,
                                    candidates=[(start, "accepted-signal", None, terms)])
    wire = journal.reserve_broker_first_route(start.intent, phase=start.phase, send_by=start.send_by, report_by=start.report_by)
    journal.stock_deal(deal(claim(journal, wire)["tag"], action="Sell", quantity=3, ts=now[0].timestamp()), received_at=now[0])
    engine.reconcile_broker_first_intents(market, now=now[0], journal=journal, keys=[start.intent.key])
    engine.apply_broker_first_bookings(market, keys=[start.intent.key], now=now[0])
    now[0] = now[0].replace(hour=13, minute=25, second=1)
    engine._submit_closing_auction_limits(market, mode, now[0])
    drafts, _ = engine._broker_first_drafts.pop(market)
    ((key, staged),) = drafts.items()
    close = staged[0]
    engine.admit_broker_first_intents(market, now=now[0], journal=journal, candidates=[staged])
    wire = journal.reserve_broker_first_route(close.intent, phase=close.phase, send_by=close.send_by, report_by=close.report_by)
    tag = claim(journal, wire)["tag"]
    matched = now[0].replace(minute=30, second=0)
    journal.stock_deal(deal(tag, trade_id="close", action="Buy", price=1100, ts=matched.timestamp()), received_at=matched)
    source_fixture, context, _, _ = _source_verified_close_fixture(tmp_path)
    proof = source_fixture["research_close_expense"]
    quote = {"2330": {"session_close_evidence": proof["official_close_evidence"],
        "research_terminal_source_context": context,
        "research_closing_minute_evidence": proof["closing_capacity_evidence"]}}
    now[0] = close.report_by
    engine._settle_unlimited_close(market, mode, quote, now[0])
    _, locals = engine._broker_first_drafts.pop(market)
    assert set(locals) == {key}
    engine.reconcile_broker_first_intents(market, now=now[0], journal=journal, keys=[key], local_candidates=locals)
    assert engine.apply_broker_first_bookings(market, keys=[key], now=now[0]) == 1
    position = mode["positions"]["position-1"]
    assert position["signed_shares"] == 0
    assert mode["cumulative_research_close_expense_twd"] == pytest.approx(77_000)
    pnl = position["realized_net_pnl_twd"]
    fills = engine.fills_path.read_bytes()
    assert json.loads(fills.splitlines()[-1])["research_close_expense"]["cost"]["source_covered_shares"] == 1000
    now[0] += timedelta(seconds=1)
    journal.stock_deal(deal(tag, trade_id="close", exchange_seq="late", action="Buy", price=1100,
                            quantity=2, ts=matched.timestamp()), received_at=now[0])
    engine.reconcile_broker_first_intents(market, now=now[0], journal=journal, keys=[key])
    assert engine.apply_broker_first_bookings(market, keys=[key], now=now[0]) == 1
    assert engine.fills_path.read_bytes() == fills and position["signed_shares"] == 0
    assert mode["cumulative_research_close_expense_twd"] == pytest.approx(0.0)
    assert position["realized_net_pnl_twd"] == pytest.approx(pnl + 77_000)


@pytest.mark.parametrize("crash_phase", ["broker_first_decided", "events.jsonl", "broker_first_checkpoint"])
def test_financial_commit_restart_replaces_same_intent_evidence_without_appending_a_fill(
    journal, tmp_path, crash_phase,
):
    from stockagent.live import paper_mode_commit as commit

    now = [NOW]
    engine, spec = _engine_with_admitted_signal(tmp_path, clock=lambda: now[0])
    plan = hybrid_decision()
    candidate = LocalPaperResult(plan.intent.key, 3000, "995", NOW, "causal_paper_source")
    request = [(plan, "accepted-signal", candidate)]
    assert engine.admit_broker_first_intents(spec.market, journal=journal, candidates=request, now=NOW) == 1
    assert engine.admit_broker_first_intents(spec.market, journal=journal, candidates=request, now=NOW) == 0
    assert journal.status()["orders"] == [] and journal.receipts() == []
    wire = journal.reserve_broker_first_route(plan.intent, phase=plan.phase, send_by=plan.send_by, report_by=plan.report_by)
    row = claim(journal, wire)
    journal.stock_deal(deal(row["tag"]), received_at=NOW)
    now[0] = plan.report_by
    args = dict(journal=journal, keys=[plan.intent.key])
    assert engine.reconcile_broker_first_intents(spec.market, **args, now=now[0]) == 1
    prior = engine.state["modes"][spec.market][LEDGER_FIELD]["intents"][plan.intent.key]["outcome"]
    assert prior["broker_confirmed_shares"] == 1000 and prior["paper_fallback"]["shares"] == 2000
    now[0] += timedelta(seconds=1)
    journal.stock_deal(deal(row["tag"], exchange_seq="late", quantity=2), received_at=now[0])

    def interrupt(phase):
        if phase == crash_phase:
            raise OSError("test interruption")

    engine._on_durable_progress = interrupt
    with pytest.raises(OSError, match="test interruption"):
        engine.reconcile_broker_first_intents(spec.market, **args, now=now[0])
    assert commit.pending(engine.state_dir)["broker_first_execution"] is True
    restarted = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True,
                                           publication_clock=lambda: now[0])
    assert restarted.recover_mode_financial_commit() is True
    assert restarted.recover_mode_financial_commit() is False
    result = restarted.state["modes"][spec.market][LEDGER_FIELD]["intents"][plan.intent.key]["outcome"]
    assert result["broker_confirmed_shares"] == 3000 and result["late_broker_shares"] == 2000
    assert result["paper_fallback"] is None and result["unresolved_broker_order_shares"] == 0
    assert result["effective_notional_twd"] == "3000000" and prior["effective_notional_twd"] == "2990000"
    assert not restarted.fills_path.exists()
    assert not restarted.orders_path.exists()
    rows = [json.loads(line) for line in restarted.events_path.read_bytes().splitlines()]
    assert [e["event"] for e in rows if e.get("intent_id")] == ["broker_first_intent_admitted"] + [
        "broker_first_outcome_replaced"] * 2
    assert not any("record" in event or "broker_average_price" in json.dumps(event) for event in rows)
    assert restarted.reconcile_broker_first_intents(spec.market, **args, now=now[0]) == 0


def test_snapshot_cannot_send_uncommitted_or_replay_intent(journal, tmp_path):
    engine, spec = _engine_with_admitted_signal(tmp_path)
    plan = hybrid_decision()
    with pytest.raises(ValueError, match="uncommitted intent"):
        engine.reconcile_broker_first_intents(spec.market, journal=journal, now=NOW, keys=[plan.intent.key])
    mode = engine.state["modes"][spec.market]
    mode["counterfactual_open_replay"] = True
    with pytest.raises(ValueError, match="current-session native"):
        engine.admit_broker_first_intents(spec.market, journal=journal,
            candidates=[(plan, "accepted-signal", None)], now=NOW)
    mode.pop("counterfactual_open_replay")
    with pytest.raises(ValueError, match="current immutable mode"):
        engine.admit_broker_first_intents(spec.market, journal=journal,
            candidates=[(plan, "older-signal", None)], now=NOW)
    with pytest.raises(PermissionError, match="single native"):
        read_only = TwDayTradeSimulationEngine(engine.state_dir)
        read_only.admit_broker_first_intents(spec.market, journal=journal, candidates=[], now=NOW)
    assert not journal.status()["orders"] and not journal.receipts()


def test_new_mode_revision_does_not_transmit_old_unused_intent(journal, shared_quote, tmp_path, monkeypatch):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    engine, spec = _engine_with_admitted_signal(tmp_path, clock=lambda: clock[0])
    plan = hybrid_decision(key="superseded-before-send")
    candidate = LocalPaperResult(plan.intent.key, 3000, "995", NOW, "causal_source")
    assert engine.admit_broker_first_intents(spec.market, journal=journal,
        candidates=[(plan, "accepted-signal", candidate)], now=clock[0]) == 1
    engine.state["modes"][spec.market]["signal_id"] = "new-signal"
    assert engine.reconcile_broker_first_intents(spec.market, journal=journal, keys=[plan.intent.key],
        session=session, now=clock[0]) == 1
    outcome = engine.state["modes"][spec.market][LEDGER_FIELD]["intents"][plan.intent.key]["outcome"]
    assert outcome["status"] == "decision_superseded_before_send" and outcome["paper_fallback"] is None
    assert not shared_quote.submissions and not journal.status()["orders"]


def test_execution_checkpoint_requires_original_account_journal(journal, tmp_path):
    engine, spec = _engine_with_admitted_signal(tmp_path)
    plan = hybrid_decision()
    assert engine.admit_broker_first_intents(spec.market, journal=journal,
        candidates=[(plan, "accepted-signal", None)], now=NOW) == 1
    another = StockSimulationJournal(tmp_path / "another.sqlite", account_key=journal.account_key)
    try:
        with pytest.raises(ExecutionEvidenceError, match="journal disagree"):
            engine.reconcile_broker_first_intents(spec.market, journal=another, now=NOW, keys=[plan.intent.key])
    finally:
        another.close()


def test_native_startup_projects_already_durable_reports_without_creating_a_simulation_client(tmp_path):
    engine, spec = _engine_with_admitted_signal(tmp_path)
    path = engine.state_dir / execution.BROKER_JOURNAL_NAME
    owned = StockSimulationJournal(path, account_key=ACCOUNT)
    plan = hybrid_decision(key="native-restart", shares=1000)
    try:
        assert engine.admit_broker_first_intents(spec.market, journal=owned,
            candidates=[(plan, "accepted-signal", None)], now=NOW) == 1
        wire = owned.reserve_broker_first_route(plan.intent, phase=plan.phase, send_by=plan.send_by, report_by=plan.report_by)
        row = claim(owned, wire)
        assert owned.stock_deal(deal(row["tag"]), received_at=NOW)
    finally:
        owned.close()
    source = path.read_bytes()
    native = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True,
                                        publication_clock=lambda: NOW)
    assert native.recover_mode_financial_commit() is False
    assert native.recover_retained_broker_first_receipts(now=NOW) == 1
    assert native.recover_retained_broker_first_receipts(now=NOW) == 0
    result = native.state["modes"][spec.market][LEDGER_FIELD]["intents"][plan.intent.key]["outcome"]
    assert result["broker_confirmed_shares"] == 1000 and result["paper_fallback"] is None
    assert source == path.read_bytes()
    assert not native.fills_path.exists() and not native.orders_path.exists()


def test_native_startup_real_process_exit_after_event_fsync_recovers_once(tmp_path):
    from pathlib import Path
    from stockagent.live import paper_mode_commit

    engine, spec = _engine_with_admitted_signal(tmp_path)
    path = engine.state_dir / execution.BROKER_JOURNAL_NAME
    owned = StockSimulationJournal(path, account_key=ACCOUNT)
    plan = hybrid_decision(key="process-crash-native", shares=1000)
    try:
        engine.admit_broker_first_intents(spec.market, journal=owned, candidates=[(plan, "accepted-signal", None)], now=NOW)
        wire = owned.reserve_broker_first_route(plan.intent, phase=plan.phase, send_by=plan.send_by, report_by=plan.report_by)
        row = claim(owned, wire)
        owned.stock_deal(deal(row["tag"]), received_at=NOW)
    finally:
        owned.close()
    code = '''
from datetime import datetime
from pathlib import Path
import os, sys
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
now = datetime.fromisoformat(sys.argv[2])
engine = TwDayTradeSimulationEngine(Path(sys.argv[1]), allow_research_commit_repair=True,
                                   publication_clock=lambda: now)
engine._on_durable_progress = lambda stage: os._exit(83) if stage == "events.jsonl" else None
engine.recover_retained_broker_first_receipts(now=now)
raise AssertionError("crash boundary not reached")
'''
    child = subprocess.run([sys.executable, "-B", "-c", code, str(engine.state_dir), NOW.isoformat()],
        cwd=Path(__file__).resolve().parents[1], capture_output=True, timeout=30)
    assert child.returncode == 83, child.stderr.decode()
    assert paper_mode_commit.pending(engine.state_dir)["broker_first_execution"] is True
    bytes_after_crash = engine.events_path.read_bytes()
    restored = TwDayTradeSimulationEngine(engine.state_dir, allow_research_commit_repair=True,
                                          publication_clock=lambda: NOW)
    assert restored.recover_mode_financial_commit() is True
    assert restored.recover_retained_broker_first_receipts(now=NOW) == 0
    assert restored.events_path.read_bytes() == bytes_after_crash
    assert restored.state["modes"][spec.market][LEDGER_FIELD]["intents"][plan.intent.key]["outcome"]["broker_confirmed_shares"] == 1000


def test_cutover_independently_blocks_unresolved_native_order_in_flat_paper_mode(tmp_path):
    from stockagent.live.tw_day_trade_broker_first import cutover_broker_first_proof

    engine, spec = _engine_with_admitted_signal(tmp_path)
    path = engine.state_dir / execution.BROKER_JOURNAL_NAME
    owned = StockSimulationJournal(path, account_key=ACCOUNT)
    plan = hybrid_decision(key="cannot-cut-over", shares=1000)
    try:
        engine.admit_broker_first_intents(spec.market, journal=owned,
            candidates=[(plan, "accepted-signal", None)], now=NOW)
        wire = owned.reserve_broker_first_route(plan.intent, phase=plan.phase, send_by=plan.send_by, report_by=plan.report_by)
        row = claim(owned, wire)
        owned.unknown(plan.intent.key)
        assert engine.state["modes"][spec.market]["open_position_count"] == 0
        with pytest.raises(ValueError, match="exposure or unresolved"):
            cutover_broker_first_proof(engine.state["modes"], engine.state_dir)
        owned.order_ack(tag=row["tag"], trade_id="cancelled-no-deal", account_key=ACCOUNT, symbol="2330", action="Buy")
        owned.order_cancelled(tag=row["tag"], cancelled_lots=1)
        with pytest.raises(ValueError, match="no reconciled terminal snapshot"):
            cutover_broker_first_proof(engine.state["modes"], engine.state_dir)
        engine.reconcile_broker_first_intents(spec.market, journal=owned, keys=[plan.intent.key], now=plan.report_by)
        proof = cutover_broker_first_proof(engine.state["modes"], engine.state_dir)
        assert proof["reconciled_intents"] == 1 and proof["unresolved_broker_orders"] == 0
    finally:
        owned.close()


def test_public_execution_uses_allowlist_and_validates_conservation(journal):
    from stockagent.live.tw_day_trade_dashboard import _safe_position, _signal_valuation_position, _overlay_broker_first_execution
    from stockagent.live.tw_day_trade_broker_first import LEDGER_CONTRACT

    plan = hybrid_decision()
    row = claim(journal, plan.intent)
    assert journal.stock_deal(deal(row["tag"]), received_at=NOW)
    identity = {"market": plan.intent.market, "symbol": "2330", "session_date": NOW.date().isoformat()}
    prices = OfficialOpenClose(NOW.date(), "2330", "985", "995", "twse", "a" * 64)
    outcome = project_broker_first_outcome(journal, plan, observed_at=NOW.replace(hour=14), official=prices)
    private = outcome | {"account_id": "must-not-leak", "order_id": "must-not-leak"}
    public = _safe_position(identity | {"broker_first_execution": private})["broker_first_execution"]
    assert _signal_valuation_position(identity | {"broker_first_execution": private})["broker_first_execution"] == public
    rows = {"rows": [identity | {"signal_id": "matching"}, identity | {"signal_id": "other"}]}
    state = {"modes": {plan.intent.market: {LEDGER_FIELD: {"contract": LEDGER_CONTRACT,
        "intents": {plan.intent.key: {"outcome": private, "signal_id": "matching"}}}}}}
    applied = _overlay_broker_first_execution(rows, state)
    assert applied["rows"][0]["broker_first_execution"] == public
    assert "broker_first_execution" not in applied["rows"][1] and "broker_first_execution" not in rows["rows"][0]
    assert public["broker_confirmed_shares"] == 1000 and public["unresolved_broker_order_shares"] == 2000
    assert public["paper_fallback_shares"] == 2000 and public["paper_fallback_basis"] == "official_open"
    assert set(public).isdisjoint({"broker_average_price", "paper_fallback", "source_sha256",
                                  "observed_at", "order_id", "account_id"})
    for invalid in ({"unpriced_shares": 1}, {"simulation_only": False}, {"symbol": "6688"},
                    {"status": "waiting_for_broker"}, {"status": "broker_fully_confirmed"},
                    {"paper_fallback": outcome["paper_fallback"] | {"reference": "closing"}}):
        assert public_broker_first_outcome(outcome | invalid, **identity) is None


def test_unknown_submission_blocks_same_key_and_disguised_retry_across_restart(tmp_path):
    path = tmp_path / "sim.sqlite"
    journal = StockSimulationJournal(path, account_key=ACCOUNT)
    row = claim(journal)
    journal.unknown(intent().key)
    journal.close()
    journal = StockSimulationJournal(path, account_key=ACCOUNT)
    with pytest.raises(ExecutionEvidenceError, match="already claimed"):
        journal.claim(intent().key)
    new = intent(key="a-new-key", symbol="2317")
    journal.prepare(new)
    with pytest.raises(ExecutionEvidenceError, match="unresolved"):
        journal.claim(new.key)
    # A genuine broker deal resolves the submission uncertainty; not a quote.
    assert journal.stock_deal(deal(row["tag"], quantity=2), received_at=NOW)
    journal.claim(new.key)
    journal.close()


@pytest.mark.parametrize("changes", [dict(code="2317"), dict(action="Sell"),
    dict(order_lot="IntradayOdd"), dict(order_cond="ShortSelling"), dict(exchange_seq=""),
    dict(price=1001), dict(quantity=3), dict(quantity=0.5), dict(ts=NOW.timestamp() + 1),
    dict(ts=NOW.timestamp() - 86400), dict(ts=float("nan")), dict(ts=None)])
def test_invalid_or_misattributed_deal_never_changes_quantity(journal, changes):
    row = claim(journal)
    with pytest.raises((ValueError, ExecutionEvidenceError)):
        journal.stock_deal(deal(row["tag"], **changes), received_at=NOW)
    assert journal.receipts() == []
    assert journal.status()["orders"][0]["filled_shares"] == 0


def test_conflicting_duplicate_does_not_silently_change_price(journal):
    row = claim(journal)
    journal.stock_deal(deal(row["tag"]), received_at=NOW)
    with pytest.raises(ExecutionEvidenceError, match="conflicting duplicate"):
        journal.stock_deal(deal(row["tag"], price=1005), received_at=NOW)
    assert len(journal.receipts()) == 1
    assert journal.receipts()[0]["price"] == "1000"


def test_account_and_intent_identity_are_not_exchangeable(journal, tmp_path):
    row = claim(journal)
    assert not journal.stock_deal(deal(row["tag"], account_id="another-account"), received_at=NOW)
    assert not journal.stock_deal(deal("OTHER1"), received_at=NOW)
    with pytest.raises(ExecutionEvidenceError, match="different intent"):
        journal.prepare(intent(shares=1000))
    with pytest.raises(ExecutionEvidenceError, match="account/schema"):
        StockSimulationJournal(journal.path, account_key="other")
    assert journal.receipts() == []


@pytest.fixture
def fake_sdk(monkeypatch):
    monkeypatch.setattr(execution, "_now", lambda: NOW)
    account = SimpleNamespace(account_type="S", broker_id="simulation-broker",
                              account_id="simulation-account", signed=True)
    contract = SimpleNamespace(code="2330", exchange="TSE", security_type="STK")
    info = SimpleNamespace(unit=1000, currency="TWD", update_date="2026-09-10",
                           trading_suspended=False, limit_up=1100, limit_down=900)

    class FakeAPI:
        def __init__(self, **kwargs):
            assert kwargs == {"simulation": True}
            self.submissions = []
            self.cancellations = []
            self.accounts = [account]
            self.on_place = lambda order: None
            self.on_cancel = lambda trade: None
            self.contracts = SimpleNamespace(get=lambda symbol: contract, info=lambda base: info)
            self.logins = 0
            self.logouts = 0
            self.subscriptions = 0
            self.status_updates = 0
            self.health = SimpleNamespace(state="Healthy", reasons=[])
            self.authenticated = False
            self.steps = []
            self.positions = []
            self.trades = []
        def set_order_callback(self, callback):
            if not self.authenticated:
                raise RuntimeError("Not authenticated")
            self.steps.append("callback")
            self.callback = callback
        def clear_order_callback(self):
            self.callback = None
        def login(self, **kwargs):
            assert kwargs["subscribe_trade"] is False
            assert kwargs["force_refresh"] is True
            self.logins += 1
            self.authenticated = True
            self.steps.append("login")
            return self.accounts
        def logout(self):
            self.logouts += 1
            self.authenticated = False
        def list_accounts(self):
            return self.accounts
        def subscribe_trade(self, account, timeout):
            assert account is self.accounts[0]
            assert timeout == 5000
            self.subscriptions += 1
            self.steps.append("subscribe")
            return True
        def trade_cache_health(self, account):
            assert account is self.accounts[0]
            return self.health
        def update_status(self, account, timeout):
            assert account is self.accounts[0] and timeout == 5000
            self.status_updates += 1
        def list_positions(self, *, account, unit, timeout):
            assert account is self.accounts[0] and unit == "Share" and timeout == 5000
            return self.positions
        def list_trades(self):
            return self.trades
        def place_order(self, contract, order, **kwargs):
            assert kwargs["timeout"] == 0
            self.submissions.append(order)
            self.on_place(order)
            # A Filled return by itself is deliberately insufficient.
            return SimpleNamespace(status=SimpleNamespace(status="Filled", deal_quantity=2))

        def cancel_order(self, trade, **kwargs):
            assert kwargs == {"timeout": 0}
            self.cancellations.append(trade)
            self.on_cancel(trade)
            # A Cancelled return by itself is deliberately insufficient.
            return SimpleNamespace(status=SimpleNamespace(status="Cancelled"))

    sdk = SimpleNamespace(Shioaji=FakeAPI, StockOrder=lambda **kwargs: SimpleNamespace(**kwargs),
        Action=SimpleNamespace(Buy="Buy", Sell="Sell"),
        StockPriceType=SimpleNamespace(MKT="MKT", LMT="LMT"),
        OrderType=SimpleNamespace(IOC="IOC", ROD="ROD", FOK="FOK"),
        StockOrderLot=SimpleNamespace(Common="Common"),
        StockOrderCond=SimpleNamespace(Cash="Cash", MarginTrading="MarginTrading", ShortSelling="ShortSelling"),
        Unit=SimpleNamespace(Share="Share"))
    monkeypatch.setitem(sys.modules, "shioaji", sdk)
    return sdk, info


def logged_session(journal):
    session = ShioajiStockSimulationSession(journal)
    journal._test_sessions.append(session)
    session.login(api_key="fixture-key", secret_key="fixture-secret")
    return session


@pytest.fixture
def shared_quote(fake_sdk, monkeypatch):
    from stockagent.live import quote_provider
    api = fake_sdk[0].Shioaji(simulation=True)
    api.authenticated = True  # A previously logged-in quote owner.
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_SIMULATION_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_ORDER_OWNER", None)
    return api


def shared_session(journal):
    session = ShioajiStockSimulationSession.from_existing_quote_owner(journal)
    journal._test_sessions.append(session)
    return session


def arm_broker_first(journal, shared_quote, tmp_path, monkeypatch):
    from stockagent.live import market_status

    clock = [NOW.replace(hour=8, minute=45)]
    monkeypatch.setattr(execution, "_now", lambda: clock[0])
    monkeypatch.setattr(market_status, "tw_stock_day_decision",
        lambda *args, **kw: SimpleNamespace(is_session=True))
    session = shared_session(journal)
    proof = session.attest_broker_first_flat_session(public_root=tmp_path)
    assert proof["broker_flat_attested"] and not proof["broker_fill_verified"]
    assert shared_quote.logins == shared_quote.logouts == 0
    clock[0] = NOW
    return session, clock


def test_native_owner_round_trip_all_eight_modes_uses_single_financial_ledger(
    tmp_path, shared_quote, monkeypatch,
):
    from scripts.run_tw_day_trade_simulation import _SessionBrokerFirstOwner
    monkeypatch.setenv("STOCKAGENT_SHIOAJI_SIMULATION_OWNER_DIR", str(tmp_path / "owner"))
    engine, spec = _engine_with_admitted_signal(tmp_path)
    markets = sorted(_SessionBrokerFirstOwner.MARKETS)
    engine.state["modes"].clear()
    engine.state["enabled_markets"] = markets
    for market in markets:
        engine._mode(replace(spec, market=market)).update(
            session_date=NOW.date().isoformat(), signal_id=f"signal-{market}")
    journal = StockSimulationJournal(engine.state_dir / execution.BROKER_JOURNAL_NAME, account_key=ACCOUNT)
    journal._test_sessions = []
    try:
        session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
        engine._publication_clock = lambda: clock[0]
        engine.configure_broker_first_execution(journal=journal, session=session, session_date=NOW.date())

        def emit(order):
            unique = str(len(shared_quote.submissions))
            shared_quote.callback("SDEAL", deal(order.custom_field, trade_id=f"owner-{unique}",
                action=order.action, quantity=order.quantity, ts=clock[0].timestamp()))

        shared_quote.on_place = emit
        for market in markets:
            mode = engine.state["modes"][market]
            template = _booked_entry_terms(market)["position"]
            assert engine._stage_broker_first_order(mode, template, phase="entry", quantity=2000,
                                                    now=clock[0], reason="entry", local_price=995, source="causal")
        assert engine.drive_broker_first_execution(now=clock[0]) == 8
        assert engine.drive_broker_first_execution(now=clock[0]) == 0
        assert len(shared_quote.submissions) == 8

        for hour, minute, phase in [(10, 1, "rebalance_exit"), (13, 25, "closing_auction")]:
            clock[0] = NOW.replace(hour=hour, minute=minute, second=1)
            for market in markets:
                mode = engine.state["modes"][market]
                position = mode["positions"]["position-1"]
                if phase == "closing_auction":
                    engine._submit_closing_auction_limits(market, mode, clock[0])
                else:
                    assert position["signed_shares"] == 2000
                    assert engine._stage_broker_first_order(mode, position, phase=phase, quantity=1000,
                        now=clock[0], reason="next_signal_inventory_delta", local_price=995, source="causal")
            if phase == "closing_auction":
                shared_quote.on_place = lambda order: None  # no deal until the auction; call itself succeeds
                assert engine.drive_broker_first_execution(now=clock[0]) == 0
                assert len(shared_quote.submissions) == 24
                clock[0] = NOW.replace(hour=13, minute=30)
                for index, order in enumerate(shared_quote.submissions[-8:]):
                    shared_quote.callback("SDEAL", deal(order.custom_field, trade_id=f"final-{index}",
                        action=order.action, quantity=order.quantity, ts=clock[0].timestamp()))
            assert engine.drive_broker_first_execution(now=clock[0]) == 8
        fills = [json.loads(line) for line in engine.fills_path.read_text().splitlines()]
        assert len(fills) == len(shared_quote.submissions) == 24
        assert {row["market"] for row in fills} == set(markets)
        assert {row["purpose"] for row in fills} == {"entry", "next_signal_inventory_delta", "13_30_closing_auction_fill"}
        assert all(row["paper_estimated_shares"] == 0 for row in fills)
        assert all(mode["positions"]["position-1"]["signed_shares"] == 0 for mode in engine.state["modes"].values())
        assert journal.broker_first_inventory() == {}
        assert shared_quote.logins == shared_quote.logouts == 0
    finally:
        for session in journal._test_sessions:
            session.logout()
        journal.close()


def test_broker_first_full_phase_cycle_uses_only_shared_simulated_deals(
    journal, shared_quote, tmp_path, monkeypatch,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    stages = [
        ("entry", 9, 1, "Buy", 6_000, "MKT", "IOC"),
        ("rebalance_entry", 9, 5, "Buy", 1_000, "MKT", "IOC"),
        ("rebalance_exit", 9, 10, "Sell", 1_000, "MKT", "IOC"),
        ("take_profit", 10, 2, "Sell", 1_000, "LMT", "IOC"),
        ("stop_loss", 11, 2, "Sell", 1_000, "MKT", "IOC"),
        ("passive_exit", 13, 20, "Sell", 1_000, "LMT", "ROD"),
        ("force_exit", 13, 24, "Sell", 1_000, "MKT", "IOC"),
        ("closing_auction", 13, 25, "Sell", 2_000, "LMT", "ROD"),
    ]
    for index, (phase, hour, minute, action, shares, typ, tif) in enumerate(stages):
        clock[0] = NOW.replace(hour=hour, minute=minute, second=2)
        plan = hybrid_decision(key=phase, phase=phase, at=clock[0], shares=shares,
                               action=action, price_type=typ, order_type=tif)

        def emit(order):
            shared_quote.callback("SDEAL", deal(order.custom_field,
                trade_id=f"native-{index}", exchange_seq=str(index + 1),
                quantity=order.quantity, action=order.action, ts=clock[0].timestamp()))

        shared_quote.on_place = emit if phase != "closing_auction" else lambda order: None
        assert session.submit_broker_first(plan)
        assert not session.submit_broker_first(plan)
        if phase == "closing_auction":
            wait = project_broker_first_outcome(journal, plan, observed_at=clock[0])
            assert wait["status"] == "waiting_for_broker"
            clock[0] = NOW.replace(hour=13, minute=30)
            emit(shared_quote.submissions[-1])
            session.drain()
        status = project_broker_first_outcome(journal, plan, observed_at=clock[0])
        assert status["broker_confirmed_shares"] == shares and status["paper_fallback"] is None
    assert journal.broker_first_inventory() == {}
    assert len(shared_quote.submissions) == len(stages)
    assert shared_quote.logins == shared_quote.logouts == 0


def _stock_order_report(api, order, *, trade_id, operation="New", cancelled=0):
    api.callback("SORDER", {"order": {"custom_field": order.custom_field, "id": trade_id,
        "action": order.action, "account": {"broker_id": order.account.broker_id,
        "account_id": order.account.account_id}}, "contract": {"code": "2330"},
        "operation": {"op_type": operation, "op_code": "00"}, "status": {"cancel_quantity": cancelled}})


def test_passive_cancel_does_not_unlock_force_order_without_an_attributed_terminal_report(
    journal, shared_quote, tmp_path, monkeypatch,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    opening = hybrid_decision(key="first", shares=2_000)
    shared_quote.on_place = lambda order: shared_quote.callback("SDEAL", deal(order.custom_field,
        action=order.action, quantity=order.quantity, ts=clock[0].timestamp()))
    assert session.submit_broker_first(opening)
    clock[0] = NOW.replace(hour=13, minute=20, second=2)
    original = hybrid_decision(key="passive", phase="passive_exit", at=clock[0], action="Sell",
                               shares=2_000, price_type="LMT", order_type="ROD")

    def original_accepted(order):
        handle = SimpleNamespace(order=SimpleNamespace(**vars(order), id="passive-1"),
            contract=SimpleNamespace(code="2330"), status=SimpleNamespace(status="Submitted"))
        shared_quote.trades = [handle]
        _stock_order_report(shared_quote, order, trade_id="passive-1")

    shared_quote.on_place = original_accepted
    assert session.submit_broker_first(original)
    passive = shared_quote.submissions[-1]
    clock[0] = NOW.replace(hour=13, minute=24, second=2)
    forced = hybrid_decision(key="force", phase="force_exit", at=clock[0], action="Sell", shares=2_000)
    assert session.request_broker_first_cancel(original.intent.key)
    assert not session.request_broker_first_cancel(original.intent.key)
    assert len(shared_quote.cancellations) == 1
    assert journal.outcome_evidence(original.intent)["state"] == "submitted"
    with pytest.raises(ExecutionEvidenceError, match="earlier broker order"):
        session.submit_broker_first(forced)
    assert len(shared_quote.submissions) == 2
    # A cancellation report can race a genuine partial deal. Only the
    # remaining native share count after BOTH reports can be sent next.
    _stock_order_report(shared_quote, passive, trade_id="passive-1", operation="Cancel", cancelled=1)
    session.drain()
    assert journal.outcome_evidence(original.intent)["state"] != "cancelled"
    shared_quote.callback("SDEAL", deal(passive.custom_field, action="Sell", trade_id="passive-1",
        quantity=1, ts=clock[0].timestamp()))
    session.drain()
    assert journal.outcome_evidence(original.intent)["state"] == "cancelled"
    shared_quote.on_place = lambda order: shared_quote.callback("SDEAL", deal(order.custom_field,
        action=order.action, trade_id="forced-1", quantity=order.quantity, ts=clock[0].timestamp()))
    assert session.submit_broker_first(forced)
    assert shared_quote.submissions[-1].quantity == 1
    assert journal.broker_first_inventory() == {}


@pytest.mark.parametrize("inventory_matches,trades_match", [(True, True), (False, True), (True, False)])
def test_intraday_restart_requires_exact_known_simulated_inventory_not_a_filled_status(
    journal, shared_quote, tmp_path, monkeypatch, inventory_matches, trades_match,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    plan = hybrid_decision(key="survives-restart", shares=1_000)
    shared_quote.on_place = lambda order: shared_quote.callback("SDEAL", deal(order.custom_field,
        quantity=order.quantity, ts=clock[0].timestamp()))
    assert session.submit_broker_first(plan)
    order = shared_quote.submissions[-1]
    cached = SimpleNamespace(order=SimpleNamespace(**vars(order), id="broker-trade-1"),
        contract=SimpleNamespace(code="2330"), status=SimpleNamespace(status="Filled", deal_quantity=1,
        cancel_quantity=0))
    shared_quote.trades = [SimpleNamespace(copy=lambda: cached)] if trades_match else []
    shared_quote.positions = [SimpleNamespace(code="2330", quantity=1000, direction="Buy")] if inventory_matches else []
    session.logout()
    restarted = shared_session(journal)
    assert restarted._broker_first_day is None
    clock[0] += timedelta(minutes=2)
    if inventory_matches and trades_match:
        ready = restarted.resume_broker_first_session(public_root=tmp_path)
        assert ready["resume_native_inventory_match"] and ready["new_receipt_count_from_snapshot"] == 0
        assert restarted._broker_first_day == NOW.date()
    else:
        with pytest.raises(ExecutionEvidenceError, match="differs from durable receipts"):
            restarted.resume_broker_first_session(public_root=tmp_path)
        assert restarted._broker_first_day is None
    assert len(journal.receipts()) == len(shared_quote.submissions) == 1


def test_eight_modes_share_durable_simulation_route_and_replay_without_duplicate_rows(
    journal, shared_quote, tmp_path, monkeypatch,
):
    modes = ["tw_day_trade_100m", "tw_day_trade_factorized_scale_separated_cash", "tw_day_trade_multi_basis",
             "tw_day_trade_multi_basis_22", "tw_day_trade_unit_mgda", "tw_day_trade_unit_mgda_2m_20261103",
             "tw_day_trade_unit_mgda_projection_l1", "tw_day_trade_v8_annual_log_cash"]
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    engine, spec = _engine_with_admitted_signal(tmp_path, market=modes[0], clock=lambda: clock[0])
    engine.state["enabled_markets"] = modes
    for market in modes[1:]:
        engine._mode(replace(spec, market=market)).update(session_date=NOW.date().isoformat(), signal_id="accepted-signal")
    engine._persist(clock[0])
    monkeypatch.setattr(shared_quote.contracts, "get", lambda symbol: SimpleNamespace(code=symbol,
        exchange="TSE", security_type="STK"))
    keys = {}
    for phase, hour, minute, side, shares, price_type, order_type in [
        ("entry", 9, 1, "Buy", 3000, "MKT", "IOC"),
        ("rebalance_exit", 10, 5, "Sell", 1000, "MKT", "IOC"),
        ("closing_auction", 13, 25, "Sell", 2000, "LMT", "ROD"),
    ]:
        clock[0] = NOW.replace(hour=hour, minute=minute, second=2)
        for i, market in enumerate(modes):
            symbol = str(2300 + i)
            key = f"{market}:{phase}"
            keys.setdefault(market, []).append(key)
            plan = hybrid_decision(key=key, phase=phase, at=clock[0], action=side, shares=shares,
                                   price_type=price_type, order_type=order_type, market=market, symbol=symbol)
            shared_quote.on_place = (lambda order: shared_quote.callback("SDEAL", deal(order.custom_field,
                trade_id=key, code=symbol, action=side, quantity=order.quantity, ts=clock[0].timestamp())))
            assert engine.admit_broker_first_intents(market, journal=journal,
                candidates=[(plan, "accepted-signal", None)], now=clock[0]) == 1
            assert engine.reconcile_broker_first_intents(market, journal=journal, now=clock[0],
                keys=[key], session=session) == 1
            hit = engine.state["modes"][market][LEDGER_FIELD]["intents"][key]["outcome"]
            assert hit["broker_confirmed_shares"] == shares and hit["paper_fallback"] is None
    assert not journal.broker_first_inventory()
    assert len(journal.receipts()) == len(shared_quote.submissions) == 24
    clock[0] = NOW.replace(hour=14)
    restored = TwDayTradeSimulationEngine(engine.state_dir, publication_clock=lambda: clock[0],
                                         allow_research_commit_repair=True)
    count = lambda: len(restored.events_path.read_bytes().splitlines())
    baseline = count()
    for market in modes:
        assert restored.reconcile_broker_first_intents(market, journal=journal, now=clock[0], keys=keys[market]) == 0
    assert baseline == count() == 48
    assert not restored.fills_path.exists() and not restored.orders_path.exists()


def test_paper_or_other_mode_inventory_cannot_authorize_broker_close(
    journal, shared_quote, tmp_path, monkeypatch,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    request = hybrid_decision(key="paper-only-close", phase="rebalance_exit", action="Sell")
    with pytest.raises(ExecutionEvidenceError, match="confirmed broker inventory"):
        session.submit_broker_first(request)
    opener = hybrid_decision(key="actual-simulation-open")
    shared_quote.on_place = lambda o: shared_quote.callback(
        "SDEAL", deal(o.custom_field, quantity=o.quantity, ts=clock[0].timestamp()))
    assert session.submit_broker_first(opener)
    opposite = hybrid_decision(key="other-mode", market="other", shares=1000, action="Sell", daytrade_short=True)
    with pytest.raises(ExecutionEvidenceError, match="opposite inventory"):
        session.submit_broker_first(opposite)
    unrelated_close = hybrid_decision(key="unowned-shares", market="other", phase="rebalance_exit", action="Sell")
    with pytest.raises(ExecutionEvidenceError, match="confirmed broker inventory"):
        session.submit_broker_first(unrelated_close)
    assert len(shared_quote.submissions) == 1


def test_shared_symbol_accepts_same_side_modes_but_cannot_close_foreign_quantity(
    journal, shared_quote, tmp_path, monkeypatch,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    first = hybrid_decision(key="same-side-1", shares=1_000)
    second = hybrid_decision(key="same-side-2", shares=2_000, market="other")
    for plan in (first, second):
        shared_quote.on_place = lambda order: shared_quote.callback("SDEAL", deal(order.custom_field,
            trade_id=plan.intent.key, quantity=order.quantity, ts=clock[0].timestamp()))
        assert session.submit_broker_first(plan)
    assert journal.broker_first_inventory() == {("test-mode", "2330"): 1000, ("other", "2330"): 2000}
    exit_plan = hybrid_decision(key="same-side-close", phase="rebalance_exit", shares=3_000, action="Sell")
    shared_quote.on_place = lambda order: shared_quote.callback("SDEAL", deal(order.custom_field,
        trade_id=exit_plan.intent.key, action="Sell", quantity=order.quantity, ts=clock[0].timestamp()))
    assert session.submit_broker_first(exit_plan)
    assert shared_quote.submissions[-1].quantity == 1
    assert journal.broker_first_inventory() == {("other", "2330"): 2000}


def test_scheduler_sends_only_confirmed_native_inventory_for_a_larger_reduction(
    journal, shared_quote, tmp_path, monkeypatch,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    opener = hybrid_decision(key="one-broker-lot", shares=1000)
    shared_quote.on_place = lambda o: shared_quote.callback(
        "SDEAL", deal(o.custom_field, quantity=1, ts=clock[0].timestamp()))
    assert session.submit_broker_first(opener)
    shared_quote.on_place = lambda o: None
    closer = hybrid_decision(key="three-target-lots", phase="rebalance_exit", shares=3000, action="Sell")
    paper = LocalPaperResult(closer.intent.key, 3000, "995", NOW, "causal_paper_book")
    early = advance_broker_first_execution(journal, closer, session=session, local=paper)
    assert early["unresolved_broker_order_shares"] == 1000
    sent = shared_quote.submissions[-1]
    assert sent.quantity == 1
    shared_quote.callback("SDEAL", deal(sent.custom_field, trade_id="native-close", action="Sell",
                                        ts=clock[0].timestamp()))
    result = advance_broker_first_execution(journal, closer, session=session, local=paper)
    assert result["status"] == "broker_partial_owned_inventory"
    assert result["broker_confirmed_shares"] == 1000 and result["unresolved_broker_order_shares"] == 0
    assert result["paper_fallback"]["shares"] == 2000 and result["unpriced_shares"] == 0
    assert len(shared_quote.submissions) == 2 and not journal.broker_first_inventory()


def test_even_private_send_method_cannot_bypass_durable_reservation(journal, shared_quote, tmp_path, monkeypatch):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    plan = hybrid_decision()
    with pytest.raises(ExecutionEvidenceError, match="attributed route"):
        session.submit(plan.intent)
    with pytest.raises(ExecutionEvidenceError, match="durable route reservation"):
        session.submit(plan.intent, _broker_first_deadline=plan.send_by)
    assert not shared_quote.submissions and not journal.receipts()


def test_provider_contract_service_exception_can_go_to_paper(journal, shared_quote, tmp_path, monkeypatch):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    plan = hybrid_decision()
    paper = LocalPaperResult(plan.intent.key, 3000, "995", NOW, "causal_paper_book")

    def disconnected(_symbol):
        raise ConnectionError("fixture quote session closed")

    monkeypatch.setattr(shared_quote.contracts, "get", disconnected)
    result = advance_broker_first_execution(journal, plan, session=session, local=paper)
    assert result["status"] == "simulation_unavailable" and result["unresolved_broker_order_shares"] == 0
    assert result["paper_fallback"]["shares"] == 3000 and not shared_quote.submissions


def test_unknown_deadline_uses_paper_without_doubling_the_wire(
    journal, shared_quote, tmp_path, monkeypatch,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    plan = hybrid_decision()
    assert session.submit_broker_first(plan)
    assert not session.submit_broker_first(plan)
    clock[0] = plan.report_by
    paper = LocalPaperResult(plan.intent.key, 3000, "990", NOW, "causal_paper_book")
    outcome = project_broker_first_outcome(journal, plan, observed_at=clock[0], local=paper)
    assert outcome["unresolved_broker_order_shares"] == 3000
    assert outcome["paper_fallback"]["shares"] == 3000 and not journal.broker_first_inventory()
    with pytest.raises(ExecutionEvidenceError, match="send window"):
        session.submit_broker_first(plan)
    assert len(shared_quote.submissions) == 1
    original = shared_quote.submissions[0]
    shared_quote.callback("SDEAL", deal(original.custom_field, quantity=3, ts=NOW.timestamp()))
    session.drain()
    later = project_broker_first_outcome(journal, plan, observed_at=clock[0], local=paper)
    assert later["paper_fallback"] is None and later["broker_confirmed_shares"] == 3000


def test_scheduler_acks_are_not_deals_and_reports_can_arrive_after_cutoff(
    journal, shared_quote, tmp_path, monkeypatch,
):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    plan = hybrid_decision()
    paper = LocalPaperResult(plan.intent.key, 3000, "990", NOW, "causal_paper_book")
    early = advance_broker_first_execution(journal, plan, session=session, local=paper)
    assert early["status"] == "waiting_for_broker" and early["paper_fallback"] is None
    sent = shared_quote.submissions[0]
    shared_quote.callback("SDEAL", deal(sent.custom_field, quantity=1, ts=NOW.timestamp()))
    clock[0] = plan.report_by
    cutoff = advance_broker_first_execution(journal, plan, session=session, local=paper)
    assert cutoff["status"] == "partial_broker_report_by_deadline"
    assert cutoff["broker_confirmed_shares"] == 1000 and cutoff["paper_fallback"]["shares"] == 2000
    clock[0] += timedelta(seconds=1)
    shared_quote.callback("SDEAL", deal(sent.custom_field, quantity=2, exchange_seq="2", ts=NOW.timestamp()))
    later = advance_broker_first_execution(journal, plan, session=session, local=paper)
    assert later["broker_confirmed_shares"] == 3000 and later["late_broker_shares"] == 2000
    assert later["paper_fallback"] is None and len(shared_quote.submissions) == 1


def test_scheduler_preserves_no_send_vs_provider_rejection(journal, shared_quote, fake_sdk, tmp_path, monkeypatch):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    plan = hybrid_decision()
    paper = LocalPaperResult(plan.intent.key, 1000, "990", NOW, "causal_paper_book")
    unavailable = advance_broker_first_execution(journal, plan, session=None, local=paper)
    assert unavailable["status"] == "simulation_unavailable"
    assert unavailable["paper_fallback"]["shares"] == 1000 and not shared_quote.submissions

    def invalid_order(**kwargs):
        raise ValueError("SDK rejected this local payload before any wire call")

    with monkeypatch.context() as patch:
        patch.setattr(fake_sdk[0], "StockOrder", invalid_order)
        failed = advance_broker_first_execution(journal, plan, session=session, local=paper)
    assert failed["status"] == "broker_pre_send_failure" and failed["paper_fallback"]["shares"] == 1000
    assert failed["unresolved_broker_order_shares"] == 0 and not shared_quote.submissions
    assert advance_broker_first_execution(journal, plan, session=session)["status"] == "broker_pre_send_failure"

    def provider_rejection(order):
        shared_quote.callback("SORDER", {
            "order": {"custom_field": order.custom_field, "action": "Buy", "account": {
                "broker_id": "simulation-broker", "account_id": "simulation-account"}},
            "contract": {"code": "2330"}, "operation": {"op_type": "New", "op_code": "88"}})

    shared_quote.on_place = provider_rejection
    terminal = advance_broker_first_execution(journal, hybrid_decision(key="provider-rejection"), session=session)
    assert terminal["status"] == "broker_rejected" and terminal["broker_confirmed_shares"] == 0
    clock[0] = plan.send_by
    missed = advance_broker_first_execution(journal, hybrid_decision(key="missed"), session=session)
    assert missed["status"] == "send_window_missed" and len(shared_quote.submissions) == 1


def test_unmanaged_event_invalidates_simulation_account_route(journal, shared_quote, tmp_path, monkeypatch):
    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    shared_quote.callback("SDEAL", deal("MANUAL", ts=clock[0].timestamp()))
    with pytest.raises(ExecutionEvidenceError, match="session or send window"):
        session.submit_broker_first(hybrid_decision())
    assert journal.status()["problems"][-1]["code"] == "unmanaged_broker_activity"
    assert shared_quote.submissions == [] and journal.receipts() == []


def test_nonflat_broker_account_cannot_arm_broker_first(journal, shared_quote, tmp_path, monkeypatch):
    from stockagent.live import market_status

    shared_quote.positions = [SimpleNamespace(code="2330", quantity=1000)]
    monkeypatch.setattr(execution, "_now", lambda: NOW.replace(hour=8, minute=45))
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *a, **kw: SimpleNamespace(is_session=True))
    session = shared_session(journal)
    with pytest.raises(ExecutionEvidenceError, match="broker_position_not_flat") as failure:
        session.attest_broker_first_flat_session(public_root=tmp_path)
    assert failure.value.diagnostics == {"reason_code": "broker_position_not_flat", "broker_position_rows": 1}
    assert shared_quote.submissions == []


@pytest.mark.parametrize("scope,reason", [
    ("foreign_stock", None), ("futures", None), ("selected", "broker_orders_not_terminal"),
    ("unknown", "broker_order_account_unverified"),
])
def test_preopen_reconciliation_checks_only_proven_stock_account(
    journal, shared_quote, tmp_path, monkeypatch, scope, reason,
):
    from stockagent.live import market_status

    owner = shared_quote.accounts[0]
    accounts = {"foreign_stock": SimpleNamespace(**(vars(owner) | {"broker_id": "other-branch"})),
                "futures": SimpleNamespace(**(vars(owner) | {"account_type": "F"})),
                "selected": owner, "unknown": None}
    row = SimpleNamespace(order=SimpleNamespace(account=accounts[scope]),
                          status=SimpleNamespace(status="Submitted"))
    shared_quote.trades = [SimpleNamespace(copy=lambda: row)]
    monkeypatch.setattr(execution, "_now", lambda: NOW.replace(hour=8, minute=55))
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *a, **kw: SimpleNamespace(is_session=True))
    session = shared_session(journal)
    if reason:
        with pytest.raises(ExecutionEvidenceError, match=reason):
            session.attest_broker_first_flat_session(public_root=tmp_path)
    else:
        result = session.attest_broker_first_flat_session(public_root=tmp_path)
        assert result["order_scope"] == "selected_stock_account" and result["reconciled_order_count"] == 0
    assert journal.has_broker_first_session(NOW.date()) is (reason is None)
    assert shared_quote.submissions == [] and shared_quote.status_updates == 1


def test_failed_preopen_retains_typed_cache_diagnostic_and_never_attempts_intraday_admission(
    journal, shared_quote, tmp_path, monkeypatch,
):
    from scripts import run_tw_day_trade_simulation as runner
    from stockagent.live import market_status

    clock = [NOW.replace(hour=8, minute=55)]
    monkeypatch.setattr(execution, "_now", lambda: clock[0])
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *a, **kw: SimpleNamespace(is_session=True))
    monkeypatch.setattr(runner, "_rule_data_dir", lambda *a: tmp_path)
    shared_quote.health = SimpleNamespace(state="Unknown", reasons=[
        SimpleNamespace(event_type="SDEAL", reason="NoBaseline"),
        SimpleNamespace(event_type="private-vendor-value", reason="vendor-opaque-field"),
    ])
    owner = runner._SessionBrokerFirstOwner(NOW.date())
    owner.session, owner.journal = shared_session(journal), journal
    configs = {market: object() for market in owner.MARKETS}
    engine = SimpleNamespace(state_dir=tmp_path)
    run = lambda: owner.prepare(engine, specs=[SimpleNamespace(market=m) for m in sorted(configs)],
                                live_configs=configs, observed=clock[0], quote_owner_ready=True)
    run()
    path = tmp_path / "preopen_readiness.json"
    original = path.read_bytes()
    before = json.loads(original)["components"]["shioaji_broker_first"]
    assert before["status"] == "failed"
    assert before["details"]["stage"] == "broker_account_reconciliation"
    assert before["details"]["reason_code"] == "broker_report_baseline_not_ready"
    assert before["details"]["report_cache_reasons"] == [
        {"event_type": "SDEAL", "reason": "NoBaseline"}, {"event_type": "Other", "reason": "Other"}]
    assert b"vendor-" not in original
    assert not journal.has_broker_first_session(NOW.date())

    clock[0] = NOW.replace(hour=9, minute=2)
    owner.retry_after = 0
    run()
    owner.retry_after = 0
    run()
    assert owner.no_intraday_admission and not owner.ready
    assert path.read_bytes() == original
    assert shared_quote.status_updates == 1 and shared_quote.submissions == []


def test_intraday_reconciliation_keeps_original_admission_in_separate_receipt(
    journal, shared_quote, tmp_path, monkeypatch,
):
    from scripts import run_tw_day_trade_simulation as runner

    session, clock = arm_broker_first(journal, shared_quote, tmp_path, monkeypatch)
    armed_at = NOW.replace(hour=8, minute=55)
    path = tmp_path / "preopen_readiness.json"
    original = runner._write_preopen_readiness(
        tmp_path, session_date=NOW.date().isoformat(), component="shioaji_broker_first",
        status="ready", observed=armed_at, details={"broker_flat_attested": True},
    )["components"]["shioaji_broker_first"]
    clock[0] = NOW.replace(hour=9, minute=2)
    owner = runner._SessionBrokerFirstOwner(NOW.date())
    owner.session, owner.journal = session, journal
    modes = sorted(owner.MARKETS)
    configured = []
    monkeypatch.setattr(runner, "_rule_data_dir", lambda *a: tmp_path)
    owner.prepare(SimpleNamespace(state_dir=tmp_path,
        configure_broker_first_execution=lambda **kwargs: configured.append(kwargs)),
        specs=[SimpleNamespace(market=m) for m in modes], live_configs=dict.fromkeys(modes),
        observed=clock[0], quote_owner_ready=True)
    components = json.loads(path.read_bytes())["components"]
    assert components["shioaji_broker_first"] == original
    assert components["shioaji_broker_first_resume"]["details"]["resume_native_inventory_match"]
    assert owner.ready and len(configured) == 1
    assert shared_quote.status_updates == 2 and not shared_quote.submissions


def test_enumerate_hashed_signed_accounts_without_login_or_callback(shared_quote):
    assert execution.existing_quote_simulation_stock_accounts() == (ACCOUNT,)
    assert shared_quote.logins == shared_quote.logouts == shared_quote.subscriptions == 0
    assert not hasattr(shared_quote, "callback")


@pytest.mark.parametrize("text", ["*", "20261214", "2026-12-13", "2026-14-01"])
def test_recurring_route_rejects_wildcard_or_unapproved_date(text, monkeypatch):
    from scripts import run_tw_day_trade_simulation as runner
    monkeypatch.delenv("STOCKAGENT_TW_STOCK_BROKER_FIRST_DATE", raising=False)
    monkeypatch.setenv("STOCKAGENT_TW_STOCK_BROKER_FIRST_DAILY_FROM", text)
    with pytest.raises(ValueError):
        runner._broker_first_startup_owner(pinned_native=True, once=False, rearm=False)


@pytest.mark.parametrize("pinned,once,rearm", [(False, False, False), (True, True, False), (True, False, True)])
def test_recurring_route_rejects_unpinned_and_replay(pinned, once, rearm, monkeypatch):
    from scripts import run_tw_day_trade_simulation as runner
    monkeypatch.delenv("STOCKAGENT_TW_STOCK_BROKER_FIRST_DATE", raising=False)
    monkeypatch.setenv("STOCKAGENT_TW_STOCK_BROKER_FIRST_DAILY_FROM", "2026-12-14")
    with pytest.raises(ValueError):
        runner._broker_first_startup_owner(pinned_native=pinned, once=once, rearm=rearm)


def test_recurring_owner_needs_new_reconciliation_and_never_rewinds(journal, shared_quote, tmp_path, monkeypatch):
    from scripts import run_tw_day_trade_simulation as runner
    from stockagent.live import market_status
    legacy = "2026-11-23"
    monkeypatch.setenv("STOCKAGENT_TW_STOCK_BROKER_FIRST_DATE", legacy)
    monkeypatch.setenv("STOCKAGENT_TW_STOCK_BROKER_FIRST_DAILY_FROM", "2026-12-14")
    owner = runner._broker_first_startup_owner(pinned_native=True, once=False, rearm=False)
    clock = [datetime(2026, 12, 11, 8, 45, tzinfo=TAIPEI)]
    monkeypatch.setattr(execution, "_now", lambda: clock[0])
    monkeypatch.setattr(runner, "_rule_data_dir", lambda *a: tmp_path)
    monkeypatch.setattr(market_status, "tw_stock_day_decision",
        lambda day, **kw: SimpleNamespace(is_session=day.weekday() < 5))
    session = shared_session(journal)
    owner.session, owner.journal = session, journal
    markets = sorted(owner.MARKETS)
    accepted = []
    engine = SimpleNamespace(state_dir=tmp_path, configure_broker_first_execution=lambda **kw: accepted.append(kw))
    def run(day, hour, minute):
        clock[0] = clock[0].replace(day=day, hour=hour, minute=minute)
        owner.prepare(engine, specs=[SimpleNamespace(market=m) for m in markets], live_configs=dict.fromkeys(markets),
                      observed=clock[0], quote_owner_ready=True)
    run(11, 8, 45)
    assert not owner.ready and not accepted and not shared_quote.status_updates
    run(14, 8, 45)
    assert owner.ready and len(accepted) == 1 and journal.has_broker_first_session(clock[0].date())
    run(15, 9, 2)  # no day-15 preopen receipt: day-14 cannot open the account
    assert not owner.ready and owner.no_intraday_admission and len(accepted) == 1
    assert not journal.has_broker_first_session(clock[0].date()) and shared_quote.status_updates == 1
    run(16, 8, 45)
    assert owner.ready and len(accepted) == 2 and journal.has_broker_first_session(clock[0].date())
    run(15, 8, 45)
    assert owner.session_date.day == 16 and len(accepted) == 2
    run(19, 8, 45)  # weekends do not acquire a fresh seal
    assert not owner.ready and not journal.has_broker_first_session(clock[0].date())
    assert owner.session is session and shared_quote.subscriptions == 1
    assert shared_quote.logins == shared_quote.logouts == len(shared_quote.submissions) == 0


def test_shared_quote_owner_reuses_client_and_never_logs_it_out(journal, shared_quote):
    session = shared_session(journal)
    assert shared_quote.logins == 0
    assert shared_quote.subscriptions == 1
    with pytest.raises(ExecutionEvidenceError, match="never log in"):
        session.login(api_key="no", secret_key="no")
    session.logout()
    assert shared_quote.logouts == 0
    assert shared_quote.callback is None


@pytest.mark.parametrize("present,proven", [(False, False), (True, False)])
def test_shared_quote_requires_proven_existing_simulation_no_new_binding(
        journal, shared_quote, monkeypatch, tmp_path, present, proven):
    from stockagent.live import quote_provider
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", shared_quote if present else None)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_SIMULATION_API", shared_quote if proven else None)
    with pytest.raises(RuntimeError, match="not proven"):
        shared_session(journal)
    assert not (tmp_path / "owner" / "account-journals.sqlite").exists()
    assert shared_quote.logins == shared_quote.subscriptions == 0


def test_shared_callback_lease_is_exclusive(journal, shared_quote, tmp_path):
    first = shared_session(journal)
    second_journal = StockSimulationJournal(tmp_path / "other.sqlite", account_key=ACCOUNT)
    try:
        with pytest.raises(RuntimeError, match="callback already has an owner"):
            ShioajiStockSimulationSession.from_existing_quote_owner(second_journal)
        assert shared_quote.subscriptions == 1
    finally:
        first.logout()
        second_journal.close()


def test_account_writer_is_exclusive_and_binding_survives_restart(journal, fake_sdk, tmp_path):
    first = logged_session(journal)
    other = StockSimulationJournal(tmp_path / "other.sqlite", account_key=ACCOUNT)
    try:
        with pytest.raises(ExecutionEvidenceError, match="account already has a writer"):
            ShioajiStockSimulationSession(other)
        first.logout()
        with pytest.raises(ExecutionEvidenceError, match="bound to a different journal"):
            ShioajiStockSimulationSession(other)
        again = logged_session(journal)
        again.logout()
    finally:
        other.close()


def test_account_registry_rejects_non_private_directory(journal, fake_sdk, tmp_path):
    root = tmp_path / "owner"
    root.mkdir(mode=0o755)
    root.chmod(0o755)
    with pytest.raises(ExecutionEvidenceError, match="private owned directory"):
        ShioajiStockSimulationSession(journal)


def test_replaced_journal_at_same_path_cannot_reuse_account_tags(tmp_path, fake_sdk, monkeypatch):
    monkeypatch.setenv("STOCKAGENT_SHIOAJI_SIMULATION_OWNER_DIR", str(tmp_path / "owner"))
    path = tmp_path / "canonical.sqlite"
    original = StockSimulationJournal(path, account_key=ACCOUNT)
    original_id = original.journal_id
    owner = ShioajiStockSimulationSession(original)
    owner.logout()
    original.close()
    path.rename(tmp_path / "preserved-original.sqlite")
    replacement = StockSimulationJournal(path, account_key=ACCOUNT)
    try:
        assert replacement.journal_id != original_id
        with pytest.raises(ExecutionEvidenceError, match="bound to a different journal"):
            ShioajiStockSimulationSession(replacement)
    finally:
        replacement.close()


def test_shared_subscription_failure_does_not_logout_quote_owner(journal, shared_quote, monkeypatch):
    from stockagent.live import quote_provider
    monkeypatch.setattr(shared_quote, "subscribe_trade", lambda *_args, **_kwargs: False)
    with pytest.raises(ExecutionEvidenceError, match="subscription was not accepted"):
        shared_session(journal)
    assert shared_quote.logouts == 0
    assert shared_quote.callback is None
    assert quote_provider._SHIOAJI_STOCK_ORDER_OWNER is None


def test_shared_subscription_is_not_started_in_protected_opening(journal, shared_quote, monkeypatch, tmp_path):
    monkeypatch.setattr(execution, "_now", lambda: NOW.replace(minute=0))
    with pytest.raises(ExecutionEvidenceError, match="protected opening"):
        shared_session(journal)
    assert shared_quote.subscriptions == 0
    assert not (tmp_path / "owner" / "account-journals.sqlite").exists()


def test_shared_baseline_query_is_not_started_in_protected_opening(journal, shared_quote, monkeypatch):
    session = shared_session(journal)
    monkeypatch.setattr(execution, "_now", lambda: NOW.replace(minute=0))
    with pytest.raises(ExecutionEvidenceError, match="protected opening"):
        session.refresh_shared_report_baseline()
    assert shared_quote.status_updates == 0
    session.logout()


def test_shared_cache_health_must_not_have_contradictory_reasons(journal, shared_quote):
    session = shared_session(journal)
    shared_quote.health = SimpleNamespace(state="Healthy",
        reasons=[SimpleNamespace(event_type="StockOrder", reason="SequenceGap")])
    assert not session.shared_readiness()["preflight_ready"]
    with pytest.raises(ExecutionEvidenceError, match="preflight is not ready"):
        session.submit(intent())
    assert shared_quote.submissions == []
    session.logout()


def test_failed_callback_install_must_clear_or_retain_exclusive_lease(journal, shared_quote, monkeypatch):
    from stockagent.live import quote_provider
    def uncertain_install(callback):
        shared_quote.callback = callback
        raise RuntimeError("setter outcome uncertain")
    monkeypatch.setattr(shared_quote, "set_order_callback", uncertain_install)
    monkeypatch.setattr(shared_quote, "clear_order_callback", lambda: (_ for _ in ()).throw(RuntimeError("clear failed")))
    with pytest.raises(RuntimeError, match="setter outcome uncertain"):
        shared_session(journal)
    assert quote_provider._SHIOAJI_STOCK_ORDER_OWNER is not None
    with pytest.raises(RuntimeError, match="callback already has an owner"):
        shared_session(journal)
    assert shared_quote.logouts == 0


@pytest.mark.parametrize("state", ["Unknown", "Degraded"])
def test_shared_report_cache_must_be_healthy_before_order(journal, shared_quote, state):
    session = shared_session(journal)
    shared_quote.health = SimpleNamespace(state=state,
        reasons=[SimpleNamespace(event_type="StockDeal", reason="NoBaseline")])
    readiness = session.shared_readiness()
    assert readiness["report_cache_state"] == state
    assert readiness["report_cache_reasons"] == [{"event_type": "StockDeal", "reason": "NoBaseline"}]
    assert not readiness["preflight_ready"] and not readiness["actual_callback_or_fill_verified"]
    with pytest.raises(ExecutionEvidenceError, match="preflight is not ready"):
        session.submit(intent())
    assert journal.status()["orders"] == [] and shared_quote.submissions == []
    session.logout()


def test_shared_baseline_refresh_preserves_connection_and_rechecks_health(journal, shared_quote, monkeypatch):
    session = shared_session(journal)
    shared_quote.health = SimpleNamespace(state="Unknown", reasons=[])
    def refresh(account, timeout):
        assert account is shared_quote.accounts[0] and timeout == 5000
        shared_quote.health = SimpleNamespace(state="Healthy", reasons=[])
    monkeypatch.setattr(shared_quote, "update_status", refresh)
    result = session.refresh_shared_report_baseline()
    assert result["preflight_ready"]
    assert not result["actual_callback_or_fill_verified"]
    assert shared_quote.logins == shared_quote.logouts == 0
    session.logout()


def test_shared_baseline_from_replaced_generation_cannot_authorize_order(journal, shared_quote, monkeypatch):
    from stockagent.live import quote_provider
    session = shared_session(journal)
    def refresh(_account, timeout):
        monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", object())
    monkeypatch.setattr(shared_quote, "update_status", refresh)
    with pytest.raises(ExecutionEvidenceError, match="session changed"):
        session.refresh_shared_report_baseline()
    assert shared_quote.submissions == []
    session.logout()


def test_shared_reconnect_before_intent_blocks_without_order(journal, shared_quote, monkeypatch):
    from stockagent.live import quote_provider
    session = shared_session(journal)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", object())
    with pytest.raises(ExecutionEvidenceError, match="session changed"):
        session.submit(intent())
    assert journal.status()["orders"] == []
    assert shared_quote.submissions == []
    session.logout()
    assert shared_quote.logouts == 0


def test_shared_reconnect_after_claim_proves_nothing_was_sent(journal, shared_quote, fake_sdk, monkeypatch):
    from stockagent.live import quote_provider
    session = shared_session(journal)
    def change_generation(**kwargs):
        monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", object())
        return SimpleNamespace(**kwargs)
    monkeypatch.setattr(fake_sdk[0], "StockOrder", change_generation)
    with pytest.raises(ExecutionEvidenceError, match="nothing sent"):
        session.submit(intent())
    assert journal.status()["orders"][0]["state"] == "rejected"
    assert shared_quote.submissions == []
    session.logout()


def test_shared_report_health_rechecked_after_claim_before_send(journal, shared_quote, fake_sdk, monkeypatch):
    session = shared_session(journal)
    def degrade(**kwargs):
        shared_quote.health = SimpleNamespace(state="Degraded", reasons=[])
        return SimpleNamespace(**kwargs)
    monkeypatch.setattr(fake_sdk[0], "StockOrder", degrade)
    with pytest.raises(ExecutionEvidenceError, match="nothing sent"):
        session.submit(intent())
    assert journal.status()["orders"][0]["state"] == "rejected"
    assert shared_quote.submissions == []
    session.logout()


def test_shared_callback_cannot_detach_while_order_unresolved(journal, shared_quote):
    session = shared_session(journal)
    session.submit(intent())
    with pytest.raises(ExecutionEvidenceError, match="reconciliation before detach"):
        session.logout()
    shared_quote.callback("SDEAL", deal(shared_quote.submissions[0].custom_field, quantity=2))
    assert session.drain() == 1
    session.logout()
    assert shared_quote.logouts == 0


def test_shared_unknown_submit_keeps_callback_and_never_resends(journal, shared_quote):
    session = shared_session(journal)
    def timeout(_order):
        raise TimeoutError("unknown transport outcome")
    shared_quote.on_place = timeout
    with pytest.raises(ExecutionEvidenceError, match="outcome unknown"):
        session.submit(intent())
    assert journal.status()["orders"][0]["state"] == "unknown"
    with pytest.raises(ExecutionEvidenceError, match="reconciliation before detach"):
        session.logout()
    with pytest.raises(ExecutionEvidenceError, match="preflight is not ready"):
        session.submit(intent(key="different-key"))
    assert len(shared_quote.submissions) == 1
    shared_quote.callback("SDEAL", deal(shared_quote.submissions[0].custom_field, quantity=2))
    assert session.drain() == 1
    assert journal.status()["orders"][0]["state"] == "filled"
    session.logout()


def test_shared_reconnect_fences_old_owner_until_explicit_detach(journal, shared_quote, monkeypatch):
    from stockagent.live import quote_provider
    session = shared_session(journal)
    replacement = object()
    monkeypatch.setattr(quote_provider, "_shioaji_stock_api", lambda: replacement)
    assert quote_provider._reconnect_shioaji_stock_quote_client(shared_quote) is replacement
    assert shared_quote.logouts == 1  # The quote owner, not the shared session, reconnected.
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", replacement)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_SIMULATION_API", replacement)
    with pytest.raises(RuntimeError, match="callback already has an owner"):
        quote_provider._claim_existing_shioaji_simulation_order_owner()
    with pytest.raises(ExecutionEvidenceError, match="session changed"):
        session.submit(intent())
    session.logout()
    api, token = quote_provider._claim_existing_shioaji_simulation_order_owner()
    quote_provider._release_existing_shioaji_simulation_order_owner(api, token, clear_callback=False)


def test_shared_send_fences_quote_generation_change(journal, shared_quote, monkeypatch):
    from stockagent.live import quote_provider
    session = shared_session(journal)
    entered, allow_return, changed = threading.Event(), threading.Event(), threading.Event()
    def place(order):
        entered.set()
        assert allow_return.wait(2)
        shared_quote.callback("SDEAL", deal(order.custom_field, quantity=2))
    shared_quote.on_place = place
    errors = []
    def submit():
        try:
            session.submit(intent())
        except Exception as exc:
            errors.append(exc)
    def replace_quote():
        with quote_provider._SHIOAJI_STOCK_LIFECYCLE_LOCK:
            with quote_provider._SHIOAJI_STOCK_LOCK:
                monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", object())
                changed.set()
    worker = threading.Thread(target=submit)
    worker.start()
    assert entered.wait(2)
    replacer = threading.Thread(target=replace_quote)
    replacer.start()
    assert not changed.wait(0.05)
    assert quote_provider._SHIOAJI_STOCK_LOCK.acquire(timeout=0.2)
    quote_provider._SHIOAJI_STOCK_LOCK.release()
    allow_return.set()
    worker.join(2)
    replacer.join(2)
    assert changed.is_set() and not worker.is_alive() and not errors
    assert journal.status()["orders"][0]["state"] == "filled"
    session.logout()


def test_sdk_session_literal_simulation_and_no_inferred_fill(journal, fake_sdk):
    session = logged_session(journal)
    assert session._api.steps == ["login", "callback", "subscribe"]
    session.submit(intent())
    assert session._api.submissions[0].quantity == 2
    assert session._api.submissions[0].order_lot == "Common"
    assert journal.receipts() == []
    with pytest.raises(ExecutionEvidenceError):
        session.submit(intent())
    assert len(session._api.submissions) == 1


def test_native_sdk_session_constructor_never_registers_before_login(journal):
    pytest.importorskip("shioaji")
    session = ShioajiStockSimulationSession(journal)
    journal._test_sessions.append(session)
    assert session._account is None
    session.logout()  # No SDK logout is attempted on an unlogged client.


def test_session_early_deal_and_network_timeout_never_double_send(journal, fake_sdk):
    session = logged_session(journal)
    def fill_then_disconnect(order):
        session._api.callback("SDEAL", deal(order.custom_field, quantity=2))
        raise TimeoutError("private transport detail")
    session._api.on_place = fill_then_disconnect
    with pytest.raises(ExecutionEvidenceError, match="outcome unknown"):
        session.submit(intent())
    assert journal.status()["orders"][0]["state"] == "filled"
    assert journal.receipts()[0]["shares"] == 2000
    with pytest.raises(ExecutionEvidenceError):
        session.submit(intent())
    assert len(session._api.submissions) == 1


@pytest.mark.parametrize("field,value", [("unit", 100), ("currency", "USD"),
    ("update_date", "2026-09-09"), ("trading_suspended", True)])
def test_contract_rules_verified_before_network_write(journal, fake_sdk, field, value):
    setattr(fake_sdk[1], field, value)
    session = logged_session(journal)
    with pytest.raises(ExecutionEvidenceError, match="contract rules"):
        session.submit(intent())
    assert session._api.submissions == []
    assert journal.status()["orders"] == []


def test_callback_corruption_is_visible_and_blocks_network_write(journal, fake_sdk):
    session = logged_session(journal)
    session._api.callback("SDEAL", {"price": float("nan")})
    for _ in range(3):
        with pytest.raises(ExecutionEvidenceError, match="callback failure"):
            session.submit(intent())
    assert len(journal.status()["problems"]) == 1
    assert session._api.submissions == []


def test_replay_clock_is_not_accepted_on_network_writer(journal, fake_sdk):
    session = logged_session(journal)
    with pytest.raises(ExecutionEvidenceError, match="current trading session"):
        session.submit(intent(signal_at=NOW - timedelta(days=1)))
    with pytest.raises(TypeError):
        session.submit(intent(), now=NOW)
    assert session._api.submissions == []


def test_single_session_owner_per_account_journal(journal, fake_sdk):
    session = logged_session(journal)
    with pytest.raises(ExecutionEvidenceError, match="already has a session owner"):
        ShioajiStockSimulationSession(journal)
    session.logout()
    with pytest.raises(ExecutionEvidenceError, match="closed"):
        session.login(api_key="fixture", secret_key="fixture")
    logged_session(journal)


def test_default_account_registry_uses_deployed_service_alias(journal, monkeypatch, tmp_path):
    monkeypatch.delenv("STOCKAGENT_SHIOAJI_SIMULATION_OWNER_DIR")
    monkeypatch.setattr(execution, "__file__",
                        str(tmp_path / "stockagent/live/tw_stock_simulation_execution.py"))
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    live = tmp_path / "service_data/live"
    live.mkdir(parents=True)
    (artifacts / "live").symlink_to(live, target_is_directory=True)
    registry = live / "shioaji_stock_simulation/owner_registry"

    with execution._acquire_account_writer(journal):
        with pytest.raises(ExecutionEvidenceError, match="already has a writer"):
            execution._acquire_account_writer(journal)
        with sqlite3.connect(registry / "account-journals.sqlite") as db:
            assert db.execute("SELECT journal_path,journal_id FROM bindings").fetchone() == (
                str(journal.path.resolve()), journal.journal_id)
    with execution._acquire_account_writer(journal):
        assert (registry.stat().st_mode & 0o777) == 0o700


@pytest.mark.parametrize("redirect", ["configured", "managed_child", "unregistered_live"])
def test_account_registry_rejects_other_links_before_mkdir(journal, monkeypatch, tmp_path, redirect):
    foreign = tmp_path / "foreign"
    foreign.mkdir(mode=0o700)
    if redirect == "configured":
        link = tmp_path / "configured"
        link.symlink_to(foreign, target_is_directory=True)
        monkeypatch.setenv("STOCKAGENT_SHIOAJI_SIMULATION_OWNER_DIR", str(link / "owner_registry"))
    else:
        monkeypatch.delenv("STOCKAGENT_SHIOAJI_SIMULATION_OWNER_DIR")
        monkeypatch.setattr(execution, "__file__",
                            str(tmp_path / "stockagent/live/tw_stock_simulation_execution.py"))
        artifacts = tmp_path / "artifacts"
        artifacts.mkdir()
        if redirect == "managed_child":
            live = tmp_path / "service_data/live"
            live.mkdir(parents=True)
            (artifacts / "live").symlink_to(live, target_is_directory=True)
            (live / "shioaji_stock_simulation").symlink_to(foreign, target_is_directory=True)
        else:
            (artifacts / "live").symlink_to(foreign, target_is_directory=True)
    with pytest.raises(ExecutionEvidenceError, match="simulation account"):
        execution._acquire_account_writer(journal)
    assert not list(foreign.iterdir())


def test_recorded_callback_is_replayed_idempotently_after_consumer_crash(journal, fake_sdk):
    row = claim(journal)
    journal.record_event("SDEAL", deal(row["tag"]), NOW)
    # Crash after committing a fill but before marking its event processed.
    assert journal.stock_deal(deal(row["tag"]), received_at=NOW)
    session = logged_session(journal)
    assert session.drain() == 0
    assert len(journal.receipts()) == 1
    assert journal.status()["pending_event_count"] == 0


def test_pending_order_prevents_duplicate_target_but_not_another_symbol(journal):
    row = claim(journal)
    journal.order_ack(tag=row["tag"], trade_id="trade-1", account_key=ACCOUNT,
                      symbol="2330", action="Buy")
    duplicate = intent(key="new-signal-same-symbol")
    journal.prepare(duplicate)
    with pytest.raises(ExecutionEvidenceError, match="earlier order"):
        journal.claim(duplicate.key)
    other = intent(key="new-signal-another-symbol", symbol="2317")
    journal.prepare(other)
    journal.claim(other.key)


def test_partial_fill_and_cancel_only_account_for_proven_shares(journal):
    row = claim(journal)
    journal.stock_deal(deal(row["tag"]), received_at=NOW)
    journal.order_cancelled(tag=row["tag"], cancelled_lots=1)
    status = journal.status()["orders"][0]
    assert status["state"] == "cancelled"
    assert status["filled_shares"] == status["cancelled_shares"] == 1000
    assert len(journal.receipts()) == 1
    with pytest.raises(ExecutionEvidenceError, match="exceeds"):
        journal.stock_deal(deal(row["tag"], exchange_seq="2"), received_at=NOW)


def test_cancel_callback_can_precede_last_deal(journal):
    row = claim(journal)
    journal.order_cancelled(tag=row["tag"], cancelled_lots=1)
    assert journal.stock_deal(deal(row["tag"]), received_at=NOW)
    assert journal.status()["orders"][0]["state"] == "cancelled"
    assert len(journal.receipts()) == 1


def test_malformed_raw_callback_persists_diagnostic_without_creating_fill(journal, fake_sdk):
    session = logged_session(journal)
    row = claim(journal)
    session._api.callback("SDEAL", deal(row["tag"], price=1001))
    assert session.drain() == 0
    assert journal.status()["problems"][0]["blocks"] == 1
    assert journal.db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
    assert journal.receipts() == []


def test_legacy_inventory_never_becomes_broker_evidence():
    state = {"simulation_only": True, "modes": {"a": {"positions": {
        "whole": {"signed_shares": 2000}, "odd": {"signed_shares": -1500}}}}}
    report = legacy_inventory_cutover_gate(state, ["a"])
    assert report["status"] == "blocked_legacy_inventory"
    assert not report["broker_execution_ready"]
    assert report["markets"][0]["open_positions"] == 2
    assert report["markets"][0]["odd_lot_positions"] == 1
    assert state["modes"]["a"]["positions"]["odd"]["signed_shares"] == -1500
    assert not report["existing_paper_fills_can_be_relabelled"]


def test_flat_paper_book_is_not_sufficient_broker_acceptance():
    state = {"simulation_only": True, "modes": {"a": {"positions": {}}}}
    report = legacy_inventory_cutover_gate(state, ["a"])
    assert report["legacy_inventory_clear"]
    assert not report["broker_execution_ready"]
    for patch in ({"modes": {}}, {"simulation_only": False},
                  {"modes": {"a": {"positions": {"p": {"signed_shares": .5}}}}}):
        assert not legacy_inventory_cutover_gate(state | patch, ["a"])["legacy_inventory_clear"]


def test_pending_local_order_must_not_cross_cutover():
    state = {"simulation_only": True, "modes": {"a": {"positions": {},
        "pending_entry_orders": {"2330": {"status": "working"}}}}}
    report = legacy_inventory_cutover_gate(state, ["a"])
    assert not report["legacy_inventory_clear"]
    assert report["markets"][0]["pending_local_entry_orders"] == 1


def test_nonblocking_submission_does_not_wait_for_unrelated_model_ack(journal, fake_sdk):
    session = logged_session(journal)
    session.submit(intent())
    session.submit(intent(key="another-mode:2330", market="another-mode"))
    assert len(session._api.submissions) == 2
    assert journal.receipts() == []


def test_missing_async_ack_expires_to_durable_unknown(journal, fake_sdk, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(execution.monotonic_time, "monotonic", lambda: clock[0])
    session = logged_session(journal)
    session.submit(intent())
    clock[0] += 5.1
    session.drain()
    assert journal.status()["orders"][0]["state"] == "unknown"
    with pytest.raises(ExecutionEvidenceError, match="unresolved"):
        session.submit(intent(key="different-key", market="different-mode"))
    assert len(session._api.submissions) == 1


def test_late_new_ack_does_not_resurrect_cancelled_order(journal):
    row = claim(journal)
    journal.order_cancelled(tag=row["tag"], cancelled_lots=2)
    journal.order_ack(tag=row["tag"], trade_id="trade-1", account_key=ACCOUNT,
                      symbol="2330", action="Buy")
    assert journal.status()["orders"][0]["state"] == "cancelled"


def test_atomic_prepare_claim_is_one_commit_and_rolls_back_on_block(journal):
    trace = []
    journal.db.set_trace_callback(trace.append)
    journal.prepare_and_claim(intent())
    assert sum(line == "COMMIT" for line in trace) == 1
    with pytest.raises(ExecutionEvidenceError, match="unresolved"):
        journal.prepare_and_claim(intent(key="blocked-new-intent"))
    assert len(journal.status()["orders"]) == 1
    assert journal.status()["orders"][0]["state"] == "submitting"


def test_sdk_construction_failure_is_proven_not_sent(journal, fake_sdk):
    def invalid_order(**kwargs):
        raise ValueError("fixture schema mismatch")
    fake_sdk[0].StockOrder = invalid_order
    session = logged_session(journal)
    with pytest.raises(ExecutionEvidenceError, match="before any submission"):
        session.submit(intent())
    assert session._api.submissions == []
    assert journal.status()["orders"][0]["state"] == "rejected"
    assert journal.receipts() == []


def test_broker_rejection_is_not_local_fill_or_whole_account_failure(journal, fake_sdk):
    session = logged_session(journal)
    def reject(order):
        session._api.callback("SORDER", {
            "order": {"custom_field": order.custom_field, "action": "Buy",
                      "account": {"broker_id": "simulation-broker", "account_id": "simulation-account"}},
            "contract": {"code": "2330"},
            "operation": {"op_type": "New", "op_code": "88", "op_msg": "fixture rejection"}})
    session._api.on_place = reject
    session.submit(intent())
    assert journal.status()["orders"][0]["state"] == "rejected"
    assert journal.receipts() == []
    session.submit(intent(key="different-mode", market="different-mode"))
    assert len(session._api.submissions) == 2
    assert journal.receipts() == []


def test_closing_auction_cannot_receive_market_order(journal, fake_sdk, monkeypatch):
    monkeypatch.setattr(execution, "_now", lambda: NOW.replace(hour=13, minute=25))
    session = logged_session(journal)
    with pytest.raises(ExecutionEvidenceError, match="auction"):
        session.submit(intent())
    assert session._api.submissions == []
    session.submit(intent(price_type="LMT", order_type="ROD", price="1000"))
    assert len(session._api.submissions) == 1
    assert journal.receipts() == []
