from datetime import date, datetime, timedelta
import json

import pytest

from scripts.audit_tw_broker_first_trial import (
    JOURNALS, TAIPEI, _audit_snapshot, _rows, observe, opening_latency_join, reconcile_allocations,
)
from stockagent.live.tw_day_trade_hybrid_accounting import CONTRACT


def _scenario():
    base = dict(intent_id="intent", market="mode", simulation_only=True, production_order_possible=False)
    order = dict(order_id="order", quantity=3000)
    financial = order | dict(execution_intent_id="intent", simulation_only=True,
                             broker_first_accounting_contract=CONTRACT)
    events = [
        base | {"event": "broker_first_intent_admitted"},
        base | {"event": "broker_first_outcome_replaced", "broker_first_execution": {
            "broker_confirmed_shares": 1000, "paper_fallback_shares": 2000, "late_broker_shares": 0}},
        base | {"event": "broker_first_allocation_posted", "contract": CONTRACT,
                "new_quantity": 3000, "addition_orders": [order]},
        base | {"event": "broker_first_outcome_replaced", "broker_first_execution": {
            "broker_confirmed_shares": 3000, "paper_fallback_shares": 0, "late_broker_shares": 2000}},
        base | {"event": "broker_first_allocation_posted", "contract": CONTRACT,
                "new_quantity": 0, "addition_orders": [], "private_financial_adjustment": {"open_quantity_delta": 0}},
    ]
    return events, [financial], [financial], {"intent": ("mode", "opening", 3000)}


def test_missed_native_receipt_cannot_reuse_a_yesterday_or_stale_guardian(tmp_path):
    from scripts.audit_tw_broker_first_trial import guarded_failure_evidence
    stamp=datetime.fromisoformat("2026-12-14T09:19:00+08:00")
    file=tmp_path/"guardian.json"
    joined={"session_date":"2026-12-14","native_trial_status":"no_native_deals_observed_for_phase",
            "public_phases":{"phases":{"preopen":{"state":"missed_or_unverified","ready":False}}},
            "modes":{"m":{"from_open_ms":{"price_snapshot_coverage":80,"model_inputs_ready_including_provisional":100,"signal_ready":300,
                           "signal_published":500},"simulation_broker_fill_to_screen":{"state":"not_verified"}}}}
    g={"session_date":"2026-12-14","observed_at_taipei":stamp.isoformat(),"simulation_only":True,
       "production_order_possible":False,"repair_enabled":True,"function_inventory":{"issues":[{"scope":"source"}]}}
    for patch,expected in (({}, "fresh"),({"session_date":"2026-12-11"},"unverified_or_stale"),
                     ({"observed_at_taipei":(stamp-timedelta(seconds=121)).isoformat()},"unverified_or_stale"),
                     ({"production_order_possible":True},"unverified_or_stale")):
        file.write_text(json.dumps(g|patch))
        report=guarded_failure_evidence(joined,file,now=stamp)
        assert report["guardian"]==expected
        assert report["per_mode_first_missing_clock_or_result"]["m"]=="first_native_stockdeal_received"
        assert report["audit_orders_or_ledger_writes"] is False
        assert ("observed_service_issues" in report)==(expected=="fresh")


def test_late_receipt_replaces_previously_booked_paper_quantity():
    events, orders, fills, plans = _scenario()
    seen, booked, overlap, postings = reconcile_allocations(events, orders, fills, plans)
    assert booked == seen == {"intent": (3000, 0, 2000)}
    assert overlap == {("mode", "opening"): 2000}
    assert postings == {"intent": 2}


@pytest.mark.parametrize("fault", ["duplicate", "duplicate_selected_order", "extra_shares", "correction_adds_shares",
                                  "not_simulation"])
def test_audit_rejects_reposting(fault):
    events, orders, fills, plans = _scenario()
    if fault == "duplicate":
        fills.append(dict(fills[0]))
    elif fault == "duplicate_selected_order":
        events[2]["addition_orders"] = [dict(order_id="order", quantity=1500)] * 2
    elif fault == "extra_shares":
        events[-1]["new_quantity"] = 2000
    elif fault == "correction_adds_shares":
        events[-1]["private_financial_adjustment"]["open_quantity_delta"] = 2000
    else:
        events[-1]["production_order_possible"] = True
    with pytest.raises(ValueError):
        reconcile_allocations(events, orders, fills, plans)


def test_late_deal_reaching_an_unpriced_slot_is_not_an_overlap():
    events, orders, fills, plans = _scenario()
    del events[1:3]
    events[-1].update(new_quantity=3000, addition_orders=[dict(order_id="order", quantity=3000)])
    _, booked, overlap, _ = reconcile_allocations(events, orders, fills, plans)
    assert booked["intent"] == (3000, 0, 2000)
    assert overlap.total() == 0


def test_no_real_window_never_opens_an_engine_owner(monkeypatch, tmp_path):
    monkeypatch.setattr("scripts.audit_tw_broker_first_trial.native_owner_pid",
                        lambda *args, **kwargs: pytest.fail("opened native owner before session"))
    result = observe(tmp_path, {}, day=date(2026, 11, 20), checkpoint="opening",
                     now=lambda: datetime(2026, 11, 19, 9, 10, tzinfo=TAIPEI))
    assert result["status"] == "outside_requested_window"


def test_journal_cursor_reads_only_the_session_suffix(tmp_path):
    old = b'{"session_date":"2026-11-20","value":"already_verified"}\n'
    target = {"session_date": "2026-11-20", "value": "new_delta"}
    tail = json.dumps(target).encode() + b"\n"
    journal = tmp_path / "fills.jsonl"
    journal.write_bytes(old + tail + b'{"uncommitted":true}')
    assert list(_rows(journal, len(old), len(old) + len(tail), "2026-11-20")) == [target]


def test_audit_joins_native_sqlite_and_actual_committed_engine_rows(tmp_path):
    from scripts.run_tw_day_trade_simulation import _write_preopen_readiness
    from stockagent.live.tw_day_trade_broker_first import LocalPaperResult
    from stockagent.live.tw_stock_simulation_execution import BROKER_JOURNAL_NAME, StockSimulationJournal
    from test_tw_stock_simulation_execution import (
        ACCOUNT, NOW, _booked_entry_terms, _engine_with_admitted_signal, claim, deal, hybrid_decision,
    )

    clock = [NOW]
    engine, spec = _engine_with_admitted_signal(tmp_path, clock=lambda: clock[0])
    root, day, market = engine.state_dir, NOW.date(), spec.market
    starts = {name: {"verified_prefix_bytes": (root / name).stat().st_size if (root / name).exists() else 0}
              for name in JOURNALS}
    proof = {"plan": {"signal_ids": {market: "accepted-signal"}}, "ledger_prefixes": starts}
    _write_preopen_readiness(root, session_date=day.isoformat(), component="shioaji_broker_first",
                            status="ready", observed=NOW.replace(hour=8, minute=55),
                            details={"broker_flat_attested": True})
    journal = StockSimulationJournal(root / BROKER_JOURNAL_NAME, account_key=ACCOUNT)
    try:
        journal.seal_broker_first_session(day)
        plan = hybrid_decision()
        key = plan.intent.key
        fallback = LocalPaperResult(key, 3000, "995", NOW, "fenced_quote")
        engine.admit_broker_first_intents(market, now=NOW, journal=journal,
            candidates=[(plan, "accepted-signal", fallback, _booked_entry_terms(market))])
        native = journal.reserve_broker_first_route(plan.intent, phase=plan.phase,
                                                   send_by=plan.send_by, report_by=plan.report_by)
        row = claim(journal, native)
        assert journal.stock_deal(deal(row["tag"]), received_at=NOW)
        clock[0] = plan.report_by
        engine.reconcile_broker_first_intents(market, now=clock[0], journal=journal, keys=[key])
        assert engine.apply_broker_first_bookings(market, keys=[key], now=clock[0]) == 1
        at_deadline = _audit_snapshot(root, proof, day)
        assert at_deadline["broker_ready_for_session"] is True
        assert at_deadline["late_overlap_shares_verified"] == 0
        clock[0] += timedelta(seconds=1)
        late = deal(row["tag"], exchange_seq="late", quantity=2, price=1005)
        assert journal.stock_deal(late, received_at=clock[0])
        assert not journal.stock_deal(late, received_at=clock[0])
        pending = _audit_snapshot(root, proof, day)
        assert pending["pending_receipt_attribution_intents"] == 1
        engine.reconcile_broker_first_intents(market, now=clock[0], journal=journal, keys=[key])
        final_unapplied = _audit_snapshot(root, proof, day)
        assert final_unapplied["pending_financial_posting_intents"] == 1
        assert engine.apply_broker_first_bookings(market, keys=[key], now=clock[0]) == 1
        final = _audit_snapshot(root, proof, day)
        opening = final["mode_phases"][market]["opening"]
        assert final["native_receipts"] == 2 and opening["booked_shares"] == 3000
        assert final["late_overlap_shares_verified"] == 2000 and opening["paper_fallback_shares"] == 0
        assert opening["stockdeal_receipt_clocks_by_signal"] == {"accepted-signal": {
            "first_received_at": NOW.isoformat(), "last_received_at": clock[0].isoformat(),
            "timestamped_receipts": 2, "broker_posted_shares": 3000, "paper_posted_shares": 0,
            "broker_received_shares": 3000, "timestamped_shares": 3000,
        }}
        assert final["pending_financial_posting_intents"] == final["pending_receipt_attribution_intents"] == 0
    finally:
        journal.close()


@pytest.mark.parametrize("malformed", [None, "different_browser_signal", "different_deal_signal", "missing_quote",
                                       "reload", "partial_native", "late", "not_reconciled","zero_target","zero_with_deal"])
def test_opening_join_separates_authoritative_receipt_from_paper_commit_and_dom(malformed):
    from stockagent.live.public_dashboards import public_paper_signal_key

    day = date(2026, 11, 23)
    at = lambda ms: f"{day}T09:00:00.{ms:03d}+08:00"
    signal = "published"
    market = "model"
    key = public_paper_signal_key({"market": market, "session_date": str(day), "signal_id": signal})
    daily = {"contract": "daily_native_opening_latency_audit_v1", "session_date": str(day),
             "simulation_only": True, "expected_markets": [market], "scope_matches_preopen": True,
             "opening_publication_slo": {"modes": {market: {"state": "published", "signal_id": signal,
                                                             "artifact_published_at": at(400)}}},
             "mode_timings": {market: {"ready": [{"signal_id": signal, "signal_ready_at": at(330),
                 "stages": {"input_ready_from_open_ms": 240.0},
                 "artifact_published_at": at(400), "price_receipt_timing": {
                     "quality":"observed", "coverage_receipt_at": None if malformed == "missing_quote" else at(200)}}]}},
             "browser_end_to_end": {"scheduled_public_browser_launch_valid": True, "clock": {"stable": True},
                "same_document_from_before_open": malformed != "reload",
                "modes": {market: {"state": "observed", "public_signal_key": "other" if malformed ==
                     "different_browser_signal" else key, "target_committed_at": at(700),
                     "filled_shares": 0 if malformed in {"zero_target","zero_with_deal"} else 3000,
                     "requested_shares": 0 if malformed in {"zero_target","zero_with_deal"} else 3000,"unfilled_shares": 0,
                     "browser_received_from_open_ms": 830.0, "browser_painted_from_open_ms":800.0,
                     "target_state":"no_execution_required" if malformed in {"zero_target","zero_with_deal"} else "filled"}}}}
    trial = {"session_date": str(day), "checkpoint": "opening", "read_only": True, "orders_sent_by_audit": 0,
             "broker_ready_for_session":malformed != "not_reconciled", "status":"consistency_verified_for_observed_activity",
             "mode_phases": {market: {"opening": {"stockdeal_receipt_clocks_by_signal": {
                 "other" if malformed == "different_deal_signal" else signal: {"first_received_at": at(530),
                     "last_received_at": at(810 if malformed=="late" else 690), "timestamped_receipts": 2,
                     "broker_posted_shares": 2000 if malformed=="partial_native" else 3000,
                     "paper_posted_shares": 1000 if malformed=="partial_native" else 0,
                     "broker_received_shares":3000,"timestamped_shares":3000}}}}}}
    if malformed=="zero_target":
        trial["mode_phases"][market]["opening"]={"intents":0,"stockdeal_receipt_clocks_by_signal":{}}
    result = opening_latency_join(daily, trial, day=day)["modes"][market]
    assert result["from_open_ms"]["public_view_received"] == (None if malformed == "different_browser_signal" else 830)
    assert result["first_native_stockdeal_after_publication_ms"] == (None if malformed in {"different_deal_signal","zero_target"} else 130)
    assert result["from_open_ms"]["model_inputs_ready_including_provisional"] == 240
    assert result["accepted_model_input_to_signal_ready_ms"] == 90
    native = result["simulation_broker_fill_to_screen"]
    chain = result["quote_to_native_execution_paint"]
    if malformed is None:
        assert chain["state"]=="observed_within_goal" and chain["snapshot_to_paint_ms"]==600
        assert (chain["snapshot_to_signal_ms"],chain["signal_to_publish_ms"],chain["published_to_first_stockdeal_ms"]) == (130,70,130)
    elif malformed == "zero_target":
        assert chain["state"]=="not_applicable_no_order_required" and chain["snapshot_to_paint_ms"] is None
    else:
        assert chain["state"]=="not_verified" and chain["snapshot_to_paint_ms"] is None
    if malformed in {None,"missing_quote"}:
        assert native["state"] == "observed_within_goal"
        assert (native["first_stockdeal_to_target_paint_ms"],native["last_stockdeal_to_target_paint_ms"]) == (270,110)
    elif malformed=="zero_target":
        assert native["state"]=="not_applicable_no_order_required" and native["first_stockdeal_to_target_paint_ms"] is None
    else:
        assert native["state"]=="not_verified" and native["first_stockdeal_to_target_paint_ms"] is None
    assert result["state"] == ("incomplete_evidence" if malformed in {"missing_quote", "different_browser_signal"}
                                else "measured_within_goal")
    if malformed is None:
        assert result["largest_measured_stage"] == "signal_published_to_paper_target_committed"
