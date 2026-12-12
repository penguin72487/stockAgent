#!/usr/bin/env python3
"""Read-only session proof joining native simulation receipts to committed paper postings."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, time
from decimal import Decimal
import json
import math
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json
from scripts.audit_tw_day_trade_restart import committed_financial_fence
from stockagent.live.paper_journal import open_paper_journal_range
from stockagent.live.paper_mode_snapshot import read_paper_state
from stockagent.live.service_code_release import configured_release, native_owner_pid, verify_owner_namespace
from stockagent.live.tw_day_trade_broker_first import BrokerFirstDecision, LEDGER_FIELD, _intent_digest
from stockagent.live.tw_day_trade_hybrid_accounting import CONTRACT, CURSORS
from stockagent.live.tw_stock_simulation_execution import BROKER_FILL, BROKER_JOURNAL_NAME, StockSimulationJournal

ROOT = Path(__file__).resolve().parents[1]
STATE_DIR = ROOT / "artifacts/live/tw_day_trade_simulation"
TAIPEI = ZoneInfo("Asia/Taipei")
WINDOWS = {"opening": (time(9, 10), time(9, 15)), "intraday": (time(12, 5), time(12, 10)),
           "closing": (time(13, 45), time(14))}
JOURNALS = ("events.jsonl", "orders.jsonl", "fills.jsonl")


class SnapshotChanged(RuntimeError):
    """A concurrent writer committed; never accept a mixed snapshot."""


def _json(path):
    return json.loads(path.read_bytes())


def _phase(phase, signal_at):
    if phase in {"passive_exit", "force_exit", "closing_auction"}:
        return "closing"
    return "opening" if phase == "entry" or signal_at.time() < time(9, 1) else "intraday"


def _rows(path, start, end, day):
    if not 0 <= start <= end or end - start > 128 * 1024**2:
        raise ValueError("session journal range shrank or exceeded the audit budget")
    if start == end:
        return
    with open_paper_journal_range(path, minimum_offset=start) as stream:
        while stream.tell() < end:
            line = stream.readline(end - stream.tell())
            if not line.endswith(b"\n"):
                raise SnapshotChanged("session journal range does not end at a committed row")
            row = json.loads(line)
            if row.get("session_date") == day:
                yield row


def reconcile_allocations(events, orders, fills, plans):
    """Independently prove the quantity conservation of every committed revision."""
    observed = {}
    booked = {}
    additions = {}
    overlap = Counter()
    posting_counts = Counter()
    for row in events:
        kind = row.get("event")
        if kind not in {"broker_first_intent_admitted", "broker_first_outcome_replaced",
                        "broker_first_allocation_posted"}:
            continue
        key = row["intent_id"]
        if (key not in plans or plans[key][0] != row.get("market")
                or row.get("simulation_only") is not True or row.get("production_order_possible") is not False):
            raise ValueError("event not attributable to a committed simulation intent")
        if kind == "broker_first_intent_admitted":
            if key in observed:
                raise ValueError("simulation intent admitted more than once")
            observed[key] = (0, 0, 0)
        elif kind == "broker_first_outcome_replaced":
            outcome = row["broker_first_execution"]
            value = tuple(outcome[name] for name in
                          ("broker_confirmed_shares", "paper_fallback_shares", "late_broker_shares"))
            if (key not in observed or any(type(n) is not int or n < 0 for n in value)
                    or value[0] < observed[key][0] or not observed[key][2] <= value[2] <= value[0]
                    or sum(value[:2]) > plans[key][2]):
                raise ValueError("invalid broker or paper share revision")
            observed[key] = value
        else:
            broker, paper, late = observed[key]
            old_broker, old_paper, old_late = booked.get(key, (0, 0, 0))
            new = broker + paper - old_broker - old_paper
            legs = row["addition_orders"]
            correction = row.get("private_financial_adjustment")
            if (row.get("contract") != CONTRACT or type(row.get("new_quantity")) is not int
                    or new < 0 or row["new_quantity"] != new
                    or sum(leg["quantity"] for leg in legs) != new
                    or (correction is not None and correction["open_quantity_delta"] != 0)):
                raise ValueError("posting added previously covered shares")
            for leg in legs:
                order_id, quantity = leg["order_id"], leg["quantity"]
                if order_id in additions or type(quantity) is not int or quantity <= 0:
                    raise ValueError("duplicate or invalid posted order")
                additions[order_id] = (key, quantity)
            # In a mixed batch, on-time deals might have consumed paper first.
            # Count only the overlap that must have come from a late deal.
            replaced = min(old_paper, broker - old_broker)
            overlap[plans[key][:2]] += max(0, replaced - ((broker - old_broker) - (late - old_late)))
            posting_counts[key] += 1
            booked[key] = broker, paper, late
    if set(observed) != set(plans):
        raise ValueError("committed simulation intent lacks its admission event")
    for source in (orders, fills):
        actual = {}
        for row in source:
            if row.get("broker_first_accounting_contract") != CONTRACT:
                continue
            order_id = row["order_id"]
            if order_id in actual or row.get("simulation_only") is not True:
                raise ValueError("duplicate or non-simulation financial row")
            actual[order_id] = row["execution_intent_id"], row["quantity"]
        if actual != additions:
            raise ValueError("financial rows disagree with unique posting legs")
    return observed, booked, overlap, posting_counts


def _audit_snapshot(state_dir, proof, day):
    before = committed_financial_fence(state_dir)
    state = read_paper_state(state_dir / "state.json", use_cache=False)
    modes = state["modes"]
    if set(modes) != set(proof["plan"]["signal_ids"]):
        raise ValueError("live strategy roster does not match the eight deployed modes")
    plans, records, owners = {}, {}, set()
    for market, mode in modes.items():
        book = mode.get(LEDGER_FIELD) or {}
        for key, record in (book.get("intents") or {}).items():
            if record["decision"]["intent"]["session_date"] != day.isoformat():
                continue
            decision = BrokerFirstDecision.from_ledger_payload(record["decision"])
            if decision.intent.key != key or decision.intent.market != market:
                raise ValueError("broker simulation decision is assigned to the wrong mode")
            intent = _intent_digest(key)
            plans[intent] = (market, _phase(decision.phase, decision.intent.signal_at), decision.intent.shares)
            records[intent] = (decision, record, (mode.get(CURSORS) or {}).get(key))
            owners.add((book["account"], book["journal_id"]))
    rows = [_rows(state_dir / name, proof["ledger_prefixes"][name]["verified_prefix_bytes"],
                  before["journals"][name][2], day.isoformat()) for name in JOURNALS]
    observed, booked, overlap, postings = reconcile_allocations(*rows, plans)
    readystate = _json(state_dir / "preopen_readiness.json")
    readiness = (readystate.get("components") or {}).get("shioaji_broker_first") or {}
    counts = defaultdict(Counter)
    deal_clocks = defaultdict(dict)
    by_signal = defaultdict(Counter)
    evidence_ids = set()
    pending_native, pending_posting = 0, 0
    if len(owners) > 1:
        raise ValueError("multiple native simulation owners were attributed")
    if owners:
        account, journal_id = next(iter(owners))
        store = StockSimulationJournal.open_retained_evidence(
            state_dir / BROKER_JOURNAL_NAME, account_key=account, journal_id=journal_id)
        try:
            store.db.execute("BEGIN")  # pin a single read-only broker receipt snapshot
            if not store.has_broker_first_session(day):
                raise ValueError("native simulation journal is not sealed for this session")
            for intent, (decision, record, cursor) in records.items():
                counts_for = counts[plans[intent][:2]]
                signal_id = record.get("signal_id")
                if not isinstance(signal_id, str) or not signal_id:
                    raise ValueError("native simulation posting has no signal identity")
                counts_for["intents"] += 1
                outcome = record.get("outcome")
                evidence = store.outcome_evidence(decision.intent)
                confirmed, late, terms = 0, 0, []
                for fill in evidence["fills"]:
                    receipt_id = fill["receipt_id"]
                    if (receipt_id in evidence_ids or fill.get("simulation_only") is not True
                            or fill.get("broker_confirmed") is not True or fill.get("fill_contract") != BROKER_FILL):
                        raise ValueError("duplicate or unattributed native simulation deal")
                    evidence_ids.add(receipt_id)
                    terms.append({name: fill[name] for name in
                                  ("receipt_id", "shares", "price", "fill_at", "first_received_at")})
                    confirmed += fill["shares"]
                    if fill["first_received_at"]:
                        received = datetime.fromisoformat(fill["first_received_at"])
                        if received.tzinfo is None or received.astimezone(TAIPEI).date() != day:
                            raise ValueError("native StockDeal receipt has an invalid session clock")
                        if received > decision.report_by:
                            late += fill["shares"]
                        clock = deal_clocks[plans[intent][:2]].setdefault(signal_id,
                            {"first": received, "last": received, "receipts": 0})
                        clock["first"] = min(clock["first"], received)
                        clock["last"] = max(clock["last"], received)
                        clock["receipts"] += 1
                last = observed[intent]
                published = (outcome or {}).get("broker_receipt_terms", [])
                if (published != terms[:len(published)]
                        or (outcome and (
                            outcome.get("simulation_only") is not True
                            or outcome.get("production_order_possible") is not False
                            or outcome["broker_receipt_ids"] != [item["receipt_id"] for item in published]
                            or last[0] != sum(item["shares"] for item in published)
                            or Decimal(outcome["broker_notional_twd"]) != sum(
                                item["shares"] * Decimal(item["price"]) for item in published)))
                        or last != ((outcome or {}).get("broker_confirmed_shares", 0),
                                    ((outcome or {}).get("paper_fallback") or {}).get("shares", 0),
                                    (outcome or {}).get("late_broker_shares", 0))):
                    raise ValueError("native evidence, published result or append-only observation disagree")
                pending_native += int(len(terms) > len(published))
                b, p, _ = booked.get(intent, (0, 0, 0))
                signal_amounts = by_signal[(*plans[intent][:2], signal_id)]
                signal_amounts["broker_posted_shares"] += b
                signal_amounts["paper_posted_shares"] += p
                signal_amounts["broker_received_shares"] += confirmed
                signal_amounts["timestamped_shares"] += sum(f["shares"] for f in terms if f["first_received_at"])
                if (b, p, b + p) != tuple((cursor or {}).get(k, 0) for k in ("broker_shares", "paper_shares", "shares")):
                    raise ValueError("financial cursor disagrees with committed postings")
                pending_posting += int((b, p) != last[:2])
                counts_for.update(native_orders=int(evidence["native_order_shares"] > 0),
                                  native_receipts=len(terms), broker_confirmed_shares=confirmed,
                                  late_reported_shares=late, booked_shares=b + p, paper_fallback_shares=p,
                                  posting_revisions=postings[intent])
        finally:
            store.close()
    if before != committed_financial_fence(state_dir):
        raise SnapshotChanged("paper commit changed during the read")
    return {
        "mode_phases": {market: {phase: (dict(counts[market, phase])
                        | {"late_overlap_shares_verified": overlap[market, phase],
                           "stockdeal_receipt_clocks_by_signal": {
                               key: {"first_received_at": item["first"].isoformat(),
                                     "last_received_at": item["last"].isoformat(),
                                     "timestamped_receipts": item["receipts"], **by_signal[market, phase, key]}
                               for key, item in deal_clocks[market, phase].items()}})
                        for phase in WINDOWS} for market in modes},
        "native_receipts": len(evidence_ids), "late_overlap_shares_verified": overlap.total(),
        "pending_receipt_attribution_intents": pending_native, "pending_financial_posting_intents": pending_posting,
        "state_revision": before["state_revision"],
        "broker_ready_for_session": (readystate.get("session_date") == day.isoformat()
            and readystate.get("simulation_only") is True and readystate.get("production_order_possible") is False
            and readiness.get("status") == "ready"
            and (readiness.get("details") or {}).get("broker_flat_attested") is True),
    }


def observed_deployment_release(proof, day):
    plan = proof.get("plan") or {}
    if (proof.get("inventory_restored_exactly") is not True or plan.get("engine_only") is not True
            or len(plan.get("signal_ids") or {}) != 8):
        return None
    source = proof.get("engine_source_release")
    if proof.get("status") == "accepted" and isinstance(source, dict):
        value = source.get("receipt")
    elif proof.get("status") == "accepted_preserved_inventory" and isinstance(source, str):
        from scripts.observe_tw_day_trade_signal_phases import EXPECTED
        policy = proof.get("native_daily_policy") or {}
        admission = proof.get("daily_simulation_admission") or {}
        try:
            first = date.fromisoformat(policy["simulation_eligible_from"])
        except (KeyError, TypeError, ValueError):
            return None
        if (first > day or set(plan["signal_ids"]) != EXPECTED or policy.get("release") != source
                or policy.get("preopen_broker_reconciliation_required") is not True
                or admission.get("contract") != "eight_mode_daily_simulation_gated_cutover_v1"
                or admission.get("not_before") != first.isoformat() or admission.get("simulation_only") is not True
                or admission.get("production_order_possible") is not False
                or plan.get("preserve_open_inventory") is not True or proof.get("complete_mode_values_verified") is not True
                or (proof.get("engine_ack") or {}).get("matched") is not True):
            return None
        value = source
    else:
        return None
    return Path(value) if isinstance(value,str) and Path(value).is_absolute() else None


def observe(state_dir, proof, *, day, checkpoint, now):
    start, end = WINDOWS[checkpoint]
    stamp = now()
    if stamp.date() != day or not start <= stamp.time() < end:
        return {"status": "outside_requested_window"}
    release = observed_deployment_release(proof, day)
    if release is None:
        return {"status": "deployment_not_verified"}
    if configured_release(ROOT, role="engine") != release:
        return {"status": "deployment_not_verified"}
    pid = native_owner_pid(ROOT, role="engine")
    verify_owner_namespace(release, ROOT, pid, role="engine")
    for attempt in range(8):
        try:
            result = _audit_snapshot(state_dir, proof, day)
        except (SnapshotChanged, RuntimeError, ValueError, KeyError, OSError) as exc:
            if attempt == 7:
                raise ValueError("no consistent simulation posting evidence: " + str(exc)) from exc
            sleep(0.4)
        else:
            if pid != native_owner_pid(ROOT, role="engine") or configured_release(ROOT, role="engine") != release:
                return {"status": "engine_changed_during_observation"}
            target = [phases[checkpoint] for phases in result["mode_phases"].values()]
            exercised = sum(item.get("native_receipts", 0) > 0 for item in target)
            waiting = result["pending_receipt_attribution_intents"] + result["pending_financial_posting_intents"]
            status = ("consistency_verified_for_observed_activity" if exercised and not waiting
                      else "attribution_pending" if waiting else "no_native_deals_observed_for_phase")
            return result | {"status": status, "checkpoint_modes_with_native_deals": exercised,
                             "late_replacement": ("verified_for_observed_overlap"
                                                  if result["late_overlap_shares_verified"] and not waiting
                                                  else "not_yet_verified" if waiting else "no_late_overlap_observed")}


def opening_latency_join(daily: dict, trial: dict, *, day: date) -> dict:
    """Join original signal, callback, committed target and observed DOM clocks."""
    from stockagent.live.public_dashboards import public_paper_signal_key
    from scripts.tw_public_observed_release import verified_commit

    day_text = day.isoformat()
    scope = daily.get("expected_markets") or []
    if (daily.get("contract") != "daily_native_opening_latency_audit_v1"
            or daily.get("session_date") != day_text or daily.get("simulation_only") is not True
            or len(scope) != len(set(scope)) or not scope
            or trial.get("session_date") != day_text or trial.get("checkpoint") != "opening"
            or trial.get("read_only") is not True or trial.get("orders_sent_by_audit") != 0):
        raise ValueError("opening latency input receipts disagree on session or audit scope")
    trial_modes = trial.get("mode_phases") or {}
    if trial_modes and set(trial_modes) != set(scope):
        raise ValueError("the observed broker roster differs from the opening audit")
    gate = datetime.combine(day, time(9), tzinfo=TAIPEI)

    def offset(stamp):
        try:
            instant = datetime.fromisoformat(stamp)
            if instant.tzinfo is None or instant.astimezone(TAIPEI).date() != day or instant < gate:
                return None
            return round((instant - gate).total_seconds() * 1000, 3)
        except (TypeError, ValueError):
            return None

    browser = daily.get("browser_end_to_end") or {}
    pub = (daily.get("opening_publication_slo") or {}).get("modes") or {}
    mode_timings = daily.get("mode_timings") or {}
    one_second = next((d.get("source_at_deadline") for d in daily.get("deadlines", [])
                       if d.get("target_ms") == 1000), None)
    output = {"contract": "session_open_quote_publication_stockdeal_paper_dom_v1",
              "session_date": day_text, "goal_ms": 1000, "scope_matches_preopen": daily.get("scope_matches_preopen"),
              "external_source_at_one_second": one_second, "native_trial_status": trial.get("status"),
              "browser_local_clock_stable": (browser.get("clock") or {}).get("stable") is True,
              "native_execution_browser_release_commit":verified_commit(browser.get("public_release_readback"),manifests_in=ROOT),
              "simulation_only": True, "modes": {}}
    for market in scope:
        pointer = pub.get(market) or {}
        signal_id = pointer.get("signal_id") if pointer.get("state") == "published" else None
        attempt = next((a for a in (mode_timings.get(market) or {}).get("ready", [])
                        if signal_id and a.get("signal_id") == signal_id
                        and a.get("artifact_published_at") == pointer.get("artifact_published_at")), {})
        source = attempt.get("price_receipt_timing") or {}
        native = ((trial_modes.get(market) or {}).get("opening") or {}).get(
            "stockdeal_receipt_clocks_by_signal") or {}
        deal = (native.get(signal_id) or {}) if signal_id else {}
        view = (browser.get("modes") or {}).get(market) or {}
        public_key = public_paper_signal_key({"market": market, "session_date": day_text, "signal_id": signal_id})
        if not (view.get("state") == "observed" and browser.get("scheduled_public_browser_launch_valid") is True
                and public_key is not None and view.get("public_signal_key") == public_key):
            view = {}
        input_ready = (attempt.get("stages") or {}).get("input_ready_from_open_ms")
        if (not isinstance(input_ready, (float, int)) or isinstance(input_ready, bool)
                or not math.isfinite(input_ready) or input_ready < 0):
            input_ready = None
        clocks = {"price_snapshot_coverage": offset(source.get("coverage_receipt_at")),
                  # Admissible model input can include a marked last-trade
                  # reference. It is not the timestamp of complete live quotes.
                  "model_inputs_ready_including_provisional": input_ready,
                  "signal_ready": offset(attempt.get("signal_ready_at")),
                  "signal_published": offset(pointer.get("artifact_published_at")) if signal_id else None,
                  "first_native_stockdeal_received": offset(deal.get("first_received_at")),
                  "last_observed_native_stockdeal_received": offset(deal.get("last_received_at")),
                  "paper_target_committed": offset(view.get("target_committed_at")),
                  "public_view_received": view.get("browser_received_from_open_ms")}
        stages = {}
        for before, after in zip(("open", "price_snapshot_coverage", "signal_ready", "signal_published",
                                  "paper_target_committed"), ("price_snapshot_coverage", "signal_ready",
                                  "signal_published", "paper_target_committed", "public_view_received"), strict=True):
            left = 0 if before == "open" else clocks[before]
            right = clocks[after]
            if left is not None and isinstance(right, (float, int)) and not isinstance(right, bool) and 0 <= left <= right:
                stages[f"{before}_to_{after}"] = round(right - left, 3)
        native_to = None
        input_to_ready = (round(clocks["signal_ready"] - input_ready, 3)
                          if input_ready is not None and clocks["signal_ready"] is not None
                          and input_ready <= clocks["signal_ready"] else None)
        published, deal_first = (clocks[key] for key in ("signal_published", "first_native_stockdeal_received"))
        if published is not None and deal_first is not None and published <= deal_first:
            native_to = round(deal_first - published, 3)
        rendered = clocks["public_view_received"]
        # The legacy SLO is a *paper-target* measurement. A displayed
        # fallback, a late unposted deal or a different browser document is
        # not proof of native simulated fills on screen.
        painted = view.get("browser_painted_from_open_ms")
        last_deal = clocks["last_observed_native_stockdeal_received"]
        committed = clocks["paper_target_committed"]
        qty = view.get("filled_shares")
        phase_counts=(trial_modes.get(market) or {}).get("opening")
        verified_no_target = (view.get("target_state")=="no_execution_required" and signal_id is not None and not deal
            and trial.get("broker_ready_for_session") is True and isinstance(phase_counts,dict)
            and type(phase_counts.get("intents")) is int and phase_counts["intents"]==0
            and output["scope_matches_preopen"] is True and trial.get("status") in
                {"consistency_verified_for_observed_activity","no_native_deals_observed_for_phase"}
            and browser.get("same_document_from_before_open") is True and output["browser_local_clock_stable"]
            and all(type(view.get(k)) is int and view[k]==0 for k in ("filled_shares","requested_shares","unfilled_shares")))
        native_paint = (trial.get("broker_ready_for_session") is True
            and trial.get("status") == "consistency_verified_for_observed_activity"
            and browser.get("same_document_from_before_open") is True and output["browser_local_clock_stable"]
            and output["scope_matches_preopen"] is True and view.get("target_state") == "filled"
            and type(qty) is int and qty>0 and qty==view.get("requested_shares") and view.get("unfilled_shares")==0
            and deal.get("broker_posted_shares")==qty==deal.get("broker_received_shares")==deal.get("timestamped_shares")
            and deal.get("paper_posted_shares")==0 and native_to is not None
            and all(type(v) in (int,float) and math.isfinite(v) for v in (last_deal,committed,painted,rendered))
            and deal_first<=last_deal<=committed<=painted<=rendered)
        # A real StockDeal-to-paint duration can exist without an observed price
        # receive clock. Keep the shorter measurement; never relabel it as the full chain.
        quote = clocks["price_snapshot_coverage"]
        ready = clocks["signal_ready"]
        quote_chain = bool(native_paint and source.get("quality") in {"observed","observed_reused_snapshot"}
            and quote is not None and ready is not None and quote <= ready <= published)
        state = ("measured_over_goal" if any(v > 1000 for v in (published, deal_first, rendered)
                                              if isinstance(v, (float, int))) else
                 "measured_within_goal" if len(stages) == 5 and rendered is not None and rendered <= 1000
                 and output["browser_local_clock_stable"] and output["scope_matches_preopen"] is True else
                 "incomplete_evidence")
        output["modes"][market] = {"state": state, "signal_id": signal_id, "from_open_ms": clocks,
            "quote_to_native_execution_paint": {
                "state": ("observed_within_goal" if painted<=1000 else "observed_over_goal") if quote_chain else
                         ("not_applicable_no_order_required" if verified_no_target else "not_verified"),
                "snapshot_to_signal_ms": round(ready-quote,3) if quote_chain else None,
                "signal_to_publish_ms": round(published-ready,3) if quote_chain else None,
                "published_to_first_stockdeal_ms": native_to if quote_chain else None,
                "last_stockdeal_to_paint_ms": round(painted-last_deal,3) if quote_chain else None,
                "snapshot_to_paint_ms": round(painted-quote,3) if quote_chain else None,
                "boundary": "original same-input snapshot coverage receipt, not all symbols' first market trade"},
            "simulation_broker_fill_to_screen": {
                "state": (("observed_within_goal" if painted<=1000 else "observed_over_goal") if native_paint else
                          "not_applicable_no_order_required" if verified_no_target else "not_verified"),
                "first_stockdeal_to_target_paint_ms": round(painted-deal_first,3) if native_paint else None,
                "last_stockdeal_to_target_paint_ms": round(painted-last_deal,3) if native_paint else None,
                "publication_to_target_paint_ms": round(painted-published,3) if native_paint else None,
                "open_to_target_paint_ms": painted if native_paint else None,
                "same_document_witness":browser.get("same_document_from_before_open") is True,
                "boundary":"foreground target quantity paint; independently attributed simulated StockDeals"},
            "nonoverlapping_stages_ms": stages,
            "largest_measured_stage": max(stages, key=stages.get) if stages else None,
            "first_native_stockdeal_after_publication_ms": native_to,
            "accepted_model_input_to_signal_ready_ms": input_to_ready,
            "native_stockdeal_timestamped_receipts": deal.get("timestamped_receipts", 0),
            "paper_target_state": view.get("target_state"),
            "model_input_snapshot": {key: source.get(key) for key in
                ("quality", "input_coverage_basis", "resolved_input_count", "required_count")},
            "recorded_internal_timings_ms": attempt.get("stages") or {},
            "cuda_forward_stages": attempt.get("cuda_forward_stages"),
            "dense_input_transport": attempt.get("dense_input_transport"),
            "factorized_input_transport": attempt.get("factorized_input_transport")}
    return output


def public_four_phase_readback(day, *, directory, observed, calendar_state=None):
    """Join the original, already-armed tabs. No new navigation or requests."""
    from scripts.observe_tw_day_trade_signal_phases import EXPECTED
    from scripts.tw_public_observed_release import verified_commit
    from scripts.tw_day_trade_guardian_evidence import scheduled_phase_evidence, scheduled_rollover_evidence
    from stockagent.live.market_status import tw_stock_day_decision

    if observed.tzinfo is None or observed.astimezone(TAIPEI).date() < day:
        raise ValueError("future phase observations cannot be reconstructed")
    if calendar_state is None:
        decision = tw_stock_day_decision(day, observed=observed, parquet_root=ROOT/"data_tw_public/stocks")
        calendar_state = "open" if decision.is_session else "closed" if decision.status=="closed" else "unknown"
    until = min(observed,datetime.combine(day,time.max,TAIPEI))
    source_proofs={}
    args = dict(directory=directory, observed=until, session_state=calendar_state, expected=EXPECTED, source_proofs=source_proofs)
    gates = scheduled_phase_evidence(**args)
    gates["rollover"] = scheduled_rollover_evidence(**args)
    rows={}
    for phase in ("rollover","preopen","futures_preopen","opening"):
        gate=gates[phase]
        # The observer atomically republishes its receipt while running. Do not
        # reopen its path and pair readiness from one generation with timings from another.
        raw = source_proofs.get(phase,{}) if gate.get("receipt") else {}
        timings=(raw.get("coherent_rollover_reference_readback") if phase=="rollover" else raw.get("mode_timings")) or {}
        fields=("state","published_at","signal_ready_at","data_ready_at","browser_painted_at","painted_at",
                "rollover_to_visible_ms","phase_to_visible_ms","data_ready_to_published_ms","published_to_visible_ms",
                "data_ready_to_visible_ms","data_ready_to_signal_ready_ms","signal_ready_to_published_ms",
                "intentional_wait_for_phase_ms","phase_admitted_to_visible_ms", "quote_snapshot_ready_at",
                "input_ready_basis","price_coverage_ready_at","diagnostic_flags","browser_blocker","new_signal_at_rollover")
        release = raw.get("public_release_readback") or {}
        commit = verified_commit(release,manifests_in=ROOT)
        # 08:00 is a change of display date, not a new quote/model run.
        if phase=="rollover":
            clock = gate.get("rollover_to_mode_visible_ms") or {}
            clock_goal = {m:"unverified" if type(clock.get(m)) not in {int,float} or not math.isfinite(clock[m]) or clock[m]<0
                          else "within_target" if clock[m]<=1000 else "over_target" for m in EXPECTED}
        else:
            target = raw.get("latency_target") or {}
            partition = target.get("data_ready_to_visible_ms") or {}
            clock_goal={}
            for m in EXPECTED:
                states=[key for key in ("within_target","over_target","unverified") if m in partition.get(key,[])]
                clock_goal[m]=states[0] if len(states)==1 and target.get("diagnostic_only") is False and target.get("target_ms")==1000 else "unverified"
        rows[phase]={**gate, "display_gate_ready":gate.get("ready"),
            "ready":False if gate.get("ready") is True and not commit else gate.get("ready"),
            "state":"release_unverified" if gate.get("ready") is True and not commit else gate.get("state"),
            "ledger_execution_applicable":phase=="opening",
            "execution_boundary": {"rollover":"prior_close_reference_only_no_new_signal",
                "preopen":"preopen_reference_only", "futures_preopen":"stock_futures_reference_only",
                "opening":"requires_independent_native_simulation_stockdeal"}[phase],
            "same_document_release_commit":commit,
            "same_document_release_status": "verified" if commit else "unverified",
            "same_document_release_reasons":release.get("reasons") or ([] if commit else ["missing_or_invalid_receipt"]),
            "phase_latency_target":raw.get("latency_target") if phase != "rollover" else None,
            "per_mode_one_second":clock_goal,
            "per_mode":{m:{key:timings[m][key] for key in fields if key in timings[m]}
                        if isinstance(timings.get(m),dict) else {"state":"not_observed"}
                        for m in sorted(EXPECTED)}}
    commits = {row["same_document_release_commit"] for row in rows.values()}
    aligned = None not in commits and len(commits)==1
    all_ready = bool(aligned and all(row.get("ready") is True for row in rows.values()))
    return {"scope":"four native public taps; no replay or inference of missing fills", "session_date":day.isoformat(),
            "same_accepted_commit_across_four_phases":next(iter(commits)) if aligned else None,
            "all_phases_verified":all_ready,
            "all_four_display_stages_within_one_second":bool(all_ready and all(
                s=="within_target" for row in rows.values() for s in row["per_mode_one_second"].values())), "phases":rows}


def guarded_failure_evidence(joined, guardian_path, *, now):
    """Attribute only the first missing observation; never infer an exchange failure or place an order."""
    phase_rows=joined["public_phases"]["phases"]
    phases={k:{"state":v.get("state"),"missing_modes":v.get("missing_modes",[]),
               "late_modes":v.get("late_modes",[]),"missing_reasons":v.get("missing_reasons",{}),
               "release_evidence":v.get("same_document_release_reasons"),
               "http_5xx":v.get("http_5xx"), "one_second_exceptions":{m:s for m,s in (v.get("per_mode_one_second") or {}).items()
                    if s!="within_target"}} for k,v in phase_rows.items() if v.get("ready") is not True or any(
               s!="within_target" for s in (v.get("per_mode_one_second") or {}).values())}
    rows={}
    for market,item in joined["modes"].items():
        clocks=item["from_open_ms"]
        if item["simulation_broker_fill_to_screen"]["state"]=="not_applicable_no_order_required":
            rows[market]="verified_zero_target_not_a_missing_fill"
        else:
            stages=("price_snapshot_coverage","model_inputs_ready_including_provisional","signal_ready","signal_published",
                    "first_native_stockdeal_received","paper_target_committed","public_view_received")
            missing=next((s for s in stages if clocks.get(s) is None),None)
            rows[market]=missing or item["simulation_broker_fill_to_screen"]["state"]
    result={"basis":"first missing evidence is not a proven root cause","phases_needing_attention":phases,
            "per_mode_first_missing_clock_or_result":rows,"native_trial_status":joined["native_trial_status"],
            "recovery_owner":"stockagent-tw-day-trade-unattended-guardian.service",
            "guardian":"unverified_or_stale","audit_orders_or_ledger_writes":False}
    try:
        with guardian_path.open("rb") as stream:
            raw=stream.read((2<<20)+1)
        if len(raw)>(2<<20): return result
        guard=json.loads(raw)
        stamp=datetime.fromisoformat(guard["observed_at_taipei"])
        if (guard["session_date"]!=joined["session_date"] or stamp.tzinfo is None
                or not 0<=(now-stamp).total_seconds()<=120 or guard.get("simulation_only") is not True
                or guard.get("production_order_possible") is not False): return result
        result.update(guardian="fresh",guardian_observed_at=stamp.isoformat(),guardian_repair_enabled=guard.get("repair_enabled") is True,
                      observed_service_issues=(guard.get("function_inventory") or {}).get("issues",[]))
    except (OSError,KeyError,TypeError,ValueError): pass
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-date", type=date.fromisoformat, required=True)
    parser.add_argument("--checkpoint", choices=WINDOWS)
    parser.add_argument("--deployment-proof", type=Path)
    parser.add_argument("--join-opening-audit", type=Path)
    parser.add_argument("--opening-trial-receipt", type=Path)
    parser.add_argument("--include-public-phases", action="store_true",
        help="Include original 08:00/08:30/08:45/09:00 same-document receipts and qualify the native broker chain separately")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.include_public_phases and args.join_opening_audit is None:
        parser.error("--include-public-phases is a read-only session join")
    if args.join_opening_audit is not None:
        if args.opening_trial_receipt is None or args.checkpoint or args.deployment_proof:
            parser.error("a receipt-only join requires --opening-trial-receipt and no phase/proof options")
        phases = (public_four_phase_readback(args.session_date,
                    directory=ROOT/"artifacts/operations/tw_signal_phase_observer", observed=datetime.now(TAIPEI))
                    if args.include_public_phases else None)
        try:
            daily = _json(args.join_opening_audit)
        except (OSError, ValueError):
            atomic_write_json(args.output, {"status": "opening_audit_missing_or_invalid",
                "session_date": args.session_date.isoformat(), "simulation_only": True,
                **({"public_phases":phases} if phases else {})}, durable=True)
            return 75
        try:
            trial = _json(args.opening_trial_receipt)
        except (OSError, ValueError):
            # Missing broker evidence must not lose the price, signal and
            # browser samples that are independently available.
            trial = {"status": "broker_receipt_missing_or_invalid", "session_date": args.session_date.isoformat(),
                     "checkpoint": "opening", "read_only": True, "orders_sent_by_audit": 0}
        try:
            joined = opening_latency_join(daily, trial, day=args.session_date)
        except (ValueError, TypeError):
            atomic_write_json(args.output, {"status": "opening_receipts_do_not_match",
                "session_date": args.session_date.isoformat(), "simulation_only": True,
                **({"public_phases":phases} if phases else {})}, durable=True)
            return 75
        if phases:
            from scripts.observe_tw_day_trade_signal_phases import EXPECTED
            joined["public_phases"]=phases
            full={m:v["quote_to_native_execution_paint"]["state"] for m,v in joined["modes"].items()}
            same_release = bool(phases["all_phases_verified"] and joined["native_execution_browser_release_commit"]
                and joined["native_execution_browser_release_commit"]==phases["same_accepted_commit_across_four_phases"])
            joined["execution_and_four_phase_accepted_release_match"] = same_release
            joined["public_and_broker_one_second_verified"]=bool(same_release
                and set(full)==EXPECTED and all(s=="observed_within_goal" for s in full.values()))
            joined["applicable_broker_chains_within_goal"]=bool(same_release and set(full)==EXPECTED
                and "observed_within_goal" in full.values()
                and all(s in {"observed_within_goal","not_applicable_no_order_required"} for s in full.values()))
            joined["all_applicable_slos_verified"]=bool(joined["applicable_broker_chains_within_goal"]
                and phases["all_four_display_stages_within_one_second"])
            if not joined["all_applicable_slos_verified"]:
                joined["failure_evidence"]=guarded_failure_evidence(joined,
                    ROOT/"artifacts/operations/tw_day_trade_guardian/latest.json",now=datetime.now(TAIPEI))
        atomic_write_json(args.output, joined, durable=True)
        print(json.dumps({market: row["state"] for market, row in joined["modes"].items()}))
        return 75 if phases and not joined["all_applicable_slos_verified"] else 0
    if not args.checkpoint or args.deployment_proof is None or args.opening_trial_receipt:
        parser.error("native audit requires --checkpoint and --deployment-proof")
    now = lambda: datetime.now(TAIPEI)
    receipt = {"session_date": args.session_date.isoformat(), "checkpoint": args.checkpoint,
               "started_at": now().isoformat(), "read_only": True, "orders_sent_by_audit": 0}
    try:
        receipt.update(observe(STATE_DIR, _json(args.deployment_proof), day=args.session_date,
                               checkpoint=args.checkpoint, now=now))
    except Exception as exc:
        receipt.update(status="failed_or_unverified", error=str(exc))
    receipt["finished_at"] = now().isoformat()
    atomic_write_json(args.output, receipt, durable=True)
    print(json.dumps({k: v for k, v in receipt.items() if k != "mode_phases"}, ensure_ascii=False))
    return 0 if receipt["status"] == "consistency_verified_for_observed_activity" else 75


if __name__ == "__main__":
    raise SystemExit(main())
