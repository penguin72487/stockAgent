from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
import json
from pathlib import Path

import pytest

from scripts.settle_tw_day_trade_official_close import (
    CONTRACT, LAST_PRICE_CONTRACT, apply_plan, apply_plans, make_plan, official_closes, reconcile_candidate,
)
from test_day_trade_margin_carry import setup_account
from test_tw_day_trade_simulation import _now
from tw_official_close_fixture import reports


def test_split_plan_requires_whole_complement_and_fresh_prices(tmp_path, monkeypatch):
    from scripts import check_tw_day_trade_recovery_scopes as scopes
    from test_day_trade_margin_carry import register
    engine, spec = setup_account(tmp_path)
    other = replace(spec, market="unrelated")
    register(engine, other, 1, .2)
    # Use the two source days independently, and a real current plan for
    # the selected market. The rights partition has its own lot-level tests.
    raw = reports(tmp_path)
    first = make_plan(engine.state_dir,raw,_now(18,0).date(),markets=[spec.market])
    held = {"markets":[other.market]}
    monkeypatch.setattr(scopes,"partition_protected_closes",lambda plans,refs: plans)
    monkeypatch.setattr(scopes.close,"require_enrolled_rights_retention",lambda plans,refs: None)
    def plan(*names):
        return scopes.split_close_plans(engine.state_dir,[first,held],selected=names,
                                        retained_rights=[{"market":other.market}])
    assert plan(spec.market)==[first]
    for names in ((), (spec.market,spec.market), (other.market,), (spec.market,other.market),("unknown",)):
        with pytest.raises(ValueError,match="complement"):
            plan(*names)
    first["entries"][0]["price"] += 1
    with pytest.raises(ValueError,match="reviewed"):
        plan(spec.market)


@pytest.mark.parametrize("field", ["pending_entry_orders","readiness_error","positions","signal_id","cumulative_realized_net_pnl_twd"])
def test_unselected_mode_is_not_a_side_effect_of_split(field):
    from scripts.settle_tw_day_trade_official_close import _untouched_accounts
    original={"selected":{}, "held":{"positions":{"lot":{"signed_shares":1000}},
                                     "executed_positions_path":"/live/positions.json"}}
    candidate=deepcopy(original)
    candidate["held"]["executed_positions_path"]="/candidate/positions.json"
    assert _untouched_accounts(original,candidate,{"selected"})=={"held":1}
    candidate["held"][field]=None
    with pytest.raises(ValueError,match="unrelated"):
        _untouched_accounts(original,candidate,{"selected"})


def test_original_research_fee_republication_requires_identical_actual_bytes_and_all_other_facts(tmp_path):
    import hashlib
    import os
    from scripts import settle_tw_day_trade_official_close as c
    member = tmp_path / "original-minute.parquet"
    content = b"immutable-minute-payload"
    member.write_bytes(content)
    fact = {"path":str(member), "mtime_ns":member.stat().st_mtime_ns, "size_bytes":len(content),
            "sha256":hashlib.sha256(content).hexdigest(), "symbols":["3691"], "symbol_count":1}
    original = {"a":{"expense":{"amount":26250,"source_context":{"intraday_replay":{"source_files":[fact]}}}}}
    later = deepcopy(original)
    row = later["a"]["expense"]["source_context"]["intraday_replay"]["source_files"][0]
    os.utime(member, ns=(fact["mtime_ns"], fact["mtime_ns"]+1234567))
    row["mtime_ns"] = member.stat().st_mtime_ns
    assert c.same_research_costs(original,later) and fact["mtime_ns"] != row["mtime_ns"]
    assert c._same_official_plan({"contract":c.PRIOR_RESEARCH_CONTRACT,"research_expenses":original},
                                 {"contract":c.PRIOR_RESEARCH_CONTRACT,"research_expenses":later})
    later["a"]["expense"]["amount"] -= 1
    assert not c.same_research_costs(original,later)
    later["a"]["expense"]["amount"] += 1
    row["symbols"] = ["another"]
    assert not c.same_research_costs(original,later)
    row["symbols"] = ["3691"]
    member.write_bytes(b"x"*len(content))
    os.utime(member, ns=(row["mtime_ns"],row["mtime_ns"]))
    assert not c.same_research_costs(original,later)
    member.unlink()
    assert not c.same_research_costs(original,later)


def test_enrolled_hold_keeps_stale_full_close_or_adjusted_quantity_out_of_formal_book():
    from scripts.settle_tw_day_trade_official_close import require_enrolled_rights_retention
    row={"market":"tw_day_trade_100m","symbol":"2646","entry_session_date":"2026-11-27","signed_shares":1000,
         "position_id":"unique-original-position"}
    ref={**row,"rights_session_date":"2026-12-07","reason":"subscription_election_unresolved"}
    p={"session_date":"2026-11-27","markets":["tw_day_trade_100m"],"entries":[row],"blocked":[]}
    require_enrolled_rights_retention([p],[ref])
    for pending in ([],[{**ref,"position_id":"other"}],[{**ref,"signed_shares":1001}]):
        with pytest.raises(ValueError, match="protected pending election"):
            require_enrolled_rights_retention([p],pending)
    for malformed in ([],[row,row],[{**row,"signed_shares":2000}]):
        with pytest.raises(ValueError, match="protected pending election"):
            require_enrolled_rights_retention([{**p,"entries":malformed}],[ref])
    require_enrolled_rights_retention([{**p,"session_date":"2026-11-30","entries":[]}],[])


def test_isolated_close_preview_checks_actual_minutes_without_changing_original(tmp_path):
    from scripts.check_tw_day_trade_recovery_scopes import preview_closes
    from scripts.settle_tw_day_trade_official_close import _regular_mark_grid
    from stockagent.live.paper_mode_snapshot import read_paper_state

    engine, spec = setup_account(tmp_path)
    before = engine.state_path.read_bytes()
    original = read_paper_state(engine.state_path)
    recorded = _now(18, 0)
    day = recorded.date().isoformat()
    plan = make_plan(engine.state_dir, reports(tmp_path), recorded.date())
    rows = {(day, spec.market, t): {"session_date": day, "market": spec.market, "minute": t}
            for t in _regular_mark_grid(day)}
    output = preview_closes(original, [plan], rows, recorded_at=recorded)
    result = output["modes"][spec.market]
    assert not output["applied"] and output["broker_orders"] == 0
    assert result["original_positions"] == 1 and result["remaining_positions"] == 0
    assert result["regular_minutes"] == 270 and result["exit_fee_and_tax_twd"] > 0
    assert engine.state_path.read_bytes() == before
    rows.pop((day, spec.market, day + "T09:02+08:00"))
    with pytest.raises(ValueError, match="original minute grid"):
        preview_closes(original, [plan], rows, recorded_at=recorded)


def test_pending_subscription_retains_exact_original_lot_without_return_or_paper_close(tmp_path):
    from scripts.check_tw_day_trade_recovery_scopes import partition_protected_closes, preview_closes
    from scripts.settle_tw_day_trade_official_close import _regular_mark_grid
    from stockagent.live.paper_mode_snapshot import read_paper_state

    engine, spec = setup_account(tmp_path)
    recorded = _now(18, 0)
    day = recorded.date().isoformat()
    mode = engine.state["modes"][spec.market]
    original_id, position = next(iter(mode["positions"].items()))
    kept_id = original_id.replace(":2330:", ":2646:") + ":rights"
    retained = deepcopy(position)
    retained.update(symbol="2646", position_id=kept_id, signed_shares=1000,
                    pending_test_cash_subscription={"election": None},
                    valuation_stale=False, last_complete_net_pnl_twd=23.45)
    mode["positions"][kept_id] = retained
    engine._persist(recorded)
    source = reports(tmp_path)
    official = source / "twse_daily_ohlcv" / f"{day}.json"
    wire = json.loads(official.read_bytes())
    wire["tables"][0]["data"].append(["2646","18.7","1000"])
    official.write_text(json.dumps(wire))
    plan = make_plan(engine.state_dir, source, recorded.date())
    original = read_paper_state(engine.state_path)
    before = engine.state_path.read_bytes()
    ref = {"market":spec.market, "position_id":kept_id, "symbol":"2646", "signed_shares":1000,
           "entry_session_date":day, "rights_session_date":(recorded.date()+timedelta(days=7)).isoformat(),
           "reason":"subscription_election_unresolved"}
    rows = {(day, spec.market, t): {"session_date":day,"market":spec.market,"minute":t}
            for t in _regular_mark_grid(day)}
    output = preview_closes(original, [plan], rows, recorded_at=recorded, retained_rights=[ref])
    account = output["modes"][spec.market]
    assert (account["original_positions"],account["paper_settlements"],account["remaining_positions"]) == (2,1,1)
    assert account["protected_lots"] == [ref] and account["performance_withheld"] is True
    assert account["regular_minutes"] == 270 and not output["applied"] and output["broker_orders"] == 0
    assert engine.state_path.read_bytes() == before and plan["settle_count"] == 2 and len(plan["entries"]) == 2
    narrowed, = partition_protected_closes([plan],[ref])
    assert narrowed["operation_id"] != plan["operation_id"]
    assert {e["symbol"] for e in narrowed["entries"]} == {"2330"}
    for bad in ([ref, ref], [dict(ref, signed_shares=2000)], [dict(ref, symbol="2330")],
                [dict(ref, position_id=original_id)], [dict(ref, market="missing")],
                [dict(ref, entry_session_date="2000-01-01")], [dict(ref, rights_session_date=day)],
                [dict(ref, reason="missing_price")]):
        with pytest.raises(ValueError):
            partition_protected_closes([plan],bad)
    # Old flat-book promotion cannot silently treat this protected partial
    # candidate as a complete alternative original-day settlement plan.
    with pytest.raises(ValueError, match="plan price or scope"):
        apply_plan(engine.state_dir,narrowed,recorded_at=recorded)
    assert engine.state_path.read_bytes() == before


def test_readonly_plan_uses_native_capture_but_apply_reader_remains_strict(tmp_path, monkeypatch):
    from scripts import settle_tw_day_trade_official_close as settlement
    from stockagent.live import paper_mode_snapshot, tw_day_trade_service_sync as sync

    committed = {"state_revision": 9, "simulation_only": True, "production_order_possible": False}
    fail = OSError("paper state changed while being read")

    def unstable(_):
        raise fail

    monkeypatch.setattr(paper_mode_snapshot, "read_paper_state", unstable)
    monkeypatch.setattr(sync, "capture_committed_paper_inputs", lambda _: ({"state_revision": 9}, committed, {}))
    assert settlement._read_plan_state(tmp_path, capture=True) is committed
    with pytest.raises(OSError, match="changed while being read"):
        settlement._read_plan_state(tmp_path, capture=False)

    def bad_commit(_):
        raise sync.PaperReadChanged("durable snapshot failed validation")

    monkeypatch.setattr(sync, "capture_committed_paper_inputs", bad_commit)
    monkeypatch.setattr(paper_mode_snapshot, "read_paper_state", lambda _: pytest.fail("must not bypass corrupted ACK"))
    with pytest.raises(sync.PaperReadChanged, match="failed validation"):
        settlement._read_plan_state(tmp_path, capture=True)


def test_resolved_service_alias_cannot_bypass_physical_capacity(tmp_path, monkeypatch):
    from scripts import settle_tw_day_trade_official_close as settlement
    from stockagent.data_sync import cache_capacity
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    engine, _ = setup_account(tmp_path)
    plan = make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date())
    repo = tmp_path / "repo"
    alias = repo / "artifacts/live/tw_day_trade_simulation"
    alias.parent.mkdir(parents=True)
    alias.symlink_to(engine.state_dir, target_is_directory=True)
    controls = tmp_path / "capacity-controls"
    controls.mkdir()
    monkeypatch.setattr(settlement, "REPO_ROOT", repo)
    monkeypatch.setattr(cache_capacity, "_control_directory", lambda name: controls)
    calls = []
    def refuse(root, required):
        calls.append((root, required))
        raise CapacityDeferred("physical_backing_reserve", required_bytes_including_reserve=required)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", refuse)
    monkeypatch.setattr(settlement.shutil, "copytree", lambda *args, **kwargs: pytest.fail("copy started before admission"))
    before = engine.state_path.read_bytes()
    with pytest.raises(CapacityDeferred, match="physical_backing_reserve"):
        apply_plan(alias.resolve(), plan, recorded_at=_now(18, 0))
    assert len(calls) == 1 and calls[0][0] == engine.state_dir.resolve()
    assert engine.state_path.read_bytes() == before
    assert not list(engine.state_dir.parent.glob("official-close-settlement-*"))


def interrupted_account(tmp_path):
    engine, spec = setup_account(tmp_path)
    engine._event("signal_commit_started", recorded_at=_now(9, 5), market=spec.market,
                  session_date="2026-08-13", signal_id="unwritten-revision")
    from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
    engine = TwDayTradeSimulationEngine(engine.state_dir)
    engine._persist(_now(18, 0))
    return engine, spec


def test_unwritten_abort_requires_explicit_scope_then_preserves_originals_and_restarts(tmp_path):
    engine, spec = interrupted_account(tmp_path)
    raw = reports(tmp_path)
    with pytest.raises(ValueError, match="ledger divergence"):
        make_plan(engine.state_dir, raw, _now(18, 0).date())
    plan = make_plan(engine.state_dir, raw, _now(18, 0).date(), abort_unwritten_for=[spec.market])
    proof = plan["unwritten_commit_aborts"][0]
    assert proof["signal_id"] == "unwritten-revision"
    assert proof["positions"][0]["fees_and_pnl_verified"] is True
    before = engine.state_path.read_bytes()
    result = apply_plan(engine.state_dir, plan, recorded_at=_now(18, 1))
    assert result["remaining_count"] == 0
    assert (Path(result["rollback_directory"]) / "state.json").read_bytes() == before
    from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
    restarted = TwDayTradeSimulationEngine(engine.state_dir)
    mode = restarted.state["modes"][spec.market]
    assert not mode.get("ledger_state_divergence")
    assert mode["signal_id"] == proof["previous_signal_id"]
    assert mode["open_position_count"] == 0
    events = [json.loads(line) for line in restarted.events_path.read_text().splitlines()]
    assert sum(e["event"] == "signal_commit_started" and e["signal_id"] == "unwritten-revision"
               for e in events) == 1
    assert not any(e["event"] == "signal_registered" and e["signal_id"] == "unwritten-revision"
                   for e in events)
    assert any(e["event"] == "signal_commit_aborted_unwritten" for e in events)
    from scripts.audit_tw_day_trade_restart import audit
    assert audit(engine.state_dir, tmp_path / "independent-restart.json")["status"] == "accepted"


@pytest.mark.parametrize("journal", ["signals.jsonl", "orders.jsonl", "fills.jsonl"])
def test_unwritten_abort_rejects_even_one_partial_financial_row(tmp_path, journal):
    engine, spec = interrupted_account(tmp_path)
    with (engine.state_dir / journal).open("a") as stream:
        stream.write(json.dumps({"signal_id": "unwritten-revision", "market": spec.market}) + "\n")
    with pytest.raises(ValueError, match="durable financial rows"):
        make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date(), abort_unwritten_for=[spec.market])


@pytest.mark.parametrize("journal", ["signals.jsonl", "orders.jsonl", "fills.jsonl"])
def test_unwritten_abort_rejects_a_torn_tail_before_signal_id_was_written(tmp_path, journal):
    engine, spec = interrupted_account(tmp_path)
    with (engine.state_dir / journal).open("ab") as stream:
        stream.write(b'{"interrupted_before_identity":')
    with pytest.raises(ValueError, match="partial financial journal tail"):
        make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date(), abort_unwritten_for=[spec.market])


@pytest.mark.parametrize("field, delta", [("signed_shares", 1000), ("entry_price", 1),
                                          ("remaining_entry_fee_twd", 1), ("realized_net_pnl_twd", 1)])
def test_unwritten_abort_reconciles_quantities_prices_fees_and_realized_pnl(tmp_path, field, delta):
    engine, spec = interrupted_account(tmp_path)
    p = next(iter(engine.state["modes"][spec.market]["positions"].values()))
    p[field] = float(p.get(field) or 0) + delta
    engine._persist(_now(18, 0))
    with pytest.raises(ValueError, match="inventory differs|accounting mismatch"):
        make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date(), abort_unwritten_for=[spec.market])


def test_abort_without_valid_receipt_does_not_bypass_quarantine(tmp_path):
    engine, spec = interrupted_account(tmp_path)
    engine._event("signal_commit_aborted_unwritten", recorded_at=_now(18, 0), market=spec.market,
                  session_date="2026-08-13", signal_id="unwritten-revision",
                  receipt_path="../state.json", receipt_sha256="0" * 64)
    from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
    restarted = TwDayTradeSimulationEngine(engine.state_dir)
    assert restarted.state["modes"][spec.market]["ledger_state_divergence"]["signal_id"] == "unwritten-revision"


def test_abort_receipt_cannot_hide_a_later_interrupted_commit(tmp_path):
    engine, spec = interrupted_account(tmp_path)
    plan = make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date(), abort_unwritten_for=[spec.market])
    apply_plan(engine.state_dir, plan, recorded_at=_now(18, 0))
    from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
    recovered = TwDayTradeSimulationEngine(engine.state_dir)
    recovered._event("signal_commit_started", recorded_at=_now(18, 2), market=spec.market,
                     session_date="2026-08-13", signal_id="another-interruption")
    restarted = TwDayTradeSimulationEngine(engine.state_dir)
    assert restarted.state["modes"][spec.market]["ledger_state_divergence"]["signal_id"] == "another-interruption"


def test_unwritten_abort_rejects_account_cumulative_pnl_mismatch(tmp_path):
    engine, spec = interrupted_account(tmp_path)
    engine.state["modes"][spec.market]["cumulative_realized_net_pnl_twd"] += 1
    engine._persist(_now(18, 0))
    with pytest.raises(ValueError, match="account cumulative realized PnL"):
        make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date(), abort_unwritten_for=[spec.market])


def test_source_no_close_is_not_zero_or_previous_close(tmp_path):
    root = reports(tmp_path, close="----")
    values, sources = official_closes(root, _now(13,30).date())
    assert values["2330"]["price"] is None
    assert len(sources) == 2
    path = root / "twse_daily_ohlcv/2026-08-13.json"
    j=json.loads(path.read_text());j["date"]="20260812";path.write_text(json.dumps(j))
    with pytest.raises(ValueError,match="date/status"):
        official_closes(root,_now(13,30).date())


def test_source_pin_retains_exact_wire_after_latest_report_refresh(tmp_path):
    root = reports(tmp_path)
    latest = root / "twse_daily_ohlcv/2026-08-13.json"
    prior = latest.read_bytes()
    prices, pinned = official_closes(root, _now(13, 30).date(), exchanges=("twse",), pin_sources=True)
    fixed = Path(pinned[0]["path"])
    assert fixed != latest and fixed.read_bytes() == prior
    assert fixed.name == latest.name and fixed.parent.name == latest.parent.name
    changed = json.loads(prior)
    changed["tables"][0]["data"][0][1] = "1000"
    latest.write_text(json.dumps(changed))
    retained, sources = official_closes(fixed.parent.parent, _now(13, 30).date(), exchanges=("twse",))
    assert retained["2330"]["price"] == prices["2330"]["price"] == 999.
    assert sources == pinned
    refreshed, next_pin = official_closes(root, _now(13, 30).date(), exchanges=("twse",), pin_sources=True)
    assert refreshed["2330"]["price"] == 1000. and next_pin[0]["path"] != str(fixed)
    assert fixed.read_bytes() == prior


def test_source_pin_rejects_modified_content_addressed_file(tmp_path):
    root = reports(tmp_path)
    _, pinned = official_closes(root, _now(13, 30).date(), exchanges=("twse",), pin_sources=True)
    Path(pinned[0]["path"]).write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="immutable raw receipt changed"):
        official_closes(root, _now(13, 30).date(), exchanges=("twse",), pin_sources=True)


def test_official_close_parser_accepts_twse_notes_but_rejects_truncated_price_rows(tmp_path):
    root = reports(tmp_path)
    path = root / 'twse_daily_ohlcv/2026-08-13.json'
    payload = json.loads(path.read_text())
    payload['tables'].append({'notes': ['Exchange report notes, not a price table.']})
    path.write_text(json.dumps(payload))
    prices, _ = official_closes(root, _now(13, 30).date())
    assert prices['2330']['price'] == 999
    payload['tables'][0]['data'][0].pop()
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError, match='row shape'):
        official_closes(root, _now(13, 30).date())


def test_today_short_conversion_is_reversed_without_erasing_original_debit(tmp_path):
    engine,spec=setup_account(tmp_path,weight=-.2)
    mode=engine.state["modes"][spec.market]
    p=next(iter(mode["positions"].values()))
    cost=float(mode["cumulative_carry_cost_twd"])
    assert cost > 0
    old_debits=deepcopy(mode["carry_cost_ledger"])
    raw=reports(tmp_path,close="995")
    plan=make_plan(engine.state_dir,raw,_now(13,30).date())
    result=reconcile_candidate(engine.state_dir,plan,recorded_at=_now(18,0))
    state=json.loads(engine.state_path.read_text());mode=state["modes"][spec.market]
    p=next(iter(mode["positions"].values()))
    assert p["signed_shares"] == 0
    assert p["exit_price"] == 995
    assert mode["cumulative_carry_cost_twd"] == pytest.approx(0)
    assert mode["carry_cost_ledger"][:len(old_debits)] == old_debits
    assert sum(x["amount_twd"] for x in mode["carry_cost_ledger"]) == pytest.approx(0)
    assert result["conversion_cost_reversed_twd"] == pytest.approx(cost)
    assert p["manual_close_settlement"]["broker_fill"] is False
    assert p["manual_close_settlement"]["recorded_at"] == _now(18,0).isoformat()
    last=json.loads(engine.fills_path.read_text().splitlines()[-1])
    assert last["fill_contract"] == CONTRACT
    assert last["exchange_match_at"] is None
    assert last["fill_at"] == _now(13,30).isoformat()
    assert last["recorded_at"] == _now(18,0).isoformat()


def test_unpriced_residual_stays_in_ledger(tmp_path):
    engine,spec=setup_account(tmp_path)
    plan=make_plan(engine.state_dir,reports(tmp_path,close="----"),_now(13,30).date())
    before=engine.state_path.read_bytes()
    result=apply_plan(engine.state_dir,plan,recorded_at=_now(18,0))
    assert plan["settle_count"] == 0 and plan["blocked_count"] == 1
    assert result["status"] == "no_priced_residuals"
    assert before == engine.state_path.read_bytes()


def test_atomic_apply_retains_full_rollback_and_cannot_apply_twice(tmp_path):
    engine,spec=setup_account(tmp_path)
    plan=make_plan(engine.state_dir,reports(tmp_path),_now(13,30).date())
    original=engine.state_path.read_bytes()
    fills=engine.fills_path.read_bytes()
    result=apply_plan(engine.state_dir,plan,recorded_at=_now(18,0))
    assert result["remaining_count"] == 0
    backup=Path(result["rollback_directory"])
    assert (backup/"state.json").read_bytes() == original
    assert (backup/"fills.jsonl").read_bytes() == fills
    assert engine.fills_path.read_bytes().startswith(fills)
    assert json.loads(engine.state_path.read_text())["modes"][spec.market]["open_position_count"] == 0
    with pytest.raises(ValueError,match="book changed"):
        apply_plan(engine.state_dir,plan,recorded_at=_now(18,1))


def test_modified_plan_price_is_rejected_even_with_valid_source_digest(tmp_path):
    engine,spec=setup_account(tmp_path)
    plan=make_plan(engine.state_dir,reports(tmp_path),_now(13,30).date())
    plan["entries"][0]["price"]=1000
    with pytest.raises(ValueError,match="differs from the official"):
        apply_plan(engine.state_dir,plan,recorded_at=_now(18,0))


def test_before_close_and_changed_quantity_are_rejected(tmp_path):
    engine,spec=setup_account(tmp_path)
    plan=make_plan(engine.state_dir,reports(tmp_path),_now(13,30).date())
    with pytest.raises(ValueError,match="after today's"):
        reconcile_candidate(engine.state_dir,plan,recorded_at=_now(13,0))
    state=json.loads(engine.state_path.read_text())
    next(iter(state["modes"][spec.market]["positions"].values()))["signed_shares"]+=1000
    engine.state_path.write_text(json.dumps(state))
    with pytest.raises(ValueError,match="changed after plan"):
        reconcile_candidate(engine.state_dir,plan,recorded_at=_now(18,0))


def test_completed_session_can_be_recorded_after_midnight_without_backdating(tmp_path):
    engine, spec = setup_account(tmp_path)
    day = _now(13, 30).date()
    recorded_at = _now(0, 10) + timedelta(days=1)
    plan = make_plan(engine.state_dir, reports(tmp_path), day)

    result = reconcile_candidate(engine.state_dir, plan, recorded_at=recorded_at)

    assert result["remaining_count"] == 0
    fill = json.loads(engine.fills_path.read_text().splitlines()[-1])
    assert fill["fill_at"] == _now(13, 30).isoformat()
    assert fill["recorded_at"] == recorded_at.isoformat()
    assert fill["counterfactual_settlement"]["broker_fill"] is False


def test_post_midnight_manual_correction_updates_existing_dated_archive(tmp_path):
    engine, spec = setup_account(tmp_path)
    mode = engine.state["modes"][spec.market]
    engine._archive_mode_positions(mode, archived_at=_now(13, 30))
    path = engine.position_history_dir / "2026-08-13" / engine._position_history_filename(spec.market)
    before = path.read_bytes()
    assert any(p["signed_shares"] for p in json.loads(before)["positions"])
    recorded = _now(0, 10) + timedelta(days=1)
    plan = make_plan(engine.state_dir, reports(tmp_path), _now(13, 30).date())
    reconcile_candidate(engine.state_dir, plan, recorded_at=recorded)
    archive = json.loads(path.read_bytes())
    assert all(p["signed_shares"] == 0 for p in archive["positions"])
    assert archive["manual_close_settlement"]["recorded_at"] == recorded.isoformat()
    assert archive["manual_close_settlement"]["broker_fill"] is False


@pytest.mark.parametrize("had_endpoint", [False, True])
def test_closing_revision_appends_without_rewriting_or_faking_missing_minutes(tmp_path, had_endpoint):
    from stockagent.live.tw_day_trade_service_sync import load_service_sync, paper_journal_generations
    engine, spec = setup_account(tmp_path)
    path = engine.marks_path
    rows = [{"market": spec.market, "session_date": "2026-08-13", "minute": _now(9, 1).isoformat(),
             "total_equity_twd": 123, "retained_arbitrary_source_field": "unchanged"}]
    if had_endpoint:
        rows.append({**rows[0], "minute": _now(13, 30).isoformat(), "total_equity_twd": 456})
    path.write_bytes(b"".join((json.dumps(row) + "\n").encode() for row in rows))
    before = path.read_bytes()
    plan = make_plan(engine.state_dir, reports(tmp_path), _now(13, 30).date())
    result = reconcile_candidate(engine.state_dir, plan, recorded_at=_now(18, 0))
    assert path.read_bytes().startswith(before)
    added = json.loads(path.read_bytes()[len(before):])
    assert added["minute"] == "2026-08-13T13:30+08:00"
    assert added["recorded_at"] == _now(18, 0).isoformat()
    assert added["valuation_executable"] is False
    assert added["open_position_count"] == 0
    assert "retained_arbitrary_source_field" not in added
    assert result["minute_endpoints"]["unique_minute_points"][spec.market] == 2
    sync = load_service_sync(engine.state_dir)
    assert sync["journal_generations"] == paper_journal_generations(engine.state_dir)


def test_close_grid_preflight_checks_all_dated_scopes_with_one_read(tmp_path, monkeypatch):
    from scripts import settle_tw_day_trade_official_close as settlement
    from stockagent.live import paper_journal

    days = ("2026-08-13", "2026-08-14")
    rows = [(days[0], "a", "09:01"), (days[0], "a", "09:01"),
            (days[0], "a", "08:30"), (days[0], "b", "13:30"), (days[1], "b", "09:02")]
    mark_path = tmp_path / "marks.jsonl"
    mark_path.write_text("".join(json.dumps({"session_date": day, "market": market,
        "minute": f"{day}T{minute}+08:00"}) + "\n" for day, market, minute in rows))
    original = paper_journal.open_paper_journal
    calls = []

    def opening(path, mode):
        calls.append(path)
        return original(path, mode)

    monkeypatch.setattr(paper_journal, "open_paper_journal", opening)
    result = settlement.observed_close_minutes(tmp_path, {days[0]: {"a"}, days[1]: {"b", "c"}})
    assert calls == [mark_path]
    assert result == {days[0]: {"a": {f"{days[0]}T09:01+08:00", f"{days[0]}T08:30+08:00"}},
                      days[1]: {"b": {f"{days[1]}T09:02+08:00"}, "c": set()}}
    assert len(settlement._regular_mark_grid(days[0]) & result[days[0]]["a"]) == 1


@pytest.mark.parametrize("managed", [False, True])
def test_compact_apply_retains_full_lossless_archive_and_exact_financial_prefixes(tmp_path, monkeypatch, managed):
    from scripts import settle_tw_day_trade_official_close as settlement
    from stockagent.live.paper_journal import publish_snapshot, open_paper_journal
    from stockagent.live.paper_mode_snapshot import read_paper_state
    from stockagent.live.paper_recovery import prepare_archive, restore_archive
    engine, spec = setup_account(tmp_path)
    if managed:
        for name in ("orders.jsonl", "fills.jsonl", "marks.jsonl"):
            publish_snapshot(engine.state_dir / name, operation="seed")
        engine._persist(_now(18, 0))
    before = {name: (engine.state_dir / name).read_bytes()
              for name in ("state.json", "orders.jsonl", "fills.jsonl", "signals.jsonl", "marks.jsonl")}
    def prepare(stack, live, plan, observation, *, growth):
        manifest = prepare_archive(live, tmp_path / "backup", expected_observation=observation)
        assert growth >= manifest["archive_bytes"]
        return {"path": str(tmp_path / "backup"), "manifest": manifest, "test_private_capacity": True}
    monkeypatch.setattr(settlement, "_prepare_compact_recovery", prepare)
    plan = make_plan(engine.state_dir, reports(tmp_path), _now(13, 30).date())
    result = apply_plan(engine.state_dir, plan, recorded_at=_now(18, 0), compact_recovery=True)
    assert result["remaining_count"] == 0
    assert result["rollback_directory_is_independent"] is False
    assert result["recovery_backup"]["independent_archive_readback"] is True
    assert result["recovery_backup"]["shared_bytes"] >= len(before["signals.jsonl"])
    assert read_paper_state(engine.state_path)["modes"][spec.market]["open_position_count"] == 0
    for name in ("orders.jsonl", "fills.jsonl", "signals.jsonl", "marks.jsonl"):
        with open_paper_journal(engine.state_dir / name, "rb") as stream:
            assert stream.read().startswith(before[name])
    restore_archive(tmp_path / "backup", tmp_path / "independent-restored")
    for name, raw in before.items():
        assert (tmp_path / "independent-restored" / name).read_bytes() == raw


@pytest.mark.parametrize(("second_complete","prepared","bad_replay","retain_rights"), [
    (True,False,False,False), (False,False,False,False), (True,True,False,False),
    (False,True,False,False), (True,True,True,False), (True,True,False,True), (False,True,False,True),
])
def test_dated_close_batch_uses_one_verified_image_and_never_exchanges_a_partial_candidate(
        tmp_path, monkeypatch, second_complete, prepared, bad_replay, retain_rights):
    from scripts import settle_tw_day_trade_official_close as settlement
    from stockagent.live.paper_recovery import prepare_archive, restore_archive
    from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine, _append_jsonl_many
    from test_day_trade_margin_carry import register

    engine, first = setup_account(tmp_path)
    second = replace(first, market="second_original_session")
    register(engine, second, 1, .2)
    closing = _now(18, 0) + timedelta(days=1)
    raw = reports(tmp_path)
    reports(tmp_path, close="1000", day=closing.date().isoformat())
    if retain_rights:
        mode=engine.state["modes"][first.market]
        old_id, position=next(iter(mode["positions"].items()))
        pid=old_id+":kept-rights"
        lot={**deepcopy(position),"position_id":pid,"symbol":"2646","signed_shares":1000}
        mode["positions"][pid]=lot
        day=mode["session_date"]
        ref={"market":first.market,"position_id":pid,"symbol":"2646","signed_shares":1000,
             "entry_session_date":day,"rights_session_date":"2026-08-20","reason":"subscription_election_unresolved"}
        original=raw/"twse_daily_ohlcv"/f"{day}.json"
        wire=json.loads(original.read_bytes())
        wire["tables"][0]["data"].append(["2646","18.7","1000"])
        original.write_text(json.dumps(wire))
    assert {m["session_date"] for m in engine.state["modes"].values()} == {"2026-08-13","2026-08-14"}
    for n, spec in enumerate((first, second)):
        begin = _now(9, 1) + timedelta(days=n)
        _append_jsonl_many(engine.marks_path,
            [{"session_date":begin.date().isoformat(),"market":spec.market,
              "minute":(begin + timedelta(minutes=i)).isoformat(),"total_equity_twd":123}
             for i in range(270) if not (n == 1 and i == 40 and not second_complete)])
    if prepared:
        from stockagent.live import paper_journal as journal
        compact = tmp_path/"seed-sparse"
        compact.mkdir(mode=0o700)
        raw_signal = engine.signals_path
        staged = compact/raw_signal.name
        journal.stage_sparse_signal_journal(raw_signal,staged,sealed_prefix_bytes=raw_signal.stat().st_size,
                                            expected_generation=journal._generation(raw_signal.stat()))
        pointer = journal._pointer(staged)
        raw_signal.rename(tmp_path/"original-dense-fixture")
        staged.rename(raw_signal)
        (compact/journal.DIRECTORY).rename(engine.state_dir/journal.DIRECTORY)
        (engine.state_dir/journal.HEADS).mkdir(exist_ok=True)
        journal._write_projection_head(raw_signal,{**pointer,
            "source_generation":list(journal._generation(raw_signal.stat()))})
    engine._persist(closing)
    plans = [make_plan(engine.state_dir, raw, (_now(18, 0)+timedelta(days=n)).date(), markets=(spec.market,))
             for n,spec in enumerate((first,second))]
    before = {name:(engine.state_dir/name).read_bytes() for name in ("state.json","signals.jsonl",
                                                                   "orders.jsonl","fills.jsonl","marks.jsonl")}
    def compact(stack, live, plan, observation, *, growth):
        assert not prepared_calls  # No another full backup for the second day.
        manifest = prepare_archive(live,tmp_path/"one-backup",expected_observation=observation)
        assert growth >= manifest["archive_bytes"]
        prepared_calls.append(plan["operation_id"])
        return {"path":str(tmp_path/"one-backup"),"manifest":manifest}
    prepared_calls= []
    monkeypatch.setattr(settlement,"_prepare_compact_recovery",compact)
    options = {}
    if prepared:
        from stockagent.live import paper_journal,paper_recovery
        source = engine.state_dir
        archive = tmp_path/"one-backup"
        manifest = prepare_archive(source,archive)
        candidate = tmp_path/"restored-exact-book"
        paper_recovery.restore_archive_file(archive/"original.zip",manifest,candidate)
        journal_info = paper_recovery.rebind_fixed_restore(candidate,manifest,
            {"signals.jsonl":paper_journal._pointer(source/"signals.jsonl")})
        def independent(live,state,operation):
            assert not prepared_calls and live == source
            prepared_calls.append(operation)
            return {"contract":"D_fixed_paper_restore_for_atomic_close_v1","candidate":str(candidate),
                    "independent_archive_readback":True,"journal_rebind":journal_info,"manifest":manifest}
        options = {"independently_restored":independent,"candidate_validator":lambda root,audit:None}
    if retain_rights:
        options["prepare_with_retained_rights"]=[ref]
        monkeypatch.setattr(settlement,"_exchange_directories",
                            lambda *_: pytest.fail("a retained postimage preparation must never publish"))
    if bad_replay:
        from scripts import apply_tw_day_trade_retained_replays as retained
        def pin(live, state, requested):
            assert requested == (tmp_path / "replay-proof",)
            return {"separate_market": {"session_date":"2026-08-14","source_proof_sha256":"test"}}
        def fail_append(root, bound, *, recorded_at):
            assert root == candidate and close_candidate_prepared(root)
            raise ValueError("retained source drift")
        def close_candidate_prepared(root):
            m = settlement._read_plan_state(root,capture=False)["modes"]
            return all(not p["signed_shares"] for mode in m.values() for p in mode["positions"].values())
        monkeypatch.setattr(retained,"pin",pin)
        monkeypatch.setattr(retained,"append",fail_append)
        options["retained_replays"] = (tmp_path / "replay-proof",)
    if not second_complete or bad_replay:
        with pytest.raises(ValueError, match="retained source drift" if bad_replay else "exact 270-point"):
            apply_plans(engine.state_dir,plans,recorded_at=closing,compact_recovery=True,**options)
        assert all((engine.state_dir/name).read_bytes()==body for name,body in before.items())
    elif retain_rights:
        result = apply_plans(engine.state_dir,plans,recorded_at=closing,compact_recovery=True,**options)
        assert result["settle_count"]==2 and result["remaining_count"]==1 and result["published"] is False
        assert result["performance_withheld_markets"]==[first.market] and result["ending_equity_twd"][first.market] is None
        assert all(row["ending_equity_twd"][first.market] is None for row in result["operations"])
        assert all((engine.state_dir/name).read_bytes()==body for name,body in before.items())
        fresh = TwDayTradeSimulationEngine(Path(result["candidate"]))
        assert fresh.state["modes"][first.market]["positions"][pid]==lot
        assert sum(p["signed_shares"]!=0 for m in fresh.state["modes"].values() for p in m["positions"].values())==1
    else:
        result = apply_plans(engine.state_dir,plans,recorded_at=closing,compact_recovery=True,**options)
        assert result["settle_count"]==2 and result["remaining_count"]==0
        assert result["operation_id"]==prepared_calls[0]
        fresh = TwDayTradeSimulationEngine(engine.state_dir)
        assert all(m["open_position_count"]==0 for m in fresh.state["modes"].values())
        for original, plan in zip((first,second),plans,strict=True):
            receipt = json.loads((engine.state_dir/"settlement_receipts"/
                f"{plan['operation_id'].replace(':','-')}.json").read_bytes())
            assert receipt["minute_endpoints"]["regular_grid_minutes"]=={original.market:270}
        restore_archive(tmp_path/"one-backup",tmp_path/"standalone-before-image")
        assert all((tmp_path/"standalone-before-image"/name).read_bytes()==body for name,body in before.items())
        assert all((engine.state_dir/name).read_bytes().startswith(body)
                   for name,body in before.items() if name!="state.json")
    assert len(prepared_calls)==1


def test_final_runtime_rejection_never_exchanges_live_financial_book(tmp_path):
    engine, _ = setup_account(tmp_path)
    plan = make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date())
    before = {p.name: p.read_bytes() for p in (engine.state_path, engine.orders_path, engine.fills_path)}
    def reject(candidate, audit):
        assert audit["remaining_count"] == 0
        assert json.loads((candidate / "state.json").read_bytes()) != json.loads(before["state.json"])
        raise ValueError("pinned runtime rejected candidate")
    with pytest.raises(ValueError, match="pinned runtime rejected"):
        apply_plan(engine.state_dir, plan, recorded_at=_now(18, 0), candidate_validator=reject)
    for name, raw in before.items():
        assert (engine.state_dir / name).read_bytes() == raw


def test_research_mode_cannot_waive_source_cost_during_manual_close(tmp_path):
    engine, spec = setup_account(tmp_path, weight=-.2)
    engine.state["modes"][spec.market]["research_short_limit_up_close_penalty_rate"] = .07
    engine._persist(_now(18, 0))
    plan = make_plan(engine.state_dir, reports(tmp_path), _now(18, 0).date())
    before = engine.fills_path.read_bytes()
    with pytest.raises(ValueError, match="source-cost evidence"):
        reconcile_candidate(engine.state_dir, plan, recorded_at=_now(18, 0))
    assert engine.fills_path.read_bytes() == before
    with pytest.raises(ValueError, match="before recovery allocation"):
        apply_plan(engine.state_dir, plan, recorded_at=_now(18, 0), compact_recovery=True)
    assert not list(engine.state_dir.parent.glob("official-close-settlement-*"))


def test_multiple_research_cohorts_cannot_reuse_one_zero_cost_source_budget():
    from types import SimpleNamespace
    from scripts.settle_tw_day_trade_official_close import _verified_zero_research_costs
    position = {"signed_shares": -2000}
    mode = {"research_short_limit_up_close_penalty_rate": .07, "positions": {"one": position, "two": position}}
    entries = [{"market": "research", "position_id": pid, "symbol": "2330", "signed_shares": -2000,
                "price": 100., "source": "twse_official_daily_close", "source_path": "test-source",
                "source_sha256": "a"*64, "price_basis": "official_session_close"} for pid in ("one", "two")]
    plan = {"entries": entries, "operation_id": "test", "session_date": "2026-08-13"}
    expense = {"closing_capacity_evidence": {}, "cost": {"amount_twd": 0., "source_covered_shares": 2000}, "used": 0}
    report = {"operation_id": "test", "status": "source_verified_research_expense_not_applied",
              "rows": [{"position_id": pid, "symbol": "2330", "quantity": 2000, "expense": expense}
                       for pid in ("one", "two")]}
    def verify(mode, *args, **kwargs):
        used = (mode.get("research_terminal_source_capacity_used") or {}).get("2026-08-13:2330", {}).get("used_capacity_shares", 0)
        return {**expense, "used": used}
    engine = SimpleNamespace(state={"modes": {"research": mode}}, _research_terminal_expense=verify)
    with pytest.raises(ValueError, match="changed/nonzero"):
        _verified_zero_research_costs(engine, plan, report)
    assert "research_terminal_source_capacity_used" not in mode


def test_older_carry_costs_and_basis_survive_settlement(tmp_path):
    engine,spec=setup_account(tmp_path,weight=-.2)
    mode=engine.state["modes"][spec.market]
    next_day=_now(18,0)+timedelta(days=1)
    mode["session_date"]=str(next_day.date())
    engine._accrue_margin_carry_cost(mode,next_day)
    engine._persist(next_day)
    old_cost=mode["cumulative_carry_cost_twd"]
    plan=make_plan(engine.state_dir,reports(tmp_path,day=str(next_day.date()),close="995"),next_day.date())
    result=reconcile_candidate(engine.state_dir,plan,recorded_at=next_day)
    mode=json.loads(engine.state_path.read_text())["modes"][spec.market]
    assert mode["cumulative_carry_cost_twd"] == old_cost
    assert result["conversion_cost_reversed_twd"] == 0
    assert mode["open_position_count"] == 0


def test_explicit_last_price_preserves_price_date_and_prior_settlement(tmp_path):
    engine, spec = setup_account(tmp_path)
    previous = dict(contract=CONTRACT, session_date="2026-08-13", settled_count=73,
                    remaining_count=1, recorded_at=_now(17, 0).isoformat(), broker_fill=False)
    engine.state["modes"][spec.market]["manual_close_settlement"] = previous
    engine._persist(_now(17, 0))
    prior_receipt = dict(operation_id="2026-08-13:previous", rows=[{"preserved": True}])
    receipt_path = engine.state_dir / "official_close_settlement_receipt.json"
    receipt_path.write_text(json.dumps(prior_receipt))
    raw = reports(tmp_path, close="----", volume="0")
    reports(tmp_path, day="2026-08-12", close="995", volume="1,000")
    # Future data cannot become the last observed price.
    reports(tmp_path, day="2026-08-14", close="1100", volume="10,000")
    assert make_plan(engine.state_dir, raw, _now(18, 0).date())["blocked_count"] == 1
    plan = make_plan(engine.state_dir, raw, _now(18, 0).date(), last_traded_price_for=["2330"])
    entry = plan["entries"][0]
    assert entry["price"] == 995 and entry["price_date"] == "2026-08-12"
    assert plan["contract"] == LAST_PRICE_CONTRACT
    result = apply_plan(engine.state_dir, plan, recorded_at=_now(18, 0))
    assert result["remaining_count"] == 0
    assert json.loads(receipt_path.read_text()) == prior_receipt
    assert len(list((engine.state_dir / "settlement_receipts").glob("*.json"))) == 2
    mode = json.loads(engine.state_path.read_text())["modes"][spec.market]
    settlement = mode["manual_close_settlement"]
    assert settlement["settled_count"] == 74 and settlement["remaining_count"] == 0
    assert settlement["operations"][0] == previous
    assert settlement["last_traded_prices"][0]["price_date"] == "2026-08-12"
    p = next(iter(mode["positions"].values()))
    assert p["manual_close_settlement"]["price_date"] == "2026-08-12"
    fill = json.loads(engine.fills_path.read_text().splitlines()[-1])
    assert fill["fill_contract"] == LAST_PRICE_CONTRACT
    assert fill["counterfactual_settlement"]["price_date"] == "2026-08-12"
    assert fill["counterfactual_settlement"]["broker_fill"] is False
    assert fill["exchange_match_at"] is None


def test_last_price_does_not_use_zero_volume_carried_price_or_bid(tmp_path):
    engine, _ = setup_account(tmp_path)
    raw = reports(tmp_path, close="----", volume="0")
    reports(tmp_path, day="2026-08-12", close="1050", volume="0")
    reports(tmp_path, day="2026-08-11", close="990", volume="1,000")
    plan = make_plan(engine.state_dir, raw, _now(18, 0).date(), last_traded_price_for=["2330"])
    assert plan["entries"][0]["price"] == 990
    assert plan["entries"][0]["price_date"] == "2026-08-11"
    assert len(plan["sources"]) == 4


@pytest.mark.parametrize("close,volume,match", [
    ("----", "1", "positive volume without close"),
    ("----", "nan", "invalid official volume"),
    ("----", "-1", "invalid official volume"),
    ("----", "bad", "invalid official volume"),
])
def test_last_price_rejects_inconsistent_official_data(tmp_path, close, volume, match):
    engine, _ = setup_account(tmp_path)
    raw = reports(tmp_path, close=close, volume=volume)
    with pytest.raises(ValueError, match=match):
        make_plan(engine.state_dir, raw, _now(18, 0).date(), last_traded_price_for=["2330"])


def test_last_price_missing_report_and_unnecessary_or_unknown_scope_fail_closed(tmp_path):
    engine, _ = setup_account(tmp_path)
    raw = reports(tmp_path, close="----", volume="0")
    reports(tmp_path, day="2026-08-11", close="990")
    with pytest.raises(ValueError, match="missing report"):
        make_plan(engine.state_dir, raw, _now(18, 0).date(), last_traded_price_for=["2330"])
    with pytest.raises(ValueError, match="without residual"):
        make_plan(engine.state_dir, raw, _now(18, 0).date(), last_traded_price_for=["9999"])
    reports(tmp_path, close="995")
    with pytest.raises(ValueError, match="unnecessary"):
        make_plan(engine.state_dir, raw, _now(18, 0).date(), last_traded_price_for=["2330"])


@pytest.mark.parametrize("change", ["price", "date", "source"])
def test_last_price_apply_rechecks_price_date_and_source(tmp_path, change):
    engine, _ = setup_account(tmp_path)
    raw = reports(tmp_path, close="----", volume="0")
    reports(tmp_path, day="2026-08-12", close="995")
    plan = make_plan(engine.state_dir, raw, _now(18, 0).date(), last_traded_price_for=["2330"])
    if change == "price":
        plan["entries"][0]["price"] = 1000
    elif change == "date":
        plan["entries"][0]["price_date"] = "2026-08-13"
    else:
        reports(tmp_path, day="2026-08-12", close="1000")
    before = engine.state_path.read_bytes()
    with pytest.raises(ValueError, match="source"):
        apply_plan(engine.state_dir, plan, recorded_at=_now(18, 0))
    assert engine.state_path.read_bytes() == before


def test_dashboard_discloses_old_price_and_total_settlement_count():
    from stockagent.live.tw_day_trade_dashboard import _operational_issues
    issues = _operational_issues(modes=[dict(market="test", label="測試帳戶", manual_close_settlement={
        "settled_count": 75, "remaining_count": 0,
        "last_traded_prices": [{"symbol": "6680", "price": 53.3, "price_date": "2026-09-09"}],
    })], preopen={}, observed=_now(18, 0))
    issue = next(row for row in issues if row["code"] == "manual_official_close_settlement")
    assert "最後成交價" in issue["title"]
    for phrase in ("75 筆", "剩餘 0 筆", "6680：53.30 元", "2026-09-09", "不是本日收盤成交"):
        assert phrase in issue["detail"]
