from copy import deepcopy
from datetime import date
from pathlib import Path

import pytest
from scripts import tw_broker_daily_cutover as guard
from scripts.audit_tw_broker_first_trial import observed_deployment_release


def original():
    modes = {f"m{i}": {**dict.fromkeys(guard.MONEY, 10.5), "positions": {},
                         "pending_entry_orders": {"1":{"remaining_shares": 1000}},
                         "pending_reduction_orders": {}, "session_date":"2026-11-27"} for i in range(8)}
    modes["m0"]["positions"] = {str(i): {"symbol":str(i),"signed_shares":1000, "entry_price":12}
                                for i in range(458)}
    state = {"engine_run_id":"run-A","state_revision":800,"modes":modes}
    b = {"contract":"operator_approved_simulation_restart_financial_baseline_v1","simulation_only":True,
         "production_order_possible":False,"ledger_integrity_ready":True,"engine_run_id":"run-A",
         "state_revision":800,"modes":guard.mode_comparison(modes),"approved_counts":guard.COUNTS,
         "book_sha256":guard.book_fingerprint(state),"previous_book_sha256":guard.book_fingerprint(state)}
    return state,b


@pytest.mark.parametrize("change",["counts","owner","revision","actual_qty","pending","unrealised","cash","NaN","fee","no_scope","benign_tick"])
def test_approval_binds_financial_contents_not_just_totals(change):
    state, baseline = original()
    plan = dict(guard.COUNTS)
    if change=="counts": plan["pending_orders"]=99
    if change=="revision": state["state_revision"]=799
    if change=="owner": state["engine_run_id"]="another"
    if change=="actual_qty": state["modes"]["m0"]["positions"]["0"]["signed_shares"]=-1000
    if change=="pending": state["modes"]["m0"]["pending_entry_orders"]["1"]["remaining_shares"]=500
    if change=="unrealised": state["modes"]["m0"]["open_net_liquidation_pnl_twd"]=9
    if change=="cash": state["modes"]["m0"]["total_equity_twd"]=1
    if change=="NaN": state["modes"]["m0"]["open_net_liquidation_pnl_twd"]=float("nan")
    if change=="fee": state["modes"]["m0"]["positions"]["0"]["remaining_entry_fee_twd"]=1
    if change=="no_scope": del state["modes"]["m1"]
    if change=="benign_tick":
        state["state_revision"]+=1
        state["modes"]["m0"]["last_mark_at"]="2026-12-11T16:01:00+08:00"
        assert len(guard.check_approved_state(baseline,state,plan,require_original_owner=True))==8
    else:
        with pytest.raises(ValueError):
            guard.check_approved_state(baseline,state,plan,require_original_owner=True)


def test_daily_policy_only_installs_exact_operator_directives_and_unwinds(tmp_path,monkeypatch):
    src=tmp_path/"deploy/systemd/stockagent-tw-broker-first-daily.conf.in"
    src.parent.mkdir(parents=True)
    target=tmp_path/"opt-in.conf"
    text=f'[Service]\nEnvironment="{guard.KEY}={guard.START}"\n'
    src.write_text(text)
    calls=[]
    monkeypatch.setattr(guard.subprocess,"run",lambda argv,**kw:calls.append(argv))
    with pytest.raises(RuntimeError):
        with guard.install_daily_policy(tmp_path,target):
            assert target.read_text()==text
            raise RuntimeError("later admission failed")
    assert not target.exists() and calls==[["systemctl","daemon-reload"]]
    src.write_text(text+"Environment=SJ_PRODUCTION=true\n")
    with pytest.raises(ValueError):
        with guard.install_daily_policy(tmp_path,target): pass
    assert not target.exists()


def test_trial_accepts_only_the_same_adopted_policy_and_release():
    from scripts.observe_tw_day_trade_signal_phases import EXPECTED
    src="/private/accepted/release.json"
    proof={"status":"accepted_preserved_inventory","plan":{"engine_only":True,"signal_ids":dict.fromkeys(EXPECTED,"signal"),
        "preserve_open_inventory":True},"inventory_restored_exactly":True,"complete_mode_values_verified":True,
        "engine_ack":{"matched":True},"engine_source_release":src,
        "native_daily_policy":{"release":src,"simulation_eligible_from":guard.START,"preopen_broker_reconciliation_required":True},
        "daily_simulation_admission":{"contract":"eight_mode_daily_simulation_gated_cutover_v1","simulation_only":True,
                                      "production_order_possible":False,"not_before":guard.START}}
    day = date.fromisoformat(guard.START)
    assert observed_deployment_release(proof,day)==Path(src)
    assert observed_deployment_release(proof,date(2026,12,11)) is None
    for field, key, value in (("engine_ack","matched",False),("native_daily_policy","release","other"),
                              ("daily_simulation_admission","production_order_possible",True)):
        invalid=deepcopy(proof);invalid[field][key]=value
        assert observed_deployment_release(invalid,day) is None
    assert observed_deployment_release(dict(proof,status="planned"),day) is None
    wrong=deepcopy(proof); roster=wrong["plan"]["signal_ids"]; roster.pop(next(iter(roster)));roster["another"]="signal"
    assert observed_deployment_release(wrong,day) is None
