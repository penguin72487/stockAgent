from datetime import datetime
from pathlib import Path
from types import SimpleNamespace as NS
import hashlib,json
import pytest
from stockagent.live import tw_intraday_research_preview as trial


FORMAL_MARKETS = ("tw_day_trade_100m", "tw_day_trade_multi_basis", "tw_day_trade_multi_basis_22",
                  "tw_day_trade_v8_annual_log_cash", "tw_day_trade_unit_mgda_2m_20261103",
                  "tw_day_trade_unit_mgda_projection_l1")


def inputs(market=FORMAL_MARKETS[0]):
    clock=datetime.fromisoformat("2026-11-30T09:13:11+08:00")
    rows=[dict(symbol="2330",model_input_price=1000.0,model_input_price_basis="session_open",
               model_input_price_source_date="2026-11-30",model_weight=.25,target_weight=.25),
          dict(symbol="2337",model_input_price=30.1,model_input_price_basis="last_real_trade_provisional_source_unknown",
               model_input_price_source_date="2026-11-27",model_weight=0.,target_weight=0.),
          dict(symbol="0050",model_input_price=None,model_input_price_basis="unresolved_source",
               model_input_price_source_date=None,model_weight=0.,target_weight=0.)]
    return dict(market=market,markets=FORMAL_MARKETS,result=NS(summary=dict(market=market,asof_date="2026-11-30",fold_id=11,
        checkpoint_fingerprint="checkpoint",config_fingerprint="config",day_trade_model_observation="session_open"),
        weights_rows=rows),prefetch=NS(received_at_utc=clock,request_key="request",snapshot=NS(source="private source",timestamp=clock.isoformat())),
        input_hash="f"*64,computed_at=clock,prior=dict(session_date="2026-11-27",open_position_count=4,
        engine_status="margin_carried_waiting_next_signal",margin_carry_position_count=0),release="pinned-code")


def test_output_is_separate_exact_and_does_not_publish_prices_or_trades(tmp_path):
    i=inputs();v=trial.publish(tmp_path,**i);day=v['session_date']
    visible,=trial.visible(tmp_path,day,i['computed_at'],markets=FORMAL_MARKETS)
    assert visible['rows']==[{"symbol":"2330","target_weight":.25}]
    assert not visible['executable'] and "private source" not in json.dumps(visible) and "model_input_price" not in json.dumps(visible)
    assert (visible['opening_count'],visible['prior_count'],visible['unknown_count'])==(1,1,1)
    p=trial.store(tmp_path)/day/'proofs'/(v['proof']+'.json');private=json.loads(p.read_bytes())
    assert trial._hash(private)==v['proof'] and private['model_rows']['2337'][1:3]==['2026-11-27',30.1]
    assert all(trial.store(tmp_path) in path.parents for path in tmp_path.rglob("*.json"))
    assert not list(tmp_path.rglob('latest_signal.json')) and not list(tmp_path.rglob('*.jsonl'))
    assert not trial.visible(tmp_path,'2026-11-27',i['computed_at'],markets=FORMAL_MARKETS)
    path=trial.store(tmp_path)/day/(i['market']+'.json');body=json.loads(path.read_bytes());body['rows'][0]['target_weight']=1.
    path.write_text(json.dumps(body));assert not trial.visible(tmp_path,day,i['computed_at'],markets=FORMAL_MARKETS)


def test_new_formal_enabled_mode_can_publish_and_retired_mode_is_not_read(tmp_path):
    market = "tw_day_trade_unit_mgda_projection_l1"
    known = trial.registered_markets({
        market: NS(enabled=True, day_trade_simulation_enabled=True),
        "retired": NS(enabled=False, day_trade_simulation_enabled=True),
        "nonpaper": NS(enabled=True, day_trade_simulation_enabled=False),
        "../outside": NS(enabled=True, day_trade_simulation_enabled=True),
    })
    assert known == (market,)
    data = inputs(market)
    first = trial.publish(tmp_path, **{**data,"markets": known})
    assert trial.visible(tmp_path,first["session_date"],data["computed_at"],markets=known)[0]["market"] == market
    assert not trial.visible(tmp_path,first["session_date"],data["computed_at"],markets=())
    with pytest.raises(ValueError,match="not an eligible"):
        trial.publish(tmp_path, **{**data, "markets": ()})


@pytest.mark.parametrize("case",["future_source","no_real_open","future_date","duplicate","not_held","divergent","other_critical","old_model","zero_or_negative","bad_hash"])
def test_fail_closed_without_research_head_or_order(tmp_path,case):
    i=inputs();rows=i['result'].weights_rows
    if case=='future_source':i['prefetch'].received_at_utc=datetime.fromisoformat("2026-11-30T09:18:00+08:00")
    elif case=='no_real_open':rows[0]['model_input_price_basis']='unresolved_source';rows[0]['model_input_price']=None
    elif case=='future_date':rows[1]['model_input_price_source_date']='2026-12-01'
    elif case=='duplicate':rows.append(rows[0])
    elif case=='not_held':i['prior']['open_position_count']=0
    elif case=='divergent':i['prior']['ledger_state_divergence']=True
    elif case=='other_critical':i['prior']['engine_status']='critical_unverified_commit'
    elif case=='old_model':i['result'].summary['asof_date']='2026-11-27'
    elif case=='bad_hash':i['input_hash']='unverified'
    else:rows[0]['model_input_price']=0.
    with pytest.raises(ValueError):trial.publish(tmp_path,**i)
    assert not list(tmp_path.rglob('*.json'))


@pytest.mark.parametrize("state", ["margin_carried_waiting_next_signal", "critical_prior_inventory_liquidation"])
def test_native_worker_never_publishes_execution_and_releases_gpu_before_cpu(tmp_path,monkeypatch,state):
    from stockagent.live import opening_signal_revision as rev
    monkeypatch.setenv('STOCKAGENT_SERVICE_CODE_RELEASE','qualified-code')
    i=inputs();events=[];held=i['prior'];q=i['prefetch']
    held['engine_status'] = state
    receipt = {"durability_ack": {"commit_id": "exact-paper-id"}, "ledger_integrity_ready": True,
               "production_order_possible": False, "simulation_only": True, "published_at": i['computed_at']}
    def kwargs(**opts):
        return {**opts,'day_trade_opening_reference_policy':'known_prior_trade_provisional_v1','market':i['market']}
    def forward(**opts):
        assert opts['write'] is False and opts['publish_latest'] is False and not opts['ensure_previous_signal']
        assert opts['_defer_cpu_projection'] and opts['_prefetched_quote'] is q and events[-1]=='gpu'
        return NS(finish=lambda:(events.append('cpu') or i['result']))
    class Lock:
        def acquire(self,*,timeout,owner,priority):
            assert 10 < timeout < 60 and priority==3 and owner=='research-only:'+i['market']
            events.append('gpu');return True
        def release(self):events.append('release')
    cfg=NS(market=i['market'],enabled=True,day_trade_simulation_enabled=True,signal_kwargs=kwargs)
    r=NS(ROOT=tmp_path,_scheduled_market_session_day=lambda *_:(True,'official'),_day_trade_schedule_state=lambda *_:'blocked_open_position',
         _market_configs=lambda:{cfg.market:cfg},_market_enabled=lambda c:c.enabled,
         mode_from_service_sync=lambda *_:held,load_service_sync=lambda *_:receipt,_day_trade_state_dir=lambda:None,
         _effective_market_config=lambda c:c,prefetch_live_signal_prices=lambda **_:q,_MODEL_INFERENCE_LOCK=Lock(),
         refresh_provisional_opening_prefetch=lambda v:v,generate_live_signal=forward)
    monkeypatch.setattr(rev,'opening_input_fingerprint',lambda *_args,**_k:i['input_hash'])
    if state == "critical_prior_inventory_liquidation":
        receipt["ledger_integrity_ready"] = False
        assert trial.run_blocked_mode(r,cfg,now=lambda:i['computed_at']) is None
        receipt["ledger_integrity_ready"] = True
        receipt["published_at"] = "2026-11-29T09:13:11+08:00"
        assert trial.run_blocked_mode(r,cfg,now=lambda:i['computed_at']) is None
        receipt["published_at"] = i['computed_at']
        assert events == []
    assert trial.run_blocked_mode(r,cfg,now=lambda:i['computed_at'])['executable'] is False
    assert events==['gpu','release','cpu']
    r._day_trade_schedule_state=lambda *_:'completed';assert trial.run_blocked_mode(r,cfg,now=lambda:i['computed_at']) is None


def test_missing_then_oldest_mode_first_across_process_restarts(tmp_path):
    import os
    day="2026-11-30"
    path=trial.store(tmp_path)/day
    path.mkdir(parents=True)
    a,b,c,d=FORMAL_MARKETS[:4]
    assert trial.least_recent_first(tmp_path,day,FORMAL_MARKETS[:4])==[a,b,c,d]
    for mode,stamp in ((a,4),(b,2),(c,3)):
        head=path/(mode+'.json')
        head.touch()
        os.utime(head,ns=(stamp,stamp))
    assert trial.least_recent_first(tmp_path,day,FORMAL_MARKETS[:4])==[d,b,c,a]
    assert trial.least_recent_first(tmp_path,"2026-12-01",FORMAL_MARKETS[:4])==[a,b,c,d]


def test_minute_dispatch_does_not_serialize_or_duplicate_slow_modes():
    calls=[];pending={}
    class Ticket:
        finished=False
        def done(self):return self.finished
    def start(market):
        calls.append(market);return Ticket()
    a,b,c,d=FORMAL_MARKETS[:4]
    trial.dispatch_research_tasks(pending,[d,a,b,c],start)
    assert calls==[d,a,b,c]
    old=pending[d];pending[b].finished=True
    trial.dispatch_research_tasks(pending,[d,b,c,a],start)
    assert calls==[d,a,b,c,b] and pending[d] is old and len(pending)==4


def test_real_source_writer_retried_without_inventing_data_or_hiding_other_errors(tmp_path):
    from stockagent.live.tw_public_source_guard import TWPublicSourceUpdatePending
    clock=[0.];calls=[];waiting=TWPublicSourceUpdatePending(tmp_path,tmp_path/'source.lock')
    def attempt(*_):
        calls.append(clock[0])
        if len(calls)<3:raise waiting
        return 'verified-new-source'
    def sleep(dt):clock[0]+=dt
    args=dict(monotonic=lambda:clock[0],sleep=sleep)
    assert trial.run_with_source_retry(None,None,operation=attempt,**args)=='verified-new-source'
    assert calls==[0.,.25,.75]
    def reject(*_):raise ValueError("unknown price is not a source writer")
    with pytest.raises(ValueError,match="unknown price"):
        trial.run_with_source_retry(None,None,operation=reject,**args)
    start=clock[0]
    def never(*_):raise waiting
    with pytest.raises(TWPublicSourceUpdatePending):
        trial.run_with_source_retry(None,None,operation=never,**args)
    assert clock[0]-start==trial.GPU_WAIT_SECONDS


def test_queued_research_waits_behind_formal_revision_and_still_gets_its_turn():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from time import monotonic, sleep
    from stockagent.live.opening_execution_latency import ModelInferenceAdmission
    admission=ModelInferenceAdmission()
    admission.acquire(owner='formal-in-flight',priority=0)
    order=[];started=Event()
    def acquire(name, priority):
        started.set()
        if not admission.acquire(timeout=trial.GPU_WAIT_SECONDS,owner=name,priority=priority):
            return False
        try:order.append(name)
        finally:admission.release()
        return True
    def queued(key):
        deadline=monotonic()+1
        while monotonic()<deadline:
            if admission.snapshot()['queued_by_priority'].get(key):return True
            sleep(.001)
        return False
    with ThreadPoolExecutor(max_workers=2) as pool:
        research=pool.submit(acquire,'research',3)
        try:
            assert started.wait(1) and queued('3')
            regular=pool.submit(acquire,'formal-revision',2)
            assert queued('2')
        finally:admission.release()
        assert research.result(timeout=2) and regular.result(timeout=2)
    assert order==['formal-revision','research']
