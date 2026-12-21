from dataclasses import replace
from datetime import timedelta
import pytest
from test_opening_signal_revision import _now, book, register, ledger, revision_spec, TwDayTradeSimulationEngine
from stockagent.live.tw_day_trade_simulation import PAPER_DAY_BRACKET, REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE
from scripts.rebuild_tw_day_trade_open_price_replay import _apply_historical_kbar_brackets

def start(root, sign):
    spec = replace(revision_spec(root), price_limit_offset_ticks=1)
    e = TwDayTradeSimulationEngine(root)
    s = register(e, spec, 0, sign*.4)
    m = e.state["modes"][spec.market]
    p = next(iter(m["positions"].values()))
    assert p["signed_shares"] == sign*4000
    return spec, e, s, m, p

@pytest.mark.parametrize("sign", (1,-1))
@pytest.mark.parametrize("stop", (True,False))
def test_lmt_partials_strict_cross_session(tmp_path, sign, stop):
    spec,e,s,m,p = start(tmp_path, sign)
    now = _now(9,0,6)
    price = p["stop_trigger_price" if stop else "take_profit_price"]
    touch = book(now, bid=price, ask=price, last=price, bid_volume=1, ask_volume=1)
    e._apply_bracket(p,m,touch,now)
    e._apply_bracket(p,m,touch,now)
    assert p["signed_shares"] == sign*3000
    later=now+timedelta(seconds=1)
    s=register(e,spec,1,-.6,s,at=later,quote=book(later,bid_volume=0,ask_volume=0))
    assert sum(abs(v["signed_shares"]) for v in m["positions"].values())==3000
    now += timedelta(seconds=2)
    crossed = price + sign*(-1 if stop else 1)
    e._apply_bracket(p,m,book(now,bid_volume=0,ask_volume=0,last=crossed),now)
    assert p["signed_shares"] == 0
    exits = [x for x in ledger(e.fills_path) if x.get("fill_contract")==PAPER_DAY_BRACKET]
    assert [x["quantity"] for x in exits]==[1000,3000]
    assert all(x["price"]==price and x["broker_fill"] is x["exchange_fill"] is False for x in exits)
    assert [x["bracket_cross_evidence"]["strict_cross"] for x in exits]==[False,True]
    assert all(o["order_type"]=="LMT" for o in ledger(e.orders_path) if "bracket_cross_evidence" in o)
    e._persist(now)
    e = TwDayTradeSimulationEngine(tmp_path)
    register(e,spec,2,.6,s,at=now+timedelta(seconds=1))
    m = e.state["modes"][spec.market]
    assert m["signal_inventory_targets"]["2330"]==0
    assert not any(v["signed_shares"] for v in m["positions"].values())

def test_no_trial_future_or_depth_cross(tmp_path):
    spec,e,s,m,p=start(tmp_path,1)
    now=_now(9,0,6)
    for extra in ({"simtrade":True},{"trade_quote_at":(now+timedelta(seconds=1)).isoformat()},
                  {"trade_simtrade":True},{"last":1000},{"symbol":"2331"}):
        q=book(now,last=p["lower_limit"],bid=p["lower_limit"],bid_volume=0)
        e._apply_bracket(p,m,q|extra,now)
    assert p["signed_shares"]==4000
    assert not m.get("paper_strict_cross_count")

@pytest.mark.parametrize("stop",(True, False))
def test_completed_candle(tmp_path,stop):
    spec,e,s,m,p=start(tmp_path,1)
    now=_now(9,2,0)
    m.update(simulation_replay=True,counterfactual_open_replay=True,historical_minute_valuation=True,
             entry_fill_contract=REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE)
    price = p["stop_trigger_price" if stop else "take_profit_price"]
    for delta, expected in ((0,4000),(1,0)):
        bar=dict(open=1000,close=1000,volume_shares=1000,
                 high=p["upper_limit"] if stop and delta else price+delta if not stop else 1000,
                 low=price-delta if stop else 1000)
        _apply_historical_kbar_brackets(e,market=spec.market, observed=now,
            bars={"2330":{now.isoformat(timespec="minutes"):bar}},append_mark=False)
        assert p["signed_shares"] == expected
        now+=timedelta(minutes=1)
    assert ledger(e.fills_path)[-1]["price"]==price

@pytest.mark.parametrize("sign", (1,-1))
def test_broker_simulator_only_owner_limits(tmp_path,monkeypatch,sign):
    spec,e,s,m,p=start(tmp_path, sign)
    now=_now(9,0,8)
    staged=[]
    monkeypatch.setattr(e, "_broker_first_active",lambda *_:True)
    monkeypatch.setattr(e, "_stage_broker_first_order",lambda *a,**kw:staged.append(kw))
    e._apply_bracket(p,m,book(now, last=p["lower_limit"],bid_volume=0,ask_volume=0),now)
    assert len(staged)==1 and staged[0]["quantity"]==4000
    assert staged[0]["price_type"]=="LMT"
    assert staged[0]["limit"]==p["stop_trigger_price" if sign>0 else "take_profit_price"]
    assert abs(p["signed_shares"])==4000
    assert "2330" in m["bracket_exit_locks"]

def test_revision_races_price_break(tmp_path):
    spec,e,s,m,p=start(tmp_path,1)
    now=_now(9,0,8)
    register(e,spec,1,-.6,s,at=now,quote=book(now,last=p["lower_limit"],bid_volume=0))
    assert m["signal_inventory_targets"]["2330"] == 0
    assert not any(v["signed_shares"] for v in m["positions"].values())
    assert len([x for x in ledger(e.fills_path) if x.get("fill_contract")==PAPER_DAY_BRACKET])==1

@pytest.mark.parametrize("sign", (1,-1))
def test_uncapped_twse_futures_etf_requires_historical_filled_bar(tmp_path, sign):
    from scripts.rebuild_tw_day_trade_open_price_replay import _eod_kbar_quotes
    from stockagent.live.tw_day_trade_simulation import _unbounded_paper_etf
    spec,e,s,m,p=start(tmp_path, sign)
    m.update(simulation_replay=True,counterfactual_open_replay=True,historical_minute_valuation=True,
             entry_fill_contract=REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE)
    p.update(symbol="00738U", security_type="etf", lower_limit=64.8,upper_limit=79.20)
    stamp=_now(13,20,0)
    bar=dict(open=61.9,close=61.85,high=62.,low=61.8,volume_shares=2000)
    def run():
        return _eod_kbar_quotes(m,{p["symbol"]:{stamp.isoformat(timespec="minutes"):bar}},observed=stamp)
    q=run()[p["symbol"]]
    assert 61.8 <= q["bid"] <= q["ask"] <= 62
    e._paper_bracket(p,m,q,stamp,historical=True)
    assert p.get("bracket_policy")=="foreign_etf_no_daily_limit"
    assert abs(p["signed_shares"])==4000
    assert not _unbounded_paper_etf(m|dict(simulation_replay=False), p)
    bar["volume_shares"]=0
    with pytest.raises(ValueError):run()
    bar["volume_shares"]=2000
    for code,kind in (("2330","stock"),("0050","etf"),("00738U","stock"),("0000U","etf")):
        p.update(symbol=code,security_type=kind)
        with pytest.raises(ValueError,match="requires exact daily limits"):run()

def test_foreign_fund_must_have_listing_on_replay_day():
    from stockagent.live.tw_day_trade_simulation import _unbounded_paper_etf
    m = dict(simulation_replay=True, counterfactual_open_replay=True,
             historical_minute_valuation=True, paper_day_bracket=PAPER_DAY_BRACKET, session_date="2026-02-09")
    p = dict(symbol="00951",security_type="etf")
    assert not _unbounded_paper_etf(m,p)
    m["replay_foreign_etf_listings"]={"00951":"2024-07-25"}
    assert _unbounded_paper_etf(m,p)
    assert not _unbounded_paper_etf(m | {"session_date":"2024-07-24"},p)
    assert not _unbounded_paper_etf(m | {"simulation_replay":False},p)
    assert not _unbounded_paper_etf(m,p | {"symbol":"0050"})
