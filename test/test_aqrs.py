"""No market files, credentials, GPUs or research runs are needed by these controls."""
from __future__ import annotations

import copy
import json
from pathlib import Path

import numpy as np
import pytest
import torch

from scripts import run_tw_aqrs as runner
from stockagent.research import aqrs, aqrs_tw as tw, aqrs_verify as verifier


def synthetic():
    p = json.loads((Path(__file__).parents[1]/runner.PLAN).read_bytes())
    p.update(periods=dict(pilot=["2024-01-02","2024-01-03",2],
                          development=["2024-01-02","2024-01-05",4],
                          review=["2025-01-02","2025-01-05",4]),
             validation_start="2024-01-04", draws=256, block=2)
    return {"policy":p, "environment":"unit-test"}


def record(stage, bp):
    start, _, n = synthetic()["policy"]["periods"][stage]
    dates = (np.datetime64(start)+np.arange(n)).astype(str).tolist()
    return dict(log_returns=[bp/1e4]*n,dates=dates,terminal=np.exp(bp*n/1e4),
                both_days=1,held_days=n,active=[True]*n,account_days=n,turnover=.02)


def fake_engine(monkeypatch, root, *, final_bp=2):
    def mock_panel(plan,clock,stage):
        if stage=="review":
            assert (root/"selection.json").is_file()
        return (stage,clock)

    def mock_replay(market,key,plan):
        stage,clock = market
        if stage=="review":
            return record(stage,final_bp)
        return record(stage,3 if "reverse" in key else -2)

    monkeypatch.setattr(tw,"load_market",mock_panel)
    monkeypatch.setattr(tw,"replay",mock_replay)


def test_research_policy_changes_next_intervention_from_evidence():
    history = {k:dict(worst_bp=i) for i,k in enumerate(aqrs.ANCHORS)}
    a = aqrs.propose("adaptive",history,8)
    history[aqrs.ANCHORS[0]]["worst_bp"] = 9
    b = aqrs.propose("adaptive",history,8)
    assert a != b and a[1] != b[1]
    for name,parent,_ in [a,b]:
        assert sum(x!=y for x,y in zip(name.split("."),parent.split(".")))==1


@pytest.mark.parametrize("coding",aqrs.ENCODINGS)
def test_decisions_do_not_depend_on_future_or_unavailable_values(coding):
    stock = torch.tensor([[.02,-.05,.1],[.01,.02,.03]])
    future = stock*.5
    eligible = torch.tensor([[True,True,False],[False,False,False]])
    original = tw.Observations(stock,future,eligible)
    for family in aqrs.FAMILIES:
        key = family+"."+coding
        result = tw.actions(original,key,.20)
        assert result[~eligible].count_nonzero()==0 and (result.abs().sum(1)<=.200001).all()
        shifted = tw.Observations(stock.clone(),future.clone(),torch.ones_like(eligible))
        shifted.eligible[0] = eligible[0]
        shifted.stock[1] *= -3
        shifted.future[1] *= 6
        shifted.stock[0,2] = 2.
        torch.testing.assert_close(tw.actions(shifted,key,.20)[0],result[0],rtol=0,atol=0)


def test_review_cannot_steer_earlier_steps(tmp_path,monkeypatch):
    design = synthetic()
    seen=[]
    for name,v in [("one",7),("two",-19)]:
        root=tmp_path/name
        root.mkdir()
        fake_engine(monkeypatch,root,final_bp=v)
        task=runner.Campaign(root,design)
        with pytest.raises(ValueError,match="blocked"):
            task.panel("review","0845")
        report=task.finish()
        assert report['promotion'] is False and report['logical_pairs']==42
        assert report["reused_pairs"]>0
        seen.append((runner.read(task.lock)["decisions"], report["methods"]))
    assert seen[0][0]==seen[1][0] and seen[0][1]!=seen[1][1]


def test_resume_repeat_and_receipt_corruption(tmp_path,monkeypatch):
    d=synthetic()
    fake_engine(monkeypatch,tmp_path)
    with pytest.raises(runner.Pause):
        runner.Campaign(tmp_path,d,limit=2).finish()
    assert not (tmp_path/"selection.json").exists()
    original = runner.read(tmp_path/"journal.json")["receipts"]
    task = runner.Campaign(tmp_path,d)
    report = task.finish()
    assert task.count==report["unique_pairs"]-2
    assert original.items() <= task.state["receipts"].items()
    def forbidden(*args,**kwargs):
        pytest.fail("cache miss on verification")
    monkeypatch.setattr(tw,"load_market",forbidden)
    assert runner.Campaign(tmp_path,d,verify=True).finish()==report
    assert runner.Campaign(tmp_path,d).finish()==report
    with pytest.raises(ValueError,match="differs"):
        runner.Campaign(tmp_path,dict(d,changed=True))
    entry=next((tmp_path/"pilot").glob("trial-*.json"))
    entry.write_bytes(entry.read_bytes()+b" ")
    with pytest.raises(ValueError,match="changed evidence"):
        runner.Campaign(tmp_path,d,verify=True).finish()


def test_interrupt_recovery_and_budget(tmp_path,monkeypatch):
    d=synthetic()
    fake_engine(monkeypatch,tmp_path)
    task=runner.Campaign(tmp_path,d)
    task.reserve("pilot/"+aqrs.ANCHORS[0]+".direction")
    after=runner.Campaign(tmp_path,d).finish()
    assert after["interrupted"]==1
    d["policy"]["budget"].update(paired_trials=0,interruption_reserve=0)
    empty=tmp_path/"empty"
    empty.mkdir()
    with pytest.raises(RuntimeError,match="limit"):
        runner.Campaign(empty,d).reserve("one")


def test_refuse_invalid_evidence_and_calendar():
    plan=synthetic()["policy"]
    rows={c:record("development",2) for c in plan["slices"]}
    assert verifier.score(plan,"development",rows)["per_clock"]["0900"]["days"]==2
    for k,v in (("terminal",0.),("turnover",float("nan")),("held_days",0),
                ("dates",["2024-01-02"]*4),("log_returns",[float("nan")]*4)):
        bad=copy.deepcopy(rows)
        bad["0900"][k]=v
        with pytest.raises(ValueError):
            verifier.score(plan,"development",bad)
    with pytest.raises(ValueError):
        verifier.score(plan,"development",{"0900":rows["0900"]})
    with pytest.raises(ValueError):
        verifier.review(plan,{},{})


def test_flat_and_simpler_control_are_real_options():
    p=synthetic()["policy"]
    raw,heavy="cash.raw.trend.direction","cash.raw.trend.magnitude"
    val={k:dict(worst_bp=.5,worst_mdd=-.1,min_held=5) for k in [raw,heavy]}
    assert aqrs.nominate(val,p)["selected"]=="flat"
    val[raw]["worst_bp"]=2.
    val[heavy]["worst_bp"]=2.8
    assert aqrs.nominate(val,p)["selected"]==raw
    val[raw]["worst_mdd"]=-.16
    assert aqrs.nominate(val,p)["selected"]==heavy
    val[heavy]["min_held"]=0
    assert aqrs.nominate(val,p)["selected"]=="flat"


def test_corrupt_asset_cannot_be_substituted(tmp_path):
    x=tmp_path/"receipt"
    x.write_text("other")
    with pytest.raises(ValueError,match="identity mismatch"):
        tw.checked(x,"0"*64)
