from pathlib import Path
import hashlib
import json
import os
import pytest

from stockagent.data_sync import closed_opening_replay as c
from scripts.plan_tw_closed_replay_space import files


def put(p,x):
    p.parent.mkdir(parents=True,exist_ok=True)
    p.write_text(json.dumps(x))
    return hashlib.sha256(p.read_bytes()).hexdigest()


def fixture(repo):
    source=repo/"service_data/live"/("tw_day_trade_simulation.opening-repair-"+"b"*32+".candidate")
    source.mkdir(parents=True)
    live=source.parent/"tw_day_trade_simulation"
    day="2026-11-27"; base=repo/"service_data/operations/tw_day_trade_minute_curves/postclose_recovery"/day
    market="tw_day_trade_100m"; attempt=base/"attempt-aaa"
    p=attempt/"candidate"/market/"replay/ledger_repair_manifest.json"
    m=dict(status="candidate_validated_not_applied",candidate_dir=str(source),live_dir=str(live),market=market,
           simulation_only=True,production_order_possible=False,candidate_files_sha256={
               n:"e"*64 for n in ("signals.jsonl","marks.jsonl","orders.jsonl","fills.jsonl","state.json","events.jsonl")})
    app=dict(status="blocked_not_applied",session_date=day,simulation_only=True,production_order_possible=False,
             live_ledger_replaced=False,broker_orders=0,verified={market:{"manifest_sha256":put(p,m)}},
             recorded_at="2026-11-27T14:00:00+08:00")
    a=attempt/"application.json";put(a,app)
    newer=base/"attempt-bbb";newer.mkdir()
    latest=dict(attempt=str(newer),observed_at="2026-11-27T14:30:00+08:00",session_date=day,
                simulation_only=True,production_order_possible=False)
    put(base/"latest.json",latest)
    return source,p,a,app,base,latest


def test_only_exact_rejected_candidate_and_newer_attempt(tmp_path):
    source,p,a,app,base,latest=fixture(tmp_path)
    item=c.binding(tmp_path,source,p); c.current_binding(tmp_path,item)
    put(base/"latest.json",{**latest,"attempt":str(a.parent)})
    with pytest.raises(ValueError,match="superseded"): c.current_binding(tmp_path,item)
    for bad in ({"status":"applied_native_readback_verified"},{"live_ledger_replaced":True},
                {"broker_orders":False},{"broker_orders":1},{"verified":{}}):
        put(a,{**app,**bad})
        with pytest.raises(ValueError): c.binding(tmp_path,source,p)


def test_closed_source_keeps_no_extra_or_shared_files(tmp_path):
    source,p,*_=fixture(tmp_path)
    member=source/"state.json";member.write_bytes(b"{}");os.utime(member,(0,0))
    meta={"files":files(source)}; c.source_matches(meta,source)
    (source/".download.lock").touch(); c.source_matches(meta,source)
    (source/"new").write_bytes(b"x")
    with pytest.raises(ValueError): c.source_matches(meta,source)
    (source/"new").unlink(); os.link(member,tmp_path/"other")
    with pytest.raises(ValueError): c.source_matches(meta,source)


def test_full_readback_cannot_reuse_different_or_partial_recovery():
    proof=dict(snapshot_id="s",manifest_sha256="a"*64,independently_reconstructed_files=20,independently_reconstructed_bytes=100)
    row=dict(independent_D_readback=True,D_snapshot_id="s",D_manifest_sha256="a"*64,files=19,logical_bytes=100,
             D_full_source_readback=proof)
    assert c.full_recovery(row)
    for bad in ({"snapshot_id":"old"},{"manifest_sha256":"b"*64},{"independently_reconstructed_files":19},
                {"independently_reconstructed_bytes":99}):
        assert not c.full_recovery({**row,"D_full_source_readback":{**proof,**bad}})
