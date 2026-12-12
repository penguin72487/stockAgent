import hashlib
import json
import math
import subprocess
from datetime import date, timedelta

import pytest

from scripts.run_training_observer_transport import master_routes
from scripts import refresh_training_live
from stockagent.live import training_forward_report as report
from stockagent.live.training_monitor import training_experiment_key


def write(path, value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(value))
    return {"path":str(path),"sha256":hashlib.sha256(path.read_bytes()).hexdigest()}


def test_period_needs_matching_cash_account_and_prospective_receipt(tmp_path):
    case="example"
    days=[(date(2026,1,1)+timedelta(days=i)).isoformat() for i in range(6)]
    reg={"last_excluded_taipei_date":"2025-12-31","case_order":["dual/"+case],"fit":{"sha256":"x"}}
    req=write(tmp_path/"request.json",reg)
    base=tmp_path/"research/prospective"
    base.mkdir(parents=True)
    logs=[.01,-.02,.02,-.03,.03,-.01]
    daily=base/"decision-returns.csv"
    daily.write_text("date,TX,example\n"+"".join(f"{d},{x},{abs(x)}\n" for d,x in zip(days,logs)))
    m={"cumulative_return":math.expm1(sum(map(abs,logs)))}
    body=dict(request=req,fit=reg["fit"],fold=14,days=6,period="prospective",scope="prospective",first=days[0],last=days[-1],
        cases={case:{"metrics":m,"default":False}},benchmarks={"TX":{"cumulative_return":math.expm1(sum(logs))}},
        daily={"path":str(daily),"sha256":hashlib.sha256(daily.read_bytes()).hexdigest()})
    results=write(base/"results.json",body)
    assert report._period(tmp_path,"prospective",6,req,reg,True) is None
    write(tmp_path/"dual/example/completion.json",dict(request=req,results=results,scored_days=6))
    assert report._period(tmp_path,"prospective",6,req,reg,False) is None
    data=report._period(tmp_path,"prospective",6,req,reg,True)
    assert data["up_days"]==data["down_days"]==3
    assert data["series"][case]["metrics"]["tx_up_correlation"]==pytest.approx(1)
    assert data["series"][case]["metrics"]["tx_down_correlation"] < -.99
    daily.write_text(daily.read_text().replace(".01",".10",1))
    assert report._period(tmp_path,"prospective",6,req,reg,True) is None


def test_forward_record_uses_registered_identity_and_hides_locations(tmp_path):
    loc="artifacts/markets/test/dual/example"
    stamp="2026-12-11T09:00:00+00:00"
    ident=training_experiment_key(loc,stamp)
    indexroot=tmp_path/"status.experiments"
    index={"source_state":"ok","observed_at":stamp,"runs":{"dual-example":{
        "forward_run":ident,"location":loc,"started_at":stamp,"folds":[{"fold":14,"revision":"p"}]}}}
    row={"case_key":"dual/example","position":15,"forward_validation":{"report_run":ident}}
    write(tmp_path/"status.json",{"contract":"stockagent_training_monitor_v1","observed_at":stamp,
        "source_state":"ok","view":{"queue":[row]}})
    write(indexroot/"dual-example.14.json",{"revision":"p","forward":{"files":{"report":"artifacts/markets/data/report.md"},"windows":{"2025":{}}}})
    assert report.read_case(index,indexroot,ident,14,False)["view"]["locations"] is None
    assert report.read_case(index,indexroot,ident,None,True)["view"]["locations"]["report"].endswith("report.md")
    with pytest.raises(ValueError):
        report.read_case(index,indexroot,ident,1,True)
    write(indexroot/"dual-example.14.json",{"revision":"wrong","forward":{"files":{"report":"wrong"}}})
    assert report.read_case(index,indexroot,ident,14,True)["view"]["locations"] is None


def test_transport_relay_keeps_pinned_direct_identity(tmp_path,monkeypatch):
    target="root@192.0.2.1"
    profile=tmp_path/"ssh.conf";profile.touch(mode=0o600)
    monkeypatch.setenv("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG",str(profile))
    monkeypatch.setenv("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG_TARGET",target)
    monkeypatch.setenv("STOCKAGENT_TRAINING_OBSERVER_INSTANCE_ID","42")
    routes=master_routes(target,41000,tmp_path/"key",tmp_path/"connection","relay.example",41234)
    assert [n for n,_ in routes]==["direct","relay"]
    for (_,args),port in zip(routes,("41000","41234"),strict=True):
        assert args[args.index("-p")+1]==port and args.count("-p")==1
        assert "HostKeyAlias=[192.0.2.1]:41000" in args and "StrictHostKeyChecking=yes" in args
        assert args[-1]==target and "-N" in args and "ClearAllForwardings=yes" in args


def test_live_probe_retries_a_timeout_with_the_same_identity(monkeypatch):
    import gzip
    calls=[]
    def probe(cmd,**opts):
        calls.append((cmd,opts["input"],opts["timeout"]))
        if len(calls)==1:
            raise subprocess.TimeoutExpired(cmd,opts["timeout"])
        return subprocess.CompletedProcess(cmd,0,gzip.compress(b'[]'))
    monkeypatch.setattr(refresh_training_live.subprocess,"run",probe)
    times=iter((100.,112.))
    monkeypatch.setattr(refresh_training_live.time,"monotonic",lambda:next(times))
    assert refresh_training_live._collect_remote(["same-enrolled-command"],b"read") == []
    assert calls==[(["same-enrolled-command"],b"read",12),(["same-enrolled-command"],b"read",6)]


def test_live_probe_preserves_trust_failure(monkeypatch):
    calls=[]
    def probe(cmd,**opts):
        calls.append(cmd)
        raise subprocess.CalledProcessError(255,cmd,stderr=b"Host key verification failed")
    monkeypatch.setattr(refresh_training_live.subprocess,"run",probe)
    with pytest.raises(subprocess.CalledProcessError):
        refresh_training_live._collect_remote(["ssh"],b"read")
    assert len(calls)==1
