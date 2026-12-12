"""Prospective input readiness must be evaluated on each cohort separately."""
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path

import pytest

from stockagent.data.tw_futures_predecision import predecision_issues


def test_prior_window_is_immutable_and_later_sessions_cannot_fill_it(tmp_path: Path):
    dates = [str(date(2026, 12, 11) - timedelta(days=i)) for i in reversed(range(34))]
    request = {"path":"request.json","sha256":"a"*64}
    clocks = ("0845","0900")
    objects = tmp_path/"objects"
    objects.mkdir()
    def publish(day, window, clock):
        body = json.dumps({"dates":window,"feature_lag":1}).encode()
        sha = hashlib.sha256(body).hexdigest()
        (objects/sha).write_bytes(body)
        p = tmp_path/"predecision"/day/(clock+".json")
        p.parent.mkdir(parents=True, exist_ok=True)
        stamp = day+"T"+clock[:2]+":"+clock[2:]+":00+08:00"
        record = dict(request=request,observed_at=stamp,cash_payload_verified_at=stamp,decision_cutoff=stamp,
            cash_generation={"sha256":sha},last_cash_feature_date=window[-1],
            cash_window={"objects":str(objects),"base":{"through":window[-1]},
                         "first_row":0,"files":{"factorized_manifest.json":sha}})
        p.write_text(json.dumps(record))
        return p
    day, next_day = dates[-2:]
    for c in clocks:
        publish(day,dates[:-2],c)
        publish(next_day,dates[1:-1],c)
    def check():
        return predecision_issues(tmp_path,dates,[day,next_day],clocks,request)
    assert check()=={}
    old = publish(day,dates[:-3],"0845")
    assert check()=={day+"/0845":{"reason":"missing_predecision_dates","dates":[dates[-3]]}}
    assert predecision_issues(tmp_path,dates,[next_day],clocks,request)=={}
    rec=json.loads(old.read_bytes())
    rec["cash_payload_verified_at"]=day+"T08:45:01+08:00"
    old.write_text(json.dumps(rec))
    assert check()[day+"/0845"]["reason"]=="unverified_cutoff"
    publish(day,dates[:-1],"0845")
    assert check()[day+"/0845"]["reason"]=="invalid_cash_window"
    publish(day,dates[:-2],"0845")
    (objects/json.loads(old.read_bytes())["cash_generation"]["sha256"]).write_bytes(b"{}")
    with pytest.raises(ValueError,match="invalid predecision cash manifest"):
        check()


def test_missing_or_incomplete_calendar_does_not_count_as_certified(tmp_path):
    day="2026-12-11"
    assert predecision_issues(tmp_path,[day],[day],["0845"],{})[day]["reason"]=="reference_calendar_pending"
    assert predecision_issues(tmp_path,["2026-12-10",day],[day],["0845"],{},lookback=1)[day+"/0845"]["reason"]=="receipt_missing"
    with pytest.raises(ValueError,match="strictly increasing"):
        predecision_issues(tmp_path,[day],[day,day],["0845"],{})
