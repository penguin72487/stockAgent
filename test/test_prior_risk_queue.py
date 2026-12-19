"""The new cases may only extend the authenticated list, never replace earlier jobs."""
import json
import hashlib
from pathlib import Path
from stockagent.live import training_monitor as mon, training_monitor_detail as detail


def test_risk_tail(tmp_path):
    payload = (Path(__file__).parents[1]/"configs/research/tw_prior_risk_20261217.json").read_bytes()
    assert hashlib.sha256(payload).hexdigest() == mon.RISK_DIGEST
    request = json.loads(payload)
    assert request['predecessor_digest'] == mon.CONTROL_DIGEST and request['order'] == mon.RISK_ORDER
    req = tmp_path/mon.RISK_PRIORITY
    req.parent.mkdir(parents=True)
    req.write_bytes(payload)
    doc = tmp_path/mon.RISK_STUDY/"queue-progress.json"
    doc.parent.mkdir(parents=True)
    order = [["other","test"]]*200 + [[k,"state_control"] for k in mon.CONTROL_ORDER]
    parent = dict(current="0900/calendar_append_log_growth", jobs={k:dict(state="complete") for k in mon.CONTROL_ORDER})
    jobs = {k:dict(position=i, state="queued", fold=14) for i,k in enumerate(mon.RISK_ORDER,204)}
    q = dict(case_order=mon.RISK_ORDER,request_sha256=mon.RISK_DIGEST,jobs=jobs,state="queued",current=None)
    def check():
        doc.write_text(json.dumps(q))
        return mon._decision_rate_queue(tmp_path,parent,order,risk=True)
    view, result = check()
    assert view['current']==parent['current'] and result[:203]==order
    assert len(result)==209 and len(set(view['jobs']))==9
    for k in jobs:
        root = mon.scheduled_artifact_root(k, "prior_risk", view)
        assert root == mon.RISK_STUDY / k
        run = mon.live_key_for_path(root.relative_to("artifacts"))
        assert run == k.replace('/','-') and detail.experiment_folds(run)==(14,)
    first, second = mon.RISK_ORDER[:2]
    jobs[first].update(state="trainer_running")
    q.update(state="trainer_running",current=first)
    assert check()[0]['current']==first
    jobs[first].update(state="complete")
    q.update(state="case_finished",current=None)
    assert len(check()[1])==209
    jobs[second].update(fold=13)
    assert check()==(parent,order)
    jobs[second].update(fold=14)
    jobs[mon.RISK_ORDER[-1]].update(state="complete")
    assert check()==(parent,order)
    jobs[mon.RISK_ORDER[-1]].update(state="queued")
    parent["jobs"][mon.CONTROL_ORDER[0]]["state"]="running"
    assert check()==(parent,order)
    parent["jobs"][mon.CONTROL_ORDER[0]]["state"]="complete"
    req.write_bytes(payload+b" ")
    assert check()==(parent,order)
