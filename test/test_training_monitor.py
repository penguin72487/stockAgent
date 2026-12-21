from datetime import UTC, datetime, timedelta
import hashlib
import json
import os
import shlex
import subprocess

import numpy as np
import pytest

from scripts import refresh_training_monitor as collector
from stockagent.live import training_backtest_day as day, training_live, training_monitor as monitor, training_monitor_detail as detail
from stockagent.live import training_result_mirror


STAMP = "2026-11-24T02:00:00+00:00"


def test_composition_can_run_while_prior_queue_stays_held(tmp_path):
    from pathlib import Path
    priority = tmp_path / monitor.COMPOSE_PRIORITY
    priority.parent.mkdir(parents=True)
    priority.write_bytes((Path(__file__).parents[1]/"configs/research/tw_rsi_composition_20261221.json").read_bytes())
    assert hashlib.sha256(priority.read_bytes()).hexdigest() == monitor.COMPOSE_DIGEST
    target = tmp_path / monitor.COMPOSE_STUDY / "queue-progress.json"
    target.parent.mkdir(parents=True)
    order = [["earlier","unused"]]*200 + [[k,"state_control"] for k in monitor.CONTROL_ORDER] + [
        [k,"prior_risk"] for k in monitor.RISK_ORDER]
    old = {"state":"paused","jobs":{k:{"state":"complete"} for k in monitor.CONTROL_ORDER}}
    old["jobs"].update({k:{"state":"queued"} for k in monitor.RISK_ORDER})
    spec = json.loads(priority.read_bytes())
    cases = spec["order"]
    jobs = {k:dict(position=i, state="queued",fold=spec["fold"][k.split("/")[0]])
            for k,i in zip(cases,spec["generations"],strict=True)}
    jobs[cases[0]]["state"]="trainer_running"
    q=dict(request_sha256=monitor.COMPOSE_DIGEST,case_order=cases,state="trainer_running",current=cases[0],jobs=jobs)
    target.write_text(json.dumps(q))
    new, index = monitor._decision_rate_queue(tmp_path,old,order,compose=True)
    assert new["current"]==cases[0] and len(index)==212 and index[:209]==order
    assert all(new["jobs"][k]["state"]=="queued" for k in monitor.RISK_ORDER)
    for k in cases:
        path=monitor.scheduled_artifact_root(k,"rsi_composition",new)
        assert detail.experiment_folds(monitor.live_key_for_path(path.relative_to("artifacts")))==(jobs[k]["fold"],)
    jobs[cases[2]]["state"]="complete"
    target.write_text(json.dumps(q))
    assert monitor._decision_rate_queue(tmp_path,old,order,compose=True)==(old,order)


def test_decision_rate_is_after_adaptive_without_losing_previous_cash(tmp_path, monkeypatch):
    req = tmp_path / monitor.RATE_PRIORITY
    req.parent.mkdir(parents=True)
    req.write_bytes(b'{"job":"decision"}')
    digest = hashlib.sha256(req.read_bytes()).hexdigest()
    monkeypatch.setattr(monitor, "RATE_DIGEST", digest)
    order = [["a", "b"]] * 164 + [[monitor.ADAPTIVE_ORDER[-1], "adaptive"]]
    queue = {"jobs": {"cash0900/adaptive": {"state": "complete"}}}
    path = tmp_path / monitor.RATE_STUDY / "queue-progress.json"
    path.parent.mkdir(parents=True)
    cases = monitor.RATE_ORDER
    q = dict(request_sha256=digest, case_order=cases, current=cases[0], state="trainer_running",
             jobs={k: dict(state="trainer_running" if n == 166 else "queued", position=n,
                           fold=10 if k.startswith("cash") else 14) for n,k in enumerate(cases, 166)})
    path.write_text(json.dumps(q))
    live, sequence = monitor._decision_rate_queue(tmp_path, queue, order)
    assert sequence[:165] == order and len(sequence) == 177
    assert live["current"] == cases[0] and live["jobs"]["cash0900/adaptive"]["state"] == "complete"
    for k in cases:
        root = monitor.scheduled_artifact_root(k, "decision_rate", live)
        run = monitor.live_key_for_path(root.relative_to("artifacts"))
        assert detail.experiment_folds(run) == ((10,) if k in monitor.RATE_CASH else (14,))
    q["jobs"][cases[1]]["state"] = "trainer_running"
    path.write_text(json.dumps(q))
    assert monitor._decision_rate_queue(tmp_path, queue, order) == (queue, order)


def test_envelope_is_bound_to_completed_predecessor_when_started(tmp_path,monkeypatch):
    req=tmp_path/monitor.ENVELOPE_PRIORITY
    req.parent.mkdir(parents=True)
    req.write_bytes(b'{"study":"test"}')
    digest=hashlib.sha256(req.read_bytes()).hexdigest()
    monkeypatch.setattr(monitor,"ENVELOPE_DIGEST",digest)
    path=tmp_path/monitor.ENVELOPE_STUDY/"queue-progress.json"
    path.parent.mkdir(parents=True)
    order=[["prior","other"]]*165+[[k,"decision_rate"] for k in monitor.RATE_ORDER]
    queue=dict(jobs={k:{"state":"complete"} for k in monitor.RATE_ORDER})
    cases=monitor.ENVELOPE_ORDER
    q=dict(request_sha256=digest,case_order=cases,current=None,state="queued",
           jobs={k:dict(position=i,state="queued",fold=10 if k in monitor.RATE_CASH else 14)
                 for i,k in enumerate(cases,178)})
    path.write_text(json.dumps(q))
    queue["jobs"][monitor.RATE_ORDER[-1]]["state"]="running"
    view,jobs=monitor._decision_rate_queue(tmp_path,queue,order,envelope=True)
    assert len(jobs)==191 and jobs[:177]==order
    for k in cases:
        root=monitor.scheduled_artifact_root(k,"decision_envelope",view)
        run=monitor.live_key_for_path(root.relative_to("artifacts"))
        assert detail.experiment_folds(run)==((10,) if k.startswith("cash0900/") else (14,))
    q.update(current=cases[0],state="trainer_running")
    q["jobs"][cases[0]]["state"]="trainer_running"
    path.write_text(json.dumps(q))
    assert monitor._decision_rate_queue(tmp_path,queue,order,envelope=True)==(queue,order)
    queue["jobs"][monitor.RATE_ORDER[-1]]["state"]="complete"
    view,jobs=monitor._decision_rate_queue(tmp_path,queue,order,envelope=True)
    assert view["current"]==cases[0] and view["effective_planned_cases"]==191


def test_jepa_requires_completed_atg_and_unmodified_terminal_folds(tmp_path, monkeypatch):
    req = tmp_path / monitor.JEPA_PRIORITY
    req.parent.mkdir(parents=True)
    req.write_bytes(b"approved")
    digest = hashlib.sha256(req.read_bytes()).hexdigest()
    monkeypatch.setattr(monitor, "JEPA_DIGEST", digest)
    path = tmp_path / monitor.JEPA_STUDY / "queue-progress.json"
    path.parent.mkdir(parents=True)
    order = [["prior", "other"]]*177 + [[k, "decision_envelope"] for k in monitor.ENVELOPE_ORDER]
    queue = dict(jobs={k: {"state": "complete"} for k in monitor.ENVELOPE_ORDER})
    cases = monitor.JEPA_ORDER
    jobs = {k: dict(position=i, state="queued", fold=10 if k.startswith("cash0900/") else 14)
            for i,k in enumerate(cases,192)}
    q = dict(request_sha256=digest, case_order=cases, current=None, state="queued", jobs=jobs)
    path.write_text(json.dumps(q))
    view, sequence = monitor._decision_rate_queue(tmp_path, queue, order, jepa=True)
    assert len(sequence) == 200 and sequence[:191] == order
    assert [p[0] for p in sequence[191:]] == cases
    for key in cases:
        root = monitor.scheduled_artifact_root(key, "market_jepa", view)
        run = monitor.live_key_for_path(root.relative_to("artifacts"))
        assert detail.experiment_folds(run) == (jobs[key]["fold"],)
    for broken in ("predecessor", "fold", "digest"):
        queue["jobs"][monitor.ENVELOPE_ORDER[-1]]["state"] = "running" if broken=="predecessor" else "complete"
        jobs[cases[0]]["fold"] = 14 if broken=="fold" else 10
        if broken=="digest":
            req.write_bytes(b"modified")
        path.write_text(json.dumps(q))
        assert monitor._decision_rate_queue(tmp_path,queue,order,jepa=True) == (queue,order)


def test_control_waits_without_replacing_current_jepa_or_reordering(tmp_path,monkeypatch):
    req = tmp_path / monitor.CONTROL_PRIORITY
    req.parent.mkdir(parents=True)
    req.write_bytes(b"state control")
    digest = hashlib.sha256(req.read_bytes()).hexdigest()
    monkeypatch.setattr(monitor, "CONTROL_DIGEST", digest)
    path = tmp_path / monitor.CONTROL_STUDY / "queue-progress.json"
    path.parent.mkdir(parents=True)
    order = [["prior", "other"]]*191 + [[k, "market_jepa"] for k in monitor.JEPA_ORDER]
    queue = dict(current=monitor.JEPA_ORDER[0], jobs={k: {"state": "queued"} for k in monitor.JEPA_ORDER})
    queue["jobs"][monitor.JEPA_ORDER[0]]["state"]="running"
    cases = monitor.CONTROL_ORDER
    jobs = {k: dict(position=i, state="queued", fold=10 if k.startswith("cash0900/") else 14)
            for i,k in enumerate(cases,201)}
    q = dict(request_sha256=digest, case_order=cases, current=None, state="queued", jobs=jobs)
    path.write_text(json.dumps(q))
    view, sequence = monitor._decision_rate_queue(tmp_path, queue, order, control=True)
    assert len(sequence)==203 and sequence[:200]==order and view["current"]==queue["current"]
    assert [p[0] for p in sequence[200:]]==cases
    for k in cases:
        root=monitor.scheduled_artifact_root(k, "state_control", view)
        run=monitor.live_key_for_path(root.relative_to("artifacts"))
        assert detail.experiment_folds(run)==(jobs[k]["fold"],)
    jobs[cases[0]]["state"]="trainer_running"
    q.update(state="trainer_running",current=cases[0])
    path.write_text(json.dumps(q))
    assert monitor._decision_rate_queue(tmp_path,queue,order,control=True)==(queue,order)
    for j in queue["jobs"].values():
        j["state"]="complete"
    view, sequence = monitor._decision_rate_queue(tmp_path,queue,order,control=True)
    assert view["current"]==cases[0] and view["effective_planned_cases"]==203
    bad=order.copy()
    bad[191],bad[192]=bad[192],bad[191]
    assert monitor._decision_rate_queue(tmp_path,queue,bad,control=True)==(queue,bad)
    req.write_bytes(b"changed")
    assert monitor._decision_rate_queue(tmp_path,queue,order,control=True)==(queue,order)


def test_adaptive_priority_preserves_numbers_and_cash_terminal_fold(tmp_path, monkeypatch):
    req = tmp_path / monitor.ADAPTIVE_PRIORITY
    req.parent.mkdir(parents=True)
    req.write_bytes(b'{"job":"test"}')
    digest = hashlib.sha256(req.read_bytes()).hexdigest()
    monkeypatch.setattr(monitor, "ADAPTIVE_DIGEST", digest)
    order = [["a", "b"]] * 161 + [[monitor.ASYMMETRIC_ORDER[-1], "asymmetric_payoff"]]
    old = "0900/calendar_append_log_growth"
    queue = {"current": old, "jobs": {old: {"state": "running", "closed_fit": True}}}
    previous = tmp_path / monitor.scheduled_artifact_root(old, "walk_forward_append", queue)
    previous.mkdir(parents=True)
    (previous / "progress.json").write_text(json.dumps(
        dict(state="failed", failure=dict(message="143"), fold=dict(id=9))))
    path = tmp_path / monitor.ADAPTIVE_STUDY / "queue-progress.json"
    path.parent.mkdir(parents=True)
    cases = monitor.ADAPTIVE_ORDER
    q = dict(request_sha256=digest, case_order=cases, current=cases[0], state="trainer_running",
             jobs={k: dict(state="trainer_running" if i == 163 else "queued", position=i,
                           fold=10 if i == 165 else 14) for i, k in enumerate(cases, 163)})
    path.write_text(json.dumps(q))
    new, sequence = monitor._adaptive_priority(tmp_path, queue, order)
    assert sequence[:162] == order and sequence[162:] == [[k, "adaptive"] for k in cases]
    assert new["current"] == cases[0] and new["jobs"][old]["state"] == "paused"
    assert queue["jobs"][old]["state"] == "running"
    for case in cases:
        root = monitor.scheduled_artifact_root(case, "adaptive", new)
        key = monitor.live_key_for_path(str(root.relative_to("artifacts")))
        cash = case == "cash0900/adaptive"
        assert key == ("0900-adaptive_cash" if cash else case.replace("/", "-"))
        assert detail.LEGACY_RUN_KEY.fullmatch(key)
        assert detail.experiment_folds(key) == ((10,) if cash else (14,))
    q["jobs"][cases[-1]]["fold"] = 14
    path.write_text(json.dumps(q))
    assert monitor._adaptive_priority(tmp_path, queue, order) == (queue, order)


def test_comparison_retry_bounds_only_unchanged_incomplete_folds(tmp_path):
    run = "control-0845"
    rows = []
    for i in range(1, 11):
        path = detail.record_file(tmp_path, run, i)
        path.write_text(json.dumps({"revision": str(i)}))
        os.utime(path, (i, i))
        rows.append(dict(fold=i, revision=str(i), reusable=False, summary={"state": "complete"},
                         local_identity=list(detail._file_token(path))))
    previous = {"runs": {run: {"folds": rows}}}
    assert collector._known_records(tmp_path, previous) == {run: {str(i): str(i) for i in range(6, 10)}}
    # A damaged record cannot be retained just because its retry was deferred.
    detail.record_file(tmp_path, run, 8).write_text("changed")
    assert "8" not in collector._known_records(tmp_path, previous)[run]
    for row in rows[:5]:
        row["reusable"] = True
    assert set(collector._known_records(tmp_path, previous)[run]) == set("12345")


def test_asymmetric_jobs_follow_tail_and_reject_unbound_directional_stats(tmp_path):
    root = tmp_path / monitor.ASYMMETRIC_STUDY
    period = root / "research/2025"
    period.mkdir(parents=True)
    def write(path, obj):
        raw = json.dumps(obj).encode()
        path.write_bytes(raw)
        return {"path":str(path),"sha256":hashlib.sha256(raw).hexdigest()}
    keys = monitor.ASYMMETRIC_ORDER
    order = [["dual/original","prior"]]*151 + [[monitor.CONSENSUS_COLLATERAL_ORDER[-1],"consensus_collateral"]]
    parent = {"path":str(tmp_path/monitor.CONSENSUS_COLLATERAL_STUDY/"request.json"),
              "sha256":monitor.CONSENSUS_COLLATERAL_REQUEST}
    proto = write(root/"research/protocol.json", {"fold":14})
    ref = write(root/"request.json", {"registered_at":STAMP, "case_order":keys,"parent":parent,
                                      "protocol":proto,"fit":{"sha256":"a"*64}})
    jobs = {key:dict(state="queued",fold=14,artifacts=str(root/key),observed_days=0,
                     target_days=60,scored_days=0) for key in keys}
    write(root/"queue-progress.json",dict(request_sha256=ref["sha256"],state="waiting_for_predecessors",
                                          jobs=jobs,case_order=keys))
    case="asymmetric_sizing"
    daily={"sha256":"b"*64}
    summary=dict(request=ref,period="2025",fold=14,days=243,daily=daily)
    signed=dict(**summary,amendment_sha256=proto["sha256"],parent=parent,flat_tx_days=1,
                cases={case:dict(up=dict(days=137,rho=.5),down=dict(days=105,rho=-.3))})
    pin=write(period/"directional.json",signed)
    rates={k:.3 for k in ("cumulative_return","sharpe","sortino","max_drawdown","tx_correlation")}
    write(period/"results.json",dict(**summary,scope="historical development",fit={"sha256":"a"*64},
        directional=pin,cases={case:dict(default=False,metrics=rates)}))
    def read(queue_order):
        return monitor._append_funded_books(tmp_path,{},queue_order,study="asymmetric_payoff",
            folder=monitor.ASYMMETRIC_STUDY,digest=ref["sha256"],keys=keys,preceding=152,
            last=order[-1],parent=monitor.CONSENSUS_COLLATERAL_STUDY,parent_sha=monitor.CONSENSUS_COLLATERAL_REQUEST)
    assert read(order[:-1])[0]=={}
    queue,appended=read(order)
    assert len(appended)==162 and appended[160][0]=="dual/"+case
    assert queue["jobs"]["dual/"+case]["historical_metrics"]["2025"]["tx_down_correlation"]==-.3
    signed["cases"][case]["down"]["rho"]=-.99
    write(period/"directional.json",signed)
    assert "tx_down_correlation" not in read(order)[0]["jobs"]["dual/"+case]["historical_metrics"]["2025"]


def test_closed_fit_detail_and_final_replay_keep_the_current_fold(tmp_path):
    root = monitor.WALK_FORWARD_APPEND_STUDY.relative_to("artifacts")
    case = "0845/calendar_append_log_growth"
    assert monitor.live_key_for_path(root/case/"fit-through-20260924-v1") == case.replace("/", "-")
    assert monitor.live_key_for_path(root/case/"unregistered") is None
    progress = dict(updated_at=STAMP, state="running", phase="training", fold={"id":2}, group={"name":"train_2011-2012"})
    path = tmp_path/"trainer.log"
    message = "[Train [2011, 2012] fold 2 final-test]: backtest chunk 5/14 rows=[1024,1280)"
    path.write_text(message+"\n")
    current = monitor._with_final_replay_progress(tmp_path,progress)
    assert current["phase"]=="testing" and current["work"]=={"completed":4,"total":14,"unit":"batch"}
    path.write_text(message+"\n[sparse-source] dates=32:64 nnz=12 origin=source_build logical_cells=72 resident_bytes=48 payload_bytes=32 contract=sparse_v3\n")
    assert monitor._with_final_replay_progress(tmp_path,progress)["phase"]=="testing"
    for wrong in (message.replace("fold 2","fold 1")+"\n",message+"\nnew operation started\n", message):
        path.write_text(wrong)
        assert monitor._with_final_replay_progress(tmp_path,progress)==progress
    path.write_text(message+"\n")
    os.utime(path,(1,1))
    assert monitor._with_final_replay_progress(tmp_path,progress)==progress


def test_enrolled_observer_uses_runtime_only_after_matching_instance(tmp_path, monkeypatch):
    profile = tmp_path / "ssh.conf"
    profile.write_text("Host example.net\n")
    profile.chmod(0o600)
    runtime = tmp_path / "report runtime"
    python = runtime / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.touch(mode=0o700)
    target = "root@example.net"
    monkeypatch.setenv("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG", str(profile))
    monkeypatch.setenv("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG_TARGET", target)
    monkeypatch.setenv("STOCKAGENT_TRAINING_OBSERVER_INSTANCE_ID", "64811964")
    monkeypatch.setenv("STOCKAGENT_TRAINING_OBSERVER_FINTECH_ENV_PATH", str(runtime))
    argv = collector.enrolled_ssh(target, 22, tmp_path / "identity", ('printf "%s" "$FINTECH_ENV_PATH"',))
    remote_command = shlex.split(argv[-1])
    accepted = subprocess.run(remote_command, env={**os.environ, "CONTAINER_ID": "64811964"},
                              check=True, capture_output=True, text=True)
    assert accepted.stdout == str(runtime)
    rejected = subprocess.run(remote_command, env={**os.environ, "CONTAINER_ID": "62787038"},
                              capture_output=True)
    assert (rejected.returncode, rejected.stdout) == (21, b"")
    python.chmod(0o600)
    missing = subprocess.run(remote_command, env={**os.environ, "CONTAINER_ID": "64811964"},
                             capture_output=True)
    assert (missing.returncode, missing.stdout) == (22, b"")


def test_research_receipt_poll_retries_partial_publications_and_skips_unchanged(tmp_path):
    from pathlib import Path
    study = Path("artifacts/markets/study")
    base = tmp_path / study
    (base / "research").mkdir(parents=True)
    order = ["0900/example"]
    request = base / "request.json"
    target = base / "research/target.json"
    request.write_text(json.dumps({"case_order": order}))
    target.write_text("{}")
    known = training_result_mirror.local_enrollments(tmp_path, [study])
    digest = known[str(study)]["request"]
    queue = dict(case_order=order, jobs={order[0]: {"state": "complete"}},
                 request_sha256=digest, state="completed", updated_at=STAMP)
    paths = {k: dict(path=str(base/order[0]/"fold_14"/v), sha256="a"*64) for k,v in (
        ("model","checkpoint_best.pt"),("backtest","test_backtest.npz"))}
    results = dict(request={"sha256": digest}, target={"sha256": training_result_mirror.sha(target.read_bytes())},
                   completed=1, cases={order[0]: {"position": 102, **paths}})
    core = training_result_mirror.CORE
    docs = {core[0]: json.dumps(queue), core[1]: json.dumps(results), core[2]: "position,case\n102,0900/example\n"}
    packaged = {str(study): {"documents": dict(docs)}}
    bad = {str(study): {"documents": {**docs, core[1]:json.dumps({**results,"completed":0})}}}
    assert "error" in training_result_mirror.apply_receipts(tmp_path, known, bad)[str(study)]
    assert not (base/core[0]).exists()
    assert training_result_mirror.apply_receipts(tmp_path, known, packaged)[str(study)]["completed"]==1
    known = training_result_mirror.local_enrollments(tmp_path,[study])
    assert training_result_mirror.collect(tmp_path,known)=={}
    (base/core[2]).write_text("damaged")
    assert str(study) in training_result_mirror.collect(tmp_path,known)


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def test_engineering_progress_requires_bound_receipts_and_never_counts_as_a_formal_fold(tmp_path):
    root=tmp_path/monitor.ISSUER_PATH_STUDY
    order=[f"{e}-{a}-{i}" for e in ("1130","1204") for a in ("exact","period4") for i in (1,2)]
    req=root/"request.json"; amend=root/"research/execution-amendment.json"
    write_json(req,{"speed_order":order});write_json(amend,{"case_order":order})
    ref={"sha256":hashlib.sha256(req.read_bytes()).hexdigest()}
    p={"trial":order[1],"request":ref,"amendment":{"sha256":hashlib.sha256(amend.read_bytes()).hexdigest()},"updated_at":STAMP}
    write_json(root/"research/speed-progress.json",p)
    speed=tmp_path/"artifacts/operations/futures-learning-path-20261205/speed"
    write_json(speed/order[0]/"accepted.json",{"request":ref,"timing":{"sha256":"a"*64},"validation":[.1]*4})
    write_json(speed/order[1]/"fold/progress.json",{"epoch":{"current":3}})
    s=monitor._public_issuer_speed(monitor._issuer_path_speed(tmp_path))
    assert (s["accepted"],s["epoch"],s["selected"])==(1,3,False)
    write_json(root/"research/speed-progress.json",{**p,"request":{"sha256":"b"*64}})
    assert monitor._issuer_path_speed(tmp_path) is None


def test_final_artifact_failure_and_confirmed_report_replay_have_distinct_public_states():
    key = "0845/market_growth_free"
    progress = {"schema_version":1,"state":"failed","phase":"failed","updated_at":STAMP,
                "fold":{"selected_ids":[14],"completed_ids":[],"id":14},"epoch":{"current":165,"total":1000},
                "failure":{"type":"RuntimeError","message":"Distributed phase 'final_fold_artifacts' failed on rank 0: /private/path"}}
    job={"state":"failed"}
    raw={"queue":{"state":"case_finished","current":key,"jobs":{key:job}},
         "order":[[key,"market_independence"]],"controls":{},
         "runs":{key:{"progress":progress,"curve":{"epoch":165,"no_improve":100}}}}
    row=monitor.project_snapshot(raw)["queue"][0]
    assert (row["state"],row["failure_phase"],row["no_improve"])==("failed","final_fold_artifacts",100)
    assert "/private/path" not in json.dumps(row)
    job.update(state="running",report_recovery_from_epoch=165,original_report_failure=progress["failure"])
    raw["queue"]["state"]="trainer_running"
    row=monitor.project_snapshot(raw)["queue"][0]
    assert (row["state"],row["phase"],row["epoch"],row["completed_folds"])==("running","report_recovery",165,0)
    job["state"]="failed";raw["queue"]["state"]="case_finished"
    progress["failure"]["message"]="training gradient is nonfinite"
    assert monitor.project_snapshot(raw)["queue"][0]["failure_phase"] is None


@pytest.mark.parametrize("parent_root,study_root,keys,study,contract,preceding", [
    (monitor.MGDA_GEOMETRY, monitor.MARKET_INDEPENDENCE, monitor.MARKET_ORDER, "market_independence",
     "stockagent_futures_fold14_market_independence_v1", 46),
    (monitor.MARKET_INDEPENDENCE, monitor.REGIME_STUDY, monitor.REGIME_ORDER, "regime_growth",
     "stockagent_futures_fold14_regime_v1", 58),
    (monitor.REGIME_STUDY, monitor.INVENTORY_STUDY, monitor.INVENTORY_ORDER, "inventory_alpha",
     "stockagent_futures_fold14_inventory_alpha_v1", 66),
    (monitor.INVENTORY_STUDY, monitor.BUDGET_STUDY, monitor.BUDGET_ORDER, "gross_budget",
     "stockagent_futures_fold14_learned_budget_v1", 74),
    (monitor.BUDGET_STUDY, monitor.TRANSFER_STUDY, monitor.TRANSFER_ORDER, "issuer_transfer",
     "stockagent_futures_fold14_issuer_transfer_v1", 78),
    (monitor.TRANSFER_STUDY, monitor.OPEN_CLOSE_STUDY, monitor.OPEN_CLOSE_ORDER, "observed_open_gap",
     "stockagent_futures_fold14_observed_gap_v1", 86),
    (monitor.OPEN_CLOSE_STUDY, monitor.HIERARCHY_STUDY, monitor.HIERARCHY_ORDER, "feature_hierarchy",
     "stockagent_futures_fold14_feature_hierarchy_v1", 89),
    (monitor.HIERARCHY_STUDY, monitor.HIERARCHY_GAIN_STUDY, monitor.HIERARCHY_GAIN_ORDER, "hierarchy_init",
     "stockagent_futures_fold14_hierarchy_gain_v1", 99),
    (monitor.HIERARCHY_GAIN_STUDY, monitor.ISSUER_PATH_STUDY, monitor.ISSUER_PATH_ORDER, "issuer_route_geometry",
     "stockagent_issuer_routing_periodic_mgda_v1", 101),
    (monitor.ISSUER_PATH_STUDY, monitor.ISSUER_BLEND_STUDY, monitor.ISSUER_BLEND_ORDER, "issuer_blend",
     "stockagent_fold14_issuer_blend_v1", 109),
    (monitor.ISSUER_BLEND_STUDY, monitor.SESSION_OPPORTUNITY_STUDY, monitor.SESSION_OPPORTUNITY_ORDER,
     "session_opportunity", "stockagent_fold14_session_opportunity_v1", 117),
    (monitor.SESSION_OPPORTUNITY_STUDY, monitor.ONE_LOT_STUDY, monitor.ONE_LOT_ORDER,
     "one_lot_value", "stockagent_fold14_native_one_lot_value_v1",119),
])
def test_dated_study_follows_its_enrolled_predecessor(tmp_path,parent_root,study_root,keys,study,contract,preceding):
    parent = tmp_path / parent_root / "request.json"
    write_json(parent, {"fold":14})
    parent_sha = hashlib.sha256(parent.read_bytes()).hexdigest()
    root = tmp_path / study_root
    request = {"contract":contract,"case_order":keys,
               "parent":{"path":str(parent),"sha256":parent_sha}}
    write_json(root/"request.json",request)
    status = {"contract":request["contract"],"case_order":keys,"fold":14,"predecessor_count":preceding,
              "request_sha256":hashlib.sha256((root/"request.json").read_bytes()).hexdigest(),
              "predecessor_request_sha256":parent_sha,"state":"waiting_for_geometry","updated_at":STAMP,
              "jobs":{k:{"state":"queued","study":study,"artifacts":str(root/k)} for k in keys}}
    write_json(root/"queue-progress.json",status)
    order=[[f"enrolled-{i}","architecture"] for i in range(preceding)]
    primary={"effective_planned_cases":preceding,"state":"trainer_running","current":"old","jobs":{"old":{"state":"running"}}}
    def load():
        return monitor._append_dated_study(tmp_path,primary,order,root=root,keys=keys,
                                           contract=request["contract"],study=study)
    q, stages=load()
    assert q["current"]=="old" and stages==order+[[k,study] for k in keys]
    view = monitor.project_snapshot({"queue": q, "order": stages})
    assert [row["case_key"] for row in view["queue"]] == keys
    assert monitor.live_key_for_path(str(study_root).removeprefix("artifacts/")+"/"+keys[0])==keys[0].replace("/","-")
    assert monitor.live_key_for_path(str(monitor.ARCHITECTURE).removeprefix("artifacts/")+"/"+keys[0]) is None
    write_json(parent, {"replaced":True})
    assert load()==(primary,order)


def test_live_catalog_joins_only_current_trainers_and_groups_distributed_ranks(tmp_path):
    repo = tmp_path / "repo"
    for name in ("train.py", "stockagent/config.py", "stockagent/training/lifecycle.py"):
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    proc = tmp_path / "proc"
    (proc / "sys/kernel/random").mkdir(parents=True)
    (proc / "sys/kernel/random/boot_id").write_text("test-boot")
    (proc / "stat").write_text("btime 1767225600\n")
    now = datetime.fromtimestamp(1767225600 + 1000, UTC)

    def process(pid, parent, seconds, state, argv, *, exe="/usr/bin/python3"):
        folder = proc / str(pid)
        folder.mkdir()
        ticks = seconds * os.sysconf("SC_CLK_TCK")
        (folder / "stat").write_text(f"{pid} (process) {state} {parent}" + " 0" * 17 + f" {ticks}\n")
        (folder / "cmdline").write_bytes(b"\x00".join(os.fsencode(arg) for arg in argv) + b"\x00")
        (folder / "cwd").symlink_to(repo)
        (folder / "exe").symlink_to(exe)

    futures = ["train.py", "--config", "futures.yaml"]
    process(10, 1, 100, "S", ["python", *futures])
    process(11, 10, 102, "S", ["python", "-m", "torch.distributed.run", "--nproc_per_node=2", *futures])
    process(12, 11, 103, "R", ["python", "-u", *futures])
    process(13, 11, 103, "R", ["python", "-u", *futures])
    process(16, 12, 104, "S", ["python", "-u", *futures])
    process(20, 1, 900, "S", ["python", "train.py", "--config=crypto.yaml"])
    process(30, 1, 150, "S", ["python", "train.py", "--config", "stocks.yaml"])
    process(31, 1, 151, "S", ["python", "train.py", "--config", "stocks.yaml"])
    process(40, 1, 120, "S", ["python", *futures, "--mode=infer"])
    process(41, 1, 121, "S", ["python", *futures, "--check-data-only"])
    process(42, 1, 123, "Z", ["python", *futures])
    process(43, 1, 123, "S", ["bash", "flock", "python", *futures], exe="/usr/bin/bash")

    def stamp(seconds):
        return (now - timedelta(seconds=seconds)).isoformat()

    def progress(path):
        write_json(path / "progress.json", {
            "schema_version": 1, "run_mode": "train", "phase": "validation", "started_at": stamp(890), "updated_at": stamp(1),
            "fold": {"id": 14, "selected_ids": [13, 14], "completed_ids": [12, 13, 13], "total": 2},
            "epoch": {"current": 71, "total": 10000}, "work": {"completed": 10, "total": 200, "unit": "batch"},
            "group": {"name": "train_1999-2011"}, "private": "secret", "failure": {"traceback": "secret"},
        })

    progress(repo / monitor.ARCHITECTURE / "0845/residual_signal")
    progress(repo / "artifacts/crypto")
    progress(repo / "artifacts/stocks")
    curve = repo / monitor.ARCHITECTURE / "0845/residual_signal/train_1999-2011/epoch_curve.jsonl"
    curve.parent.mkdir()
    curve.write_text('{"epoch":70,"val_mean":0.42,"no_improve":4}\n{"epoch":71')
    configs = {
        "futures.yaml": {"experiment_name": "期貨實驗", "runner": {"output_dir": str(monitor.ARCHITECTURE / "0845/residual_signal")},
                         "trading": {"execution_mode": "tw_stock_context_futures_portfolio"}},
        "crypto.yaml": {"runner": {"output_dir": "artifacts/crypto"}, "data": {"parquet_root": "data_okx/1m"}},
        "stocks.yaml": {"runner": {"output_dir": "artifacts/stocks"}, "data": {"parquet_root": "data_yahoo/us_stocks"}},
    }
    jobs = training_live.collect_live_trainers(repo, proc_root=proc, now=now, config_loader=lambda path: configs[path.name])
    assert len(jobs) == 4
    by_market = {row["market"]: row for row in jobs}
    assert by_market["tw-futures"] == {
        "id": by_market["tw-futures"]["id"], "market": "tw-futures", "detail": "0845-residual_signal",
        "name": "期貨實驗", "model": None, "execution_mode": "tw_stock_context_futures_portfolio",
        "workers": 2, "state": "running", "phase": "validation", "started_at": stamp(900), "updated_at": stamp(1),
        "fold": {"id": 14, "done": 1, "total": 2}, "epoch": {"current": 71, "total": 10000},
        "work": {"done": 10, "total": 200, "unit": "batch"}, "validation_loss": 0.42, "no_improve": 4,
    }
    assert by_market["crypto"]["state"] == "starting" and by_market["crypto"]["updated_at"] is None
    assert [job["state"] for job in jobs if job["market"] == "us-equity"] == ["shared_output", "shared_output"]
    assert len({job["id"] for job in jobs}) == 4 and "secret" not in json.dumps(jobs)


def test_live_feed_distinguishes_unreachable_and_stale_from_idle(tmp_path):
    path = tmp_path / "live.json"
    now = datetime.fromisoformat(STAMP)
    write_json(path, {"contract": training_live.CONTRACT, "nodes": [
        {"node": "idle", "source_state": "ok", "observed_at": STAMP, "jobs": []},
        {"node": "gone", "source_state": "unavailable", "observed_at": STAMP, "jobs": [{"id": "last"}]},
        {"node": "slow", "source_state": "ok", "observed_at": (now - timedelta(minutes=1)).isoformat(), "jobs": []},
        {"node": "new", "source_state": "unavailable", "jobs": []},
    ]})
    nodes = training_live.read_training_live_snapshot(path, now=now)["nodes"]
    assert [node["state"] for node in nodes] == ["fresh", "unreachable", "stale", "unavailable"]
    assert nodes[0]["jobs"] == [] and nodes[1]["jobs"] == [{"id": "last"}]


def test_gradient_geometry_tail_preserves_current_and_verifies_its_request(tmp_path):
    order = [[f'prior/{i}', 'architecture'] for i in range(38)]
    main = {'effective_planned_cases':38, 'state':'trainer_running', 'current':order[-1][0],
            'jobs':{key:{'state':'running'} for key,_ in order}}
    root = tmp_path / monitor.MGDA_GEOMETRY
    keys = monitor.GEOMETRY_ORDER
    request = {'contract':'stockagent_futures_fold14_gradient_geometry_tail_v1', 'case_order':keys,
               'parent':{'sha256':'b'*64}}
    write_json(root/'request.json', request)
    status = {'contract':request['contract'], 'case_order':keys, 'fold':14, 'predecessor_count':38,
              'predecessor_request_sha256':'b'*64, 'state':'waiting_for_entmax_screen', 'updated_at':STAMP,
              'current':None, 'request_sha256':hashlib.sha256((root/'request.json').read_bytes()).hexdigest(),
              'jobs':{key:{'state':'queued', 'study':'mgda_geometry','artifacts':str(root/key)} for key in keys}}
    write_json(root/'queue-progress.json', status)
    combined, joint = monitor._append_mgda_geometry(tmp_path, main, order)
    assert [key for key,_ in joint] == [key for key,_ in order] + keys
    assert combined['effective_planned_cases'] == 46 and combined['current'] == main['current']
    done = {**main, 'state':'completed', 'jobs':{key:{'state':'complete'} for key,_ in order}}
    assert monitor._append_mgda_geometry(tmp_path, done, order)[0]['state'] == 'waiting_for_entmax_screen'
    assert monitor.scheduled_artifact_root(keys[0], 'mgda_geometry', combined) == monitor.MGDA_GEOMETRY / keys[0]
    write_json(root/'request.json', {**request, 'case_order':list(reversed(keys))})
    assert monitor._append_mgda_geometry(tmp_path, main, order) == (main,order)


@pytest.mark.parametrize("planned_cases", [16, 20, 24, 30, 38])
def test_collector_uses_runner_order_checks_progress_and_drops_private_fields(tmp_path, planned_cases):
    root = tmp_path / monitor.ARCHITECTURE
    root.mkdir(parents=True)
    architecture = ["temporal_attention_pool", "residual_signal", "market_tokens_only", "latent_factors_only"]
    priority = []
    if planned_cases >= 20:
        architecture.extend(sorted(monitor.DIRECTION_CASES))
        priority = ["0900/tradable_beta_neutral", "0845/tradable_beta_neutral"]
    if planned_cases >= 24:
        architecture.extend(sorted(monitor.COSINE_CASES))
        priority.insert(1, "0845/tradable_long_short_cosine")
    factorial = ["unit_mgda_projection_l1", "log_utility_entmax", "unit_mgda_entmax", "log_utility_projection_l1"]
    runner = f"MODELS = {dict.fromkeys(architecture, {})!r}\n"
    (root / "queue_with_unit_mgda.py").write_text(runner, encoding="utf-8")
    write_json(root / "request-continuous-tx-and-unit-mgda.json", {
        "runner_sha256": hashlib.sha256(runner.encode()).hexdigest(),
        "case_priority": priority,
        "unit_mgda_factorial": {"cases": [{"clock": clock, "case": case}
                                            for clock in monitor.CLOCKS for case in factorial]},
    })
    keys = [f"{clock}/{case}" for group in (architecture, factorial) for clock in monitor.CLOCKS for case in group]
    keys = list(dict.fromkeys([*priority, *keys]))
    queue = {"state": "trainer_running", "planned_cases": len(keys), "updated_at": STAMP, "current": keys[1],
             "jobs": {key: {"artifacts": "/private/credential"} for key in keys}}
    if planned_cases >= 24:
        queue["jobs"][keys[1]].update(run_generation=monitor.CAP_GENERATION, epoch_cap=1000)
        write_json(tmp_path / monitor.ARCHITECTURE / monitor.CAP_GENERATION / keys[1] / "progress.json", {
            "schema_version": 1, "state": "running", "phase": "training", "updated_at": STAMP,
            "fold": {"selected_ids": [14], "completed_ids": [], "id": 14},
            "epoch": {"current": 12, "total": 1000},
        })
    queue["jobs"][keys[0]]["state"] = "complete"
    write_json(root / "queue-progress.json", queue)
    interrupted = tmp_path / monitor.ARCHITECTURE / keys[2] / "progress.json"
    write_json(interrupted, {
        "schema_version": 1, "state": "failed", "phase": "failed", "updated_at": STAMP,
        "fold": {"selected_ids": [14], "completed_ids": [], "id": 14},
        "epoch": {"current": 200, "total": 1000},
    })

    expected = keys
    if planned_cases >= 30:
        tail = [f"{clock}/{case}" for clock in monitor.CLOCKS for case in monitor.LEARNING_CASE_LABELS]
        if planned_cases == 38:
            tail.extend(f"{clock}/{case}" for clock in monitor.CLOCKS for case in monitor.CAPITAL_OPTIMIZER_CASE_LABELS)
        expected = keys + tail
        queue.update(learning_diagnostics_cases=len(tail), effective_case_order=expected,
                     effective_planned_cases=planned_cases)
        write_json(root / "queue-progress.json", queue)
        learning_path = tmp_path / monitor.LEARNING_DIAGNOSTICS / "queue-progress.json"
        learning = {field: queue[field] for field in ("updated_at", "state", "current", "effective_case_order")}
        learning.update(case_order=tail, jobs={key: {"study": "learning_diagnostics", "epoch_cap": 1000}
                                                for key in tail})
        write_json(learning_path, {**learning, "updated_at": "2026-11-24T01:59:59+00:00"})
        with pytest.raises(ValueError, match="current publication"):
            monitor.collect_raw(tmp_path)
        if planned_cases == 30:
            write_json(root / "queue-progress.json", {
                **queue, "state": "case_failures", "queue_error": {"kind": "CalledProcessError"},
            })
            failed = monitor.collect_raw(tmp_path)
            assert failed["queue"]["state"] == "case_failures"
            write_json(root / "queue-progress.json", queue)
        write_json(learning_path, learning)

    for index, clock in enumerate(monitor.CLOCKS):
        run = tmp_path / monitor.FULL / clock
        state, phase, fold, done = ("complete", "complete", 14, 14) if index == 0 else ("running", "training", 10, 9)
        write_json(run / "progress.json", {
            "schema_version": 1, "state": state, "phase": phase, "updated_at": STAMP,
            "group": {"name": "train_2011-2022"}, "epoch": {"current": 150, "total": 600},
            "fold": {"selected_ids": list(range(1, 15)), "completed_ids": list(range(1, done + 1)), "id": fold},
        })
        epoch = run / "train_2011-2022" / "epoch_curve.jsonl"
        epoch.parent.mkdir()
        epoch.write_text('{"epoch":149,"no_improve":98,"best_val_loss":-0.01}\n{"epoch":150', encoding="utf-8")

    view = monitor.project_snapshot(monitor.collect_raw(tmp_path))
    assert view["queue_order_verified"]
    assert [(row["clock"], row["completed_folds"], row["fold"]) for row in view["controls"]] == [
        ("08:45", 14, 14), ("09:00", 9, 10),
    ]
    assert view["controls"][1]["validation_epoch"] == 149
    assert view["controls"][1]["no_improve"] == 98
    assert [entry["case_key"] for entry in view["queue"]] == expected
    assert [entry["state"] for entry in view["queue"][:3]] == ["complete", "running", "queued"]
    assert view["queue"][2]["phase"] is None
    if planned_cases >= 24:
        assert view["queue"][1]["epoch"] == 12 and view["queue"][1]["epoch_cap"] == 1000
    if planned_cases >= 30:
        assert [entry["position"] for entry in view["queue"][-len(tail):]] == list(range(25, planned_cases + 1))
        assert view["queue"][-1]["study"] == "learning_diagnostics"
        assert monitor.scheduled_artifact_root(tail[-1], "learning_diagnostics", queue) == monitor.LEARNING_DIAGNOSTICS / tail[-1]
    assert "/private/credential" not in json.dumps(view)

    queue["jobs"] = dict(reversed(list(queue["jobs"].items())))
    write_json(root / "queue-progress.json", queue)
    disagreement = monitor.project_snapshot(monitor.collect_raw(tmp_path))
    assert not disagreement["queue_order_verified"]
    assert disagreement["queue"] == []
    assert len(disagreement["controls"]) == 2


def test_snapshot_preserves_last_verified_view_and_labels_transport_age(tmp_path):
    path = tmp_path / "status.json"
    observed = datetime.fromisoformat(STAMP).astimezone(UTC)
    assert monitor.read_training_monitor_snapshot(path, now=observed)["feed_state"] == "waiting"

    view = {"controls": [], "queue": []}
    document = {"contract": monitor.SNAPSHOT_CONTRACT, "source_state": "ok", "observed_at": STAMP,
                "checked_at": STAMP, "view": view}
    write_json(path, document)
    assert monitor.read_training_monitor_snapshot(path, now=observed)["feed_state"] == "fresh"
    later = observed + timedelta(seconds=monitor.MAX_FEED_AGE_SECONDS + 1)
    stale = monitor.read_training_monitor_snapshot(path, now=later)
    assert stale["feed_state"] == "stale"
    assert stale["view"] == view

    document.update(source_state="unavailable", checked_at=later.isoformat())
    write_json(path, document)
    disconnected = monitor.read_training_monitor_snapshot(path, now=later)
    assert disconnected["feed_state"] == "unreachable"
    assert disconnected["view"] == view
    assert disconnected["observed_at"] == STAMP
    assert disconnected["checked_at"] == later.isoformat()

    with pytest.raises(ValueError, match="no enrolled progress source"):
        monitor.project_snapshot({"queue": {"state": "/private/unknown"}})


def test_fold_curve_keeps_actual_validation_and_ignores_incomplete_append(tmp_path):
    curve = tmp_path / "epoch_curve.jsonl"
    curve.write_text(
        '{"epoch":1,"schema_version":1,"train_loss":0.2,"val_mean":0.1,"best_val_loss":0.1}\n'
        '{"epoch":2,"schema_version":1,"train_loss":0.15,"val_mean":null,"best_val_loss":0.1}\n'
        '{"epoch":3,"schema_version":1,"train_loss":0.12,"val_mean":0.08}', encoding="utf-8",
    )
    assert detail._loss_curve(curve) == ([[1, 2], [0.2, 0.15], [0.1, None], [None, None]], [])


def test_unpublished_dual_clock_does_not_block_cash_fold_collection(tmp_path):
    pending = monitor.CLOCK_FORWARD_ORDER[0]
    inputs = dict(order=[[pending, "clock_forward"], ["cash0900/adaptive", "adaptive"]],
                  controls={}, runs={}, queue={"jobs": {}}, recovery={})
    studies = detail.collect_experiments(tmp_path, inputs, {})
    assert studies[pending.replace("/", "-")]["folds"] == []
    assert studies[detail.ADAPTIVE_CASH_DETAIL]["folds"][0]["fold"] == 10


def test_cash_uses_matched_tx_dates_without_stitched_capital_or_future_rows(monkeypatch, tmp_path):
    from stockagent.backtest import report
    from scripts.refresh_tw_futures_continuous_tx_reports import summarize

    root = tmp_path / monitor.ADAPTIVE_STUDY / "cash0900/adaptive"
    write_json(root / "run_manifest.json", {"selected_fold_ids": [10], "execution_mode": "tw_day_trade"})
    path = root / "fold_10/test_backtest.npz"
    path.parent.mkdir()
    ledger = np.datetime64("2026-01-02") + np.arange(183)
    decisions = np.delete(ledger, 10)
    dates = decisions[:181]
    returns = np.zeros(len(ledger))
    returns[[10, 11, -1]] = [.01, .03, -.9]
    marker = dict(fold_id=10, test_rows=181, test_date_start=str(dates[0]), test_date_end=str(dates[-1]))

    def packet(nav):
        np.savez(path, dates=dates, strategy_returns=np.zeros(181), turnovers=np.zeros(181),
                 carry_initial_capital=10_000_000, carry_segment_initial_nav=np.array([nav]))
        monkeypatch.setattr(detail, "ADAPTIVE_CASH_PACKET_SHA", hashlib.sha256(path.read_bytes()).hexdigest())

    class Plan:
        def independent(self, fold):
            assert fold == 14
            return dict(dates=ledger, decision_dates=decisions, benchmark_log_returns=returns)

    tx = detail.ContinuousTxComparison(tmp_path)
    tx.reporting = None, report, summarize, lambda _: Plan()
    packet(10_000_000)
    result = tx.compare(root, "0900", marker, (10,), include_days=True)
    assert len(result["days"]) == 181
    assert result["nav"][2][9] == 1
    assert result["nav"][2][10] == result["nav"][2][-1] == pytest.approx(np.exp(.04))
    packet(50_000_000)
    with pytest.raises(ValueError, match="reset capital"):
        tx.compare(root, "0900", marker, (10,))


def test_continuous_tx_comparison_uses_matched_account_rows_and_first_year(monkeypatch, tmp_path):
    root = tmp_path / monitor.FULL / "0845"
    write_json(root / "run_manifest.json", {
        "selected_fold_ids": list(range(1, 15)), "execution_mode": "tw_stock_context_futures_portfolio",
        "decision_clock": "08:45_open", "mode_details": {"binding": "verified"},
    })
    dates = np.array(["2024-12-31", "2025-01-02"], dtype="datetime64[D]")
    strategy, benchmark, turnover = np.array([0.1, 0.2]), np.array([0.3, 0.4]), np.array([0., 0.])

    class Plan:
        def independent(self, fold):
            assert fold == 12
            return {"decision_dates": dates, "benchmark_log_returns": benchmark}

    def read(path, replay, bindings):
        assert path == root / "fold_12/test_backtest.npz"
        assert replay["decision_dates"] is dates and bindings == {"binding": "verified"}
        return dates, strategy, turnover, {}

    from stockagent.backtest import report
    from scripts.refresh_tw_futures_continuous_tx_reports import summarize
    tx = detail.ContinuousTxComparison(tmp_path)
    tx.plans["0845"] = Plan()
    monkeypatch.setattr(tx, "_reporting", lambda: (read, report, summarize, None))
    marker = {"fold_id": 12, "test_rows": 2, "test_date_start": "2024-12-31", "test_date_end": "2025-01-02"}
    result = tx.compare(root, "0845", marker, tuple(range(1, 15)))
    first, full = (result["scopes"][key] for key in ("first_year", "full"))
    assert first["rows"] == 1 and full["rows"] == 2
    assert first["tx"]["cumulative_return"] == pytest.approx(np.expm1(0.3))
    assert full["strategy"]["cumulative_return"] == pytest.approx(np.expm1(0.3))
    assert result["nav"][2][-1] == pytest.approx(np.exp(0.7))
    with pytest.raises(ValueError, match="decision dates differ"):
        tx.compare(root, "0845", {**marker, "test_date_end": "2025-01-03"}, tuple(range(1, 15)))


def test_experiment_cache_reuses_stable_records_and_fail_closes_mixed_generations(tmp_path):
    run = "0845-unit_mgda_projection_l1"
    data = {"revision": "r1", "loss": [[1], [-0.15], [0.05]], "nav": None,
            "locations": {"model": "artifacts/markets/experiment/fold_14/model.pt"}}
    folder = {"name": "Unit MGDA", "clock": "08:45", "location": "artifacts/markets/experiment", "reports": []}
    fold = {"fold": 14, "revision": "r1", "reusable": True,
            "summary": {"fold": 14, "state": "complete"}, "record": data}
    collector._publish_experiments(tmp_path, {}, {run: {**folder, "folds": [fold]}}, STAMP)
    current = detail.read_index(tmp_path)
    path = detail.record_file(tmp_path, run, 14)
    original_mtime = path.stat().st_mtime_ns
    assert collector._known_records(tmp_path, current) == {run: {"14": "r1"}}
    collector._publish_experiments(tmp_path, current, {run: {**folder, "folds": [{"fold": 14, "revision": "r1"}]}}, STAMP)
    assert path.stat().st_mtime_ns == original_mtime
    assert detail.read_training_experiment(run, root=tmp_path)["view"]["loss"] == data["loss"]
    assert "locations" not in detail.read_training_experiment(run, root=tmp_path)["view"]
    assert detail.read_training_experiment(run, root=tmp_path, include_locations=True)["view"]["locations"]["fold"] == data["locations"]
    write_json(path, {**data, "revision": "r2"})
    assert collector._known_records(tmp_path, current) == {run: {}}
    pending = detail.read_training_experiment(run, root=tmp_path)["view"]
    assert not pending["record_ready"] and pending["loss"] is None
    collector._publish_experiments(tmp_path, current, None, STAMP)
    assert detail.read_training_experiment(run, root=tmp_path)["feed_state"] == "unreachable"


def test_live_experiment_shows_unfinished_loss_and_archive_keeps_completed_folds(monkeypatch, tmp_path):
    run = "control-0845"
    records = [{"fold": fold, "revision": f"r{fold}", "reusable": True,
                "summary": {"fold": fold, "state": status}, "record": {"revision": f"r{fold}", "loss": [[1], [2], [3], [4]]}}
               for fold, status in [(1, "complete"), (2, "running"), (3, "pending")]]
    collector._publish_experiments(tmp_path, {}, {run: {"name": "Test", "clock": "08:45", "location": "market", "reports": [], "folds": records}}, STAMP)
    source = tmp_path / "live.json"
    monkeypatch.setattr(training_live, "SNAPSHOT_PATH", source)
    revision, job = "1" * 64, "a" * 24
    stamp = datetime.now(UTC).isoformat()
    write_json(source, {"contract": training_live.CONTRACT, "nodes": [{"node": "vastai1T", "source_state": "ok",
        "observed_at": stamp, "jobs": [{"id": job, "detail": run, "fold": {"id": 2}, "curve_revision": revision}]}]})
    newer = [[1, 2], [2, 1.5], [3, 2.5], [4, None]]
    write_json(training_live.curve_file(source, "vastai1T", job, revision), {"revision": revision, "loss": newer})
    view = detail.read_training_experiment(run, 2, root=tmp_path)["view"]
    assert (view["planned_folds"], view["completed_folds"], view["selected_fold"]) == (3, 1, 2)
    assert [row["state"] for row in view["folds"]] == ["complete", "running"]
    assert view["revision"] == revision and view["loss"] == newer and view["nav"] is None
    history = detail.read_training_experiment(run, root=tmp_path, include_in_progress=False)["view"]
    assert history["selected_fold"] == 1 and [row["fold"] for row in history["folds"]] == [1]
    assert day.read_training_backtest_day(run, 2, "2026-01-02", revision, live_root=tmp_path) is None


def test_queue_handoff_preserves_a_previous_completion_with_a_verified_local_curve(tmp_path):
    key, run = "0845/market_tokens_only", "0845-market_tokens_only"
    job = {"state": "complete", "run_generation": monitor.CAP_GENERATION,
           "artifact_state": "previous_observer_only", "epoch_cap": 1000,
           "last_validation": {"case_key": key, "fold": 14, "validation_epoch": 250,
                               "no_improve": 100, "updated_at": STAMP, "best_val_loss": -0.2}}
    queue = {"state": "trainer_running", "jobs": {key: job}}
    raw = {"queue": queue, "order": [[key, "architecture"]], "controls": {}, "runs": {}}
    expected_location = str(monitor.scheduled_artifact_root(key, "architecture", queue))
    assert monitor.project_snapshot(raw)["queue"][0]["validation_epoch"] == 250
    updates = detail.collect_experiments(tmp_path, raw, {})
    assert updates[run] == {"retained_completion": True, "location": expected_location}

    loss = [[250], [-0.1], [-0.2], [-0.3]]
    archive = {run: {"name": "Market tokens", "clock": "08:45", "location": expected_location,
                     "started_at": STAMP, "reports": [],
                     "folds": [{"fold": 14, "revision": "original", "reusable": True,
                                "summary": {"fold": 14, "state": "complete"},
                                "record": {"revision": "original", "loss": loss}}]}}
    collector._publish_experiments(tmp_path, {}, archive, STAMP)
    previous = detail.read_index(tmp_path)
    collector._publish_experiments(tmp_path, previous, updates, STAMP)
    assert detail.read_training_experiment(run, root=tmp_path)["view"]["loss"] == loss
    detail.record_file(tmp_path, run, 14).unlink()
    collector._publish_experiments(tmp_path, previous, updates, STAMP)
    assert run not in detail.read_index(tmp_path)["runs"]


def test_missing_strategy_curve_uses_only_the_bound_control_benchmark(tmp_path):
    run, control = "0845-market_tokens_only", "control-0845"
    window = {"start": "2026-01-02", "end": "2026-09-24"}
    dates = [window["start"], window["end"]]
    dataset = {"from": "2011-01-03", "to": dates[-1], "dates": 3850}
    scope = {**window, "rows": 2, "tx": {"cumulative_return": 0.25}, "strategy": {"cumulative_return": 0.5}}
    control_path = detail.record_file(tmp_path, control, 14)
    write_json(control_path, {"revision": "control", "nav": [dates, [1.1, 1.5], [1.05, 1.25]],
                             "log_nav": [dates, [0.04, 0.18], [0.02, 0.10]]})
    write_json(detail.record_file(tmp_path, run, 14), {"revision": "retained", "loss": [[1], [0.1], [0.2], [0.3]]})
    case_row = {"fold": 14, "revision": "retained", "summary": {"state": "complete", "fold": 14, "test_window": window}}
    control_row = {"fold": 14, "revision": "control", "local_identity": list(detail._file_token(control_path)),
                   "summary": {"state": "complete", "fold": 14, "test_window": window, "scopes": {"full": scope}}}
    index = {"runs": {
        run: {"name": "Market tokens", "clock": "08:45", "dataset": dataset, "folds": [case_row]},
        control: {"name": "Control", "clock": "08:45", "dataset": dataset, "folds": [control_row]},
    }}
    view = detail.read_training_experiment(run, 14, root=tmp_path, index=index)["view"]
    assert view["nav"] is None and view["loss"] == [[1], [0.1], [0.2], [0.3]]
    reference = view["benchmark_fallback"]
    assert (reference["run"], reference["revision"]) == (control, "control")
    assert reference["nav"] == [dates, [1.05, 1.25]]
    assert reference["scopes"]["full"] == {key: value for key, value in scope.items() if key != "strategy"}

    case_row["summary"]["test_window"] = {**window, "end": "2026-09-23"}
    assert "benchmark_fallback" not in detail.read_training_experiment(run, 14, root=tmp_path, index=index)["view"]
    case_row["summary"]["test_window"] = window
    write_json(control_path, {"revision": "different"})
    assert "benchmark_fallback" not in detail.read_training_experiment(run, 14, root=tmp_path, index=index)["view"]


def test_fold14_recovery_preserves_original_and_requires_the_daily_ledger(tmp_path):
    case = "0845/tradable_l1_cosine"
    run = case.replace("/", "-")
    recovered = "recovery-" + run
    location = monitor.FOLD14_RECOVERY / case
    dates = ["2026-01-02", "2026-01-05"]
    nav = [dates, [1.0, 0.99], [1.02, 1.01]]
    summary = {"state": "complete", "fold": 14, "scopes": {"full": {"rows": 2}}}
    old = {"fold": 14, "revision": "original", "summary": {"state": "complete", "fold": 14}}
    row = {"fold": 14, "revision": "rerun", "summary": summary}
    index = {"runs": {run: {"name": "Original", "clock": "08:45", "folds": [old]}, recovered: {
        "name": "Rerun", "clock": "08:45", "folds": [row], "recovery_state": "complete"}}}
    write_json(detail.record_file(tmp_path, run, 14), {"revision": "original", "loss": [[1], [0.1], [0.2], [0.3]]})
    write_json(detail.record_file(tmp_path, recovered, 14), {"revision": "rerun", "nav": nav, "log_nav": nav})
    assert monitor.live_key_for_path(str(location.relative_to("artifacts"))) == recovered
    assert detail.read_training_experiment(recovered, 14, root=tmp_path, index=index)["view"]["nav"] is None
    assert not detail.read_training_experiment(run, 14, root=tmp_path, index=index)["view"]["curve_recovery"]["chart_ready"]

    sides = {"strategy": {"pnl": 0.0, "positions": []}, "benchmark": {"pnl": 10.0, "positions": [["202601", 1]]}}
    assert detail._full_daily_comparison({"nav": nav, "days": {dates[0]: sides}}) is None
    days = dict.fromkeys(dates, sides)
    assert detail._full_daily_comparison({"nav": nav, "days": days})["days"] == days
    row.update(day_months=day.write_day_projection(tmp_path, recovered, 14, "rerun", days),
               day_projection_version=day.PROJECTION_VERSION)
    assert detail.read_training_experiment(recovered, 14, root=tmp_path, index=index)["view"]["nav"] == nav
    original = detail.read_training_experiment(run, 14, root=tmp_path, index=index)["view"]
    assert original["loss"] == [[1], [0.1], [0.2], [0.3]] and original["nav"] is None
    assert original["curve_recovery"] == {"run": recovered, "state": "complete", "chart_ready": True}
    index["runs"][recovered].update(location=str(location), started_at=STAMP)
    row["local_identity"] = list(detail._file_token(detail.record_file(tmp_path, recovered, 14)))
    collector._publish_experiments(tmp_path, index, {}, STAMP)
    assert detail.read_training_experiment(recovered, 14, root=tmp_path)["view"]["nav"] == nav


def test_operator_pause_keeps_the_interrupted_fold_without_counting_a_failure():
    case, following = "0900/residual_signal", "0900/market_tokens_only"
    queue = {"state": "paused", "current": case, "planned_cases": 2,
             "jobs": {case: {"state": "paused", "epoch_cap": 1000}, following: {"state": "queued"}},
             "pause": {"case": case, "fold": 14, "epoch": 1, "stopped_at": STAMP}}
    stopped = {"schema_version": 1, "updated_at": STAMP, "state": "failed", "phase": "failed",
               "fold": {"selected_ids": [14], "completed_ids": [], "id": 14}}
    view = monitor.project_snapshot({"queue": queue, "order": [[case, "architecture"], [following, "architecture"]],
                                     "runs": {case: {"progress": stopped}}})
    paused, queued = view["queue"]
    assert view["queue_stage"] == "paused"
    assert (paused["state"], paused["fold"], paused["epoch"], paused["completed_folds"]) == ("paused", 14, 1, 0)
    assert queued["state"] == "queued"


def test_dated_portfolio_preserves_contract_phases_and_excludes_benchmark_deposits(tmp_path):
    import polars as pl

    from stockagent.data.tw_stock_futures_catalog import SOURCE_URL, rows_digest
    from stockagent.data.tw_futures_margin import MARGIN_AUDIT_COLUMNS
    from stockagent.training.futures_account_artifact_contract import FUTURES_ACCOUNT_PREFIX as prefix

    dates = np.array(["2026-01-02", "2026-01-05"], dtype="datetime64[D]")
    strategy = np.log([1.3, 1.0])
    archive = tmp_path / "test_backtest.npz"
    audit = np.zeros((2, len(MARGIN_AUDIT_COLUMNS)))
    audit[:, 0] = [100, 130]
    audit[:, 2] = [130, 130]
    arrays = {"dates": dates, "strategy_returns": strategy, "universe": ["slot01", "slot02"],
              "opening_quantities": [[2, -1], [0, 0]], "residual_quantities": [[0, -1], [0, 0]],
              "margin_audit": audit, "margin_audit_columns": MARGIN_AUDIT_COLUMNS,
              "default": [False, False], "equity_scale": [1.3, 1.3]}
    np.savez(archive, **{prefix + key: value for key, value in arrays.items()})
    labels = tmp_path / "daily.parquet"
    pl.DataFrame({"date": [dates[0].item(), dates[0].item()], "symbol": ["slot01", "slot02"],
                  "product": ["TGF", "CDF"], "contract": ["202610", "202602"],
                  "asset_class": ["commodity_future", "stock_future"],
                  "underlying_symbol": [None, "2330"]}).write_parquet(labels)
    tx = {key: np.asarray(value) for key, value in {
        "end_contract_months": ["TX:202601", "TX:202601"], "gross_pnl_twd": [10, 0],
        "transaction_and_settlement_cost_twd": [2, 0], "equity_twd": [158, 158],
        "external_deposit_twd": [50, 0], "peak_reserved_margin_twd": [100, 100],
        "market_session_mask": [True, False],
    }.items()}
    projected = day.project_futures_days(archive, dates, strategy, [0.2, 0], tx, labels)
    first = projected["2026-01-02"]
    assert first["strategy"]["pnl"] == 30
    assert first["strategy"]["positions"] == [["TGF 202610", 2, 0], ["CDF 202602", -1, -1, "2330"]]
    catalog = tmp_path / "data_tw_futures/taifex_contract_codes.csv"
    catalog.parent.mkdir()
    catalog.write_text("code,product_name\nTGF,臺幣黃金期貨\nCDF,台積電期貨\nTX,臺股期貨\n", encoding="utf-8")
    write_json(catalog.with_suffix(".manifest.json"), {
        "dataset": "taifex_contract_codes", "source_url": "https://www.taifex.com.tw/cht/4/contractName",
        "rows": 3, "sha256": hashlib.sha256(catalog.read_bytes()).hexdigest(),
    })
    rows = [{"product": "CD", "symbol": "2330", "name": "台積電", "has_futures": True}]
    write_json(catalog.with_name("taifex_stock_futures_catalog.json"), {
        "schema_version": 1, "source_url": SOURCE_URL, "complete": True,
        "rows_sha256": rows_digest(rows), "row_count": 1, "rows": rows, "retrieved_at_utc": STAMP,
    })
    named = day._named_positions(tmp_path, first["strategy"])
    assert named["positions"] == [
        ["TGF 202610", 2, 0, {"contract_name": "臺幣黃金期貨"}],
        ["CDF 202602", -1, -1, {"contract_name": "台積電期貨", "underlying_symbol": "2330", "underlying_name": "台積電"}],
    ]
    assert day._named_positions(tmp_path, first["benchmark"])["contract_name"] == "臺股期貨"
    assert first["benchmark"]["pnl"] == 8 and first["benchmark"]["deposit"] == 50
    assert projected["2026-01-05"]["account_only"]
    assert projected["2026-01-05"]["strategy"]["positions"] == []


def test_causal_frontier_tail_validates_parent_order_and_replay_state(tmp_path, monkeypatch):
    parent = tmp_path / monitor.WALK_FORWARD_APPEND_STUDY / "request.json"
    parent.parent.mkdir(parents=True)
    parent.write_text("{}")
    parent_sha = hashlib.sha256(parent.read_bytes()).hexdigest()
    root = tmp_path / monitor.CAUSAL_FRONTIER_STUDY
    root.mkdir(parents=True)
    keys = monitor.CAUSAL_FRONTIER_ORDER
    contract = "tw_futures_causal_frontier_v1"
    request = dict(contract=contract, predecessor_count=137, sessions=55,
                   last_excluded_taipei_date="2026-12-10", case_order=keys,
                   acceptance={"scope": "research_only"},
                   parent={"path": str(parent), "sha256": parent_sha})
    raw = root / "request.json"
    raw.write_text(json.dumps(request))
    digest = hashlib.sha256(raw.read_bytes()).hexdigest()
    monkeypatch.setattr(monitor, "CAUSAL_FRONTIER_REQUEST", digest)
    jobs = {key: dict(state="queued", artifacts=str(root / key), study="causal_frontier",
                      target_days=55, observed_days=0, scored_days=0) for key in keys}
    status = dict(contract=contract, predecessor_count=137, current=None, updated_at=STAMP,
                  case_order=keys, request_sha256=digest, predecessor_request_sha256=parent_sha,
                  jobs=jobs, state="waiting_for_predecessors")
    progress = root / "queue-progress.json"
    progress.write_text(json.dumps(status))
    prefix = [["dummy", "upstream"]] * 137
    queue = {"state": "trainer_running", "effective_planned_cases": 137, "jobs": {}}
    projected, order = monitor._append_causal_frontier(tmp_path, queue, prefix)
    assert projected["effective_planned_cases"] == 145
    assert order[137:] == [[key, "causal_frontier"] for key in keys]
    assert all(x["research_stage"] == "predecessors" for x in projected["jobs"].values())
    assert queue["jobs"] == {} and len(prefix) == 137
    for job in jobs.values():
        job.update(state="complete", observed_days=55, scored_days=55,
                   research_stage="verified_fee_net_replay")
    status["state"] = "completed_without_stock_comparison"
    progress.write_text(json.dumps(status))
    projected, _ = monitor._append_causal_frontier(tmp_path, queue, prefix)
    assert all(x["stock_comparison"] == "missing" for x in projected["jobs"].values())
    jobs[keys[0]]["scored_days"] = 54
    progress.write_text(json.dumps(status))
    assert monitor._append_causal_frontier(tmp_path, queue, prefix) == (queue, prefix)
    jobs[keys[0]]["scored_days"] = 55
    progress.write_text(json.dumps(status))
    parent.write_text(json.dumps({"edited": True}))
    assert monitor._append_causal_frontier(tmp_path, queue, prefix) == (queue, prefix)
