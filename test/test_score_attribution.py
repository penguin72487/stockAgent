from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from queue import Queue

import numpy as np
import pytest
import torch

from stockagent.live import score_attribution as algorithm
from stockagent.live import score_attribution_capture as capture
from stockagent.live import score_attribution_store as store
from stockagent.live import score_attribution_worker as worker
from stockagent.live.public_dashboards import public_paper_signal_key
from stockagent.live.signal_engine import _checkpoint_cache_key


MODE = "tw_day_trade_fixture"
DATE = "2026-11-24"
FEATURES = ("next_session_open_gap_logret", "volume_ratio", "twpub_usdtwd_raw")
SYMBOLS = ("2330", "2317")


def scoring(window):
    row = window[-1]
    per_stock = .25 + row[:,0] * .5 + row[:,1] * .25 + row[:,0] * row[:,1] * .5
    # Same shared variable appears on every input symbol. It must not be
    # counted as an ordinary peer contribution or counted twice.
    return per_stock - per_stock.flip(0) / 4. - row[:,2].mean() * .25


def test_ig_is_signed_local_and_reconciles_full_window_and_peer_scopes():
    observed = torch.tensor([[[0.,0.,0.],[0.,0.,0.]],[[1.,1.,1.],[.5,.5,1.]]])
    baseline = torch.zeros_like(observed)
    values = scoring(observed).numpy()
    results = algorithm.integrated_gradients(scoring, observed, baseline, [0,1], [False,False,True],
        nodes=8, observed_scores=values, baseline_scores=scoring(baseline).numpy())
    one, two = results[0], results[1]
    assert one["status"] == two["status"] == "verified"
    assert one["scope_effects"] == pytest.approx({"stock":1.25, "peers":-.125, "shared":-.25})
    assert one["feature_effects"] == pytest.approx([.671875,.453125,-.25])
    assert one["signed_time_matrix"][0] == [0.,0.,0.]
    assert two["scope_effects"]["peers"] < one["scope_effects"]["peers"]
    np.testing.assert_allclose(np.asarray(one["signed_time_matrix"]).sum(axis=0), one["feature_effects"])


def test_legendre_256_preserves_existing_ig_endpoint_accuracy_gate():
    observed=torch.tensor([[[0.,0.,0.],[0.,0.,0.]],[[1.,1.,1.],[.5,.5,1.]]])
    baseline=torch.zeros_like(observed)
    first=algorithm.integrated_gradients(scoring,observed,baseline,[0],[False,False,True],
        nodes=8,observed_scores=scoring(observed).numpy(),baseline_scores=scoring(baseline).numpy())[0]
    finer=algorithm.integrated_gradients(scoring,observed,baseline,[0],[False,False,True],
        nodes=256,observed_scores=scoring(observed).numpy(),baseline_scores=scoring(baseline).numpy())[0]
    assert finer["status"]==first["status"]=="verified"
    assert finer["nodes"]==256 and finer["tolerance"]==first["tolerance"]
    assert finer["feature_effects"]==pytest.approx(first["feature_effects"],abs=1e-7)


def test_signed_completeness_cannot_certify_each_feature():
    from stockagent.live.score_ig_precision import compare_grids
    def near_endpoint(x):
        x = x[0, 0]
        return (x[0] + 1000 * ((x[0] - .99).relu() - (x[1] - .99).relu())).reshape(1)
    baseline = torch.zeros(1, 1, 2, dtype=torch.float64)
    observed = torch.ones_like(baseline)
    result = [algorithm.integrated_gradients(near_endpoint, observed, baseline, [0], [False] * 2,
        nodes=n, observed_scores=[1.], baseline_scores=[0.])[0] for n in (8, 16)]
    assert all(x["status"] == "verified" and abs(x["residual"]) < 1e-12 for x in result)
    assert result[0]["feature_effects"] == pytest.approx([1., 0.])
    assert result[1]["feature_effects"] != pytest.approx(result[0]["feature_effects"])
    evidence = compare_grids(*result)
    assert evidence["state"] == "grid_disagreement"
    assert evidence["cell_delta_l1"] > 1


def test_grid_receipt_checks_all_dates_and_independent_budget(tmp_path):
    from stockagent.live.score_ig_precision import candidate_record, compare_grids, public_evidence, read_candidate

    prior = {"nodes": 8, "status": "verified", "signed_time_matrix": [[1., 0.], [-1., 2.]],
             "scope_effects": {"stock": 2., "shared": 0., "peers": 0.}}
    good = prior | {"nodes": 16}
    bad = good | {"signed_time_matrix": [[-1., 0.], [1., 2.]]}
    assert compare_grids(prior, good)["state"] == "grid_agreement"
    mismatch = compare_grids(prior, bad)
    assert mismatch["state"] == "grid_disagreement" and mismatch["cell_delta_l1"] == 4.
    assert public_evidence(compare_grids(prior, good), good, matrix=good["signed_time_matrix"])["nodes"] == 16
    with pytest.raises(ValueError, match="grid convergence"):
        public_evidence(mismatch | {"budget": 100, "state": "grid_agreement"}, bad)
    with pytest.raises(ValueError, match="single grid"):
        public_evidence(compare_grids(None, good), good)
    with pytest.raises(ValueError, match="rendered matrix"):
        public_evidence(compare_grids(prior, good), good, matrix=[[1.,0.],[0.,0.]])
    path = tmp_path / "result.json"
    store.write_private_json(path, {"private_grid_candidate": candidate_record("same-input", prior)})
    loaded = read_candidate(path, "same-input", (2, 2))
    assert compare_grids(loaded, good)["state"] == "grid_agreement"
    assert read_candidate(path, "new-input", (2, 2)) is None
    assert read_candidate(path, "same-input", (1, 2)) is None


def test_missing_gradient_is_not_a_zero_contribution_when_endpoints_have_equal_scores():
    before = torch.tensor([[[1.,0.]]]); after = torch.tensor([[[0.,1.]]])
    detached = lambda x: x.sum(axis=(0,2)).detach()
    args = dict(target=[0],shared_features=[False,False],nodes=8,
        observed_scores=np.array([1.]),baseline_scores=np.array([1.]))
    assert algorithm.integrated_gradients(detached,after,before,**args)[0]["status"] == "unsupported_gradient"
    assert algorithm.integrated_gradients(detached,before,before,**args)[0]["feature_effects"] == [0.,0.]


def test_exact_group_interaction_shared_replacement_runs_and_reconciliation():
    observed = torch.ones((1,2,2))
    baseline = torch.zeros_like(observed)
    def f(x):
        return x[0,:,0] + 2*x[0,:,1] + 3*x[0,:,0]*x[0,:,1]
    expected = f(observed).numpy()
    gets = []
    def counted(x):
        gets.append(1)
        return f(x)
    out = algorithm.group_attribution(counted, observed, baseline, [[0],[1]], expected=expected,
                                     eligible=np.array([True,True]))
    assert out["exact"] and out["paths"] == 2 and out["coalitions"] == 4
    assert len(gets) == 3  # Original endpoint already proved.
    np.testing.assert_allclose(out["shap"][:,0], [2.5,3.5])
    np.testing.assert_allclose(expected[0] - out["replacement_scores"][:,0], [4.,5.])
    np.testing.assert_allclose(out["shap_residual"], 0.)
    with pytest.raises(ValueError, match="partition"):
        algorithm.group_attribution(f, observed, baseline, [[0],[0]], expected=expected, eligible=np.ones(2,bool))


def test_sampled_group_paths_deterministic_and_additive():
    current = torch.arange(5,dtype=torch.float32).reshape(1,1,5)
    original = torch.zeros_like(current)
    f = lambda x: x.sum(dim=(0,2)).square()
    args = (f, current, original, [[i] for i in range(5)])
    kwargs = {"expected":f(current).numpy(), "eligible":np.ones(1,bool), "samples":8, "seed":99}
    a = algorithm.group_attribution(*args, **kwargs)
    b = algorithm.group_attribution(*args, **kwargs)
    np.testing.assert_array_equal(a["shap"],b["shap"])
    assert not a["exact"] and a["paths"] == 8
    assert a["shap"].sum() == pytest.approx(100.)


def test_head_and_full_unrounded_score_gate():
    x = torch.ones(1,2,1)
    scores = torch.tensor([[1.000001, 2.]])
    out = {"weights":scores, "centered_score_logits":scores, "score_logits":scores + 1}
    head = algorithm.select_score_vector(out)
    assert head[0] == "centered_score_logits"
    with pytest.raises(ValueError):
        algorithm.select_score_vector(out, declared="score_logits")
    exact = algorithm.reproduce_scores(lambda _: scores[0], x, torch.ones(2,dtype=torch.bool), [1.,2.])
    assert exact[1] > 0 and not exact[2]


@dataclass
class FixtureConfig:
    marker: str = "replay fixture"


def build_capture(tmp_path, day, sid, values, *, scores=None, mask=None):
    repo = tmp_path / "repo"
    root = store.attribution_root(repo)
    checkpoint = tmp_path / "checkpoint.pt"
    if not checkpoint.exists():
        checkpoint.write_bytes(b"opaque fixture checkpoint bytes")
    key = public_paper_signal_key({"market":MODE,"session_date":day,"signal_id":sid})
    target = tmp_path / "published" / day / sid
    target.mkdir(parents=True)
    values = np.array(values, dtype=np.float32)
    values.setflags(write=False)
    expected = scoring(torch.tensor(values)).numpy() if scores is None else scores
    exec_rows = [{"symbol": s,"target_weight": .05,"score":float(score)}
                 for s,score in zip(SYMBOLS, expected, strict=True)]
    store.write_private_json(target / "execution_weights.json", {"schema_version":1,
        "market":MODE, "signal_id":sid, "rows":exec_rows})
    directory = store.revision_directory(root,MODE,day,key)
    previous = (datetime.fromisoformat(day)-timedelta(days=2)).date().isoformat()
    yesterday = (datetime.fromisoformat(day)-timedelta(days=1)).date().isoformat()
    record = capture._Capture(root, directory, target, {
        "contract":store.CAPTURE_CONTRACT,"market":MODE,"day":day,"key":key,"signal_id":sid,
        "score_field":"centered_score_logits","published_at": day+"T09:00:01+08:00","config_path":"/private/not-public.yaml",
        "runtime":{"device":"cpu"},"published_opening_artifact":str(target / "summary.json")},
        values, np.ones(2,bool) if mask is None else np.asarray(mask,bool), SYMBOLS,
        FEATURES, (previous,yesterday), [{"path":"/code/native.py","sha256":"a"*64}],
        FixtureConfig(), checkpoint, _checkpoint_cache_key(checkpoint))
    capture.persist_capture(record, admit=lambda *a: {"state":"admitted"})
    return root, directory, worker._prove_object(directory), expected


def test_capture_to_resumable_score_and_web_projection(tmp_path, monkeypatch):
    older, reference_dir, earlier, _ = build_capture(tmp_path, "2026-11-23", "ref", np.zeros((2,2,3)))
    root, directory, job, scores = build_capture(tmp_path, DATE, "revision-1", [
        [[0.,0.,0.],[0.,0.,0.]],[[1.,1.,1.],[.5,.5,1.]]])
    assert root == older
    assert worker._prior_input(worker._ordered_candidates(root),job)["receipt_id"] == earlier["receipt_id"]
    get = lambda symbol, score, allowed=True, detail=True: store.read_score_attribution(root, market=MODE,
        day=DATE,key=job["key"], symbol=symbol, score=float(score), allowed=allowed,detail=detail)
    assert get("2330",scores[0]) == {"status":"pending"}
    assert get("2330",scores[0],False) == {"status":"restricted"}
    args = (root,directory,job,earlier)
    kwargs = dict(batch=1,forward_factory=lambda *_: scoring,device="cpu")
    assert worker.compute_packet(*args, **kwargs) == 1
    result = get("2330",scores[0])
    assert result["status"] == "ready" and result["reproduction_error"] == 0.
    assert result["methods"]["integrated_gradients"]["scope_effects"]["peers"] < 0
    assert result["window_dates"] == job["window_dates"]
    assert "methods" not in get("2330",scores[0],detail=False)
    assert "checkpoint" not in str(result) and "/private/" not in str(result)
    assert get("2330",scores[0]+1e-7) == {"status":"source_changed"}
    grouped = get("2317",scores[1])
    assert grouped["status"] == "group_ready" and grouped["score"] == scores[1]
    assert grouped["methods"]["integrated_gradients"]["status"] == "pending"
    assert get("2317",scores[1],detail=False)["status"] == "group_ready"
    def no_recompute(*args, **kwargs):
        raise AssertionError("reuse the same complete coalition projection for packet two")
    monkeypatch.setattr(worker, "group_attribution", no_recompute)
    assert worker.compute_packet(*args, **kwargs) == 1
    assert get("2317",scores[1])["status"] == "ready"
    assert worker.compute_packet(*args, **kwargs) == 0


def test_one_finished_grid_is_durable_before_time_budget_advances(tmp_path, monkeypatch):
    from time import perf_counter

    _, _, earlier, _ = build_capture(tmp_path, "2026-11-23", "ref", np.zeros((2,2,3)))
    root, directory, job, scores = build_capture(tmp_path, DATE, "revision", np.ones((2,2,3)))
    got = []
    original = worker.integrated_gradients
    def count(*a, **kw):
        got.append(kw["nodes"])
        return original(*a, **kw)
    monkeypatch.setattr(worker, "integrated_gradients", count)
    monkeypatch.setattr(worker, "outside_priority_window", lambda _: True)
    def run():
        return worker.compute_packet(root, directory, job, earlier, batch=1,
            forward_factory=lambda *_: scoring, device="cpu", deadline=perf_counter()+30.)
    def study():
        return store.read_score_attribution(root, market=MODE, day=DATE, key=job["key"], symbol="2330",
            score=float(scores[0]), allowed=True, detail=True)
    def record():
        return store.read_object(directory / store.report_name("2330"), store.RESULT_LIMIT)
    assert run() == 1 and got == [8]
    assert study()["status"] == "partial"
    assert record()["rank_precision"]["state"] == "awaiting_second_grid"
    assert record()["private_grid_candidate"]["nodes"] == 8
    assert "private_grid_candidate" not in study()
    assert run() == 1 and got == [8, 16]
    assert record()["rank_precision"]["state"] == "grid_agreement"
    assert study()["status"] == "ready"
    assert "private_grid_candidate" not in record()


def test_original_score_mismatch_does_not_open_baseline_or_compute(tmp_path, monkeypatch):
    root, directory, job, _ = build_capture(tmp_path, DATE, "mismatch", np.zeros((2,2,3)), scores=[1.,2.])
    def never(*a, **kw):
        raise AssertionError("would fabricate attribution after unverified score reproduction")
    monkeypatch.setattr(worker,"group_attribution",never)
    assert worker.compute_packet(root,directory,job,None,batch=1,
        forward_factory=lambda *_: scoring,device="cpu") == 0
    assert store.read_object(directory/"progress.json",8192)["status"] == "score_mismatch"
    assert not (directory/store.report_name("2330")).exists()


def test_original_score_can_reproduce_without_a_historical_baseline(tmp_path):
    root, directory, job, scores = build_capture(tmp_path, DATE, "no-baseline", np.zeros((2,2,3)))
    assert worker.compute_packet(root,directory,job,None,batch=1,
        forward_factory=lambda *_: scoring,device="cpu") == 0
    result = store.read_score_attribution(root, market=MODE, day=DATE, key=job["key"],
        symbol="2330", score=float(scores[0]), allowed=True, detail=True)
    assert result == {"status":"waiting_baseline", "original_score_verified": True}


def test_progress_is_not_an_independent_receipt_or_stock_projection(tmp_path):
    root, directory, job, scores = build_capture(tmp_path, DATE, "unverified-progress", np.zeros((2,2,3)))
    result = lambda detail=True, allowed=True: store.read_score_attribution(root, market=MODE, day=DATE,
        key=job["key"], symbol="2330", score=float(scores[0]), allowed=allowed, detail=detail)
    for state, expected in (
        ({"status":"waiting_baseline", "input_receipt":"unrelated", "original_score_verified":True}, "source_changed"),
        ({"status":"waiting_baseline", "input_receipt":job["receipt_id"], "original_score_verified":True}, "pending"),
        ({"status":"group_ready", "input_receipt":job["receipt_id"]}, "pending"),
    ):
        store.write_private_json(directory/"progress.json",
            {**{k:job[k] for k in ("market","day","key")}, **state})
        assert result() == result(False) == {"status":expected}
    assert result(allowed=False) == {"status":"restricted"}


def test_reader_rejects_self_declared_tolerance_and_nonexact_original(tmp_path):
    build_capture(tmp_path, "2026-11-23", "ref", np.zeros((2,2,3)))
    root, directory, job, scores = build_capture(tmp_path, DATE, "report", np.ones((2,2,3)))
    ref = worker._prior_input(worker._ordered_candidates(root), job)
    worker.compute_packet(root, directory, job, ref, batch=1, forward_factory=lambda *_: scoring, device="cpu")
    path = directory / store.report_name("2330")
    body = store.read_object(path, store.RESULT_LIMIT)
    assert store._public_body(body, detail=True)["status"] == "ready"
    bad = body["methods"]["integrated_gradients"]
    bad["tolerance"] *= 100
    with pytest.raises(ValueError, match="canonical tolerance"):
        store._public_body(body, detail=True)
    body["reproduction_error"] = 0.001
    with pytest.raises(ValueError, match="invalid attribution score"):
        store._public_body(body, detail=True)


def test_opening_score_run_is_off_hours_and_does_not_require_a_baseline(tmp_path,monkeypatch):
    from time import perf_counter
    from stockagent.live.score_verification import read_score_proof

    root,directory,job,_=build_capture(tmp_path,DATE,"opening-oracle",np.zeros((2,2,3)))
    called=[]
    def fake(captured, _):
        def forward(window):
            called.append(captured["key"])
            return scoring(window)
        forward.evaluated_code_sha256=captured["code_sha256"]
        return forward
    monkeypatch.setattr(worker,"_load_forward",fake)
    headers=[(directory,"opening",0)]
    def check(time):
        return worker.verify_recent_opening_scores(root,headers,deadline=perf_counter()+30.,
            clock=lambda:datetime.fromisoformat(DATE+"T"+time+"+08:00"))
    assert check("11:15:00")=={} and called==[]
    assert check("14:45:00")=={"verified":1}
    assert read_score_proof(root,job)["maximum_score_error"]==0.
    assert check("14:50:00")=={} and called==[job["key"]]
    assert not (directory/"group_index.json").exists()


def test_verifies_all_eligible_scores_even_when_no_nonzero_target(tmp_path,monkeypatch):
    from stockagent.live.score_verification import read_score_proof

    root,directory,job,scores=build_capture(tmp_path,DATE,"no-position",np.zeros((2,2,3)))
    actual=worker._manifest_targets(job)
    monkeypatch.setattr(worker,"_manifest_targets",lambda _: (actual[0],actual[1],[]))
    def should_not_run(*_):
        raise AssertionError("verified unchanged revision must not rerun")
    assert worker.compute_packet(root,directory,job,None,batch=1,forward_factory=lambda *_:scoring)==0
    proof=read_score_proof(root,job)
    assert proof["status"]=="verified" and proof["eligible_count"]==len(scores) and proof["maximum_score_error"]==0.
    assert not read_score_proof(root,job|{"receipt_id":"unrelated"})
    assert worker.compute_packet(root,directory,job,None,batch=1,forward_factory=should_not_run)==0


def test_opening_score_resume_drains_older_dates_and_rechecks_changed_proof(tmp_path, monkeypatch):
    from time import perf_counter
    from stockagent.live.score_verification import read_score_proof

    root, old, old_job, _ = build_capture(tmp_path, "2026-11-23", "older", np.zeros((2, 2, 3)))
    _, new, new_job, _ = build_capture(tmp_path, DATE, "latest", np.ones((2, 2, 3)))
    forward_calls = []
    def forward(job, _mask):
        def evaluate(value):
            forward_calls.append(job["day"])
            return scoring(value)
        evaluate.evaluated_code_sha256 = job["code_sha256"]
        return evaluate
    monkeypatch.setattr(worker, "_load_forward", forward)
    def run():
        return worker.verify_recent_opening_scores(root, [(old,"opening",0),(new,"opening",1)],
            deadline=perf_counter()+10., clock=lambda: datetime.fromisoformat(DATE+"T17:00:00+08:00"))
    assert run() == {"verified": 1} and run() == {"verified": 1}
    assert forward_calls == [DATE, "2026-11-23"] and not run() and not run()
    assert read_score_proof(root, old_job)["eligible_count"] == 2
    path = root/"score_verification"/DATE/MODE/(new.name+".json")
    store.write_private_json(path, store.read_object(path,8192) | {"eligible_count": 1})
    assert read_score_proof(root, new_job) is None and run() == {"verified": 1}
    assert forward_calls == [DATE, "2026-11-23", DATE] and read_score_proof(root,new_job)["eligible_count"] == 2
    def no_hint(path, _body):
        raise OSError("unwritable disposable scheduling hint")
    monkeypatch.setattr(worker, "write_private_json", no_hint)
    assert not run()
    store.write_private_json(path, store.read_object(path,8192) | {"eligible_count": 0})
    assert run() == {"resume_cursor_unavailable": 1, "verified": 1}


def test_broken_bound_baseline_cannot_block_independent_original_oracle(tmp_path,monkeypatch):
    from stockagent.live.score_verification import read_score_proof

    root,directory,job,_=build_capture(tmp_path,DATE,"broken-reference",np.zeros((2,2,3)))
    store.write_private_json(directory/"reference.json",{"input_receipt":"different_original"})
    monkeypatch.setattr(worker,"_load_forward",lambda *_:scoring)
    monkeypatch.setattr(worker,"outside_priority_window",lambda _:True)
    now=datetime.fromisoformat(DATE+"T15:00:00+08:00")
    outcome=worker.run_one_packet(root,batch=1,now=now)
    assert outcome["status"]=="source_deferred" and outcome["blocked_on"]=="reference"
    assert read_score_proof(root,job)["status"]=="verified"
    progress=store.read_object(directory/"progress.json",8192)
    assert progress["status"]=="original_changed" and progress["blocked_on"]=="reference"
    assert not (directory/"group_index.json").exists()
    assert not (directory/store.report_name("2330")).exists()


def test_changed_source_retries_without_rewriting_original_or_skipping_a_corrected_reference(tmp_path, monkeypatch):
    from stockagent.live.score_verification import read_score_proof

    root, old, earlier, _ = build_capture(tmp_path, "2026-11-23", "earlier", np.zeros((2,2,3)))
    _, directory, job, _ = build_capture(tmp_path, DATE, "latest", np.ones((2,2,3)))
    progress_path, reference_path = directory/"progress.json",directory/"reference.json"
    monkeypatch.setattr(worker, "outside_priority_window", lambda _: True)
    monkeypatch.setattr(worker,"_load_forward",lambda *_:scoring)
    inventory = worker._work_inventory(root,list(store.captured_revisions(root)))
    work = (inventory[0],[directory],*inventory[2:])
    first = datetime.fromisoformat(DATE+"T15:00:00+08:00")
    run = lambda sec: worker.run_one_packet(root, batch=1, work=work, now=first+timedelta(seconds=sec))
    store.write_private_json(reference_path,{"input_receipt":"not-the-original"})
    assert run(0)["retry_after_s"] == 300
    proof = read_score_proof(root,job)
    prev = progress_path.read_bytes()
    assert proof["status"] == "verified" and run(1)["status"] == "idle"
    assert progress_path.read_bytes() == prev and not (directory/"group_index.json").exists()
    assert run(300)["retry_after_s"] == 600
    assert run(301)["status"] == "idle"
    store.write_private_json(reference_path,{"input_receipt":job["receipt_id"],"day":earlier["day"],"key":old.name,
                                            "receipt_id":earlier["receipt_id"]})
    assert run(302)["status"] == "proof_updated"  # changed member, no wait for the old clock
    assert read_score_proof(root,job) == proof and (directory/"group_index.json").is_file()
    assert store.read_object(reference_path,8192)["receipt_id"] == earlier["receipt_id"]
    # Old permanent failure markers carry no valid retry evidence. A different
    # revision's "ready" progress must not suppress newly admitted work either.
    worker._public_progress(directory,job,"original_changed")
    assert run(303)["status"]=="computed"
    store.write_private_json(progress_path, store.read_object(progress_path,8192) | {"status":"ready",
        "gradient_abi":worker._GRADIENT_ABI,"input_receipt":"not-this-version"})
    assert run(304)["status"]=="computed"


def test_historical_baseline_is_frozen_across_packets(tmp_path):
    root, _, first, _ = build_capture(tmp_path,"2026-11-20","first",np.zeros((2,2,3)))
    _, directory, job, _ = build_capture(tmp_path,DATE,"fixed",np.ones((2,2,3)))
    opts = dict(batch=1,forward_factory=lambda *_:scoring,device="cpu")
    assert worker.compute_packet(root,directory,job,first,**opts) == 1
    _, _, late, _ = build_capture(tmp_path,"2026-11-23","late",np.full((2,2,3),.5))
    assert worker._prior_input(worker._ordered_candidates(root),job)["receipt_id"] == late["receipt_id"]
    assert worker.compute_packet(root,directory,job,late,**opts) == 1
    assert store.read_object(directory/store.report_name("2317"),store.RESULT_LIMIT)["reference_day"] == first["day"]


def test_repinned_previous_close_uses_price_session_not_storage_day(tmp_path):
    from stockagent.live.completed_inference_cache import identity_digest
    from stockagent.live.score_reference_inputs import ANCHOR

    _,_,base,_=build_capture(tmp_path,DATE,"closing",np.ones((2,2,3)))
    current={**base,"phase":"close","session_date":DATE,"window_dates":["2026-11-23",DATE],
             "published_at":DATE+"T19:20:00+08:00"}
    earlier={**current,"key":"a"*32,"session_date":"2026-11-23","window_dates":["2026-11-20","2026-11-23"],
             "published_at":DATE+"T07:30:00+08:00"}
    def sealed(obj):
        return obj | {"_anchor":{"scores_sha256":"1"*64,"seal":identity_digest({
            "contract":ANCHOR,"input":obj,"scores_sha256":"1"*64})}}
    accepted=sealed(earlier)
    assert worker._prior_input([],current,[accepted]) == accepted
    for rejected in (earlier, accepted | {"_anchor":{}}, accepted|{"score_field":"changed"},
                     sealed(earlier|{"session_date":DATE}), sealed(earlier|{"window_dates":current["window_dates"]}),
                     sealed(earlier|{"published_at":current["published_at"]}),
                     sealed(earlier|{"published_at":DATE+"T20:00:00+08:00"}),sealed(earlier|{"session_date":None}),
                     sealed(earlier|{"code_sha256":"f"*64})):
        with pytest.raises(worker.StudyDeferred,match="waiting_baseline"):
            worker._prior_input([],current,[rejected])
    assert not worker._comparable_reference(dict(earlier,phase="preopen"),dict(current,phase="preopen"))


@pytest.mark.parametrize("active_key", ["_ROLLING", "_READER_FIRST"])
def test_reviewed_transport_change_requires_separate_complete_earlier_oracle(tmp_path,active_key):
    from stockagent.live.completed_inference_cache import identity_digest
    from stockagent.live import score_reference_inputs as refs
    prev,active=refs._FIRST,getattr(refs,active_key)
    assert not refs.equivalent_score_implementation(active,prev)
    def set_code(directory,job,code):
        obj=dict(job,code_sha256=code)
        obj["receipt_id"]=identity_digest({k:v for k,v in obj.items() if k!="receipt_id"})
        store.write_private_json(directory/"input.json",obj)
        header=store.read_object(directory/"capture.json",8192)
        store.write_private_json(directory/"capture.json",header|{"receipt_id":obj["receipt_id"]})
        return worker._prove_object(directory)
    root,dp,p,_=build_capture(tmp_path,"2026-11-23","previous",np.zeros((2,2,3)),scores=[7.,8.])
    _,dn,n,_=build_capture(tmp_path,DATE,"current",np.ones((2,2,3)))
    p=set_code(dp,p,prev);n=set_code(dn,n,active)
    assert worker._comparable_reference(p,n)
    assert not worker._comparable_reference(dict(p,code_sha256="0"*64),n)
    assert not worker._comparable_reference(dict(p,features=list(reversed(p["features"]))),n)
    assert not worker._comparable_reference(dict(p,phase="close"),n)
    with pytest.raises(worker.StudyDeferred,match="original_changed"):
        worker.compute_packet(root,dn,n,p,batch=1,forward_factory=lambda *_:scoring,device="cpu")
    assert not (dn/"reference.json").exists() and not (dn/"group_index.json").exists()


def test_weekend_republication_not_an_earlier_close():
    from stockagent.live.score_reference_inputs import earlier_session
    friday=dict(day="2026-11-27",phase="close",session_date="2026-11-27",window_dates=["2026-11-27"])
    saturday=dict(friday,day="2026-11-28")
    assert not earlier_session(friday,saturday)
    assert earlier_session(friday,dict(friday,day="2026-11-30",session_date="2026-11-30",window_dates=["2026-11-30"]))


def test_publisher_queue_does_not_write_or_hash(tmp_path, monkeypatch):
    queue = Queue(maxsize=1)
    monkeypatch.setenv("STOCKAGENT_TW_SCORE_CAPTURE","1")
    monkeypatch.setattr(capture,"_QUEUE",queue)
    monkeypatch.setattr(capture,"_start_writer",lambda: None)
    x = np.zeros((1,2,3),dtype=np.float32);x.setflags(write=False)
    mask = np.ones(2,bool)
    kwargs = dict(repo=tmp_path,artifact_dir=tmp_path/"immutable",summary={"market":MODE,
            "signal_id":"new","asof_date":DATE,"artifact_published_at":DATE+"T09:00:02+08:00"},
        score_field="centered_score_logits",window=x,mask=mask,symbols=SYMBOLS,features=FEATURES,
        dates=(DATE,),code=[],config_path=Path("config.yaml"),config=None,
        checkpoint=tmp_path/"not_opened",checkpoint_key="record",runtime={})
    assert capture.schedule_score_capture(**kwargs)
    assert not capture.schedule_score_capture(**kwargs)  # Queue pressure doesn't block execution.
    mask[0] = False
    item = queue.get_nowait()
    capture._release_window(item.window)
    assert item.window is x and item.mask[0]
    assert not store.attribution_root(tmp_path).exists()
    assert capture._capture_window_closed(datetime.fromisoformat(DATE+"T09:00:01+08:00"))
    assert not worker.outside_priority_window(datetime.fromisoformat(DATE+"T13:30:00+08:00"))
    assert worker.outside_priority_window(datetime.fromisoformat(DATE+"T14:30:00+08:00"))


@pytest.mark.parametrize("phase,clock", [("preopen", "08:31:00"), ("futures_preopen", "08:45:10"), ("close", "16:00:00")])
def test_reference_capture_only_after_canonical_commit(tmp_path, monkeypatch, phase, clock):
    from stockagent.live.signal_engine import LiveSignalResult
    from stockagent.live.tw_day_trade_daily_references import ReferenceGeneration, REFERENCE_HEADS, publish_reference
    from stockagent.live.tw_day_trade_futures_preview import CONTRACT as FUTURES

    queue = Queue(maxsize=1)
    monkeypatch.setenv("STOCKAGENT_TW_SCORE_CAPTURE","1")
    monkeypatch.setattr(capture,"_QUEUE",queue)
    monkeypatch.setattr(capture,"_start_writer",lambda: None)
    day, sid = DATE, "reference-"+phase
    now = datetime.fromisoformat(day+"T"+clock+"+08:00")
    release = now + timedelta(seconds=1)
    price_day=day if phase=="close" else "2026-11-23"
    generation=ReferenceGeneration(phase,day,price_day,"c"*64,now.isoformat(),"d"*64 if phase=="futures_preopen" else None)
    market_root=tmp_path/"signals"
    artifact=market_root/day/sid
    artifact.mkdir(parents=True)
    checkpoint=tmp_path/"checkpoint.pt"
    checkpoint.write_bytes(b"checkpoint")
    summary = {"market":MODE,"signal_id":sid,"asof_date":now.isoformat(), "signal_started_at":now.isoformat(),
        "signal_ready_at":now.isoformat(),"artifact_published_at":now.isoformat(),"execution_mode":"tw_day_trade",
        "execution_preview_only":True,"day_trade_model_observation":"session_open","price_source":"panel_close",
        "price_data_date":price_day,"signal_price_contract":{"opening_execution_eligible":False}}
    if phase=="futures_preopen":
        summary["futures_preview"]={"contract":FUTURES,"input_generation":"d"*64,"used_count":1,
                                    "observed_count":1,"subscription_count":1}
    x=np.zeros((1,2,3),dtype=np.float32)
    x.setflags(write=False)
    weights = [{"symbol":SYMBOLS[0],"target_weight":.2, "score":.1875},
               {"symbol":SYMBOLS[1],"target_weight":0., "score":.1875}]
    store.write_private_json(artifact/"summary.json",summary)
    store.write_private_json(artifact/"execution_weights.json",
                             {"schema_version":1,"market":MODE,"signal_id":sid,"rows":weights})
    kwargs=dict(repo=tmp_path,artifact_dir=artifact,summary=summary,score_field="centered_score_logits",
        window=x,mask=np.ones(2,bool),symbols=SYMBOLS,features=FEATURES,dates=(price_day,),
        code=[],config_path=checkpoint,config=FixtureConfig(),checkpoint=checkpoint,
        checkpoint_key=_checkpoint_cache_key(checkpoint),runtime={},phase=phase)
    assert not capture.schedule_score_capture(**kwargs)
    committed=[]
    def capture_evidence(pointer):
        assert store.read_object(market_root/REFERENCE_HEADS[phase],65536)==pointer
        committed.append(capture.schedule_score_capture(**kwargs,reference_commit=pointer))
    result = LiveSignalResult(summary,weights,[],[],"",str(artifact),_reference_score_handoff=capture_evidence)
    assert publish_reference(market_root,market=MODE,generation=generation,summary_path=artifact/"summary.json",
                             observed_at=release,after_commit=result.capture_committed_reference)
    assert not publish_reference(market_root,market=MODE,generation=generation,summary_path=artifact/"summary.json",
                                 observed_at=release,after_commit=result.capture_committed_reference)
    assert committed==[True] and not (market_root/"latest_signal.json").exists()
    assert not store.attribution_root(tmp_path).exists()  # No publication-path I/O.
    item=queue.get_nowait()
    try:
        assert not capture.drain_score_captures(0.)  # dequeued is not yet durable
        capture.persist_capture(item,admit=lambda *_: {"state":"admitted"})
    finally:
        capture._release_window(item.window)
        queue.task_done()
    assert capture.drain_score_captures(0.)
    header=store.read_object(item.directory/"capture.json",8192)
    assert header["session_date"]==day and header["phase"]==phase
    job=worker._prove_object(item.directory)
    assert job["published_at"]==release.isoformat()
    assert list(store.captured_revisions(item.root))[0][:2] == (item.directory, phase)
    if phase in {"preopen", "futures_preopen"}:
        from time import perf_counter
        from stockagent.live import tw_signal_versions as versions
        from stockagent.live.score_verification import read_score_proof

        pointer = store.read_object(market_root / REFERENCE_HEADS[phase], 65536)
        assert versions.commit_publication(item.root,
            versions.publication_receipt(summary, artifact / "summary.json", phase, pointer))
        history = [(item.directory, phase, 0)]
        calls = []

        def forward(_job, _mask):
            def evaluate(window):
                calls.append(phase)
                return scoring(window)
            evaluate.evaluated_code_sha256 = job["code_sha256"]
            return evaluate

        def verify(hour):
            return worker.verify_reference_scores(item.root, history, phases=("preopen", "futures_preopen"),
                deadline=perf_counter()+10., clock=lambda: release.replace(hour=hour))

        monkeypatch.setattr(worker, "_load_forward", forward)
        assert verify(11) == {} and calls == []
        get_version = versions.read_version
        with monkeypatch.context() as change:
            change.setattr(versions, "read_version", lambda *a, **kw: get_version(*a, **kw)
                           | {"published_at": (release + timedelta(seconds=1)).isoformat()})
            assert verify(17) == {phase: {"reference_publication_mismatch": 1}}
            assert read_score_proof(item.root, job) is None
        assert verify(17) == {phase: {"verified": 1}}
        progress = store.read_object(item.directory/"progress.json", 8192)
        assert (progress["status"], progress["reason"]) == ("waiting_baseline","no_earlier_captured_same_phase")
        assert verify(18) == {} and calls == [phase]
        assert read_score_proof(item.root, job)["eligible_count"] == len(SYMBOLS)
        assert not (item.directory / "group_index.json").exists()


def test_multipacket_budget_uses_one_agenda_and_alternates_phases(tmp_path, monkeypatch):
    paths = [tmp_path/"revisions"/DATE/m/key for m,key in (("m1","a"),("m1","b"),("m1","c"),("m2","a"))]
    headers = [(p, phase, i) for i,(p,phase) in enumerate(zip(paths,("opening","opening","close","preopen")))]
    seen = []
    outcomes=iter([{"status":"computed","phase":"close","symbols":4},
                   {"status":"proof_updated","phase":"preopen"},{"status":"idle"}])
    def consume(*args,work,**kwargs):
        seen.append(work)
        return next(outcomes)
    monkeypatch.setattr(worker,"run_one_packet",consume)
    result=worker.run_available_packets(tmp_path,batch=4,headers=headers,seconds=2.)
    assert result["packets_by_phase"]=={"close":1,"preopen":1}
    assert result["packets"]==2 and result["symbols"]==4 and result["status"]=="idle"
    assert len(seen)==3 and seen[0][1] is seen[1][1] is seen[2][1]
    assert seen[0][1]==[paths[1],paths[2],paths[3],paths[0]]


def test_current_close_priority_keeps_a_separate_cursor_and_historical_fallback(tmp_path,monkeypatch):
    from stockagent.live import tw_signal_versions

    latest=tmp_path/"close"/DATE/"latest-mode"/"new"
    old=tmp_path/"revisions"/DATE/"old-mode"/"old"
    monkeypatch.setattr(tw_signal_versions,"is_current_close",lambda r,m,d,k:k=="new")
    tried=[]
    def run(*_,work,current_close_only=False,**kw):
        tried.append((tuple(work[1]),current_close_only))
        return {"status":"idle"}
    monkeypatch.setattr(worker,"run_one_packet",run)
    report=worker.run_available_packets(tmp_path,batch=1,headers=[(latest,"close",11),(old,"opening",10)],
                                        seconds=2.,prefer_close=True)
    assert tried==[((latest,),True),((latest,old),False)] and report["status"]=="idle"


def test_retained_cpu_bytes_charge_unique_backings(tmp_path, monkeypatch):
    x = np.zeros((4,2,3), dtype=np.float32)
    x.setflags(write=False)
    other = x.copy()
    other.setflags(write=False)
    monkeypatch.setattr(capture,"_PINNED",{})
    monkeypatch.setattr(capture,"_PINNED_BYTES",0)
    monkeypatch.setattr(capture,"_MAX_PINNED_BYTES",x.nbytes)
    assert capture._reserve_window(x)
    assert capture._reserve_window(x[1:])
    assert not capture._reserve_window(other)
    capture._release_window(x)
    assert not capture._reserve_window(other)
    capture._release_window(x[1:])
    assert capture._reserve_window(other)
    capture._release_window(other)


@pytest.mark.parametrize("device_name", ["cpu", "cuda"])
def test_factorized_capture_reuses_native_member_proofs_and_score_math(tmp_path, device_name):
    from stockagent.data.factorized_panel import attach_factorized_features, FactorizedDateView, FactorizedLiveWindow
    from stockagent.training.runtime import call_model
    from test_factorized_panel import example
    from test_factorized_live_inference import make_model

    if device_name == "cuda" and not torch.cuda.is_available():
        pytest.skip("native CUDA is unavailable")
    device = torch.device(device_name)
    panel, manifest, _ = example(tmp_path)
    panel = attach_factorized_features(panel, manifest, host_cache_bytes=4096)
    panel.features.base.setflags(write=False)
    panel.features._live_prepared_packet_owner = True
    view = FactorizedDateView(panel.features, [1, 3, 4, 5, 6])
    native = FactorizedLiveWindow(view, 1, 5).with_last_feature(1, [1., -0., .5])
    mask = np.array([True, False, True])
    record = capture._Capture(tmp_path/"vault", tmp_path/"revision", tmp_path/"original",
        {}, capture._snapshot_window(native), mask, tuple(panel.symbols), tuple(panel.feature_names),
        tuple(str(panel.dates[i]) for i in [3,4,5,6]), [], None, tmp_path/"checkpoint", "")
    proof, common = capture._window_receipt(record, admit=lambda *a: {"state":"admitted"})
    assert proof["kind"] == "factorized_members" and common == panel.feature_names[-4:]
    # Only the small BASE tensor is duplicated; the large feature blocks stay
    # under the original verified downloader/panel owner.
    assert len(list((record.root/"input_bases").glob("*.npy"))) == 1
    job = {"window":proof, "symbols":record.symbols, "features":record.features, "window_dates":record.dates}
    value = worker.load_window(record.root,job,torch.device("cpu"))
    same = worker.load_window(record.root,job,torch.device("cpu"))
    assert same is value
    held = value.clone()
    same[0,0,0].add_(3.)
    value = worker.load_window(record.root,job,torch.device("cpu"))
    assert value is not same and torch.equal(value,held)
    model = make_model().to(device)
    with torch.inference_mode():
        orig_input = native.materialize(torch.device("cpu")).squeeze(0)
        assert torch.equal(orig_input.view(torch.int32),value.view(torch.int32))
        target = torch.as_tensor(mask,device=device).unsqueeze(0)
        out = call_model(model,native,target,return_aux=True,materialize_candle_aux=False)
        candidate = call_model(model,worker._OwnedFactorizedScenario(value),target,
            return_aux=True,materialize_candle_aux=False)
        old = algorithm.select_score_vector(out)[1]
        new = algorithm.select_score_vector(candidate)[1]
        assert torch.equal(old,new)


def test_factorized_readset_cache_rejects_raw_member_change(tmp_path):
    from hashlib import sha256
    import os

    member=tmp_path/"common.npy"
    member.write_bytes(b"original")
    manifest={"common":{"path":member.name,"sha256":sha256(b"original").hexdigest()},"blocks":[]}
    original=worker._factorized_source_readset(tmp_path,manifest,verify=True)
    assert worker._factorized_source_readset(tmp_path,manifest,verify=True)==original
    st=member.stat()
    member.write_bytes(b"tampered")
    os.utime(member,ns=(st.st_atime_ns,st.st_mtime_ns))
    assert worker._factorized_source_readset(tmp_path,manifest,verify=False)!=original
    with pytest.raises(worker.StudyDeferred,match="original_changed"):
        worker._factorized_source_readset(tmp_path,manifest,verify=True)


@pytest.mark.parametrize("device_name",["cpu","cuda"])
def test_factorized_score_split_adjoint_matches_native_score_and_dense_vjp(device_name):
    from test_factorized_live_inference import make_model
    from stockagent.live.score_factorized_adjoint import factorized_score_adjoint, factorized_reduced_integrand
    from stockagent.training.runtime import call_model

    if device_name=="cuda" and not torch.cuda.is_available():
        pytest.skip("native CUDA unavailable")
    torch.manual_seed(461)
    device=torch.device(device_name)
    mask=torch.tensor([[True,False,True]],device=device)
    model=make_model().to(device).requires_grad_(False)
    original=torch.randn(4,3,10,dtype=torch.float32)
    with torch.inference_mode():
        native=algorithm.select_score_vector(call_model(model,worker._OwnedFactorizedScenario(original),mask,
                                      return_aux=True,materialize_candle_aux=False))[1]
    dense=original.clone().requires_grad_(True)
    y_dense=algorithm.select_score_vector(call_model(model,dense.to(device).unsqueeze(0),mask,return_aux=True))[1]
    dy_dense,=torch.autograd.grad(y_dense[0],dense)
    split=original.clone().requires_grad_(True)
    # Three cells per rematerialization; the split traverses actual time and peer rows.
    y_split=algorithm.select_score_vector(factorized_score_adjoint(model,split,mask,max_work_elements=20))[1]
    dy_split,=torch.autograd.grad(y_split[0],split)
    assert torch.equal(y_split,native)
    torch.testing.assert_close(dy_split,dy_dense,atol=8e-7,rtol=2e-5)
    observed=original*.7; baseline=original*-1.5
    common=torch.arange(10)%2==0
    parts=factorized_reduced_integrand(model,split,mask,[0,2],common,observed=observed,baseline=baseline,
                                       max_work_elements=20)
    assert set(parts)=={0,2}
    expected=algorithm._scope_reduce(dy_dense*(observed-baseline),stock=0,common=common)
    torch.testing.assert_close(parts[0],expected,atol=8e-7,rtol=2e-5)
    y_peer=algorithm.select_score_vector(call_model(model,dense.to(device).unsqueeze(0),mask,return_aux=True))[1]
    dy_peer,=torch.autograd.grad(y_peer[2],dense)
    expected_peer=algorithm._scope_reduce(dy_peer*(observed-baseline),stock=2,common=common)
    torch.testing.assert_close(parts[2],expected_peer,atol=8e-7,rtol=2e-5)
def test_current_opening_priority_keeps_predecessor_inventory(tmp_path, monkeypatch):
    from stockagent.live import score_attribution_worker as worker, tw_signal_versions

    def directory(day, market, key):
        return worker.revision_directory(tmp_path, market, day, key * 32)

    a = directory("2026-12-01", "market_a", "a")
    b = directory("2026-12-01", "market_b", "b")
    older = directory("2026-11-30", "market_a", "c")
    headers = [(a, "opening", 12), (b, "opening", 11), (older, "opening", 10)]
    calls = []

    def current(root, market, day, phase):
        assert root == tmp_path and day == "2026-12-01" and phase == "opening"
        calls.append(market)
        # Newer market_b publication has no durable capture yet. Do not
        # silently choose an earlier captured version as the current head.
        return {"key": ("a" if market == "market_a" else "d") * 32}

    monkeypatch.setattr(tw_signal_versions, "_live_head", current)
    work = worker._work_inventory(tmp_path, headers)
    priority = worker._current_opening_work(tmp_path, work)
    assert calls == ["market_a", "market_b"]
    assert priority[1] == [a]
    assert priority[2]["opening"][1][1]["market_a"] == [older]


def test_current_opening_work_yields_time_for_retained_history(tmp_path, monkeypatch):
    from datetime import datetime
    from stockagent.live import score_attribution_worker as worker

    history = object()
    current = ([], [tmp_path/"revisions/2026-11-30/tw_mode/signal"])
    calls = []
    monkeypatch.setattr(worker, "_work_inventory", lambda *_: history)
    monkeypatch.setattr(worker, "_current_opening_work", lambda _, work: current if work is history else None)
    monkeypatch.setattr(worker, "perf_counter", lambda: 10.)

    def packet(_root, *, work, deadline, current_opening_only=False, **kwargs):
        calls.append((work, deadline, current_opening_only))
        return {"status": "time_budget" if current_opening_only else "idle"}

    monkeypatch.setattr(worker, "run_one_packet", packet)
    now = datetime.fromisoformat("2026-12-01T15:00:00+08:00")
    for i in range(2):
        row = worker.run_available_packets(tmp_path, batch=4, headers=[], seconds=120, clock=lambda: now, prefer_opening=True)
        assert row["rank_quantum"] == ("latest", "retained")[i]
    assert calls == [(current, 130., True), (history, 130., False)]
    calls.clear()
    spare = worker.run_available_packets(tmp_path, batch=4, headers=[], seconds=120, clock=lambda: now,
                                         prefer_opening=True, spare_current=True)
    assert spare["rank_quantum"] == "spare_latest" and calls == [(current,130.,True)]
    assert worker._latest_rank_turn(tmp_path, now, "2026-12-01")
    monkeypatch.setattr(worker, "write_private_json", lambda *_: (_ for _ in ()).throw(OSError("no cache")))
    from datetime import timedelta
    assert worker._latest_rank_turn(tmp_path, now, "2026-12-01") != worker._latest_rank_turn(
        tmp_path, now + timedelta(minutes=25), "2026-12-01")


def test_spare_gpu_only_for_bound_interrupted_current_head(tmp_path, monkeypatch):
    from stockagent.live import score_attribution_worker as worker, tw_signal_versions as versions
    key="a"*32
    other="b"*32
    day, market = "2026-12-01", "tw_example"
    d=worker.revision_directory(tmp_path,market,day,key)
    d.mkdir(parents=True)
    identity={"key":key,"market":market,"day":day}
    cap={**identity,"status":"captured","receipt_id":"origin","contract":worker.CAPTURE_CONTRACT}
    progress={**identity,"status":"pending","contract":worker.CONTRACT,"input_receipt":"origin"}
    worker.write_private_json(d/"capture.json",cap)
    worker.write_private_json(d/"progress.json",progress)
    monkeypatch.setattr(versions, "_live_head", lambda *_: {"key":key})
    headers=[(d,"opening",100)]
    assert not worker.interrupted_current_opening_rank(tmp_path,headers)
    worker.write_private_json(d/"reference.json",{"input_receipt":"origin"})
    assert worker.interrupted_current_opening_rank(tmp_path,headers)
    assert not worker.interrupted_current_opening_rank(tmp_path,[(d,"preopen",100)])
    worker.write_private_json(d/"progress.json",{**progress,"input_receipt":"changed"})
    assert not worker.interrupted_current_opening_rank(tmp_path,headers)
    worker.write_private_json(d/"progress.json",progress)
    monkeypatch.setattr(versions, "_live_head", lambda *_: {"key":other})
    assert not worker.interrupted_current_opening_rank(tmp_path,headers)
