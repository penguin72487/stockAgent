"""Test the web proof boundary without importing the background model owner."""
from types import SimpleNamespace

import pytest

from stockagent.live import score_attribution_store as store, tw_signal_research as research


def test_reader_recomputes_ig_budget_instead_of_trusting_result():
    body = dict(status="ready", score=1., reference_score=0., shap_residual=0.,
        reproduction_error=0., score_field="score_logits", reference_day="2026-11-27",
        groups=["g"], features=["f"], window_dates=["2026-11-27"], feature_group=[0],
        methods={"replacement": {"effects": [1.], "scores": [0.]},
                 "group_shap": {"exact": True, "effects": [1.], "path_std": [0.], "paths": 1, "coalitions": 2},
                 "integrated_gradients": {"status": "verified", "nodes": 16, "residual": 0., "tolerance": .005,
                    "feature_effects": [1.], "signed_time_matrix": [[1.]],
                    "scope_effects": {"shared": 0., "peers": 0., "stock": 1.}}})
    assert store._public_body(body, detail=True)["status"] == "ready"
    ig = body["methods"]["integrated_gradients"]
    ig.update(tolerance=5., residual=1., feature_effects=[0.], signed_time_matrix=[[0.]])
    with pytest.raises(ValueError, match="canonical tolerance"):
        store._public_body(body, detail=True)


def test_exact_known_zero_stays_distinct_and_does_not_read_other_modes(monkeypatch, tmp_path):
    from stockagent.live import tw_signal_versions as versions

    key = "a" * 32
    def never(*a, **kw):
        pytest.fail("no need to read other modes or the ledger for an exact matched zero")
    monkeypatch.setattr(research, "_stock_decisions", never)
    monkeypatch.setattr(research, "load_market_configs",
        lambda *a: {"demo": SimpleNamespace(enabled=True, day_trade_simulation_enabled=True)})
    monkeypatch.setattr(versions, "read_version", lambda *a: {})
    monkeypatch.setattr(research, "_indexed_decision", lambda *a: (True, None))
    query = {"symbol": "2330", "mode": "demo", "date": "2026-11-30", "view": "opening", "signal": key}
    assert research.build_stock_score_attribution(repo=tmp_path, state_dir=tmp_path, query=query,
                                                   owner=True)["status"] == "no_target"
    assert research.build_stock_score_attribution(repo=tmp_path, state_dir=tmp_path, query=query,
                                                   owner=False)["status"] == "restricted"


def test_new_independent_score_receipt_does_not_leave_stale_waiting_label(tmp_path):
    import numpy as np
    from stockagent.live.score_verification import commit_score_proof

    market, day, key = "tw_day_trade_fixture", "2026-11-30", "a"*32
    identity = {"market": market, "day": day, "key": key}
    directory = store.revision_directory(tmp_path, market, day, key)
    job = identity | {"contract": store.CAPTURE_CONTRACT, "status": "captured", "score_field": "score_logits",
                      "receipt_id": "b"*64, "execution_weights_sha256": "c"*64, "code_sha256": "d"*64, "mask": [True]}
    store.write_private_json(directory / "capture.json", job)
    store.write_private_json(directory / "input.json", job)
    progress = identity | {"status": "waiting_original_files", "input_receipt": job["receipt_id"],
                            "updated_at": "2026-11-30T01:00:00+08:00"}
    path = directory / "progress.json"
    store.write_private_json(path, progress)
    def read():
        return store.read_score_attribution(tmp_path, **identity, symbol="2330", score=1.,
                                            allowed=True, detail=False)
    assert read()["status"] == "waiting_original_files"
    commit_score_proof(tmp_path, job, eligible=np.array([True]), expected=np.array([1.], np.float32),
                       got=np.array([1.], np.float32), maximum_error=0., exact=True)
    assert read() == {"status": "pending", "original_score_verified": True}
    store.write_private_json(path, progress | {"updated_at": "2099-01-01T00:00:00+08:00"})
    assert read()["status"] == "waiting_original_files"


@pytest.fixture
def bound_study(tmp_path):
    import numpy as np
    from stockagent.live.score_input_backfill import seal
    from stockagent.live import score_verification as verification

    identity = {"market":"tw_study", "day":"2026-11-30", "key":"a"*32}
    d = store.revision_directory(tmp_path, **identity)
    weights = tmp_path/"published"/"execution_weights.json"
    rows = [{"symbol":s,"score":1.,"tradable":True,"target_weight":.05} for s in ("2330","2317")]
    store.write_private_json(weights, {"schema_version":1,"market":identity["market"],"signal_id":"original","rows":rows})
    job = {**identity,"phase":"opening","session_date":identity["day"],"contract":store.CAPTURE_CONTRACT,
           "status":"captured","signal_id":"original","score_field":"score_logits","code_sha256":"c"*64,
           "execution_weights_path":str(weights),"execution_weights_sha256":store.digest_file(weights),
           "symbols":["2330","2317"],"mask":[True,True],"features":["first","second"],"window_dates":["2026-11-27"]}
    job["receipt_id"] = seal(job)
    store.write_private_json(d/"capture.json", job)
    store.write_private_json(d/"input.json", job)
    proof = verification.commit_score_proof(tmp_path, job, eligible=np.array([True,True]),
        expected=np.ones(2,np.float32), got=np.ones(2,np.float32), maximum_error=0., exact=True)
    verified = verification._location(tmp_path, **identity, rolling=False)
    earlier = "b"*64
    store.write_private_json(d/"reference.json", {"input_receipt":job["receipt_id"],"receipt_id":earlier})
    axes = {"features":job["features"],"window_dates":job["window_dates"],"groups":["one"],"feature_group":[0,0]}
    index = {**identity,"contract":store.CONTRACT,"input_receipt":job["receipt_id"], "reference_input_receipt":earlier,
             "reference_day":"2026-11-27","targets":{"2330":[0,1.],"2317":[1,1.]}}
    store.write_private_json(d/"group_index.json",index)
    projection = {"contract":store.CONTRACT, "input":job["receipt_id"],"reference":earlier,"axes":axes,
                  "baseline_scores":[0.,.25],"replacement_scores":[[0.,.25]],"shap":[[1.,.75]],
                  "path_std":[[0.,0.]],"shap_residual":[0.,0.],"exact":True,"paths":1,"coalitions":2}
    store.write_private_json(d/"group_projection.json", projection)
    body = {**identity,"contract":store.CONTRACT, "symbol":"2330","score_field":job["score_field"],"input_receipt":job["receipt_id"],
            "reference_input_receipt":earlier,"reference_day":index["reference_day"],"score":1.,"reference_score":0.,
            "reproduction_error":0.,"shap_residual":0.,"status":"partial",**axes,"methods":{
                "integrated_gradients":{"status":"pending","nodes":8},"replacement":{"scores":[0.],"effects":[1.]},
                "group_shap":{"effects":[1.],"path_std":[0.],"exact":True,"paths":1,"coalitions":2}}}
    report = d/store.report_name("2330")
    for f in (report,report.with_suffix(".status.json")): store.write_private_json(f,body)
    def read(symbol,detail=True):
        return research.read_score_attribution(tmp_path,**identity,symbol=symbol,score=1.,phase="opening",allowed=True,detail=detail)
    return d,job,verified,proof,index,projection,body,read


@pytest.mark.parametrize("detail",[False,True])
def test_stock_and_shared_group_studies_require_independent_original_vector(bound_study, detail):
    _,_,path,proof,_,_,_,read = bound_study
    assert [read(s,detail)["status"] for s in ("2330","2317")] == ["partial","group_ready"]
    path.unlink()   # Only the temporary fixture loses its independent proof.
    assert [read(s,detail)["status"] for s in ("2330","2317")] == ["source_changed"]*2
    store.write_private_json(path,proof | {"status":"score_mismatch"})
    assert [read(s,detail)["status"] for s in ("2330","2317")] == ["score_mismatch"]*2
    store.write_private_json(path,proof | {"score_sha256":"f"*64})
    assert [read(s,detail)["status"] for s in ("2330","2317")] == ["source_changed"]*2


def test_reader_binds_target_original_axes_and_historical_comparison(bound_study):
    d,job,_,_,index,projection,body,read = bound_study
    # Equal published scores are not interchangeable: the original stock axis owns the scalar.
    store.write_private_json(d/"group_index.json",index | {"targets":{"2317":[0,1.]}})
    assert read("2317")["status"] == "source_changed"
    store.write_private_json(d/"group_index.json",index)
    # Total score and all group effects still agree after a permutation of the labels.
    store.write_private_json(d/"group_projection.json",projection | {"axes":projection["axes"]|{"features":job["features"][::-1]}})
    assert read("2317")["status"] == "source_changed"
    store.write_private_json(d/store.report_name("2330"),body|{"features":job["features"][::-1]})
    assert read("2330")["status"] == "source_changed"
    store.write_private_json(d/store.report_name("2330"),body)
    store.write_private_json(d/"reference.json",{"input_receipt":job["receipt_id"],"receipt_id":"f"*64})
    assert all(read(s,False)["status"]=="source_changed" for s in ("2317","2330"))


def test_result_never_borrows_an_unsealed_or_changed_source(bound_study):
    d,job,_,_,_,_,body,read = bound_study
    assert read("2330")["status"]=="partial"
    store.write_private_json(d/"input.json",job|{"features":["wrong","axis"]})
    assert read("2330")["status"]=="source_changed"
    store.write_private_json(d/"input.json",job)
    assert read("2330")["status"]=="partial"
    from pathlib import Path
    weights=Path(job["execution_weights_path"])
    w=store.read_object(weights,8192); w["rows"][1]["score"]=2.
    store.write_private_json(weights,w)
    assert read("2330")["status"]=="source_changed"  # the selected target's scalar is unchanged


def test_exact_shap_requires_all_orders_and_nonnegative_path_dispersion(bound_study):
    d,_,_,_,_,_,body,read = bound_study
    assert read("2330")["status"] == "partial"
    for change in ({"paths":2},{"coalitions":1},{"path_std":[-.01]}, {"exact":False,"paths":3}):
        group=body["methods"]["group_shap"]|change
        store.write_private_json(d/store.report_name("2330"),body|{"methods":body["methods"]|{"group_shap":group}})
        assert read("2330")["status"] == "source_changed"
