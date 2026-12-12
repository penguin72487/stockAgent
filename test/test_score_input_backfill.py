import numpy as np
import pytest

from stockagent.live import score_input_backfill as backfill
from stockagent.live import score_attribution_worker as worker
from stockagent.live.score_attribution_store import report_name, write_private_json


def test_opening_overlay_reuses_recorded_open_or_prior_real_trade_only():
    day = "2026-11-27"
    gap, missing = backfill.reconstruct_gap(day=day, prices=[23,25,50,25,40,10],
        bases=["session_open","last_real_trade_carried_no_first_print","unresolved_source",
               "session_open","session_open","last_real_trade_provisional_source_unknown"],
        price_days=[day,"2026-11-25",day,"2026-11-30",day,day],
        previous_close=[20,20,30,10,np.nan,9],observed_float32=False)
    assert gap.dtype == np.float32
    np.testing.assert_array_equal(gap,np.asarray([np.log(23/20),np.log(25/20),0,0,0,0],dtype=np.float32))
    np.testing.assert_array_equal(missing,[False,False,False,False,True,False])


def test_historical_reference_uses_last_positive_alive_trade_before_cutoff():
    import hashlib
    from scripts.backfill_tw_score_inputs import overlay_witness

    closes = np.array([[8.,17.,30.,7.], [9.,15.,np.nan,8.], [10.,np.nan,np.nan,np.nan], [12.,22.,36.,5.]])
    volumes = np.array([[100,200,0,100], [0.,0.,0.,200], [0.,0.,0.,0.], [100,300,200,300]])
    alive = np.ones_like(closes,dtype=bool)
    alive[1,3] = False
    days = ["2026-11-23","2026-11-24","2026-11-25","2026-11-26"]
    values, fallback = backfill.completed_trade_fallback(closes,volumes,alive,days,[1,0,3,2],2)
    np.testing.assert_array_equal(values,[17.,10.,7.,np.nan])
    assert fallback.tolist() == ["2026-11-23",None,"2026-11-23",None]
    gap, missing = backfill.reconstruct_gap(day=days[3],prices=[20.,12.,12.,30.],bases=["session_open"]*4,
        price_days=[days[3]]*4,previous_close=values,observed_float32=False,log_clip=.5)
    np.testing.assert_array_equal(gap,np.float32([np.log(20/17),np.log(12/10),0.,0.]))
    assert missing.tolist() == [False,False,False,True]
    proof = {"opening_feature_pair_input":{"schema_version":1,"column":38,
                                          "overlay":hashlib.sha256(gap.tobytes()).hexdigest()}}
    assert overlay_witness(proof,38,gap) == "matched"
    assert overlay_witness(proof,37,gap) == "not_recorded"
    assert overlay_witness(proof,38,gap*2.) == "differs"


def test_private_reconstruction_projection_verifies_binding_and_never_asserts_original(tmp_path):
    day, market, key = "2026-11-27","tw_day_trade_unit_mgda","a"*32
    directory=backfill.manifest_path(tmp_path,day,market).parent
    sha,size=backfill.archive_member(directory,np.zeros((1,2),dtype=np.float32),np.ones((1,2),dtype=bool))
    body={"market":market,"session":day,"contract":backfill.CONTRACT,"seal_version":1,"feature_cutoff":"2026-11-26",
          "reconstructed_at":"2026-11-30T09:42:00+08:00","member_sha256":sha,"member_bytes":size,
          "revisions":{key:{"signal_id":"first","published_at":day+"T09:00:01+08:00","unresolved_reference_count":1}},
          "summary_path":"/no/owner/http/path", "job":{"checkpoint":["no", "details"],
            "symbols":["a","b"],"code_sha256":"2"*64}}
    path=directory/"manifest.json"
    body |= {"seal":backfill.seal(body)}
    write_private_json(path,body)
    project=lambda sid:backfill.owner_projection(tmp_path,session=day,market=market,key=key,signal_id=sid)
    assert project("other") is None
    got=project("first")
    assert got["original_input_proven"] is False
    assert got["score_verification"] == "awaiting_replay"
    assert got["reconstructed_at"] == "2026-11-30T09:42:00+08:00"
    assert "summary_path" not in got and "job" not in got
    evidence=directory/"score_comparisons"/(key+".json")
    write_private_json(evidence,{"key":key,"status":"matched_published_scores",
                             "maximum_score_error":0.,"input_manifest":"invalid"})
    assert project("first")["score_verification"] == "awaiting_replay"
    write_private_json(evidence,{"key":key,"status":"matched_published_scores",
                             "maximum_score_error":0.,"input_manifest":body["seal"]})
    assert project("first")["score_verification"] == "awaiting_replay"
    receipt = {"key":key,"status":"matched_published_scores", "input_manifest":body["seal"],
               "maximum_score_error":0., "original_input_proven":False,"eligible_count":2,
               "verified_at":"2026-11-30T12:00:00+08:00","evaluated_code_sha256":"2"*64,
               "original_scores_sha256":"1"*64,"reconstructed_scores_sha256":"1"*64}
    write_private_json(evidence,receipt | {"reconstructed_scores_sha256":"3"*64})
    assert project("first")["score_verification"] == "awaiting_replay"
    write_private_json(evidence,receipt)
    assert project("first")["score_verification"] == "matched_published_scores"
    assert project("first")["original_input_proven"] is False
    write_private_json(evidence,receipt | {"eligible_count":0,"maximum_score_error":None,"status":"no_eligible_scores"})
    assert project("first")["score_verification"] == "no_eligible_scores"
    write_private_json(path,body|{"feature_cutoff":day})
    assert project("first") is None
    with pytest.raises(ValueError,match="redirected"):
        nested=tmp_path/"redirect"
        nested.symlink_to(tmp_path,target_is_directory=True)
        backfill.manifest_path(nested,day,market)


def test_score_difference_distinguishes_nonfinite_hidden_and_real_mismatches():
    got=backfill.score_difference([1.,2.,3.,4.],[1.25,np.nan,500.,4.25],[True,True,False,True],
                                  ["AA","BB","CC","DD"],overlay_witness="matched",prior_trade_fallback_count=3)
    assert got["original_scores_sha256"] and got["reconstructed_scores_sha256"] is None
    assert got["nonfinite_eligible_scores"]==1 and got["unequal_finite_scores"]==2
    assert [(r["symbol"],r["absolute_error"]) for r in got["largest_differences"]]==[("AA",.25),("DD",.25)]
    assert got["restored_prior_trade_references"]==3
    assert got["historical_input_difference"]=="opening_overlay_matches_other_input_or_runtime_requires_review"


def test_only_incomplete_wide_rank_restarts_at_higher_quadrature(tmp_path):
    report=tmp_path/report_name("1815")
    job={"receipt_id":"proof"}
    base=dict(input_receipt="proof",symbol="1815",score=-.75,gradient_abi=worker._WIDE_GRADIENT_ABI,status="partial")
    status=base|{"methods":{"integrated_gradients":{"status":"residual_exceeds_tolerance"}}}
    summary=report.with_suffix(".status.json")
    write_private_json(summary,status)
    write_private_json(report,base|{"methods":{"integrated_gradients":{
        "status":"residual_exceeds_tolerance","nodes":32,"residual":0.00053,"tolerance":0.000497}}})
    assert worker._next_quadrature(report,status,128)==64
    assert worker._has_rank_refinement(tmp_path,job,128)
    assert not worker._has_rank_refinement(tmp_path,job,32)
    write_private_json(summary,base|{"methods":{"integrated_gradients":{
        "status":"residual_exceeds_tolerance","nodes":128}}})
    assert not worker._has_rank_refinement(tmp_path,job,128)
    assert worker._has_rank_refinement(tmp_path,job,256)
    write_private_json(summary,status|{"status":"ready"})
    assert not worker._has_rank_refinement(tmp_path,job,128)
