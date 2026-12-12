from dataclasses import dataclass
from pathlib import Path
from queue import Queue

import numpy as np
import pytest
import torch

from stockagent.live import score_attribution_capture as capture, score_attribution_worker as worker
from stockagent.live import score_reference_inputs as refs, tw_signal_versions as versions
from stockagent.live.score_attribution_store import attribution_root, read_object, write_private_json
from stockagent.live.signal_engine import _checkpoint_cache_key
from test_tw_signal_versions import enrollment,closing,MODE


@dataclass
class Settings:
    test: bool=True


def setup(tmp_path,monkeypatch):
    base,vault=enrollment(tmp_path),attribution_root(tmp_path)
    cp=tmp_path/'model';cp.write_bytes(b'fixture')
    queue=Queue(1);monkeypatch.setenv("STOCKAGENT_TW_SCORE_CAPTURE","1")
    monkeypatch.setattr(capture,"_QUEUE",queue);monkeypatch.setattr(capture,"_start_writer",lambda:None)
    def put(day,sid,t,val):
        head=closing(tmp_path,base,day,sid,t)
        path=Path(head["summary_path"])
        weights=path.with_name("execution_weights.json")
        write_private_json(weights,{"schema_version":1,"market":MODE,"signal_id":sid,
                           "rows":[{"symbol":"2330","target_weight":0.2,"score":float(val)}]})
        x=np.array([[[val]]],np.float32);x.setflags(write=False)
        assert capture.schedule_score_capture(repo=tmp_path,artifact_dir=path.parent,summary=read_object(path,8192),
            score_field="score_logits",window=x,mask=[True],symbols=["2330"],features=["known"],dates=[day],code=[],
            config_path=cp,config=Settings(),checkpoint=cp,checkpoint_key=_checkpoint_cache_key(cp),
            runtime={},phase="close",reference_commit=head["reference_commit"])
        rec=queue.get_nowait()
        try:capture.persist_capture(rec,admit=lambda *_:{"state":"admitted"})
        finally:capture._release_window(rec.window);queue.task_done()
        return rec.directory,worker._prove_object(rec.directory)
    return vault,put


def test_input_only_anchor_survives_retirement_and_restart(tmp_path,monkeypatch):
    root,put=setup(tmp_path,monkeypatch)
    old,prev=put("2026-11-24","first","16:00:00",1.)
    current,job=put("2026-11-25","older","16:00:00",2.)
    refs.retain_close_references(root,MODE)  # first visit was after the new close was published
    oldbase=next(versions.rolling_input_root(root,MODE,prev['day'],prev['key']).glob("input_bases/*.npy"))
    bas=worker._prior_input([],job,refs.anchor_inventory(root,MODE))
    af=refs.anchor_window_root(root,bas)
    assert next(af.glob("input_bases/*.npy")).samefile(oldbase)
    assert all(k not in bas for k in ("signal_id","execution_weights_path","reference_commit","target_weight"))
    assert versions.retire_superseded_closes(root,MODE)==1 and not old.exists()
    assert worker.load_window(root,bas,'cpu').tolist()==[[[1.]]]
    opts=dict(batch=1,forward_factory=lambda *_:lambda x:x[0,:,0],device="cpu")
    assert worker.compute_packet(root,current,job,bas,**opts)==1
    assert worker._bound_reference(root,current,job)["_anchor"]["seal"]==bas["_anchor"]["seal"]
    # Same-session revisions replace the private current reference, never the prior day.
    _,third=put("2026-11-25","third","17:00:00",3.)
    refs.retain_close_references(root,MODE)
    assert {h["key"] for h in refs.anchor_inventory(root,MODE)}=={prev["key"],third["key"]}
    assert worker._prior_input([],third,refs.anchor_inventory(root,MODE))["key"]==prev["key"]
    versions.retire_superseded_closes(root,MODE)
    _,fourth=put("2026-11-26","fourth","16:00:00",4.)
    refs.retain_close_references(root,MODE)
    assert {h["key"] for h in refs.anchor_inventory(root,MODE)}=={third["key"],fourth["key"]}
    assert not af.exists() and not (root/'revisions'/prev["day"]).exists()


def test_replaced_anchor_is_rejected(tmp_path,monkeypatch):
    root,put=setup(tmp_path,monkeypatch);_,j=put('2026-11-25','only','16:00:00',1.)
    refs.retain_close_references(root,MODE)
    h,=refs.anchor_inventory(root,MODE);p=refs.anchor_window_root(root,h)/'anchor.json'
    r=read_object(p,16000000);r["input"]["window_dates"]=["2026-11-23"];write_private_json(p,r)
    with pytest.raises(ValueError,match="unverified"):refs.read_anchor(root,MODE,j["day"],j["key"])


def test_saved_padded_expanded_attention_layout_not_just_values():
    from stockagent.live.score_adjoint import _unpack
    # CPU storage simulates the packed GPU transfer. The logical key axis is 5;
    # the native backward still expects a physically padded stride of 8.
    backing=torch.arange(16.).reshape(1,1,2,8)[:,:,:,:5]
    t=backing.expand(1,3,2,5)
    restored=_unpack((torch.device("cpu"),tuple(t.shape),t.stride(),(1,1,2,5),backing.contiguous()))
    assert torch.equal(restored,t) and restored.stride()==t.stride()


@pytest.mark.skipif(not torch.cuda.is_available(),reason="actual CUDA adjoint roundtrip")
def test_cuda_offload_retains_stride_for_non_multiple_key_axis():
    from stockagent.live.score_adjoint import _pack,_unpack
    x=torch.randn(2,1,3,2752,device="cuda")[:,:,:,:2746].expand(2,4,3,2746)
    y=_unpack(_pack(x))
    assert y.shape==x.shape and y.stride()==x.stride() and torch.equal(x,y)


def test_native_alternative_resumes_and_reconciles_every_symbol_feature_and_date(tmp_path):
    from stockagent.live.score_feature_path import advance_path
    a=torch.zeros(2,2,2);b=torch.arange(8.).reshape(2,2,2)/8
    def f(x):return (x.sum((0,2))**2).round(decimals=2)
    spec=dict(identity="fixture",checkpoint=tmp_path/"w.npz",seconds=10)
    ticks=iter([True,True,False])
    off,mat=advance_path(f,b,a,[0,1],f(a),f(b),allow=lambda:next(ticks),**spec)
    assert off==2 and mat is None
    off,mat=advance_path(f,b,a,[0,1],f(a),f(b),**spec)
    assert off==8 and mat.shape==(2,2,2)
    assert np.allclose(mat.sum(axis=(1,2)),f(b)-f(a))
    # Independent reference: two feature-major paths in opposite orders.
    from itertools import product
    oracle=np.zeros_like(mat);order=list(product(range(2),range(2)))
    for sequence in (order,list(reversed(order))):
        q=a.clone()
        for col,t in sequence:
            prior=f(q);q[t,:,col]=b[t,:,col];oracle[:,t,col]+=(f(q).double()-prior.double()).numpy()/2
    np.testing.assert_array_equal(mat,oracle)


def test_interrupted_native_coalitions_resume_without_changing_or_double_counting(tmp_path):
    from stockagent.live.score_attribution import group_attribution
    from stockagent.live.score_coalition_progress import CoalitionProgress,PacketYield
    x=torch.tensor([[[.3,.2],[1.1,1.2]]]);b=x*0;eligible=np.ones(2,bool);calls=[]
    def f(z):
        calls.append(z.clone());return (z.sum((0,2))+.01)**2
    expected=f(x).numpy();calls.clear()
    def make(allow,key="same"):
        return CoalitionProgress(tmp_path/"actual.npz",key,eligible,2,None,allow)
    options=dict(expected=expected,eligible=eligible)
    with pytest.raises(PacketYield):
        group_attribution(f,x,b,[[0],[1]],**options,scenario_cache=make(lambda:len(calls)<1))
    assert len(calls)==1
    restored=make(lambda:True)
    out=group_attribution(f,x,b,[[0],[1]],**options,scenario_cache=restored)
    assert len(calls)==3
    ref=group_attribution(f,x,b,[[0],[1]],**options)
    np.testing.assert_array_equal(out["shap"],ref["shap"])
    assert not make(lambda:True,key="other generation").data
    restored.discard_verified_work();assert not (tmp_path/"actual.npz").exists()


def test_large_mode_partial_symbols_do_not_wait_for_last_ig_or_starve_new_ig():
    pending={"status":"pending","positions":2004,"completed":4,"partial_positions":2,
             "gradient_abi":worker._GRADIENT_ABI}
    assert worker._native_turn(pending)
    served=pending|{"native_at_ig_completed":4,"native_path":{"status":"native_path_pending"}}
    assert not worker._native_turn(served)
    assert worker._native_turn(served|{"completed":8})
    assert worker._native_turn(served|{"status":"partial"})
    assert not worker._native_turn(served|{"status":"partial","native_path":{"status":"verified"}})


def test_shared_native_rank_is_published_before_ig_and_survives_failed_ig(tmp_path,monkeypatch):
    from stockagent.live.score_attribution_store import report_name,read_score_attribution
    from stockagent.live.score_feature_path import advance_revision

    root,put=setup(tmp_path,monkeypatch)
    put("2026-11-24","reference","16:00:00",.13)
    directory,job=put("2026-11-25","current","16:00:00",1.)
    refs.retain_close_references(root,MODE)
    ref=worker._prior_input([],job,refs.anchor_inventory(root,MODE))
    model=lambda _job,_mask:lambda x:x[0,:,0].round(decimals=2)
    monkeypatch.setattr(worker,"_load_forward",model)
    monkeypatch.setattr(worker,"outside_priority_window",lambda _:True)
    assert worker.compute_packet(root,directory,job,ref,batch=1,groups_only=True)==0
    assert worker._shared_native_turn(job,{"status":"group_ready"},directory)
    # Seal a complete matrix without publishing a row; simulate a restart at
    # that cut. Reloading must promote native Float32 scores before subtracting.
    assert advance_revision(root,directory,job,ref,publish_unranked=True,publish_limit=0)["remaining"]==1
    assert advance_revision(root,directory,job,ref,publish_unranked=True)["published"]==1
    opts={"market":MODE,"day":job["day"],"key":job["key"],"symbol":"2330","phase":"close"}
    report=directory/report_name("2330")
    def result():
        return read_score_attribution(root,score=1.,allowed=True,detail=True,**opts)
    assert result()["method_states"]["integrated_gradients"]=="pending"
    native=read_object(report,8192)["methods"]["native_path"]
    assert native["status"]=="verified"
    assert native["feature_effects"]==[1.-float(np.float32(.13))]
    assert worker.compute_packet(root,directory,job,ref,batch=1,max_nodes=8)==1
    assert result()["method_states"]["integrated_gradients"]=="residual_exceeds_tolerance"
    assert read_object(report,8192)["methods"]["native_path"]==native
    assert read_object(report.with_suffix(".status.json"),8192)["methods"]["native_path"]["status"]=="verified"


def test_rank_pack_keeps_whole_feature_axis_and_rejects_wrong_version_or_corrupt_payload(tmp_path,monkeypatch):
    from stockagent.live.score_attribution_store import read_score_attribution, report_name
    from stockagent.live.score_feature_path import advance_revision
    from stockagent.live.tw_research_native_path import native_path

    root,put=setup(tmp_path,monkeypatch)
    put("2026-11-24","reference","16:00:00",.13)
    directory,job=put("2026-11-25","current","16:00:00",1.)
    refs.retain_close_references(root,MODE)
    ref=worker._prior_input([],job,refs.anchor_inventory(root,MODE))
    monkeypatch.setattr(worker,"_load_forward",lambda *_:lambda x:x[0,:,0].round(decimals=2))
    monkeypatch.setattr(worker,"outside_priority_window",lambda _:True)
    assert worker.compute_packet(root,directory,job,ref,batch=1,groups_only=True)==0
    completed=advance_revision(root,directory,job,ref,publish_unranked=True,packed=True)
    assert completed["status"]=="verified" and completed["method"]=="packed_native_path"
    assert not (directory/report_name("2330")).exists()  # No per-stock fsync fan-out.
    opts={"market":MODE,"day":job["day"],"key":job["key"],"symbol":"2330","phase":"close","score":1.}
    group=read_score_attribution(root,allowed=True,detail=True,**opts)
    study=native_path(group,root,**opts)
    assert study["status"]=="partial" and study["method_states"]["native_path"]=="verified"
    assert study["methods"]["native_path"]["feature_effects"]==[1.-float(np.float32(.13))]
    headline=read_score_attribution(root,allowed=True,detail=False,**opts)
    assert native_path(headline,root,**opts)["method_states"]["native_path"]=="verified"
    assert "methods" not in native_path(headline,root,**opts)
    assert native_path(headline,root,**(opts|{"score":1.5}))==headline
    file=root/"native_path_work"/MODE/"latest_close.f64"
    file.write_bytes(b"\0"*file.stat().st_size)
    assert native_path(group,root,**opts)==group


def test_score_math_identity_survives_identical_publication_only(tmp_path,monkeypatch):
    root,put=setup(tmp_path,monkeypatch)
    _,baseline=put("2026-11-24","reference","16:00:00",.13)
    _,job=put("2026-11-25","current","16:00:00",1.)
    # A new accepted transport/source generation may reissue identical input
    # bytes. Publication identifiers and clocks are not numeric-work keys.
    new=job | {"receipt_id":"fresh","signal_id":"republished","key":"f"*32,
               "published_at":"2026-11-25T17:00:00+08:00","execution_weights_sha256":"fresh-file"}
    vec=np.array([1.],np.float32);eligible=np.array([True])
    key=lambda a,b=baseline,v=vec:worker._study_math_identity(a,b,v,eligible)
    assert job["receipt_id"]!=new["receipt_id"] and key(job)==key(new)
    assert key(job)!=key(new | {"mask":[False]})
    assert key(job)!=key(new | {"window_dates":["2026-11-24"]})
    assert key(job)!=key(new | {"features":["different"]})
    assert key(job)!=key(new | {"code_sha256":"another implementation"})
    assert key(job)!=key(new | {"checkpoint":{"sha256":"other"}})
    assert key(job)!=key(new,baseline | {"window":{"kind":"dense","base":{"sha256":"changed"}}})
    assert key(job)!=key(new,v=np.nextafter(vec, np.float32(2)))


def test_gradient_nodes_resume_bit_exact_with_the_same_source_and_order(tmp_path):
    from stockagent.live.score_attribution import integrated_gradients
    from stockagent.live.score_coalition_progress import GradientProgress,PacketYield
    a=torch.zeros(2,2,3);b=torch.arange(12.).reshape(2,2,3)/7
    def model(x):return torch.sin(x).sum((0,2))
    opt=dict(nodes=8,observed_scores=model(b).numpy(),baseline_scores=model(a).numpy())
    args=(model,b,a,[0,1],[False,False,True])
    dst=tmp_path/"nodes.npz";steps=iter([True,True,True,False])
    with pytest.raises(PacketYield) as e:
        integrated_gradients(*args,checkpoint=GradientProgress(dst,"p",8,float("inf"),lambda:next(steps)),**opt)
    assert (e.value.stage,e.value.completed)==("gradient_nodes",3)
    stage=GradientProgress(dst,"p",8,float("inf"),lambda:True)
    assert integrated_gradients(*args,checkpoint=stage,**opt)==integrated_gradients(*args,**opt)
    stage.discard_verified_work();assert not dst.exists()
