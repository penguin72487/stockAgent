"""Observed native score changes, not IG or conditional SHAP.

Two opposite orders telescope on the actual (potentially rounded) model. One
forward serves every target. Only whole, independently reconciled paths publish.
"""
from datetime import datetime
import io
import json
import os
from pathlib import Path
from time import monotonic

import numpy as np

from .score_rank_pack import PATH_ABI


def _sealed_state(path,identity,shape,total):
    if not path.is_file():return None
    if path.is_symlink() or path.resolve()!=path:raise ValueError("redirected replacement work")
    with np.load(path,allow_pickle=False) as f:
        if str(f["identity"].item())!=identity:return None
        cursor=int(f["cursor"].item());cells=f["cells"];prev=f["prev"]
        if (not 0<=cursor<=2*total or cells.shape!=shape or cells.dtype!=np.float64
                or prev.shape!=(shape[0],) or not np.isfinite(cells).all() or not np.isfinite(prev).all()):
            raise ValueError("invalid native replacement checkpoint")
        return cursor,cells,prev


def advance_path(forward,observed,baseline,indices,base_scores,scores,*,identity,checkpoint,
                 seconds=65.,allow=lambda:True,clock=monotonic):
    import torch
    from downloader.artifact_io import atomic_write_bytes
    if observed.ndim!=3 or baseline.shape!=observed.shape or not indices or len(set(indices))!=len(indices):
        raise ValueError("invalid native replacement axes")
    lookback,stocks,features=observed.shape
    if min(indices)<0 or max(indices)>=stocks:raise ValueError("invalid replacement stock")
    total=lookback*features;shape=(len(indices),lookback,features);started=clock()
    base=np.asarray(base_scores,dtype=np.float64)[indices];end=np.asarray(scores,dtype=np.float64)[indices]
    saved=_sealed_state(checkpoint,identity,shape,total)
    cursor,cells,previous=saved if saved is not None else (0,np.zeros(shape,dtype=np.float64),base.copy())
    def save():
        stream=io.BytesIO()
        np.savez_compressed(stream,identity=np.array(identity),cursor=np.int64(cursor),cells=cells,prev=previous)
        atomic_write_bytes(checkpoint,stream.getvalue(),mode=0o600,durable=True)
    def after_full(col):
        return end if col==total else base
    with torch.inference_mode():
        if cursor<2*total:
            reverse=cursor>=total
            src,dst=(observed,baseline) if reverse else (baseline,observed)
            scenario=src.clone()
            changed=(observed!=baseline).any(dim=1).cpu().numpy()
            pos=cursor%total;col,t=divmod(pos,lookback)
            scenario[:,:,:col]=dst[:,:,:col];scenario[:t,:,col]=dst[:t,:,col]
            idx=torch.as_tensor(indices,device=observed.device)
            def values():
                y=forward(scenario)
                if y.shape!=(stocks,):raise ValueError("replacement score axis changed")
                v=y.detach().index_select(0,idx.to(y.device)).float().cpu().numpy().astype(np.float64)
                if not np.isfinite(v).all():raise ValueError("nonfinite replacement score")
                return v
            # Check persisted frontier against original model; never join two
            # different scoring trajectories just because file names match.
            if not np.array_equal(values(),previous):raise ValueError("native replacement frontier differs")
            while cursor<2*total and allow() and clock()-started<seconds:
                pos=cursor%total;col,t=divmod(pos,lookback)
                if changed[t,col]:
                    scenario[t,:,col]=dst[t,:,col]
                    actual=values()
                    cells[:,t,col]+=(previous-actual if reverse else actual-previous)*0.5
                    previous=actual
                cursor+=1
                if cursor%total==0:
                    if not np.array_equal(previous,after_full(cursor)):
                        raise ValueError("native replacement endpoint differs")
                    if cursor==total:
                        reverse=True;src,dst=observed,baseline
                # Checkpoint only at packet boundaries; a process interruption
                # repeats at most this one bounded packet.
        save()
    if cursor<2*total:return cursor,None
    if not np.allclose(cells.sum(axis=(1,2)),end-base,rtol=1e-10,atol=1e-9):
        raise ValueError("native replacement cells did not telescope")
    return cursor,cells


def advance_revision(root,directory,job,reference,*,seconds=65.,publish_unranked=False,publish_limit=512,packed=False):
    """Runs under the native worker lease, never in an HTTP request."""
    import torch
    from .completed_inference_cache import identity_digest
    from .score_attribution_worker import (_load_forward,_manifest_targets,load_window,_bound_reference,
                                            _study_math_identity,outside_priority_window)
    from .score_attribution_store import (CONTRACT,RESULT_LIMIT,_public_body,read_object,report_name,write_private_json)
    from .score_attribution import reproduce_scores
    from .score_attribution_capture import TAIPEI
    from .tw_signal_versions import close_input_use, is_current_close
    from contextlib import nullcontext
    started=monotonic()
    lease=close_input_use(root,job["market"],job["day"],job["key"]) if job.get("retention") else nullcontext(True)
    def allowed():return outside_priority_window(datetime.now(TAIPEI))
    with lease as current:
        if not current or not allowed():return {"status":"outside_scope"}
        fixed=_bound_reference(root,directory,job)
        if fixed is None or fixed["receipt_id"]!=reference["receipt_id"]:raise ValueError("unbound reference")
        expected,mask,targets=_manifest_targets(job)
        if not targets:return {"status":"no_targets"}
        target_set=[];already_verified=0
        for i in targets:
            p=directory/report_name(job["symbols"][i])
            try:s=read_object(p.with_suffix(".status.json"),8192)
            except FileNotFoundError:
                if publish_unranked:target_set.append((i,None))
                continue
            if (s.get("input_receipt")==job["receipt_id"] and s.get("reference_input_receipt")==reference["receipt_id"]):
                if s.get("status")=="ready" or s.get("methods",{}).get("native_path",{}).get("status")=="verified":
                    already_verified+=1
                elif s.get("status")=="partial":target_set.append((i,s))
        if not target_set:
            return {"status":"verified","published":0,"previously_verified":already_verified} if already_verified else {"status":"no_pending_native_paths"}
        pack=bool(packed and job.get("retention") and publish_unranked and job["phase"]=="close")
        # Keep a single, stable matrix for all targets in this revision. Later IG
        # packets can reuse it even when their partials were not known at first.
        shape=(len(targets),len(job["window_dates"]),len(job["features"]))
        study_key=_study_math_identity(job,reference,expected,mask)
        ident=identity_digest([PATH_ABI,study_key,targets,shape])
        # Per market slot for the ephemeral close (not a second signal archive).
        work=root/"native_path_work"/job["market"]
        slot=("latest_close" if job.get("retention") else job["key"])+".npz"
        checkpoint=work/slot
        if work.resolve()!=work:raise ValueError("redirected native path work area")
        # A large recovery cache uses the same disk admission as captured data.
        # Small exact diagnostic packets are in the existing result-file size class.
        if np.prod(shape,dtype=np.int64)*8>RESULT_LIMIT:
            from .score_attribution_capture import _admit_vault_growth
            growth=int(np.prod(shape,dtype=np.int64))*16
            if _admit_vault_growth(root,growth).get("state")!="admitted":
                return {"status":"waiting_capacity","required_work_bytes":growth}
        total=shape[1]*shape[2];cached=_sealed_state(checkpoint,ident,shape,total)
        groups=read_object(directory/"group_projection.json",RESULT_LIMIT)
        if groups["input"]!=job["receipt_id"] or groups["reference"]!=reference["receipt_id"]:
            raise ValueError("group reference differs")
        bs=np.asarray(groups["baseline_scores"],dtype=np.float32)
        if cached is not None and cached[0]==2*total:
            cursor,mat,_=cached
            if not np.allclose(mat.sum(axis=(1,2)),expected[targets].astype(np.float64)-bs[targets],rtol=1e-10,atol=1e-9):
                raise ValueError("stored replacement matrix did not telescope")
        else:
            eligible=torch.as_tensor(mask);forward=_load_forward(job,eligible)
            stored=getattr(forward,"native_device",torch.device("cpu")) if job["window"]["kind"]=="dense" else torch.device("cpu")
            xm=load_window(root,job,stored);bm=load_window(root,reference,stored)
            if not reproduce_scores(forward,xm,eligible,expected)[2] or not reproduce_scores(forward,bm,eligible,bs)[2]:
                raise ValueError("native replacement endpoints could not be reproduced")
            cursor,mat=advance_path(forward,xm,bm,targets,bs,expected,identity=ident,checkpoint=checkpoint,
                                   seconds=max(0.,seconds-(monotonic()-started)),allow=allowed)
        if mat is None:return {"status":"native_path_pending","steps":cursor,"total":2*total}
        if pack:
            from .score_rank_pack import publish_rank_pack
            if not allowed() or not is_current_close(root,job["market"],job["day"],job["key"]):
                return {"status":"outside_scope"}
            written=publish_rank_pack(root,job,reference,targets,expected,mat)
            return {"status":"verified","published":written,"method":"packed_native_path",
                    "steps":cursor,"total":2*total}
        lookup={i:k for k,i in enumerate(targets)}
        published=0
        for i,summary in target_set[:publish_limit]:
            if not allowed() or monotonic()-started>=seconds:break
            p=directory/report_name(job["symbols"][i]);part=mat[lookup[i]]
            if summary is None:
                replacements=[row[i] for row in groups["replacement_scores"]]
                body={"contract":CONTRACT,**{k:job[k] for k in ("market","day","key","score_field")},
                      "symbol":job["symbols"][i],"status":"partial","input_receipt":job["receipt_id"],
                      "reference_input_receipt":reference["receipt_id"],"score":float(expected[i]),
                      "reference_day":reference.get("session_date",reference["day"]),"reference_score":float(bs[i]),
                      "reproduction_error":0.,"shap_residual":groups["shap_residual"][i],
                      **groups["axes"],"methods":{"integrated_gradients":{"status":"pending"},
                        "replacement":{"scores":replacements,"effects":[float(expected[i])-v for v in replacements]},
                        "group_shap":{"effects":[row[i] for row in groups["shap"]],
                          "path_std":[row[i] for row in groups["path_std"]],
                          **{k:groups[k] for k in ("exact","paths","coalitions")}}}}
                _public_body(body,detail=True)
                summary={k:v for k,v in body.items() if k not in {"groups","features","feature_group","window_dates","methods"}}
                summary["methods"]={"integrated_gradients":{"status":"pending"},"group_shap":{"exact":groups["exact"]}}
            else:
                body=read_object(p,RESULT_LIMIT)
            if any(s.get("input_receipt")!=job["receipt_id"] or s.get("reference_input_receipt")!=reference["receipt_id"]
                   or s.get("score")!=expected[i] for s in (body,summary)):
                raise ValueError("native path publication changed")
            body["methods"]["native_path"]={"status":"verified","contract":PATH_ABI,"orders":2,
                   "signed_time_matrix":part.tolist(),"feature_effects":part.sum(axis=0).tolist()}
            summary["methods"]["native_path"]={"status":"verified","contract":PATH_ABI}
            if len(json.dumps(body,separators=(",",":"),ensure_ascii=False).encode())>RESULT_LIMIT:
                raise ValueError("native path report exceeds read limit")
            write_private_json(p,body);write_private_json(p.with_suffix(".status.json"),summary)
            published+=1
        return {"status":"verified" if published==len(target_set) else "native_path_pending",
                "published":published,"previously_verified":already_verified,"remaining":len(target_set)-published,
                "steps":cursor,"total":2*total}
