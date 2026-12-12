"""Fit the registered last-fold conditional book with dated, prequential forecast inputs."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import time
from pathlib import Path

import numpy as np
import torch

from downloader.artifact_io import atomic_write_json, atomic_write_text, sha256_file
from scripts.prepare_tw_futures_session_opportunity import examples
from stockagent.models.futures_conditional_book import fit, moments, observations, quadratic_basis
from stockagent.training.lifecycle import normalize_epoch_curve_record
from stockagent.training.trainer import _atomic_torch_save


def pin(path):
    return {"path":str(Path(path).resolve()),"sha256":sha256_file(path)}


def checked(ref):
    p=Path(ref["path"])
    if not p.is_file() or sha256_file(p)!=ref["sha256"]:
        raise ValueError(f"changed fold input {p}")
    return p


def stats(x, y, w):
    # Bound memory even for wide, long-history universes.
    size=x.shape[1]*(x.shape[1]+1)//2
    g=np.zeros((size,size)); h=np.zeros((size,y.shape[1])); yy=np.zeros(y.shape[1])
    if not len(w) or w.sum()<=0:
        raise ValueError("empty objective period")
    for off in range(0,len(x),8192):
        s=slice(off,off+8192)
        a,b=moments(quadratic_basis(x[s]),y[s],w[s])
        g+=a;h+=b;yy+=w[s]@(y[s]**2)
    return [torch.from_numpy(a/w.sum()) for a in (g,h,yy)]


def net_training(x,y,w,role,folder):
    train=role==0; val=role==1; test=role==2
    scale=np.sqrt((w[train,None]*y[train]**2).sum(0)/w[train].sum()).clip(1.e-8)
    ys=y/scale
    train_stats=stats(x[train],ys[train],w[train]); val_stats=stats(x[val],ys[val],w[val])
    width=x.shape[1]; nout=y.shape[1]
    rng=torch.Generator().manual_seed(20261211)
    def parameter(*dims):
        return torch.nn.Parameter(.05*torch.randn(*dims,dtype=torch.float64,generator=rng))
    linear=parameter(width,nout); hidden=parameter(width,2); output=parameter(2,nout)
    params=[linear,hidden,output]
    opt=torch.optim.Adam(params,lr=.02)
    i,j=torch.triu_indices(width,width)
    factor=torch.where(i==j,1.,2.).double().unsqueeze(1)
    def expanded():
        return torch.nn.functional.pad(linear,(0,0,0,len(i)-width))+((hidden[i]*hidden[j])*factor)@output
    def mse(stat,co):
        g,h,yy=stat
        return ((co*(g@co-2*h)).sum(0)+yy).mean()
    history=[]; matrices=[]; best=float("inf"); stale=0
    for epoch in range(1,1001):
        start=time.perf_counter()
        opt.zero_grad(set_to_none=True)
        co=expanded()
        objective=mse(train_stats,co)+.001*(co[1:]**2).sum()/nout
        objective.backward()
        grad=torch.nn.utils.clip_grad_norm_(params,float("inf"),error_if_nonfinite=True)
        opt.step()
        with torch.no_grad():
            co=expanded()
            tr=float(mse(train_stats,co)); v=float(mse(val_stats,co))
            if not np.isfinite([tr,v]).all(): raise ValueError("nonfinite path objective")
            improved=v<best
            if improved:
                best=v;stale=0;selected=epoch
                weights=[p.detach().cpu().numpy().copy() for p in params]
            else: stale+=1
            matrices.append(co.detach().clone())
            history.append(dict(epoch=epoch,train_loss=tr,val_mean=v,improved=improved,best_val_loss=best,
                no_improve=stale,train_optimizer_steps=1,train_grad_norm_before_clip_mean=float(grad),
                epoch_total_s=time.perf_counter()-start))
        if stale>=100:break
    # Report the already-fixed historical test trace only after selection is over.
    test_stats=stats(x[test],ys[test],w[test])
    for row,co in zip(history,matrices,strict=True):
        row["test_mean"]=float(mse(test_stats,co))
        row["test_mean_scope"]="fold14_session_labels"
    folder.mkdir(parents=True,exist_ok=True)
    curve=folder/"epoch_curve.jsonl"
    atomic_write_text(curve,"".join(json.dumps(normalize_epoch_curve_record(r))+"\n" for r in history))
    from plot_epoch_curves import plot_curve_file
    plot_curve_file(curve,interval=1,output_path=folder/"epoch_curve_every1.png",quiet=True)
    _atomic_torch_save(dict(model_state_dict={k:torch.from_numpy(v) for k,v in zip(
        ("linear","hidden","output"),weights,strict=True)},output_scale=torch.from_numpy(scale),
        epoch=selected,best_val_loss=best,contract="tw_futures_paired_quadratic_auxiliary_v1"),folder/"checkpoint_best.pt")
    # Verify the sufficient-statistic loss and gradient against direct examples.
    take=np.flatnonzero(train)[:min(8192,train.sum())]
    xi=torch.from_numpy(quadratic_basis(x[take]));yi=torch.from_numpy(ys[take]);wi=torch.from_numpy(w[take])
    a=expanded().detach().requires_grad_()
    direct=((xi@a-yi).square().mean(1)*wi).sum()/wi.sum()
    compact=mse(stats(x[take],ys[take],w[take]),a)
    gd,=torch.autograd.grad(direct,a); gc,=torch.autograd.grad(compact,a)
    torch.testing.assert_close(gd,gc,rtol=1.e-9,atol=1.e-11)
    torch.testing.assert_close(direct,compact,rtol=1.e-10,atol=1.e-12)
    return dict(net_linear=weights[0],net_hidden=weights[1],net_output=weights[2],net_scale=scale),dict(
        epochs=len(history),selected=selected,stale=stale,stop="patience" if stale>=100 else "cap",
        direct_gradient_max_error=float((gd-gc).abs().max()),direct_loss_error=float((direct-compact).detach().abs()),
        curve=pin(curve),weights=pin(folder/"checkpoint_best.pt"))


def prepare(clock,manifest_ref,folder):
    mpath=checked(manifest_ref); m=json.loads(mpath.read_bytes())
    if m["clock"]!=clock: raise ValueError("forecast clock mismatch")
    src=dict(m["sources"])
    if not Path(src["daily"]["path"]).is_file() or sha256_file(src["daily"]["path"])!=src["daily"]["sha256"]:
        sha=src["daily"]["sha256"]
        src["daily"]={"path":str(Path.cwd()/"data_tw_index_futures/training_prepared/opportunity_books_fold14_20261211_v1/sources"/(sha+".parquet")),"sha256":sha}
    for ref in src.values(): checked(ref)
    for release in m["training"]:
        if release["last_new_label_by"] and release["last_new_label_by"]>=f"{release['forecast_year']}-01-01":
            raise ValueError("noncausal auxiliary training")
    calendar=np.load(src["calendar"]["path"],allow_pickle=False).astype("datetime64[D]")
    values=np.load(checked(dict(path=str(mpath.parent/"forecasts.npy"),sha256=m["forecasts_sha256"])),mmap_mode="r")
    if str(calendar[-1])!="2026-09-24" or len(calendar)!=values.shape[0]:
        raise ValueError("wrong registered Fold 14 axis")
    start=time.perf_counter()
    frame=examples(calendar,src,clock,complete_labels_only=True)
    day=frame.i.to_numpy(dtype=np.int64); slot=frame.slot.to_numpy(dtype=np.int64)
    years=calendar.astype("datetime64[Y]").astype(int)+1970
    # Both legs of a label stay in the same year, including deletion fits.
    use=day+1<len(calendar)
    use &= years[day]==years[np.minimum(day+1,len(years)-1)]
    frame=frame.loc[use];day=day[use];slot=slot[use]
    quot=frame[["fill","mark","next_fill"]].to_numpy(np.float64)
    with np.errstate(divide="ignore",invalid="ignore"):
        raw=100*np.diff(np.log(np.where(quot>0,quot,np.nan)),axis=1)
    x,y,w,down,year,idx=observations(values[day,slot],raw,day,years)
    role=np.where(year<2025,0,np.where(year==2025,1,2))
    before=role==0
    setup_s=time.perf_counter()-start; start=time.perf_counter()
    model=fit(x[before],y[before],w[before],down[before],year[before])
    closed_form_s=time.perf_counter()-start;start=time.perf_counter()
    net,record=net_training(x,y[:,[0,5,6]],w,role,folder/"fold_14")
    model.update(net)
    out=folder/"conditional_weights.npz";tmp=out.with_suffix(".pending")
    with tmp.open("wb") as f:np.savez(f,**model)
    os.replace(tmp,out)
    periods={tag:dict(rows=int((role==i).sum()),days=len(np.unique(idx[role==i])),
                      first=str(calendar[idx[role==i].min()]),last_origin=str(calendar[idx[role==i].max()]),
                      last_label=str(calendar[idx[role==i].max()+1])) for i,tag in enumerate(("train","validation","historical_test"))}
    return dict(clock=clock,manifest=manifest_ref,weights=pin(out),source=src,forecast_sha256=m["forecasts_sha256"],
        periods=periods,closed_form_stationarity=float(model["regularized_gradient_max"]),neural=record,
        input_s=setup_s,closed_form_s=closed_form_s,path_net_and_reports_s=time.perf_counter()-start)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-request",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    parent=json.loads(args.source_request.read_bytes()); torch.set_num_threads(1)
    args.output.mkdir(parents=True,exist_ok=True)
    with (args.output/"fit.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        publish(args,parent)


def publish(args,parent):
    receipt=args.output/"fit.json"
    if receipt.exists():
        prior=json.loads(receipt.read_bytes())
        if prior["source_request"]!=pin(args.source_request) or prior["implementation"]!=implementation():
            raise ValueError("incompatible empirical fit")
        for rec in prior["clocks"].values():
            checked(rec["weights"]);checked(rec["neural"]["weights"]);checked(rec["neural"]["curve"])
        return
    clocks={c:prepare(c,parent["forecasters"][c]["manifest"],args.output/c) for c in ("0845","0900")}
    atomic_write_json(receipt,dict(contract="tw_futures_conditional_book_fold14_v1",fold=14,
        source_request=pin(args.source_request),implementation=implementation(),clocks=clocks))


def implementation():
    import inspect
    from stockagent.models import futures_conditional_book
    return {p.name:sha256_file(p) for p in (Path(__file__),Path(futures_conditional_book.__file__),
                                              Path(inspect.getfile(examples)))}


if __name__=="__main__":main()
