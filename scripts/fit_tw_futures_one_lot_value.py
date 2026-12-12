"""Fit and cache prequential long, short and outstanding-exit opportunity estimates."""
import argparse
import json
from pathlib import Path
import time

import numpy as np
import pandas as pd
import torch
from torch.nn import functional as F

from downloader.artifact_io import atomic_write_json,sha256_file
from stockagent.data.futures_one_lot_value import CONTRACT,NATIVE_WIDTH,FORECAST_WIDTH
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.tw_stock_context_futures_portfolio import fixed_futures_slot_symbols
from stockagent.models.futures_one_lot_value import OneLotForecaster


def fit(root):
    receipt=root/"action-rows.json";meta=json.loads(receipt.read_bytes())
    data=root/"action-rows.npz"
    if sha256_file(data)!=meta["rows_sha256"]:raise ValueError("physical opportunity rows changed")
    if (root/"manifest.json").exists():raise FileExistsError("use the existing pinned one-lot dataset")
    if not torch.cuda.is_available():raise RuntimeError("CUDA required")
    start=time.perf_counter();torch.manual_seed(914)
    with np.load(data,allow_pickle=False) as a:
        x,row,slot,days=a["x"],a["row"].astype("i4"),a["slot"].astype("i4"),a["days"].astype("datetime64[D]")
        y=np.concatenate((a["entered"],a["closed"],a["net"]),-1)
    if len(row)!=meta["rows"] or not len(row) or x.shape!=(len(row),NATIVE_WIDTH):
        raise ValueError("invalid native features")
    key=row.astype("i8")*2816+slot
    if (np.diff(key)<=0).any() or row.min()<0 or row.max()>=len(days) or slot.min()<0 or slot.max()>=2816:
        raise ValueError("unsorted or duplicated physical lanes")
    date_year=pd.DatetimeIndex(days).year.to_numpy();origin=date_year[row]
    device=torch.device("cuda");X=torch.from_numpy(x).to(device=device,dtype=torch.float32)
    Y=torch.from_numpy(np.nan_to_num(y)).to(device);M=torch.from_numpy(np.isfinite(y)).to(device)
    model=OneLotForecaster().to(device)
    opt=torch.optim.AdamW(model.parameters(),lr=.0015,weight_decay=.001,fused=True,capturable=True)
    estimates=np.zeros((len(row),FORECAST_WIDTH),dtype="f2")
    graph=None;static=None;full=0;replays=0;trace=[]
    def update(ix):
        opt.zero_grad(set_to_none=False)
        logit,mean,risk=model(X[ix])
        truth,valid=Y[ix],M[ix]
        event=F.binary_cross_entropy_with_logits(logit,truth[:,:4],reduction="none")
        z=(truth[:,4:]-mean)/risk
        reward=risk.log()+1.5*torch.log1p(.5*z.square())
        loss=(torch.cat((event,reward),-1)*valid).sum(0)/valid.sum(0).clamp_min(1)
        loss.sum().backward();opt.step()
    def block_stats(pred,yr):
        ids=origin==yr;result={}
        for s,name in enumerate(("long","short")):
            entered,closed,net=y[ids,s],y[ids,2+s],y[ids,4+s]
            pe,px=pred[:,s],pred[:,s+2];known=np.isfinite(entered);exam=np.isfinite(closed);pairs=np.isfinite(net)
            eff=pe*(px*pred[:,s+4]/np.maximum(.25,pred[:,s+6])-(1-px)*.5)
            good=pd.DataFrame({"r":row[ids][pairs],"score":eff[pairs],"net":net[pairs]})
            ranks=good.groupby("r")[["score","net"]].rank()
            ranks-=ranks.groupby(good.r).transform("mean")
            denom=np.sqrt((ranks.score**2).groupby(good.r).sum()*(ranks.net**2).groupby(good.r).sum())
            ic=((ranks.score*ranks.net).groupby(good.r).sum()/denom).where(good.groupby("r").size()>=5).dropna()
            result[name]=dict(entry_labels=int(known.sum()),observed_entry_rate=float(entered[known].mean()),
                entry_brier=float(np.mean((pe[known]-entered[known])**2)),exit_labels=int(exam.sum()),
                observed_exit_rate=float(closed[exam].mean()),exit_brier=float(np.mean((px[exam]-closed[exam])**2)),
                completed_pairs=int(pairs.sum()),ic_days=len(ic),net_margin_rank_ic=float(ic.mean()) if len(ic) else None)
        return result
    diagnostics={}
    for yr in np.unique(date_year):
        assigned=np.flatnonzero(origin==yr)
        cutoff=np.searchsorted(date_year,yr)
        fit_rows=np.flatnonzero((origin==yr-1)&(row+1<cutoff)&np.isfinite(y).any(1)) if yr<=2025 else np.empty(0,"i8")
        if len(fit_rows):
            pool=torch.from_numpy(fit_rows).to(device)
            for _ in range(3):
                for idx in pool[torch.randperm(len(pool),device=device)].split(2048):
                    if idx.numel()!=2048 or full<3:
                        full+=int(idx.numel()==2048);update(idx);continue
                    if graph is None:
                        static=idx.clone();graph=torch.cuda.CUDAGraph()
                        with torch.cuda.graph(graph):update(static)
                    else:static.copy_(idx)
                    graph.replay();replays+=1
        if yr>date_year[0] and len(assigned):
            lo,hi=int(assigned[0]),int(assigned[-1])+1
            with torch.no_grad():
                for i in range(lo,hi,32768):
                    end=min(hi,i+32768);logit,mu,risk=model(X[i:end])
                    estimates[i:end,:8]=torch.cat((logit.sigmoid(),mu,risk),-1).cpu().numpy()
                estimates[lo:hi,8]=1
            if yr>=2025:diagnostics[str(yr)]=block_stats(estimates[lo:hi].astype("f4"),yr)
        trace.append(dict(forecast_year=int(yr),new_rows=len(fit_rows),
            latest_label_date=None if not len(fit_rows) else str(days[row[fit_rows].max()+1])))
    if not np.isfinite(estimates).all():raise ValueError("nonfinite one-lot values")
    D=len(days);S=2816;K=meta["max_lanes"];offset=np.searchsorted(row,np.arange(D+1))
    pos=np.arange(len(row))-offset[row]
    lanes=np.full((D,K),S,dtype="i2");lanes[row,pos]=slot
    vals=np.lib.format.open_memmap(root/"values.pending",mode="w+",dtype="f2",shape=(D,K,NATIVE_WIDTH+FORECAST_WIDTH))
    vals[row,pos,:NATIVE_WIDTH]=x;vals[row,pos,NATIVE_WIDTH:]=estimates;vals.flush();del vals
    (root/"values.pending").replace(root/"values.npy");np.save(root/"slots.npy",lanes,allow_pickle=False)
    torch.save(dict(state_dict=model.cpu().state_dict(),features=meta["features"],through="2024-12-31"),root/"one-lot-forecaster.pt")
    m=dict(contract=CONTRACT,clock=meta["clock"],native_width=NATIVE_WIDTH,forecast_width=FORECAST_WIDTH,
        days=D,lanes=K,source_rows=len(row),date_sha256=axis_hash(days),slot_sha256=axis_hash(fixed_futures_slot_symbols(S)),
        snapshot_sha256=meta["snapshot_sha256"],entries_sha256=meta["entries_sha256"],
        decision_source={name:meta["arrays"][name] for name in ("candidate_features","candidate_mask")},
        row_receipt_sha256=sha256_file(receipt),arrays={name:sha256_file(root/(name+".npy")) for name in ("slots","values")},
        forecaster_sha256=sha256_file(root/"one-lot-forecaster.pt"),calibration=trace,seed=914,
        input="prior native contract data and last 32 sessions; no cash stock values; prediction before same-year training",
        labels="side-specific attempted new position, ability to leave at next decision, percentage fee-net return on prior margin on closed ordinary same-contract lots")
    atomic_write_json(root/"diagnostics.json",dict(clock=m["clock"],metrics=diagnostics,seconds=time.perf_counter()-start,
        device=torch.cuda.get_device_name(),torch=str(torch.__version__),optimizer_graphs=int(graph is not None),replays=replays))
    atomic_write_json(root/"manifest.json",m)
    print(meta["clock"],len(x),K,diagnostics)


if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("folder",type=Path)
    fit(parser.parse_args().folder)
