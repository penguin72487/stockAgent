"""Extract dated native inputs and direction-specific executable opportunity labels."""
import argparse
import json
from pathlib import Path
import os
import time

import numpy as np
import polars as pl

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data import tw_futures_margin as margin

FEATURES = ("prior_return","volume","volume_change","open_interest","interest_change","spread_volume",
            "bid_ask","tenor","tenor_rank","month_sin","month_cos","weekly","stock","etf","domestic_index",
            "foreign_index","small_contract","initial_margin","margin_fraction","maintenance_fraction",
            "prior_rms","prior_return_presence","open_change","open_present","session_open","reference_age",
            "past_window_print_fraction","past_window_source_coverage")


def native_features(v, history, coverage):
    """Only decision features and outcomes known strictly before this row."""
    f=v.T
    x=np.column_stack((f[1]*20,f[2]/10,f[3]/4,f[4]/10,f[5]/5,f[6]/10,f[7]*20,f[8]/5,
        f[9],f[10],f[11],f[13],f[14],f[15],f[16],f[17],f[20],
        np.log1p(np.maximum(f[22],0))/12,f[23]*4,f[24],f[25]*15,f[26],f[27]*20,f[28],f[29],f[30]/4,
        history,coverage))
    if not np.isfinite(x).all():raise ValueError("nonfinite features on a visible contract")
    return x.clip(-8,8).astype("f2")


def one_lot_outcomes(a,b,st,following,continuity,carry_allowed,prior_initial):
    """Score independent one-lot attempts. A blocked exit stays an outstanding position."""
    n=len(st)
    entered=np.full((n,2),np.nan,dtype="f4")
    closed=np.full_like(entered,np.nan);net=np.full_like(entered,np.nan)
    for j in (0,1):
        side=1 if j==0 else -1
        buy_sell=margin.CAN_BUY if j==0 else margin.CAN_SELL
        exit_side=margin.CAN_SELL if j==0 else margin.CAN_BUY
        # A daily-only bar or quarantined clock cannot certify a missed order.
        entered[st==1,j]=0
        sound=(st==2)&(a[:,3]>0)&(a[:,4]>0)&(a[:,margin.INITIAL]>0)&(prior_initial>0)
        limits=(a[:,margin.POSITION_LIMIT]>=a[:,margin.POSITION_UNIT]) & (
            (a[:,margin.SECOND_POSITION_UNIT]<=0) | (a[:,margin.SECOND_POSITION_LIMIT]>=a[:,margin.SECOND_POSITION_UNIT]))
        can_open=(a[:,1]>.5)&(a[:,8]>=1)&(a[:,buy_sell]>.5)&limits
        entered[sound,j]=can_open[sound].astype("f4")
        observable=(entered[:,j]==1)&continuity&carry_allowed&(a[:,2]<.5)&(prior_initial>0)
        closed[observable&(following==1),j]=0
        exit_known=observable&(following==2)&(b[:,3]>0)&(b[:,4]>0)
        can_exit=(b[:,1]>.5)&(b[:,8]>=1)&(b[:,exit_side]>.5)
        closed[exit_known,j]=can_exit[exit_known].astype("f4")
        completed=(closed[:,j]==1)
        costs=a[:,5]+a[:,6]+b[:,5]+b[:,6]
        ok=completed & np.isfinite(costs)&(costs>=0)
        net[ok,j]=100*(side*(b[ok,3]-a[ok,3])-costs[ok])/prior_initial[ok]
    return entered,closed,net


def extract(snapshot,entries,output,clock):
    started=time.perf_counter()
    spec=json.loads(snapshot.read_bytes());root=Path(spec["root"])
    proof=root/"manifest.json"
    if spec["clock"]!=clock or sha256_file(proof)!=spec["manifest_sha256"]:
        raise ValueError("clock snapshot identity mismatch")
    meta=json.loads(proof.read_bytes());receipt={}
    def load(name):
        p=root/(name+".npy");digest=sha256_file(p)
        if digest!=meta["arrays"][name]["sha256"]:raise ValueError(f"changed snapshot array: {name}")
        receipt[name]=digest
        return np.load(p,mmap_mode="r",allow_pickle=False)
    days=load("dates").astype("datetime64[D]");ac=load("account_dates").astype("datetime64[D]")
    mask=load("candidate_mask");f=load("candidate_features");tape=load("integer_execution")
    hold=load("can_hold_overnight_mask");carry_bad=load("carry_valuation_quarantine_mask")
    end_bad=load("expiry_settlement_quarantine_mask")
    if mask.shape!=(3850,2816) or f.shape!=(*mask.shape,31) or tape.shape!=(*mask.shape,38):
        raise ValueError("one-lot source dimensions changed")
    D,S=mask.shape
    table=(pl.scan_parquet(entries).select("date","physical_contract",
          pl.col("symbol").str.strip_prefix("TAIFEX_SLOT_").cast(pl.Int32).sub(1).alias("slot"),
          pl.when((pl.col("status")=="observed_minute")&(pl.col("entry_quote")>0)&(pl.col("entry_volume")>0)&
                  (pl.col("source_file_sha256").str.len_chars()==64)).then(2)
          .when(pl.col("status")=="verified_no_window_trade").then(1).otherwise(0).alias("status"))
          .collect())
    dated=table["date"].to_numpy().astype("datetime64[D]")
    within=np.isin(dated,days)
    outside=int((~within).sum())
    table=table.filter(pl.Series(within));rows=np.searchsorted(days,dated[within]);slots=table["slot"].to_numpy()
    if not np.array_equal(days[rows],dated[within]) or min(slots)<0 or max(slots)>=S:
        raise ValueError("foreign clock keys")
    keys=rows.astype("i8")*S+slots
    if len(np.unique(keys))!=len(keys):raise ValueError("duplicate decision slot")
    phys=np.full((D,S),-1,dtype="i4");status=np.zeros((D,S),dtype="i1")
    _,physical_codes=np.unique(table["physical_contract"].to_numpy(),return_inverse=True)
    phys[rows,slots]=physical_codes;status[rows,slots]=table["status"].to_numpy()
    del table,rows,slots,keys,physical_codes
    row,slot=np.nonzero(mask);N=len(row)
    x=np.empty((N,len(FEATURES)),dtype="f2")
    en=np.full((N,2),np.nan,dtype="f4");ex=en.copy();gain=en.copy()
    begin=np.searchsorted(row,np.arange(D+1))
    account_index=np.searchsorted(ac,days)
    if not np.array_equal(ac[account_index],days):raise ValueError("decision/account alignment")
    for d in range(D):
        lo,hi=begin[d:d+2];ids=slot[lo:hi]
        if not len(ids):continue
        v=np.asarray(f[d,ids]);prior=phys[max(0,d-32):d,ids]
        known=status[max(0,d-32):d,ids]
        same=(prior>=0)&(prior==phys[d,ids])
        tracked=((known>0)&same).sum(0)
        rate=np.divide(((known==2)&same).sum(0),np.maximum(tracked,1))
        x[lo:hi]=native_features(v,rate,tracked/32)
        if d+1==D:continue
        a=np.asarray(tape[d,ids]);b=np.asarray(tape[d+1,ids])
        same_key=(phys[d,ids]>=0)&(phys[d,ids]==phys[d+1,ids])&(account_index[d+1]==account_index[d]+1)
        # Across the boundary the exact holder must map into the same physical lane unchanged.
        ordinary=(b[:,margin.CARRY_SOURCE_SLOT]==ids+1)&(b[:,margin.CARRY_QUANTITY_NUMERATOR]==1)&(
            b[:,margin.CARRY_QUANTITY_DENOMINATOR]==1)&(b[:,margin.CARRY_CASH]==0)
        en[lo:hi],ex[lo:hi],gain[lo:hi]=one_lot_outcomes(a,b,status[d,ids],status[d+1,ids],
            same_key&ordinary,hold[d,ids]&~carry_bad[d,ids]&~end_bad[d,ids],v[:,22])
    output.mkdir(parents=True,exist_ok=True)
    output_file=output/"action-rows.npz"
    meta_file=output/"action-rows.json"
    if meta_file.exists():raise FileExistsError(f"signed row set already exists: {meta_file}")
    with (output/"rows.pending").open("wb") as out:
        np.savez_compressed(out,x=x,row=row.astype("i2"),slot=slot.astype("i2"),entered=en,closed=ex,
                            net=gain,days=days)
    os.replace(output/"rows.pending",output_file)
    doc=dict(contract="physical_one_lot_adjacent_decision_net_margin_pct_v1",clock=clock,rows=N,
        max_lanes=int(np.diff(begin).max()),range=list(map(str,days[[0,-1]])),features=FEATURES,
        snapshot_sha256=sha256_file(proof),entries_sha256=sha256_file(entries),arrays=receipt,
        rows_sha256=sha256_file(output_file),known_entry=np.isfinite(en).sum(0).tolist(),
        filled=np.nansum(en,0).astype(int).tolist(),known_exit=np.isfinite(ex).sum(0).tolist(),
        roundtrips=np.isfinite(gain).sum(0).tolist(),outside_decision_calendar=outside,secs=time.perf_counter()-started)
    atomic_write_json(meta_file,doc);print(json.dumps(doc,default=int))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    for name in ("snapshot","entries","output"):p.add_argument("--"+name,type=Path,required=True)
    p.add_argument("--clock",choices=["0845","0900"],required=True)
    a=p.parse_args();extract(a.snapshot,a.entries,a.output,a.clock)
