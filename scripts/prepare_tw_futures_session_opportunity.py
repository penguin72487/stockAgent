"""Fit chronological session forecasts on genuine marks and executable clock prints."""

from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import json
from pathlib import Path
import time

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import torch

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.tw_futures_horizon import CHANNELS, CONTRACT, load_values
from stockagent.data.tw_stock_context_futures_portfolio import fixed_futures_slot_symbols
from stockagent.models.futures_horizon_policy import SessionReturnForecaster

FEATURES = ("prior_intraday", "prior_close_change", "prior_five_print_change", "prior_range",
            "prior_close_vs_settle", "prior_volume", "prior_interest", "prior_history",
            "public_open_vs_prior_mark", "public_open_available", "public_open_from_this_session",
            "days_to_end_of_listed_month", "weekday_sin", "weekday_cos")
TARGETS = ("entry_to_settlement", "settlement_to_next_entry")


def bind(path):
    return dict(path=str(Path(path).resolve()), sha256=sha256_file(path))


def examples(days, sources, clock, *, complete_labels_only=False):
    db = duckdb.connect()
    db.execute("set threads=5")
    db.execute("set memory_limit='4GB'")
    db.register("calendar", pa.table({"date": days, "i": np.arange(len(days), dtype=np.int32)}))
    for name in ("opening", "entries", "daily"):
        db.read_parquet(str(sources[name]["path"])).create_view(name)
    db.execute("""
        create temp table roster as select c.i,o.date,o.symbol,o.physical_contract id,
        cast(substr(o.symbol,13) as int)-1 as slot,split_part(o.physical_contract,':',1) p,
        split_part(split_part(o.physical_contract,':',2),'@',1) expiry_month,
        last_day(strptime(substr(split_part(split_part(o.physical_contract,':',2),'@',1),1,6),'%Y%m')) delivery_month_end,
        case when o.opening_reference_available=1 then o.reference_quote end opening_quote,
        o.opening_reference_is_session_open is_open from opening o join calendar c using(date)
    """)
    bad_clock = db.execute("""
        select count(*) from opening where strftime(decision_ts,'%H%M')<>? or
        cast(decision_ts as date)<>date or (opening_reference_available=1 and
        (not coalesce(reference_quote>0 and reference_trade_ts<=reference_available_by and
         reference_available_by<=decision_ts and length(reference_source_sha256)=64,false)))
    """, [clock]).fetchone()[0]
    duplicated = db.execute("select count(*)-count(distinct(i,slot)) from roster").fetchone()[0]
    if bad_clock or duplicated:
        raise ValueError(f"invalid clock or duplicate physical lane: {bad_clock,duplicated}")
    history_columns = ("d.close,d.settlement" if complete_labels_only else
        "d.open,d.close,d.settlement,d.high,d.low,d.volume,d.open_interest,"
        "lag(d.close) over w as close1, lag(d.close,5) over w as close5")
    db.execute(f"""
        create temp table history as
        select r.i,r.slot,r.id,{history_columns}
        from roster r join daily d on d.date=r.date and d.product=r.p and d.contract=r.expiry_month
        where d.session='一般' and d.volume>0 and d.close>0
        window w as(partition by r.id order by r.i)
    """)
    if db.execute("select count(*)-count(distinct(i,slot)) from history").fetchone()[0]:
        raise ValueError("multiple regular-session marks for one physical contract")
    db.execute("""
        create temp table fills as select c.i,e.physical_contract id,e.symbol,e.entry_quote fill
        from entries e join calendar c using(date) where status='observed_minute'
        and entry_volume>0 and entry_quote>0 and length(source_file_sha256)=64
    """)
    if db.execute("select count(*)-count(distinct(i,id)) from fills").fetchone()[0]:
        raise ValueError("duplicate executable print")
    features = ("" if complete_labels_only else
        "date_diff('day',c.date,y.delivery_month_end) as remaining,"
        "h.open,h.close,h.high,h.low,h.settlement,h.volume,h.open_interest,h.close1,h.close5,t.opening_quote,t.is_open,")
    label_join = "inner join" if complete_labels_only else "left join"
    mark_constraint = "and m.settlement>0" if complete_labels_only else ""
    frame = db.execute(f"""
        select c.i,y.slot, {features} f.fill,m.settlement as mark,n.fill as next_fill
        from roster y join calendar c on c.i=y.i+1 and c.date<=y.delivery_month_end
        left join history h on h.i=y.i and h.slot=y.slot
        left join roster t on t.i=c.i and t.slot=y.slot
        {label_join} history m on m.i=c.i and m.id=y.id
        {label_join} fills f on f.i=c.i and f.id=y.id and f.symbol=y.symbol
        {label_join} fills n on n.i=c.i+1 and n.id=y.id
        where (t.id is null or t.id=y.id) and (h.close>0 or t.opening_quote>0) {mark_constraint} order by c.i,y.slot
    """).df()
    db.close()
    return frame


def log_ratio(a, b):
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.log(a.where(a > 0) / b.where(b > 0))


def features(frame, days):
    f = frame
    raw = (log_ratio(f.close, f.open), log_ratio(f.close, f.close1), log_ratio(f.close, f.close5),
           log_ratio(f.high, f.low), log_ratio(f.close, f.settlement))
    clock = log_ratio(f.opening_quote, f.close)
    weekday = (days[f.i.to_numpy()].astype(np.int64) + 3) % 7
    x = np.column_stack([*(s.clip(-.25, .25).fillna(0)*20 for s in raw),
                         np.log1p(f.volume.clip(lower=0)).fillna(0)/10,
                         np.log1p(f.open_interest.clip(lower=0)).fillna(0)/10,
                         f.close.notna(), clock.clip(-.25, .25).fillna(0)*20, f.opening_quote.notna(),
                         (f.is_open==1) & f.opening_quote.notna(), np.log1p(f.remaining)/5,
                         np.sin(2*np.pi*weekday/7), np.cos(2*np.pi*weekday/7)]).astype("f4")
    y = np.column_stack([log_ratio(f.mark, f.fill), log_ratio(f.next_fill, f.mark).where(f.fill>0)])*100
    if not np.isfinite(x).all() or np.isinf(y).any():
        raise ValueError("nonfinite input or price ratio")
    # Realized common movements are training targets only. Do not condition a
    # prediction, universe, position size or trading decision on later fills.
    target = pd.DataFrame(y)
    grouped = target.groupby(f.i.to_numpy())
    residual = (target - grouped.transform("median")).where(grouped.transform("count") >= 3)
    return x, residual.to_numpy(dtype="f4"), y


def evaluate(idx, prediction, labels, years, decisions):
    result = {}
    for year in (2025, 2026):
        for channel, name in enumerate(TARGETS):
            valid = (years == year) & np.isfinite(labels[:, channel]) & (prediction[:, channel+2] > 0)
            sample = pd.DataFrame({"day":idx[valid], "score":prediction[valid, channel],
                                   "return":labels[valid, channel]})
            ranks = sample.groupby("day")[["score","return"]].rank()
            ranks -= ranks.groupby(sample.day).transform("mean")
            by = sample.day
            numerator = (ranks.score*ranks["return"]).groupby(by).sum()
            denom = np.sqrt((ranks.score**2).groupby(by).sum()*(ranks["return"]**2).groupby(by).sum())
            ic = (numerator/denom).loc[by.value_counts().reindex(numerator.index)>=5].dropna()
            result[f"{year}/{name}"] = dict(observed_pairs=len(sample), days_with_rank_ic=len(ic),
                 available_decisions=int((pd.DatetimeIndex(decisions).year==year).sum()),
                 daily_mean_rank_ic=None if ic.empty else float(ic.mean()),
                 positive_day_fraction=None if ic.empty else float((ic>0).mean()))
    return result


def fit(x, residual, indices, slots, days, output, seed, capture=False):
    torch.manual_seed(seed)
    model = SessionReturnForecaster(x.shape[1]).cuda()
    optimizer = torch.optim.AdamW(model.parameters(), lr=.0015, weight_decay=.001, fused=True, capturable=capture)
    years = pd.DatetimeIndex(days).year.to_numpy()
    origin_year = years[indices]
    X = torch.from_numpy(x).cuda()
    Y = torch.from_numpy(np.nan_to_num(residual)).cuda()
    M = torch.from_numpy(np.isfinite(residual)).cuda()
    values = np.zeros((len(x),4),dtype="f4")
    log = []
    graph = None
    static_batch = None
    full_steps = graph_steps = 0
    capture_seconds = 0.

    def update(batch):
        optimizer.zero_grad(set_to_none=not capture)
        out = model(X[batch])
        mu, scale = out[:, :2], out[:, 2:]
        dev = (Y[batch] - mu)/scale
        present = M[batch]
        cost = (torch.log(scale) + 1.5*torch.log1p(.5*dev.square()))*present
        (cost.sum(0)/present.sum(0).clamp_min(1)).sum().backward()
        optimizer.step()

    # Predict each calendar year using only outcomes known before Jan 1.
    # In particular purge the final origin of every December for both labels.
    # 2025 validation and 2026 test see identical frozen forecast parameters.
    for yr in np.unique(years):
        selected = np.flatnonzero(origin_year==yr)
        train = np.flatnonzero((origin_year == yr-1) & (indices+1 < np.searchsorted(years,yr))
                               & np.isfinite(residual).any(axis=1)) if yr<=2025 else np.empty(0,dtype=int)
        if len(train):
            pool = torch.from_numpy(train).cuda()
            for _ in range(4):
                for batch in pool[torch.randperm(len(pool),device="cuda")].split(1536):
                    if batch.numel()==1536:
                        full_steps+=1
                    if not capture or batch.numel()!=1536 or full_steps<=3:
                        update(batch)
                        continue
                    if graph is None:
                        begin=time.perf_counter()
                        static_batch=batch.clone()
                        graph=torch.cuda.CUDAGraph()
                        with torch.cuda.graph(graph):
                            update(static_batch)
                        capture_seconds=time.perf_counter()-begin
                    else:
                        static_batch.copy_(batch)
                    graph.replay()
                    graph_steps+=1
        if yr>years[0] and len(selected):
            with torch.no_grad():
                begin, end = selected[[0,-1]]
                values[begin:end+1] = torch.cat([model(b) for b in X[begin:end+1].split(32768)]).cpu().numpy()
        log.append(dict(forecast_year=int(yr),new_train_rows=int(len(train)),
                        last_new_label_by=str(days[indices[train].max()+1]) if len(train) else None))
    if not np.isfinite(values).all():
        raise ValueError("non-finite forecasts")
    # Keep one read-only shared device tensor at runtime; avoid a forecasting
    # network, symbol joins or decompression in repeated portfolio backprop.
    full = np.lib.format.open_memmap(output/"forecasts.pending.npy", mode="w+",dtype="f2",
                                     shape=(len(days),len(fixed_futures_slot_symbols(2816)),4))
    full[indices,slots] = values.astype("f2")
    full.flush()
    del full
    (output/"forecasts.pending.npy").replace(output/"forecasts.npy")
    torch.save(dict(features=FEATURES, seed=seed, state_dict=model.cpu().state_dict()),output/"forecaster.pt")
    return values, log, dict(capture=capture,full_steps=full_steps,replays=graph_steps,
                             captures=int(graph is not None),capture_seconds=capture_seconds)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("clock", "days", "clock-dir", "daily", "snapshot", "output"):
        parser.add_argument("--"+key, required=True)
    parser.add_argument("--cuda-graph",action="store_true",help="Reuse one GPU graph for full optimizer batches")
    args = parser.parse_args()
    if args.clock not in ("0845","0900") or not torch.cuda.is_available():
        raise RuntimeError("use a supported decision clock and CUDA")
    out=Path(args.output);out.mkdir(parents=True,exist_ok=True)
    with (out/"build.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        prepare(args,out)


def prepare(args,out):
    t0=time.perf_counter()
    src=Path(args.clock_dir)
    sources={k:bind(p) for k,p in (("entries",src/"entries.parquet"),("opening",src/"opening_reference.parquet"),
                                    ("daily",args.daily),("calendar",args.days),("snapshot",args.snapshot))}
    receipt=out/"manifest.json"
    if receipt.exists():
        sealed=json.loads(receipt.read_bytes())
        if (sealed.get("sources")!=sources or sealed.get("clock")!=args.clock
                or sha256_file(out/"forecaster.pt")!=sealed.get("forecaster_sha256")):
            raise ValueError("existing session forecasts belong to a different build; select a new output")
        load_values(receipt,sha256_file(receipt),2816)
        print(json.dumps(dict(reused=True,receipt_sha256=sha256_file(receipt),
                              diagnostics=json.loads((out/"diagnostics.json").read_bytes())["metrics"])))
        return
    snapshot=json.loads(Path(args.snapshot).read_bytes())
    days=np.load(args.days,allow_pickle=False).astype("datetime64[D]")
    if (len(days)!=3850 or len(np.unique(days))!=len(days) or not (days[1:]>days[:-1]).all()
            or snapshot["clock"]!=args.clock or snapshot["stock_decisions"]!=len(days)):
        raise ValueError("fold 14 calendar or snapshot changed")
    frame=examples(days,sources,args.clock); after_joins=time.perf_counter()
    x,y,observed=features(frame,days)
    idx,slots=frame.i.to_numpy(),frame.slot.to_numpy()
    if slots.min()<0 or slots.max()>=2816:
        raise ValueError("unsupported action lane")
    values,log,engine=fit(x,y,idx,slots,days,out,42,capture=args.cuda_graph)
    after_fit=time.perf_counter()
    validity=evaluate(idx, values.astype("f2").astype("f4"), observed, pd.DatetimeIndex(days[idx]).year.to_numpy(), days)
    manifest=dict(contract=CONTRACT,channels=CHANNELS,clock=args.clock,days=len(days),features=FEATURES,
         date_sha256=axis_hash(days),slot_sha256=axis_hash(fixed_futures_slot_symbols(2816)),sources=sources,
         snapshot_sha256=snapshot["manifest_sha256"],forecasts_sha256=sha256_file(out/"forecasts.npy"),
         forecaster_sha256=sha256_file(out/"forecaster.pt"),calendar_range=list(map(str,days[[0,-1]])),
         training=log, training_engine=engine, trainable_pairs=np.isfinite(y).sum(0).tolist(),prediction_rows=int((values[:,2]>0).sum()),
         split="prequential through 2024, frozen parameters for 2025 validation and 2026 test",
         source_code={p.name:sha256_file(p) for p in (Path(__file__),Path(__file__).resolve().parents[1]/
                     "stockagent/models/futures_horizon_policy.py")})
    atomic_write_json(out/"diagnostics.json",dict(clock=args.clock,device=torch.cuda.get_device_name(),torch=torch.__version__,
        generated_at=dt.datetime.now(dt.timezone.utc).isoformat(),metrics=validity,features_rows=len(x),
        seconds=dict(source_and_joins=after_joins-t0,features_fit_write=after_fit-after_joins,total=time.perf_counter()-t0)))
    atomic_write_json(receipt,manifest)
    print(json.dumps(validity))


if __name__=="__main__":
    main()
