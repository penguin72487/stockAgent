"""Finite-policy search with identical pre-decision inputs and the signed integer TAIFEX ledger.

No market forecasts, neural weights or test labels are inputs. Run 'select'
first. 'confirm' requires an immutable decision receipt and cannot change it.
"""
from __future__ import annotations

import argparse
import itertools
import hashlib
import json
import signal
import time
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import torch

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.backtest.tw_futures_account_calendar import run_futures_account_calendar_torch
from stockagent.data.tw_futures_account_calendar import _calendar_from_nodes
from stockagent.data.tw_stock_context_futures_portfolio import TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS
from stockagent.models.decision_control import rebalance
from stockagent.storage_layout import admit_output

MARGIN = len(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS)
COLS = (1, 5, MARGIN, MARGIN + 3, MARGIN + 4)
YEARS = range(2019, 2026)


def read(path):
    return json.loads(path.read_bytes())


def load_source(receipt, clock, *, verify):
    snap = read(receipt)
    folder = Path(snap["root"])
    if (sha256_file(folder/"manifest.json") != snap["manifest_sha256"]
            or snap["clock"] != clock or snap["fold"] != 14
            or not all(snap[key] for key in ("exact_eligibility_filter", "exact_physical_tape", "causal_policy_inputs"))
            or snap["initial_capital_twd"] != 10_000_000):
        raise ValueError("incorrect eligibility or account source")
    manifest = read(folder/"manifest.json")
    clock_spec = manifest['metadata']['decision_clock_contract']
    if (clock_spec["decision_time"].replace(":","") != clock or clock_spec["latency_minutes"] < 1
            or not manifest["metadata"]["require_prior_capacity"]
            or manifest["input_identity"] != snap["input_identity"]):
        raise ValueError("incorrect clock")
    data={}
    for name in ("dates","account_dates","account_only_mask","account_only_integer_execution",
                 "candidate_features","candidate_mask","integer_execution"):
        p=folder/(name+".npy")
        entry=manifest["arrays"][name]
        if p.stat().st_size!=entry["size"] or (verify and sha256_file(p)!=entry["sha256"]):
            raise ValueError(f"unverified {name}")
        a=np.load(p, mmap_mode="r",allow_pickle=False)
        if list(a.shape)!=entry["shape"] or a.dtype!=np.dtype(entry["dtype"]):
            raise ValueError(name)
        data[name]=a
    if len(data["dates"])!=3850 or len(data["account_dates"])!=3856:
        raise ValueError("inconsistent active coverage")
    return data


def year_block(data, year):
    if year not in YEARS:
        raise ValueError("outside locked calendar")
    days=data['dates'].astype('datetime64[D]')
    account=data['account_dates'].astype('datetime64[D]')
    events=data['account_only_mask'].astype(bool)
    def section(d):
        lo,hi=np.searchsorted(d,np.array([f'{year}-01-01',f'{year+1}-01-01'],dtype='datetime64[D]'))
        return slice(lo,hi)
    t,a,u=section(days),section(account),section(account[events])
    calendar=_calendar_from_nodes(account[a],days[t],events[a])
    if events[a][0] or events[a][-1] or not np.all(days[t][1:]>days[t][:-1]):
        raise ValueError('cannot reset across an obligation or duplicate date')
    # Only known, lagged fields are exposed. Current VWAP and capacity stay in the ledger.
    f=torch.from_numpy(np.take(data["candidate_features"][t],COLS,axis=2))
    mask=torch.tensor(data['candidate_mask'][t],dtype=torch.bool)
    f=f.masked_fill(~mask[...,None],0.)
    if not torch.isfinite(f).all() or (mask & (f[...,2]<=0)).any():
        raise ValueError("nonfinite input or unknown initial margin")
    return calendar, f, mask, torch.tensor(data["integer_execution"][t]), torch.tensor(data["account_only_integer_execution"][u])


def policy(f,mask,arm,sign,budget):
    """Return a full margin request per slot. Zero votes never get capital."""
    if f.shape!=(*mask.shape,5):
        raise ValueError("prior fields")
    r,oi,im,rms,observed=f.unbind(-1)
    eligible=mask & (observed>0) & (rms>0) & (im>0)
    active=eligible.sum(1,keepdim=True).clamp_min(1)
    x=r.masked_fill(~eligible,0.)
    prior=x.sum(1,keepdim=True)/active
    sigma=rms.clamp_min(.005)
    if arm=="constant":
        s=torch.ones_like(x)
    elif arm=="bit":
        s=x.sign()
    elif arm=="magnitude":
        s=(x/sigma).clamp(-3,3)
    elif arm=="relative_bit":
        s=(x-prior).sign()
    elif arm in ("relative","relative_hold","interaction"):
        s=((x-prior)/sigma).clamp(-3,3)
        if arm=="interaction":
            s=s*torch.tanh(oi)
    else:
        raise ValueError(arm)
    s=s.masked_fill(~eligible,0.)
    score=s*s.abs()
    denom=score.abs().sum(1,keepdim=True).clamp_min(1.e-8)
    # Keep the same reserve for all arms. The carry arm may retain part of
    # that reserve, but never request a larger opening from an empty book.
    target=sign*(budget/1.2)*score/denom
    if arm=="relative_hold":
        # Partial sell deferral within 20% of the requested size.
        radius=target.abs()*.2
        center=target+target.sign()*radius
        cap=target.abs()*1.2
        flat=rebalance(center,radius,torch.zeros_like(target),cap)
        return torch.stack((flat,eligible.float(),im,cap,center,radius),-1)
    return target


def digest(a):
    return hashlib.sha256(np.ascontiguousarray(a).view('u1')).hexdigest()


@torch.inference_mode()
def replay(block, arm, params, capital):
    calendar,f,mask,tape,events=block
    actions=policy(f,mask,arm,*params)
    result=run_futures_account_calendar_torch(calendar,actions,tape,events,
        initial_capital=capital,return_weights_history=True,return_margin_audit=False)
    book=result.account_ledger
    logs=result.decision_log_returns.double().numpy()
    alive=bool(book.final_alive.item())
    if not alive or not np.isfinite(logs).all():
        # Never revive a failed account, drop its dates or optimize a clipped score.
        raise ArithmeticError(f"absorbing failure {arm} {params}")
    holdings=book.contract_quantities_history.cpu().numpy()
    level=actions[...,0] if actions.ndim==3 else actions
    active=(mask & (f[...,4]>0) & (f[...,3]>0)).sum(1).clamp_min(1)
    stress=(f[...,0].abs().masked_fill(~mask,0.).sum(1)/active).numpy()
    audit=dict(n=len(logs),calendar_days=len(calendar.dates),active_slots=int(mask.sum()),
               volume=float(book.turnovers.double().sum()),holding_days=int((holdings!=0).any(1).sum()),
               nonzero_targets=int((level!=0).sum()),actions=digest(actions.numpy()),lots=digest(holdings),
               profit=float(book.final_equity_scale.item()-1.),log_sum=float(logs.sum()),
               terminal_lots=int(np.abs(holdings[-1]).sum()),alive=alive)
    return audit,logs,stress


def score(records):
    return 1.e4*sum(r["log_sum"] for r in records)/sum(r["n"] for r in records)


def choose(scores,order,tolerance):
    if not scores or any(not np.isfinite(x) for x in scores.values()) or set(order)!=set(scores):
        raise ValueError("incomplete scores")
    threshold=max(scores.values())-tolerance
    return next(k for k in order if scores[k]>=threshold)


def job(args):
    root,phase,arm,config,receipts,identity,prior=args
    start=time.monotonic()
    torch.set_num_threads(1)
    out=root/phase/arm
    out.mkdir(exist_ok=True,parents=True)
    done=out/'receipt.json'
    if done.exists():
        if read(done)['identity']!=identity: raise ValueError('changed generation')
        return read(done)
    def expired(*_):
        raise TimeoutError(arm)
    signal.signal(signal.SIGALRM,expired)
    consumed=read(root/'select'/arm/'receipt.json')['seconds'] if phase=='confirm' else 0
    if consumed>=config["train_seconds_per_arm"]:
        raise TimeoutError(arm)
    signal.setitimer(signal.ITIMER_REAL,config["train_seconds_per_arm"]-consumed)
    banks={c:load_source(p,c,verify=False) for c,p in receipts.items()}
    params=config["parameters"]
    fit=[[] for _ in params]
    arrays={}; rows=[]; best=prior
    clocklist=list(banks)
    if phase=='select':
        for y,c in itertools.product(config['training_years'],clocklist):
            data=year_block(banks[c],y)
            for i,v in enumerate(params):
                entry,_,stress=replay(data,arm,v,config["capital_twd"])
                fit[i].append(dict(entry,clock=c,year=y))
            arrays[f'stress_{c}_{y}']=stress
        best=max(range(len(params)),key=lambda i:score(fit[i]))
    years=config['validation_years'] if phase=='select' else config['locked_confirmation']
    for y,c in itertools.product(years,clocklist):
        data=year_block(banks[c],y)
        entry,logs,stress=replay(data,arm,params[best],config["capital_twd"])
        rows.append(dict(entry,clock=c,year=y))
        arrays[f'date_{c}_{y}']=data[0].decision_dates
        arrays[f'logs_{c}_{y}']=logs
        arrays[f'stress_{c}_{y}']=stress
    elapsed=time.monotonic()-start
    if elapsed>config["train_seconds_per_arm"]:raise TimeoutError(arm)
    np.savez_compressed(out/'daily.npz',**arrays)
    doc=dict(arm=arm,phase=phase,identity=identity,fit=fit,parameter_id=best,parameter=params[best],
             results=rows,score_bp=score(rows),seconds=elapsed,daily_sha=sha256_file(out/'daily.npz'))
    atomic_write_json(done,doc)
    signal.setitimer(signal.ITIMER_REAL,0)
    print(phase,arm,len(rows),round(elapsed,2),flush=True)
    return doc


def run(args):
    config=read(args.plan)
    root=admit_output(args.output,'training')
    root.mkdir(parents=True,exist_ok=True)
    clocks=config['tapes']
    receipts={c:args.receipts/f"snapshot-{c}.json" for c in clocks}
    identity=dict(plan=sha256_file(args.plan),script=sha256_file(Path(__file__)),
                  receipts={c:sha256_file(p) for c,p in receipts.items()},
                  ledger=sha256_file(Path(__import__('inspect').getfile(run_futures_account_calendar_torch))),
                  execution=sha256_file(Path(__import__('inspect').getfile(run_futures_account_calendar_torch.__globals__['run_tw_futures_portfolio_integer_torch']))),
                  torch=str(torch.__version__))
    fit,val,held=(config[k] for k in ('training_years','validation_years','locked_confirmation'))
    if not max(fit)<min(val)<=max(val)<min(held) or set(fit+val+held)!=set(YEARS):
        raise ValueError('unsealed year design')
    count=len(clocks)*(len(fit)*len(config['parameters'])+len(val)+len(held))
    if count!=config['clock_year_runs_per_arm'] or count*len(config['arms'])>config['max_year_replays']:
        raise ValueError('budget')
    decision=root/'selection.json'
    frozen=None
    if args.phase=='confirm':
        frozen=read(decision)
        if frozen['identity']!=identity or sha256_file(decision)!=args.lock:
            raise ValueError('unmatched selection receipt')
    elif decision.exists():
        if read(decision)['identity']!=identity:raise ValueError('mixed output root')
        return
    for clock,path in receipts.items():
        load_source(path,clock,verify=True)
    with ProcessPoolExecutor(max_workers=config['max_cpu_workers']) as pool:
        records=list(pool.map(job,[(root,args.phase,a,config,receipts,identity,
                           None if frozen is None else frozen['indices'][a]) for a in config['arms']]))
    costs=sum(r['seconds'] for r in records)+(frozen['seconds'] if frozen else 0.)
    if costs>config['max_total_worker_seconds']:raise TimeoutError('research budget')
    report=dict(identity=identity,indices={r['arm']:r['parameter_id'] for r in records},seconds=costs,
                scores={'cash':0.,**{r['arm']:r['score_bp'] for r in records}})
    if frozen is None:
        report['selected']=choose(report['scores'],config['tie_order'],config['near_best_bp'])
        atomic_write_json(decision,report)
    else:
        report.update(selected=frozen['selected'],lock=args.lock)
        atomic_write_json(root/'confirmation.json',report)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--plan',required=True,type=Path)
    parser.add_argument('--receipts',required=True,type=Path)
    parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--phase',required=True,choices=('select','confirm'))
    parser.add_argument('--lock')
    run(parser.parse_args())
