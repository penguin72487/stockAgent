"""Audit a sealed bounded search and report paired calendar contrasts without refitting."""
from __future__ import annotations

import argparse
import csv
import itertools
import json
from pathlib import Path

import numpy as np
from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.backtest.report import _build_plot_result,compute_metrics
from stockagent.config import load_config
from stockagent.training.futures_tx_reporting import load_tx_account_report_plan


def read(p):
    return json.loads(p.read_bytes())


def paired_blocks(years, block, repetitions, seed):
    """Paired moving-block bootstrap by year. The same starts apply to both clocks."""
    rng=np.random.default_rng(seed)
    pieces=[]
    for year in np.unique(years):
        idx=np.flatnonzero(years==year)
        if not 0<block<=len(idx):
            raise ValueError('block length')
        start=rng.integers(len(idx)-block+1,size=(repetitions,(len(idx)+block-1)//block))
        pieces.append(idx[(start[...,None]+np.arange(block)).reshape(repetitions,-1)[:,:len(idx)]])
    return np.concatenate(pieces,axis=1)


def interval(delta, draws):
    return dict(bp=float(delta.mean()*10000),
                ci95_bp=(np.quantile(delta[draws].mean(1),[.025,.975])*10000).tolist())


def metrics(r,tx,high):
    if not np.isfinite(r).all() or not np.isfinite(tx).all() or len(r)!=len(tx):
        raise ValueError('invalid daily path')
    # Include the opening value in MDD, including a loss on the first date.
    nav=np.exp(np.r_[0.,np.cumsum(r)])
    bt=compute_metrics(_build_plot_result(r,tx))
    m=dict(net=float(nav[-1]-1),mdd=float((nav/np.maximum.accumulate(nav)-1).min()),
           sharpe=float(bt['sharpe']) if r.std()>0 else None,
           sortino=float(bt['sortino']) if (r<0).any() else None,
           bp=float(r.mean()*1e4),days=len(r))
    for tag,mask in [('up',tx>0),('down',tx<0),('high',high),('low',~high)]:
        m[tag+'_n']=int(mask.sum())
        m[tag+'_bp']=float(r[mask].mean()*1e4) if mask.any() else None
        if tag in ('up','down'):
            x,y=np.expm1(r[mask]),np.expm1(tx[mask])
            m[tag+'_corr']=float(np.corrcoef(x,y)[0,1]) if len(x)>1 and x.std()>0 and y.std()>0 else None
    return m


def verify_design(design, sealed, confirm):
    """Check the decision independently, without using any confirmation score to rank."""
    order = design["tie_order"]
    expected = set(design["arms"]) | {"cash"}
    if len(order) != len(expected) or set(order) != expected:
        raise ValueError("tie order")
    for phase in (sealed, confirm):
        scores = phase["scores"]
        if (set(scores) != expected or scores["cash"] != 0
                or not np.isfinite(list(scores.values())).all()
                or set(phase["indices"]) != expected - {"cash"}):
            raise ValueError("score coverage")
    scores = sealed["scores"]
    boundary = max(scores.values()) - design["near_best_bp"]
    selected = next(k for k in order if scores[k] >= boundary)
    if not selected == sealed["selected"] == confirm["selected"]:
        raise ValueError("post-selection change")
    years = [design[k] for k in ("training_years", "validation_years", "locked_confirmation")]
    calendar = list(itertools.chain.from_iterable(years))
    if (not all(years) or sorted(set(calendar)) != calendar
            or set(calendar).intersection(design["excluded_from_research"])):
        raise ValueError("leaking year")


def verify_trial(receipt, design, arm, stage, index):
    if (receipt["arm"] != arm or receipt["phase"] != stage
            or index not in range(len(design["parameters"]))
            or receipt["parameter"] != design["parameters"][index]
            or len(receipt["fit"]) != len(design["parameters"])):
        raise ValueError("mixed trial")
    groups = [(rows, design["training_years"] if stage == "select" else [])
              for rows in receipt["fit"]]
    groups.append((receipt["results"], design["validation_years" if stage == "select"
                                               else "locked_confirmation"]))
    for rows, years in groups:
        if ([(r["year"], r["clock"]) for r in rows] != list(itertools.product(years, design["tapes"]))
                or any(not r["alive"] or r["n"] <= 0 or not np.isfinite(r["log_sum"]) for r in rows)):
            raise ValueError("missing, duplicate or failed account")


def summarize(root,plan,configs):
    design=read(plan)
    sealed,confirm=read(root/'selection.json'),read(root/'confirmation.json')
    identity=sealed['identity']
    if (sha256_file(root/'selection.json')!=confirm['lock'] or identity!=confirm['identity']
            or sealed['indices']!=confirm['indices'] or sealed['selected']!=confirm['selected']
            or identity['plan']!=sha256_file(plan)
            or identity['script']!=sha256_file(Path(__file__).with_name('research_tw_decision_sufficiency.py'))):
        raise ValueError("unmatched plan, program, comparison or lock")
    verify_design(design, sealed, confirm)
    report=dict(locked=confirm['lock'],chosen=sealed['selected'],seconds=confirm['seconds'],
                source=identity,analysis=sha256_file(Path(__file__)),stages={},tx_sources={})
    timings = {arm: 0. for arm in design['arms']}
    ledger_count=0
    records=[]
    stress_limits={}
    for stage,years in [('select',design['validation_years']),('confirm',design['locked_confirmation'])]:
        stats={};series={}
        date_ref=None
        for clock in design['tapes']:
            cfg=load_config(configs/(clock+'-state_control.yaml'))
            txplan=load_tx_account_report_plan(cfg.trading)
            report['tx_sources'][clock]=txplan.sha256
            flat=None
            for arm in design['arms']:
                folder=root/stage/arm
                receipt=read(folder/'receipt.json')
                if (receipt['identity']!=identity or receipt['parameter_id']!=sealed['indices'][arm]
                        or receipt['daily_sha']!=sha256_file(folder/'daily.npz')):
                    raise ValueError("mismatched trial")
                verify_trial(receipt, design, arm, stage, sealed["indices"][arm])
                if clock == design["tapes"][0]:
                    timings[arm] += receipt["seconds"]
                if stage=='select':
                    train=[sum(r['log_sum'] for r in trial)/sum(r['n'] for r in trial)
                           for trial in receipt['fit']]
                    assert np.argmax(train)==receipt['parameter_id']
                results=[d for d in receipt['results'] if d['clock']==clock]
                assert [d['year'] for d in results]==years and all(d['alive'] for d in results)
                ledger_count+=len(results)+sum(1 for trial in receipt['fit'] for d in trial if d['clock']==clock)
                with np.load(folder/'daily.npz',allow_pickle=False) as a:
                    def joined(field,ys=years):
                        return np.concatenate([a[f'{field}_{clock}_{y}'] for y in ys])
                    dates=joined('date')
                    if not (np.diff(dates.astype('int64'))>0).all():raise ValueError('duplicated dates')
                    if date_ref is None:date_ref=dates
                    np.testing.assert_array_equal(date_ref,dates)
                    if flat is None:
                        tx=np.asarray(txplan.stitched(dates)['decision_log_returns'],dtype=float)
                        if stage=='select':
                            stress_limits[clock]=float(np.median(joined('stress',design['training_years'])))
                        high=joined('stress')>stress_limits[clock]
                        flat=np.zeros_like(tx)
                        series.setdefault('cash',[]).append(flat)
                        series.setdefault('TX',[]).append(tx)
                        for name,r in [('cash',flat),('TX',tx)]:
                            stats[clock+'/'+name]=metrics(r,tx,high)
                    np.testing.assert_array_equal(high,joined('stress')>stress_limits[clock])
                    r=joined('logs')
                    for row in results:
                        amount=a[f"logs_{clock}_{row['year']}"]
                        if len(amount) != row["n"]:
                            raise ValueError("inconsistent day count")
                        np.testing.assert_allclose(amount.sum(),row['log_sum'],rtol=0,atol=1.e-10)
                        np.testing.assert_allclose(np.expm1(amount.sum()),row['profit'],atol=3.e-5,rtol=3.e-5)
                    m=metrics(r,tx,high)
                    m.update(holding_days=sum(row['holding_days'] for row in results),
                             turnover=sum(row['volume'] for row in results),
                             end_lots=[row['terminal_lots'] for row in results],
                             chosen_parameter=receipt['parameter'],
                             year_bp=[row['log_sum']*1e4/row['n'] for row in results])
                    stats[clock+'/'+arm]=m
                    series.setdefault(arm,[]).append(r)
        paired={k:np.mean(v,axis=0) for k,v in series.items()}
        for k,v in (sealed if stage=='select' else confirm)['scores'].items():
            np.testing.assert_allclose(paired[k].mean()*10000,v,atol=1.e-8)
        y=date_ref.astype('datetime64[Y]').astype(int)+1970
        assert set(y)==set(years) and not set(y).intersection(design['excluded_from_research'])
        draws=paired_blocks(y,design['block_days'],design['replicates'],design['seed'])
        contrasts={}
        for a,b in [(a,'cash') for a in design['arms']]+[
                ('bit','constant'),('magnitude','bit'),('relative_bit','bit'),
                ('relative','relative_bit'),('relative','magnitude'),('relative_hold','relative'),
                ('interaction','relative')]:
            contrasts[a+' - '+b]=interval(paired[a]-paired[b],draws)
        report['stages'][stage]=dict(metrics=stats,contrasts=contrasts,
            dates=[str(date_ref[0]),str(date_ref[-1])],n=len(date_ref))
        for k,m in stats.items():
            records.append(dict(stage=stage,clock=k.split('/')[0],arm=k.split('/')[1],**m))
    assert ledger_count==design['max_year_replays']
    np.testing.assert_allclose(sum(timings.values()), confirm["seconds"], rtol=1.e-10)
    if max(timings.values()) > design["train_seconds_per_arm"] or sum(timings.values()) > design["max_total_worker_seconds"]:
        raise ValueError("budget exceeded")
    report["worker_seconds"] = timings
    report.update(annual_replays=ledger_count,stress_limits=stress_limits)
    atomic_write_json(root/'evaluation.json',report)
    with (root/'evaluation.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(dict.fromkeys(k for r in records for k in r)))
        w.writeheader();w.writerows(records)
    return report


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument('--plan',type=Path,required=True)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--configs',type=Path,required=True)
    a=p.parse_args()
    print(summarize(a.output,a.plan,a.configs)['chosen'])
