"""Receipt-level verifier. No candidate generation, broker or model-selection API."""
from __future__ import annotations

import math
import numpy as np


def metrics(r):
    nav = np.exp(np.r_[0., np.cumsum(r)])
    if not np.isfinite(nav).all() or np.min(nav) <= 0:
        raise ValueError("invalid wealth")
    return dict(bp=float(r.mean()*1e4), net=float(nav[-1]-1),
                mdd=float(np.min(nav/np.maximum.accumulate(nav)-1.)), days=len(r))


def score(plan, stage, runs):
    if set(runs) != set(plan["slices"]):
        raise ValueError("missing paired observation")
    a, b, n = plan["periods"][stage]
    first = None
    summary = {}
    for clock, run in runs.items():
        dates = np.array(run["dates"], dtype="datetime64[D]")
        logs = np.array(run["log_returns"], dtype=np.float64)
        if (dates.shape != (n,) or logs.shape != (n,) or np.isnat(dates).any()
                or not np.all(dates[1:] > dates[:-1]) or not np.isfinite(logs).all()
                or str(dates[0]) != a or str(dates[-1]) != b or b >= plan["forbidden_from"]
                or (first is not None and not np.array_equal(first, dates))):
            raise ValueError("unpaired or out-of-scope daily evidence")
        if (not math.isclose(math.exp(logs.sum()), run["terminal"], rel_tol=3.e-5, abs_tol=3.e-5)
                or not 0 <= run["both_days"] <= run["held_days"] <= n
                or run["account_days"] < n or not math.isfinite(run["turnover"]) or run["turnover"] < 0):
            raise ValueError("account reconciliation failed")
        active = np.asarray(run["active"])
        if active.shape != logs.shape or active.dtype != bool or int(active.sum()) != run["held_days"]:
            raise ValueError("invalid position evidence")
        first = dates
        if stage == "development":
            logs = logs[dates >= np.datetime64(plan["validation_start"])]
            if len(logs) != n - plan["periods"]["pilot"][2]:
                raise ValueError("invalid validation suffix")
        summary[clock] = dict(metrics(logs), held_days=int(active[-len(logs):].sum()))
    return dict(per_clock=summary, worst_bp=min(v['bp'] for v in summary.values()),
                worst_mdd=min(v['mdd'] for v in summary.values()),
                min_held=min(v['held_days'] for v in summary.values()))


def paired_interval(delta, plan):
    """Resample rows of the two-clock mean jointly. Circular blocks preserve local dependence."""
    n, block = len(delta), plan["block"]
    if not 1 <= block <= n:
        raise ValueError("invalid bootstrap block")
    rng = np.random.default_rng(plan["seed"])
    boot = []
    for offset in range(0, plan["draws"], 256):
        size = min(plan["draws"]-offset, 256)
        starts = rng.integers(n, size=(size, (n+block-1)//block))
        idx = (starts[...,None]+np.arange(block)).reshape(size,-1)[:,:n] % n
        boot.append(delta[idx].mean(axis=1)*1e4)
    values = np.concatenate(boot)
    p = plan["family_alpha"]/2
    adj = p/plan["potential_comparisons"]
    return dict(bp=float(delta.mean()*1e4), interval=np.quantile(values, [p, 1-p]).tolist(),
                family_interval=np.quantile(values, [adj,1-adj]).tolist())


def review(plan, frozen, runs):
    """Only the two pre-nominated encodings per method may reach this reader."""
    expected = {d[k] for d in frozen.values() for k in ("diagnostic", "paired")}
    if set(frozen) != set(plan["actors"]) or set(runs) != expected:
        raise ValueError("changed review set")
    evidence = {name: score(plan, "review", batch) for name,batch in runs.items()}
    dates = {tuple(row['dates']) for r in runs.values() for row in r.values()}
    if len(dates) != 1:
        raise ValueError("changed cross-candidate calendar")
    daily = {k:np.mean([v[c]["log_returns"] for c in plan["slices"]], axis=0)
             for k,v in runs.items()}
    daily["flat"] = np.zeros(plan["periods"]["review"][2])
    methods = {}
    for method,d in frozen.items():
        a, b, chosen = d["diagnostic"], d["paired"], d["selected"]
        if (chosen not in (a, "flat") or a.rsplit(".",1)[0] != b.rsplit(".",1)[0]
                or {a.split(".")[-1], b.split(".")[-1]} != {"direction","magnitude"}):
            raise ValueError("incorrect matched comparison")
        strong, weak = (a,b) if a.endswith(".magnitude") else (b,a)
        methods[method] = dict(selected=chosen, selected_net_log_bp=float(daily[chosen].mean()*1e4),
                               diagnostic=a, diagnostic_vs_flat=paired_interval(daily[a],plan),
                               magnitude_minus_direction=paired_interval(daily[strong]-daily[weak],plan),
                               validation_worst_bp=d["validation"][a]["worst_bp"],
                               review_worst_bp=evidence[a]["worst_bp"])
    return {"methods":methods, "review":evidence,
            "status":"historical_only", "promotion":False, "independent_forward_evidence":False}
