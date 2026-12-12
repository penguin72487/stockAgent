"""Compare fee-net returns on the same TX up and down sessions with paired block intervals."""
import argparse
import csv
from pathlib import Path

import numpy as np
from downloader.artifact_io import atomic_write_json, sha256_file


def correlation(x, y, mask):
    """Works for one sample or a matrix of block-bootstrap replicates."""
    n = mask.sum(axis=-1)
    mx = np.where(mask, x, 0.).sum(axis=-1) / np.maximum(n, 1)
    my = np.where(mask, y, 0.).sum(axis=-1) / np.maximum(n, 1)
    dx = np.where(mask, x - np.expand_dims(mx, -1), 0.)
    dy = np.where(mask, y - np.expand_dims(my, -1), 0.)
    denom = np.sqrt((dx*dx).sum(axis=-1) * (dy*dy).sum(axis=-1))
    varied = ((np.where(mask,x,-np.inf).max(axis=-1) > np.where(mask,x,np.inf).min(axis=-1)) &
              (np.where(mask,y,-np.inf).max(axis=-1) > np.where(mask,y,np.inf).min(axis=-1)))
    return np.divide((dx*dy).sum(axis=-1),denom,out=np.full(np.shape(n),np.nan),
                     where=(n>=3)&varied&(denom>0)).clip(-1.,1.)


def interval(values):
    valid = np.asarray(values)[np.isfinite(values)]
    if not len(valid):
        return None
    return np.quantile(valid,[.025,.975]).tolist()


def read_returns(path):
    with path.open() as stream:
        rows = list(csv.DictReader(stream))
    days = [row["date"] for row in rows]
    if not days or days != sorted(set(days)):
        raise ValueError(f"nonchronological or duplicate dates in {path}")
    values = {}
    for key in rows[0]:
        if key=="date" or not all(row[key] for row in rows):
            continue
        daily = np.expm1([float(row[key]) for row in rows])
        if not np.isfinite(daily).all():
            raise ValueError(f"nonfinite {key} daily return")
        values[key] = daily
    return days, values


def _paired_moments(tx, paths, indices, sign):
    """Reuse the same bootstrap weights across paths. Resolve near-flat draws directly."""
    rows = np.arange(len(indices))[:, None]
    counts = np.zeros((len(indices), len(tx)), dtype=np.int32)
    np.add.at(counts, (rows, indices), 1)
    mask = sign*tx > 0
    if mask.sum() < 3:
        # With replacement even two distinct observations may have count >=3.
        return np.column_stack([correlation(tx[indices], y[indices], sign*tx[indices]>0) for y in paths.T])
    w = counts[:, mask].astype(float)
    x, y = tx[mask,None], paths[mask]
    x, y = x-x.mean(0), y-y.mean(0)
    n = w.sum(1,keepdims=True)
    safe = np.maximum(n, 1)
    sx, sy = w@x, w@y
    xx, yy = w@(x*x), w@(y*y)
    vx, vy = xx-sx*sx/safe, yy-sy*sy/safe
    good = (n>=3) & (vx>1.e-4*xx) & (vy>1.e-4*yy)
    den = np.sqrt(vx.clip(0)*vy.clip(0))
    out = np.divide(w@(x*y)-sx*sy/safe, den, out=np.full_like(vy,np.nan),
                    where=good & (den>0)).clip(-1.,1.)
    for k, path in enumerate(paths.T):
        # Centered second moments can cancel when all sampled P&Ls are equal.
        # A nonzero FP residual does not prove variation in either series.
        check = (n[:,0]>=3) & ~good[:,k]
        if check.any():
            sample = indices[check]
            out[check,k] = correlation(tx[sample],path[sample],sign*tx[sample]>0)
    return out


def analyze(series, *, block=10, draws=4000, seed=20261211, compact=False):
    tx = series["TX"]
    n = len(tx)
    start = np.random.default_rng(seed).integers(n,size=(draws,(n+block-1)//block))
    indices = ((start[...,None]+np.arange(block))%n).reshape(draws,-1)[:,:n]
    if compact:
        paths = np.column_stack(list(series.values()))
        paired = {s:_paired_moments(tx, paths, indices, s) for s in (1,-1)}
    else:
        boot_tx = tx[indices]
    cases, samples = {}, {}
    for column,(name, y) in enumerate(series.items()):
        record = {}
        samples[name] = {}
        for regime, sign in (("up",1),("down",-1)):
            mask = sign*tx > 0
            obs = y[mask]
            point = float(correlation(tx,y,mask))
            boot = (paired[sign][:,column] if compact else
                    correlation(boot_tx,y[indices],sign*boot_tx>0))
            samples[name][regime] = boot
            record[regime] = dict(days=len(obs),rho=point if np.isfinite(point) else None,
                rho_ci95=interval(boot), mean=float(obs.mean()) if len(obs) else None,
                median=float(np.median(obs)) if len(obs) else None,
                positive_days=int(np.count_nonzero(obs>0)),negative_days=int(np.count_nonzero(obs<0)),
                zero_days=int(np.count_nonzero(obs==0)), valid_replicates=int(np.isfinite(boot).sum()))
        cases[name] = record
    differences = {}
    for ref in ("year_consensus","path_collateral","fourfold","stock"):
        if ref not in samples or "consensus_collateral" not in samples:
            continue
        differences[ref] = {}
        for regime in ("up","down"):
            left = cases["consensus_collateral"][regime]["rho"]
            right = cases[ref][regime]["rho"]
            differences[ref][regime] = dict(delta=None if left is None or right is None else left-right,
                paired_ci95=interval(samples["consensus_collateral"][regime]-samples[ref][regime]))
    return dict(days=n,flat_tx_days=int((tx==0).sum()),cases=cases,hybrid_minus_reference=differences,
                bootstrap=dict(block=block,replicates=draws,seed=seed,kind="paired circular contiguous calendar blocks; pointwise percentile"))


def score_period(study, parent, year):
    from json import loads
    own = study/"research"/year
    source = parent/"research"/year
    rr = loads((own/"results.json").read_bytes())
    pp = loads((source/"results.json").read_bytes())
    if (rr["request"]["sha256"]!=sha256_file(study/"request.json")
            or pp["request"]["sha256"]!=sha256_file(parent/"request.json")
            or rr["parent"]["results.json"]["sha256"]!=sha256_file(source/"results.json")
            or rr["parent"]["decision-returns.csv"]["sha256"]!=sha256_file(source/"decision-returns.csv")
            or rr["daily"]["sha256"]!=sha256_file(own/"decision-returns.csv") or rr["period"]!=pp["period"] or rr["period"]!=year):
        raise ValueError("mismatched publications or cohorts")
    days, combined = read_returns(source/"decision-returns.csv")
    other_days, overlay = read_returns(own/"decision-returns.csv")
    if days != other_days or len(days)!=rr["days"] or rr["fold"]!=14:
        raise ValueError("unmatched fold")
    for key in combined.keys() & overlay.keys():
        np.testing.assert_array_equal(overlay[key],combined[key])
    combined.update(overlay)
    for rec in (pp,rr):
        for key,case in rec["cases"].items():
            if case["default"]:
                combined.pop(key,None)
    result = analyze(combined)
    result.update(fold=14,period=year,first=days[0],last=days[-1],request=rr["request"],parent=pp["request"],
        amendment_sha256=sha256_file(study/"research/directional-amendment.json"))
    atomic_write_json(own/"directional.json",result)
    return result


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("study",type=Path)
    p.add_argument("parent",type=Path)
    p.add_argument("period",choices=("2025","2026","prospective"))
    args = p.parse_args()
    score_period(args.study,args.parent,args.period)
