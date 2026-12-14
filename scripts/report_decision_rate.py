"""Audit conditional replay outcomes and render a portable paired frontier."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys

import numpy as np

if __package__ in ("", None):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from downloader.artifact_io import atomic_write_json, atomic_write_text
from stockagent.research.decision_description import frontier
from stockagent.research.decision_rate import DecisionValue, paced_choice, periodic_choice, session_precision


def read(path):
    return json.loads(path.read_bytes())


def file(root, receipt):
    path = root / Path(receipt["path"]).name
    if hashlib.sha256(path.read_bytes()).hexdigest() != receipt["sha256"]:
        raise ValueError(f"changed packet {path.name}")
    return path


def bootstrap(delta, block, reps=10000):
    """Paired circular moving-block interval. Descriptive, no multiple-test correction."""
    n = len(delta)
    rng = np.random.default_rng(20261214)
    indices = rng.integers(0, n, size=(reps,(n+block-1)//block,1))
    sample = (indices + np.arange(block)).reshape(reps,-1)[:, :n] % n
    return np.quantile(delta[sample].mean(1), [.025,.975]).tolist()


def decision_geometry(valid, test):
    """How well can a fixed linear dictionary carry lost action differences?

    Directions come solely from validation. A test-only optimum is reported
    as a descriptive upper bound for that squared-error criterion.
    """
    def changes(rows, key):
        return rows[key]["requests"].astype("f8") - rows["raw"]["requests"].astype("f8")

    stats = {}
    for k in ("b2","b4","b6","b8"):
        x,y = changes(valid,k), changes(test,k)
        if x.shape[1] != y.shape[1] or not np.isfinite(x).all() or not np.isfinite(y).all():
            raise ValueError("different symbol axes or nonfinite actions")
        _, s, directions = np.linalg.svd(x, full_matrices=False)
        observed = np.linalg.svd(y, compute_uv=False)
        if min(s[0],observed[0]) <= 0:
            raise ValueError("no decision perturbation")
        energy = np.cumsum(s*s) / np.dot(s,s)
        optimal = np.cumsum(observed**2) / np.dot(observed,observed)
        transferred = np.cumsum(np.square(y @ directions.T).sum(0)) / np.square(y).sum()
        np.testing.assert_array_less(transferred[:len(optimal)], optimal+1.e-9)
        effect = test[k]["logs"] - test["raw"]["logs"]
        concentration = np.sort(abs(effect))[::-1]
        stats[k] = dict(validation_rank90=int(np.searchsorted(energy,.9))+1,
            test_rank90_oracle=int(np.searchsorted(optimal,.9))+1,
            transferred={str(n):float(transferred[n-1]) for n in (1,8,32,64,128)},
            optimal_test32=float(optimal[31]),mean_l1=float(np.abs(y).sum(1).mean()),
            top10_share_abs_log_gap=float(concentration[:10].sum()/concentration.sum()) if concentration.sum() else None)
    # Three action vectors in the same Euclidean instrument space. Normalized
    # mean width is a descriptive distance, never a price in wire bits.
    e4, e6 = changes(test,"b4"),changes(test,"b6")
    norm = lambda a: np.linalg.norm(a,axis=1)
    width = (norm(e4) + norm(e6) + norm(e4-e6)) / 2.
    dry = test["raw"]["tx"] < 0
    return dict(axes="requests in canonical symbol order, no fills or hindsight routing",
                profiles=stats,triangle_fp32_b4_b6=dict(down=float(width[dry].mean()),
                up=float(width[test["raw"]["tx"]>0].mean())))


def audit(root):
    finished = read(root/"complete.json")
    costs = read(root/"bit-costs.json")
    gates = read(file(root,finished["configuration"]))
    docs = {2025: read(file(root,gates["calibration_packet"])), 2026: read(file(root,finished["scores"]))}
    if gates["calibration"] != 2025 or gates["locked_at"] >= finished["completed"]:
        raise ValueError("gate is not locked before the score receipt")
    runs, result = {}, {}
    for year, items in docs.items():
        data = {}
        for name, row in items.items():
            with np.load(file(root,row["packet"]),allow_pickle=False) as z:
                data[name] = {k:z[k] for k in ("date","tx","logs","rate")}
                if name in ("raw","cached","b2","b4","b6","b8"):
                    data[name]["requests"] = z["requests"]
        base = data["raw"]
        dates = base["date"].astype("datetime64[D]")
        if (len(dates) != (181 if year==2026 else 243)
                or not np.all((dates.astype("datetime64[Y]").astype(int)+1970) == year)
                or np.any(np.diff(dates).astype(int)<=0)):
            raise ValueError("inconsistent session set")
        for k in ("requests","logs"):
            np.testing.assert_array_equal(base[k],data["cached"][k])
        section = costs[str(year)]
        lengths = section["rows"]
        for key, ids in section["front"].items():
            if ids != frontier(lengths,key):
                raise ValueError("unexpected frontier")
        trials = {}
        for key, obj in data.items():
            for k in ("tx","date"):
                np.testing.assert_array_equal(base[k],obj[k])
            r = obj["logs"]
            v = float(r.mean()*1.e4)
            np.testing.assert_allclose(v,items[key]["log_bp_day"],rtol=0,atol=1.e-10)
            np.testing.assert_allclose(np.expm1(r.sum()),items[key]["cumulative_return"],rtol=1.e-9)
            equity = np.exp(np.cumsum(r))
            peaks = np.maximum.accumulate(np.maximum(1.,equity))
            np.testing.assert_allclose(np.min(equity/peaks-1),items[key]["max_drawdown"],atol=1.e-7)
            if key in lengths:
                rec = lengths[key]
                if (rec["z"]["bits"] != items[key]["bytes"]*8 or
                        rec["m"]["bits"] + rec["z"]["bits"] != rec["live_bits"] or
                        rec["live_bits"] + rec["residual"]["bits"] != rec["total_bits"] or
                        not rec["lossless"] or abs(rec["log_bp_day"] - v)>1.e-10):
                    raise ValueError("inconsistent coded length")
                trials[key] = dict(lengths=rec,stats={k:items[key][k] for k in
                    ("cumulative_return","max_drawdown","log_bp_day","sharpe","sortino","up","down")},
                    nav=equity.tolist())
        result[year]=dict(trials=trials,dates=dates.astype(str).tolist(),front=section["front"])
        runs[year]=data
    valid,test=runs[2025],runs[2026]
    if valid["raw"]["date"][-1] >= test["raw"]["date"][0]:
        raise ValueError("overlapping periods")
    for lo,mid,share in [(2,4,1/3),(4,6,.5)]:
        low="b"+str(lo)
        ref=gates["gates"][low]
        gate=DecisionValue.fit(valid[low]["requests"],valid["b8"]["logs"]-valid[low]["logs"],share)
        for k,value in vars(gate).items():
            np.testing.assert_allclose(ref[k],value,atol=1.e-12,rtol=1.e-9)
        predicted=gate.predict(test[low]["requests"])
        n=len(predicted)
        quota=int(share*n)
        picked,forced=paced_choice(predicted,gate.cutoff,quota)
        for case,take in [("utility",picked),("periodic",periodic_choice(n,quota)),("positive",predicted>0)]:
            key=f"d{lo}_{case}"
            expected=session_precision(mid,np.where(take,8,lo))
            np.testing.assert_array_equal(test[key]["rate"],expected)
            if case=="utility" and forced!=docs[2026][key]["forced"]:
                raise ValueError("different forced allocation count")
    paired={}
    for a,b in [("d4_utility","d4_periodic"),("d4_utility","b6"),("d2_utility","d2_periodic"),
                ("d2_utility","b4"),("b4","cached"),("b6","cached"),("b16","cached")]:
        delta=(test[a]["logs"]-test[b]["logs"])*1.e4
        down=test[a]["tx"]<0
        paired[a+" vs "+b]=dict(mean_bp=float(delta.mean()),down_bp=float(delta[down].mean()),
            up_bp=float(delta[test[a]["tx"]>0].mean()),block95={str(k):bootstrap(delta,k) for k in (5,10,20)})
    return dict(results=result,paired=paired,geometry=decision_geometry(valid,test),
                source=finished["scores"]["sha256"],test_reused=True)


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("root",type=Path)
    args=ap.parse_args()
    doc=audit(args.root)
    atomic_write_json(args.root/"paired.json",doc)
    template=Path(__file__).with_name("decision_rate_report.html").read_text()
    atomic_write_text(args.root/"index.html",template.replace("__INPUT__",json.dumps(doc,allow_nan=False)))
    print(json.dumps(doc["paired"]))


if __name__=="__main__":
    main()
