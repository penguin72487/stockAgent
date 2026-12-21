"""One follow-up diagnostic per market. Predict incremental net utility over a cash action."""

from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
import json
import os
import numpy as np
import torch
from downloader.artifact_io import atomic_write_json, sha256_file

if __package__:
    from scripts import run_rsi_intraday as m
else:
    import run_rsi_intraday as m

ROOT = m.ROOT / "intraday_v2"
ACTIVE = m.ROOT / "reservation_v2"
ARMS = [f"{k}-{j}" for k in m.FAMILIES for j in range(len(m.TERMS))]
P = {}


def descriptors(z, w):
    # Each action competes with leaving capital unused. Its nominal gross, signed
    # exposure and forecast disagreement all precede permission and execution.
    signals = z[:, :: len(m.TERMS)]
    consensus = signals.mean(1, keepdims=True)
    disagreement = signals.std(1, keepdims=True)
    v = np.abs(w)
    f = [
        v,
        w,
        w * z,
        w * consensus,
        v * disagreement,
        v * np.abs(z),
        v * (z * consensus < 0),
        w * np.abs(consensus),
    ]
    return np.stack([x.sum(-1) for x in f], -1)


def fit(x, y):
    n, c, d = x.shape
    # Treat all alternatives that share a date as one clustered research observation.
    xx = x.reshape(-1, d)
    inv = np.linalg.inv(xx.T @ xx + np.eye(d) * n * c * 0.025)
    b = inv @ xx.T @ y.ravel()
    grad = np.einsum("ncd,nc->nd", x, y - x @ b)
    cov = (grad @ inv.T).T @ (grad @ inv.T)
    return dict(b=b.tolist(), cov=cov.tolist(), dates=n)


def decide(x, w, head):
    penalty = np.sqrt(
        np.clip(np.einsum("ijk,kl,ijl->ij", x, np.array(head["cov"]), x), 0, None)
    )
    q = x @ np.array(head["b"]) - penalty
    selected = q.argmax(axis=1)
    best = q.max(1)
    return np.where(best[:, None] > 0, w[np.arange(len(x)), selected], 0.0), np.where(
        best > 0, selected, -1
    )


def arrays(kind, y, history=None):
    days = m.load(kind, y)
    market = ROOT / kind
    obj = json.loads((market / "heads.json").read_bytes())
    inp = [
        days[k] if history is None else np.concatenate([history[k][-96:], days[k]])
        for k in ("market", "labels", "volume")
    ]
    features = m.features(*inp)
    streams = []
    trials = []
    for key in ARMS:
        family, k = key.split("-")
        X = features[family]
        head = obj["heads"][family]
        if history is None:
            if int(k) == 0:
                pred, h = m.learn(X, days["labels"], 455)
                m.check(h == head, "model reload")
                pred[455:] = X[455:] @ np.array(h["beta"]) / h["scale"]
            with np.load(market / "fit" / (key + ".npz")) as s:
                m.check(
                    np.array_equal(m.action(pred[:455], *m.TERMS[int(k)]), s["w"]),
                    "different learning path",
                )
                trials.append(s["ret"])
        else:
            pred = X[96:] @ np.array(head["beta"]) / head["scale"]
        streams.append(pred)
    z = np.stack(streams, axis=1)
    w = np.stack(
        [m.action(z[:, i], *m.TERMS[i % len(m.TERMS)]) for i in range(len(ARMS))], 1
    )
    return days, descriptors(z, w), w, np.array(trials).T


def fit_market(kind, root):
    days, x, w, y = arrays(kind, [2020, 2021, 2022, 2023])
    points = np.zeros((len(x), w.shape[-1]))
    decisions = np.full(len(x), -1)
    for start in [*range(128, 455, 32), 455]:
        # The economic estimator sees only earlier exact fit returns. These are
        # action-value proxies because the candidates have different equity paths.
        head = fit(x[64:start], y[64:start])
        end = min(start + 32, 455) if start < 455 else len(x)
        points[start:end], decisions[start:end] = decide(
            x[start:end], w[start:end], head
        )
        atomic_write_json(root / f"state{start}.json", head)
    return days, points, decisions


def check_run(kind):
    info, points, decisions = P[kind]
    n = 455 if len(points) == 940 else 0
    logs, turn, ledger = m.replay(kind, info["ledger"], points)
    name = "dev" if n else "history"
    file = ACTIVE / kind / (name + ".npz")
    np.savez(file, days=info["days"], ret=logs, turn=turn, w=points, choices=decisions)
    part = m.measure(logs[n:], turn[n:])
    report = dict(
        stats=part,
        ledger=ledger,
        skip=int(sum(decisions[n:] < 0)),
        file=sha256_file(file),
    )
    if n:
        report["fit"] = m.measure(logs[128:n], turn[128:n])
        report["worst_bp"] = min(
            np.mean(logs[a:b]) * 1e4 for a, b in ((455, 701), (701, 940))
        )
    return report


def main():
    global P
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    m.check(
        os.environ["CONTAINER_ID"] == "64811964"
        and m.digest(m.plan())
        == "f47924af1e92d8f1e20682432ba195d091c355b2989e7b3abe3bec719238ee66",
        "locked source",
    )
    pin = Path(os.environ["ACT"]) / "day-v2.sha256"
    m.check(
        sha256_file(pin)
        == "5d57cd156e858a2f97130bc36b4a682612da6c4b006fa8281283c2d6c86c32e2",
        "fit pins",
    )
    bound = {}
    for line in pin.read_text().splitlines():
        sha, f = line.split()
        if "/fit/" in f or f.endswith("heads.json"):
            m.check(sha256_file(Path(f)) == sha, "base artifact")
            bound[f] = sha
    m.check(len(bound) == 38, "wrong parent set")
    ACTIVE.mkdir()
    atomic_write_json(
        ACTIVE / "program.json",
        dict(
            hypothesis="signed expected net marginal utility after a one cluster-SE deduction can reduce turnover and preserve log performance in both calendar halves of development",
            study="single exploratory follow-up on reused validation, cannot qualify for simulation or replace parent selector",
            registry=bound,
            method=sha256_file(Path(__file__)),
            manifest=sha256_file(pin),
            keys=ARMS,
            armed=False,
        ),
    )
    for kind in ("tx", "cash"):
        root = ACTIVE / kind
        root.mkdir()
        P[kind] = fit_market(kind, root)
    print("fit locked", flush=True)
    with ProcessPoolExecutor(max_workers=2, mp_context=get_context("fork")) as pool:
        records = dict(zip(P, pool.map(check_run, P), strict=True))
    atomic_write_json(ACTIVE / "development.json", records)
    print(records, flush=True)
    for kind in P:
        days, x, w, _ = arrays(kind, [2024, 2025], P[kind][0])
        P[kind] = (
            days,
            *decide(x, w, json.loads((ACTIVE / kind / "state455.json").read_bytes())),
        )
    with ProcessPoolExecutor(max_workers=2, mp_context=get_context("fork")) as pool:
        records = dict(zip(P, pool.map(check_run, P), strict=True))
    atomic_write_json(ACTIVE / "history.json", records)
    print("done", flush=True)


if __name__ == "__main__":
    main()
