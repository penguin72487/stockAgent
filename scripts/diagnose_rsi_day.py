"""Counterfactual attribution. Never select a model or overwrite cost-bearing ledgers."""

from pathlib import Path
import os
import numpy as np
import torch
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
import run_rsi_intraday as m
from downloader.artifact_io import atomic_write_json
import json

D = {}


def measure(row):
    key, mode = row
    kind = D["kind"]
    tape = D["ledger"]
    if kind == "tx":
        if mode == "costless":
            tape = tape.clone()
            tape[:, :, :, 1:3] = 0
    else:
        sessions, fees, buy, sell, proxy = tape
        if mode == "costless":
            fees = [torch.zeros_like(f) for f in fees]
        if mode == "observed":
            buy, sell = buy & ~proxy, sell & ~proxy
        tape = sessions, fees, buy, sell, proxy
    with np.load(D["root"] / "valid" / (key + ".npz")) as a:
        r, t, info = m.replay(kind, tape, a["w"])
        if mode == "primary":
            m.check(
                np.array_equal(a["ret"], r) and np.array_equal(a["turn"], t),
                "different ledger",
            )
    i = D["fit"]
    return dict(
        kind=kind,
        key=key,
        case=mode,
        valid=m.measure(r[i:], t[i:]),
        ledger=info,
        mean_turnover=float(t[i:].mean()),
    )


def main():
    global D
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    root = m.ROOT / "intraday_v2"
    m.check(
        m.digest(m.plan())
        == "f47924af1e92d8f1e20682432ba195d091c355b2989e7b3abe3bec719238ee66"
        and json.loads((root / "study.json").read_bytes())
        == json.loads(json.dumps(m.plan())),
        "locked release",
    )
    results = []
    for market in ("tx", "cash"):
        D = m.load(market, [2020, 2021, 2022, 2023])
        D.update(kind=market, root=root / market, fit=455)
        keys = json.loads((D["root"] / "lock.json").read_bytes())
        modes = ["primary", "costless"] + (["observed"] if market == "cash" else [])
        with ProcessPoolExecutor(max_workers=9, mp_context=get_context("fork")) as pool:
            rows = list(pool.map(measure, [(k, h) for k in keys for h in modes]))
            results.extend(rows)
            print(market, len(rows), flush=True)
    dest = Path(os.environ["ACT"]) / "day-v2-attribution.json"
    m.check(not dest.exists(), "duplicate")
    atomic_write_json(dest, results)


if __name__ == "__main__":
    main()
