"""Independent checkpoint readback. CPU full prefixes, or fixed-action CUDA transfer on the archived last fold only."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import time
import numpy as np
import torch
import run_rsi_demand as d
from stockagent.backtest.futures_cuda_graph import get_futures_cuda_graph_stats

t = d.t


def read_record(out, study, stage, payload):
    h = t.digest(payload)
    doc = t.read(out / stage / (h + ".json"))
    r = doc["record"]
    d.need(
        t.digest(r) == doc["sha256"]
        and r["policy"] == payload
        and r["study"] == study
        and r["stage"] == stage,
        "bad checkpoint",
    )
    return r["arms"]


def replay_cpu(cfg, data, out, models, study):
    summary = {}
    for stage in ("validation", "diagnostic", "review"):
        start = time.perf_counter()
        days = d.prepare(data, stage, share=False)
        details = {}
        with d.pool(len(models)) as pool:
            for name, raw in zip(models, pool.map(d.evaluate, models.values())):
                expected = read_record(out, study, stage, models[name])
                d.need(raw == expected, "fresh execution drift " + stage + " " + name)
                details[name] = t.digest(raw)
        summary[stage] = dict(
            arms=len(details) * len(cfg["clocks"]),
            days=len(days),
            verified=details,
            wall_s=time.perf_counter() - start,
        )
        print(stage, summary[stage], flush=True)
    return summary


@torch.inference_mode()
def fixed_actions(data, out, models, study):
    global _fixed
    d.need(not torch.cuda.is_initialized(), "fork before CUDA init")
    days = d.prepare(data, "diagnostic")
    expected = {k: read_record(out, study, "diagnostic", v) for k, v in models.items()}
    cap = data.cfg["evaluation"]["margin_cap"]
    weights = {
        k: d.p.Policy.decode(v).request(d.STATES["0845"], cap)
        for k, v in models.items()
    }

    _fixed = days, expected, weights, data
    with d.pool(2) as pool:
        rows = dict(pool.map(one, enumerate(data.cfg["clocks"])))
    exact = all(
        x["lots_match"]
        and x["mismatch_days"] == 0
        and x["turnover_delta"] == 0
        and x["terminal_delta"] == 0
        and x["alive_match"]
        for z in rows.values()
        for x in z["models"].values()
    )
    return dict(arms=rows, exact=exact, adopt=False)


def one(arm):
    d.need(
        torch.cuda.is_available() and torch.cuda.device_count() == 2,
        "both CUDA devices required",
    )
    days, expected, weights, data = _fixed
    i, c = arm
    device = torch.device("cuda", i)
    torch.cuda.set_device(device)
    m = d.MARKETS[c]
    start = time.perf_counter()
    results = {}
    with torch.inference_mode():
        ex = m.execution.to(device)
        events = m.events.to(device)
        for name, w in weights.items():
            ref = expected[name][c]
            d.need(t.source.digest(w.numpy()) == ref["action_sha"], "changed request")
            before = time.perf_counter()
            y = t.source.run_futures_account_calendar_torch(
                m.calendar,
                w.to(device),
                ex,
                events,
                initial_capital=float(data.cfg["evaluation"]["capital"]),
                return_weights_history=True,
                return_margin_audit=False,
            )
            ledger = y.account_ledger
            q = ledger.contract_quantities_history.cpu().numpy()
            r = y.decision_log_returns.double().cpu().numpy()
            d.need(
                np.isfinite(r).all() and np.array_equal(q, np.rint(q)),
                "invalid CUDA account",
            )
            lots = t.source.digest(q) == ref["lots_sha"]
            diff = np.abs(r - ref["log_returns"])
            results[name] = dict(
                lots_match=lots,
                max_abs_log=float(diff.max()),
                mismatch_days=int(np.count_nonzero(diff)),
                terminal_delta=float(ledger.final_equity_scale) - ref["terminal"],
                turnover_delta=float(ledger.turnovers.double().sum()) - ref["turnover"],
                alive_match=bool(ledger.final_alive) == ref["alive"],
                quantity_digest=t.source.digest(q),
                logs=r.tolist(),
                wall_s=time.perf_counter() - before,
            )
        torch.cuda.synchronize(device)
    return c, dict(
        gpu=i,
        graph_stats=get_futures_cuda_graph_stats(),
        device=torch.cuda.get_device_name(i),
        peak_bytes=torch.cuda.max_memory_allocated(i),
        days=len(days),
        seconds=time.perf_counter() - start,
        models=results,
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["cpu", "graph"])
    ap.add_argument("--study", required=True)
    ap.add_argument("--receipt", type=Path, required=True)
    args = ap.parse_args()
    receipt = args.receipt.resolve()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    start = time.perf_counter()
    cfg = t.read(d.ROOT / d.FILES[0])
    out = Path(os.environ["HOME_REPO"]) / cfg["root"]
    plan = t.read(out / "study.json")
    d.need(
        os.environ["CONTAINER_ID"] == cfg["instance"]
        and t.digest(plan) == args.study
        and cfg == plan["spec"]
        and t.digest(plan["base"]) == cfg["release"],
        "different study",
    )
    d.need(
        all(t.sha256_file(d.ROOT / k) == v for k, v in plan["new"].items())
        and all(
            t.sha256_file(Path(os.environ["ARCH"]) / k) == v
            for k, v in plan["base"]["code"].items()
        ),
        "code changed",
    )
    d.need(
        t.read(out / "report.json")["selection"]
        == t.digest(t.read(out / "selection.json")),
        "selection drift",
    )
    models = {k: t.read(out / "models" / (k + ".json")) for k in plan["layouts"]}
    d.need(
        all(t.read(out / "fit-lock.json")[k]["policy"] == q for k, q in models.items()),
        "changed model",
    )
    data = d.Dataset(cfg)
    if args.mode == "cpu":
        d.need(d.seal(cfg) == plan, "different registry")
        payload = replay_cpu(cfg, data, out, models, args.study)
    else:
        d.need(
            os.environ["STOCKAGENT_FUTURES_CUDA_GRAPH"]
            == os.environ["STOCKAGENT_FUTURES_EVAL_BLOCK_GRAPH"]
            == "1",
            "wrong evaluation engine",
        )
        payload = fixed_actions(data, out, models, args.study)
    data.stable()
    t.persist(
        receipt,
        dict(
            mode=args.mode,
            study=args.study,
            wall_s=time.perf_counter() - start,
            payload=payload,
        ),
    )
    print("verified", receipt, t.sha256_file(receipt), flush=True)


if __name__ == "__main__":
    main()
