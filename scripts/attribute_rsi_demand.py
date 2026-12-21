"""Post-selection audit only. Gate every proposed GPU path on pre-existing CPU hashes."""

import argparse
import os
from pathlib import Path
import torch
import run_rsi_demand as d
from demand_attribution import audit
from stockagent.data.tw_futures_account_calendar import (
    interleave_account_only_ledger_rows,
)
from stockagent.backtest.futures_cuda_graph import get_futures_cuda_graph_stats

t = d.t
CTX = {}


def targets(data, stage, out):
    models = {
        k: t.read(out / "models" / (k + ".json")) for k in t.read(out / "fit-lock.json")
    }
    if stage == "validation":
        models.update(d.fixed_pairs(models))
    output = {}
    for name, v in models.items():
        doc = t.read(out / stage / (t.digest(v) + ".json"))
        row = doc["record"]
        d.need(
            doc["sha256"] == t.digest(row)
            and row["policy"] == v
            and row["study"] == CTX["study"],
            "model receipt",
        )
        output[name] = (d.p.Policy.decode(v), row["arms"])
    if stage in ("diagnostic", "review"):
        prior = data.root / "artifacts/markets/tw_rsi_numeric_20261221_v2"
        v = t.read(prior / "models/design0.json")
        folder = prior / ("development" if stage == "diagnostic" else "review")
        doc = t.read(folder / (t.digest(v) + ".json"))
        d.need(doc["sha256"] == t.digest(doc["record"]), "original ledger")
        a = doc["record"]["arms"]
        d.need(
            all(z["terminal"] > 0 and z["terminal"] < 1e5 for z in a.values()),
            "original ruin",
        )
        for z in a.values():
            z["alive"] = True
        output["previous"] = (
            d.p.Policy(
                d.p.make_layouts(data.cfg["encoders"])["gate"], tuple(v["parameters"])
            ),
            a,
        )
    return output


@torch.inference_mode()
def review(pair):
    i, c = pair
    gpu = CTX["backend"] == "graph"
    if gpu:
        d.need(
            torch.cuda.is_available() and torch.cuda.device_count() == 2,
            "required GPUs absent",
        )
        torch.cuda.set_device(i)
    device = torch.device("cuda", i) if gpu else torch.device("cpu")
    cfg = CTX["data"].cfg
    cap = cfg["evaluation"]["capital"]
    records = {}
    for stage in ("diagnostic", "review", "validation"):
        m, known = CTX["data"].market(stage, c)
        pack = d.p.pack(m.observed, known, cap)
        ex = m.execution.to(device)
        extra = m.events.to(device)
        rows = {}
        aligned = None
        for key, (policy, arms) in targets(CTX["data"], stage, CTX["out"]).items():
            ref = arms[c]
            w = policy.request(pack, cfg["evaluation"]["margin_cap"])
            d.need(t.source.digest(w.numpy()) == ref["action_sha"], "changed target")
            if aligned is None:
                _, aligned = interleave_account_only_ledger_rows(
                    m.calendar, w, m.execution, m.events
                )
            run = t.source.run_futures_account_calendar_torch(
                m.calendar,
                w.to(device),
                ex,
                extra,
                initial_capital=float(cap),
                return_weights_history=True,
                return_margin_audit=False,
            )
            q = run.account_ledger.contract_quantities_history.cpu()
            residual = run.account_ledger.residual_contract_quantities_history.cpu()
            d.need(
                bool(run.account_ledger.final_alive)
                and torch.equal(q.masked_fill(aligned[..., 2] > 0.5, 0), residual),
                "default or incomplete liquidation",
            )
            z = audit(m.calendar, aligned, q, ref, cap)
            start = (
                0
                if stage != "validation"
                else int(m.calendar.decision_indices[cfg["periods"]["fit"][2] - 1]) + 1
            )
            di = torch.from_numpy(m.calendar.decision_indices)
            di = di[di >= start]
            days = m.calendar.dates.astype(str).tolist()
            total = {
                k: float(v[start:].double().sum())
                for k, v in z.items()
                if not k.endswith("_im")
            }
            pnl = total["session"] + total["gap"] - total["entry"] - total["terminal"]
            rows[key] = dict(
                totals=total,
                net_twd=pnl,
                negative_chosen=int((z["chosen_im"][di] < 0).sum()),
                negative_residual=int((z["residual_im"][di] < 0).sum()),
                negative_h2=int((z["residual_im"][di[117:]] < 0).sum())
                if stage == "diagnostic"
                else None,
                residual_sha=t.source.digest(residual.numpy()),
                original_lots_sha=ref["lots_sha"],
                dates=days[start:],
                components={
                    k: v[start:].tolist() for k, v in z.items() if k != "traded"
                },
            )
            del run, q, residual
        records[stage] = rows
        print(c, stage, len(rows), "verified", flush=True)
        del m, aligned, ex, extra, pack
    return c, dict(history=records, stats=get_futures_cuda_graph_stats())


def main():
    args = argparse.ArgumentParser()
    args.add_argument("backend", choices=("graph", "cpu"))
    args.add_argument("--study", required=True)
    args.add_argument("--out", required=True, type=Path)
    a = args.parse_args()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    cfg = t.read(d.ROOT / d.FILES[0])
    out = Path(os.environ["HOME_REPO"]) / cfg["root"]
    plan = t.read(out / "study.json")
    d.need(
        os.environ["CONTAINER_ID"] == cfg["instance"]
        and t.digest(plan) == a.study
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
    d.need(not torch.cuda.is_initialized(), "require clean process")
    if a.backend == "graph":
        d.need(
            os.environ["STOCKAGENT_FUTURES_CUDA_GRAPH"]
            == os.environ["STOCKAGENT_FUTURES_EVAL_BLOCK_GRAPH"]
            == "1",
            "incorrect graph flags",
        )
    data = d.Dataset(cfg)
    CTX.update(data=data, backend=a.backend, study=a.study, out=out)
    with d.pool(2) as pool:
        arms = dict(pool.map(review, enumerate(cfg["clocks"])))
    data.stable()
    t.persist(a.out, dict(study=a.study, arms=arms, mode=a.backend))
    print(t.sha256_file(a.out), flush=True)


if __name__ == "__main__":
    main()
