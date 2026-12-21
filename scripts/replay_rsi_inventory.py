"""Independent full-path inventory replay. Compare CUDA decisions to the sealed CPU and reprice the certificate."""

import argparse
import os
from pathlib import Path
import torch
import numpy as np

import run_rsi_inventory as o
from stockagent.backtest.futures_cuda_graph import get_futures_cuda_graph_stats
from stockagent.data.tw_futures_account_calendar import (
    interleave_account_only_ledger_rows,
)
from demand_attribution import audit

t = o.t
need = o.need
STATE = {}


def model_records(stage, c):
    root = STATE["out"]
    choices = (
        t.read(root / "selection.json")["validation"]
        if stage == "validation"
        else t.read(root / "report.json")["retrospective"][stage]
    )
    if stage == "validation":
        choices.update(t.read(root / "interventions.json"))
    for name, v in choices.items():
        opt = (
            name if name in STATE["r"]["cfg"]["hypotheses"]["interventions"] else "none"
        )
        path = root / "models" / (("regime" if opt != "none" else name) + ".json")
        model = t.read(path)
        doc = t.read(root / stage / (v["id"] + ".json"))
        raw = doc["record"]
        need(
            doc["sha256"] == t.digest(raw) == v["receipt"]
            and model["policy"] == v["policy"] == raw["policy"]
            and model["heads"] == raw["heads"] == STATE["heads"]
            and model["study"] == raw["study"] == STATE["pin"]
            and raw["intervention"] == opt,
            "model readback",
        )
        yield name, model["policy"], opt, raw["arms"][c]


@torch.inference_mode()
def replay(pair):
    i, c = pair
    use_gpu = STATE["backend"] == "cuda"
    if use_gpu:
        need(
            torch.cuda.device_count() == 2 and torch.cuda.is_available(),
            "two GPUs required",
        )
        torch.cuda.set_device(i)
    dev = torch.device("cuda", i) if use_gpu else torch.device("cpu")
    r = STATE["r"]
    books = {}
    for stage in ("diagnostic", "review", "validation"):
        axis = o.prepare(
            STATE["data"],
            r,
            stage,
            fitted=t.read(STATE["out"] / "heads.json"),
            fast=False,
        )
        prior = t.read(STATE["out"] / stage / "axis.json")
        need(
            axis["stats"] == prior["stats"]
            and axis["dates"] == prior["dates"]
            and axis["head_sha"] == STATE["heads"],
            "shared decode changed",
        )
        m = o.STATE["clocks"][c]
        ex = m.execution.to(dev)
        extra = m.events.to(dev)
        _, full = interleave_account_only_ledger_rows(
            m.calendar, torch.zeros_like(m.observed.stock), m.execution, m.events
        )
        di = torch.from_numpy(m.calendar.decision_indices)
        start = 0 if stage != "validation" else int(di[r["cfg"]["decisions"] - 1]) + 1
        rows = {}
        for name, payload, opt, ref in model_records(stage, c):
            packet = o.actions(payload, c, opt)
            need(t.source.digest(packet.numpy()) == ref["packet_sha"], "new features")
            with o.ip.numerical_packet():
                run = t.source.run_futures_account_calendar_torch(
                    m.calendar,
                    packet.to(dev),
                    ex,
                    extra,
                    initial_capital=1e7,
                    return_weights_history=True,
                    return_margin_audit=False,
                )
            ledger = run.account_ledger
            w = (
                packet
                if packet.ndim == 2
                else ledger.requested_weights_history.cpu()[di]
            )
            q = ledger.contract_quantities_history.cpu()
            tail = ledger.residual_contract_quantities_history.cpu()
            delta = np.abs(
                run.decision_log_returns.double().cpu().numpy() - ref["log_returns"]
            )
            match = (
                t.source.digest(q.numpy()) == ref["lots_sha"]
                and t.source.digest(tail.numpy()) == ref["residual_sha"]
            )
            requested = t.source.digest(w.numpy()) == ref["action_sha"]
            diagnostics = dict(
                lots=match,
                requests=requested,
                daily_max=float(delta.max()),
                daily_diff=int(np.count_nonzero(delta)),
                turnover_diff=float(ledger.turnovers.double().sum()) - ref["turnover"],
                terminal_diff=float(ledger.final_equity_scale) - ref["terminal"],
            )
            if use_gpu and not match:
                t.persist(
                    STATE["dest"] / f"{stage}-{c}-{name}-divergence.json", diagnostics
                )
                print("CUDA lot mismatch", c, stage, name, flush=True)
                rows[name] = dict(device=diagnostics, verified=False)
                continue
            need(
                match
                and ledger.final_alive
                and torch.equal(q.masked_fill(full[..., 2] > 0.5, 0), tail),
                "holdings disagreement",
            )
            if not use_gpu:
                need(
                    requested
                    and diagnostics["daily_diff"] == 0
                    and diagnostics["turnover_diff"] == 0
                    and diagnostics["terminal_diff"] == 0,
                    "CPU mismatch",
                )
            vals = audit(m.calendar, full, q, ref, 1e7)
            totals = {
                k: float(v[start:].double().sum())
                for k, v in vals.items()
                if not k.endswith("_im")
            }
            report = dict(
                verified=True,
                device=diagnostics,
                totals=totals,
                dates=m.calendar.dates.astype(str).tolist()[start:],
                daily={k: v[start:].tolist() for k, v in vals.items() if k != "traded"},
            )
            rows[name] = report
            del q, tail, ledger, run, packet, w
        path = STATE["dest"] / f"{stage}-{c}.json"
        t.persist(path, rows)
        books[stage] = dict(
            sha256=t.sha256_file(path),
            n=len(rows),
            verified=sum(v["verified"] for v in rows.values()),
        )
        print(c, stage, books[stage], flush=True)
        del m, full, ex, extra
    return c, dict(results=books, graphs=get_futures_cuda_graph_stats())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["cuda", "cpu"])
    ap.add_argument("--dest", required=True, type=Path)
    ap.add_argument("--expected", required=True)
    a = ap.parse_args()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    cfg = t.read(o.ROOT / o.FILES[0])
    root = Path(os.environ["HOME_REPO"]) / cfg["root"]
    r = t.read(root / "study.json")
    need(
        t.digest(r) == a.expected
        and r["cfg"] == cfg
        and os.environ["CONTAINER_ID"] == cfg["instance"],
        "study or host drift",
    )
    prev = t.read(Path(os.environ["HOME_REPO"]) / cfg["previous"] / "study.json")
    need(
        t.digest(prev) == cfg["parent"] and r["tape"] == prev["spec"],
        "different controls",
    )
    for directory, pins in [
        (o.ROOT, r["program"]),
        (o.d.ROOT, prev["new"]),
        (Path(os.environ["ARCH"]), prev["base"]["code"]),
    ]:
        need(
            all(t.sha256_file(directory / k) == v for k, v in pins.items()),
            "changed release",
        )
    need(
        t.read(root / "report.json")["selection"]
        == t.digest(t.read(root / "selection.json")),
        "changed decision",
    )
    a.dest.mkdir(exist_ok=False, parents=True)
    data = o.d.Dataset(r["tape"])
    need(not torch.cuda.is_initialized(), "device setup must follow worker creation")
    STATE.update(
        out=root,
        dest=a.dest,
        backend=a.mode,
        heads=t.digest(t.read(root / "heads.json")),
        r=r,
        pin=a.expected,
        data=data,
    )
    with o.d.pool(2) as workers:
        rows = dict(workers.map(replay, enumerate(o.CLOCKS)))
    data.stable()
    t.persist(a.dest / "summary.json", dict(study=a.expected, mode=a.mode, clocks=rows))


if __name__ == "__main__":
    main()
