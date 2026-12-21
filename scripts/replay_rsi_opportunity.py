"""Diagnostic removal of one opening commitment. No trades or counterfactual labels enter fitting."""

import os, time, argparse
from pathlib import Path
import numpy as np
import torch
import run_rsi_opportunity as o
from stockagent.data.tw_futures_account_calendar import (
    slice_futures_account_calendar_batch,
)

t = o.t
need = o.need
P = {}


def ledger(m, packet, first, last, prior):
    a = slice_futures_account_calendar_batch(
        m.calendar, m.events, np.arange(first, last)
    )
    kwargs = {}
    if first:
        j = int(m.calendar.decision_indices[first - 1])
        kwargs = dict(
            initial_equity_scale=prior.equity_scale_history[j],
            initial_quantities=prior.residual_contract_quantities_history[j],
            initial_alive=prior.final_alive,
        )
    with o.v.ip.numerical_packet():
        x = t.source.run_futures_account_calendar_torch(
            a.calendar,
            packet,
            m.execution[first:last],
            a.account_execution,
            initial_capital=1e7,
            return_weights_history=True,
            return_margin_audit=False,
            **kwargs,
        )
    return x.account_ledger


@torch.inference_mode()
def arm(c):
    model = o.WORK["registry"]
    m = o.v.STATE["clocks"][c]
    u = o.packet(model["proposal"], c, "none")
    log = model["record"][c]
    l = ledger(m, u, 0, len(u), None)
    need(
        bool(l.final_alive)
        and all(
            t.source.digest(x.numpy()) == log[k]
            for x, k in [
                (u, "packet_sha"),
                (l.contract_quantities_history, "lots_sha"),
                (l.residual_contract_quantities_history, "residual_sha"),
            ]
        ),
        "baseline replay changed",
    )
    return u, l


def candidates(c, start):
    m = o.v.STATE["clocks"][c]
    u, l = P[c]
    x = m.execution
    di = m.calendar.decision_indices
    held = l.residual_contract_quantities_history
    calendar = m.calendar
    # Only one unambiguous new lot in a hitherto empty group. Pick the first
    # qualifying slot per date in exchange order, never by subsequent profit.
    jobs = []
    for i in range(start, len(di) - 10):
        k = int(di[i])
        if k - int(di[i - 1]) != 1:
            continue
        row = x[i]
        src = row[:, 29].long()
        old = held[k - 1].gather(0, (src - 1).clamp(0, len(src) - 1))
        old = torch.where(src > 0, old, 0)
        now = held[k]
        j = (
            (
                (now.abs() == 1)
                & (old == 0)
                & (row[:, 2] < 0.5)
                & (row[:, 1] > 0.5)
                & (row[:, 8] >= 1)
            )
            .nonzero()
            .flatten()
        )
        for index in j.tolist():
            group = row[:, 9] == row[index, 9]
            if (
                old[group].count_nonzero() == 0
                and now[group].count_nonzero() == 1
                and u[i, group, 0].count_nonzero() > 0
                and int(row[index, 9]) >= 0
            ):
                jobs.append((c, i, index))
                break
    return jobs


@torch.inference_mode()
def replay(job):
    c, i, j, shortcut = job
    m = o.v.STATE["clocks"][c]
    u, l = P[c]
    first = i if shortcut else 0
    end = i + 11
    x = m.execution[i]
    p = u[first:end].clone()
    # Zero the desire and the no-trade band of that group only, leaving original
    # eligibility, transfers, accounts, funding and every later policy intact.
    group = x[:, 9] == x[j, 9]
    p[i - first, group, 0] = 0
    p[i - first, group, 3] = 0
    y = ledger(m, p, first, end, l)
    cal = m.calendar
    k = int(cal.decision_indices[i])
    off = 0 if first == 0 else int(cal.decision_indices[first - 1]) + 1
    lot = l.residual_contract_quantities_history[k, j]
    diff = (
        l.residual_contract_quantities_history[k]
        - y.residual_contract_quantities_history[k - off]
    )
    one = bool(diff[j] == lot and diff.count_nonzero() == 1)
    # Confirm the end-of-day lot count and all other opening fills are identical.
    opened = l.contract_quantities_history[k] - y.contract_quantities_history[k - off]
    one = one and bool(opened[j] == lot and opened.count_nonzero() == 1)
    last = int(cal.decision_indices[i + 10])
    base = l.strategy_returns[k : last + 1].double().numpy()
    alt = y.strategy_returns[k - off :].double().numpy()
    delta = (base - alt).cumsum() * 1e4
    return dict(
        date=str(cal.decision_dates[i]),
        clock=c,
        slot=j + 1,
        sign=int(lot),
        one=one,
        still_alive=bool(y.final_alive),
        d0=float(delta[0]),
        d10=float(delta[-1]),
        remaining=int(y.residual_contract_quantities_history[-1].abs().sum()),
        trace=t.source.digest(
            y.residual_contract_quantities_history[k - off :].numpy()
        ),
        orders=t.source.digest(y.contract_quantities_history[k - off :].numpy()),
        returns=alt.tolist(),
    )


def summary(rows):
    z = {}
    for c in o.CLOCKS:
        subset = [x for x in rows if x["clock"] == c]
        kept = [x for x in subset if x["one"]]
        need(len(kept) > 0, "no single-lot observations")
        z[c] = dict(
            attempted=len(subset),
            matched=len(kept),
            reallocation=len(subset) - len(kept),
            defaults=sum(not x["still_alive"] for x in kept),
        )
        for name, sign in (("all", 0), ("long", 1), ("short", -1)):
            part = [x for x in kept if sign == 0 or sign == x["sign"]]
            if part:
                h = np.array([x["d10"] for x in part])
                z[c][name] = dict(
                    n=len(h),
                    mean0=float(np.mean([x["d0"] for x in part])),
                    mean10=float(np.mean(h)),
                    median10=float(np.median(h)),
                    positive=int((h > 0).sum()),
                )
    return z


@torch.inference_mode()
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("output", type=Path)
    ap.add_argument("stage", choices=["validation", "diagnostic"])
    args = ap.parse_args()
    out = args.output
    out.mkdir()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    begin = time.monotonic()
    r = o.seal()
    need(
        t.digest(r)
        == "9654547eefbbb7545c932d17663cf6f9ec665a058f34776dacfb05925b3cf746",
        "release",
    )
    root = Path(os.environ["HOME_REPO"]) / r["config"]["root"] / "overnight"
    proposal = t.read(root / "models/stopping.json")["policy"]
    doc = t.read(root / args.stage / (t.digest(proposal) + ".json"))
    need(
        doc["sha256"] == t.digest(doc["record"])
        and doc["record"]["policy"] == proposal,
        "model drift",
    )
    data = o.v.throughput.ParallelSource(r["engine"]["tape"])
    o.arrange(data, r, args.stage, t.read(root / "heads.json"))
    r.update(proposal=proposal, record=doc["record"]["arms"])
    for c in o.CLOCKS:
        P[c] = arm(c)
    jobs = [
        j
        for c in o.CLOCKS
        for j in candidates(c, 1 if args.stage == "diagnostic" else 1972)
    ]
    step = time.monotonic()
    print("eligible", len(jobs), flush=True)
    result = dict(stage=args.stage, registry=doc["sha256"], horizon=10)
    with o.d.pool(20) as pool:
        if args.stage == "diagnostic":
            result.update(common_s=step - begin)
            series = []
            previous = None
            for short in (True, False, False, True):
                before = time.monotonic()
                rows = list(pool.map(replay, [(*v, short) for v in jobs]))
                t.persist(out / (str(len(series)) + ".json"), rows)
                elapsed = time.monotonic() - before
                series.append(
                    dict(
                        shortcut=short,
                        elapsed=elapsed,
                        end_to_end=result["common_s"] + elapsed,
                    )
                )
                print(series[-1], flush=True)
                if previous is not None:
                    error = max(
                        abs(z["d10"] - w["d10"])
                        for z, w in zip(rows, previous, strict=True)
                    )
                    result["max_log_bp_error"] = max(
                        result.get("max_log_bp_error", 0.0), error
                    )
                    equal = all(
                        all(
                            z[k] == w[k]
                            for k in (
                                "date",
                                "clock",
                                "slot",
                                "sign",
                                "one",
                                "still_alive",
                                "trace",
                                "orders",
                            )
                        )
                        for z, w in zip(rows, previous, strict=True)
                    )
                    need(equal and error < 0.05, "state path mismatch")
                previous = rows
            result["timings"] = series
        else:
            rows = list(pool.map(replay, [(*v, True) for v in jobs]))
            t.persist(out / "validation.json", rows)
    result["summary"] = summary(rows)
    data.stable()
    print(result, flush=True)
    t.persist(out / "receipt.json", result)


if __name__ == "__main__":
    main()
