"""Offline numerical experiment on the enrolled Vast host. No model-service or order interface."""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
import fcntl
import gc
import inspect
import multiprocessing as mp
import os
from pathlib import Path
import time
import traceback

import numpy as np
import torch
from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.research.numeric_policy import generation, NumericPolicy

if __package__:
    from scripts import run_rsi_trading as t
    from stockagent.research import demand_policy as p
    from stockagent.research.demand_source import Dataset, need
else:
    import run_rsi_trading as t
    import demand_policy as p
    from demand_source import Dataset, need

ROOT = Path(__file__).resolve().parents[1]
FILES = (
    "configs/research/rsi_demand.json",
    "scripts/run_rsi_demand.py",
    "stockagent/research/demand_source.py",
    "stockagent/research/demand_policy.py",
)
MARKETS = {}
STATES = {}
OPTIONS = {}


def prepare(data, stage, share=True):
    MARKETS.clear()
    STATES.clear()
    gc.collect()
    OPTIONS.update(stage=stage, config=data.cfg, share=share)
    anchor = None
    for clock in data.cfg["clocks"]:
        market, known = data.market(stage, clock)
        obs = market.observed
        items = (obs.eligible, obs.stock, obs.future, known)
        if anchor is None:
            anchor = items
        else:
            need(
                all(torch.equal(a, b) for a, b in zip(items, anchor)),
                "unshareable inputs",
            )
        MARKETS[clock] = market
        STATES[clock] = (
            next(iter(STATES.values()))
            if share and STATES
            else p.pack(obs, known, data.cfg["evaluation"]["capital"])
        )
    return market.calendar.decision_dates.astype(str).tolist()


def evidence(m, w, run, stage, cfg):
    ledger = run.account_ledger
    q = ledger.contract_quantities_history
    r = run.decision_log_returns.double().numpy()
    need(
        np.isfinite(r).all() and torch.isfinite(q).all() and torch.equal(q, q.round()),
        "invalid ledger",
    )
    h = q[torch.from_numpy(m.calendar.decision_indices)]
    a = (h > 0).any(1)
    b = (h < 0).any(1)
    sha = t.source.digest
    raw = dict(
        log_returns=r.tolist(),
        active=(a | b).tolist(),
        long=a.tolist(),
        short=b.tolist(),
        both=(a & b).tolist(),
        action_sha=sha(w.numpy()),
        lots_sha=sha(q.numpy()),
        calendar=m.calendar.fingerprint,
        terminal=float(ledger.final_equity_scale),
        alive=bool(ledger.final_alive),
        account_days=len(q),
        terminal_lots=int(q[-1].abs().sum()),
        turnover=float(ledger.turnovers.double().sum()),
    )
    if stage == "validation":
        n = cfg["periods"]["fit"][2]
        k = int(m.calendar.decision_indices[n - 1]) + 1
        raw["prefix"] = dict(
            action_sha=sha(w[:n].numpy()), lots_sha=sha(q[:k].numpy()), account_days=k
        )
    if stage != "fit":
        group = m.execution[..., 9].round().long().clamp(0, h.size(1) - 1)
        im = m.execution[..., 11].nan_to_num()
        req = torch.zeros_like(w).scatter_add_(1, group, w)
        held = torch.zeros_like(w).scatter_add_(1, group, h.float() * im)
        raw.update(
            net_target=req.sum(1).tolist(),
            net_held_twd=held.sum(1).tolist(),
            group_gross=req.abs().sum(1).tolist(),
            no_position=(req.abs() * (held == 0)).sum(1).tolist(),
            held_lots=h.abs().sum(1).tolist(),
        )
    return raw


@torch.inference_mode()
def evaluate(payload):
    policy = p.Policy.decode(payload)
    rules = OPTIONS["config"]["evaluation"]
    arms = {}
    weights = None
    for c, m in MARKETS.items():
        if weights is None or not OPTIONS["share"]:
            weights = policy.request(STATES[c], rules["margin_cap"])
        y = t.source.run_futures_account_calendar_torch(
            m.calendar,
            weights,
            m.execution,
            m.events,
            initial_capital=float(rules["capital"]),
            return_weights_history=True,
            return_margin_audit=False,
        )
        arms[c] = evidence(m, weights, y, OPTIONS["stage"], OPTIONS["config"])
        del y
    return arms


def draws(cfg, layout, i, parents):
    spec = cfg["fit"]
    elite = [NumericPolicy(p.GATE, tuple(x["parameters"])) for x in parents]
    return [
        p.Policy(layout, q.parameters).encode()
        for q in generation(p.GATE, spec["seed"], i, elite, spec["population"])
    ]


def score(arms, dates, stage, rules):
    need(stage in ("fit", "validation"), "cannot rank retrospective data")
    valid = stage == "validation"
    start = dates.index(rules["start_validation"]) if valid else 0
    border = int(np.searchsorted(dates, rules["windows"][int(valid)]))
    need(start < border < len(dates) and set(arms) == {"0845", "0900"}, "bad split")
    s = t.summarize(arms, start)
    blocks = {}
    for c, raw in arms.items():
        arr = np.asarray(raw["log_returns"])
        need(len(arr) == len(dates), "partial account")
        blocks[c] = [t.verify.metrics(x) for x in (arr[start:border], arr[border:])]
    return dict(
        **s,
        blocks=blocks,
        alive=all(r["alive"] for r in arms.values()),
        minimum=min(a["bp"] for vals in blocks.values() for a in vals),
    )


def rank(rows):
    return sorted(
        (x for x in rows if x["scores"]["alive"]),
        key=lambda x: (-x["scores"]["minimum"], -x["scores"]["worst_bp"], x["id"]),
    )


def decide(rows, rules):
    ranked = rank(rows)
    survivors = [
        x["family"]
        for x in ranked
        if x["scores"]["minimum"] > rules["min_bp"]
        and x["scores"]["worst_mdd"] >= -rules["max_mdd"]
    ]
    return dict(
        ordered=[x["family"] for x in ranked],
        survivors=survivors,
        choice=survivors[0] if survivors else "cash",
        armed=False,
    )


def fixed_pairs(winners):
    paired = {}
    for family in ("gate", "split", "split_lots"):
        old = winners[family]
        layout = dict(old["layout"], lot_aware=not old["layout"]["lot_aware"])
        paired[family + "_toggle"] = dict(old, layout=layout)
    return paired


def seal(cfg):
    _, _, _, base = t.setup()
    need(
        t.digest(base) == cfg["release"]
        and cfg["instance"] == os.environ["CONTAINER_ID"]
        and cfg["evaluation"]["armed"] is False,
        "runtime or permissions",
    )
    need(
        Path(p.__file__).resolve() == ROOT / "stockagent/research/demand_policy.py"
        and Path(inspect.getfile(Dataset)).resolve()
        == ROOT / "stockagent/research/demand_source.py"
        and Path(t.__file__).resolve().parent.parent == Path(os.environ["ARCH"]),
        "wrong numerical runtime",
    )
    return dict(
        spec=cfg,
        new={k: sha256_file(ROOT / k) for k in FILES},
        base=base,
        layouts=p.make_layouts(cfg["encoders"]),
    )


def pool(count):
    return ProcessPoolExecutor(max_workers=count, mp_context=mp.get_context("fork"))


def status(out, stage, **kwargs):
    note = dict(stage=stage, updated=t.stamp(), **kwargs)
    atomic_write_json(out / "progress.json", note, durable=True, mode=0o600)
    print(note, flush=True)


def batch(pool, out, registry, stage, requests, dates, **kw):
    waiting = {}
    scores = {}
    who = t.digest(registry)
    for name, payload in requests.items():
        h = t.digest(payload)
        path = out / stage / (h + ".json")
        if not path.exists():
            waiting[pool.submit(evaluate, payload)] = (path, payload)
    for i, fut in enumerate(as_completed(waiting), 1):
        path, payload = waiting[fut]
        row = dict(study=who, stage=stage, policy=payload, arms=fut.result())
        t.persist(path, dict(record=row, sha256=t.digest(row)))
        if i % 4 == 0 or i == len(waiting):
            status(out, stage, finished=i, scheduled=len(waiting), **kw)
    for name, payload in requests.items():
        h = t.digest(payload)
        d = t.read(out / stage / (h + ".json"))
        row = d["record"]
        need(
            row["study"] == who
            and row["stage"] == stage
            and row["policy"] == payload
            and d["sha256"] == t.digest(row),
            "unverified row",
        )
        scores[name] = dict(id=h, family=name, policy=payload, receipt=d["sha256"])
        if stage in ("fit", "validation"):
            scores[name]["scores"] = score(
                row["arms"], dates, stage, registry["spec"]["evaluation"]
            )
        else:
            scores[name]["measures"] = t.summarize(row["arms"], 0)
    return scores


def check_prefix(out, row):
    fit = t.read(out / "fit" / (row["id"] + ".json"))["record"]["arms"]
    valid = t.read(out / "validation" / (row["id"] + ".json"))["record"]["arms"]
    for c, x in fit.items():
        y = valid[c]
        need(
            all(x[k] == v for k, v in y["prefix"].items())
            and y["log_returns"][: len(x["log_returns"])] == x["log_returns"],
            "prefix drift " + row["family"] + " " + c,
        )


def execute(out, registry):
    cfg = registry["spec"]
    data = Dataset(cfg)
    spec = cfg["fit"]
    families = registry["layouts"]
    parent = {k: [] for k in families}
    history = {k: [] for k in families}
    dates = prepare(data, "fit")
    t.persist(out / "fit/dates.json", dates)
    with pool(spec["workers"]) as workers:
        for i in range(spec["generations"]):
            status(out, "population", generation=i)
            offers = {
                f"{k}.{n}": q
                for k, v in families.items()
                for n, q in enumerate(draws(cfg, v, i, parent[k]))
            }
            results = batch(workers, out, registry, "fit", offers, dates, generation=i)
            for k in families:
                ranked = rank(
                    [
                        dict(v, family=k)
                        for label, v in results.items()
                        if label.startswith(k + ".")
                    ]
                )
                need(len(ranked) >= spec["elite"], "too few surviving accounts")
                parent[k] = [r["policy"] for r in ranked[: spec["elite"]]]
                history[k].extend(ranked)
            t.persist(out / f"generation-{i}.json", results)
    best = {k: rank(v)[0] for k, v in history.items()}
    winners = {k: v["policy"] for k, v in best.items()}
    t.persist(out / "fit-lock.json", best)
    for k, q in winners.items():
        t.persist(out / "models" / (k + ".json"), q)
    dates = prepare(data, "validation")
    t.persist(out / "validation/dates.json", dates)
    with pool(len(winners)) as workers:
        scores = batch(workers, out, registry, "validation", winners, dates)
        for row in scores.values():
            check_prefix(out, row)
        selection = dict(
            validation=scores,
            decision=decide(list(scores.values()), cfg["evaluation"]),
            study=t.digest(registry),
        )
        data.stable()
        t.persist(out / "selection.json", selection)
        pairs = batch(workers, out, registry, "validation", fixed_pairs(winners), dates)
        t.persist(out / "fixed-pairs.json", pairs)
    report = dict(selection=t.digest(selection), retrospective={})
    for stage in ("diagnostic", "review"):
        need(t.read(out / "selection.json") == selection, "broken selection")
        dates = prepare(data, stage)
        t.persist(out / stage / "dates.json", dates)
        with pool(len(winners)) as workers:
            report["retrospective"][stage] = batch(
                workers, out, registry, stage, winners, dates
            )
    data.stable()
    need(seal(cfg) == registry, "program changed during study")
    t.persist(out / "report.json", report)
    status(out, "complete", selection=selection["decision"], report=t.digest(report))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["plan", "run"])
    parser.add_argument("--expected")
    args = parser.parse_args()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    cfg = t.read(ROOT / FILES[0])
    registry = seal(cfg)
    identity = t.digest(registry)
    if args.mode == "plan":
        print(identity)
        return
    need(args.expected == identity, "unfrozen registry")
    out = Path(os.environ["HOME_REPO"]) / cfg["root"]
    out.mkdir(parents=True, exist_ok=True)
    with (out / ".owner.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_NB | fcntl.LOCK_EX)
        t.persist(out / "study.json", registry)
        start = time.monotonic()
        try:
            status(out, "preflight", study=identity, pid=os.getpid())
            execute(out, registry)
        except Exception:
            t.persist(
                out / ("failure-" + str(time.time_ns()) + ".json"),
                dict(error=traceback.format_exc(), stamp=t.stamp()),
            )
            status(out, "failed")
            raise
        finally:
            print("wall seconds", time.monotonic() - start, flush=True)


if __name__ == "__main__":
    main()
