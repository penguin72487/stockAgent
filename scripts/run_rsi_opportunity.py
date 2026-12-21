"""Bounded opportunity study. The original v4 release owns features, roster, clocks and financial execution."""

import argparse
import fcntl
import os
import sys
import time
import traceback
from pathlib import Path
import numpy as np
import torch
import polars as pl

if __package__:
    from scripts import run_rsi_inventory as v
    from stockagent.research import opportunity_policy as policy
else:
    import run_rsi_inventory as v
    import opportunity_policy as policy

d = v.d
t = v.t
need = v.need
CLOCKS = v.CLOCKS
ROOT = Path(__file__).resolve().parents[1]
FILES = [
    "configs/research/rsi_opportunity.json",
    "scripts/run_rsi_opportunity.py",
    "stockagent/research/opportunity_policy.py",
]
WORK = {}
CLOCK_DIR = "data_tw_index_futures/training_prepared/tw_futures_universe765_20261027_v1/execution_existing_source_v22_20261120_v2"


def seal():
    r = t.read(ROOT / FILES[0])
    previous = v.seal()
    need(
        t.digest(previous) == r["engine"]
        and r["architecture"] == {"basis": "interaction", "memory": "recent"}
        and r["horizon"] == policy.HORIZON,
        "signature",
    )
    old = Path(os.environ["HOME_REPO"]) / previous["cfg"]["root"]
    need(
        t.digest(t.read(old / "study.json")) == r["parent"]
        and t.sha256_file(old / "selection.json")
        == "64c4700b22abf51a7b27e59ec5c564701ac40fbc434dba818dc449766159f0e9",
        "unknown parent",
    )
    selection = t.read(old / "selection.json")["validation"]
    return dict(
        config=r,
        controls={k: selection[k]["policy"] for k in r["controls"]},
        engine=previous,
        program={f: t.sha256_file(ROOT / f) for f in FILES},
    )


def exclusions(data, c, n):
    path = Path(os.environ["HOME_REPO"]) / CLOCK_DIR / c / "entries.parquet"
    pin = t.read(data.root / data.cfg["source"] / c / "manifest.json")["metadata"][
        "decision_clock_contract"
    ]["entries_sha256"]
    need(t.sha256_file(path) == pin, "entry digest")
    marks = (
        pl.scan_parquet(path)
        .filter(pl.col("status") == "unverified_execution_quarantined")
        .select("date", "symbol")
        .collect()
    )
    i = data.days.searchsorted(marks["date"].to_numpy())
    j = marks["symbol"].str.slice(-4).cast(pl.Int32).to_numpy() - 1
    keep = i < n
    mask = np.zeros((n, 2816), bool)
    mask[i[keep], j[keep]] = True
    return mask


def arrange(data, r, stage, frozen=None, fast=True, profile=False):
    fitting = frozen is None
    meta = v.prepare(
        data,
        r["engine"],
        stage,
        fitted=None if fitting else frozen["base"],
        fast=fast,
        profile=profile,
    )
    n = 117 if profile else 1972
    if not profile:
        old = data.root / r["engine"]["cfg"]["root"]
        need(
            meta["head_sha"] == t.read(old / "fit/axis.json")["head_sha"],
            "changed base coefficients",
        )
    waits = {}
    coefs = {}
    events = {}
    for c in CLOCKS:
        state = v.STATE["features"][c]
        if fitting:
            targets = policy.duration_targets(
                state, v.STATE["clocks"][c], exclusions(data, c, n), n
            )
            events[c] = {k: value["stats"] for k, value in targets.items()}
            coefs[c] = policy.learn(state, targets, n, fast=fast)
        else:
            coefs[c] = frozen["wait"][c]
        waits[c] = policy.predict(
            state, coefs[c], n, not profile and stage in ("diagnostic", "review")
        )
    heads = dict(base=v.STATE["models"], wait=coefs)
    meta.update(wait_labels=events, model_sha=t.digest(heads))
    WORK.clear()
    WORK.update(waits=waits, registry=r, heads=heads)
    return meta


def packet(model, c, case):
    if model in WORK["registry"]["controls"].values():
        return v.actions(model, c)
    return policy.packet(
        model, v.STATE["features"][c], v.STATE["pred"][c], WORK["waits"][c], case
    )


def inventory(m, w, ledger):
    # Count only continuing quantity from identifiable earlier units, with no made-up exit.
    di = torch.from_numpy(m.calendar.decision_indices)
    e = m.execution
    tails = ledger.residual_contract_quantities_history
    old = torch.cat([torch.zeros_like(tails[:1]), tails[:-1]])[di]
    mapping = e[..., 29].long()
    carry = old.gather(1, (mapping - 1).clamp(0, w.size(1) - 1))
    carry = torch.where((mapping > 0) & (e[..., 30] == e[..., 31]), carry, 0)
    held = tails[di]
    keep = held * carry > 0
    can = (
        (e[..., 1] > 0.5)
        & (e[..., 8] >= 1)
        & torch.where(carry > 0, e[..., 19] > 0.5, e[..., 18] > 0.5)
    )
    groups = e[..., 9].round().long().clamp(0, w.size(1) - 1)
    desired = torch.zeros_like(w).scatter_add_(1, groups, w).gather(1, groups)
    retain = desired * carry > 0

    def counts(mask):
        return mask.sum(1).tolist()

    return dict(
        held_days=counts(held != 0),
        continuing=counts(keep),
        exit_unavailable=counts(keep & ~can & ~retain),
        retained_with_exit=counts(keep & can & retain),
        ambiguous=counts(keep & (can != retain)),
        negative_end=((held.float() * e[..., 13].nan_to_num()).sum(1) < 0).tolist(),
    )


@torch.inference_mode()
def run_arm(model, c, case="none"):
    m = v.STATE["clocks"][c]
    x = packet(model, c, case)
    with v.ip.numerical_packet():
        if "prefix" in v.STATE and x.ndim == 3:
            y = v.throughput.continuation(m, x, v.STATE["prefix"][c])
        else:
            y = t.source.run_futures_account_calendar_torch(
                m.calendar,
                x,
                m.execution,
                m.events,
                initial_capital=1e7,
                return_weights_history=True,
                return_margin_audit=False,
            )
    l = y.account_ledger
    di = torch.from_numpy(m.calendar.decision_indices)
    w = x if x.ndim == 2 else l.requested_weights_history[di]
    need(
        torch.isfinite(w).all()
        and (w.abs().sum(1) <= 0.200003).all()
        and not w[~m.observed.eligible].count_nonzero(),
        "bad request",
    )
    stage = v.STATE["stage"]
    row = d.evidence(m, w, y, stage, WORK["registry"]["engine"]["tape"])
    sha = t.source.digest
    tail = l.residual_contract_quantities_history
    row.update(packet_sha=sha(x.numpy()), residual_sha=sha(tail.numpy()))
    if stage == "validation":
        row["prefix"].update(
            packet_sha=sha(x[:1972].numpy()),
            residual_sha=sha(tail[: row["prefix"]["account_days"]].numpy()),
        )
    if stage != "fit":
        row["inventory"] = inventory(m, w, l)
    return row


def population(cfg, g, elite):
    out = {}
    for name in cfg["models"]:
        parents = [
            d.NumericPolicy(d.p.GATE, tuple(x["parameters"])) for x in elite[name]
        ]
        for i, vv in enumerate(
            d.generation(d.p.GATE, cfg["seed"], g, parents, cfg["population"])
        ):
            out[f"{name}.{i}"] = policy.payload(name, vv.parameters)
    return out


def run_batch(pool, root, r, meta, stage, models, *, g=None, ablation=False):
    cases = {k: (k if ablation else "none") for k in models}
    ids = {
        k: t.digest(model if cases[k] == "none" else [model, k])
        for k, model in models.items()
    }
    paths = {k: root / stage / (h + ".json") for k, h in ids.items()}
    missing = [k for k in models if not paths[k].exists()]
    runs = v.throughput.split_clocks(
        pool,
        sys.modules[__name__],
        [models[k] for k in missing],
        [cases[k] for k in missing],
    )

    def make(k, arms):
        raw = dict(
            study=t.digest(r),
            policy=models[k],
            stage=stage,
            case=cases[k],
            heads=meta["model_sha"],
            arms=arms,
        )
        return dict(record=raw, sha256=t.digest(raw))

    for i, (k, arms) in enumerate(zip(missing, runs, strict=True), 1):
        t.persist(paths[k], make(k, arms))
        if i % 4 == 0 or i == len(missing):
            d.status(root, stage, generation=g, finished=i, scheduled=len(missing))
    records = {}
    for k, p in paths.items():
        doc = t.read(p)
        arms = doc["record"]["arms"]
        need(doc == make(k, arms), "cached trajectory drift")
        records[k] = dict(id=ids[k], family=k, policy=models[k], receipt=doc["sha256"])
        if stage in ("fit", "validation"):
            records[k]["scores"] = d.score(
                arms, meta["dates"], stage, r["engine"]["tape"]["evaluation"]
            )
        else:
            records[k]["measures"] = t.summarize(arms, 0)
    return records


def study(root, r):
    cfg = r["config"]
    data = v.throughput.ParallelSource(r["engine"]["tape"])
    meta = arrange(data, r, "fit")
    t.persist(root / "heads.json", WORK["heads"])
    t.persist(root / "fit" / "axis.json", meta)
    elite = {k: [] for k in cfg["models"]}
    bank = {k: [] for k in elite}
    with d.pool(cfg["workers"]) as pool:
        for g in range(cfg["generations"]):
            results = run_batch(
                pool, root, r, meta, "fit", population(cfg, g, elite), g=g
            )
            for name in elite:
                rows = d.rank(
                    [
                        dict(vv, family=name)
                        for k, vv in results.items()
                        if k.startswith(name + ".")
                    ]
                )
                need(len(rows) >= cfg["elite"], "insufficient solvent trials")
                elite[name] = [v["policy"] for v in rows[: cfg["elite"]]]
                bank[name].extend(rows)
            t.persist(root / f"generation-{g}.json", results)
    best = {k: d.rank(rows)[0] for k, rows in bank.items()}
    t.persist(root / "fit-lock.json", best)
    models = {**r["controls"], **{k: v["policy"] for k, v in best.items()}}
    for k, model in models.items():
        t.persist(
            root / "models" / (k + ".json"),
            dict(policy=model, heads=meta["model_sha"], study=t.digest(r)),
        )
    frozen = t.read(root / "heads.json")
    meta = arrange(data, r, "validation", frozen)
    t.persist(root / "validation" / "axis.json", meta)
    with d.pool(12) as pool:
        rows = run_batch(pool, root, r, meta, "validation", models)
        for k in best:
            d.check_prefix(root, rows[k])
            old = t.read(root / "fit" / (rows[k]["id"] + ".json"))["record"]["arms"]
            ext = t.read(root / "validation" / (rows[k]["id"] + ".json"))["record"][
                "arms"
            ]
            need(
                all(
                    all(old[c][j] == value for j, value in ext[c]["prefix"].items())
                    for c in CLOCKS
                ),
                "changed actions or inventories",
            )
        for k in r["controls"]:
            h = rows[k]["id"] + ".json"
            ref = t.read(data.root / r["engine"]["cfg"]["root"] / "validation" / h)[
                "record"
            ]["arms"]
            now = t.read(root / "validation" / h)["record"]["arms"]
            need(
                all(
                    all(
                        ref[c][j] == now[c][j]
                        for j in (
                            "action_sha",
                            "lots_sha",
                            "residual_sha",
                            "log_returns",
                            "terminal",
                            "turnover",
                        )
                    )
                    for c in CLOCKS
                ),
                "changed control",
            )
        sel = dict(
            study=t.digest(r),
            decision=d.decide(
                [x for k, x in rows.items() if k != "cash"],
                r["engine"]["tape"]["evaluation"],
            ),
            validation=rows,
        )
        data.stable()
        t.persist(root / "selection.json", sel)
        fixed = run_batch(
            pool,
            root,
            r,
            meta,
            "validation",
            {k: models["freedom"] for k in cfg["interventions"]},
            ablation=True,
        )
        t.persist(root / "interventions.json", fixed)
    history = {}
    for period in ("diagnostic", "review"):
        need(t.read(root / "selection.json") == sel, "unlocked")
        meta = arrange(data, r, period, frozen)
        t.persist(root / period / "axis.json", meta)
        with d.pool(12) as pool:
            history[period] = run_batch(pool, root, r, meta, period, models)
    data.stable()
    need(r == seal(), "source drift")
    report = dict(
        study=t.digest(r), selection=t.digest(sel), history=history, armed=False
    )
    t.persist(root / "report.json", report)
    d.status(root, "complete", report=t.digest(report), decision=sel["decision"])


def main():
    arg = argparse.ArgumentParser()
    arg.add_argument("mode", choices=["plan", "run"])
    arg.add_argument("--expected")
    a = arg.parse_args()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    reg = seal()
    identity = t.digest(reg)
    if a.mode == "plan":
        print(identity)
        return
    need(identity == a.expected, "registry")
    root = Path(os.environ["HOME_REPO"]) / reg["config"]["root"] / "overnight"
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        t.persist(root / "study.json", reg)
        need(not (root / "report.json").exists(), "already closed")
        start = time.perf_counter()
        try:
            d.status(root, "prepare", study=identity, pid=os.getpid())
            study(root, reg)
        except Exception:
            t.persist(
                root / ("failure-" + str(time.time_ns()) + ".json"),
                dict(error=traceback.format_exc()),
            )
            d.status(root, "failed")
            raise
        finally:
            print(time.perf_counter() - start, flush=True)


if __name__ == "__main__":
    main()
