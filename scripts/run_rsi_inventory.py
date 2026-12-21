"""One sealed inventory experiment. Number-only inference and outcomes from the original whole-lot executor."""

from __future__ import annotations

import argparse
import sys
import fcntl
import gc
import os
from pathlib import Path
import time
import traceback

import torch
import numpy as np
from downloader.artifact_io import sha256_file

if __package__:
    from scripts import run_rsi_demand as d
    from stockagent.research import inventory_policy as ip
    from stockagent.research import inventory_throughput as throughput
else:
    import run_rsi_demand as d
    import inventory_policy as ip
    import inventory_throughput as throughput
t = d.t
need = d.need
ROOT = Path(__file__).resolve().parents[1]
FILES = (
    "configs/research/rsi_inventory.json",
    "stockagent/research/inventory_policy.py",
    "scripts/run_rsi_inventory.py",
    "stockagent/research/inventory_throughput.py",
    "scripts/benchmark_rsi_inventory.py",
)
STATE = {}
CLOCKS = ("0845", "0900")


def seal():
    cfg = t.read(ROOT / FILES[0])
    parent = t.read(d.ROOT / d.FILES[0])
    need(t.digest(d.seal(parent)) == cfg["parent"], "incorrect execution release")
    prev = Path(os.environ["HOME_REPO"]) / cfg["previous"]
    need(
        t.read(prev / "models/gate.json") == cfg["gate"]
        and t.digest(t.read(prev / "study.json")) == cfg["parent"],
        "control drift",
    )
    need(
        Path(ip.__file__).resolve() == ROOT / FILES[1]
        and ip.BLOCK == cfg["block"]
        and cfg["decisions"] == parent["periods"]["fit"][2]
        and cfg["cutoff"] == parent["periods"]["fit"][1],
        "horizon drift",
    )
    need(
        cfg["challenge"] == dict(mapping="interaction", memory="recent"),
        "unsupported structure",
    )
    return dict(
        cfg=cfg,
        program={p: sha256_file(ROOT / p) for p in FILES},
        tape=parent,
        abi=ip.ABI,
    )


def twin(data, stage, prior):
    # Decode the common observations exactly once. Both raw stores were checked independently.
    start = data.cfg["periods"][stage][0]
    n = data.cfg["periods"][stage][2]
    first = int(data.days.searchsorted(np.datetime64(start)))
    sl = slice(first, first + n)
    a, b = [data.clock[c] for c in CLOCKS]
    for key in ("account_dates", "account_only_mask"):
        need(np.array_equal(a[key], b[key]), "different accounting calendar")
    need(
        np.array_equal(a["candidate_mask"][sl], b["candidate_mask"][sl]),
        "eligibility discrepancy",
    )
    for col in (1, 2, 7, 8, 18, 22):
        left, right = (v["candidate_features"][sl, :, col] for v in (a, b))
        need(
            np.array_equal(left.view(np.uint32), right.view(np.uint32)),
            "different observable column " + str(col),
        )
    days = prior.calendar.decision_dates
    event = b["account_dates"][b["account_only_mask"]]
    i, j = event.searchsorted([days[0], days[-1] + np.timedelta64(1, "D")])
    m = t.source.Market(
        prior.observed,
        prior.calendar,
        torch.from_numpy(b["integer_execution"][sl].copy()),
        torch.from_numpy(b["account_only_integer_execution"][i:j].copy()),
    )
    need(m.execution.data_ptr() != prior.execution.data_ptr(), "account aliases")
    return m


def prepare(
    data, registry, stage, *, fitted=None, fast=True, profile=False, prefix=True
):
    STATE.clear()
    gc.collect()
    cfg = registry["cfg"]
    cut = 117 if profile else cfg["decisions"]
    need(
        (fitted is None) == (stage in ("timing", "fit")),
        "only train on the registered fit segment",
    )
    need((stage == "timing") == (profile and fitted is None), "benchmark identity")
    data.stable()
    models = {}
    memories = {}
    clocks = {}
    stats = {}
    features = {}
    for c in CLOCKS:
        if fast and c == CLOCKS[1]:
            m = twin(data, stage, clocks["0845"])
            s = features["0845"]
        else:
            m, im = data.market(stage, c)
            i, j = m.observed.eligible.nonzero(as_tuple=True)
            start = int(data.days.searchsorted(m.calendar.decision_dates[0]))
            fields = data.clock[c]["candidate_features"][start + i.numpy(), j.numpy()]
            s = ip.features(
                m.observed, im, torch.from_numpy(fields[:, [2, 7, 8]]), fast=fast
            )
        clocks[c] = m
        features[c] = s
        valid = m.observed.eligible
        stats[c] = dict(
            eligible=int(valid.sum()),
            rms=t.source.digest(s["rms_id"].numpy()),
            dates=len(valid),
            calendar=m.calendar.fingerprint,
        )
        if fitted is None:
            y, ok, steps = ip.labels(s, m, cut)
            stats[c]["labels"] = int(ok.sum())
            coeff = {
                name: ip.moments(
                    s[name],
                    y,
                    ok,
                    steps,
                    cut,
                    recent=(name == "interaction"),
                    fast=fast,
                )
                for name in ("core", "interaction")
            }
        else:
            coeff = {
                k: torch.tensor(v, dtype=torch.float32) for k, v in fitted[c].items()
            }
        models[c] = {k: v.tolist() for k, v in coeff.items()}
        memories[c] = {
            k: ip.predict(
                s[k],
                s["i"],
                w,
                cut,
            )
            if stage in ("fit", "timing", "validation") or profile
            else ip.predict(s[k], s["i"], w[-1:], 0)
            for k, w in coeff.items()
        }
    STATE.update(
        cfg=cfg,
        stage=stage,
        models=models,
        clocks=clocks,
        features=features,
        pred=memories,
        registry=registry,
        fast=fast,
        profile=profile,
    )
    if prefix and fast and stage in ("fit", "timing"):
        with ip.numerical_packet():
            STATE["prefix"] = {
                c: throughput.flat_prefix(market, ip.BLOCK, ip.WIDTH)
                for c, market in clocks.items()
            }
    data.stable()
    return dict(
        dates=m.calendar.decision_dates.astype(str).tolist(),
        stats=stats,
        actual_decodes=1 if fast else 2,
        head_sha=t.digest(models),
    )


def policy_bank(cfg):
    return dict(gate=cfg["gate"], cash=dict(abi="zero_budget"))


def offers(cfg, generation, elite):
    result = {}
    for name in ip.FAMILIES:
        parents = [
            d.NumericPolicy(d.p.GATE, tuple(v["parameters"])) for v in elite[name]
        ]
        spec = cfg["fit"]
        for k, x in enumerate(
            d.generation(
                d.p.GATE, spec["seed"], generation, parents, spec["population"]
            )
        ):
            result[name + "." + str(k)] = ip.Policy(name, x.parameters).encode()
    return result


def actions(payload, c, ablation="none"):
    m = STATE["clocks"][c]
    if payload == STATE["cfg"]["gate"]:
        v = d.p.Policy.decode(payload)
        return d.NumericPolicy(d.p.GATE, v.params).request(m.observed, 0.2)
    if payload == {"abi": "zero_budget"}:
        return torch.zeros_like(m.observed.stock)
    model = ip.Policy.decode(payload)
    basis = "interaction" if model.family == "regime" else "core"
    return model.packet(
        STATE["features"][c], STATE["pred"][c][basis], ablation=ablation
    )


@torch.inference_mode()
def run_arm(payload, c, ablation="none"):
    market = STATE["clocks"][c]
    packet = actions(payload, c, ablation)
    with ip.numerical_packet():
        if "prefix" in STATE and packet.ndim == 3:
            run = throughput.continuation(market, packet, STATE["prefix"][c])
        else:
            run = t.source.run_futures_account_calendar_torch(
                market.calendar,
                packet,
                market.execution,
                market.events,
                initial_capital=1.0e7,
                return_weights_history=True,
                return_margin_audit=False,
            )
    l = run.account_ledger
    di = torch.from_numpy(market.calendar.decision_indices)
    w = packet if packet.ndim == 2 else l.requested_weights_history[di]
    need(
        torch.isfinite(w).all()
        and (w.abs().sum(1) <= 0.200003).all()
        and not w[~market.observed.eligible].count_nonzero(),
        "invalid margin request",
    )
    stage = STATE["stage"]
    result = d.evidence(market, w, run, stage, STATE["registry"]["tape"])
    carry = l.residual_contract_quantities_history
    need(carry is not None and torch.equal(carry, carry.round()), "missing carry")
    result["residual_sha"] = t.source.digest(carry.numpy())
    result["packet_sha"] = t.source.digest(packet.numpy())
    if stage == "validation":
        k = result["prefix"]["account_days"]
        result["prefix"]["residual_sha"] = t.source.digest(carry[:k].numpy())
        result["prefix"]["packet_sha"] = t.source.digest(
            packet[: STATE["cfg"]["decisions"]].numpy()
        )
    if stage != "fit":
        ending = carry[di]
        signed = (ending.float() * market.execution[..., 13].nan_to_num()).sum(1)
        result.update(
            residual_lots=ending.abs().sum(1).tolist(),
            end_im=signed.tolist(),
            turnover_daily=l.turnovers[di].double().tolist(),
        )
    return result


def envelope(key, payload, arms, registry, info, stage, condition):
    raw = dict(
        study=t.digest(registry),
        policy=payload,
        stage=stage,
        intervention=condition,
        heads=info["head_sha"],
        arms=arms,
    )
    doc = dict(record=raw, sha256=t.digest(raw))
    return doc


def batch(
    pool, out, registry, info, stage, requests, *, conditions=None, generation=None
):
    paths = {}
    results = {}
    wait = []
    conditions = conditions or {}
    for k, v in requests.items():
        condition = conditions.get(k, "none")
        h = t.digest(v) if condition == "none" else t.digest([v, condition])
        path = out / stage / (h + ".json")
        paths[k] = path, h
        if not path.exists():
            wait.append((k, v, condition))
    jobs = throughput.split_clocks(
        pool, sys.modules[__name__], [x[1] for x in wait], [x[2] for x in wait]
    )
    for n, ((k, v, condition), arms) in enumerate(zip(wait, jobs, strict=True), 1):
        doc = envelope(k, v, arms, registry, info, stage, condition)
        t.persist(paths[k][0], doc)
        if n % 4 == 0 or n == len(wait):
            d.status(out, stage, finished=n, scheduled=len(wait), generation=generation)
    for k, v in requests.items():
        path, h = paths[k]
        doc = t.read(path)
        row = doc["record"]
        need(
            envelope(
                k, v, row["arms"], registry, info, stage, conditions.get(k, "none")
            )
            == doc,
            "untrusted cached result",
        )
        results[k] = dict(id=h, family=k, policy=v, receipt=doc["sha256"])
        if stage in ("fit", "validation"):
            results[k]["scores"] = d.score(
                row["arms"], info["dates"], stage, registry["tape"]["evaluation"]
            )
        else:
            results[k]["measures"] = t.summarize(row["arms"], 0)
    return results


def both(policy, condition="none"):
    return {c: run_arm(policy, c, condition) for c in CLOCKS}


def study(out, registry):
    data = throughput.ParallelSource(registry["tape"])
    cfg = registry["cfg"]
    spec = cfg["fit"]
    info = prepare(data, registry, "fit")
    t.persist(out / "fit" / "axis.json", info)
    t.persist(out / "heads.json", STATE["models"])
    elite = {k: [] for k in ip.FAMILIES}
    archive = {k: [] for k in ip.FAMILIES}
    with d.pool(spec["workers"]) as pool:
        for g in range(spec["generations"]):
            rows = batch(
                pool, out, registry, info, "fit", offers(cfg, g, elite), generation=g
            )
            for k in ip.FAMILIES:
                ranked = d.rank(
                    [
                        dict(v, family=k)
                        for key, v in rows.items()
                        if key.startswith(k + ".")
                    ]
                )
                need(len(ranked) >= spec["elite"], "insufficient solvent trials")
                elite[k] = [v["policy"] for v in ranked[: spec["elite"]]]
                archive[k].extend(ranked)
            t.persist(out / f"generation-{g}.json", rows)
    best = {k: d.rank(v)[0] for k, v in archive.items()}
    winners = {**policy_bank(cfg), **{k: v["policy"] for k, v in best.items()}}
    t.persist(out / "fit-lock.json", best)
    for k, v in winners.items():
        t.persist(
            out / "models" / (k + ".json"),
            dict(policy=v, heads=info["head_sha"], study=t.digest(registry)),
        )
    fitted = t.read(out / "heads.json")
    info = prepare(data, registry, "validation", fitted=fitted)
    t.persist(out / "validation" / "axis.json", info)
    with d.pool(min(spec["workers"], len(winners) * len(CLOCKS))) as pool:
        rows = batch(pool, out, registry, info, "validation", winners)
        for k in best:
            d.check_prefix(out, rows[k])
            fit = t.read(out / "fit" / (best[k]["id"] + ".json"))["record"]["arms"]
            val = t.read(out / "validation" / (best[k]["id"] + ".json"))["record"][
                "arms"
            ]
            for c in CLOCKS:
                need(
                    all(fit[c][a] == value for a, value in val[c]["prefix"].items()),
                    "residual or packet drift " + k,
                )
        gate = t.read(out / "validation" / (rows["gate"]["id"] + ".json"))["record"][
            "arms"
        ]
        prior = t.read(
            Path(os.environ["HOME_REPO"])
            / cfg["previous"]
            / "validation"
            / (rows["gate"]["id"] + ".json")
        )["record"]["arms"]
        need(
            all(
                all(
                    gate[c][col] == old
                    for col, old in prior[c].items()
                    if col != "prefix"
                )
                for c in CLOCKS
            ),
            "fixed control changed",
        )
        need(
            all(
                x["active"] == 0 and x["net"] == 0
                for x in rows["cash"]["scores"]["clocks"].values()
            ),
            "nonzero cash control",
        )
        decision = d.decide(
            [v for k, v in rows.items() if k != "cash"], registry["tape"]["evaluation"]
        )
        selection = dict(study=t.digest(registry), validation=rows, decision=decision)
        data.stable()
        t.persist(out / "selection.json", selection)
        items = {k: winners["regime"] for k in cfg["hypotheses"]["interventions"]}
        fixed = batch(
            pool,
            out,
            registry,
            info,
            "validation",
            items,
            conditions={k: k for k in items},
        )
        t.persist(out / "interventions.json", fixed)
    history = {}
    for stage in ("diagnostic", "review"):
        need(t.read(out / "selection.json") == selection, "changed selection")
        info = prepare(data, registry, stage, fitted=fitted)
        t.persist(out / stage / "axis.json", info)
        with d.pool(min(spec["workers"], len(winners) * len(CLOCKS))) as pool:
            history[stage] = batch(pool, out, registry, info, stage, winners)
    data.stable()
    need(seal() == registry, "program change")
    report = dict(
        study=t.digest(registry),
        retrospective=history,
        selection=t.digest(selection),
        armed=False,
    )
    t.persist(out / "report.json", report)
    d.status(out, "complete", report=t.digest(report), decision=decision)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["plan", "run", "profile"])
    parser.add_argument("--out", type=Path)
    parser.add_argument("--expected")
    a = parser.parse_args()
    if a.action == "profile":
        from benchmark_rsi_inventory import run

        need(
            a.expected and a.out and a.out.is_absolute(),
            "pin and fresh absolute destination required",
        )
        a.out.mkdir(exist_ok=False, parents=True)
        run(a.out, a.expected, "prefix")
        return
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    registry = seal()
    pin = t.digest(registry)
    if a.action == "plan":
        print(pin)
        return
    need(pin == a.expected, "unsealed")
    root = Path(os.environ["HOME_REPO"]) / registry["cfg"]["root"]
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        t.persist(root / "study.json", registry)
        need(not (root / "report.json").exists(), "already closed")
        start = time.perf_counter()
        try:
            d.status(root, "preflight", pid=os.getpid(), study=pin)
            study(root, registry)
        except Exception:
            t.persist(
                root / ("failure-" + str(time.time_ns()) + ".json"),
                dict(error=traceback.format_exc(), at=t.stamp()),
            )
            d.status(root, "failed")
            raise
        finally:
            print("elapsed", time.perf_counter() - start, flush=True)


if __name__ == "__main__":
    main()
