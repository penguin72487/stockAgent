"""Whole historical reference fold. All speed variants must emit the same complete receipt."""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
import os
import json
import resource
from pathlib import Path


def source_period(label):
    return {"timing": "timing", "diagnostic": "diagnostic", "reload": "diagnostic"}[
        label
    ]


def run_one(tag, target, expected, *, evaluate=None, resident=None):
    import torch
    import run_rsi_demand as d

    t = d.t
    if resident is None:
        torch.set_num_threads(1)
        torch.set_num_interop_threads(1)
    cfg = t.read(d.ROOT / d.FILES[0])
    registry = d.seal(cfg)
    d.need(t.digest(registry) == expected, "bad study")
    full = Path(os.environ["HOME_REPO"]) / cfg["root"]
    d.need(
        t.read(full / "study.json") == registry
        and t.read(full / "selection.json")["study"] == expected,
        "study not locked",
    )
    begin = time.perf_counter()
    data = d.Dataset(cfg) if resident is None else resident
    d.need(data.cfg == cfg, "resident study drift")
    data.stable()
    loaded = time.perf_counter()
    layouts = registry["layouts"]
    size = cfg["profile"]["candidate_count"] // len(layouts)
    trials = {
        f"{name}.{n}": v
        for name, l in layouts.items()
        for n, v in enumerate(d.draws(cfg, l, 0, [])[:size])
    }
    d.need(len(trials) == 24, "incomplete timing")
    nproc = {"serial": 1, "shared20": 20, "original12": 12}[tag]
    share = tag == "shared20"
    receipts = {}

    def go(stage, items):
        dates = d.prepare(data, source_period(stage), share)
        with d.pool(min(len(items), nproc)) as pool:
            rows = {}
            for label, arms in zip(
                items, pool.map(evaluate or d.evaluate, items.values())
            ):
                raw = dict(policy=items[label], arms=arms)
                digest = t.digest(raw)
                path = target / stage / (label + ".json")
                t.persist(path, raw)
                d.need(t.digest(t.read(path)) == digest, "reload drift")
                receipts[stage, label] = digest
                rows[label] = arms
        return dates, rows

    days, fit = go("timing", trials)
    picked = {}
    for family in layouts:
        candidates = [k for k in trials if k.startswith(family + ".")]
        winner = min(
            candidates,
            key=lambda k: (-t.summarize(fit[k], 0)["worst_bp"], t.digest(trials[k])),
        )
        picked[family] = trials[winner]
    t.persist(target / "models.json", picked)
    fit_end = time.perf_counter()
    dates, chosen = go("diagnostic", picked)
    d.need(dates[: len(days)] == days, "different dates")
    validation_end = time.perf_counter()
    models = t.read(target / "models.json")
    _, again = go("reload", models)
    d.need(again == chosen, "model reload mismatch")
    for arm in chosen.values():
        d.need(
            all(x["alive"] and len(x["log_returns"]) == 242 for x in arm.values()),
            "missing days",
        )
    summary = {k: t.summarize(v, len(days)) for k, v in chosen.items()}
    data.stable()
    proof = dict(
        rows={f"{s}/{k}": h for (s, k), h in receipts.items()},
        validation=summary,
        study=expected,
    )
    t.persist(target / "financial.json", proof)
    end = time.perf_counter()
    uses = [
        resource.getrusage(who)
        for who in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN)
    ]
    t.persist(
        target / "timing.json",
        dict(
            tag=tag,
            proof=t.digest(proof),
            data_s=loaded - begin,
            fit_s=fit_end - loaded,
            validation_s=validation_end - fit_end,
            reload_report_s=end - validation_end,
            cpu_s=sum(u.ru_utime + u.ru_stime for u in uses),
            largest_process_kib=max(u.ru_maxrss for u in uses),
        ),
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--study", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--one", choices=["serial", "original12", "shared20"])
    args = parser.parse_args()
    target = args.out.resolve()
    if args.one:
        run_one(args.one, target, args.study)
        return
    target.mkdir(parents=True, exist_ok=False)
    plan = json.loads(
        (Path(os.environ["NEW"]) / "configs/research/rsi_demand.json").read_bytes()
    )
    receipts = []
    for i, mode in enumerate(plan["profile"]["sequence"]):
        path = target / str(i)
        print("start", i, mode, flush=True)
        start = time.perf_counter()
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-P",
                __file__,
                "--study",
                args.study,
                "--out",
                str(path),
                "--one",
                mode,
            ],
            check=True,
        )
        elapsed = time.perf_counter() - start
        receipt = dict(json.loads((path / "timing.json").read_bytes()), wall_s=elapsed)
        receipts.append(receipt)
        print(json.dumps(receipt), flush=True)
        if receipt["proof"] != receipts[0]["proof"]:
            raise ValueError("performance candidate changed financial evidence")
        (path / "wall.json").write_text(json.dumps(receipt))
    (target / "summary.json").write_text(json.dumps(receipts, indent=2))


if __name__ == "__main__":
    main()
