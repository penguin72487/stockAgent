"""Complete same-fold comparison, including independent checkpoint replay, startup and on-disk checks."""

import argparse
import sys
from pathlib import Path
import json
import os
import time
import subprocess
import resource


def run(target, study, tag):
    import torch
    import run_rsi_inventory as o

    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    start = time.perf_counter()
    r = o.seal()
    t = o.t
    cfg = r["cfg"]
    full = Path(os.environ["HOME_REPO"]) / cfg["root"]
    original = t.read(full / "study.json")
    o.need(
        t.digest(r) == study
        and t.digest(original)
        == "2442b710b514c3d8aeb6a9f1f2198c44b2244124e13f856ed73b28b12a0f1e7e"
        and original["cfg"] == cfg
        and original["tape"] == r["tape"]
        and original["program"]["stockagent/research/inventory_policy.py"]
        == r["program"]["stockagent/research/inventory_policy.py"]
        and t.read(full / "selection.json")["study"] == t.digest(original),
        "unsealed training",
    )
    split = tag in ("parallel", "prefix")
    if split:
        from inventory_throughput import ParallelSource, split_clocks

        data = ParallelSource(r["tape"])
    else:
        data = o.d.Dataset(r["tape"])
    loaded = time.perf_counter()
    fast = tag in ("shared", "parallel", "prefix")
    outputs = {}
    prep = []

    def stage(label, models, coeff):
        ts = time.perf_counter()
        axis = o.prepare(
            data,
            r,
            "timing" if label == "fit" else "diagnostic",
            fitted=coeff,
            fast=fast,
            profile=True,
            prefix=tag == "prefix",
        )
        prep.append(time.perf_counter() - ts)
        # The number of physical decodes differs. All numeric inputs and outputs must agree.
        o.need(axis.pop("actual_decodes") == (1 if fast else 2), "wrong path")
        outputs[label + "/input"] = axis
        scores = {}
        lanes = len(models) * (2 if split else 1)
        with o.d.pool(min(lanes, cfg["fit"]["workers"])) as workers:
            results = (
                split_clocks(workers, o, models.values())
                if split
                else workers.map(o.both, models.values())
            )
            for k, arms in zip(models, results, strict=True):
                raw = dict(payload=models[k], arms=arms)
                path = target / label / (k + ".json")
                t.persist(path, raw)
                o.need(t.read(path) == raw, "changed proof")
                outputs[label + "/" + k] = t.digest(raw)
                scores[k] = t.summarize(arms, 0 if label == "fit" else 117)
        return scores

    families = o.ip.FAMILIES
    group = o.offers(cfg, 0, {k: [] for k in families})
    o.need(len(group) == cfg["performance"]["count"], "short cohort")
    scored = stage("fit", group, None)
    chosen = o.policy_bank(cfg)
    for k in families:
        label = min(
            (v for v in group if v.startswith(k + ".")),
            key=lambda v: (-scored[v]["worst_bp"], t.digest(group[v])),
        )
        chosen[k] = group[label]
    head = o.STATE["models"]
    t.persist(target / "models.json", chosen)
    t.persist(target / "heads.json", head)
    trained = time.perf_counter()
    scores = stage("validation", chosen, head)
    validated = time.perf_counter()
    rerun = stage(
        "reload", t.read(target / "models.json"), t.read(target / "heads.json")
    )
    for k in chosen:
        o.need(
            outputs["validation/" + k] == outputs["reload/" + k], "model reload drift"
        )
    o.need(scores == rerun, "metric drift")
    data.stable()
    t.persist(target / "proof.json", outputs)
    o.need(
        t.digest(outputs)
        == "c546c23353638f8dad0926b277f43679a25801e54cfb52157f6455a385ef6178",
        "historical reference drift",
    )
    cost = resource.getrusage(resource.RUSAGE_SELF)
    w = resource.getrusage(resource.RUSAGE_CHILDREN)
    t.persist(
        target / "time.json",
        dict(
            proof=t.digest(outputs),
            tag=tag,
            verify_s=loaded - start,
            train_s=trained - loaded,
            validate_s=validated - trained,
            reload_s=time.perf_counter() - validated,
            prepare_s=prep,
            cpu_s=sum(a.ru_utime + a.ru_stime for a in (cost, w)),
            peak_one_kb=max(cost.ru_maxrss, w.ru_maxrss),
        ),
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--study", required=True)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--sample", choices=["reference", "shared", "parallel", "prefix"])
    ap.add_argument("--compare-prefix", action="store_true")
    ap.add_argument("--compare-parallel", action="store_true")
    args = ap.parse_args()
    root = args.out.resolve()
    if args.sample:
        run(root, args.study, args.sample)
        return
    root.mkdir(parents=True, exist_ok=False)
    cfg = json.loads(
        (Path(os.environ["UNIT"]) / "configs/research/rsi_inventory.json").read_bytes()
    )
    rows = []
    order = (
        ["shared", "parallel", "parallel", "shared"]
        if args.compare_parallel
        else cfg["performance"]["sequence"]
    )
    if args.compare_prefix:
        order = ["prefix", "parallel", "parallel", "prefix"]
    for i, mode in enumerate(order):
        path = root / str(i)
        st = time.perf_counter()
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
                "--sample",
                mode,
            ],
            check=True,
        )
        item = dict(
            json.loads((path / "time.json").read_bytes()),
            wall_s=time.perf_counter() - st,
        )
        print(item, flush=True)
        rows.append(item)
        if (
            item["proof"] != rows[0]["proof"]
            or item["proof"]
            != "c546c23353638f8dad0926b277f43679a25801e54cfb52157f6455a385ef6178"
        ):
            raise ValueError("financial mismatch")
    (root / "summary.json").write_text(json.dumps(rows, indent=2))


if __name__ == "__main__":
    main()
