"""2024 last-fold proxy only. Validate V4 and independent checkpoint replay on immutable prepared inputs."""

import argparse
from pathlib import Path
import json
import os
import time
import subprocess
import sys
import resource
from statistics import median

PIN = "9654547eefbbb7545c932d17663cf6f9ec665a058f34776dacfb05925b3cf746"


def trial(tag, target):
    import torch
    import run_rsi_opportunity as o

    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    t = o.t
    v = o.v
    start = time.perf_counter()
    r = o.seal()
    cfg = r["config"]
    o.need(t.digest(r) == PIN, "incorrect ABI")
    fast = tag != "separate"
    data = (v.throughput.ParallelSource if fast else o.d.Dataset)(r["engine"]["tape"])
    times = dict(open_s=time.perf_counter() - start)
    proof = {}
    models = o.population(cfg, 0, {k: [] for k in cfg["models"]})
    decodes = 0
    for stage in ("fit", "valid", "reload"):
        before = time.perf_counter()
        data.stable()
        if stage == "fit":
            # Use absolute 2024 date indices for quarantined sources, never the first 117
            # days of the 2011 training axis. Timing results cannot enter a model registry.
            info = v.prepare(data, r["engine"], "timing", profile=True, fast=fast)
            skip = int(
                data.days.searchsorted(
                    v.STATE["clocks"]["0845"].calendar.decision_dates[0]
                )
            )
            o.need(
                info["dates"][0] == "2024-01-02" and len(info["dates"]) == 117,
                "not final proxy",
            )
            co = {}
            for c in o.CLOCKS:
                feat = v.STATE["features"][c]
                unknown = o.exclusions(data, c, skip + 117)[skip:]
                y = o.policy.duration_targets(feat, v.STATE["clocks"][c], unknown, 117)
                co[c] = o.policy.learn(feat, y, 117, fast=fast)
                proof["labels/" + c] = t.digest({k: h["stats"] for k, h in y.items()})
            heads = dict(base=v.STATE["models"], wait=co)
            t.persist(target / "heads.json", heads)
        else:
            models = t.read(target / "models.json")
            heads = t.read(target / "heads.json")
            if stage == "valid" or tag != "prepared":
                info = v.prepare(
                    data,
                    r["engine"],
                    "diagnostic",
                    profile=True,
                    fast=fast,
                    fitted=heads["base"],
                )
                o.need(
                    len(info["dates"]) == 242 and info["dates"][-1] == "2024-12-31",
                    "short reload",
                )
            else:
                # Reuse only the proved read-only planes. Rebuild the policies, predictions
                # and all balances from persisted coefficients, without a cached trajectory.
                v.STATE["pred"] = {}
                v.STATE.pop("prefix", None)
                for c in o.CLOCKS:
                    feat = v.STATE["features"][c]
                    v.STATE["pred"][c] = {
                        name: v.ip.predict(
                            feat[name],
                            feat["i"],
                            torch.tensor(w, dtype=torch.float32),
                            117,
                        )
                        for name, w in heads["base"][c].items()
                    }
                info = dict(info, actual_decodes=0)
        waits = {
            c: o.policy.predict(v.STATE["features"][c], heads["wait"][c], 117, False)
            for c in o.CLOCKS
        }
        o.WORK.clear()
        o.WORK.update(registry=r, heads=heads, waits=waits)
        decodes += info["actual_decodes"]
        proof["inputs/" + stage] = t.digest([info["stats"], info["dates"], heads])
        ready = time.perf_counter()
        times[stage + "_prepare_s"] = ready - before
        scores = {}
        with o.d.pool(min(cfg["workers"], 2 * len(models))) as pool:
            for k, arms in zip(
                models, v.throughput.split_clocks(pool, o, models.values()), strict=True
            ):
                p = target / stage / (k + ".json")
                z = dict(model=models[k], arms=arms)
                t.persist(p, z)
                o.need(t.read(p) == z, "IO drift")
                proof[stage + "/" + k] = t.digest(z)
                scores[k] = t.summarize(arms, 0 if stage == "fit" else 117)
                if stage == "reload":
                    o.need(
                        proof["valid/" + k] == proof["reload/" + k],
                        "checkpoint mismatch",
                    )
        if stage == "fit":
            chosen = dict(r["controls"])
            for family in cfg["models"]:
                key = min(
                    (k for k in models if k.startswith(family + ".")),
                    key=lambda k: (-scores[k]["worst_bp"], k),
                )
                chosen[family] = models[key]
            t.persist(target / "models.json", chosen)
        times[stage + "_s"] = time.perf_counter() - before
        data.stable()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    workers = resource.getrusage(resource.RUSAGE_CHILDREN)
    t.persist(target / "proof.json", proof)
    t.persist(
        target / "cost.json",
        dict(
            tag=tag,
            digest=t.digest(proof),
            decodes=decodes,
            cpu_s=sum(x.ru_utime + x.ru_stime for x in (usage, workers)),
            max_process_kb=max(usage.ru_maxrss, workers.ru_maxrss),
            **times,
        ),
    )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("output", type=Path)
    p.add_argument("--tag")
    args = p.parse_args()
    if args.tag:
        trial(args.tag, args.output)
        return
    assert os.environ.get("CONTAINER_ID") == "64811964"
    out = args.output
    out.mkdir()
    rows = []
    for j, tag in enumerate(
        ("separate", "v4", "prepared", "prepared", "v4", "separate")
    ):
        sub = out / str(j)
        start = time.perf_counter()
        subprocess.run(
            [sys.executable, "-B", "-P", __file__, str(sub), "--tag", tag], check=True
        )
        row = json.loads((sub / "cost.json").read_bytes())
        row["wall_s"] = time.perf_counter() - start
        rows.append(row)
        print(j, row, flush=True)
        if rows[0]["digest"] != row["digest"]:
            raise ValueError("different decisions, labels or account")
    med = {
        k: median(r["wall_s"] for r in rows if r["tag"] == k)
        for k in ("separate", "v4", "prepared")
    }
    (out / "results.json").write_text(
        json.dumps(
            dict(
                benchmark=PIN,
                rows=rows,
                median_s=med,
                program=__import__("hashlib")
                .sha256(Path(__file__).read_bytes())
                .hexdigest(),
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
