"""Paired resident-data audit runs with and without an existing integer trajectory proof."""

import argparse
import os
from pathlib import Path
import time
import resource
import torch
import cache_rsi_demand as cache
from benchmark_rsi_demand import run_one
from demand_attribution import components
import run_rsi_demand as d


def cpu_seconds():
    return sum(
        r.ru_utime + r.ru_stime
        for r in (
            resource.getrusage(resource.RUSAGE_SELF),
            resource.getrusage(resource.RUSAGE_CHILDREN),
        )
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--cache", required=True, type=Path)
    a = parser.parse_args()
    out = a.out.resolve()
    source = a.cache.resolve()
    out.mkdir(exist_ok=False)
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    start = time.perf_counter()
    oracle = d.t.read(Path(os.environ["OPN"]) / "benchmark-v2/0/financial.json")
    d.need(d.t.digest(oracle) == cache.PIN, "bad reference")
    cfg = d.t.read(d.ROOT / d.FILES[0])
    d.need(d.t.digest(d.seal(cfg)) == oracle["study"], "incompatible runtime")
    data = d.Dataset(cfg)
    # Resolve torch.vmap's lazy Python registrations once, before worker creation.
    with torch.inference_mode():
        q = torch.zeros(2, 1, dtype=torch.long)
        components(q, q, torch.zeros(2, 1, 38))
    init = time.perf_counter() - start
    rows = []
    for i, tag in enumerate(("resolve", "certified", "certified", "resolve")):
        target = out / str(i)
        c = cpu_seconds()
        before = time.perf_counter()
        if tag == "resolve":
            run_one("shared20", target, oracle["study"], resident=data)
        else:
            cache.sample(target, source, "read", resident=data)
        d.need(
            d.t.read(target / "financial.json") == oracle,
            "incorrect financial evidence",
        )
        data.stable()
        stats = d.t.read(target / "timing.json")
        row = dict(
            tag=tag,
            wall_s=time.perf_counter() - before,
            process_cpu_s=cpu_seconds() - c,
            proof=stats["proof"],
        )
        print(row, flush=True)
        rows.append(row)
    d.t.persist(out / "runs.json", dict(startup_after_import_s=init, rows=rows))


if __name__ == "__main__":
    main()
