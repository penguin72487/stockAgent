"""Cold-process wall time of the complete last-fold 366-branch diagnostic."""

import subprocess
from statistics import median
import argparse
import json
import hashlib
from pathlib import Path
import os
import sys
import time


def sample(output, mode):
    import replay_rsi_opportunity as b

    t, o = b.t, b.o
    b.torch.set_num_threads(1)
    b.torch.set_num_interop_threads(1)
    r = o.seal()
    b.need(
        t.digest(r)
        == "9654547eefbbb7545c932d17663cf6f9ec665a058f34776dacfb05925b3cf746",
        "release",
    )
    root = Path(os.environ["HOME_REPO"]) / r["config"]["root"] / "overnight"
    model = t.read(root / "models/stopping.json")["policy"]
    doc = t.read(root / "diagnostic" / (t.digest(model) + ".json"))
    b.need(t.digest(doc["record"]) == doc["sha256"], "baseline")
    data = o.v.throughput.ParallelSource(r["engine"]["tape"])
    with b.torch.inference_mode():
        o.arrange(data, r, "diagnostic", t.read(root / "heads.json"))
        r.update(proposal=model, record=doc["record"]["arms"])
        for c in o.CLOCKS:
            b.P[c] = b.arm(c)
        jobs = [(*j, mode == "branch") for c in o.CLOCKS for j in b.candidates(c, 1)]
        with o.d.pool(20) as pool:
            rows = list(pool.map(b.replay, jobs))
        data.stable()
        t.persist(output, rows)
        b.need(
            len(rows) == 366 and b.summary(rows) == b.summary(t.read(output)),
            "reloaded changes",
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("--mode", choices=["branch", "full"])
    args = parser.parse_args()
    if args.mode:
        return sample(args.folder, args.mode)
    args.folder.mkdir()
    rows = []
    for n, mode in enumerate(("full", "branch", "branch", "full")):
        output = args.folder / f"{n}.json"
        t = time.perf_counter()
        subprocess.run(
            [sys.executable, "-B", "-P", __file__, str(output), "--mode", mode],
            check=True,
        )
        cost = time.perf_counter() - t
        sha = hashlib.sha256(output.read_bytes()).hexdigest()
        expect = {
            "branch": "9d9a365ad14582e27e4a3a6ef018f744ebd7311c652c6e94c255c0945f357ff2",
            "full": "45cc4cadc3a934df134210abde068453685a3027b87178db7362806085e87757",
        }[mode]
        if sha != expect:
            raise ValueError("different ledger path")
        rows.append(dict(mode=mode, wall=cost, sha=sha))
        print(n, rows[-1], flush=True)
    m = {
        k: median(z["wall"] for z in rows if z["mode"] == k) for k in ("branch", "full")
    }
    (args.folder / "timing.json").write_text(
        json.dumps(
            dict(samples=rows, median=m, acceleration=m["full"] / m["branch"]), indent=2
        )
    )


if __name__ == "__main__":
    main()
