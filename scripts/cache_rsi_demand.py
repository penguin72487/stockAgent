"""Fresh-process reuse test on a previously certified historical workload. Never searches new parameters."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys
import json
import time
from types import SimpleNamespace

PIN = "62b1ccc93ee13c27d7fa5ac2c754ed5678094b30cfb59a1455725900ed038922"
STATE = {}


def evaluate(payload):
    import torch
    import numpy as np
    import run_rsi_demand as d
    from demand_attribution import audit
    from stockagent.data.tw_futures_account_calendar import (
        interleave_account_only_ledger_rows,
    )

    with torch.inference_mode():
        t = d.t
        rules = d.OPTIONS["config"]["evaluation"]
        stage = d.OPTIONS["stage"]
        policy = d.p.Policy.decode(payload)
        w = policy.request(d.STATES["0845"], rules["margin_cap"])
        proof = STATE["refs"][stage, t.digest(payload)]
        output = {}
        for c, m in d.MARKETS.items():
            r = proof[c]
            d.need(
                r["action_sha"] == t.source.digest(w.numpy())
                and r["calendar"] == m.calendar.fingerprint
                and r["alive"],
                "different request or dates",
            )
            key = t.digest([PIN, stage, c, payload, r["lots_sha"]])
            path = STATE["cache"] / (key + ".npy")
            if STATE["mode"] == "write":
                y = t.source.run_futures_account_calendar_torch(
                    m.calendar,
                    w,
                    m.execution,
                    m.events,
                    initial_capital=float(rules["capital"]),
                    return_weights_history=True,
                    return_margin_audit=False,
                )
                q = y.account_ledger.contract_quantities_history
                d.need(
                    t.source.digest(q.numpy()) == r["lots_sha"], "unexpected trajectory"
                )
                if stage == "timing" or not path.exists():
                    idx = q.reshape(-1).nonzero().flatten()
                    with path.open("xb") as f:
                        np.save(
                            f,
                            torch.stack((idx, q.flatten()[idx])).numpy(),
                            allow_pickle=False,
                        )
                        f.flush()
                        os.fsync(f.fileno())
            else:
                with path.open("rb") as f:
                    idx, counts = np.load(f, allow_pickle=False)
                q = torch.zeros((len(m.calendar.dates), w.shape[1]), dtype=torch.int64)
                d.need(
                    idx.dtype == np.int64
                    and counts.dtype == np.int64
                    and np.all(np.diff(idx) > 0)
                    and np.all((idx >= 0) & (idx < q.numel())),
                    "bad sparse positions",
                )
                q.view(-1)[torch.from_numpy(idx)] = torch.from_numpy(counts)
                _, x = interleave_account_only_ledger_rows(
                    m.calendar, w, m.execution, m.events
                )
                logs, wealth, turns = audit(
                    m.calendar, x, q, r, rules["capital"], return_evidence=True
                )
                y = SimpleNamespace(
                    decision_log_returns=logs,
                    account_ledger=SimpleNamespace(
                        contract_quantities_history=q,
                        final_equity_scale=wealth,
                        final_alive=True,
                        turnovers=turns,
                    ),
                )
            output[c] = d.evidence(m, w, y, stage, d.OPTIONS["config"])
            d.need(output[c] == r, "changed account")
        return output


def sample(path, root, mode, resident=None):
    import run_rsi_demand as d
    from benchmark_rsi_demand import run_one

    t = d.t
    oracle = Path(os.environ["OPN"]) / "benchmark-v2/0"
    proof = t.read(oracle / "financial.json")
    d.need(t.digest(proof) == PIN and len(proof["rows"]) == 36, "unknown reference")
    refs = {}
    for k, h in proof["rows"].items():
        row = t.read(oracle / (k + ".json"))
        d.need(t.digest(row) == h, "changed evidence")
        stage = k.split("/")[0]
        if stage != "reload":
            refs[stage, t.digest(row["policy"])] = row["arms"]
    cache = root / "certified"
    if mode == "write":
        cache.mkdir(exist_ok=False)
    STATE.update(cache=cache, mode=mode, refs=refs)
    run_one("shared20", path, proof["study"], evaluate=evaluate, resident=resident)
    d.need(t.digest(t.read(path / "financial.json")) == PIN, "wrong final proof")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--sample", choices=["write", "read1", "read2"])
    a = parser.parse_args()
    path = a.root.resolve()
    if a.sample:
        sample(path / a.sample, path, a.sample)
        return
    path.mkdir(exist_ok=False, parents=True)
    all_runs = []
    for label in ("write", "read1", "read2"):
        start = time.perf_counter()
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-P",
                __file__,
                "--root",
                str(path),
                "--sample",
                label,
            ],
            check=True,
        )
        el = time.perf_counter() - start
        metrics = json.loads((path / label / "timing.json").read_bytes())
        measurements = dict(phase=label, wall_s=el, **metrics)
        print(json.dumps(measurements), flush=True)
        all_runs.append(measurements)
    files = list((path / "certified").glob("*.npy"))
    (path / "summary.json").write_text(
        json.dumps(
            dict(
                cases=all_runs,
                objects=len(files),
                bytes=sum(p.stat().st_size for p in files),
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
