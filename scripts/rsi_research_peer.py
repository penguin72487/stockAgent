"""Vast-side evidence owner. No model CLI, broker interface, generated Python or settlement."""

from __future__ import annotations

import contextlib
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import statistics
import sys
import tempfile
import time

import numpy as np

from stockagent.research.rsi import discovery as research, evidence
from stockagent.research.rsi.engine import file_sha, load, put, require, sha


@contextlib.contextmanager
def capsule():
    with tempfile.TemporaryDirectory(prefix="rsi-replication-") as directory:
        path = Path(directory)
        src = Path(research.__file__).parent
        for source, target in (
            ("sandbox", "sandbox"),
            ("capsule", "capsule"),
            ("effects", "worker"),
        ):
            shutil.copyfile(src / (source + ".py"), path / (target + ".py"))
        spec = importlib.util.spec_from_file_location(
            "rsi_test_capsule", path / "sandbox.py"
        )
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        yield m.invoke


def consume(invoke, observer, panel, reference, limits, kind):
    require(kind in ("single", "batch"), "unexpected work plan")
    items = [panel] if kind == "batch" else [p[None] for p in panel]
    start = time.perf_counter()
    results = []
    costs = []
    max_peak = 0
    for item in items:
        reply, cost = invoke(dict(observations=item.tolist()), limits)
        results.extend(reply["sums"])
        costs.append(cost)
        max_peak = max(max_peak, reply["peak_kib"])
    require(results == reference, "paired contrast mismatch")
    rows = evidence.display(results, panel.shape[-1])
    digest = sha(dict(output=results, rows=rows))
    elapsed = time.perf_counter() - start
    observer.extend(costs)
    return dict(
        wall=elapsed,
        child_cpu=sum(r["child_cpu"] for r in costs),
        peak_kib=max_peak,
        result=digest,
        packets=len(costs),
    ), rows


def once(path, value):
    if path.exists():
        require(load(path) == value, "immutable stage already bound")
    else:
        put(path, value)
    return value


def entropy(path):
    if not path.exists():
        put(path, dict(salt=secrets.token_hex(32)))
    return load(path)["salt"]


def cases(cfg, family, seed, amount):
    return evidence.make_batch(
        family, int(seed, 16), amount, cfg["profile"]["days_per_window"]
    )


def prepare(cfg, stage, initial):
    settings = cfg["profile"]
    groups = []
    costs = []
    seed = entropy(stage / "development-seed.json")
    cohort, labels = cases(cfg, "development", seed, cfg["dev"])
    with capsule() as invoke:
        for i in range(settings["pairs"]):
            # Distinct task batches. Each pair processes identical inputs under the same caps.
            panel, _ = cases(
                cfg, "development", sha([seed, "profile", i]), settings["batch"]
            )
            truth = evidence.paired_sums(panel)
            plans = ("single", "batch") if i % 2 == 0 else ("batch", "single")
            groups.append(
                {m: consume(invoke, costs, panel, truth, settings, m)[0] for m in plans}
            )
        profile = research.summarize_profile(groups, cfg["admission"])
        kind = "batch" if profile["batch_passed"] else initial
        _, rows = consume(
            invoke, costs, cohort, evidence.paired_sums(cohort), settings, kind
        )
    return dict(
        profile=profile,
        groups=groups,
        costs=costs,
        chosen=kind,
        development=dict(seed=seed, rows=rows, truth=labels),
        historical_prefix=evidence.prefix(cfg),
        method="matched factorial interventions",
    )


def respond(base, request, identity):
    stage = base / "receipts"
    stage.mkdir(exist_ok=True, mode=0o700)
    step = request["step"]
    require(
        step in ("prepare", "challenge", "open", "review", "finish"),
        "unregistered stage",
    )
    manifest = load(base / "manifest.json")
    require(
        identity == sha(manifest) == request["identity"]
        and os.environ.get("CONTAINER_ID") == manifest["instance"]
        and os.environ["CUDA_VISIBLE_DEVICES"] == "",
        "wrong experiment or host",
    )
    for name, value in manifest["files"].items():
        require(file_sha(Path(name)) == value, "release drift")
    runtime = dict(
        python=sys.version.split()[0],
        numpy=np.__version__,
        node=os.environ["CONTAINER_ID"],
    )
    once(stage / "environment.json", runtime)
    cfg = load(Path("configs/research/rsi_research.json"))

    def prev(k):
        record = load(stage / (k + ".json"))
        require(
            record["identity"] == identity
            and record["checksum"] == sha(record["result"]),
            "prior receipt drift",
        )
        return record["result"]

    save = stage / (step + ".json")
    once(stage / (step + "-intent.json"), request)
    if save.exists():
        return prev(step)
    if step == "prepare":
        result = prepare(cfg, stage, manifest["baseline"]["compute"])
    elif step == "challenge":
        old = prev("prepare")
        require(
            request["development"] == sha(old) and len(request["frozen"]) == 64,
            "no nomination seal",
        )
        result = dict(frozen=request["frozen"], batches=[], costs=[])
        with capsule() as invoke:
            for family in cfg["blind"]:
                seed = entropy(stage / (family + "-seed.json"))
                data, labels = cases(cfg, family, seed, cfg["per_blind"])
                proof, rows = consume(
                    invoke,
                    result["costs"],
                    data,
                    evidence.paired_sums(data),
                    cfg["profile"],
                    old["chosen"],
                )
                result["batches"].append(
                    dict(
                        family=family,
                        rows=rows,
                        runtime=proof,
                        commitment=sha(
                            [identity, request["frozen"], family, seed, labels, rows]
                        ),
                    )
                )
    elif step == "open":
        challenge = prev("challenge")
        require(
            sha(challenge) == request["challenge"]
            and request["sealed_answers"]
            and len(request["sealed_answers"]) == 64,
            "no answers committed",
        )
        result = dict(
            sealed_answers=request["sealed_answers"],
            seeds=[
                load(stage / (row["family"] + "-seed.json"))["salt"]
                for row in challenge["batches"]
            ],
        )
    elif step == "review":
        require(
            sha(prev("open")) == request["review"] and len(request["proposal"]) == 64,
            "no prior review",
        )
        result = evidence.assess(cfg, request["diagnostic"])
    else:
        require(
            request["prior"] == sha(prev("review")) and len(request["report"]) == 64,
            "no report",
        )
        result = dict(
            report=request["report"], status="closed", financial_promotion=False
        )
    put(
        save,
        dict(
            identity=identity,
            step=step,
            request=sha(request),
            result=result,
            checksum=sha(result),
        ),
    )
    return result


if __name__ == "__main__":
    os.umask(0o077)
    base = Path.cwd().parent
    with (base / "owner.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        print(
            json.dumps(
                respond(base, json.load(sys.stdin), sys.argv[1]), allow_nan=False
            )
        )
