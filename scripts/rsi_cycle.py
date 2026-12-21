"""Owner-operated continuation with a fixed prior champion and explicit per-cycle budgets.

No daemon. A plan performs no candidate executions. The pinned initial run is
read-only here. The offline worker cannot access this code or authorize a cycle.
"""

from __future__ import annotations
import argparse
import copy
import fcntl
import json
import os
from pathlib import Path
import re
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stockagent.research.rsi.engine import (
    ROOT,
    Engine,
    file_sha,
    pinned,
    require,
    load,
    sha,
    validate,
)


def path(cycle):
    if cycle == "initial":
        return ROOT
    require(re.fullmatch(r"[a-z][a-z0-9_-]{0,47}", cycle), "invalid cycle name")
    return ROOT.parent / ("rsi-aqrs-cycle-" + cycle)


def next_spec(spec, prior, review, parent, child, generations, cap):
    require(child != "initial" and parent != child, "supply a fresh cycle")
    path(child)
    path(parent)
    require(prior["contract"] == sha(spec), "unmatched predecessor")
    require(
        prior["releases"]
        and prior["releases"][-1]["review"] == sha(review)
        and prior["head"] == prior["releases"][-1]["method"],
        "unconfirmed release",
    )
    base = spec["policy"]["baseline"]
    chosen = base if prior["head"] == sha(base) else review["champion"]
    require(
        sha(chosen) == prior["head"] and (chosen == base or review["accepted"] is True),
        "invalid prior method",
    )
    target = pinned()
    require(
        target["files"] == spec["files"]
        and target["runtime"] == spec["runtime"]
        and target["digest"] == spec["digest"],
        "changed runtime requires requalification",
    )
    p = target["policy"]
    require(
        type(generations) is int and 1 <= generations <= p["max_generations"],
        "generation cap",
    )
    calls = (
        generations * (1 + 2 * (1 + p["dev_width"]) + 3 * p["confirm_repeats"])
        + 2 * p["transfer_repeats"]
    )
    require(
        type(cap) is int and calls <= cap <= p["budget"]["launches"],
        "invalid call budget",
    )
    p["baseline"] = copy.deepcopy(validate(p, chosen))
    p["max_generations"] = generations
    p["budget"]["launches"] = cap
    target.update(
        parent=parent,
        cycle=child,
        origin=prior["head"],
        prior_review=sha(review),
        operator_program=file_sha(Path(__file__)),
    )
    return target


def verify_parent(cycle):
    folder = path(cycle)
    spec = load(folder / "constitution.json")
    if cycle == "initial":
        require(spec == pinned(), "untrusted original protocol")
    else:
        parent = spec["parent"]
        require(parent != cycle and spec["cycle"] == cycle, "invalid lineage")
        # A parent must match the selected version, including any rollback.
        q = path(parent)
        prev = load(q / "constitution.json")
        expected = next_spec(
            prev,
            load(q / "state.json"),
            load(q / "review.json"),
            parent,
            cycle,
            spec["policy"]["max_generations"],
            spec["policy"]["budget"]["launches"],
        )
        require(expected == spec, "changed lineage")
    engine = Engine(folder, spec, readonly=True)
    report = engine.run(None)
    return spec, engine.state, report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("plan", "run", "verify", "rollback", "restore"))
    p.add_argument("--parent", default="initial")
    p.add_argument("--name", required=True)
    p.add_argument("--generations", type=int, required=True)
    p.add_argument(
        "--cap", type=int, required=True, help="Total isolated calls including retries"
    )
    p.add_argument("--approve-digest", help="Digest of the exact owner-selected plan")
    a = p.parse_args()
    os.umask(0o077)
    require(
        os.environ.get("CONTAINER_ID") == "64811964"
        and os.environ.get("CUDA_VISIBLE_DEVICES") == "",
        "only on the enrolled CPU research host",
    )
    with (path(a.parent) / "engine.lock").open("rb") as prior_lock:
        fcntl.flock(prior_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        plan = next_spec(
            *verify_parent(a.parent), a.parent, a.name, a.generations, a.cap
        )
        if a.command == "plan":
            print(json.dumps(dict(plan=plan, approval_digest=sha(plan)), indent=2))
            return
        root = path(a.name)
        if a.command != "verify":
            require(
                a.approve_digest == sha(plan), "owner-selected plan digest required"
            )
        if a.command == "run":
            root.mkdir(mode=0o700, exist_ok=True)
        with (root / "engine.lock").open("ab" if a.command == "run" else "rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            engine = Engine(root, plan, readonly=a.command != "run")
            report = engine.run(None)
            if a.command in ("rollback", "restore"):
                engine.readonly = False
                report = engine.switch(a.command == "rollback")
            print(json.dumps(report))


if __name__ == "__main__":
    main()
