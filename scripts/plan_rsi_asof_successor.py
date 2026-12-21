"""Compile an advisory successor from the verified research registry. No executor."""

from __future__ import annotations

import argparse
import json
import math
import re
from pathlib import Path

from scripts.rsi_asof_registry import archive, transition
from stockagent.research.rsi.engine import file_sha, load, require, sha


def development_view(root, node, report_id):
    """Project only the active fixed plan's development costs. Never return answers or holdout scores."""
    run = root / "run"
    protocol, seal, report = (
        load(run / f"{key}.json") for key in ("protocol", "seal", "report")
    )
    require(
        sha(report) == report_id
        and sha(seal) == report["seal"]
        and sha(protocol) == node["policy"] == seal["protocol"],
        "invalid development lineage",
    )
    require(
        node["stage"] == "fixed"
        and node["financial_admission"] is False
        and node["next_search"]["authorized_calls"] == 0,
        "unsupported scope",
    )
    controller = seal["controller"]
    incumbent = node["decision"]
    require(
        incumbent["rule"] == controller["planner"]["fixed"]
        and incumbent["prompt"] == controller["prompt"],
        "decision drift",
    )
    method = incumbent["rule"]["default"]
    rows = []
    for i in range(len(protocol["config"]["dev"])):
        name = f"dev{i}-{method}.json"
        path = run / "calls" / name
        require(
            file_sha(path) == seal["development"][name], "invalid development receipt"
        )
        r = load(path)
        require(
            r["correct"]
            and r["tag"] + ".json" == name
            and r["protocol"] == node["policy"]
            and r["plan"]
            == dict(
                method=method,
                prompt=incumbent["prompt"],
                workflow=incumbent["workflow"],
            ),
            "development plan mismatch",
        )
        rows.append(
            dict(
                tag=r["tag"],
                wall=r["seconds"],
                kernel=r["profile"]["kernel_s"],
                cpu=r["cost"]["child_cpu"],
                input_bytes=r["cost"]["input_bytes"],
                output_bytes=r["cost"]["output_bytes"],
                rss=r["rss"],
            )
        )
    # Equal decision trees are the same proposal, not two independent competitors.
    unique = {}
    for arm in ("fixed", "adaptive"):
        unique.setdefault(sha(controller["planner"][arm]), []).append(arm)
    return rows, list(unique.values()), protocol["parent"]["policy"]["budget"]


def schedule(rows, budget):
    """Propose intact development requests in order, conservatively checking the old capsule limits.

    This is a size estimate, not resource admission. A future runner must enforce actual
    encoded bytes, address space, CPU and wall limits for the entire packet.
    """
    require(bool(rows), "missing development rows")
    for i, row in enumerate(rows):
        require(
            re.fullmatch(rf"dev{i}-[a-z]+", row["tag"])
            and row["tag"].partition("-")[2] == rows[0]["tag"].partition("-")[2],
            "development rows must remain ordered and use a single plan",
        )
    limits = (
        budget["child_input_mib"] << 20,
        budget["child_output_mib"] << 20,
        budget["child_cpu_s"],
        budget["child_wall_s"],
        budget["child_memory_mib"] << 10,
    )
    groups = []
    base = (2, 2, 0.0, 0.0, 0)
    costs = base
    for r in rows:
        require(0 <= r["kernel"] <= r["wall"] and r["wall"] > 0, "inconsistent timing")
        require(
            all(
                type(r[key]) is int and r[key] > 0
                for key in ("input_bytes", "output_bytes", "rss")
            ),
            "invalid size observation",
        )
        delta = (
            r["input_bytes"] + 1,
            r["output_bytes"] + 1,
            r["cpu"],
            r["wall"],
            r["rss"],
        )
        require(
            all(math.isfinite(v) and v >= 0 for v in delta),
            "invalid resource observation",
        )

        def fits(acc):
            return all(a + b <= c for a, b, c in zip(acc, delta, limits, strict=True))

        require(fits(base), "one item already exceeds limits")
        if not groups or not fits(costs):
            groups.append([])
            costs = base
        groups[-1].append(r["tag"])
        costs = tuple(a + b for a, b in zip(costs, delta, strict=True))
    wall = sum(r["wall"] for r in rows)
    kernel = sum(r["kernel"] for r in rows)

    # A single-stage Amdahl bound, with all other measured work held constant.
    def limit(removable):
        return None if wall <= removable else wall / (wall - removable)

    workflow = wall - kernel
    gains = dict(kernel_only=limit(kernel), non_kernel_only=limit(workflow))
    if kernel >= workflow:
        hypothesis = "reduce_range_work"
    elif len(groups) < len(rows):
        hypothesis = "batch_same_program_within_development"
    else:
        hypothesis = "profile_non_kernel_stages"
    return dict(
        hypothesis=hypothesis,
        wall_s=wall,
        kernel_s=kernel,
        fraction_in_kernel=kernel / wall,
        upper_bounds_if_stage_free=gains,
        proposed_groups=groups,
        observed_speedup=None,
    )


def plan(root, report_id, review_digest):
    node = archive(root, report_id=report_id, review_digest=review_digest)
    current = transition(root, node, "status")
    require(current["active"] == sha(node), "research method rolled back")
    rows, unique, limits = development_view(root, node, report_id)
    proposal = dict(
        contract="asof_successor_plan_v1",
        parent=sha(node),
        planner=file_sha(Path(__file__)),
        scope="development_only",
        aliases=unique,
        incumbent=node["decision"],
        excluded_prompt_errors=node["error_memory"],
        proposal=schedule(rows, limits),
        authorized_calls=0,
        financial_admission=False,
        next_gate="new protocol, budget, isolation review and fresh blinded tasks",
    )
    require(transition(root, node, "status") == current, "research method changed")
    return dict(id=sha(proposal), plan=proposal)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--report", required=True)
    parser.add_argument("--review", required=True)
    args = parser.parse_args()
    print(
        json.dumps(
            plan(args.root, args.report, args.review), allow_nan=False, sort_keys=True
        )
    )
