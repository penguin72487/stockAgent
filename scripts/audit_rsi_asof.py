"""External receipt audit. No subprocess calls, candidate entry points or GPU."""

from __future__ import annotations

import argparse
import itertools
import json
import math
import operator
from collections import Counter
from pathlib import Path

import numpy as np

from scripts.run_rsi_asof import manifest
from stockagent.research.rsi import asof_challenges as tasks
from stockagent.research.rsi import asof_study as study
from stockagent.research.rsi import engine, oracle

need, sha, load = engine.require, engine.sha, engine.load


def direct(task):
    # Score the transmitted logical rule and, separately, raw evidence in
    # oracle_rows. Clause permutation is immaterial. Ineligible is not zero.
    catalog = {r["domain"]: r["checks"] for r in task["rules"]}
    compare = {"eq": operator.eq, "lt": operator.lt, "le": operator.le}
    stamps = np.array(task["events"], dtype=np.int64)
    order = np.argsort(stamps[:, 0])
    x, y, amount = stamps[order].T
    cache = {}
    out = []
    for a, b, t, row in task["tasks"]:
        if not all(
            row.get(l) is not None
            and row.get(r) is not None
            and compare[op](row[l], row[r])
            for l, op, r in catalog[row["domain"]]
        ):
            out.append(None)
            continue
        key = (a, b, t)
        if key not in cache:
            i, j = x.searchsorted([a, b])
            mask = y[i:j] <= t
            cache[key] = [int(mask.sum()), int(amount[i:j].sum(where=mask))]
        out.append(cache[key])
    return out


def audit(repo, protocol, seal_id, entropy, report_id):
    m = manifest(repo)
    cfg = m["config"]
    root = repo / cfg["out"]
    report = load(root / "report.json")
    seal = load(root / "seal.json")
    locked = load(root / "entropy.json")
    need(
        sha(report) == report_id
        and sha(m) == protocol == report["protocol"] == seal["protocol"]
        and load(root / "protocol.json") == m,
        "wrong release",
    )
    need(
        sha(seal) == seal_id == report["seal"] == locked["seal"]
        and locked["client"] == entropy
        and sha(locked) == report["entropy"]
        and len(set(locked["seeds"])) == 8,
        "entropy or seal",
    )
    need(
        report["promotion"] == "none" and report["financial_result"] is False,
        "wrong authority",
    )
    need(len(report["calls"]) == 66 and len(seal["development"]) == 42, "count")
    for folder in ("calls", "tickets"):
        need(
            set(report["calls"]) == {p.name for p in (root / folder).iterdir()},
            "unexpected work",
        )
    enc = oracle.tokenizer()
    seen = set()

    def read(tag, task, plan, expected):
        name = tag + ".json"
        need(name not in seen, "duplicate call")
        seen.add(name)
        p = root / "calls" / name
        digest = engine.file_sha(p)
        need(
            digest == report["calls"][name]
            and (tag.startswith("unseen") or digest == seal["development"][name]),
            "call changed",
        )
        row = load(p)
        ticket = dict(tag=tag, protocol=protocol, task=sha(task), plan=plan)
        need(
            all(row[k] == v for k, v in ticket.items())
            and load(root / "tickets" / name) == ticket,
            "foreign evidence",
        )
        result = row["answers"]
        need(
            len(result) == len(expected) and sha(result) == row["answers_hash"],
            "partial answer",
        )
        error = sum(sha(x) != sha(y) for x, y in zip(result, expected, strict=True))
        need(
            error == row["errors"]
            and (error == 0) == row["correct"]
            and (not error or tag == "prompt-drop"),
            "inconsistent error",
        )
        c = row["cost"]
        iso = c["isolation"]
        budget = m["parent"]["policy"]["budget"]
        need(
            iso["uid"] == iso["gid"] == 65534
            and not any(iso[k] for k in ("network", "root", "filesystem", "writable"))
            and iso["no_new_privileges"]
            and iso["cwd"] == "/",
            "isolation",
        )
        need(
            row["seconds"] >= c["wall"] > 0
            and math.isfinite(row["seconds"])
            and 0 <= c["child_cpu"] <= budget["child_cpu_s"] + 0.2
            and c["wall"] <= budget["child_wall_s"] + 0.5
            and 0
            < row["rss"]
            == row["profile"]["rss_kib"]
            <= budget["child_memory_mib"] * 1024
            and 0 < c["input_bytes"] <= budget["child_input_mib"] << 20
            and 0 < c["output_bytes"] <= budget["child_output_mib"] << 20,
            "budget",
        )
        need(
            sum(len(enc.encode_ordinary(s)) * n for s, n in row["packets"])
            == row["tokens"],
            "packet",
        )
        return row

    probes = tasks.make_case([2600, 480, 200, 0], 5132)
    guide = direct(probes)
    prompts = [
        read("prompt-" + name, probes, dict(study.CONTROL, prompt=name), guide)
        for name in study.PROMPTS
    ]
    chosen = study.prompt_choice(prompts)
    need(
        sha(load(root / "prompt.json")) == seal["prompts"]
        and chosen == seal["controller"]["prompt"],
        "context drift",
    )
    table = []
    for i, shape in enumerate(cfg["dev"]):
        data = tasks.make_case(shape, 3910 + i)
        truth = direct(data)
        times = {}
        for method in study.METHODS:
            rec = read(
                f"dev{i}-" + method,
                data,
                dict(method=method, prompt=chosen, workflow="pre"),
                truth,
            )
            times[method] = rec["profile"]["kernel_s"] if rec["correct"] else None
        table.append(dict(features=study.describe(data), costs=times))
    need(
        table == load(root / "training.json") and sha(table) == seal["inputs"],
        "training record",
    )
    rules = study.fit(table, cfg["policy"]["planner_penalty_seconds"])
    controller = dict(
        prompt=chosen, planner=rules, parent=cfg["previous_sha256"], protocol=protocol
    )
    need(
        controller == seal["controller"] == load(root / "controller.json"),
        "planner drift",
    )
    stats = Counter()
    for prefix, work, seeds in [
        ("qual", cfg["qualify"], [7100 + i for i in range(4)]),
        (
            "unseen",
            cfg["blind"],
            [int(sha([seal_id, entropy, s])[:15], 16) for s in locked["seeds"]],
        ),
    ]:
        cases = []
        for j, (spec, seed) in enumerate(zip(work, seeds, strict=True)):
            if prefix == "qual":
                task = tasks.make_case(spec, seed)
            else:
                task, info = tasks.holdout(repo, cfg, spec, seed)
                need(
                    load(root / f"unseen{j}.json")
                    == dict(meta=info, request=sha(task), policy=seal_id),
                    "sample drift",
                )
            truth = direct(task)
            if prefix == "unseen":
                stats.update(
                    decisions=len(truth),
                    rejected=truth.count(None),
                    allowed_empty=truth.count([0, 0]),
                )
            cases.append(
                {
                    k: read(
                        f"{prefix}{j}-" + k,
                        task,
                        study.decision(controller, k, task),
                        truth,
                    )
                    for k in study.STAGES
                }
            )
        need(
            study.compare(cases, cfg["policy"])
            == (seal["qual"] if prefix == "qual" else report["blind"]),
            "aggregate drift",
        )
    gate = {
        a + "_to_" + b: all(
            x["pairs"][a + "_to_" + b]["passed"]
            for x in [seal["qual"], report["blind"]]
        )
        for a, b in itertools.combinations(study.STAGES, 2)
    }
    expected = (
        "adaptive"
        if gate["control_to_adaptive"] and gate["fixed_to_adaptive"]
        else "fixed"
        if gate["control_to_fixed"]
        else "control"
    )
    need(
        gate == report["checks"]
        and report["retained"] == expected
        and len(seen) == 66
        and stats["decisions"] == report["queries"],
        "selection drift",
    )
    return dict(
        calls=len(seen),
        fresh_calls=0,
        retained=expected,
        counts_per_arm=stats,
        unseen_batches=8,
        verified_protocol=protocol,
        report=report_id,
        financial_promotion=False,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for key in ("expected", "seal", "entropy", "report"):
        parser.add_argument("--" + key, required=True)
    args = parser.parse_args()
    print(
        json.dumps(
            audit(Path.cwd(), args.expected, args.seal, args.entropy, args.report),
            sort_keys=True,
        )
    )
