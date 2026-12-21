"""Offline transfer review. Recompute the exact action/statistic evidence, no launches."""

from pathlib import Path
import argparse
import hashlib
import json
import statistics

import numpy as np

from scripts import research_rsi_transfer as study
from stockagent.research.rsi.engine import sha, load, require, file_sha
from stockagent.research.aqrs_verify import paired_interval


def check(root, repo, approved):
    plan = load(root / "constitution.json")
    seal = load(root / "nominees.json")
    report = load(root / "report.json")
    seeds = load(root / "sealed-seeds.json")
    require(
        sha(plan) == report["protocol"] == approved and plan["policy"] == study.POLICY,
        "wrong protocol",
    )
    require(
        seeds["seal"] == report["nominee_lock"] == sha(seal)
        and report["blind_inputs"] == sha(seeds)
        and len(set(seeds["seeds"])) == 4,
        "holdout identity changed",
    )
    require(
        file_sha(Path(study.__file__)) == plan["program"]
        and file_sha(Path(study.__file__).with_name("paired.py")) == plan["extension"],
        "code version",
    )
    require(sha(seal["nominees"]["prior"]) == plan["policy"]["parent"], "prior")
    require(
        seal["nominees"]["origin"] == plan["parent"]["policy"]["baseline"], "original"
    )
    require(
        report["programs"] == seal["nominees"]
        and report["financial_promotion"] is False,
        "release",
    )
    require(
        len(list((root / "tickets").glob("*.json")))
        == len(list((root / "results").glob("*.json")))
        == report["launches"]
        == study.POLICY["max_calls"],
        "launch count",
    )

    def arm(tag, name, genome):
        ticket = load(root / "tickets" / f"{tag}-{name}.json")
        observed = load(root / "results" / f"{tag}-{name}.json")
        binding = dict(
            case=sha(load(root / f"{tag}.json")), program=genome, protocol=approved
        )
        require(
            binding == ticket and all(observed[k] == v for k, v in ticket.items()),
            "binding changed",
        )
        iso = observed["cost"]["isolation"]
        require(
            iso["uid"] == iso["gid"] == 65534
            and not any(iso[k] for k in ("writable", "filesystem", "network", "root"))
            and iso["no_new_privileges"]
            and observed["seconds"] >= observed["cost"]["wall"] > 0,
            "unverified execution",
        )
        return observed

    a = [
        arm("dev1", str(i), program)
        for i, program in enumerate(study.propose(report["programs"]["prior"], []))
    ]
    b = [
        arm("dev2", str(i), program)
        for i, program in enumerate(study.propose(report["programs"]["prior"], a, True))
    ]
    require(sha([a, b]) == seal["dev"], "development drift")
    proposals = [
        (group[0]["seconds"] / r["seconds"], sha(r["program"]), r["program"])
        for group in (a, b)
        for r in group[1:]
        if r["score"]["correct"]
    ]
    require(max(proposals)[2] == seal["nominees"]["new"], "unexpected nomination")
    outcomes = []
    for i, (case, seed) in enumerate(
        zip(study.POLICY["blind"], seeds["seeds"], strict=True)
    ):
        tag = f"blind{i}"
        mask, days = study.data(repo, case)
        task, _ = study.challenge(mask, case, seed, True)
        # Direct field comparisons, independent from the injected fault IDs.
        labels = [
            bool(
                row.get("room") is not None
                and "available" in row
                and row["frozen"] < row["decision"]
                and row["available"] <= row["decision"]
                and row["allowed"] == 1
                and row["record"] == row["requested"]
                and row["units"] <= row["room"]
            )
            for row in task["queries"]
        ]
        numbers = []
        for job in task["statistics"]:
            expected = paired_interval(
                np.array(job["series"]),
                dict(job, family_alpha=0.05, potential_comparisons=48),
            )
            numbers.append(
                [expected["bp"], *expected["interval"], *expected["family_interval"]]
            )
        reference = hashlib.sha256(json.dumps([labels, numbers]).encode()).hexdigest()
        actual = load(root / f"{tag}.json")
        require(
            actual["input_digest"] == sha(task)
            and actual["oracle_digest"] == sha([labels, numbers])
            and actual["start"] == days[0]
            and actual["end"] == days[-1]
            and actual["mask_hash"] == hashlib.sha256(mask.tobytes()).hexdigest(),
            "different task",
        )
        obs = {name: arm(tag, name, g) for name, g in seal["nominees"].items()}
        for x in obs.values():
            require(
                x["score"]["evidence"] == reference
                and x["score"]["correct"]
                and x["score"]["false_approvals"] == 0
                and x["score"]["correct_queries"] == len(labels),
                "cannot prove bit-exact oracle match",
            )
        outcomes.append(obs)
    ratios = {}
    for old, new in (("origin", "prior"), ("origin", "new"), ("prior", "new")):
        name = old + "_to_" + new
        values = [x[old]["seconds"] / x[new]["seconds"] for x in outcomes]
        ratios[name] = statistics.median(values)
        require(
            values == report[name]["pairs"] and ratios[name] == report[name]["median"],
            "timing drift",
        )
        rss = max(x[new]["profile"]["child_rss_kib"] for x in outcomes) / max(
            x[old]["profile"]["child_rss_kib"] for x in outcomes
        )
        passed = (
            ratios[name] >= study.POLICY["min_paired_ratio"]
            and sum(x > 1 for x in values) >= 3
            and rss <= study.POLICY["max_rss_ratio"]
        )
        require(
            passed == report[name]["passed"] and rss == report[name]["peak_ratio"],
            "admission drift",
        )
    return dict(
        recomputed=True,
        protocol=approved,
        programs=len(outcomes[0]),
        independent_batches=len(outcomes),
        queries_per_arm=3072,
        statistic_vectors_per_arm=96,
        raw_evidence_sha256_exact=True,
        medians=ratios,
        launches_during_check=0,
        promotion=False,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--expected", required=True)
    args = p.parse_args()
    print(
        json.dumps(
            check(Path(study.POLICY["root"]), Path.cwd(), args.expected), sort_keys=True
        )
    )
