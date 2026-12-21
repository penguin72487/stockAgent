"""Verify exported engineering receipts on the controller, without running any candidates."""

from __future__ import annotations

from collections import Counter
import json
from pathlib import Path
from statistics import median
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from stockagent.research.rsi.engine import (
    ROOT,
    load,
    put,
    pinned,
    require,
    sha,
    comparison,
)


def audit(root):
    policy = pinned()
    spec = load(root / "constitution.json")
    require(
        all(spec[k] == policy[k] for k in policy if k != "runtime"), "unreviewed source"
    )
    p = spec["policy"]
    state = load(root / "state.json")
    lock = load(root / "transfer-lock.json")
    final = load(root / "review.json")
    require(
        state["contract"] == sha(spec) == lock["protocol"]
        and state["seed"] == sha(load(root / "private/seed.json")),
        "root mismatch",
    )
    require(
        len(state["billed"]) == final["physical_calls"] <= p["budget"]["launches"],
        "budget",
    )
    require(
        set(state["billed"])
        == set(state["records"])
        == {z.stem for z in (root / "calls").glob("*.json")},
        "journal",
    )
    runs = {}
    for key, h in state["records"].items():
        item = load(root / "calls" / (key + ".json"))
        require(sha(item) == h, "call tamper: " + key)
        trial = item["result"]
        proof = trial["meter"]["isolation"]
        require(
            proof["uid"] == proof["gid"] == 65534
            and not proof["root"]
            and proof["no_new_privileges"]
            and not (proof["network"] or proof["filesystem"] or proof["writable"]),
            "isolation",
        )
        require(
            trial["meter"]["child_cpu"] <= p["budget"]["child_cpu_s"]
            and trial["meter"]["wall"] <= p["budget"]["child_wall_s"],
            "reservation exceeded",
        )
        runs[key] = trial
    prior = p["baseline"]
    timeline = []
    for i, g in enumerate(state["generations"], 1):
        nominations = load(root / f"g{i}-nominees.json")
        require(
            sha(nominations) == g["seal"]
            and nominations["parent"] == g["parent"] == prior,
            "generation",
        )
        arms = dict(parent=prior, **nominations["nominees"])
        for label in ("fixed", "adaptive"):
            batch = [
                runs[f"g{i}-qual-{j}-{label}"] for j in range(p["confirm_repeats"])
            ]
            base = [runs[f"g{i}-qual-{j}-parent"] for j in range(p["confirm_repeats"])]
            require(
                all(r["genome"] == arms[label] for r in batch)
                and all(r["genome"] == prior for r in base),
                "wrong pair",
            )
            require(
                comparison(base, batch, p["accept"]) == g["comparison"][label],
                "changed result",
            )
        require(
            arms[g["leader"]] == g["champion"]
            and (
                g["leader"] == "parent"
                or g["comparison"][g["leader"]]["accepted"]
                and g["leader"] in g["pareto"]
            ),
            "unsupported change",
        )
        timeline.append(
            dict(
                generation=i,
                identical_nominees=arms["adaptive"] == arms["fixed"],
                selected=g["leader"],
                nominees=nominations["nominees"],
                errors=g["errors"],
                transfer_eligible=False,
                method=g["champion"],
                timings=g["comparison"],
            )
        )
        prior = g["champion"]
    require(
        lock["challenger"] == prior
        and lock["baseline"] == p["baseline"]
        and lock["generations"] == sha(state["generations"])
        and sha(lock) == final["transfer_lock"],
        "transfer drift",
    )
    samples = {
        label: [runs[f"transfer-{i}-{label}"] for i in range(p["transfer_repeats"])]
        for label in ("parent", "challenger")
    }
    for label, group in samples.items():
        expected = prior if label == "challenger" else p["baseline"]
        require(
            all(
                x["genome"] == expected
                and x["query_count"] == p["workloads"]["transfer"]["rows"]
                for x in group
            ),
            "changed transfer batch",
        )
        require(len({x["evidence"] for x in group}) == 1, "unstable answer")
    original, new = samples.values()
    require(
        comparison(original, new, p["accept"]) == final["metrics"],
        "unverified transfer timing",
    )
    require(not final["financial_promotion"], "financial authority is out of scope")
    allowed = (
        final["metrics"]["accepted"]
        and "challenger" in final["pareto"]
        and prior != p["baseline"]
    )
    require(
        final["accepted"] == allowed
        and final["champion"] == (prior if allowed else p["baseline"]),
        "unsupported champion",
    )
    current = sha(p["baseline"])
    for row in state["releases"]:
        require(
            row["prior"] == current
            and row["review"] == sha(final)
            and row["method"] in (sha(p["baseline"]), sha(final["champion"])),
            "unverified switch",
        )
        current = row["method"]
    require(current == state["head"], "active method mismatch")
    q = final["metrics"]

    def stats(items):
        return {
            k: median(r["profile"][k] for r in items)
            for k in ("statistics", "cognition", "child_rss_kib", "reused")
        }

    return dict(
        instance=spec["target"],
        runtime=spec["runtime"],
        controller_runtime=policy["runtime"],
        active=current,
        review=sha(final),
        releases=state["releases"],
        timeline=timeline,
        call_count=len(runs),
        cpu_child_seconds=sum(t["meter"]["child_cpu"] for t in runs.values()),
        summed_call_s=sum(t["e2e"] for t in runs.values()),
        transfer_metrics=q,
        worker_median_ratio=median(
            a["meter"]["wall"] / b["meter"]["wall"] for a, b in zip(original, new)
        ),
        raw_profile=stats(original),
        chosen_profile=stats(new),
        independent_queries=p["workloads"]["transfer"]["rows"],
        numeric_kernel_ratio=q["reference_numerical_seconds"] / q["numerical_seconds"],
        rejected={
            k: dict(
                errors=t["errors"],
                wrong_approvals=t["false_approvals"],
                bp=t["max_abs_error_bp"],
            )
            for k, t in runs.items()
            if t.get("admissible") is False
        },
        scope="engineering only",
        rechecked_labels=False,
        generation_accesses=dict(Counter(k.split("-")[0] for k in runs)),
        external_calls=0,
        live_orders=0,
        gpu_seconds=0,
        financial_out_of_sample_utility=None,
        incremental_rental_charge=None,
        llm_generalization=None,
    )


if __name__ == "__main__":
    evidence = audit(ROOT)
    put(ROOT / "audit.json", evidence)
    print(
        json.dumps(
            {
                k: evidence[k]
                for k in [
                    "active",
                    "call_count",
                    "cpu_child_seconds",
                    "summed_call_s",
                    "worker_median_ratio",
                    "numeric_kernel_ratio",
                    "rejected",
                ]
            }
        )
    )
