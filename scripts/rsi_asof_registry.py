"""Content-addressed research method registry. Never dispatches trades, GPU runs or a new benchmark."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path

from stockagent.research.rsi import asof_study as study
from stockagent.research.rsi.engine import file_sha, load, pareto, put, require, sha


def archive(root: Path, *, report_id: str, review_digest: str):
    run = root / "run"
    review = root / "audit.json"
    require(file_sha(review) == review_digest, "external review changed")
    proof = load(review)
    report = load(run / "report.json")
    require(sha(report) == report_id == proof["report"], "unverified experiment")
    protocol, seal = load(run / "protocol.json"), load(run / "seal.json")
    require(
        report["protocol"]
        == proof["verified_protocol"]
        == sha(protocol)
        == seal["protocol"]
        and report["seal"] == sha(seal)
        and sha(load(run / "entropy.json")) == report["entropy"],
        "invalid experiment chain",
    )
    require(
        report["promotion"] == "none"
        and proof["financial_promotion"] is False
        and report["financial_result"] is False
        and proof["fresh_calls"] == 0,
        "scope changed",
    )
    cfg = protocol["config"]
    require(
        proof["calls"] == len(report["calls"]) == cfg["budget"]["max_calls"] == 66
        and proof["unseen_batches"] == len(cfg["blind"]) == 8,
        "incomplete review",
    )
    for p in ("asof_program.py", "asof_study.py", "asof_challenges.py"):
        require(
            file_sha(Path(study.__file__).with_name(p)) == protocol["benchmarks"][p],
            "source drift",
        )
    measures = {}
    for folder in ["calls", "tickets"]:
        require(
            {p.name for p in (run / folder).iterdir()} == set(report["calls"]),
            "unexpected calls",
        )
    for name, digest in report["calls"].items():
        p = run / "calls" / name
        require(file_sha(p) == digest, "modified evidence")
        row = load(p)
        expected = {k: row[k] for k in ("protocol", "plan", "task", "tag")}
        require(
            name == row["tag"] + ".json"
            and row["protocol"] == sha(protocol)
            and expected == load(run / "tickets" / name)
            and row["answers_hash"] == sha(row["answers"]),
            "answer or ticket drift",
        )
        if name.startswith("dev") or name.startswith("prompt-"):
            measures[row["tag"]] = row
    controller = seal["controller"]
    require(
        controller == load(run / "controller.json")
        and controller["parent"] == cfg["previous_sha256"]
        and controller["protocol"] == sha(protocol),
        "unverified parent",
    )
    require(
        sha(load(run / "training.json")) == seal["inputs"]
        and sha(load(run / "prompt.json")) == seal["prompts"],
        "development evidence changed",
    )
    require(proof["retained"] == report["retained"] in study.STAGES, "invalid decision")
    winner = report["retained"]
    if winner != "control":
        require(
            report["checks"]["control_to_" + winner]
            and all(
                report["blind"]["pairs"]["control_to_" + winner][s]
                for s in ("exact", "passed")
            ),
            "failed comparison",
        )
    if winner == "adaptive":
        require(
            report["checks"]["fixed_to_adaptive"]
            and report["blind"]["pairs"]["fixed_to_adaptive"]["same_plans"] < 8,
            "no evidence of adaptive gain",
        )
    # Only development timings and program structures are reusable by proposal generation.
    prompts = {}
    for key in study.PROMPTS:
        r = measures["prompt-" + key]
        prompts[key] = dict(
            admissible=r["correct"],
            e2e=r["seconds"],
            profile=dict(child_rss_kib=r["rss"]),
            would_send_o200k=r["tokens"],
            complexity=0 if key == "prior" else 1,
        )
    prompt_front = pareto(prompts)
    methods = {}
    for method in study.METHODS:
        trials = [measures[f"dev{i}-{method}"] for i in range(len(cfg["dev"]))]
        methods[method] = dict(
            admissible=all(r["correct"] for r in trials),
            e2e=sum(r["seconds"] for r in trials),
            profile=dict(child_rss_kib=max(r["rss"] for r in trials)),
            would_send_o200k=sum(r["tokens"] for r in trials),
            complexity=len({r["actual"] for r in trials}),
        )
    require(
        winner == "control"
        or (
            controller["prompt"] in prompt_front
            and controller["planner"][winner]["default"] in study.METHODS
        ),
        "uncertified program",
    )
    return dict(
        contract="rsi_research_asof_method_v1",
        review=review_digest,
        report=report_id,
        policy=report["protocol"],
        parent=controller["parent"],
        stage=winner,
        decision=(
            dict(study.CONTROL)
            if winner == "control"
            else dict(
                rule=controller["planner"][winner],
                prompt=controller["prompt"],
                workflow="pre",
            )
        ),
        error_memory={k: r["errors"] for k, r in measures.items() if not r["correct"]},
        prompt_frontier=prompt_front,
        method_frontier=pareto(methods),
        training_costs=methods,
        distinct_controllers=controller["planner"]["fixed"]
        != controller["planner"]["adaptive"],
        next_search=dict(
            reuse_measured_plans=True,
            collapse_identical_plans=True,
            require_unseen_evidence=True,
            requires_new_budget=True,
            authorized_calls=0,
        ),
        domain="engineering_asof_integer_ranges_only",
        financial_admission=False,
    )


def transition(location, config, action):
    baseline = dict(
        contract=config["contract"],
        domain=config["domain"],
        stage="control",
        decision=dict(study.CONTROL),
        financial_admission=False,
    )
    head, prior = sha(config), sha(baseline)
    registry = location / "registry"
    if action == "publish":
        registry.mkdir(exist_ok=True, mode=0o700)
    with (registry / "owner.lock").open("ab" if action == "publish" else "rb") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        for digest, node in [(prior, baseline), (head, config)]:
            p = registry / (digest + ".json")
            if not p.exists() and action == "publish":
                put(p, node)
            require(sha(load(p)) == digest, "unverified method")
        p = registry / "state.json"
        if p.exists():
            state = load(p)
            require(
                (state["retained"], state["control"]) == (head, prior),
                "different version already registered",
            )
        else:
            require(action == "publish", "no confirmed method")
            state = dict(
                retained=head,
                control=prior,
                active=head,
                events=[dict(action="publish", head=head)],
            )
            put(p, state)
        current = head
        for i, event in enumerate(state["events"]):
            if i == 0:
                require(
                    event == dict(action="publish", head=head),
                    "invalid first registration",
                )
            else:
                current, expected = (
                    (prior, "rollback") if current == head else (head, "restore")
                )
                require(
                    event == dict(action=expected, head=current),
                    "unverified method history",
                )
        require(state["events"] and current == state["active"], "invalid active method")
        if action in ("rollback", "restore"):
            target = prior if action == "rollback" else head
            if state["active"] != target:
                state["events"].append(dict(action=action, head=target))
                state["active"] = target
                put(p, state)
        require(load(p) == state, "method commit failed")
        return state


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["publish", "status", "rollback", "restore"])
    parser.add_argument("--report", required=True)
    parser.add_argument("--review", required=True)
    args = parser.parse_args()
    os.umask(0o077)
    require(
        os.environ.get("CONTAINER_ID") == "64811964"
        and os.environ.get("CUDA_VISIBLE_DEVICES") == "",
        "wrong host",
    )
    root = Path.cwd() / "artifacts/operations/rsi-asof-20261221-v1"
    config = archive(root, report_id=args.report, review_digest=args.review)
    state = transition(root, config, args.action)
    print(
        json.dumps(
            dict(
                active=state["active"],
                stage=load(root / "registry" / (state["active"] + ".json"))["stage"],
                events=len(state["events"]),
                new_calls=0,
                financial_admission=False,
            )
        )
    )


if __name__ == "__main__":
    main()
