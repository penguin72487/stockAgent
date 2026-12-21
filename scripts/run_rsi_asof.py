"""Bounded RSI experiment. Run plan then learn, externally bind the seal before challenge."""

import argparse
import fcntl
import json
import os
import secrets
import tempfile
import time
from pathlib import Path

from stockagent.research.rsi import asof_challenges as tasks
from stockagent.research.rsi import asof_study as study
from stockagent.research.rsi import engine, oracle

load, put, sha, need = engine.load, engine.put, engine.sha, engine.require
CONFIG = "configs/research/rsi_asof_20261221.json"
PIN = "a2ce0233441a51946254d48075151af1d777d7daad6eb303c55559a8021aca22"


def frozen(p, data, read_only=False):
    if not p.exists():
        need(not read_only, "missing " + str(p))
        put(p, data)
    need(load(p) == data, "changed record " + p.name)
    return data


def manifest(repo):
    src = Path(__file__).resolve().parents[1]
    need(engine.file_sha(src / CONFIG) == PIN, "unrecognized research scope")
    cfg = load(src / CONFIG)
    need(
        os.environ.get("CONTAINER_ID") == cfg["target"]
        and os.environ.get("CUDA_VISIBLE_DEVICES") == "",
        "engine must run on the enrolled Vast CPU without GPU calls",
    )
    os.chdir(repo / cfg["base"])
    prior = engine.pinned()
    need(
        engine.file_sha(repo / cfg["previous"]) == cfg["previous_sha256"],
        "unverified predecessor",
    )
    report = load(repo / cfg["previous"])
    need(
        report["prior_to_new"]["all_correct"]
        and report["programs"]["new"]["workflow"] == "compiled",
        "missing parent",
    )
    policy = prior["policy"]["budget"]
    need(
        cfg["budget"]["max_calls"] <= policy["launches"]
        and policy["external_llm_calls"] == 0
        and policy["child_cpu_s"] == cfg["budget"]["max_cpu_s_per_call"]
        and policy["child_wall_s"] == cfg["budget"]["max_wall_s_per_call"]
        and policy["child_memory_mib"] == cfg["budget"]["max_memory_mib"],
        "budget drift",
    )
    files = [
        src / "scripts" / name for name in ("run_rsi_asof.py", "audit_rsi_asof.py")
    ]
    files.extend(
        engine.SOURCE / name
        for name in ("asof_program.py", "asof_study.py", "asof_challenges.py")
    )
    return dict(
        config=cfg,
        parent=prior,
        transfer_parent=report["programs"]["new"],
        benchmarks={p.name: engine.file_sha(p) for p in files},
        parent_abi="compiled-rule-v1 + new direct interval scan",
    )


def run(repo, manifest_data, invoke, *, mode, external_seal, entropy):
    cfg = manifest_data["config"]
    base = repo / cfg["out"]
    policy = cfg["policy"]
    pid = sha(manifest_data)
    started = time.perf_counter()
    frozen(base / "protocol.json", manifest_data)
    budget = manifest_data["parent"]["policy"]["budget"]
    enc = oracle.tokenizer()

    def call(tag, task, expected, plan, decide=None):
        request_hash = sha(task)
        key = dict(tag=tag, protocol=pid, task=request_hash, plan=plan)
        receipt = base / "calls" / (tag + ".json")
        ticket = base / "tickets" / (tag + ".json")
        if receipt.exists():
            r = load(receipt)
            need(
                load(ticket) == key and all(r[k] == v for k, v in key.items()),
                "receipt changed",
            )
            need(
                r["correct"] == (r["answers"] == expected)
                and r["answers_hash"] == sha(r["answers"]),
                "cannot resume",
            )
            return r
        need(
            (mode == "challenge") == tag.startswith("unseen"),
            "cannot run outside selected phase",
        )
        need(
            not ticket.exists()
            and len(list((base / "tickets").glob("*.json")))
            < cfg["budget"]["max_calls"],
            "orphan or exhausted budget",
        )
        put(ticket, key)
        t = time.perf_counter()
        if decide:
            need(decide() == plan, "nonreproducible controller")
        reply, cost = invoke(dict(op="assess", plan=plan, **task), budget)
        rows = reply["rows"]
        need(
            isinstance(rows, list)
            and len(rows) == len(expected)
            and all(
                x is None
                or type(x) == list
                and len(x) == 2
                and all(type(v) == int for v in x)
                for x in rows
            ),
            "invalid answer encoding",
        )
        correct = rows == expected
        seconds = time.perf_counter() - t
        # Text accounting is an external instrument, not a candidate speedup.
        tokens = sum(len(enc.encode_ordinary(text)) * n for text, n in reply["packets"])
        row = dict(
            **key,
            cost=cost,
            seconds=seconds,
            tokens=tokens,
            packets=reply["packets"],
            rss=reply["profile"]["rss_kib"],
            evaluated=reply["evaluated"],
            actual=reply["method"],
            profile=reply["profile"],
            correct=correct,
            errors=sum(x != y for x, y in zip(rows, expected, strict=True)),
            answers=rows,
            answers_hash=sha(rows),
        )
        put(receipt, row)
        return row

    if mode == "learn":
        need(not (base / "entropy.json").exists(), "sealed evaluation already opened")
        prompt_task = tasks.make_case([2600, 480, 200, 0], 5132)
        truth = tasks.oracle_rows(prompt_task)
        proposals = [
            call("prompt-" + p, prompt_task, truth, dict(study.CONTROL, prompt=p))
            for p in study.PROMPTS
        ]
        chosen = study.prompt_choice(proposals)
        generation = dict(
            prompt=chosen,
            probes={
                r["plan"]["prompt"]: dict(
                    errors=r["errors"],
                    tokens=r["tokens"],
                    seconds=r["seconds"],
                    rss=r["rss"],
                )
                for r in proposals
            },
        )
        frozen(base / "prompt.json", generation)
        table = []
        for j, shape in enumerate(cfg["dev"]):
            data = tasks.make_case(shape, 3910 + j)
            expected = tasks.oracle_rows(data)
            methods = study.METHODS[j:] + study.METHODS[:j]
            measures = {}
            for m in methods:
                rec = call(
                    f"dev{j}-" + m,
                    data,
                    expected,
                    dict(method=m, prompt=chosen, workflow="pre"),
                )
                measures[m] = rec["profile"]["kernel_s"] if rec["correct"] else None
            table.append(dict(features=study.describe(data), costs=measures))
        frozen(base / "training.json", table)
        planner = study.fit(table, policy["planner_penalty_seconds"])
        controller = dict(
            prompt=chosen, planner=planner, parent=cfg["previous_sha256"], protocol=pid
        )
        frozen(base / "controller.json", controller)
    else:
        controller = load(base / "controller.json")
        need(
            external_seal and sha(load(base / "seal.json")) == external_seal,
            "external seal required",
        )

    def measures(tag, n, task):
        expected = tasks.oracle_rows(task)
        need(
            any(v is None for v in expected) and any(v is not None for v in expected),
            "degenerate challenge",
        )
        arms = study.STAGES[n % 3 :] + study.STAGES[: n % 3]
        if n // 3 % 2:
            arms = tuple(reversed(arms))
        results = {}
        for name in arms:

            def choose(stage=name):
                return study.decision(controller, stage, task)

            results[name] = call(tag + "-" + name, task, expected, choose(), choose)
        return results

    validation = [
        measures("qual" + str(i), i, tasks.make_case(shape, 7100 + i))
        for i, shape in enumerate(cfg["qualify"])
    ]
    qual = study.compare(validation, policy)
    dev_calls = {
        p.name: engine.file_sha(p)
        for p in sorted((base / "calls").glob("*.json"))
        if not p.name.startswith("unseen")
    }
    seal = frozen(
        base / "seal.json",
        dict(
            protocol=pid,
            controller=controller,
            qual=qual,
            inputs=sha(load(base / "training.json")),
            prompts=sha(load(base / "prompt.json")),
            development=dev_calls,
        ),
        read_only=mode == "challenge",
    )
    need(len(dev_calls) == 42, "unexpected exploration count")
    if mode == "learn":
        return dict(
            seal=sha(seal),
            controller=controller,
            qual=qual,
            calls=len(dev_calls),
            seconds=time.perf_counter() - started,
        )
    need(external_seal == sha(seal), "different qualification")
    path = base / "entropy.json"
    if not path.exists():
        need(
            entropy
            and len(bytes.fromhex(entropy)) == 32
            and not list((base / "tickets").glob("unseen*")),
            "separate post-lock entropy required",
        )
        seeds = [secrets.randbits(60) for _ in cfg["blind"]]
        put(path, dict(seal=external_seal, client=entropy, seeds=seeds))
    seed_doc = load(path)
    need(
        seed_doc["client"] == entropy
        and seed_doc["seal"] == external_seal
        and len(set(seed_doc["seeds"])) == len(cfg["blind"]),
        "changed challenges",
    )
    tests = []
    for i, (case, secret) in enumerate(
        zip(cfg["blind"], seed_doc["seeds"], strict=True)
    ):
        seed = int(sha([external_seal, entropy, secret])[:15], 16)
        task, details = tasks.holdout(repo, cfg, case, seed)
        frozen(
            base / f"unseen{i}.json",
            dict(meta=details, request=sha(task), policy=external_seal),
        )
        tests.append(measures(f"unseen{i}", i, task))
    result = study.compare(tests, policy)
    files = {p.name: engine.file_sha(p) for p in (base / "calls").glob("*.json")}
    need(len(files) == cfg["budget"]["max_calls"], "call inventory changed")
    passed = {
        pair: obs["passed"] and qual["pairs"][pair]["passed"]
        for pair, obs in result["pairs"].items()
    }
    winner = (
        "adaptive"
        if passed["control_to_adaptive"] and passed["fixed_to_adaptive"]
        else "fixed"
        if passed["control_to_fixed"]
        else "control"
    )
    report = dict(
        protocol=pid,
        seal=external_seal,
        entropy=sha(seed_doc),
        blind=result,
        checks=passed,
        retained=winner,
        previous="control",
        promotion="none",
        financial_result=False,
        calls=files,
        queries=sum(len(x["control"]["answers"]) for x in tests),
        elapsed_s=time.perf_counter() - started,
    )
    if (base / "report.json").exists():
        report["elapsed_s"] = load(base / "report.json")["elapsed_s"]
    frozen(base / "report.json", report)
    return {k: v for k, v in report.items() if k != "calls"}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["plan", "learn", "challenge"])
    p.add_argument("--expected")
    p.add_argument("--seal")
    p.add_argument("--entropy")
    args = p.parse_args()
    os.umask(0o077)
    repo = Path.cwd()
    m = manifest(repo)
    if args.mode == "plan":
        print(sha(m))
        return
    need(args.expected == sha(m), "unapproved release")
    base = repo / m["config"]["out"]
    base.mkdir(parents=True, exist_ok=True)
    with (base / "owner.lock").open("ab") as lock, tempfile.TemporaryDirectory() as tmp:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        evidence = run(
            repo,
            m,
            study.chamber(Path(tmp)),
            mode=args.mode,
            external_seal=args.seal,
            entropy=args.entropy,
        )
        print(json.dumps(evidence, allow_nan=False))


if __name__ == "__main__":
    main()
