"""Run a numeric policy study or inspect the retired pre-separation receipts."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stockagent.research.rsi import astra, discovery as d, evidence, replication as rep
from stockagent.research.rsi.engine import load, put, sha, require, encode, file_sha

CONFIG = Path("configs/research/rsi_research.json")
PIN = "8ae8790087a8f14cd935cc5ba78d1113b7a3d57f4da9e7bc5cd6ef83db80a3ee"
BASE = Path("artifacts/operations/rsi-research")


def immutable(path, values):
    if path.exists():
        require(load(path) == values, "changed phase: " + path.name)
    else:
        put(path, values)
    # The first invocation and a restart must consume the identical wire order.
    return load(path)


def development_memory(parent):
    """A bounded summary of previous development mistakes. No raw prompts or evaluation labels."""
    if not parent:
        return None
    root = BASE / parent["turn"]
    require(sha(read_closed(root)) == parent["id"], "wrong memory parent")
    archive = load(root / "frozen.json")
    lessons = []
    for v in archive["versions"]:
        q = v["quality"]
        lessons.append(
            dict(
                style=v["program"]["style"],
                rule=v["program"]["rule"],
                n=q["n"],
                correct=q["correct"],
                missed=q["missed"],
                false_claims=q["false_claims"],
                compiled_correct=v["compiled_rule"]["correct"],
            )
        )
    return dict(
        training=sha(archive), observations=lessons, search=archive["trained"]["best"]
    )


def proposing(callback, memory):
    """Only the prompt editor receives prior development statistics. Both tested solvers stay blind."""

    def send(tag, text, schema):
        if memory is not None and tag.startswith("mutation-"):
            text = (
                "Prior development statistics only. Check whether earlier failures recur before reusing a rule.\n"
                + encode(memory).decode()
                + "\n"
                + text
            )
        return callback(tag, text, schema)

    return send


def history(folder):
    return {
        str(p.relative_to(folder)): file_sha(p)
        for p in sorted(folder.rglob("*.json"))
        if p.name != "closed.json" and p.is_file()
    }


def read_closed(folder):
    seal = load(folder / "closed.json")
    require(
        seal["receipts"] == history(folder)
        and sha(load(folder / "report.json")) == seal["report"],
        "evidence drift",
    )
    return load(folder / "report.json")


def prior_state(cfg):
    path = BASE / "active.json"
    ref = load(path) if path.exists() else None
    if ref is None:
        return None, dict(prompt=d.initial(cfg), rule=d.START, compute="single")
    require(re.fullmatch(r"[a-z][a-z0-9_-]{2,58}", ref["turn"]), "invalid parent name")
    folder = BASE / ref["turn"]
    report = read_closed(folder)
    require(
        sha(report) == ref["id"]
        and report["config"] == PIN
        and report["financial_admission"] is False,
        "unexpected parent",
    )
    return ref, report["next"]


def audit(folder, cfg):
    """Read-back path. Never invokes Codex or executes the candidate."""
    report = read_closed(folder)
    spec = load(folder / "manifest.json")
    require(
        spec["config"] == PIN and sha(spec) == report["identity"], "unbound experiment"
    )
    require(
        all(file_sha(Path(name)) == v for name, v in spec["files"].items()),
        "source drift; audit with frozen release",
    )

    def step(name):
        return load(folder / (name + ".json"))

    if step("finish") != dict(
        report=sha(report), status="closed", financial_promotion=False
    ):
        raise ValueError("missing peer close")
    a = step("prepare")
    require(
        a["profile"] == d.summarize_profile(a["groups"], cfg["admission"]),
        "timing comparison drift",
    )
    for r in a["costs"] + step("challenge")["costs"]:
        guard = r["isolation"]
        require(
            guard["uid"] == guard["gid"] == 65534
            and not any(guard[k] for k in ("root", "filesystem", "network", "writable"))
            and guard["no_new_privileges"],
            "unsafe capsule",
        )
    dev = a["development"]
    data, y = evidence.make_batch(
        "development",
        int(dev["seed"], 16),
        cfg["dev"],
        cfg["profile"]["days_per_window"],
    )
    require(
        dev["truth"] == y
        and dev["rows"] == evidence.display(evidence.paired_sums(data), data.shape[-1]),
        "dev drift",
    )
    require(a["historical_prefix"] == evidence.prefix(cfg), "training evidence drift")

    def recorded(tag, query, schema):
        receipt = load(folder / "astra" / (tag + ".json"))
        value = receipt["payload"]
        require(
            receipt["request"]
            == sha([sha(spec), tag, query, schema, cfg["agent"], spec["cli"]])
            and receipt["hash"] == sha(value)
            and value["request_text"] == query
            and value["schema"] == schema
            and value["model"] == cfg["agent"]["model"]
            and value["tool_calls"] == 0,
            "wrong inference",
        )
        return value

    require(
        spec["development_memory"] == development_memory(spec["parent"]), "memory drift"
    )
    frozen = rep.develop(
        cfg, dev, spec["baseline"], proposing(recorded, spec["development_memory"])
    )
    challenge, keys = step("challenge"), step("open")
    require(
        frozen == step("frozen") and sha(frozen) == challenge["frozen"],
        "nomination drift",
    )
    answers = step("answers")
    require(keys["sealed_answers"] == sha(answers), "blind responses drift")
    gold = rep.validate_keys(cfg, sha(spec), challenge, keys["seeds"])
    replay = rep.answer(challenge["batches"], frozen, spec["baseline"], recorded)
    for actual, expected in zip(answers, replay, strict=True):
        require(set(actual) == set(expected), "method set changed")
        for k in expected:
            require(
                actual[k]["picks"] == expected[k]["picks"]
                and actual[k]["tokens"] == expected[k]["tokens"],
                "changed decisions",
            )
    decision = rep.judge(cfg, answers, gold)
    require(
        decision == report["decision"] and report["financial_admission"] is False,
        "invalid disposition",
    )
    nxt = rep.next_program(spec["baseline"], frozen, decision, a)
    require(
        nxt == report["next"] and report["parent"] == spec["parent"],
        "wrong research head",
    )
    claim = rep.nominate(a["historical_prefix"], nxt)
    require(
        claim == step("proposal")
        and evidence.assess(cfg, claim["diagnostic"])
        == step("review")
        == report["historical"],
        "replication drift",
    )
    return dict(
        verified=sha(report), turn=spec["turn"], new_calls=0, financial_admission=False
    )


def verify_turn(folder, cfg):
    from stockagent.research.rsi.wire import GENESIS, verify_genesis

    if sha(load(folder / "manifest.json")) == GENESIS:
        read_closed(folder)
        return verify_genesis(folder)
    return audit(folder, cfg)


def simulate_archive(folder, cfg, spec, *, read_response, fetch_stage):
    """Replay a legacy data fixture with explicit inputs, without live services."""
    ident = sha(spec)

    def stage(key, **params):
        request = dict(identity=ident, step=key, **params)
        payload = fetch_stage(None, None, ident, request)
        immutable(folder / (key + ".json"), payload)
        print("verified phase", key, sha(payload)[:10], flush=True)
        return payload

    def infer(tag, query, schema):
        result = read_response(
            folder, ident, tag, query, schema, cfg["agent"], spec["cli"]
        )
        print("Codex", tag, round(result["seconds"], 2), result["usage"], flush=True)
        # Restore the recorded field order before interpolating a model reply
        # (including CLI usage counters) into the next round's input.
        return json.loads(encode(result))

    prepared = stage("prepare")
    frozen = immutable(
        folder / "frozen.json",
        rep.develop(
            cfg,
            prepared["development"],
            spec["baseline"],
            proposing(infer, spec["development_memory"]),
        ),
    )
    challenge = stage("challenge", development=sha(prepared), frozen=sha(frozen))
    path = folder / "answers.json"
    if not path.exists():
        put(path, rep.answer(challenge["batches"], frozen, spec["baseline"], infer))
    answers = load(path)
    opened = stage("open", challenge=sha(challenge), sealed_answers=sha(answers))
    labels = rep.validate_keys(cfg, ident, challenge, opened["seeds"])
    judgment = rep.judge(cfg, answers, labels)
    nxt = rep.next_program(spec["baseline"], frozen, judgment, prepared)
    proposal = immutable(
        folder / "proposal.json", rep.nominate(prepared["historical_prefix"], nxt)
    )
    history_result = stage(
        "review",
        review=sha(opened),
        proposal=sha(proposal),
        diagnostic=proposal["diagnostic"],
    )
    report = immutable(
        folder / "report.json",
        dict(
            identity=ident,
            config=PIN,
            parent=spec["parent"],
            next=nxt,
            decision=judgment,
            historical=history_result,
            financial_admission=False,
            remote="offline archive",
        ),
    )
    stage("finish", prior=sha(history_result), report=sha(report))
    immutable(
        folder / "closed.json", dict(report=sha(report), receipts=history(folder))
    )


def main():
    if any(v in ("opportunity-20261221", "--turn=opportunity-20261221") for v in sys.argv[1:]):
        from scripts.audit_rsi_opportunity import audit

        parser = argparse.ArgumentParser(description="Read-only numerical opportunity research")
        parser.add_argument("action", choices=["plan", "audit", "report"])
        parser.add_argument("--turn", choices=["opportunity-20261221"], required=True)
        args = parser.parse_args()
        if args.action == "audit":
            result = audit()
        else:
            from scripts.report_rsi_opportunity import export, proposal

            result = proposal() if args.action == "plan" else export()
        print(json.dumps(result, allow_nan=False))
        return
    if any(
        v in ("inventory-20261221", "--turn=inventory-20261221") for v in sys.argv[1:]
    ):
        from scripts.audit_rsi_inventory import audit, proposal

        parser = argparse.ArgumentParser(
            description="Read the sealed numerical inventory study"
        )
        parser.add_argument("action", choices=["plan", "audit", "report"])
        parser.add_argument("--turn", choices=["inventory-20261221"], required=True)
        args = parser.parse_args()
        if args.action == "report":
            from scripts.report_rsi_inventory import export

            result = export()
        else:
            result = audit() if args.action == "audit" else proposal()
        print(json.dumps(result, allow_nan=False))
        return
    if any(v in ("demand-20261221", "--turn=demand-20261221") for v in sys.argv[1:]):
        from scripts.audit_rsi_demand import audit

        parser = argparse.ArgumentParser(
            description="Verified numerical study readback"
        )
        parser.add_argument("action", choices=["audit", "plan", "report"])
        parser.add_argument("--turn", choices=["demand-20261221"], required=True)
        args = parser.parse_args()
        if args.action == "report":
            from scripts.report_rsi_demand import export

            print(json.dumps(export(), allow_nan=False))
            return
        if args.action == "plan":
            from scripts.plan_rsi_demand import build

            print(json.dumps(build(), allow_nan=False))
            return
        print(json.dumps(audit(), allow_nan=False))
        return
    # The historical directional-prompt demonstration can only be read.
    if "genesis-20261221" in sys.argv[1:]:
        p = argparse.ArgumentParser(description="Archived engineering evidence only")
        p.add_argument("action", choices=["audit"])
        p.add_argument("--turn", choices=["genesis-20261221"], required=True)
        args = p.parse_args()
        print(json.dumps(verify_turn(BASE / args.turn, load(CONFIG))))
        return
    from scripts.rsi_policy_turn import main as policy_main

    policy_main()


if __name__ == "__main__":
    main()
