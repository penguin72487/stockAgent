"""Bounded selection over a closed set of execution, context and proposal programs."""

from __future__ import annotations

from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import statistics
import tempfile
import time

import numpy as np

from . import oracle, sandbox

POLICY = Path("configs/research/rsi_aqrs_20261221.json")
PIN = "36057922042a024df5da931f443d8c9adda2c6d35e9016eaee81873a473ab032"
ROOT = Path("artifacts/operations/rsi-aqrs-engine-v1")
SOURCE = Path(__file__).parent


def require(condition, msg):
    if not condition:
        raise ValueError(msg)


def encode(obj):
    return json.dumps(
        obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def sha(obj):
    return hashlib.sha256(encode(obj)).hexdigest()


def file_sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def load(p):
    return json.loads(p.read_bytes())


def put(path, obj):
    path.parent.mkdir(exist_ok=True, parents=True)
    data = encode(obj) + b"\n"
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(data)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def pinned():
    require(file_sha(POLICY) == PIN, "policy drift, new reviewed campaign required")
    paths = [
        SOURCE / k
        for k in ("worker.py", "oracle.py", "capsule.py", "sandbox.py", "engine.py")
    ]
    paths.extend([SOURCE.parent / "aqrs_verify.py", Path("scripts/run_rsi_aqrs.py")])
    return dict(
        policy=load(POLICY),
        digest=PIN,
        files={p.name: file_sha(p) for p in paths},
        runtime=[platform.python_version(), np.__version__, platform.machine()],
        target="Vast-64811964",
        mode="bounded_system_research_no_financial_selection",
    )


def validate(plan, genome):
    rules = plan["rules"]
    require(isinstance(genome, dict) and set(genome) == set(rules), "unexpected gene")
    for name, allowed in rules.items():
        require(
            type(genome[name]) is type(allowed[0]) and genome[name] in allowed,
            "invalid gene",
        )
    return genome


def complexity(g):
    return (
        1
        + int(g["reuse"])
        + int(g["lookup"] == "index")
        + {"compiled": 0, "single": 1, "two_pass": 2}[g["workflow"]]
        + int(g["kernel"] != "dense")
        + int(g["examples"])
    )


def vector(r):
    return (
        r["e2e"],
        r["profile"]["child_rss_kib"],
        r["would_send_o200k"],
        r["complexity"],
    )


def pareto(rows):
    def dominates(a, b):
        return all(x <= y for x, y in zip(vector(a), vector(b))) and vector(
            a
        ) != vector(b)

    valid = {k: v for k, v in rows.items() if v["admissible"]}
    return [
        k for k, r in valid.items() if not any(dominates(v, r) for v in valid.values())
    ]


def comparison(base, candidate, rule):
    require(len(base) == len(candidate) and len(base) > 0, "incomplete pairing")
    ratios = [b["e2e"] / c["e2e"] for b, c in zip(base, candidate)]
    median = statistics.median
    speed = median(ratios)
    wins = sum(x > 1.0 for x in ratios)
    tokens = max(v["would_send_o200k"] for v in candidate)
    peak = max(v["profile"]["child_rss_kib"] for v in candidate)
    ok = all(v["admissible"] for v in base + candidate)
    accepted = (
        ok
        and speed >= rule["minimum_median_speedup"]
        and wins >= rule["qualification_pairs"]
        and tokens <= max(v["would_send_o200k"] for v in base) * rule["max_token_ratio"]
        and peak
        <= max(v["profile"]["child_rss_kib"] for v in base) * rule["max_memory_ratio"]
    )
    return dict(
        accepted=accepted,
        correct=ok,
        median_ratio=speed,
        paired_ratios=ratios,
        wins=wins,
        baseline_seconds=median(v["e2e"] for v in base),
        candidate_seconds=median(v["e2e"] for v in candidate),
        numerical_seconds=median(v["profile"]["statistics"] for v in candidate),
        reference_numerical_seconds=median(v["profile"]["statistics"] for v in base),
        peak_kib=peak,
        baseline_peak_kib=max(v["profile"]["child_rss_kib"] for v in base),
        would_send_o200k=tokens,
        baseline_would_send_o200k=base[0]["would_send_o200k"],
        maximum_error_bp=max(v["max_abs_error_bp"] for v in candidate),
    )


class Engine:
    """One versioned trial DAG. Proposers are never passed the controller, answers or seeds for other stages."""

    def __init__(self, root, spec, readonly=False):
        self.root, self.spec, self.readonly = root, spec, readonly
        self.policy = spec["policy"]
        self.db = root / "state.json"
        if not self.db.exists():
            require(not readonly and not (root / "calls").exists(), "missing authority")
            seed = secrets.token_hex(32)
            put(root / "private" / "seed.json", seed)
            put(root / "constitution.json", spec)
            put(
                self.db,
                dict(
                    contract=sha(spec),
                    seed=sha(seed),
                    billed=[],
                    records={},
                    head=sha(self.policy["baseline"]),
                    generations=[],
                    started=time.time(),
                    releases=[],
                    rejections=[],
                ),
            )
        self.state = load(self.db)
        self.seed = load(root / "private" / "seed.json")
        require(
            sha(spec) == self.state["contract"] == sha(load(root / "constitution.json"))
            and sha(self.seed) == self.state["seed"],
            "immutable inputs changed",
        )
        self.reused = 0

    def save(self):
        require(not self.readonly, "read only")
        put(self.db, self.state)

    def once(self, name, value):
        p = self.root / name
        if p.exists():
            require(sha(load(p)) == sha(value), "sealed artifact changed: " + name)
        else:
            require(not self.readonly, "missing receipt")
            put(p, value)
        return sha(value)

    def workload(self, name, stage):
        seed = int(sha([self.seed, name, stage])[:16], 16)
        payload, truth = oracle.make_workload(self.policy, stage, seed)
        return payload, truth, sha([payload, truth])

    def call(self, tag, request, truth=None):
        p = self.root / "calls" / (tag + ".json")
        identity = sha([self.state["contract"], tag, request])
        entries = self.state["records"]
        budget = self.policy["budget"]
        if p.exists():
            doc = load(p)
            require(
                doc["identity"] == identity, "different request under an existing name"
            )
            if tag not in entries:
                require(
                    self.state["billed"][-1] == tag and not self.readonly,
                    "unbilled receipt",
                )
                entries[tag] = sha(doc)
                self.save()
            require(sha(doc) == entries[tag], "receipt mismatch")
            self.reused += 1
            return doc["result"]
        require(not self.readonly and tag not in entries, "missing billed receipt")
        require(len(self.state["billed"]) < budget["launches"], "compute cap")
        self.state["billed"].append(tag)
        self.save()
        started = time.perf_counter()
        try:
            reply, meter = sandbox.invoke(request, budget)
            if truth is None:
                candidates = reply["proposals"]
                require(
                    len(candidates) <= self.policy["dev_width"]
                    and len({sha(g) for g in candidates}) == len(candidates),
                    "invalid search set",
                )
                result = dict(
                    proposals=[validate(self.policy, g) for g in candidates],
                    meter=meter,
                )
            else:
                g = request["genome"]
                grade = oracle.assess(reply, truth, g, self.policy["accept"])
                # Approximate methods stay in development even if lucky on one finite fixture.
                approx = g["kernel"] == "thin" or g["context"] == "lossy"
                result = dict(
                    **grade,
                    genome=g,
                    profile=reply["profile"],
                    meter=meter,
                    admissible=grade["correct"] and not approx,
                    complexity=complexity(g),
                    semantics="information_change"
                    if approx
                    else ("tolerance" if g["kernel"] != "dense" else "exact"),
                )
            result["e2e"] = time.perf_counter() - started
        except Exception as err:
            self.state["rejections"].append(dict(tag=tag, reason=str(err)[:350]))
            self.save()
            raise
        doc = dict(identity=identity, result=result)
        put(p, doc)
        entries[tag] = sha(doc)
        self.save()
        return result

    def measure(self, tag, g, work):
        payload, truth, _ = work
        return self.call(tag, dict(payload, genome=validate(self.policy, g)), truth)

    def compare(self, tag, arms, work, repeats):
        """Run real fresh processes, reversing all lanes on alternate repetitions."""
        samples = {n: [] for n in arms}
        for i in range(repeats):
            order = list(arms)
            for name in order[::-1] if i % 2 else order:
                run = self.measure(f"{tag}-{i}-{name}", arms[name], work)
                samples[name].append(run)
        medians = {}
        for k, seq in samples.items():
            medians[k] = {
                **seq[0],
                "e2e": statistics.median(r["e2e"] for r in seq),
                "admissible": all(r["admissible"] for r in seq),
                "profile": {
                    **seq[0]["profile"],
                    "child_rss_kib": max(r["profile"]["child_rss_kib"] for r in seq),
                },
            }
        return (
            {
                k: comparison(samples["parent"], seq, self.policy["accept"])
                for k, seq in samples.items()
                if k != "parent"
            },
            pareto(medians),
        )

    def generation(self, index, parent, breeder, misses):
        tag = f"g{index}"
        dev = self.workload(tag, "dev")
        base = self.measure(tag + "-dev-parent", parent, dev)
        require(base["admissible"], "invalid incumbent")
        profile = base["profile"]
        scope = dict(
            incumbent=parent,
            profile=profile,
            misses=misses,
            width=self.policy["dev_width"],
        )
        lineages = {}
        winners = {}
        outcomes = []
        lanes = (("fixed", "fixed"), ("adaptive", breeder))
        require(
            self.policy["elite_width"] == len(lanes), "unexpected qualification width"
        )
        for label, op in lanes:
            require(op in self.policy["breeders"], "unknown proposal engine")
            choice = self.call(
                tag + "-propose-" + label,
                dict(op="propose", input=dict(scope, breeder=op)),
            )
            items = choice["proposals"]
            require(
                len(items) == self.policy["dev_width"], "incomplete search allowance"
            )
            records = {}
            for j, g in enumerate(items):
                r = self.measure(f"{tag}-dev-{label}-{j}", g, dev)
                records[sha(g)] = r
                outcomes.extend(r["errors"])
            frontier = pareto(records)
            # Prioritize removal of measured work. Wall time includes startup,
            # serialization, inference, collecting counters and external checking.
            pick = (
                min(
                    frontier,
                    key=lambda k: (
                        records[k]["e2e"],
                        records[k]["would_send_o200k"],
                        k,
                    ),
                )
                if frontier
                else None
            )
            winners[label] = records[pick]["genome"] if pick else parent
            lineages[label] = dict(
                algorithm=op,
                proposals=items,
                frontier=frontier,
                selected=pick,
                attempts=[
                    dict(
                        id=h,
                        errors=r["errors"],
                        seconds=r["e2e"],
                        tokens=r["would_send_o200k"],
                        complexity=r["complexity"],
                    )
                    for h, r in records.items()
                ],
            )
        design = dict(
            parent=parent,
            developer=breeder,
            dev=dev[2],
            lineages=lineages,
            nominees=winners,
        )
        frozen = self.once(tag + "-nominees.json", design)
        check = self.workload(tag, "qualification")
        arms = dict(parent=parent, **winners)
        comp, archive = self.compare(
            tag + "-qual", arms, check, self.policy["confirm_repeats"]
        )
        passing = [k for k, r in comp.items() if r["accepted"] and k in archive]
        leader = (
            max(passing, key=lambda k: comp[k]["median_ratio"]) if passing else "parent"
        )
        # Meta feedback is limited to development and qualification. Transfer
        # is generated only after the full method, order and generation are sealed.
        next_breeder = "repair" if outcomes else "profile"
        return dict(
            index=index,
            seal=frozen,
            parent=parent,
            programs=lineages,
            comparison=comp,
            pareto=archive,
            champion=arms[leader],
            leader=leader,
            benchmark=check[2],
            errors=dict(Counter(outcomes)),
            next_controller=dict(breeder=next_breeder, misses=sorted(set(outcomes))),
            profile=profile,
        )

    def run(self, steps):
        oracle.tokenizer()
        p = self.policy
        incumbent = p["baseline"]
        stagnant = 0
        controller = dict(breeder="repair", misses=[])
        new = 0
        completed = 0
        for index in range(1, p["max_generations"] + 1):
            if stagnant >= p["max_stagnation"]:
                break
            seen = len(self.state["generations"]) >= index
            if not seen and steps is not None and new >= steps:
                return dict(state="paused", generations=index - 1)
            event = self.generation(index, incumbent, **controller)
            if seen:
                require(
                    sha(event) == sha(self.state["generations"][index - 1]),
                    "non-reproducible generation",
                )
            else:
                self.state["generations"].append(event)
                self.save()
                new += 1
                print("generation", index, event["leader"], event["errors"], flush=True)
            stagnant = stagnant + 1 if event["leader"] == "parent" else 0
            controller = event["next_controller"]
            incumbent = event["champion"]
            completed = index
        require(len(self.state["generations"]) == completed, "generation chain")
        lock = self.once(
            "transfer-lock.json",
            dict(
                challenger=incumbent,
                baseline=p["baseline"],
                generations=sha(self.state["generations"]),
                protocol=self.state["contract"],
            ),
        )
        hold = self.workload("end", "transfer")
        result, frontier = self.compare(
            "transfer",
            dict(parent=p["baseline"], challenger=incumbent),
            hold,
            p["transfer_repeats"],
        )
        eligible = (
            result["challenger"]["accepted"]
            and "challenger" in frontier
            and incumbent != p["baseline"]
        )
        chosen = incumbent if eligible else p["baseline"]
        record = dict(
            transfer_lock=lock,
            source=hold[2],
            metrics=result["challenger"],
            pareto=frontier,
            champion=chosen,
            accepted=eligible,
            scope="sandbox only",
            financial_promotion=False,
            generation_count=len(self.state["generations"]),
            physical_calls=len(self.state["billed"]),
            billed_by_purpose=dict(
                Counter(
                    s.split("-")[1] if s.startswith("g") else "transfer"
                    for s in self.state["billed"]
                )
            ),
            stop="stagnation" if stagnant >= p["max_stagnation"] else "generation cap",
        )
        receipt = self.once("review.json", record)
        if not self.state["releases"]:
            require(not self.readonly, "no signed-off release record")
            self.state["releases"].append(
                dict(method=sha(chosen), prior=self.state["head"], review=receipt)
            )
            self.state["head"] = sha(chosen)
            self.save()
        self.validate_history()
        return record

    def validate_history(self):
        p = self.policy
        require(len(self.state["billed"]) <= p["budget"]["launches"], "exhausted cap")
        require(
            set(self.state["records"]) <= set(self.state["billed"]), "unbilled record"
        )
        require(
            set(self.state["records"])
            == {f.stem for f in (self.root / "calls").glob("*.json")},
            "unexpected evidence",
        )
        applied = sha(p["baseline"])
        review = load(self.root / "review.json")
        for item in self.state["releases"]:
            require(
                item["prior"] == applied and item["review"] == sha(review),
                "release lineage",
            )
            require(
                item["method"] in (sha(p["baseline"]), sha(review["champion"])),
                "unreviewed champion",
            )
            applied = item["method"]
        require(applied == self.state["head"], "head drift")

    def switch(self, rollback):
        self.validate_history()
        r = load(self.root / "review.json")
        name = sha(self.policy["baseline"] if rollback else r["champion"])
        if name != self.state["head"]:
            self.state["releases"].append(
                dict(prior=self.state["head"], method=name, review=sha(r))
            )
            self.state["head"] = name
            self.save()
        return dict(head=name, rollback=rollback, scope="engineering only")
