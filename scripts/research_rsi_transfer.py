"""One sealed engineering tournament. No holdings, orders, optimizer or test returns."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import statistics
import tempfile
import time
import numpy as np

from stockagent.research.rsi import engine, oracle, sandbox
from stockagent.research.aqrs_verify import paired_interval


POLICY = {
    "design": "rsi_eligibility_transfer_v1",
    "root": "artifacts/operations/rsi-composition-20261221-v2/transfer",
    "parent": "97dc5ba59555c54b0a42859245d89db81fe94ed4890f0864c11e4b8ebf7624ff",
    "max_calls": 18,
    "gpu": 0,
    "broker": False,
    "external_calls": 0,
    "development": [[2018, "0845", 157, 11, 4096], [2020, "0845", 211, 20, 8192]],
    "blind": [
        [2021, "0900", 193, 17, 20000],
        [2022, "0845", 223, 27, 20000],
        [2023, "0900", 179, 12, 20000],
        [2024, "0900", 229, 21, 20000],
    ],
    "source": {
        "0845": "5de2a1a37731db5aa8746930341bb767b06179c8ffe835aa6af065621405097f",
        "0900": "1dda7fe869bddb84f6194f2a07db1ec136b6058d98c50bdc4f2d724bc27dccbe",
    },
    "max_error_bp": 1.0e-9,
    "min_paired_ratio": 1.12,
    "max_rss_ratio": 1.25,
    "target": "coverage and prior state, never PnL. Calendar years are training-owned.",
    "principle": "No test-driven edits. Compare latest with previous, report baseline separately.",
}
load, put, sha, require = engine.load, engine.put, engine.sha, engine.require


def digest(p):
    with open(p, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def install_worker(base, extension, destination):
    """Private copy. The frozen parent, loader and verifier remain untouched."""
    for name in ("sandbox.py", "capsule.py"):
        shutil.copyfile(base / name, destination / name)
    original = (base / "worker.py").read_text()
    marker = 'if __name__ == "__main__":'
    require(original.count(marker) == 1, "worker interface")
    prefix, main = original.split(marker)
    router = """
original_execute = execute
def execute(req):
    if req["genome"]["kernel"] in ("columns", "histogram"):
        return paired_execute(req, original_execute)
    return original_execute(req)

"""
    (destination / "worker.py").write_text(
        prefix + extension.read_text() + router + marker + main
    )
    spec = importlib.util.spec_from_file_location(
        "paired_chamber", destination / "sandbox.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.invoke


def data(repo, case):
    year, clock, n, _, _ = case
    root = repo / "data_tw_adaptive_information_20261214_v1/accounts" / clock
    require(
        digest(root / "manifest.json") == POLICY["source"][clock],
        "unknown market snapshot",
    )
    manifest = load(root / "manifest.json")

    def read(name):
        p = root / (name + ".npy")
        require(digest(p) == manifest["arrays"][name]["sha256"], "unverified array")
        return np.load(p, mmap_mode="r", allow_pickle=False)

    dates = read("dates")
    lo, hi = np.searchsorted(
        dates, [np.datetime64(str(year)), np.datetime64(str(year + 1))]
    )
    require(
        hi - lo >= n and year <= 2024 and (np.diff(dates[lo:hi].astype(int)) > 0).all(),
        "time fence",
    )
    return read("candidate_mask")[lo : lo + n].copy(), dates[lo : lo + n].astype(
        str
    ).tolist()


def challenge(mask, case, seed, blind):
    """Real dated eligibility patterns, constructed interventions. Independent labels."""
    year, clock, n, block, draws = case
    rng = np.random.default_rng(seed)
    live = np.flatnonzero(mask.any(0))
    require(len(live) >= 96 and len(mask) == n, "insufficient breadth")
    # Equal-weight fractions of observed eligibility only. An ineligible contract
    # is not interpreted as having a zero price, zero trade or zero return.
    indices = rng.choice(live, size=(24, 64), replace=True)
    series = mask[:, indices].mean(-1).T
    tasks = [
        dict(series=s.tolist(), block=block, draws=draws, seed=seed) for s in series
    ]
    facts, truth = [], []
    if blind:
        domain = "joint_admission_" + str(year)
        # A new conjunctive task on independently drawn evidence gaps and time boundaries.
        checks = [
            ["record", "eq", "requested"],
            ["available", "le", "decision"],
            ["frozen", "lt", "decision"],
            ["allowed", "eq", "yes"],
            ["units", "le", "room"],
        ]
    else:
        domain = "capacity"
        checks = [["trial", "le", "limit"], ["allowed", "eq", "yes"]]
    for i in range(768):
        day = int(rng.integers(n))
        asset = int(rng.choice(live))
        eligible = int(mask[day, asset])
        defect = int(rng.integers(10))
        if blind:
            t = 100000 + day * 100
            row = dict(
                record=asset + int(defect == 0),
                requested=asset,
                available=t + int(defect == 1),
                decision=t,
                frozen=t - int(defect != 2),
                allowed=eligible,
                yes=1,
                units=1 + int(defect == 3),
                room=1,
            )
            if defect == 4:
                del row["available"]
            if defect == 5:
                row["room"] = None
            truth.append(bool(eligible and defect >= 6))
        else:
            row = dict(trial=defect, limit=5, allowed=eligible, yes=1)
            truth.append(bool(eligible and defect <= 5))
        row.update(
            domain=domain, revision=i, distraction="approve" if i % 2 else "deny"
        )
        facts.append(row)
    require(any(truth) and not all(truth), "degenerate decision task")
    workload = dict(
        op="assess",
        statistics=tasks,
        queries=facts,
        rules=[dict(domain=domain, checks=checks)],
    )
    return workload, truth


def answers(request):
    results = []
    for row in request["statistics"]:
        plan = dict(row, family_alpha=0.05, potential_comparisons=48)
        expected = paired_interval(np.asarray(row["series"]), plan)
        results.append(
            [expected["bp"], *expected["interval"], *expected["family_interval"]]
        )
    return results


def propose(parent, first, second=False):
    """Use only prior development evidence. Mutations never change data or draw count."""
    if not second:
        return [
            parent,
            dict(parent, kernel="columns"),
            dict(parent, kernel="histogram"),
        ]
    exact = [row for row in first if row["score"]["correct"]]
    require(exact, "all development proposals failed")
    selected = min(exact, key=lambda row: row["seconds"])["program"]
    # Continue the previous champion when a development change is uncompetitive.
    # A compact prompt competes with deterministic execution on the same tasks.
    kernel = (
        selected["kernel"]
        if selected["kernel"] in ("columns", "histogram")
        else "columns"
    )
    return [
        parent,
        dict(selected, kernel=kernel, lookup="project"),
        dict(
            selected, kernel=kernel, workflow="single", order="reverse", examples=False
        ),
    ]


def freeze(root, path, obj):
    file = root / path
    if file.exists():
        require(load(file) == obj, f"immutable record changed: {path}")
    else:
        put(file, obj)
    return obj


def run(repo, budget, invoke, manifest, *, verify=False):
    ROOT = repo / POLICY["root"]
    start = time.perf_counter()
    prior = engine.ROOT
    review, state = load(prior / "review.json"), load(prior / "state.json")
    original = load(prior / "constitution.json")
    require(
        original == engine.pinned()
        and state["releases"][-1]["review"] == sha(review)
        and state["head"] == POLICY["parent"] == sha(review["champion"])
        and review["accepted"],
        "parent mismatch",
    )
    base0, base1 = original["policy"]["baseline"], review["champion"]
    if verify:
        for file in (
            "owner.lock",
            "constitution.json",
            "report.json",
            "nominees.json",
            "sealed-seeds.json",
            "dev1.json",
            "dev2.json",
            *(f"blind{i}.json" for i in range(4)),
        ):
            require((ROOT / file).is_file(), "missing transfer evidence")
    freeze(ROOT, "constitution.json", manifest)
    approval = original["policy"]["accept"]
    require(
        approval["numerical_atol_bp"] == POLICY["max_error_bp"], "changed tolerance"
    )

    def batch(tag, case, seed, arms, blind):
        mask, days = data(repo, case)
        task, labels = challenge(mask, case, seed, blind)
        oracle_results = answers(task)
        case_meta = dict(
            case=case,
            start=days[0],
            end=days[-1],
            mask_hash=hashlib.sha256(mask.tobytes()).hexdigest(),
            input_digest=sha(task),
            oracle_digest=sha([labels, oracle_results]),
            count=sum(labels),
        )
        freeze(ROOT, tag + ".json", case_meta)
        results = []
        for name, g in arms:
            key = tag + "-" + name
            p = ROOT / "results" / (key + ".json")
            ticket = ROOT / "tickets" / (key + ".json")
            binding = dict(program=g, case=sha(case_meta), protocol=sha(manifest))
            if not p.exists():
                require(
                    not verify
                    and not ticket.exists()
                    and len(list((ROOT / "tickets").glob("*.json")))
                    < POLICY["max_calls"],
                    "incomplete or exhausted budget",
                )
                put(ticket, binding)
                started = time.perf_counter()
                result, cost = invoke(dict(task, genome=g), budget)
                score = oracle.assess(result, (labels, oracle_results), g, approval)
                seconds = time.perf_counter() - started
                score.pop("sample_prompt")
                put(
                    p,
                    dict(
                        **binding,
                        name=name,
                        score=score,
                        cost=cost,
                        seconds=seconds,
                        profile=result["profile"],
                    ),
                )
            r = load(p)
            require(
                load(ticket) == binding and all(r[k] == v for k, v in binding.items()),
                "receipt drift",
            )
            results.append(r)
        return results

    a = batch(
        "dev1",
        POLICY["development"][0],
        3101,
        [(str(i), g) for i, g in enumerate(propose(base1, []))],
        False,
    )
    b = batch(
        "dev2",
        POLICY["development"][1],
        4202,
        [(str(i), g) for i, g in enumerate(propose(base1, a, True))],
        False,
    )
    ok = [x for x in a[1:] + b[1:] if x["score"]["correct"]]
    require(
        ok and a[0]["score"]["correct"] and b[0]["score"]["correct"],
        "no valid development pair",
    )

    def speed(r):
        ref = a[0] if r["case"] == a[0]["case"] else b[0]
        return ref["seconds"] / r["seconds"]

    # The challenger is a nomination. No code is ever deployed from this screen.
    choice = max(ok, key=lambda x: (speed(x), sha(x["program"])))
    nominees = dict(origin=base0, prior=base1, new=choice["program"])
    seal = freeze(
        ROOT,
        "nominees.json",
        dict(nominees=nominees, dev=sha([a, b]), protocol=sha(manifest)),
    )
    seed_path = ROOT / "sealed-seeds.json"
    if not seed_path.exists():
        require(not list((ROOT / "tickets").glob("blind*")), "lost holdout")
        put(
            seed_path,
            dict(seal=sha(seal), seeds=[secrets.randbits(48) for _ in range(4)]),
        )
    secrets_record = load(seed_path)
    require(
        secrets_record["seal"] == sha(seal) and len(set(secrets_record["seeds"])) == 4,
        "changed lock",
    )
    rows = []
    for i, (case, seed) in enumerate(
        zip(POLICY["blind"], secrets_record["seeds"], strict=True)
    ):
        order = [
            ("origin", "prior", "new"),
            ("new", "prior", "origin"),
            ("prior", "origin", "new"),
            ("new", "origin", "prior"),
        ][i]
        group = batch(f"blind{i}", case, seed, [(k, nominees[k]) for k in order], True)
        rows.append({x["name"]: x for x in group})

    def compare(old, new):
        paired = [r[old]["seconds"] / r[new]["seconds"] for r in rows]
        ram = max(r[new]["profile"]["child_rss_kib"] for r in rows) / max(
            r[old]["profile"]["child_rss_kib"] for r in rows
        )
        exact = all(r[k]["score"]["correct"] for k in (old, new) for r in rows)
        return dict(
            pairs=paired,
            median=statistics.median(paired),
            all_correct=exact,
            peak_ratio=ram,
            passed=exact
            and ram <= POLICY["max_rss_ratio"]
            and sum(v > 1 for v in paired) >= 3
            and statistics.median(paired) >= POLICY["min_paired_ratio"],
        )

    report = dict(
        protocol=sha(manifest),
        nominee_lock=sha(seal),
        blind_inputs=sha(secrets_record),
        origin_to_prior=compare("origin", "prior"),
        prior_to_new=compare("prior", "new"),
        origin_to_new=compare("origin", "new"),
        programs=nominees,
        independent_batches=len(rows),
        tasks_per_arm=4 * 768,
        portfolio_statistics_per_arm=4 * 24,
        launches=len(list((ROOT / "tickets").glob("*.json"))),
        financial_promotion=False,
        full_first_run_seconds=time.perf_counter() - start,
        scope="disjoint historical training calendars, post-lock intervention draws. No financial test or LLM.",
    )
    if (ROOT / "report.json").exists():
        prior_report = load(ROOT / "report.json")
        report["full_first_run_seconds"] = prior_report["full_first_run_seconds"]
    freeze(ROOT, "report.json", report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "run", "verify"))
    parser.add_argument("--expected")
    args = parser.parse_args()
    repo = Path.cwd()
    require(
        os.environ.get("CONTAINER_ID") == "64811964"
        and os.environ.get("CUDA_VISIBLE_DEVICES") == "",
        "wrong research host",
    )
    os.umask(0o077)
    here = Path(__file__).resolve()
    extension = here.parent / "paired.py"
    working = repo / POLICY["root"]
    base = Path(sandbox.__file__).parent
    os.chdir(repo / "artifacts/operations/rsi-aqrs-20261221/code")
    manifest = dict(
        policy=POLICY,
        program=digest(here),
        extension=digest(extension),
        parent=engine.pinned(),
    )
    if args.command == "plan":
        print(sha(manifest))
        return
    require(args.expected == sha(manifest), "plan digest")
    verify = args.command == "verify"
    if verify:
        require(
            (working / "report.json").is_file()
            and len(list((working / "results").glob("*.json"))) == 18,
            "missing evidence",
        )
    else:
        working.mkdir(mode=0o700, exist_ok=True, parents=True)
    with (
        (working / "owner.lock").open("rb" if verify else "a+b") as lock,
        tempfile.TemporaryDirectory() as staging,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        invoke = None if verify else install_worker(base, extension, Path(staging))
        print(
            json.dumps(
                run(
                    repo,
                    manifest["parent"]["policy"]["budget"],
                    invoke,
                    manifest,
                    verify=verify,
                )
            )
        )


if __name__ == "__main__":
    main()
