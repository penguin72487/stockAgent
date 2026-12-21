"""Independent accounting and experiment selector readback. No launch or trading rights."""

from __future__ import annotations
from pathlib import Path
import bisect
import math
import statistics
from scripts import audit_rsi_demand as a
from stockagent.research.numeric_policy import NumericPolicy, generation
from stockagent.research import inventory_policy as ip

read, sha, need = a.read, a.sha, a.require
BASE = Path("artifacts/operations/rsi-inventory-20261221")
ROOT = Path("artifacts/markets/tw_rsi_inventory_20261221_v1")
STUDY = "2442b710b514c3d8aeb6a9f1f2198c44b2244124e13f856ed73b28b12a0f1e7e"
TRIALS = "c546c23353638f8dad0926b277f43679a25801e54cfb52157f6455a385ef6178"
PINS = {
    "selection.json": "64c4700b22abf51a7b27e59ec5c564701ac40fbc434dba818dc449766159f0e9",
    "interventions.json": "d8bb29bdc55a8fab57ac94ae8b8d1ad7e8983119fb1c49a8764f3d8af848687c",
}
FAMILIES = ("joint", "dual", "regime")
NAMES = ("gate", "cash", *FAMILIES)


def development(root=ROOT):
    for k, pin in PINS.items():
        need(a.file_sha(root / k) == pin, "development pin changed")
    rows = read(root / "selection.json")
    fixed = read(root / "interventions.json")
    need(rows["study"] == STUDY, "wrong parent")
    return rows, fixed


def proposal(root=ROOT):
    sel, fixed = development(root)
    cfg = sel["validation"]

    def differences(k, arm):
        return {
            c: {
                m: cfg[k]["scores"]["clocks"][c][m] - arm["scores"]["clocks"][c][m]
                for m in ("net", "mdd", "active")
            }
            for c in a.CLOCKS
        }

    comparisons = {label: differences("regime", v) for label, v in fixed.items()}
    request = []
    if min(v["net"] for v in comparisons["no_inventory"].values()) > 0:
        request.append(
            "Challenge a state-dependent waiting region against a fixed region. Keep independent cost attribution."
        )
    if max(v["net"] for v in comparisons["tied"].values()) < 0:
        request.append(
            "Use a shared estimate as control. Require separate time components to improve both accounting domains before adding complexity."
        )
    if not sel["decision"]["survivors"]:
        request.append(
            "Estimate duration and uncertainty of the next feasible adjustment. Cross-fit the opportunity model and test against holding and abstention."
        )
    return dict(
        study=STUDY,
        parent_receipts=PINS,
        through="2023-12-29",
        contrasts=comparisons,
        architecture_only=dict(guidance=request, digest=sha(request)),
        launch=False,
        armed=False,
    )


def load_stage(stage):
    axis = read(ROOT / stage / "axis.json")
    days = axis["dates"]
    spec = read(ROOT / "study.json")["tape"]["periods"][stage]
    need(
        [days[0], days[-1], len(days)] == spec
        and sorted(set(days)) == days
        and days[-1] < "2026"
        and axis["actual_decodes"] == 1,
        "wrong horizon",
    )
    need(
        axis["head_sha"] == sha(read(ROOT / "heads.json"))
        and len({v["rms"] for v in axis["stats"].values()}) == 1,
        "feature identity",
    )
    return axis


def record(stage, axis, v, policy, condition="none"):
    h = sha(policy) if condition == "none" else sha([policy, condition])
    need(h == v["id"] and policy == v["policy"], "wrong parameter record")
    doc = read(ROOT / stage / (h + ".json"))
    row = doc["record"]
    need(
        sha(row) == doc["sha256"] == v["receipt"]
        and row["study"] == STUDY
        and row["stage"] == stage
        and row["intervention"] == condition
        and row["heads"] == axis["head_sha"]
        and row["policy"] == policy,
        "incorrect result identity",
    )
    dates = axis["dates"]
    start = 1972 if stage == "validation" else 0
    scored = stage in ("fit", "validation")
    boundary = bisect.bisect_left(dates, "2015" if stage == "fit" else "2021")
    scores = v["scores" if scored else "measures"]
    all_values = []
    segment = []
    for c, x in row["arms"].items():
        a.certify(x, len(dates))
        need(
            x["calendar"] == axis["stats"][c]["calendar"]
            and all(len(x[k]) == 64 for k in ("residual_sha", "packet_sha")),
            "calendar or packet",
        )
        logs = x["log_returns"]
        m = a.curve(logs[start:])
        all_values.append(m)
        a.same(
            scores["clocks"][c],
            dict(
                **m,
                **{
                    key: sum(x[key][start:])
                    for key in ("short", "long", "active", "both")
                },
            ),
        )
        if scored:
            for j, vals in enumerate([logs[start:boundary], logs[boundary:]]):
                z = a.curve(vals)
                a.same(
                    scores["blocks"][c][j],
                    {key: z[key] for key in ("net", "mdd", "bp", "days")},
                )
                segment.append(z["bp"])
    need(set(row["arms"]) == set(a.CLOCKS), "missing arm")
    a.same(
        scores,
        dict(
            worst_mdd=min(i["mdd"] for i in all_values),
            worst_bp=min(i["bp"] for i in all_values),
        ),
    )
    if scored:
        a.same(
            scores,
            dict(
                minimum=min(segment),
                alive=all(v["alive"] for v in row["arms"].values()),
            ),
        )
    return row["arms"]


def audit():
    manifest = BASE / "results.sha256"
    need(
        a.file_sha(manifest)
        == "85f8208b4da3d4c990476404132580d55a41c3765ec019b167bf32b39c17cc87",
        "different results",
    )
    receipts = manifest.read_text().splitlines()
    for line in receipts:
        hash_value, key = line.split(maxsplit=1)
        need(a.file_sha(Path(key)) == hash_value, "changed result " + key)
    reg = read(ROOT / "study.json")
    need(
        sha(reg) == STUDY
        and reg["cfg"]["parent"] == a.IDENTITY
        and all(
            a.file_sha(BASE / "tools-v2" / k) == v for k, v in reg["program"].items()
        ),
        "changed registry",
    )
    proposal = read(BASE / "design" / "structure.json")
    chosen = reg["cfg"]["challenge"]
    need(
        chosen
        == read(BASE / "design/typed.json")
        == {k: proposal["result"]["answer"][k] for k in chosen}
        and proposal["result"]["tool_calls"] == 0,
        "design scope",
    )
    sel, fixed = development()
    train = load_stage("fit")
    valid = load_stage("validation")
    need(
        valid["dates"][:1972] == train["dates"]
        and valid["dates"][1972] == "2019-01-02",
        "unverified prefix",
    )
    initial = read(ROOT / "fit-lock.json")
    models = dict(gate=read(a.ROOT / "models/gate.json"), cash={"abi": "zero_budget"})
    ids = set()
    for k in FAMILIES:
        parents = []
        history = []
        for g in range(3):
            allrows = read(ROOT / f"generation-{g}.json")
            pop = generation(a.GATE, 620121, g, parents, 8)
            ranked = []
            for j, p in enumerate(pop):
                picked = allrows[f"{k}.{j}"]
                model = ip.Policy(k, p.parameters).encode()
                record("fit", train, picked, model)
                ids.add(picked["id"])
                if picked["scores"]["alive"]:
                    ranked.append(dict(picked, family=k))
            history.extend(ranked)
            parents = [
                NumericPolicy(a.GATE, tuple(x["policy"]["parameters"]))
                for x in sorted(ranked, key=a.rank_key)[:3]
            ]
        need(min(history, key=a.rank_key) == initial[k], "incorrect elite")
        models[k] = initial[k]["policy"]
    need(len(ids) == 72, "population mismatch")
    for k, model in models.items():
        need(
            read(ROOT / "models" / (k + ".json"))
            == dict(study=STUDY, heads=train["head_sha"], policy=model),
            "incorrect checkpoint",
        )
        arms = record("validation", valid, sel["validation"][k], model)
        for c, v in arms.items():
            if k in FAMILIES:
                before = read(ROOT / "fit" / (sha(model) + ".json"))["record"]["arms"][
                    c
                ]
                need(
                    all(before[h] == val for h, val in v["prefix"].items())
                    and v["log_returns"][:1972] == before["log_returns"],
                    "lookahead or changed lots",
                )
            if k == "cash":
                need(
                    all(r == 0 for r in v["log_returns"]) and not any(v["active"]),
                    "cash drift",
                )
            if k == "gate":
                old = read(a.ROOT / "validation" / (sha(model) + ".json"))["record"][
                    "arms"
                ][c]
                need(
                    all(v[h] == val for h, val in old.items() if h != "prefix"),
                    "original gate drift",
                )
    need(
        a.independently_choose([v for k, v in sel["validation"].items() if k != "cash"])
        == sel["decision"],
        "admission drift",
    )
    need(set(fixed) == {"tied", "myopic", "no_inventory"}, "incomplete ablations")
    for k, v in fixed.items():
        record("validation", valid, v, models["regime"], k)
    report = read(ROOT / "report.json")
    need(
        sha(sel) == report["selection"]
        and report["armed"] is False
        and sha(report) == read(ROOT / "progress.json")["report"],
        "unsealed result",
    )
    for stage in ("diagnostic", "review"):
        axis = load_stage(stage)
        for k, v in models.items():
            record(stage, axis, report["retrospective"][stage][k], v)
    return dict(
        study=STUDY,
        candidates=len(ids),
        receipts=len(receipts),
        selection=sel["decision"],
        fit=train["stats"],
        final_test=False,
        armed=False,
    )
