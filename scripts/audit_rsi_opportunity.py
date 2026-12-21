"""Independent admission checks for a single bounded round. No scheduling, trading or tuning here."""

from __future__ import annotations
from pathlib import Path
import bisect
import math
from statistics import median
import numpy as np

from scripts import audit_rsi_inventory as parent
from scripts import audit_rsi_demand as a
from stockagent.research.numeric_policy import NumericPolicy, generation
from stockagent.research.opportunity_policy import payload, NAMES
from stockagent.research.rsi.engine import file_sha

need, sha, read = a.require, a.sha, a.read
BASE = Path("artifacts/operations/rsi-opportunity-20261221")
ROOT = Path("artifacts/markets/tw_rsi_opportunity_20261221_v1")
NIGHT = ROOT / "overnight"
DAY = ROOT / "intraday_v2"
LATER = ROOT / "reservation_v2"
STUDY = "9654547eefbbb7545c932d17663cf6f9ec665a058f34776dacfb05925b3cf746"
CHECKS = {
    "overnight": "78890c450dd37d5590dad93ad77b0b05685e7f05b3ce94fd4e94357854cb2810",
    "day-v2": "5d57cd156e858a2f97130bc36b4a682612da6c4b006fa8281283c2d6c86c32e2",
    "reserve-v2": "6fbc99786cdee8914ec44ed214a6bdddea2070a5c4e146f0c99c2f63aad5c512",
}
EXTRA = {
    "e2e/timing.json": "756bc47a44372d419b7189de64af101a5880d20a186080f924ba54f6b8d6acec",
    "eligibility-scope.json": "beb37d4cf3a68846cbd0b3ef41e504b8e088b1d4d685ef2016d9cf62119e5dc3",
    "day-v2-attribution.json": "fc9b0a0bdde51d032d9fc01d7872357cb96bbd25cd366b3fb9eb2fd48f2101e4",
    "branch-valid/receipt.json": "498ccca342809573c0a35d3ae8a75f93bd1ee125bc788fbf013f70e5bbc08686",
    "branch/receipt.json": "907a444541beee827774a13883ced51e9641d3e92243d51fc3b735646845445d",
    "compare/results.json": "af19b85f04483c97da30fa5c5556c997a5a468bd54e519c96e3209806a33d5b7",
    "branch-valid/validation.json": "d85d8724664858f3061c841748eceb2b6882db93d43fb87531fbc7616a444e3c",
    "design/hypothesis.json": "724a39bba58aa390e25d14375c529ea7d43bcb4cb80c92c4774fd58c411244fd",
}


def sealed(which, development_only=False):
    p = BASE / (which + ".sha256")
    need(file_sha(p) == CHECKS[which], "unbound manifest")
    count = 0
    for line in p.read_text().splitlines():
        h, name = line.split()
        path = Path(name)
        if development_only and (
            set(path.parts) & {"diagnostic", "review", "historical"}
            or path.name
            in {
                "history.npz",
                "history.json",
                "summary.json",
                "historical.json",
                "report.json",
                "progress.json",
            }
        ):
            continue
        need(path.is_relative_to(ROOT) and file_sha(path) == h, name)
        count += 1
    return count


def trajectory(stage, axis, meta, model, condition="none"):
    key = sha(model if condition == "none" else [model, condition])
    doc = read(NIGHT / stage / (key + ".json"))
    p = doc["record"]
    need(
        key == meta["id"]
        and p["policy"] == model == meta["policy"]
        and p["case"] == condition
        and p["study"] == STUDY
        and p["stage"] == stage
        and p["heads"] == axis["model_sha"]
        and sha(p) == doc["sha256"] == meta["receipt"],
        "incorrect trajectory identity",
    )
    days = axis["dates"]
    start = 1972 if stage == "validation" else 0
    boundary = bisect.bisect_left(days, "2015" if stage == "fit" else "2021")
    scored = stage in ("fit", "validation")
    scores = meta["scores" if scored else "measures"]
    checks = []
    blocks = []
    for c in a.CLOCKS:
        r = p["arms"][c]
        a.certify(r, len(days))
        need(r["calendar"] == axis["stats"][c]["calendar"], "misaligned accounting")
        logs = r["log_returns"]
        check = a.curve(logs[start:])
        checks.append(check)
        a.same(
            scores["clocks"][c],
            dict(
                **check,
                **{k: sum(r[k][start:]) for k in ("long", "short", "active", "both")},
            ),
        )
        if scored:
            for j, b in enumerate([logs[start:boundary], logs[boundary:]]):
                z = a.curve(b)
                blocks.append(z["bp"])
                a.same(
                    scores["blocks"][c][j],
                    {k: z[k] for k in ("net", "bp", "mdd", "days")},
                )
        if stage != "fit":
            v = r["inventory"]
            need(
                all(
                    sum(t[:3]) == t[3] and t[3] <= t[4]
                    for t in zip(
                        v["exit_unavailable"],
                        v["retained_with_exit"],
                        v["ambiguous"],
                        v["continuing"],
                        v["held_days"],
                        strict=True,
                    )
                ),
                "inventory partition",
            )
    a.same(
        scores,
        dict(
            worst_mdd=min(z["mdd"] for z in checks),
            worst_bp=min(z["bp"] for z in checks),
        ),
    )
    if scored:
        a.same(
            scores,
            dict(
                minimum=min(blocks), alive=all(z["alive"] for z in p["arms"].values())
            ),
        )
    return p["arms"]


def overnight(development_only=False):
    r = read(NIGHT / "study.json")
    cfg = r["config"]
    design = read(BASE / "design/hypothesis.json")["result"]
    parent_sel = read(parent.ROOT / "selection.json")
    need(
        sha(r) == STUDY
        and cfg["parent"] == parent.STUDY
        and cfg["architecture"]
        == read(BASE / "design/typed.json")
        == {k: design["answer"][k] for k in ("basis", "memory")}
        and design["tool_calls"] == 0,
        "unbound design",
    )
    need(
        all(file_sha(Path(p)) == v for p, v in r["program"].items())
        and file_sha(parent.ROOT / "selection.json") == parent.PINS["selection.json"],
        "changed code/controls",
    )
    heads = read(NIGHT / "heads.json")

    def axis(stage):
        item = read(NIGHT / stage / "axis.json")
        d = item["dates"]
        need(
            [d[0], d[-1], len(d)] == r["engine"]["tape"]["periods"][stage]
            and sorted(set(d)) == d
            and d[-1] < "2026"
            and item["model_sha"] == sha(heads)
            and item["head_sha"] == sha(heads["base"])
            and item["actual_decodes"] == 1
            and len({s["rms"] for s in item["stats"].values()}) == 1,
            "time, model or shared decode",
        )
        return item

    fit, valid = axis("fit"), axis("validation")
    need(
        valid["dates"][:1972] == fit["dates"] and valid["dates"][1972] == "2019-01-02",
        "calendar",
    )
    for clock in fit["wait_labels"].values():
        for s in clock.values():
            need(
                sum(s["distribution"]) == s["voluntary"]
                and s["next_day"] == s["distribution"][0]
                and s["observed"]
                == s["expiry"] + s["voluntary"] + s["censored"]
                == s["entered"] - s["excluded"],
                "lost censoring",
            )
    models = dict(r["controls"])
    need(
        models
        == {
            k: parent_sel["validation"][k]["policy"] for k in ("gate", "joint", "cash")
        },
        "control drift",
    )
    locked = read(NIGHT / "fit-lock.json")
    seen = set()
    for k in NAMES:
        history = []
        parents = []
        for g in range(3):
            allrows = read(NIGHT / f"generation-{g}.json")
            ranked = []
            for j, p in enumerate(generation(a.GATE, 620121, g, parents, 8)):
                v = allrows[f"{k}.{j}"]
                trajectory("fit", fit, v, payload(k, p.parameters))
                seen.add(v["id"])
                if v["scores"]["alive"]:
                    ranked.append(dict(v, family=k))
            parents = [
                NumericPolicy(a.GATE, tuple(v["policy"]["parameters"]))
                for v in sorted(ranked, key=a.rank_key)[:3]
            ]
            history.extend(ranked)
        need(min(history, key=a.rank_key) == locked[k], "fit selector")
        models[k] = locked[k]["policy"]
    need(len(seen) == 72, "candidate count")
    s = read(NIGHT / "selection.json")
    for k, model in models.items():
        need(
            read(NIGHT / "models" / (k + ".json"))
            == dict(policy=model, heads=sha(heads), study=STUDY),
            "checkpoint",
        )
        rows = trajectory("validation", valid, s["validation"][k], model)
        ref = (NIGHT / "fit" if k in NAMES else parent.ROOT / "validation") / (
            sha(model) + ".json"
        )
        before = read(ref)["record"]["arms"]
        for c, item in rows.items():
            if k in NAMES:
                need(
                    all(before[c][z] == val for z, val in item["prefix"].items())
                    and before[c]["log_returns"] == item["log_returns"][:1972],
                    "causality prefix",
                )
            else:
                need(
                    all(
                        before[c][z] == item[z]
                        for z in (
                            "action_sha",
                            "lots_sha",
                            "residual_sha",
                            "turnover",
                            "terminal",
                            "log_returns",
                        )
                    ),
                    "control equivalence",
                )
    need(
        s["study"] == STUDY
        and a.independently_choose(
            [v for key, v in s["validation"].items() if key != "cash"]
        )
        == s["decision"],
        "selection",
    )
    fixed = read(NIGHT / "interventions.json")
    need(set(fixed) == set(cfg["interventions"]), "missing intervention")
    for k, v in fixed.items():
        trajectory("validation", valid, v, models["freedom"], k)
    if not development_only:
        doc = read(NIGHT / "report.json")
        need(
            sha(doc) == read(NIGHT / "progress.json")["report"]
            and doc["selection"] == sha(s)
            and doc["armed"] is False,
            "selection before history",
        )
        for stage in ("diagnostic", "review"):
            ax = axis(stage)
            for k, model in models.items():
                trajectory(stage, ax, doc["history"][stage][k], model)
    return s["decision"]


def verify_account(path, record, start):
    with np.load(path, allow_pickle=False) as f:
        logs, days, turn, w = (f[x] for x in ("ret", "days", "turn", "w"))
        need(
            np.all(np.diff(days.astype("datetime64[D]")).astype(int) > 0)
            and str(days[-1]) < "2026"
            and len(turn) == len(logs) == len(days) == len(w)
            and np.isfinite(turn).all()
            and (np.abs(w).sum(1) <= 0.950000001).all(),
            "day axis or leverage",
        )
        need(
            record["ledger"]["survived"]
            and not record["ledger"]["residual_days"]
            and math.isclose(
                math.exp(math.fsum(logs)), record["ledger"]["last"], rel_tol=8e-6
            ),
            "day terminal NAV or residual",
        )
        curve = a.curve(logs[start:])
        vals = np.expm1(logs[start:])
        downside = np.sqrt((np.minimum(vals, 0) ** 2).mean())
        a.same(
            record["stats"],
            dict(
                net=curve["net"],
                mdd=-curve["mdd"],
                days=len(vals),
                traded=int(sum(turn[start:] > 0)),
                bp=curve["bp"],
                sharpe=vals.mean() * np.sqrt(252) / vals.std() if vals.std() else None,
                sortino=vals.mean() * np.sqrt(252) / downside if downside else None,
            ),
        )
        if start == 64:
            split = 64 + (len(vals) + 1) // 2
        else:
            split = 701 if start else 242
        need(
            (start, len(days), str(days[start])[:4], str(days[-1])[:4])
            in (
                (64, 455, "2020", "2021"),
                (455, 940, "2022", "2023"),
                (0, 485, "2024", "2025"),
            ),
            "unexpected period",
        )
        bp = min(a.curve(x)["bp"] for x in (logs[start:split], logs[split:]))
        if "score" in record:
            a.same(record, dict(score=bp, ok=True))
        if "worst_bp" in record:
            a.same(record, dict(worst_bp=bp))
        return [f[k].copy() for k in ("w", "ret", "turn", "days")]


def intraday(kind, development_only=False):
    root = DAY / kind
    cfg = read(DAY / "study.json")
    need(
        cfg["code"] == file_sha(Path("scripts/run_rsi_intraday.py"))
        and cfg["sealed"] == 2026
        and len(cfg["terms"]) == 6,
        "intraday pin",
    )
    rows = read(root / "fit.json")
    need(len(rows) == len({v["key"] for v in rows}) == 18, "day trial count")
    fit = {
        v["key"]: verify_account(root / "fit" / (v["key"] + ".npz"), v, 64)
        for v in rows
    }
    winners = [
        max(
            (v for v in rows if v["key"].startswith(k + "-") and v["ok"]),
            key=lambda v: v["score"],
        )["key"]
        for k in cfg["architectures"]
    ]
    valid = read(root / "valid.json")
    need(
        winners == read(root / "lock.json") == [v["key"] for v in valid],
        "intraday fit selector",
    )
    for v in valid:
        full = verify_account(root / "valid" / (v["key"] + ".npz"), v, 455)
        need(
            all(
                np.array_equal(x, y[:455])
                for x, y in zip(fit[v["key"]], full, strict=True)
            ),
            "prefix mismatch",
        )
    good = sorted(
        (v for v in valid if v["ok"] and v["score"] > 1 and v["stats"]["mdd"] <= 0.15),
        key=lambda v: (-v["score"], v["key"]),
    )
    chosen = good[0]["key"] if good else "cash"
    need(read(root / "selection.json")["selected"] == chosen, "day validation gate")
    aug = read(LATER / "program.json")
    need(
        not aug["armed"]
        and aug["method"] == file_sha(Path("scripts/fit_rsi_reservation.py"))
        and all(file_sha(Path(p)) == h for p, h in aug["registry"].items()),
        "meta training bound",
    )
    verify_account(
        LATER / kind / "dev.npz", read(LATER / "development.json")[kind], 455
    )
    if not development_only:
        h = read(root / "historical.json")
        need([v["key"] for v in h] == winners, "post-selection switch")
        for v in h:
            verify_account(root / "historical" / (v["key"] + ".npz"), v, 0)
        verify_account(
            LATER / kind / "history.npz", read(LATER / "history.json")[kind], 0
        )
    return chosen


def branches(development_only):
    raw = read(BASE / "branch-valid/validation.json")
    receipt = read(BASE / "branch-valid/receipt.json")
    need(
        len(raw) == 1916
        and all(
            "2019" <= v["date"] < "2024"
            and v["one"]
            and v["still_alive"]
            and len(v["returns"]) >= 11
            for v in raw
        ),
        "incorrect one-lot population",
    )
    for c in a.CLOCKS:
        part = [v for v in raw if v["clock"] == c]
        need(len(set(x["date"] for x in part)) == len(part), "duplicate branch")
        for name, sign in (("long", 1), ("short", -1), ("all", 0)):
            group = [v["d10"] for v in part if not sign or v["sign"] == sign]
            a.same(
                receipt["summary"][c][name],
                dict(n=len(group), mean10=np.mean(group), median10=median(group)),
            )
    if development_only:
        return {}
    records = read(BASE / "branch/receipt.json")
    b = [read(BASE / "branch" / f"{i}.json") for i in range(4)]
    need(b[0] == b[3] and b[1] == b[2] and len(b[0]) == 366, "inconsistent ABBA")
    error = 0
    for x, y in zip(b[0], b[1], strict=True):
        need(
            all(
                x[k] == y[k]
                for k in (
                    "clock",
                    "date",
                    "slot",
                    "trace",
                    "orders",
                    "sign",
                    "one",
                    "still_alive",
                )
            )
            and x["one"],
            "one-lot path",
        )
        error = max(error, abs(x["d10"] - y["d10"]))
    need(error < 0.05 and error == records["max_log_bp_error"], "branch error")

    def speed(key):
        values = records["timings"]
        return median(v[key] for v in values if not v["shortcut"]) / median(
            v[key] for v in values if v["shortcut"]
        )

    bench = read(BASE / "compare/results.json")
    need(
        bench["benchmark"] == STUDY
        and bench["program"] == file_sha(Path("scripts/benchmark_rsi_opportunity.py"))
        and len(bench["rows"]) == 6
        and len({r["digest"] for r in bench["rows"]}) == 1,
        "timing mismatch",
    )
    cold = read(BASE / "e2e/timing.json")
    samples = cold["samples"]
    need(
        [z["mode"] for z in samples] == ["full", "branch", "branch", "full"],
        "cold order",
    )
    for idx, row in enumerate(samples):
        i = (1, 0, 3, 2)[idx]
        need(row["sha"] == file_sha(BASE / "branch" / f"{i}.json"), "full replay drift")
    timings = {
        k: median(z["wall"] for z in samples if z["mode"] == k)
        for k in ("branch", "full")
    }
    need(timings == cold["median"], "invalid process timings")
    return dict(
        branch_speedup=speed("elapsed"),
        shared_process_speedup=speed("end_to_end"),
        cold_process_s=timings,
        cold_speedup=timings["full"] / timings["branch"],
        max_error_bp=error,
        last_fold_s=bench["median_s"],
    )


def audit(development_only=False):
    counts = {k: sealed(k, development_only) for k in CHECKS}
    for name, pin in EXTRA.items():
        if development_only and name in (
            "branch/receipt.json",
            "compare/results.json",
            "e2e/timing.json",
        ):
            continue
        need(file_sha(BASE / name) == pin, "changed " + name)
    facts = read(BASE / "eligibility-scope.json")
    for c, q in facts["clocks"].items():
        w = q["waterfall"]
        need(
            sum(w.values()) == q["candidates"] == 634324
            and w["one_side"] + w["both_sides"] == q["positive_capacity"]
            and q["holiday_scope"]["matched_blocked"] == w["rule_blocked"]
            and not q["holiday_scope"]["permitted_but_denied"],
            "waterfall",
        )
        need(
            sum(
                x["len"]
                for x in q["unavailable"]
                if x["official_reason"] == "unreported_volume"
            )
            == w["other_daily_ineligible"],
            "incorrect missing classification",
        )
    return dict(
        study=STUDY,
        candidates=dict(overnight=72, tx=18, cash=18, exploratory=2),
        files=counts,
        overnight=overnight(development_only),
        intraday={k: intraday(k, development_only) for k in ("tx", "cash")},
        performance=branches(development_only),
        test_used=False,
        armed=False,
    )
