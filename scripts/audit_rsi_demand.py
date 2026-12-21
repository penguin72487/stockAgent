"""Independent numerical checks and descriptive attribution. Never trains or promotes."""

from __future__ import annotations
from pathlib import Path
import bisect
import csv
import math
import statistics

from scripts.check_rsi_trading import read, require, sha
from stockagent.research.rsi.engine import file_sha
from stockagent.research.numeric_policy import generation, NumericPolicy
from stockagent.research.demand_policy import make_layouts, Policy, GATE

IDENTITY = "9ce5c6955ae21822522f3b8d5fcf1364fc167a13a12d9f88bba93908edaf1805"
ROOT = Path("artifacts/markets/tw_rsi_demand_20261221_v1")
DESIGN = Path("artifacts/operations/rsi-demand-20261221/design")
TX = Path(
    "artifacts/markets/tw_futures_continuous_tx_baseline_20261124_v1/0845/through-fold-13/stitched_daily.csv"
)
TX_SHA = "471fad485e6677b641ba66c20336bf39465c345ef2c712d9069f8b4e39521f7e"
CONFIG = Path("configs/research/rsi_demand.json")
BASE = Path(
    "artifacts/operations/rsi-policy-20261221/verified/artifacts/operations/rsi-policy-20261221/source-v2"
)
CLOCKS = ("0845", "0900")


def curve(logs):
    require(len(logs) and all(math.isfinite(x) for x in logs), "invalid return")
    nav = peak = 1.0
    dd = 0.0
    for x in logs:
        nav *= math.exp(x)
        peak = max(peak, nav)
        dd = min(dd, nav / peak - 1)
    scale = math.sqrt(252)
    mu = statistics.fmean(logs)
    std = statistics.pstdev(logs)
    below = math.sqrt(statistics.fmean(min(0.0, x) ** 2 for x in logs))
    return dict(
        net=nav - 1,
        mdd=dd,
        bp=mu * 10000,
        days=len(logs),
        sharpe=mu * scale / std if std else None,
        sortino=mu * scale / below if below else None,
    )


def same(measures, want):
    for k, v in want.items():
        z = measures[k]
        require(
            z is None
            if v is None
            else z is not None and math.isclose(z, v, abs_tol=1.0e-9, rel_tol=1e-9),
            "incorrect " + k,
        )


def benchmark():
    require(file_sha(TX) == TX_SHA, "different benchmark")
    by_date = {}
    with TX.open() as f:
        for row in csv.DictReader(f):
            # Classify by signed one-contract trading P&L. Deposits never enter.
            pnl = float(row["gross_pnl_twd"]) - float(
                row["transaction_and_settlement_cost_twd"]
            )
            if row["market_session_mask"] == "False":
                require(pnl == 0, "unattributed TX event")
                continue
            date = row["dates"]
            require(
                row["market_session_mask"] == "True"
                and date not in by_date
                and math.isfinite(pnl),
                "TX evidence",
            )
            by_date[date] = pnl
    return by_date


def exposure(arm, dates, offset, tx):
    series = arm["log_returns"][offset:]
    gross = math.fsum(arm["group_gross"][offset:])
    ratios = math.fsum(arm["no_position"][offset:]) / gross if gross else None

    def side(xs):
        return dict(n=len(xs), bp=statistics.fmean(xs) * 1e4 if xs else None)

    regimes = {
        name: side(
            [
                r
                for day, r in zip(dates[offset:], series)
                if (tx[day] > 0) - (tx[day] < 0) == sign
            ]
        )
        for name, sign in (("up", 1), ("down", -1), ("zero", 0))
    }
    return dict(
        **curve(series),
        regimes=regimes,
        negative_request=sum(v < 0 for v in arm["net_target"][offset:]),
        negative_margin=sum(v < 0 for v in arm["net_held_twd"][offset:]),
        empty_group_share=ratios,
        both=sum(arm["both"][offset:]),
        active=sum(arm["active"][offset:]),
    )


def certify(arm, n):
    keys = ("long", "short", "active", "both", "log_returns")
    require(all(len(arm[k]) == n for k in keys), "not all dates")
    require(
        all(
            isinstance(a, bool)
            and isinstance(b, bool)
            and (a and b) == c
            and (a or b) == d
            for a, b, c, d in zip(arm["long"], arm["short"], arm["both"], arm["active"])
        ),
        "position bits",
    )
    require(
        math.isclose(
            math.exp(math.fsum(arm["log_returns"])),
            arm["terminal"],
            rel_tol=4e-5,
            abs_tol=4e-5,
        ),
        "account reconciliation",
    )
    require(
        arm["account_days"] >= n
        and all(len(arm[k]) == 64 for k in ("action_sha", "lots_sha")),
        "bad account receipts",
    )


def verify_row(root, stage, dates, row, expected, offset, boundary):
    h = sha(expected)
    doc = read(root / stage / (h + ".json"))
    raw = doc["record"]
    require(
        doc["sha256"] == row["receipt"] == sha(raw)
        and row["id"] == h
        and row["policy"] == raw["policy"] == expected
        and raw["stage"] == stage
        and raw["study"] == IDENTITY,
        "changed candidate",
    )
    arms = raw["arms"]
    require(
        set(arms) == set(CLOCKS) and len({a["action_sha"] for a in arms.values()}) == 1,
        "different clock inputs",
    )
    scored = boundary is not None
    score = row["scores" if scored else "measures"]
    bp = []
    dd = []
    segments = []
    for c, a in arms.items():
        certify(a, len(dates))
        logs = a["log_returns"]
        counts = {k: sum(a[k][offset:]) for k in ("active", "long", "short", "both")}
        m = curve(logs[offset:])
        bp.append(m["bp"])
        dd.append(m["mdd"])
        same(score["clocks"][c], {**m, **counts})
        if scored:
            for j, values in enumerate((logs[offset:boundary], logs[boundary:])):
                s = curve(values)
                same(
                    score["blocks"][c][j],
                    {k: s[k] for k in ("bp", "days", "net", "mdd")},
                )
                segments.append(s["bp"])
        if stage == "validation" and (root / "fit" / (h + ".json")).exists():
            earlier = read(root / "fit" / (h + ".json"))["record"]["arms"][c]
            require(
                all(
                    a["prefix"][k] == earlier[k]
                    for k in ("action_sha", "lots_sha", "account_days")
                )
                and logs[:offset] == earlier["log_returns"],
                "prefix changed",
            )
    if scored:
        same(
            score,
            dict(minimum=min(segments), alive=all(x["alive"] for x in arms.values())),
        )
    same(score, dict(worst_bp=min(bp), worst_mdd=min(dd)))
    return arms


def rank_key(v):
    return (-v["scores"]["minimum"], -v["scores"]["worst_bp"], v["id"])


def independently_choose(rows):
    valid = sorted((v for v in rows if v["scores"]["alive"]), key=rank_key)
    keep = [
        v["family"]
        for v in valid
        if v["scores"]["minimum"] > 1.0 and v["scores"]["worst_mdd"] >= -0.15
    ]
    return dict(
        ordered=[v["family"] for v in valid],
        survivors=keep,
        choice=next(iter(keep), "cash"),
        armed=False,
    )


def audit(root=ROOT):
    reg = read(root / "study.json")
    cfg = read(CONFIG)
    require(
        sha(reg) == IDENTITY
        and reg["spec"] == cfg
        and sha(reg["base"]) == cfg["release"],
        "wrong receipt",
    )
    require(
        all(file_sha(Path(k)) == v for k, v in reg["new"].items())
        and all(file_sha(BASE / k) == v for k, v in reg["base"]["code"].items()),
        "different build",
    )
    require(
        read(DESIGN / "structures.json") == cfg["encoders"], "different architecture"
    )
    for key, name in (("first", "encoder0"), ("second", "encoder1")):
        spec = read(DESIGN / (name + ".json"))
        chosen = cfg["encoders"][key]
        require(
            spec["result"]["tool_calls"] == 0
            and chosen == {k: spec["result"]["answer"][k] for k in chosen},
            "design handoff",
        )
    layouts = make_layouts(cfg["encoders"])
    require(reg["layouts"] == layouts, "bad layout")
    all_dates = {}
    for k in ("fit", "validation", "diagnostic", "review"):
        dates = read(root / k / "dates.json")
        require(
            [dates[0], dates[-1], len(dates)] == cfg["periods"][k]
            and dates == sorted(set(dates))
            and dates[-1] < "2026",
            "calendar",
        )
        all_dates[k] = dates
    train = all_dates["fit"]
    valid = all_dates["validation"]
    require(
        valid[: len(train)] == train and valid[len(train)] == "2019-01-02",
        "invalid split",
    )
    locked = read(root / "fit-lock.json")
    rounds = [read(root / f"generation-{i}.json") for i in range(3)]
    require(
        all(len(g) == 48 for g in rounds) and set(locked) == set(layouts),
        "population mismatch",
    )
    models = {}
    fit_receipts = set()
    for k, layout in layouts.items():
        parents = []
        history = []
        for i, g in enumerate(rounds):
            offsets = []
            for j, v in enumerate(generation(GATE, 620121, i, parents, 8)):
                row = g[f"{k}.{j}"]
                payload = Policy(layout, v.parameters).encode()
                verify_row(
                    root,
                    "fit",
                    train,
                    row,
                    payload,
                    0,
                    bisect.bisect_left(train, "2015"),
                )
                fit_receipts.add(row["id"])
                if row["scores"]["alive"]:
                    offsets.append(dict(row, family=k))
            history.extend(offsets)
            parents = [
                NumericPolicy(GATE, tuple(v["policy"]["parameters"]))
                for v in sorted(offsets, key=rank_key)[:3]
            ]
        require(min(history, key=rank_key) == locked[k], "training selection")
        models[k] = read(root / "models" / (k + ".json"))
        require(
            locked[k]["policy"] == models[k]
            and Policy.decode(models[k]).encode() == models[k],
            "model drift",
        )
    require(
        len(fit_receipts) == 144
        and fit_receipts
        == {x.stem for x in (root / "fit").glob("*.json") if x.stem != "dates"},
        "candidate inventory",
    )
    selection = read(root / "selection.json")
    require(
        selection["study"] == IDENTITY and set(selection["validation"]) == set(layouts),
        "selection manifest",
    )
    evaluation = {}
    tx = benchmark()
    for k, v in selection["validation"].items():
        require(v["family"] == k, "changed family")
        a = verify_row(
            root,
            "validation",
            valid,
            v,
            models[k],
            len(train),
            bisect.bisect_left(valid, "2021"),
        )
        evaluation[k] = {c: exposure(a[c], valid, len(train), tx) for c in CLOCKS}
    require(
        independently_choose(selection["validation"].values()) == selection["decision"],
        "wrong survivor",
    )
    fixed = read(root / "fixed-pairs.json")
    require(
        set(fixed) == {"gate_toggle", "split_toggle", "split_lots_toggle"},
        "missing controls",
    )
    for label, v in fixed.items():
        q = models[label.removesuffix("_toggle")]
        alt = dict(q, layout=dict(q["layout"], lot_aware=not q["layout"]["lot_aware"]))
        a = verify_row(
            root,
            "validation",
            valid,
            v,
            alt,
            len(train),
            bisect.bisect_left(valid, "2021"),
        )
        evaluation[label] = {c: exposure(a[c], valid, len(train), tx) for c in CLOCKS}
    doc = read(root / "report.json")
    done = read(root / "progress.json")
    require(
        done["stage"] == "complete"
        and done["report"] == sha(doc)
        and done["selection"] == selection["decision"]
        and doc["selection"] == sha(selection),
        "unsealed report",
    )
    result = {}
    for stage in ("diagnostic", "review"):
        dates = all_dates[stage]
        result[stage] = {}
        for k, q in models.items():
            v = doc["retrospective"][stage][k]
            a = verify_row(root, stage, dates, v, q, 0, None)
            result[stage][k] = {c: exposure(a[c], dates, 0, tx) for c in CLOCKS}
    return dict(
        study=IDENTITY,
        report=sha(doc),
        fit=len(fit_receipts),
        selection=selection["decision"],
        benchmark_sign=TX_SHA,
        validation=evaluation,
        retrospective=result,
        final_test_scored=False,
        permission="research_only",
    )
