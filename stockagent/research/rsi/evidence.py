"""Owner-only stimuli and replication evidence. Never copied into the candidate capsule."""

from __future__ import annotations

from itertools import product
from pathlib import Path
import numpy as np

from stockagent.research import aqrs_verify
from .engine import file_sha, load, require, sha

AXES = (("cash", "spread"), ("raw", "relative"), ("direction", "magnitude"))
CLOCKS = ("0845", "0900")


def make_batch(family, seed, n, days):
    """One planted persistent contrast or none. Keep all solutions outside the observations."""
    require(
        family in ("development", "dislocation", "fat_tail"), "unknown stress regime"
    )
    rng = np.random.default_rng(seed)
    codes = rng.permutation(np.resize([0, 0, 0, 1, 2, 3, 4, 5, 6], n)).tolist()
    # Values in hundredths of a basis point. Holdout stressors are not used to fit the policy.
    data = np.zeros((n, 8, 2, 2, days), dtype=np.int64)
    for i, code in enumerate(codes):
        if family == "fat_tail":
            errors = np.clip(rng.standard_t(3, size=(8, 2, 2, days)), -10, 10) * 560
        else:
            errors = rng.normal(0, 750, size=(8, 2, 2, days))
        common = rng.normal(0, 3600, size=(1, 2, 2, days))
        data[i] = np.rint(common + errors).astype("i8")
        target = (code - 1) // 2
        effects = np.zeros((3, 2, 2), dtype="i8")
        if code:
            sign = 1 if code % 2 else -1
            effects[target] = sign * rng.integers(250, 1050)
        for k in rng.choice(
            [k for k in range(3) if k != target], size=2, replace=False
        ):
            v = rng.choice([-1, 1]) * rng.integers(450, 2300)
            index = rng.integers(2)
            if family == "dislocation":
                effects[k, index, index] = v
                effects[k, 1 - index, 1 - index] = -int(v * 0.15)
            elif rng.integers(2):
                effects[k, index, :] = v
            else:
                effects[k, :, index] = v
        for strategy in range(8):
            for j, bit in enumerate((4, 2, 1)):
                if strategy & bit:
                    data[i, strategy] += effects[j, :, :, None]
    return data, codes


def paired_sums(x):
    """Independent answer via four explicit matched pairs, without the fast sign matrix."""
    result = []
    for trial in x:
        axes = []
        for bit in (4, 2, 1):
            pairs = [trial[k + bit] - trial[k] for k in range(8) if not k & bit]
            axes.append(sum(p.sum(-1) for p in pairs).reshape(4).tolist())
        result.append(axes)
    return result


def display(sums, days):
    return np.round(np.array(sums, dtype=float) / (4 * days * 100), 1).tolist()


def paths(cfg):
    root = Path(cfg["parent_data"]["directory"])
    return [root / f for f in ("design.json", "journal.json")] + [
        root / "development" / ("trial-" + a + "." + b + ".reverse." + c + ".json")
        for a, b, c in product(*AXES)
    ]


def ledger(cfg):
    """The only historical series admitted are the eight previously executed 2024 account paths."""
    spec = cfg["parent_data"]
    design, journal, *files = paths(cfg)
    require(
        file_sha(design) == spec["design"] and file_sha(journal) == spec["journal"],
        "unverified data owner",
    )
    doc = load(design)
    book = load(journal)
    require(sha(doc) == book["identity"], "foreign study")
    plan = doc["policy"]
    require(
        plan["periods"]["development"] == ["2024-01-02", "2024-12-31", 242]
        and plan["validation_start"] == "2024-04-01"
        and spec["year"] == 2024,
        "calendar drift",
    )
    dates = None
    variants = []
    for p in files:
        key = p.stem.removeprefix("trial-")
        identity = "development/" + key
        require(file_sha(p) == book["receipts"][identity], "changed daily receipt")
        raw = load(p)
        require(
            raw["id"] == identity
            and raw["identity"] == book["identity"]
            and raw["stage"] == "development"
            and raw["key"] == key
            and raw["seal"] is None,
            "wrong study inputs",
        )
        obs = raw["results"]
        aqrs_verify.score(plan, "development", obs)
        for k in CLOCKS:
            if dates is None:
                dates = obs[k]["dates"]
            require(dates == obs[k]["dates"], "clock grid mismatch")
        variants.append([obs[k]["log_returns"] for k in CLOCKS])
    skip = spec["exclude_prefix"]
    require(
        len(dates) == spec["days"]
        and all(t.startswith("2024-") for t in dates)
        and sum(t < "2024-04-01" for t in dates) == skip,
        "wrong calendar ownership",
    )
    return plan, dates[skip:], np.asarray(variants, dtype=np.float64)[:, :, skip:]


def contrast_panel(profits):
    require(profits.shape[:2] == (8, 2), "inconsistent population")
    return np.stack(
        [
            np.mean(
                [profits[k + bit] - profits[k] for k in range(8) if not k & bit], axis=0
            )
            for bit in (4, 2, 1)
        ]
    )


def prefix(cfg):
    _, dates, panel = ledger(cfg)
    cut = cfg["parent_data"]["propose_days"]
    require(cut > 0 and cut % 2 == 0 and cut < len(dates), "invalid split")
    means = contrast_panel(panel[:, :, :cut]).reshape(3, 2, 2, -1).mean(-1) * 1e4
    return dict(
        start=dates[0],
        end=dates[cut - 1],
        days=cut,
        rows=np.round(means.reshape(3, 4), 1).tolist(),
    )


def assess(cfg, nomination):
    plan, dates, panel = ledger(cfg)
    cut = cfg["parent_data"]["propose_days"]
    require(type(nomination) is int and nomination in range(7), "invalid claim")
    record = dict(
        start=dates[cut],
        end=dates[-1],
        days=len(dates) - cut,
        nomination=nomination,
        selection="reused historical diagnostic",
        promotion=False,
    )
    if not nomination:
        return dict(record, conclusion="abstain")
    j = (nomination - 1) // 2
    direction = 1 if nomination % 2 else -1
    delta = direction * contrast_panel(panel[:, :, cut:])[j]
    evidence = {
        clock: aqrs_verify.paired_interval(line, plan)
        for clock, line in zip(CLOCKS, delta, strict=True)
    }
    passed = all(
        r["family_interval"][0] > plan["tolerance_bp"] for r in evidence.values()
    )
    return dict(
        record,
        axis=cfg["questions"][j],
        direction=direction,
        results=evidence,
        conclusion="historical support" if passed else "not established",
    )
