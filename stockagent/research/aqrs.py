"""A finite, deterministic research policy. No file, account, clock or label access."""
from __future__ import annotations

from itertools import product
import random

SOURCES = ("cash", "futures", "spread")
CENTERS = ("raw", "relative")
SIDES = ("trend", "reverse")
FAMILIES = tuple(".".join(x) for x in product(SOURCES, CENTERS, SIDES))
ENCODINGS = ("direction", "magnitude")
ANCHORS = FAMILIES[:2]


def hypothesis(name):
    source, transform, side = name.split(".")
    return dict(
        signal={"cash": "prior spot move transfers to the contract",
                "futures": "prior futures settlement move carries information",
                "spread": "spot minus futures move contains relative information"}[source],
        intervention={"raw": "retain common direction",
                      "relative": "remove observable contract mean"}[transform],
        sign={"trend": "follow", "reverse": "fade"}[side],
        falsification="worst-clock held-validation utility <= threshold, or either drawdown breaches limit",
    )


def propose(method, history, seed):
    """One edit to a previously tested mechanism, plus coverage of under-tested axes.

    History contains only this method's pilot statistics. Selection is ordinal:
    try edits from stronger parents first, then less explored values. This is a
    heuristic for discrimination, not an estimate of Shannon information.
    """
    left = [k for k in FAMILIES if k not in history]
    if not left:
        raise ValueError("finite search exhausted")
    if len(history) < len(ANCHORS):
        return ANCHORS[len(history)], None, "matched polarity control"
    if method == "fixed":
        return left[0], None, "precommitted lexicographic order"
    if method == "random":
        return random.Random(seed + len(history)).choice(left), None, "uniform without replacement"
    if method != "adaptive":
        raise ValueError(method)
    ranked = sorted(history, key=lambda k: (-history[k]["worst_bp"], k))
    for parent in ranked:
        a = parent.split(".")
        edits = []
        for k in left:
            b = k.split(".")
            changed = [i for i in range(3) if a[i] != b[i]]
            if len(changed) == 1:
                i = changed[0]
                frequency = sum(s.split(".")[i] == b[i] for s in history)
                # For a losing direction, try removing common exposure before
                # changing signal source if both changes are equally novel.
                prefer = 1 if history[parent]["worst_bp"] <= 0 else 0
                edits.append((frequency, i != prefer, k, i))
        if edits:
            _, _, key, i = min(edits)
            return key, parent, "change " + ("source", "centering", "polarity")[i]
    raise ValueError("disconnected hypothesis graph")


def promote(history, count):
    return sorted(history, key=lambda k: (-history[k]["worst_bp"], k))[:count]


def nominate(scores, plan):
    """Return the policy and the predeclared paired diagnostic even for a null choice."""
    feasible = {k:r for k,r in scores.items() if r["worst_mdd"] >= -plan["max_drawdown"]
                and r["min_held"] > 0}
    pool = feasible or scores
    best = max(r["worst_bp"] for r in pool.values())
    tolerated = plan["tolerance_bp"]
    near = [k for k,r in pool.items() if r["worst_bp"] >= best-tolerated]
    choice = min(near, key=lambda k: (not k.endswith(".direction"), -pool[k]["worst_bp"], k))
    accepted = bool(feasible) and pool[choice]["worst_bp"] > tolerated
    return dict(selected=choice if accepted else "flat", diagnostic=choice,
                paired=partner(choice), feasible=sorted(feasible),
                reason="cleared" if accepted else ("risk_or_inactivity" if not feasible else "no_margin_over_flat"))


def partner(key):
    family, code = key.rsplit(".", 1)
    return family + "." + {"direction":"magnitude", "magnitude":"direction"}[code]


def search(plan, evaluate):
    """No review data or cross-controller history is in this function's interface."""
    decisions = {}
    for method in plan["actors"]:
        history, lineage = {}, []
        for _ in range(plan["pilot"]):
            name, parent, why = propose(method, history, plan["seed"])
            if name in history:
                raise ValueError("duplicate hypothesis")
            result = evaluate(method, "pilot", name+".direction")
            history[name] = result
            lineage.append(dict(name=name, parent=parent, reason=why, theory=hypothesis(name),
                                worst_bp=result["worst_bp"]))
        promoted = promote(history, plan["promote_families"])
        val = {}
        for family, coding in product(promoted, ENCODINGS):
            key = family+"."+coding
            val[key] = evaluate(method, "development", key)
        decisions[method] = dict(pilot=lineage, promoted=promoted, validation=val, **nominate(val, plan))
    return decisions
