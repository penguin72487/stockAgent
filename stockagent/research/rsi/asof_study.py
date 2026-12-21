"""Data-only controller over exact as-of plans. No production mutation or model API."""

from __future__ import annotations

import importlib.util
import itertools
import shutil
import statistics
from pathlib import Path

from .engine import require, sha

METHODS = ("scan", "events", "boundaries", "sweep", "unique")
PROMPTS = ("verbose", "compact", "drop", "prior", "catalog")
CONTROL = dict(method="scan", prompt="prior", workflow="post")
STAGES = ("control", "fixed", "adaptive")


def chamber(path: Path):
    """Use the original reviewed confinement and add only the bounded operator."""
    base = Path(__file__).parent
    for name in ("sandbox.py", "capsule.py"):
        shutil.copyfile(base / name, path / name)
    marker = 'if __name__ == "__main__":'
    head, tail = (base / "worker.py").read_text().split(marker)
    require(tail.count("response = execute(req)") == 1, "worker protocol changed")
    (path / "worker.py").write_text(
        head
        + (base / "asof_program.py").read_text()
        + "\n"
        + marker
        + tail.replace(
            "response = execute(req)", "response = execute_range(req, execute)"
        )
    )
    spec = importlib.util.spec_from_file_location("asof_chamber", path / "sandbox.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.invoke


def describe(task):
    """Controller sees size metadata only. Crosses neither labels nor financial outcomes."""
    events, queries = task["events"], task["tasks"]
    event_cells = (len({r[0] for r in events}) + 2) * (len({r[1] for r in events}) + 2)
    query_cells = (len({x for r in queries for x in r[:2]}) + 2) * (
        len({r[2] for r in queries}) + 2
    )
    distinct = len({tuple(q[:3]) for q in queries})
    return dict(
        rows=len(events),
        count=len(queries),
        event_cells=event_cells,
        query_cells=query_cells,
        scans=len(events) * distinct,
        repeat_ratio=len(queries) / max(1, distinct),
        cell_ratio=event_cells / max(1, query_cells),
    )


def prompt_choice(reports):
    """A shorter serialization is eligible only after exact numerical and refusal tests."""
    eligible = [r for r in reports if r["correct"] and r["plan"]["prompt"] != "drop"]
    require(eligible, "no certified prompt")
    candidates = [
        r
        for r in eligible
        if not any(
            all(a[k] <= r[k] for k in ("seconds", "tokens", "rss"))
            and any(a[k] < r[k] for k in ("seconds", "tokens", "rss"))
            for a in eligible
        )
    ]
    return min(candidates, key=lambda r: (r["tokens"], r["seconds"], r["rss"]))["plan"][
        "prompt"
    ]


def fit(table, penalty):
    """Compile empirical failure and cost evidence into a one-split policy.

    A fixed and a context-dependent controller share every development run.
    No hidden outcome or validation score is an input to this function.
    """
    require(len(table) >= 4, "insufficient development cases")
    for row in table:
        require(
            set(row) == {"features", "costs"} and set(row["costs"]) == set(METHODS),
            "incomplete experiment matrix",
        )
    valid = [m for m in METHODS if all(r["costs"][m] is not None for r in table)]
    require(valid, "all algorithms failed")

    def best(rows):
        return min((sum(r["costs"][m] for r in rows), m) for m in valid)

    initial, method = best(table)
    rule = dict(default=method)
    choices = [(initial, 0, sha(rule), rule)]
    for key in sorted(table[0]["features"]):
        values = sorted({r["features"][key] for r in table})
        for a, b in zip(values, values[1:]):
            edge = (a + b) / 2
            parts = [
                [r for r in table if (r["features"][key] <= edge) == v]
                for v in (True, False)
            ]
            if min(map(len, parts)) < 2:
                continue
            (left, l), (right, h) = map(best, parts)
            if l == h:
                continue
            p = dict(default=method, feature=key, threshold=edge, low=l, high=h)
            choices.append((left + right + penalty, 1, sha(p), p))
    return dict(
        fixed=rule,
        adaptive=min(choices)[-1],
        tested=len(choices),
        rejected=sorted(set(METHODS) - set(valid)),
        measured_seconds=initial,
        penalized_seconds=min(choices)[0],
        knowledge=sha(table),
    )


def decision(controller, stage, task):
    if stage == "control":
        return CONTROL.copy()
    require(stage in STAGES, "unknown controller")
    rule = controller["planner"][stage]
    method = rule["default"]
    if "feature" in rule:
        value = describe(task)[rule["feature"]]
        method = rule["low" if value <= rule["threshold"] else "high"]
    return dict(method=method, workflow="pre", prompt=controller["prompt"])


def group_score(rows, source, target, policy):
    pairs = [r[source]["seconds"] / r[target]["seconds"] for r in rows]
    max_rss = max(r[target]["rss"] for r in rows) / max(r[source]["rss"] for r in rows)
    same = sum(r[source]["plan"] == r[target]["plan"] for r in rows)
    exact = all(r[k]["correct"] for k in (source, target) for r in rows)
    median = statistics.median(pairs)
    win = sum(x > 1 for x in pairs)
    valid = (
        exact
        and same < len(rows)
        and max_rss <= policy["max_rss_ratio"]
        and win >= len(rows) * policy["min_fraction_faster"]
        and median >= policy["min_pair_median"]
        and sum(r[target]["tokens"] for r in rows)
        <= sum(r[source]["tokens"] for r in rows)
    )
    return dict(
        median=median,
        speedups=pairs,
        rss_ratio=max_rss,
        same_plans=same,
        exact=exact,
        wins=win,
        passed=bool(valid),
    )


def compare(rows, policy):
    results = {
        a + "_to_" + b: group_score(rows, a, b, policy)
        for a, b in itertools.combinations(STAGES, 2)
    }
    return dict(
        pairs=results,
        cases=len(rows),
        calls=len(rows) * len(STAGES),
        totals={
            stage: dict(
                wall=sum(r[stage]["seconds"] for r in rows),
                cpu=sum(r[stage]["cost"]["child_cpu"] for r in rows),
                tokens=sum(r[stage]["tokens"] for r in rows),
                rss_peak_kib=max(r[stage]["rss"] for r in rows),
                kernel_s=sum(r[stage]["profile"]["kernel_s"] for r in rows),
                methods=[r[stage]["plan"]["method"] for r in rows],
                actual=[r[stage]["actual"] for r in rows],
            )
            for stage in STAGES
        },
    )
