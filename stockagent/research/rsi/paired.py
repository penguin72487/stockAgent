"""Reviewed, closed operator extension for the RSI capsule. No authoring interface."""

import numpy as np


def paired_intervals(items, kernel):
    """Reuse a draw across columns only if all four random-design fields match."""
    from collections import defaultdict

    groups = defaultdict(list)
    for i, job in enumerate(items):
        n = len(job["series"])
        design = n, job["block"], job["draws"], job["seed"]
        if not 0 < design[1] <= n or design[2] < 1:
            raise ValueError("invalid circular design")
        groups[design].append(i)
    results = [None] * len(items)
    for (n, width, draws, seed), ids in groups.items():
        series = np.asarray([items[i]["series"] for i in ids], dtype=np.float64)
        # Keep exact column ownership. Never combine different observation masks.
        if not np.isfinite(series).all():
            raise ValueError("nonfinite evidence")
        blocks = (n + width - 1) // width
        last = n - (blocks - 1) * width
        rng = np.random.default_rng(seed)
        starts = rng.integers(n, size=(draws, blocks))
        ring = np.concatenate((series, series[:, :width]), axis=1)
        sums = np.cumsum(np.pad(ring, ((0, 0), (1, 0))), axis=1)
        full = (sums[:, width : width + n] - sums[:, :n]).T.copy()
        tail = (sums[:, last : last + n] - sums[:, :n]).T.copy()
        if kernel == "histogram":
            # Count repeated complete-block starts. The truncated last block
            # always has its own contribution, including exact multiples.
            offsets = n * np.arange(draws, dtype=np.int64)[:, None]
            counts = np.bincount(
                (offsets + starts[:, :-1]).ravel(), minlength=n * draws
            ).reshape(draws, n)
            values = counts.astype(np.float64) @ full
        elif kernel == "columns":
            values = np.zeros((draws, len(ids)))
            for i in range(blocks - 1):
                values += full[starts[:, i]]
        else:
            raise ValueError("unsupported paired kernel")
        values = (values + tail[starts[:, -1]]) / n * 1e4
        lo = 0.025 / 48
        q = np.quantile(values, [0.025, 0.975, lo, 1 - lo], axis=0)
        for j, i in enumerate(ids):
            results[i] = [float(series[j].mean() * 1e4), *q[:, j].tolist()]
    return results


def paired_execute(request, prior):
    """The approved rule interpreter still owns every comparison and missing value."""
    import time
    import resource

    started = time.perf_counter()
    plan = request["genome"]
    stats = paired_intervals(request["statistics"], plan["kernel"])
    split = time.perf_counter()
    args = dict(request, statistics=[])
    if plan["lookup"] == "project":
        # Project the typed evidence before interpretation, retaining entire predicates.
        columns = {
            rule["domain"]: sorted({k for a, _, b in rule["checks"] for k in (a, b)})
            for rule in request["rules"]
        }
        args["queries"] = [
            {k: row[k] for k in ("domain", *columns[row["domain"]]) if k in row}
            for row in request["queries"]
        ]
        args["genome"] = dict(plan, lookup="index")
    result = prior(args)
    result["stats"] = stats
    result["profile"].update(
        statistics=split - started,
        cognition=time.perf_counter() - split,
        child_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    )
    return result
