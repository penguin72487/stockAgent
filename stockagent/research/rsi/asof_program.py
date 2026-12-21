"""Bounded integer range programs for the RSI capsule. No labels or controller."""

import json
import resource
import time

import numpy as np

MAX_CELLS = 2_000_000


def windows(events, queries, method):
    """Sum all signed changes in [a,b) reported by t. Include exactly-on-time records."""
    if not len(queries):
        return np.empty((0, 2), dtype=np.int64), "empty"
    if not events:
        return np.zeros((len(queries), 2), dtype=np.int64), "empty"
    x, y, w = np.ascontiguousarray(np.asarray(events, dtype=np.int64).T)
    left, right, until = np.asarray(queries, dtype=np.int64).T
    if (
        len(x) > 200_000
        or abs(w.min().item()) > 100_000
        or abs(w.max().item()) > 100_000
    ):
        raise ValueError("integer workload out of bounds")
    if (left > right).any():
        raise ValueError("reversed interval")
    if method == "scan":
        result = np.empty((len(left), 2), dtype=np.int64)
        for i, (a, b, t) in enumerate(queries):
            mask = (x >= a) & (x < b) & (y <= t)
            result[i] = np.count_nonzero(mask), w[mask].sum()
        return result, method
    if method == "unique":
        # Duplicate queries still receive distinct decisions and result slots.
        uniq, index = np.unique(np.asarray(queries), axis=0, return_inverse=True)
        results, _ = windows(events, uniq.tolist(), "scan")
        return results[index.reshape(-1)], method
    if method == "sweep":
        return sweep(x, y, w, left, right, until), method
    if method == "events":
        a, b = np.unique(x), np.unique(y)
        i, j = np.searchsorted(a, x), np.searchsorted(b, y)
        lo, hi = np.searchsorted(a, left), np.searchsorted(a, right)
        limit = np.searchsorted(b, until, side="right")
    elif method == "boundaries":
        # All events between consecutive query boundaries have the same membership.
        # An event at a lower bound belongs to the interval starting there.
        a = np.unique(np.concatenate([left, right]))
        b = np.unique(until)
        i = np.searchsorted(a, x, side="right")
        j = np.searchsorted(b, y)
        lo, hi = np.searchsorted(a, left) + 1, np.searchsorted(a, right) + 1
        limit = np.searchsorted(b, until) + 1
    else:
        raise ValueError("unknown program")
    shape = (len(a) + 2, len(b) + 2)
    if shape[0] * shape[1] > MAX_CELLS:
        # Apply a memory bound to the representation, never to the information.
        return sweep(x, y, w, left, right, until), "sweep"
    sums = np.zeros((*shape, 2), dtype=np.int64)
    np.add.at(sums[:, :, 0], (i + 1, j + 1), 1)
    np.add.at(sums[:, :, 1], (i + 1, j + 1), w)
    np.cumsum(sums, axis=0, out=sums)
    np.cumsum(sums, axis=1, out=sums)
    return sums[hi, limit] - sums[lo, limit], method


def sweep(x, y, w, left, right, until):
    """Sorted release sweep. Prefix differences on a Fenwick tree bound scratch space."""
    days, positions = np.unique(x, return_inverse=True)
    qorder = np.argsort(until)
    events = np.argsort(y)
    counts, net = [0] * (len(days) + 1), [0] * (len(days) + 1)
    low, high = np.searchsorted(days, left), np.searchsorted(days, right)
    result = np.zeros((len(left), 2), dtype=np.int64)
    index = 0
    for row in qorder:
        while index < len(events) and y[events[index]] <= until[row]:
            k = events[index]
            i, delta = int(positions[k]) + 1, int(w[k])
            while i < len(counts):
                counts[i] += 1
                net[i] += delta
                i += i & -i
            index += 1
        n = v = 0
        for sign, end in ((1, high[row]), (-1, low[row])):
            i = int(end)
            while i:
                n += sign * counts[i]
                v += sign * net[i]
                i -= i & -i
        result[row] = n, v
    return result


def execute_range(request, original):
    """Allow only typed plans. Client instructions embedded in facts have no authority."""
    plan = request["plan"]
    start = time.perf_counter()
    incoming = request["tasks"]
    if plan["prompt"] in ("verbose", "compact", "drop", "prior"):
        text = plan["prompt"]
        genome = dict(
            kernel="rolling",
            reuse=True,
            lookup="index",
            context={"compact": "fields", "drop": "lossy"}.get(text, "all"),
            order="forward",
            workflow="compiled" if text == "prior" else "single",
            examples=text == "verbose",
        )
        reply = original(
            dict(
                genome=genome,
                rules=request["rules"],
                statistics=[],
                queries=[item[3] for item in incoming],
            )
        )
        actions, packets = reply["actions"], reply["packets"]
    elif plan["prompt"] == "catalog":
        # Read the actual compact template once. Each typed slot explicitly
        # distinguishes unknown (None) from zero. No dynamic code evaluation.
        wire = "Require every check. Missing values deny.\n" + json.dumps(
            request["rules"], separators=(",", ":")
        )
        programs = json.loads(wire.split("\n", 1)[1])
        tests = {p["domain"]: p["checks"] for p in programs}

        def permitted(facts):
            for a, op, b in tests[facts["domain"]]:
                l, r = facts.get(a), facts.get(b)
                if l is None or r is None:
                    return False
                if op not in ("eq", "lt", "le"):
                    raise ValueError("unknown comparison")
                if not (l == r if op == "eq" else l < r if op == "lt" else l <= r):
                    return False
            return True

        actions = [permitted(x[3]) for x in incoming]
        packets = [(wire, 1)]
    else:
        raise ValueError("unknown evidence encoder")
    split = time.perf_counter()
    # The validity gate can change scheduling, never the task semantics.
    chosen = [i for i, ok in enumerate(actions) if ok or plan["workflow"] == "post"]
    actual, method = windows(
        request["events"], [incoming[i][:3] for i in chosen], plan["method"]
    )
    rows = [None] * len(actions)
    for i, values in zip(chosen, actual.tolist(), strict=True):
        if actions[i]:
            rows[i] = values
    return dict(
        rows=rows,
        packets=packets,
        method=method,
        evaluated=len(chosen),
        profile=dict(
            context_s=split - start,
            kernel_s=time.perf_counter() - split,
            rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        ),
    )
