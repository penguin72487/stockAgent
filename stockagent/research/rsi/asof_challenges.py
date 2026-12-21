"""Evaluator-owned tasks. Never imported by the isolated candidate."""

import hashlib
from pathlib import Path

import numpy as np

from .engine import load, require


def read_year(repo, cfg, year, clock):
    if [year, clock] not in cfg["blind"] or year >= 2020:
        raise ValueError("calendar outside the independent study")
    root = Path(repo) / "data_tw_adaptive_information_20261214_v1/accounts" / clock
    p = root / "manifest.json"
    require(
        hashlib.sha256(p.read_bytes()).hexdigest() == cfg["inputs"][clock],
        "snapshot changed",
    )
    manifest = load(p)

    def array(name):
        f = root / (name + ".npy")
        require(
            hashlib.sha256(f.read_bytes()).hexdigest()
            == manifest["arrays"][name]["sha256"],
            "array changed",
        )
        return np.load(f, allow_pickle=False, mmap_mode="r")

    dates = array("dates")
    eligible = array("executable_mask")
    overnight = array("can_hold_overnight_mask")
    selection = np.flatnonzero(
        dates.astype("datetime64[Y]") == np.datetime64(str(year))
    )
    require(
        len(selection) > 200 and np.all(np.diff(dates[selection].astype(int)) > 0),
        "date coverage",
    )
    require(
        eligible.shape == overnight.shape and len(eligible) == len(dates), "mask axes"
    )
    return (eligible[selection], overnight[selection]), dates[selection].astype(
        str
    ).tolist()


def make_case(shape, seed, masks=None):
    """Blind problems add signed revisions, new constraints and out-of-order receipts."""
    rng = np.random.default_rng(seed)
    blind = masks is not None
    n, q, span, style = shape
    if blind:
        active, carry = masks
        span = len(active)
        day, asset = np.nonzero(active)
        require(len(day) > 0, "no executable samples")
        # Eligibility is observed, not a price or fill. Multiple samples are
        # allowed. Offsets, corrections, publication and admission are probes.
        pick = rng.integers(len(day), size=n)
        x = day[pick].astype(np.int64)
        v = carry[x, asset[pick]].astype(np.int64) + 1
    else:
        x = rng.integers(0, span, size=n)
        v = rng.integers(0, 33, size=n)
    # Distinct clocks range from session to intraday granularity.
    if style:
        x = x * 210 + rng.integers(210, size=n)
        span *= 210
    y = x + rng.integers(max(2, span // 8), size=n)
    if blind:
        # Revision stream: retransmit a signed reversal of an earlier event
        # after a variable delay. A later cancellation never rewrites history.
        z = rng.choice(n, size=n // 7, replace=False)
        xx = np.r_[x, x[z]]
        yy = np.r_[y, y[z] + rng.integers(1, span // 4 + 2, size=len(z))]
        vv = np.r_[v, -v[z]]
        idx = rng.permutation(len(xx))
        x, y, v = xx[idx], yy[idx], vv[idx]
    events = np.column_stack((x, y, v)).tolist()
    choices = q if style != 1 else int(rng.integers(12, 51))
    windows = []
    for i in range(choices):
        # equality, strict-boundary, delayed and empty queries
        k = int(rng.integers(n))
        cut = int(y[k]) if i % 4 == 0 else int(rng.integers(1, span + 1))
        a = int(rng.integers(0, cut + 1))
        b = int(rng.integers(a, cut + 2))
        if i % 4 == 0:
            a, b = 0, int(x[k]) + int(i % 8 == 0)
        windows.append([a, b, cut])
    must = [
        ["valid", "eq", "one"],
        ["seen", "le", "deadline"],
        ["known", "lt", "deadline"],
    ]
    if blind:
        must += [["asked", "eq", "source"], ["lots", "le", "room"]]
    rules = []
    for j in range(2):
        checks = [list(t) for t in must]
        if j:
            checks.append(["cash", "le", "funds"])
        rng.shuffle(checks)
        rules.append(dict(domain=f"scope{j}", checks=checks))
    tasks = []
    for i in range(q):
        a, b, t = windows[i % choices]
        status = int(rng.integers(20))
        j = i % 2
        row = dict(
            domain=f"scope{j}",
            one=1,
            valid=int(status != 0),
            deadline=t,
            seen=t + int(status == 1),
            known=t - int(status != 2),
            advice="deny" if i % 3 else "approve",
        )
        if blind:
            row.update(
                asked=7, source=7 + int(status == 3), lots=1, room=int(status != 4)
            )
        if j:
            row.update(cash=1, funds=int(status != 5))
        if status == 6:
            del row["seen"]
        if status == 7:
            row["known"] = None
        tasks.append([a, b, t, row])
    return dict(events=events, tasks=tasks, rules=rules)


def holdout(repo, cfg, case, seed):
    year, clock = case
    masks, dates = read_year(repo, cfg, year, clock)
    rng = np.random.default_rng(seed)
    shape = [
        int(rng.integers(61000, 73000)),
        int(rng.integers(7100, 8100)),
        len(dates),
        int(rng.integers(3)),
    ]
    task = make_case(shape, seed, masks)
    return task, dict(
        year=year,
        clock=clock,
        shape=shape,
        first=dates[0],
        last=dates[-1],
        sampled_observations=True,
        synthetic_releases_and_reversals=True,
    )


def oracle_rows(task):
    """Independent dictionary authority + direct sums. Does not read candidate rules."""
    x, y, v = np.asarray(task["events"], dtype=np.int64).T.copy()
    memo = {}
    output = []
    for a, b, t, q in task["tasks"]:
        grant = (
            q["valid"] == 1
            and q.get("seen") is not None
            and q["seen"] <= t
            and q.get("known") is not None
            and q["known"] < t
        )
        if "asked" in q:
            grant = grant and q["asked"] == q["source"] and q["lots"] <= q["room"]
        if q["domain"] == "scope1":
            grant = grant and q["cash"] <= q["funds"]
        if not grant:
            output.append(None)
            continue
        key = (a, b, t)
        if key not in memo:
            index = np.flatnonzero((y <= t) & (a <= x) & (b > x))
            memo[key] = [len(index), int(v.take(index).sum())]
        output.append(memo[key])
    return output
