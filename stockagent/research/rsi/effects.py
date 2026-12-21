"""Fixed arithmetic inside the unprivileged StockAgent capsule. Input contains observations only."""

import json
import resource
import sys

import numpy as np


def reduce_panel(panel):
    # Each axis compares four matched interventions. Preserve its two clocks and two windows.
    x = np.asarray(panel, dtype=np.int64)
    if (
        x.ndim != 5
        or x.shape[1:4] != (8, 2, 2)
        or not 1 <= x.shape[-1] <= 512
        or not 1 <= len(x) <= 128
    ):
        raise ValueError("bad panel")
    if (x > 10**7).any() or (x < -(10**7)).any():
        raise ValueError("unbounded observations")
    totals = x.sum(axis=-1)
    columns = np.arange(8)
    signs = np.stack([np.where(columns & bit, 1, -1) for bit in (4, 2, 1)])
    return np.einsum("kj,bjct->bkct", signs, totals).reshape(len(x), 3, 4).tolist()


if __name__ == "__main__":
    req = json.load(sys.stdin)
    if set(req) != {"observations"}:
        raise ValueError("unexpected fields")
    print(
        json.dumps(
            dict(
                sums=reduce_panel(req["observations"]),
                isolation=globals()["ISOLATION"],
                peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            ),
            separators=(",", ":"),
        )
    )
