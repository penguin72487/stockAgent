"""Share only complete file receipts. Each clock invokes the unmodified account engine."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import os
import json
import hashlib
import torch

from stockagent.backtest.tw_futures_account_calendar import (
    run_futures_account_calendar_torch,
    merge_futures_account_calendar_results,
)
from stockagent.data.tw_futures_account_calendar import slice_futures_account_calendar

if __package__:
    from stockagent.research.demand_source import Dataset, need
else:
    from demand_source import Dataset, need


def stamp(path):
    info = path.stat()
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def verify(path):
    before = stamp(path)
    with path.open("rb") as f:
        h = hashlib.file_digest(f, "sha256").hexdigest()
    need(stamp(path) == before, "concurrent modification")
    return before, h


class ParallelSource(Dataset):
    """Bounded parallel file reads. Mappings cannot open until their own verified snapshot matches."""

    def __init__(self, cfg):
        base = Path(os.environ["HOME_REPO"]) / cfg["source"]
        self.pins = {}
        with ThreadPoolExecutor(max_workers=6) as workers:
            for c, sha in cfg["clocks"].items():
                item = base / c / "manifest.json"
                raw = item.read_bytes()
                need(hashlib.sha256(raw).hexdigest() == sha, "unverified tape")
                index = json.loads(raw)["arrays"]
                for k in (
                    "integer_execution",
                    "candidate_features",
                    "account_only_integer_execution",
                    "candidate_mask",
                ):
                    p = base / c / (k + ".npy")
                    self.pins[p] = (index[k]["sha256"], workers.submit(verify, p))
            super().__init__(cfg)
        need(not self.pins, "unconsumed tape proof")

    def check(self, p, sha):
        if p not in self.pins:
            return super().check(p, sha)
        expected, handle = self.pins.pop(p)
        version, actual = handle.result()
        need(
            sha == actual == expected and stamp(p) == version, "stale or changed input"
        )
        self.read[p] = version


def split_clocks(pool, engine, items, conditions=None):
    """Bounded cohort. No financial state is carried between these independent accounts."""
    items = list(items)
    if conditions is None:
        conditions = ["none"] * len(items)
    jobs = [
        {c: pool.submit(engine.run_arm, model, c, condition) for c in engine.CLOCKS}
        for model, condition in zip(items, conditions, strict=True)
    ]
    for result in jobs:
        yield {c: job.result() for c, job in result.items()}


@torch.inference_mode()
def flat_prefix(market, length, width):
    """Execute one actual zero-request calendar. Accept no P&L, inventory, turnover or defaults."""
    left = slice_futures_account_calendar(market.calendar, 0, length)
    right = slice_futures_account_calendar(
        market.calendar, length, len(market.calendar.decision_dates)
    )
    events = len(left.account_only_indices)
    packets = market.execution.new_zeros(length, market.execution.shape[1], width)
    start = run_futures_account_calendar_torch(
        left,
        packets,
        market.execution[:length],
        market.events[:events],
        initial_capital=1.0e7,
        return_weights_history=True,
        return_margin_audit=False,
    )
    ledger = start.account_ledger
    need(
        ledger.final_alive
        and not ledger.default_history.any()
        and (ledger.equity_scale_history == 1).all()
        and not any(
            x.count_nonzero()
            for x in (
                ledger.strategy_returns,
                ledger.turnovers,
                ledger.contract_quantities_history,
                ledger.residual_contract_quantities_history,
                ledger.requested_weights_history,
                ledger.final_weights,
            )
        ),
        "non-inert prefix",
    )
    return start, right, events


def continuation(market, packet, prefix):
    """A zero center acting on zero lots cannot leave zero under the inventory proximal operator."""
    initial, right, events = prefix
    n = len(initial.calendar.decision_dates)
    need(
        packet.ndim == 3
        and packet.shape[2] == 7
        and torch.isfinite(packet[:n]).all()
        and not packet[:n, :, 0].count_nonzero()
        and (packet[:n, :, 2:5] >= 0).all(),
        "non-cash prefix",
    )
    accounts = initial.account_ledger
    end = run_futures_account_calendar_torch(
        right,
        packet[n:],
        market.execution[n:],
        market.events[events:],
        initial_capital=1.0e7,
        return_weights_history=True,
        return_margin_audit=False,
        initial_quantities=accounts.final_weights,
        initial_equity_scale=accounts.final_equity_scale,
        initial_alive=accounts.final_alive,
    )
    return merge_futures_account_calendar_results([initial, end], market.calendar)
