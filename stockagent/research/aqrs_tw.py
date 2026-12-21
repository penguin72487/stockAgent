"""Frozen Taiwanese daily context. Only the executor sees dated fills and events."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import zipfile

import numpy as np
import torch
from downloader.artifact_io import sha256_file
from stockagent.backtest.tw_futures_account_calendar import run_futures_account_calendar_torch
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.tw_futures_account_calendar import build_futures_account_calendar

AXES = Path("artifacts/operations/futures-hierarchy-20261203/axes")
RECIPES = Path("artifacts/markets/tw_adaptive_market_structure_20261214_v1/research")


def checked(path, expected):
    if sha256_file(path) != expected:
        raise ValueError(f"Source identity mismatch: {path}")
    return path


def digest(x):
    return hashlib.sha256(np.ascontiguousarray(x).view("u1")).hexdigest()


def prefix(archive, field, n):
    """Read only the authorized row prefix of a C-order npy member."""
    with archive.open(field + ".npy") as f:
        if np.lib.format.read_magic(f) != (1, 0):
            raise ValueError("unsupported tape header")
        shape, fortran, dtype = np.lib.format.read_array_header_1_0(f)
        if fortran or dtype.hasobject or not 0 <= n <= shape[0]:
            raise ValueError("unsafe tape member")
        size = n * int(np.prod(shape[1:])) * dtype.itemsize
        return np.frombuffer(f.read(size), dtype=dtype).reshape((n, *shape[1:])).copy()


@dataclass(frozen=True)
class Observations:
    stock: torch.Tensor
    future: torch.Tensor
    eligible: torch.Tensor


@dataclass(frozen=True)
class Market:
    observed: Observations
    calendar: object
    execution: torch.Tensor
    events: torch.Tensor


def load_market(plan, clock, stage):
    """Authenticate the admitted frozen inputs, never rebuild a past signal from current data."""
    root = Path(plan["source"])
    meta = json.loads(checked(root/"manifest.json", plan["manifest"]).read_bytes())
    checked(RECIPES/"panel.py", meta["script_sha256"])
    for name, sha in meta["source_files"].items():
        checked(Path(name), sha)
    days = np.load(AXES/"decision-dates.npy", allow_pickle=False).astype("datetime64[D]")
    symbols = json.loads((AXES/"stock-symbols.json").read_bytes())
    feed = json.loads((AXES/"factor-source.json").read_bytes())
    axis = np.array(feed["dates"], dtype="datetime64[D]")
    ix = np.searchsorted(axis, days)
    if (axis_hash(days) != meta["date_sha256"] or axis_hash(symbols) != meta["symbol_sha256"]
            or len(set(symbols)) != len(symbols) or feed["feature_lag"] != 1 or ix[0] < 1
            or not np.array_equal(axis[ix], days) or not np.all(axis[ix-1] < days)
            or not np.all(np.diff(ix) == 1)):
        raise ValueError("unverified prior-session feature alignment")
    prices = np.load(checked(root/"inputs.npy", meta["data_sha256"]), mmap_mode="r", allow_pickle=False)
    if prices.shape != (len(days), len(symbols)):
        raise ValueError("cash panel shape")
    receipt = json.loads(checked(root/f"{clock}-slice.json", plan["slices"][clock]).read_bytes())
    checked(RECIPES/"read_slice.py", receipt["read_script"])
    ref = receipt["source"]
    source = json.loads(checked(Path(ref["path"]), ref["sha256"]).read_bytes())
    if (source["clock"] != clock or source["fold"] != 14
            or source["initial_capital_twd"] != plan["capital_twd"]
            or not all(source[k] is True for k in ("exact_physical_tape", "exact_eligibility_filter",
                                                  "causal_policy_inputs"))):
        raise ValueError("unverified execution or eligibility")
    path = checked(root/f"{clock}-account.npz", receipt["sha256"])
    first, end, n = plan["periods"][stage]
    if end >= plan["forbidden_from"]:
        raise ValueError("prohibited date range")
    # Static calendar metadata is available at preparation. Executor arrays stay sealed by stage.
    with np.load(path, allow_pickle=False) as a:
        if (a["clock"].item() != clock or a["input_identity"].item() != source["input_identity"]
                or a["manifest_sha256"].item() != source["manifest_sha256"]
                or a["cash_axis"].item() != meta["symbol_sha256"]
                or a["source_calendar_length"].item() != len(days)):
            raise ValueError("wrong source tape")
        dates, account, flags = a["dates"], a["account_dates"], a["account_only_mask"]
    lo, hi = np.searchsorted(dates, [np.datetime64(first), np.datetime64(end)+1])
    region = (days >= np.datetime64(first)) & (days <= np.datetime64(end))
    if hi-lo != n or not np.array_equal(dates[lo:hi], days[region]):
        raise ValueError("incomplete market calendar")
    cal = build_futures_account_calendar(dates[lo:hi], account, flags)
    if np.any(flags & (account >= np.datetime64(first[:4]+"-01-01")) &
              (account < dates[lo])):
        raise ValueError("unhandled account event across reset")
    elo, ehi = np.searchsorted(account[flags], [dates[lo],dates[hi-1]+1])
    with zipfile.ZipFile(path) as a:
        def part(k):
            return prefix(a, k, hi)[lo:]
        mask, links, prior = part("candidate_mask"), part("cash_index"), part("prior_settlement_change")
        tape = part("integer_execution")
        events = prefix(a, "account_only_integer_execution", ehi)[elo:]
    if (mask.dtype != bool or mask.shape != links.shape or prior.shape != mask.shape
            or tape.shape[:2] != mask.shape or events.shape != (ehi-elo, *tape.shape[1:])
            or not np.all((links == np.floor(links)) & (links >= -1) & (links < len(symbols)))
            or not np.isfinite(prior[mask]).all()):
        raise ValueError("bad contract links or execution dimensions")
    stock = np.take_along_axis(prices[region], links.clip(min=0).astype(np.int64), axis=1)
    # Same covered universe for all interventions. Never use a future trade to admit a security.
    eligible = mask & (links >= 0) & np.isfinite(stock)
    x = Observations(torch.from_numpy(np.where(eligible, stock, 0.)),
                     torch.from_numpy(np.where(eligible, prior, 0.)), torch.from_numpy(eligible))
    return Market(x, cal, torch.from_numpy(tape), torch.from_numpy(events))


def actions(x, key, budget):
    source, center, side, encoding = key.split(".")
    signal = {"cash": x.stock, "futures": x.future, "spread": x.stock - x.future}[source]
    if center == "relative":
        signal = signal - signal.masked_fill(~x.eligible, 0.).sum(1, keepdim=True) / x.eligible.sum(1, keepdim=True).clamp_min(1)
    elif center != "raw":
        raise ValueError(center)
    signal = signal.masked_fill(~x.eligible, 0.)
    # sign(0) is neutral. No synthetic quote or minimum compulsory exposure.
    vote = {"direction": signal.sign, "magnitude": lambda: signal * signal.abs()}[encoding]()
    gross = vote.abs().sum(1, keepdim=True)
    return ({"trend": 1., "reverse": -1.}[side]*budget) * vote / gross.clamp_min(1.e-12)


@torch.inference_mode()
def replay(market, key, plan):
    x = market.observed
    weights = actions(x, key, plan["margin_l1"])
    if (not torch.isfinite(weights).all() or weights[~x.eligible].count_nonzero()
            or (weights.abs().sum(1) > plan["margin_l1"] + 1.e-6).any()):
        raise ValueError("illegal request")
    run = run_futures_account_calendar_torch(
        market.calendar, weights, market.execution, market.events,
        initial_capital=plan["capital_twd"], return_weights_history=True, return_margin_audit=False)
    b = run.account_ledger
    r = run.decision_log_returns.double().numpy()
    qty = b.contract_quantities_history
    if not bool(b.final_alive) or not np.isfinite(r).all():
        raise ArithmeticError("absorbing default or invalid ledger, no selection permitted")
    if not torch.equal(qty, qty.round()):
        raise ValueError("fractional contract")
    held = qty[torch.from_numpy(market.calendar.decision_indices)]
    return dict(dates=market.calendar.decision_dates.astype(str).tolist(), log_returns=r.tolist(),
                held_days=int((held != 0).any(1).sum()), active=(held != 0).any(1).tolist(),
                both_days=int(((held > 0).any(1) & (held < 0).any(1)).sum()),
                eligible=int(x.eligible.sum()), account_days=len(qty), terminal_lots=int(qty[-1].abs().sum()),
                turnover=float(b.turnovers.double().sum()), terminal=float(b.final_equity_scale),
                action_sha=digest(weights.numpy()), lots_sha=digest(qty.numpy()),
                calendar=market.calendar.fingerprint)
