"""Numerical only. Every row consumes a completed-session observation, never its outcome."""

from __future__ import annotations

from dataclasses import dataclass

import torch
from stockagent.research.numeric_policy import NumericPolicy, feature_bank

ABI = "polarity_and_reference_margin_v1"
GATE = dict(
    block="multiplicative_gate",
    features=["pooled", "gap", "absolute_gap", "dispersion"],
)
OPTIONS = {
    "odd_map": ("linear", "softsign", "tanh"),
    "memory": ("now", "fast", "dual"),
    "context": ("dispersion", "disagreement", "tails"),
}


def validate_structure(code):
    if set(code) != set(OPTIONS) or any(code[k] not in v for k, v in OPTIONS.items()):
        raise ValueError("unexpected structure")
    return code


def check_layout(layout):
    if (
        set(layout) != {"kind", "lot_aware", "encoder"}
        or type(layout["lot_aware"]) is not bool
    ):
        raise ValueError("only typed topology IDs")
    if layout["kind"] == "split":
        validate_structure(layout["encoder"])
    elif layout["kind"] not in ("gate", "odd") or layout["encoder"] is not None:
        raise ValueError("unregistered block")


def make_layouts(encoders):
    if set(encoders) != {"first", "second"} or encoders["first"] == encoders["second"]:
        raise ValueError("require distinct proposed structures")
    for v in encoders.values():
        validate_structure(v)

    def spec(k, lot=False, encoder=None):
        return dict(kind=k, lot_aware=lot, encoder=encoder)

    return dict(
        gate=spec("gate"),
        gate_lots=spec("gate", True),
        odd=spec("odd"),
        split=spec("split", False, encoders["first"]),
        split_lots=spec("split", True, encoders["first"]),
        alternative=spec("split", True, encoders["second"]),
    )


def trailing(x, n):
    """Inclusive moving average of already lagged data. Never center a time window."""
    total = torch.cat((torch.zeros_like(x[:1]), x.double().cumsum(0)))
    right = torch.arange(1, len(total), device=x.device)
    left = (right - n).clamp_min(0)
    return ((total[right] - total[left]) / (right - left).view(-1, 1)).to(x.dtype)


def pack(observed, known_margin, capital):
    mask = observed.eligible
    if (
        known_margin.shape != mask.shape
        or not (torch.isfinite(known_margin[mask]) & (known_margin[mask] > 0)).all()
    ):
        raise ValueError("unknown previous margin for an eligible slot")
    bank = feature_bank(observed)
    dense = torch.stack([bank[k] for k in GATE["features"]], -1)
    # Compress only the observable cross section, keeping the canonical slot index for the ledger.
    rows, cols = mask.nonzero(as_tuple=True)
    # Fixed reduction width keeps earlier requests independent of future support sizes.
    width = min(1024, mask.size(1))
    if mask.sum(1).max() > width:
        raise ValueError("input exceeds packed ABI, never truncate eligible slots")
    index = torch.zeros((len(mask), width), dtype=torch.long)
    j = (
        torch.arange(len(rows))
        - (torch.bincount(rows, minlength=len(mask)).cumsum(0) - mask.sum(1))[rows]
    )
    index[rows, j] = cols
    active = torch.zeros_like(index, dtype=torch.bool)
    active[rows, j] = True

    def select(x):
        return x.gather(1, index).masked_fill(~active, 0.0)

    y = select(bank["pooled"])
    g = select(bank["gap"])
    n = active.sum(1, keepdim=True).clamp_min(1)
    m = y.sum(1, keepdim=True) / n
    b = g.sum(1, keepdim=True) / n
    p = (y - m).masked_fill(~active, 0.0)
    q = (g - b).masked_fill(~active, 0.0)
    disp = bank["dispersion"].amax(1, keepdim=True)
    return dict(
        mask=mask,
        dense=dense,
        active=active,
        slot=index,
        where=(rows, j, cols),
        n=n,
        local=p,
        gap=q,
        common=m,
        spread=b,
        fast=trailing(m, 5),
        slow=trailing(m, 20),
        dispersion=disp,
        disagreement=select(bank["disagreement"]),
        tails=y.abs() + g.abs(),
        hurdle=select(known_margin) / float(capital),
    )


def allocate_lots(weights, hurdle):
    """Largest feasible prefix by demand per unit cost. No opening-price or capacity input.

    A full tie straddling the cutoff is excluded together. Preserve the chosen budget
    on a nonempty support, never add capital if the cheapest lot exceeds the budget.
    The executor is still the only authority on fills and actual account equity.
    """
    if weights.shape != hurdle.shape:
        raise ValueError("misaligned margin")
    amount = weights.abs().double()
    cost = hurdle.double()
    if not ((amount == 0) | (torch.isfinite(cost) & (cost > 0))).all():
        raise ValueError("invalid margin")
    budget = amount.sum(1, keepdim=True)
    ratio = amount / cost.clamp_min(1e-12)
    ordered, ix = ratio.sort(dim=1, descending=True, stable=True)
    used = amount.gather(1, ix).cumsum(1)
    boundary = torch.cat(
        [
            ordered[:, 1:] != ordered[:, :-1],
            torch.ones_like(ordered[:, :1], dtype=torch.bool),
        ],
        1,
    )
    ok = (ordered * budget >= used) & (ordered > 0) & boundary
    threshold = torch.where(ok, ordered, torch.inf).amin(1, keepdim=True)
    keep = ratio >= threshold
    partial = weights.double() * keep
    return (
        partial * (budget / partial.abs().sum(1, keepdim=True).clamp_min(1e-12))
    ).to(weights.dtype)


def split_signal(state, encoder, p):
    x, y, n = state["local"], state["gap"], state["n"]
    context = state[encoder["context"]]
    avg = state["common"]
    scale = state["dispersion"].clamp_min(0.1)
    # Signed changes determine direction. Unsigned quantities can only change gain.
    z = p[0] * x + p[1] * y
    z = z * torch.sigmoid(p[2] * context + p[3] * y.abs() + p[4])
    if encoder["odd_map"] == "softsign":
        z = z / (1 + z.abs())
    if encoder["odd_map"] == "tanh":
        z = z.tanh()
    z = z.masked_fill(~state["active"], 0.0)
    z = z - z.sum(1, keepdim=True) / n
    memory = encoder["memory"]
    fast = state["fast"] if memory != "now" else avg
    long = state["slow"] if memory == "dual" else fast
    common = p[5] * avg + p[6] * state["spread"] + p[7] * fast + p[8] * (fast - long)
    return (
        z + scale * torch.tanh(common / scale) * torch.sigmoid(p[9] * scale)
    ).masked_fill(~state["active"], 0.0)


@dataclass(frozen=True)
class Policy:
    layout: dict
    params: tuple[float, ...]

    def __post_init__(self):
        check_layout(self.layout)
        if len(self.params) != 12 or not all(
            type(v) in (float, int) and abs(v) <= 1e4 for v in self.params
        ):
            raise ValueError("only finite fitted coefficients")

    def encode(self):
        return dict(abi=ABI, layout=self.layout, parameters=list(self.params))

    @classmethod
    def decode(cls, data):
        if set(data) != {"abi", "layout", "parameters"} or data["abi"] != ABI:
            raise ValueError("non-numeric or incompatible artifact")
        return cls(data["layout"], tuple(data["parameters"]))

    @torch.inference_mode()
    def request(self, state, cap):
        if not 0 < cap <= 1:
            raise ValueError("unapproved budget")
        kind = self.layout["kind"]
        mask = state["mask"]
        if kind in ("gate", "odd"):
            source = NumericPolicy(GATE, self.params)
            dense = state["dense"]
            weights = source.forward(dense, mask, cap)
            if kind == "odd":
                flipped = dense * pa(dense, [-1, -1, 1, 1])
                weights = 0.5 * (weights - source.forward(flipped, mask, cap))
            short = weights.gather(1, state["slot"]).masked_fill(~state["active"], 0.0)
        else:
            p = pa(state["local"], self.params)
            z = split_signal(state, self.layout["encoder"], p)
            rms = (z.square().sum(1, keepdim=True) / state["n"]).sqrt()
            scaled = z / rms.clamp_min(0.05)
            votes = (
                scaled.sign()
                * torch.relu(scaled.abs() - 2 * torch.sigmoid(p[-1])).square()
            )
            short = (
                cap
                * torch.sigmoid(p[-2])
                * votes
                / votes.abs().sum(1, keepdim=True).clamp_min(1.0)
            )
        if self.layout["lot_aware"]:
            short = allocate_lots(short, state["hurdle"])
        out = torch.zeros_like(mask, dtype=short.dtype)
        r, j, c = state["where"]
        out[r, c] = short[r, j]
        if (
            not torch.isfinite(out).all()
            or out[~mask].count_nonzero()
            or (out.abs().sum(1) > cap + 1.0e-6).any()
        ):
            raise ValueError("invalid allocation")
        return out


def pa(like, values):
    return like.new_tensor(values)
