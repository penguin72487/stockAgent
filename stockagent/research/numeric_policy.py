"""Pure numeric research policies. This module has no text model, broker, optimizer or training history."""

from __future__ import annotations
from dataclasses import dataclass
import math

import numpy as np
import torch

ABI = "masked_numeric_margin_v1"
FEATURES = (
    "u",
    "v",
    "dispersion",
    "residual_u",
    "residual_v",
    "gap",
    "pooled",
    "cross_product",
    "absolute_gap",
    "joint_tail",
    "relative_scale",
    "disagreement",
)
WIDTH = {"linear": 4, "tanh_layer": 24, "multiplicative_gate": 10, "quadratic": 14}


def check_layout(layout):
    if set(layout) != {"features", "block"} or layout["block"] not in WIDTH:
        raise ValueError("unregistered topology")
    fields = layout["features"]
    if (
        not isinstance(fields, list)
        or not len(set(fields)) == len(fields) == 4
        or not set(fields) <= set(FEATURES)
    ):
        raise ValueError("unregistered feature set")
    # All signed coefficients and the participation threshold must be numeric fit results.
    return WIDTH[layout["block"]] + 2


def normalize(x):
    """Compute only from the visible cross section. The leading axis is never reduced."""
    s, f, m = x.stock, x.future, x.eligible
    if m.dtype != torch.bool or not (m.shape == s.shape == f.shape) or s.ndim != 2:
        raise ValueError("invalid observation grid")
    if not torch.isfinite(s[m]).all() or not torch.isfinite(f[m]).all():
        raise ValueError("nonfinite eligible data")
    return torch.stack(
        [torch.where(m, y, 0.0).div(0.02).clamp(-6.0, 6.0) for y in (s, f)], dim=-1
    )


def feature_bank(x):
    a = normalize(x)
    m = x.eligible
    u, v = a.unbind(-1)
    n = m.sum(-1, keepdim=True).clamp_min(1)
    ru = (u - u.sum(-1, keepdim=True) / n).masked_fill(~m, 0.0)
    rv = (v - v.sum(-1, keepdim=True) / n).masked_fill(~m, 0.0)
    delta = u - v
    features = dict(
        u=u,
        v=v,
        dispersion=((ru.square() + rv.square()).sum(-1, keepdim=True) / (2 * n))
        .sqrt()
        .expand_as(u),
        residual_u=ru,
        residual_v=rv,
        gap=delta,
        pooled=(u + v) * 0.5,
        cross_product=u * v,
        absolute_gap=delta.abs(),
        joint_tail=delta * (u.abs() + v.abs()) * 0.5,
        relative_scale=u.abs() - v.abs(),
        disagreement=(u * v < 0).to(u.dtype),
    )
    return {key: value.masked_fill(~m, 0.0) for key, value in features.items()}


@dataclass(frozen=True)
class NumericPolicy:
    layout: dict
    parameters: tuple[float, ...]

    def __post_init__(self):
        if len(self.parameters) != check_layout(self.layout) or not all(
            math.isfinite(x) for x in self.parameters
        ):
            raise ValueError("invalid trained parameters")

    def pack(self):
        return dict(abi=ABI, layout=self.layout, parameters=list(self.parameters))

    @classmethod
    def unpack(cls, row):
        if set(row) != {"abi", "layout", "parameters"} or row["abi"] != ABI:
            raise ValueError("unrecognized policy or nonnumeric execution instructions")
        return cls(row["layout"], tuple(row["parameters"]))

    def request(self, observed, limit):
        bank = feature_bank(observed)
        return self.forward(
            torch.stack([bank[k] for k in self.layout["features"]], dim=-1),
            observed.eligible,
            limit,
        )

    @torch.inference_mode()
    def forward(self, features, mask, limit):
        if not (0 < limit <= 1) or features.shape != (*mask.shape, 4):
            raise ValueError("invalid risk envelope")
        p = features.new_tensor(self.parameters)
        w = p[:-2]
        kind = self.layout["block"]
        if kind == "linear":
            raw = (features * w).sum(-1)
        elif kind == "tanh_layer":
            raw = (
                torch.tanh(features @ w[:16].view(4, 4) * 0.5 + w[16:20]) * w[20:24]
            ).sum(-1)
        elif kind == "multiplicative_gate":
            raw = ((features * w[:4]).sum(-1) + w[4]) * torch.sigmoid(
                (features * w[5:9]).sum(-1) + w[9]
            )
        elif kind == "quadratic":
            raw = (features * w[:4]).sum(-1)
            for k, (i, j) in enumerate((i, j) for i in range(4) for j in range(i, 4)):
                raw = raw + features[..., i] * features[..., j] * w[k + 4]
        else:
            raise ValueError("unknown block")
        score = raw.masked_fill(~mask, 0.0)
        rms = (
            score.square().sum(1, keepdim=True) / mask.sum(1, keepdim=True).clamp_min(1)
        ).sqrt()
        z = score / rms.clamp_min(0.05)
        # Signal strength can choose zero or either sign. Execution converts requested margin to whole contracts.
        excess = torch.relu(z.abs() - 2 * torch.sigmoid(p[-1]))
        votes = z.sign() * excess.square()
        weights = (
            limit
            * torch.sigmoid(p[-2])
            * votes
            / votes.abs().sum(1, keepdim=True).clamp_min(1.0)
        )
        if (
            not torch.isfinite(weights).all()
            or torch.count_nonzero(weights[~mask])
            or (weights.abs().sum(1) > limit + 1e-6).any()
        ):
            raise ValueError("invalid allocation")
        return weights


def generation(layout, seed, round_id, parents, size):
    """Antithetic proposals followed by a diagonal cross-entropy update on elite policies."""
    count = check_layout(layout)
    if size < 4 or size % 2 or bool(round_id) != bool(parents):
        raise ValueError("inconsistent population")
    rng = np.random.default_rng([seed, round_id])
    noise = rng.standard_normal((size // 2, count))
    if not parents:
        center = np.zeros(count)
        deviation = np.ones(count)
    else:
        e = np.array([p.parameters for p in parents])
        center = e.mean(axis=0)
        deviation = e.std(axis=0).clip(0.18, 1.25)
    return [
        NumericPolicy(layout, tuple(float(x) for x in v))
        for v in center + np.concatenate([noise, -noise]) * deviation
    ]
