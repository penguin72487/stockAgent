"""Causal, finite-rate market encoder. All decisions are source-day local.

Only the hard decoded values enter the actor. Gradients through precision
choices are a surrogate, never the derivative of an integer-code operation.
"""
from __future__ import annotations

from typing import NamedTuple

import torch
from torch import nn
from torch.nn import functional as F

ABI = "decision_rate_signed_planes_hierarchical_v1"


class Profile(NamedTuple):
    rank: int
    bits: int
    thirds: int


PROFILES = {
    "direct": Profile(0, 32, 0),
    "uniform4": Profile(0, 4, 0),
    "small": Profile(8, 2, 1),
    "adaptive4": Profile(0, 2, 1),
    "adaptive6": Profile(0, 2, 2),
    "medium": Profile(24, 2, 1),
    "span_full": Profile(0, 32, 0),
    "span_256": Profile(0, 32, 0),
    "span_32": Profile(0, 32, 0),
    "span_variable": Profile(0, 2, 1),
    "span_open": Profile(0, 32, 0),
    "jepa_level": Profile(0, 32, 0),
    "jepa_relative": Profile(0, 32, 0),
    "jepa_utility": Profile(0, 32, 0),
    "state_control": Profile(0, 32, 0),
}

SPAN = {"span_full": None, "span_256": 256, "span_32": 32, "span_variable": None, "span_open": None}
SPAN.update({name:None for name in PROFILES if name.startswith("jepa_")})
CONTROL_MODES = ("state_control", "state_risk", "state_trend", "state_reversal", "state_compose")
for _mode in CONTROL_MODES:
    SPAN[_mode] = None
    PROFILES[_mode] = PROFILES["state_control"]


class FactoredWeight(nn.Module):
    """Store two trainable factors. Preserve the sparse affine zero correction."""
    def __init__(self, layer: nn.Linear, rank: int):
        super().__init__()
        if not 0 < rank < min(layer.weight.shape):
            raise ValueError("rank must strictly reduce both axes")
        self.in_features, self.out_features = layer.in_features, layer.out_features
        self.basis = nn.Parameter(layer.weight[:rank].detach().clone())
        self.mix = nn.Parameter(layer.weight.new_empty(layer.out_features, rank))
        nn.init.orthogonal_(self.mix, gain=(layer.out_features / rank) ** .5)
        self.bias = layer.bias

    @property
    def weight(self):
        with torch.autocast(self.mix.device.type, enabled=False):
            return self.mix.float() @ self.basis.float()

    def forward(self, x):
        return F.linear(x, self.weight, self.bias)


class Packet(NamedTuple):
    value: torch.Tensor
    precision: torch.Tensor
    scale: torch.Tensor
    magnitude: torch.Tensor


def _prefix(scale, magnitude, depth):
    levels = 1 << (depth - 1)
    return (torch.floor(magnitude / (128 // levels)) / (levels - 1)) * scale


class DecisionRate(nn.Module):
    def __init__(self, width: int, mode: str):
        super().__init__()
        if width < 8 or width % 8:
            raise ValueError("need byte-aligned features")
        self.profile = PROFILES[mode]
        self.pair = nn.Linear(width, 2 * width, bias=False)
        self.priority = nn.Linear(width, 1, bias=False) if self.profile.thirds else None
        self.peer = nn.Linear(width, width, bias=False)
        self.retention = nn.Linear(width, 6)
        # Six nested, backward-looking averages, evaluated within each window.
        n = torch.tensor([1, 2, 4, 8, 16, 32])[:, None]
        self.register_buffer("windows", (torch.arange(32, 0, -1) <= n).float() / n,
                             persistent=False)
        self.register_buffer("codes", torch.arange(20), persistent=False)

    def source(self, x):
        a, b = self.pair(x).chunk(2, dim=-1)
        return x + .25 * torch.tanh(a) * torch.tanh(b)

    def pack(self, h):
        """Hard sign/magnitude prefix plus a separate rare, full-precision lane."""
        x = h.detach()
        scale = x.abs().amax(-1, keepdim=True)
        mag = (x.abs() / torch.where(scale > 0, scale, 1.) * 128.).floor().clamp_max(127.)
        depth = torch.full_like(x[..., 0], self.profile.bits, dtype=torch.uint8)
        if self.profile.bits == 32:
            return Packet(h, depth, scale, mag)
        lo = torch.copysign(_prefix(scale, mag, self.profile.bits), x)
        value = lo
        if self.priority is not None:
            # Stable ties use canonical instrument order. No future-day ranks.
            high = torch.copysign(_prefix(scale, mag, 8), x)
            score = self.priority(h).squeeze(-1)
            count = score.size(1)
            if count < 3:
                raise ValueError("need at least three instruments for a daily allocation")
            quota = count * self.profile.thirds // 3
            rare = max(1, count // 128)
            surprise = (x - lo).abs().amax(-1)
            outliers = surprise.argsort(dim=1, descending=True, stable=True)[:, :rare]
            detail = torch.zeros_like(score, dtype=torch.bool).scatter_(1, outliers, True)
            ranked = score.detach().masked_fill(detail, -torch.inf)
            chosen = ranked.argsort(dim=1, descending=True, stable=True)[:, :quota]
            top = torch.zeros_like(detail).scatter_(1, chosen, True)
            depth = torch.where(detail, 32, torch.where(top, 8, depth))
            cut = score.detach().gather(1, chosen[:, -1:])
            # Economically trained shadow price of switching packets. Its
            # forward contribution is exactly zero at both train and evaluation.
            prob = (score - cut).sigmoid().masked_fill(detail, 0.)
            value = torch.where(detail[..., None], x, torch.where(top[..., None], high, lo))
            value = value + (prob - prob.detach())[..., None] * (high - lo)
        return Packet(value + (h - x), depth, scale, mag)

    def group(self, q):
        """Four shareable parents. A distinct child exists only for a strong contrast."""
        signs = (q[..., :4] >= 0).long()
        parent = 2 * signs[..., 0] + signs[..., 1]
        leaf = 4 + 4 * parent + 2 * signs[..., 2] + signs[..., 3]
        split = q[..., 2:4].abs().mean(-1) > q.abs().mean(-1)
        return torch.where(split, leaf, parent)

    def decode(self, q):
        membership = (self.group(q).unsqueeze(-1) == self.codes).to(q.dtype)
        center = membership.transpose(1, 2).bmm(q) / membership.sum(1).clamp_min(1).unsqueeze(-1)
        return q + .125 * self.peer(membership.bmm(center) - q)

    def forward(self, x):
        with torch.autocast(x.device.type, enabled=False):
            h = self.source(x.float())
            return self.decode(self.pack(h).value)

    def memory(self, raw, pooled):
        # raw [batch, lookback, instruments, width]. No state crosses a fold,
        # minibatch boundary or a hole in the requested window.
        with torch.autocast(raw.device.type, enabled=False):
            last = raw[:, -1].float()
            weights = self.retention(last).softmax(-1) @ self.windows
            mixed = torch.einsum("bst,btsd->bsd", weights, raw.float())
            return pooled + (.125 * mixed).to(pooled.dtype)


def install(model, mode: str):
    if not model.factorized_sparse_projection or not model.factorized_compact_projection:
        raise ValueError("decision rate requires factorized sparse inputs")
    if mode in SPAN:
        from stockagent.models.causal_envelope import CausalEnvelope
        if len(model.temporal_blocks) or model.use_time_pos or model.use_symbol_pos:
            raise ValueError("causal envelope owns the entire temporal operation")
        # No unused date/issuer tables in a price for the deployable state.
        model.register_parameter("symbol_position", None)
        model.register_parameter("time_position", None)
        if mode in CONTROL_MODES:
            from stockagent.models.decision_control import install_control
            install_control(model, mode=mode)
            return
        model.decision_rate = CausalEnvelope(model.d_model, mode)
        if mode.startswith("jepa_"):
            from stockagent.models.market_jepa import MarketJEPA
            model.decision_rate.world = MarketJEPA(model.d_model,mode)
        return
    if model.lookback != 32:
        raise ValueError("legacy decision rate needs 32 factorized observations")
    p = PROFILES[mode]
    model.decision_rate = DecisionRate(model.d_model, mode)
    if p.rank:
        block = model.candle_encoder.joint_projection
        block.proj = FactoredWeight(block.proj, p.rank)
