"""Causal state, shared risk, and a small differentiable trading controller.

Only the dated integer executor may choose lots/contracts or charge costs.
The two planning targets are learned from portfolio utility, never from future
features. The second target is a continuation preference, not a future order.
"""
from __future__ import annotations

import math

import torch
from torch import nn
from torch.nn import functional as F

from stockagent.data.tw_futures_decision_clock import OPENING_REFERENCE_FEATURES
from stockagent.data.tw_futures_portfolio_daily import FUTURES_MODEL_FEATURE_COLUMNS
from stockagent.data.tw_stock_context_futures_portfolio import TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS
from stockagent.models.causal_envelope import CausalEnvelope

CONTRACT = dict(abi="state_control_v1", state="causal_1_2_4_8_16_inception_affine",
                risk="one_factor_sherman_morrison", budget="entropy_then_prox_box",
                cash_steps=1, futures_steps=2, account="pre_gap_locked_im_v6",
                stock_link="prior_valid_issuer_no_slot_id", width_units="margin_or_cash",
                checkpoint="retain_sparse_affine_replay_dense_mix_v1")
NATIVE = len(FUTURES_MODEL_FEATURE_COLUMNS)
MARGIN = len(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS)
RISK_CONTRACT = dict(abi="state_rms_reachable_v2", gross_rms_budget=.02, floor=.005,
                     unobserved=.10, tilt=.5, units="prior_log_rms_per_margin",
                     pressure="eligible_prior_mean_tanh_v1")
DIRECTIONS = {"state_risk": 0, "state_trend": 1, "state_reversal": -1}
COMPOSITION = dict(abi="state_compose_v2", components=["mean", "residual", "interaction", "zero_target"],
                   router="per_instrument_softmax_shared_across_horizons", allocation="single_account_prox",
                   normalization="eligible_conditional_rms_before_abstention", rms_floor=.05)


def control_contract(mode):
    if mode == "state_compose":
        return dict(CONTRACT, **COMPOSITION)
    if mode == "state_control":
        return dict(CONTRACT)
    return dict(CONTRACT, allocation={**RISK_CONTRACT, "direction": DIRECTIONS[mode]})


def compose_signals(values, logits, mask):
    """Mix signed proposals before the one risk and inventory solve.

    The first and second halves are separate learned coordinates. Only today's
    eligible instruments enter a reduction. A zero target can reduce existing
    exposure, so it is deliberately distinct from a hold instruction.
    """
    valid = mask.unsqueeze(-1)
    z = values.masked_fill(~valid, 0.)
    mean = z.sum(1, keepdim=True) / valid.sum(1, keepdim=True).clamp_min(1)
    level, regime = mean.chunk(2, dim=-1)
    relative, sensitivity = (z - mean).chunk(2, dim=-1)
    weights = logits.masked_fill(~valid, 0.).softmax(-1)
    mixed = (weights[..., :1] * level + weights[..., 1:2] * relative
             + weights[..., 2:3] * sensitivity * regime.tanh())
    # Solve for direction on the active simplex first. Scaling a mixture
    # containing the zero vote would cancel the learned decision to abstain.
    active = weights[..., :3].sum(-1, keepdim=True)
    conditional = mixed.masked_fill(~valid, 0.) / active.clamp_min(1.e-7)
    energy = conditional.square().sum(1, keepdim=True) / valid.sum(1, keepdim=True).clamp_min(1)
    return active * (conditional * torch.rsqrt(energy + COMPOSITION["rms_floor"]**2)).tanh()


def risk_limits(shares, center, band, budget, features, mask, direction):
    """Limit reachable weights before the inventory solve using prior data only.

    For any previous inventory, sum(cap * prior RMS / initial margin ratio)
    is at most 2%. This bounds the requested one-RMS shock on the free book,
    not realized gap losses, frozen inventory or execution slippage.
    """
    terms = features[..., MARGIN+1:MARGIN+5].float().masked_fill(~mask[..., None], 0.)
    ratio, _, rms, fraction = terms.unbind(-1)
    valid = mask & (ratio > 0.)
    measured = valid & (rms > 0.) & (fraction > 0.)
    sigma = torch.where(measured, rms.clamp_min(RISK_CONTRACT["floor"]), RISK_CONTRACT["unobserved"])
    weights = shares.masked_fill(~valid, 0.)
    if direction:
        change = features[..., 1].float().masked_fill(~measured, 0.)
        pressure = (change / sigma).tanh().sum(1, keepdim=True) / measured.sum(1, keepdim=True).clamp_min(1)
        weights = weights * (1. + direction * RISK_CONTRACT["tilt"] * pressure * center.tanh())
        weights = weights / weights.sum(1, keepdim=True).clamp_min(1.e-8)
    # A projection onto [center-band, center+band] intersected with a box
    # cannot request more than min(1, |center| + band) of its allocation.
    # Bounding the entire box first charges unused capacity twice.
    reachable = (center.abs() + band).clamp_max(1.)
    raw = weights * budget
    unit_risk = sigma / ratio.masked_fill(~valid, 1.)
    shock = (raw * reachable * unit_risk).sum(1, keepdim=True)
    limit = RISK_CONTRACT["gross_rms_budget"]
    allocated = raw * (limit / shock.clamp_min(limit))
    return allocated * reachable, center * allocated, band * allocated


def risk_targets(signal, exposure, mask):
    """(I + b b')^-1 signal over eligible assets in O(S), for both horizons."""
    b = exposure.masked_fill(~mask, 0.).unsqueeze(-1)
    x = signal.masked_fill(~mask.unsqueeze(-1), 0.)
    common = (b * x).sum(1, keepdim=True) / (1. + b.square().sum(1, keepdim=True))
    return x - b * common


def plan(near, continuation, inertia, friction):
    """Eliminate u in .5(w-a)^2 + .5(u-b)^2 + k/2 (u-w)^2 + c|w-h|.

    eta=k/(1+k). The first-step box and inventory h are applied by the ledger.
    """
    eta = inertia / (1. + inertia)
    return (near + eta * continuation) / (1. + eta), friction / (1. + eta)


def rebalance(center, band, held, cap):
    """Exact interval prox. Inside the no-trade region return held bit-for-bit."""
    return torch.clamp(torch.clamp(held, min=center-band, max=center+band), min=-cap, max=cap)


def resolve_control(row, quantities, nav, alive, advance, previous_marks=None, *, detach_state=True):
    """Account resolution before the opening gap. The caller owns exact/shadow state."""
    quantity = (quantities.detach() if detach_state else quantities).float()
    equity = (nav.detach() if detach_state else nav).float().clamp_min(1.e-12)
    _, eligible, im, cap, center, band = row.float().unbind(-1)
    valid = eligible > .5
    if previous_marks is not None:
        previous_im = previous_marks[:, 1].detach().float().nan_to_num().clamp_min(0.)
        im = torch.where(im > 0, im, previous_im)
    held = quantity * im.detach() / equity
    # Held contracts outside today's decision set still tie up capital.
    locked = held.abs().masked_fill(valid, 0.).sum()
    free = (1. - locked).clamp(0., 1.)
    w = rebalance(center * free, band * free, held, cap * free)
    return torch.where(valid & alive & advance, w, 0.)


class StateEncoder(CausalEnvelope):
    """Reuse the prefix reader and learned time mixing only. No ATG codec."""
    def __init__(self, width):
        super().__init__(width, "state_control")
        del self.peer, self.pair

    def source(self, x):
        return x

    def decode(self, q):
        return q


class DecisionControl(nn.Module):
    """A shared stock state and a dated, permutation-equivariant contract readout."""
    def __init__(self, width, *, futures, references=False, mode="state_control"):
        super().__init__()
        if mode not in ("state_control", "state_compose") and (not futures or mode not in DIRECTIONS):
            raise ValueError("risk allocation requires the futures controller")
        self.allocation = mode
        self.futures = futures
        self.extra = len(OPENING_REFERENCE_FEATURES) if references else 0
        self.context = nn.Linear(width, width, bias=False)
        self.budget = nn.Linear(width, 1)
        if futures:
            # prior market fields except product ID, log margin terms, RMS, fraction, references
            self.contract = nn.Linear(NATIVE-1+5+self.extra, width, bias=False)
        outputs = 6 if futures else 4
        if mode == "state_compose":
            # Cash uses three planning outputs, futures four including inertia.
            outputs = 12 if futures else 9
        self.readout = nn.Sequential(nn.LayerNorm(width), nn.Linear(width, width),
                                     nn.SiLU(), nn.Linear(width, outputs))
        with torch.no_grad():
            self.budget.bias.fill_(-math.log(3.) if futures else math.log(4.))

    def _contracts(self, x, mask, context):
        features = context["candidate_features"].float()
        valid = context["candidate_mask"].bool()
        if (features.shape != (*valid.shape, MARGIN+5+self.extra) or valid.ndim != 2
                or features.shape[0] != x.shape[0]):
            raise ValueError("state control requires the exact prior-margin candidate schema")
        features = features.masked_fill(~valid[..., None], 0.)
        idx = features[..., NATIVE].round().long()
        safe = idx.clamp(0, x.shape[1]-1)
        linked = (idx >= 0) & (idx < x.shape[1]) & mask.gather(1, safe)
        stock = x.gather(1, safe[..., None].expand(-1,-1,x.shape[-1]))
        stock = stock.masked_fill(~linked[..., None], 0.)
        im, ratio, maintenance, rms, fraction = features[..., MARGIN:MARGIN+5].unbind(-1)
        valid = valid & (im > 0.) & (ratio > 0.)
        notional = im / ratio.clamp_min(1.e-8)
        # The canonical cash requirement includes both sides of known costs.
        roundtrip = (features[..., MARGIN-1] - notional).clamp_min(0.)
        cost = .5 * roundtrip / im.clamp_min(1.)
        scalars = torch.stack(((im/1.e5).log1p(), ratio, maintenance, rms*100., fraction), -1)
        fields = torch.cat((features[..., 1:NATIVE], scalars, features[..., MARGIN+5:]), -1)
        state = stock + self.contract(fields.asinh())
        return state, valid, im.detach(), cost.detach()

    def forward(self, x, mask, context, *, temperature=None, return_aux=False):
        with torch.autocast(x.device.type, enabled=False):
            x = x.float().masked_fill(~mask[..., None], 0.)
            market = x.sum(1) / mask.sum(1, keepdim=True).clamp_min(1)
            if self.futures:
                x, mask, im, cost = self._contracts(x, mask, context)
            raw = self.readout(x + self.context(market)[:, None])
            if self.allocation == "state_compose":
                signals = compose_signals(raw[..., 4 if self.futures else 3:-4], raw[..., -4:], mask)
                if self.futures:
                    strength, loading, bias, width = raw[..., :4].unbind(-1)
                else:
                    loading, bias, width = raw[..., :3].unbind(-1)
            else:
                strength, loading, bias, width = raw[..., :4].unbind(-1)
                signals = raw[..., 4:6] if self.futures else strength.unsqueeze(-1)
            # One latent common risk. Separate signal direction and concentration.
            scale = 1. if temperature is None else temperature
            target = risk_targets(signals, loading, mask) / scale
            # Entropy-regularized capital shares, followed by independent box
            # solves. Keeping score reductions in FP32 also handles empty days.
            priority = bias + strength.abs() if self.futures else bias + target[..., 0].abs()
            n = mask.sum(1, keepdim=True).clamp_min(1)
            p = priority.masked_fill(~mask, 0.)
            p = (p - p.sum(1, keepdim=True) / n).masked_fill(~mask, 0.)
            p = p * torch.rsqrt(p.square().sum(1, keepdim=True) / n + 1.e-4)
            shares = (2. * p).clamp(-9., 9.).masked_fill(~mask, -1.e9).softmax(1)
            budget = self.budget(market).sigmoid()
            if self.futures:
                # Friction is a prior planning preference. Fees are debited only
                # by the ledger. It and inertia use no realized fill information.
                center, band = plan(target[..., 0], target[..., 1],
                                    F.softplus(strength), F.softplus(width) * cost * 10.)
                if self.allocation in ("state_control", "state_compose"):
                    cap = shares.masked_fill(~mask, 0.) * budget
                    center, band = center * cap, band * cap
                else:
                    cap, center, band = risk_limits(shares, center, band, budget,
                                                    context["candidate_features"], mask,
                                                    DIRECTIONS[self.allocation])
                flat = rebalance(center, band, torch.zeros_like(cap), cap)
                result = torch.stack((flat,mask.float(),im,cap,center,band), -1)
            else:
                cap = shares.masked_fill(~mask, 0.) * budget
                center = target[..., 0] * cap
                # Learned round-trip hurdle, independent of the actual fee debit.
                result = rebalance(center, .05 * F.softplus(width) * cap, torch.zeros_like(cap), cap)
            return (result, {}) if return_aux else result


def install_control(model, *, mode="state_control"):
    """Keep the input and sparse projection ABI, remove unused trainable heads."""
    futures = hasattr(model, "futures_slot_count")
    model.decision_rate = StateEncoder(model.d_model)
    for name in ("latent_queries", "market_queries", "futures_joint_market_queries"):
        if name in model._parameters:
            model.register_parameter(name, None)
    for name in ("latent_blocks", "market_blocks", "stock_read_latent_blocks",
                 "stock_read_market_blocks", "output_norm", "stock_market_gate",
                 "stock_market_norm", "score_head", "futures_margin_encoder",
                 "futures_continuous_encoder", "futures_product_embedding", "futures_slot_embedding",
                 "futures_underlying_norm", "futures_underlying_projection", "futures_underlying_gate",
                 "futures_joint_norm", "futures_market_attention", "futures_read_attention",
                 "futures_post_norm", "futures_ffn", "futures_action_head",
                 "futures_account_response_head", "futures_opening_reference_encoder"):
        if name in model._modules:
            setattr(model, name, None)
    model.decision_control = DecisionControl(model.d_model, futures=futures, mode=mode,
        references=bool(getattr(model, "futures_opening_reference_feature", False)))
