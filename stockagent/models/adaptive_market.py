"""Shared history-only information selection for cash and dated futures."""
from pathlib import Path
import numpy as np
import torch
from torch import nn

from downloader.artifact_io import sha256_file
from stockagent.data.adaptive_market import checked_source, load_arrays
from stockagent.models.normalization import masked_l1_projection_weights


class AdaptiveMarketPolicy(nn.Module):
    """Compete local, peer and time-scale information before the exact account.

    The long-lived tables are immutable. Row addresses are never model inputs.
    Cash and derivatives use the same actor; only the causal slot join, action
    packet, and capital convention differ.
    """
    portfolio_output_mode = "projection_l1"
    return_aux = False

    def __init__(self, path, digest, stocks, width, *, futures):
        super().__init__()
        m, dates = checked_source(path, digest)
        self.manifest_sha256 = digest
        self.futures = futures
        self.num_symbols = stocks
        self.slot_count = m["slot_count"]
        self.n_scales = len(m["horizons"])
        if futures != (m["execution"] == "tw_stock_context_futures_portfolio"):
            raise ValueError("adaptive execution mode differs from source")
        for key, arr in zip(("values", "common"), load_arrays(path, digest, stocks), strict=True):
            self.register_buffer(key, torch.from_numpy(arr), persistent=False)
        if futures:
            source = Path(path).parent / (m["clock"] + "-lanes.npy")
            if sha256_file(source) != m["lanes"]["sha256"]:
                raise ValueError("adaptive slot digest differs")
            lanes = np.load(source, allow_pickle=False)
            if (lanes.dtype != np.int16 or list(lanes.shape) != m["lanes"]["shape"]
                    or len(lanes) != len(dates) or lanes.min() < 0 or lanes.max() > self.slot_count
                    or (np.diff(lanes, axis=1)[lanes[:, 1:] != self.slot_count] <= 0).any()):
                raise ValueError("invalid adaptive slot order")
            self.register_buffer("slots", torch.from_numpy(lanes.astype(np.int32)), persistent=False)
            self.first_row = int(m["first_row"])
        # No absolute stock ID, product code, industry or position in a sorted
        # universe is used by these maps. Output width follows the data bank.
        self.encode = nn.Sequential(nn.Linear(40, width), nn.SiLU())
        self.selector = nn.Linear(width, self.n_scales + 3)
        self.signal = nn.Sequential(nn.Linear(width + 4, width), nn.SiLU(), nn.Linear(width, 1))
        self.direct = nn.Parameter(torch.tensor([0.08, -0.08, 0.0, 0.0]))
        self.exposure = nn.Linear(width, 1)
        nn.init.zeros_(self.exposure.weight)
        nn.init.zeros_(self.exposure.bias)

    def _policy(self, last, mask, symbol_indices, context, return_aux, return_scores):
        if symbol_indices is not None:
            raise ValueError("adaptive policy needs the full declared symbol axis")
        if self.futures:
            if context is None or "hierarchy_row" not in context:
                raise ValueError("dated native futures calendar index required")
            rows = context["hierarchy_row"].reshape(-1).long() + self.first_row
            visible = context["candidate_mask"].bool()
            lanes = self.slots.index_select(0, rows).long()
            safe = lanes.clamp_max(self.slot_count - 1)
            allowed = (lanes < self.slot_count) & visible.gather(1, safe)
            raw = context["candidate_features"]
            prior = raw.gather(1, safe.unsqueeze(-1).expand(-1, -1, raw.size(-1))).float()
            idx = prior[..., 18].long()
            linked = (idx >= 0) & (idx < self.num_symbols) & allowed
            flat = rows[:, None] * self.num_symbols + idx.clamp(0, self.num_symbols - 1)
            features = self.values.flatten(0, 1).index_select(0, flat.flatten()).view(
                *flat.shape, self.values.size(-1))
            features = torch.where(linked[..., None], features, 0.)
            # Product codes, industry flags, tradeability outcomes, fills and
            # future marks are deliberately absent from the scoring network.
            ctx = torch.stack((prior[..., 1]*32, prior[..., 2]/10, prior[..., 3],
                               prior[..., 4]/10, prior[..., 5]/10, prior[..., 7]*50,
                               prior[..., 8]/5, prior[..., 9], prior[..., 10], prior[..., 11],
                               torch.log1p(prior[..., 21].clamp_min(0))/16, prior[..., 23]), -1)
            ctx = torch.where(allowed[..., None], ctx, 0.)
        else:
            if last is None or mask is None:
                raise ValueError("cash panel addresses and eligibility mask required")
            rows = last[:, 0, 0].long()*128 + last[:, 0, 1].long()
            features = self.values.index_select(0, rows)
            allowed = mask.bool()
            gap = last[..., 2].float() if last.size(-1) == 3 else torch.zeros_like(features[..., 0])
            ctx = torch.cat((gap.unsqueeze(-1)*32, features.new_zeros((*gap.shape, 11))), -1)
        count = allowed.float().sum(1, keepdim=True).clamp_min(1.)
        # All normalization uses predecision observations of this row only.
        px = features[..., 0] * 32
        peer = features[..., 16] * 32
        common = self.common.index_select(0, rows)[:, None, :].expand(-1, features.size(1), -1)
        raw = torch.cat((features[..., :19], common, ctx, (px - peer).unsqueeze(-1)), -1)
        u = self.encode(torch.asinh(raw))
        gate = self.selector(u).float()
        mix = gate[..., :self.n_scales].softmax(-1)
        history = (mix * features[..., 19:]).sum(-1)
        retain, local, regime = gate[..., self.n_scales:].sigmoid().unbind(-1)
        collective = (allowed * px).sum(1, keepdim=True) / count
        center = collective + local*(peer - collective)
        residual = retain*(px - center)
        temporal = history * regime
        details = torch.stack((residual, ctx[..., 0], temporal, center*residual*temporal), dim=-1)
        score = self.signal(torch.cat((u, details), -1)).squeeze(-1).float() + (details*self.direct).sum(-1)
        score = torch.where(allowed, score, 0.)
        # No mechanical long or short leg. Suppress the common component only
        # to the extent learned by the model; cash survives the L1 projection.
        level = score.sum(1, keepdim=True)/count
        logits = score - (1. - regime)*level
        weights = masked_l1_projection_weights(logits, allowed, long_only=False, radius=1.)
        state = (u.float()*allowed[..., None]).sum(1)/count
        budget = (2.*self.exposure(state).float().sigmoid()).clamp_max(1.)
        weights = weights*budget
        if self.futures:
            # Same quarter-margin budget as session_opportunity. Training and
            # replay both send physical requests to the canonical account.
            full = weights.new_zeros((len(rows), self.slot_count+1))
            # Padding maps to a sentinel never included in the loss.
            weights = full.scatter(1, lanes, weights*0.25)[:, :self.slot_count]
            score = full.scatter(1, lanes, score)[:, :self.slot_count]
            result = torch.stack((weights, visible.float()), -1)
        else:
            visible = allowed
            result = weights
        if return_scores:
            return result, score.masked_fill(~visible, -1.e4)
        if return_aux:
            return result, (dict(futures_actions=weights, futures_candidate_mask=visible,
                                futures_action_scores=score) if self.futures else dict(scores=score))
        return result

    def forward(self, x, mask=None, temperature=None, return_aux=None, symbol_indices=None,
                return_scores=False, portfolio_context=None, **kwargs):
        return self._policy(None if self.futures else x[:, -1], mask, symbol_indices,
                            portfolio_context, return_aux, return_scores)

    def forward_from_panel_slab(self, feature_slab, mask=None, temperature=None, return_aux=None,
                                symbol_indices=None, return_scores=False, portfolio_context=None, **kwargs):
        return self._policy(None if self.futures else feature_slab[-mask.shape[0]:], mask,
                            symbol_indices, portfolio_context, return_aux, return_scores)
