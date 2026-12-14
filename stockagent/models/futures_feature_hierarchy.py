"""Condition issuer representations on native global, venue and industry information."""

from __future__ import annotations

import os
import numpy as np
import torch
from torch import nn

from stockagent.data.futures_feature_hierarchy import ARRAYS, load_arrays


def exclude_verified_hierarchy_buffers(module):
    """Check the content identity across ranks before omitting read-only source tensors."""
    import torch.distributed as dist
    from torch.nn.parallel import DistributedDataParallel

    from stockagent.models.futures_issuer_route import PreferredIssuerRoute
    from stockagent.models.futures_horizon_policy import FuturesSessionOpportunity
    from stockagent.models.futures_one_lot_value import FuturesOneLotValuePolicy
    from stockagent.models.futures_margin_price import FuturesMarginPricePolicy
    from stockagent.models.adaptive_market import AdaptiveMarketPolicy
    sources = []
    names = set()
    for prefix, child in module.named_modules():
        if isinstance(child, (FuturesFeatureHierarchy, PreferredIssuerRoute, FuturesSessionOpportunity, FuturesOneLotValuePolicy, FuturesMarginPricePolicy, AdaptiveMarketPolicy)):
            members = dict(child.named_buffers(recurse=False))
            expected = set(ARRAYS) if isinstance(child, FuturesFeatureHierarchy) else {"preferred"}
            if isinstance(child, AdaptiveMarketPolicy):
                expected = {"values", "common"} | ({"slots"} if child.futures else set())
            if isinstance(child, FuturesSessionOpportunity):
                expected = {"forecasts"}
            if isinstance(child, (FuturesOneLotValuePolicy,FuturesMarginPricePolicy)):
                expected = {"slots","values"}
            if isinstance(child, FuturesFeatureHierarchy) and child.ordered_peers:
                expected.update(("venue_order", "venue_lengths", "sector_order", "sector_lengths"))
            if set(members) != expected:
                raise RuntimeError("unexpected dated hierarchy buffer schema")
            sources.append((prefix, child.manifest_sha256, getattr(child, "ordered_peers", False),
                            getattr(child, "mode", None)))
            names.update(f"{prefix}.{key}" if prefix else key for key in members)
    ranks = [None] * dist.get_world_size()
    dist.all_gather_object(ranks, sources)
    if not sources or any(receipt != sources for receipt in ranks):
        raise ValueError("dated hierarchy source identity differs across ranks")
    mark = getattr(DistributedDataParallel, "_set_params_and_buffers_to_ignore_for_model", None)
    if mark is None:
        return set()
    existing = set(getattr(module, "_ddp_params_and_buffers_to_ignore", ()))
    mark(module, existing | names)
    return names


def _gather(values, ids):
    return values.gather(1, ids[..., None].expand(-1, -1, values.size(-1)))


def leave_one_out(values, ids, mask, groups):
    """Each observed issuer contributes once. Unknown groups and singletons have no peers."""
    present = mask & (ids > 0)
    x = values.float()
    entries = torch.cat(
        (torch.where(present[..., None], x, 0.0), present[..., None].to(x.dtype)),
        dim=-1,
    )
    totals = x.new_zeros(x.size(0), groups, x.size(-1) + 1).scatter_add(
        1, ids[..., None].expand_as(entries), entries
    )
    gathered = _gather(totals, ids)
    n = gathered[..., -1:] - 1.0
    return torch.where(
        present[..., None] & (n > 0), (gathered[..., :-1] - x) / n.clamp_min(1.0), 0.0
    )


def _peer_segments(ids, groups):
    """Stable membership order at each date. Dynamic issuer masks stay in the forward pass."""
    days, stocks = ids.shape
    dtype = np.int16 if stocks <= np.iinfo(np.int16).max else np.int32
    order = np.empty((days, stocks), dtype=dtype)
    lengths = np.empty((days, groups), dtype=dtype)
    for i, row in enumerate(ids):
        order[i] = np.argsort(row, kind="stable")
        lengths[i] = np.bincount(row, minlength=groups)
    return torch.from_numpy(order), torch.from_numpy(lengths)


def _ordered_peer_mean(values, ids, mask, order, lengths):
    active = mask & (ids > 0)
    x = values.float()
    entries = torch.cat((torch.where(active[..., None], x, 0.), active[..., None].to(x.dtype)), dim=-1)
    totals = torch.segment_reduce(_gather(entries, order), "sum", lengths=lengths, axis=1, unsafe=True)
    by_issuer = _gather(totals, ids)
    peers = by_issuer[..., -1:] - 1.
    return torch.where(active[..., None] & (peers > 0), (by_issuer[..., :-1] - x) / peers.clamp_min(1.), 0.)


class _OrderedPeerMean(torch.autograd.Function):
    @staticmethod
    def forward(ctx, values, ids, mask, order, lengths):
        ctx.save_for_backward(ids, mask, order, lengths)
        ctx.input_dtype = values.dtype
        return _ordered_peer_mean(values, ids, mask, order, lengths)

    @staticmethod
    def backward(ctx, upstream):
        # Within an observed group the off-diagonal coefficient is 1/(n-1)
        # in both directions. Applying the same operator is its exact VJP.
        result = _ordered_peer_mean(upstream, *ctx.saved_tensors)
        return result.to(ctx.input_dtype), None, None, None, None


class FuturesFeatureHierarchy(nn.Module):
    def __init__(self, d_model, mode, manifest_path, manifest_sha256, stock_count, *, initial_gain=0.0):
        super().__init__()
        data = load_arrays(manifest_path, manifest_sha256, stock_count)
        self.manifest_sha256 = manifest_sha256
        self.mode = mode
        self.project_per_stock = (
            os.environ.get("STOCKAGENT_HIERARCHY_PROJECT_PER_STOCK") == "1"
        )
        for name, array in data.items():
            self.register_buffer(name, torch.from_numpy(array), persistent=False)
        self.ordered_peers = mode != "flat" and os.environ.get("STOCKAGENT_ORDERED_PEER_REDUCTION") == "1"
        if self.ordered_peers:
            venue = data["venue_ids"]
            hard = data["official_ids"]
            if mode == "permuted":
                sector = data["permuted_ids"]
            elif mode == "official_only":
                sector = hard
            else:
                sector = np.where(hard > 0, hard, data["exposure_ids"])
            venues, sectors = data["venue_values"].shape[1], data["sector_values"].shape[1]
            key = np.where((venue > 0) & (sector > 0), venue.astype(np.int32) * sectors + sector, 0)
            for name, ids, groups in (("venue",venue,venues), ("sector",key,venues*sectors)):
                order, lengths = _peer_segments(ids, groups)
                self.register_buffer(name+"_order", order, persistent=False)
                self.register_buffer(name+"_lengths", lengths, persistent=False)
        rank = min(8, d_model)
        self.global_encoder = nn.Linear(
            data["global_values"].shape[-1], rank, bias=False
        )
        self.tw_encoder = nn.Linear(data["taiwan_values"].shape[-1], rank, bias=False)
        self.calendar_encoder = nn.Linear(data["calendar"].shape[-1], rank, bias=False)
        self.venue_encoder = nn.Linear(data["venue_values"].shape[-1], rank, bias=False)
        self.sector_encoder = nn.Linear(
            data["sector_values"].shape[-1], rank, bias=False
        )
        self.venue_embedding = nn.Embedding(
            data["venue_values"].shape[1], rank, padding_idx=0
        )
        self.sector_embedding = nn.Embedding(
            data["sector_values"].shape[1], rank, padding_idx=0
        )
        self.link_type = nn.Embedding(3, rank, padding_idx=0)
        self.issuer = nn.Linear(d_model, rank, bias=False)
        self.market_peers = nn.Linear(rank, rank, bias=False)
        self.sector_peers = nn.Linear(rank, rank, bias=False)
        self.output = nn.Linear(rank, d_model, bias=False)
        if initial_gain:
            weight = torch.empty_like(self.output.weight, dtype=torch.float32)
            nn.init.orthogonal_(weight, gain=initial_gain)
            with torch.no_grad():
                self.output.weight.copy_(weight)
        else:
            nn.init.zeros_(self.output.weight)

    def forward(self, stock, mask, rows):
        if (
            rows.ndim != 1
            or rows.shape[0] != stock.shape[0]
            or stock.shape[1] != self.venue_ids.shape[1]
        ):
            raise ValueError(
                "hierarchy needs one enrolled decision row per complete stock axis"
            )
        venue = self.venue_ids.index_select(0, rows).long()
        hard = self.official_ids.index_select(0, rows)
        if self.mode == "permuted":
            sector = self.permuted_ids.index_select(0, rows)
        elif self.mode == "official_only":
            sector = hard
        else:
            sector = torch.where(
                hard > 0, hard, self.exposure_ids.index_select(0, rows)
            )
        quality = (sector > 0).long() + (hard > 0).long()
        sector = sector.long()

        def select(buf):
            return buf.index_select(0, rows).to(dtype=self.issuer.weight.dtype)

        global_values = select(self.global_values)
        tw = select(self.taiwan_values)
        cal = select(self.calendar)
        if self.mode == "no_calendar":
            cal = torch.zeros_like(cal)
        market = select(self.venue_values)
        industry = select(self.sector_values)
        if self.project_per_stock:
            # Numerical/throughput reference with identical weights and data.
            def broadcast(x):
                return x[:, None, :].expand(-1, stock.shape[1], -1)

            shared = (
                self.global_encoder(broadcast(global_values))
                + self.tw_encoder(broadcast(tw))
                + self.calendar_encoder(broadcast(cal))
            )
            market = self.venue_encoder(_gather(market, venue))
            industry = self.sector_encoder(_gather(industry, sector))
        else:
            shared = (
                self.global_encoder(global_values)
                + self.tw_encoder(tw)
                + self.calendar_encoder(cal)
            )[:, None, :]
            market = _gather(self.venue_encoder(market), venue)
            industry = _gather(self.sector_encoder(industry), sector)
        context = torch.tanh(
            shared
            + market
            + industry
            + self.venue_embedding(venue)
            + self.sector_embedding(sector)
            + self.link_type(quality)
        )
        local = torch.tanh(self.issuer(stock))
        if self.mode == "flat":
            vpeer = speer = torch.zeros_like(local)
        else:
            # Sector peer groups have venue-local membership; sector price indexes
            # themselves retain their actual TWSE source and are not OTC returns.
            key = torch.where(
                (sector > 0) & (venue > 0),
                venue * self.sector_values.shape[1] + sector,
                0,
            )
            if self.ordered_peers:
                vpeer = _OrderedPeerMean.apply(local, venue, mask, self.venue_order[rows].long(),
                                               self.venue_lengths[rows].long()).to(local.dtype)
                speer = _OrderedPeerMean.apply(local, key, mask, self.sector_order[rows].long(),
                                               self.sector_lengths[rows].long()).to(local.dtype)
            else:
                vpeer = leave_one_out(local, venue, mask, self.venue_values.shape[1]).to(local.dtype)
                speer = leave_one_out(local, key, mask,
                                      self.venue_values.shape[1]*self.sector_values.shape[1]).to(local.dtype)
        hidden = (
            local * (1.0 + context)
            + context
            + self.market_peers(vpeer)
            + self.sector_peers(speer)
        )
        return stock + torch.where(
            mask[..., None], self.output(torch.tanh(hidden)).to(stock.dtype), 0.0
        )
