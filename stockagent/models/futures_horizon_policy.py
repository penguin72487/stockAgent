"""Forecast two economic components of one executable decision-to-decision trade."""

import torch
from torch import nn

from stockagent.data.tw_futures_horizon import load_values


class SessionReturnForecaster(nn.Module):
    def __init__(self, features):
        super().__init__()
        self.encoder = nn.Sequential(nn.Linear(features, 48), nn.SiLU(),
                                     nn.Linear(48, 32), nn.SiLU(), nn.Linear(32, 4))

    def forward(self, x):
        params = self.encoder(x)
        return torch.cat((params[..., :2], 0.05 + nn.functional.softplus(params[..., 2:])), dim=-1)


class FuturesSessionOpportunity(nn.Module):
    def __init__(self, width, slots, path, digest):
        super().__init__()
        self.manifest_sha256 = digest
        self.register_buffer("forecasts", torch.from_numpy(load_values(path, digest, slots)), persistent=False)
        self.reliability = nn.Linear(width, 2)
        nn.init.zeros_(self.reliability.weight)
        nn.init.zeros_(self.reliability.bias)

    def forward(self, token, residual, row, visible, roundtrip_cost_fraction):
        # The account still holds one position across both horizons. The split
        # lets the encoder discount an unreliable component independently.
        values = self.forecasts.index_select(0, row.reshape(-1).long()).float()
        supported = (values[..., 2:] > 0).all(dim=-1)
        confidence = torch.sigmoid(self.reliability(token).float())
        # Before an auxiliary forecast exists, the causal stock/futures model
        # can still trade. One percentage point is its fee coordinate unit.
        risk = torch.where(supported, values[..., 2:].sum(dim=-1).clamp_min(0.10), 1.)
        expectation = (confidence * values[..., :2]).sum(dim=-1).masked_fill(~supported, 0.)
        edge = expectation / risk
        edge = edge + 0.5 * torch.tanh(residual)
        hurdle = (100.0 * roundtrip_cost_fraction / risk).clamp(0.0, 10.0)
        # Smooth near zero so a low-confidence book can learn a direction.
        net = edge * torch.sigmoid(8.0 * (edge.abs() - hurdle))
        net = net.masked_fill(~visible, 0.0)
        # L1 may normalize a very weak book. Keep a differentiable cash option.
        strength = net.abs().amax(dim=-1, keepdim=True)
        return net, strength / (0.25 + strength)
