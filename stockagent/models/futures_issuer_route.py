"""Device-resident dated issuer route for an immutable, source-pinned decision panel."""
import torch
from torch import nn

from stockagent.data.tw_futures_issuer_route import load_preferred_slots


class PreferredIssuerRoute(nn.Module):
    def __init__(self, path, digest, stocks, slots):
        super().__init__()
        preferred = load_preferred_slots(path, digest, stocks=stocks, slots=slots)
        self.manifest_sha256 = digest
        self.register_buffer("preferred", torch.from_numpy(preferred), persistent=False)

    def forward(self, rows):
        return self.preferred.index_select(0, rows)
