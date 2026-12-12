"""Choose signed margin allocations using one shadow price and an outside cash option."""
import torch
from torch import nn

from stockagent.data.futures_margin_price import load_margin_basis


def margin_demand(edge, risk, cost, first_lot, visible, risk_price):
    """Maximize a separable quadratic net edge with one L1 margin constraint.

    The half-lot variance charge is the difference between zero and one contract
    in the local quadratic log-growth approximation. The final integer quantity
    belongs to the chronological account. Only active-set membership is detached.
    """
    variance_price = risk_price * risk.square().clamp_min(1.e-8)
    surplus = edge.abs() - cost - .5 * variance_price * first_lot
    # Double precision avoids subtractive loss near a nearly tied funding cutoff.
    surplus = torch.where(visible,surplus,0.).double()
    inverse = torch.where(visible,variance_price.reciprocal(),0.).double()
    with torch.no_grad():
        ordered, order = surplus.sort(dim=-1, descending=True)
        h = inverse.gather(-1,order)
        prices = ((ordered*h).cumsum(-1)-1.) / h.cumsum(-1).clamp_min(1.e-30)
        cutoff = prices.amax(-1,keepdim=True).clamp_min(0.)
        active = visible & (surplus>cutoff)
    h = inverse * active
    price = ((surplus*h).sum(-1,keepdim=True)-1.) / h.sum(-1,keepdim=True).clamp_min(1.e-30)
    weight = (surplus-price.clamp_min(0.)).clamp_min(0.)*h
    return edge.sign()*weight.to(edge.dtype)


class FuturesMarginPricePolicy(nn.Module):
    portfolio_output_mode = "projection_l1"
    return_aux = False

    def __init__(self,path,digest,slot_count):
        super().__init__()
        slots, values = load_margin_basis(path,digest,slot_count)
        self.slot_count = slot_count
        self.manifest_sha256 = digest
        self.register_buffer("slots",torch.from_numpy(slots),persistent=False)
        self.register_buffer("values",torch.from_numpy(values),persistent=False)
        self.signal_weights = nn.Parameter(torch.tensor([.5,.5,0.,0.]))
        self.log_risk_price = nn.Parameter(torch.zeros(()))

    def forward(self,x,mask=None,temperature=None,return_aux=None,symbol_indices=None,return_scores=False,
                portfolio_context=None,**unused):
        if portfolio_context is None or "hierarchy_row" not in portfolio_context:
            raise ValueError("margin-price policy needs the bound decision date")
        rows = portfolio_context["hierarchy_row"].reshape(-1).long()
        visible = portfolio_context["candidate_mask"].bool()
        if visible.shape!=(rows.shape[0],self.slot_count):
            raise ValueError("margin-price portfolio mask must match the action axis")
        slots = self.slots.index_select(0,rows).long()
        basis = self.values.index_select(0,rows)
        risk,cost,lot,probability = basis[...,4:].unbind(-1)
        permitted = (slots<self.slot_count) & visible.gather(1,slots.clamp_max(self.slot_count-1)) & (risk>0) & (lot>0)
        edge = (basis[...,:4]*self.signal_weights.float()).sum(-1)*probability
        weights = margin_demand(edge,risk,probability*cost,lot,permitted,self.log_risk_price.clamp(-12.,12.).exp())
        # Padding has zero weight and a distinct destination beyond the execution universe.
        full = weights.new_zeros((len(rows),self.slot_count+1)).scatter(1,slots,weights)[:,:self.slot_count]
        packet = torch.stack((full,visible.to(full.dtype)),-1)
        if return_scores:return packet,full.masked_fill(~visible,-1.e4)
        if return_aux:return packet,dict(futures_actions=full,futures_candidate_mask=visible,futures_action_scores=full)
        return packet

    forward_from_panel_slab = forward
