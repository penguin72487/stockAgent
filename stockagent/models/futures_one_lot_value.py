"""Buy, sell or keep cash on the native exchange contract set."""
import torch
from torch import nn

from stockagent.data.futures_one_lot_value import NATIVE_WIDTH,FORECAST_WIDTH,load_source


class OneLotForecaster(nn.Module):
    def __init__(self):
        super().__init__()
        self.net=nn.Sequential(nn.Linear(NATIVE_WIDTH,48),nn.SiLU(),nn.Linear(48,32),nn.SiLU(),nn.Linear(32,8))

    def forward(self,x):
        raw=self.net(x)
        return raw[:,:4],raw[:,4:6],.25+nn.functional.softplus(raw[:,6:])


class FuturesOneLotValuePolicy(nn.Module):
    def __init__(self,width,path,sha,slot_count):
        super().__init__()
        arrays=load_source(path,sha)
        self.manifest_sha256=sha;self.slot_count=slot_count
        self.register_buffer("slots",torch.from_numpy(arrays["slots"]),persistent=False)
        self.register_buffer("values",torch.from_numpy(arrays["values"]),persistent=False)
        self.local=nn.Sequential(nn.Linear(NATIVE_WIDTH,width),nn.SiLU(),nn.Linear(width,width),nn.SiLU())
        self.side=nn.Linear(width,2)
        self.market=nn.Linear(width,3)
        nn.init.normal_(self.side.weight,std=.025);nn.init.zeros_(self.side.bias)
        nn.init.zeros_(self.market.weight);nn.init.zeros_(self.market.bias)
        self.return_aux=False
        self.portfolio_output_mode="projection_l1"

    def forward(self,x,mask=None,temperature=None,return_aux=None,symbol_indices=None,return_scores=False,
                portfolio_context=None,**unused):
        if portfolio_context is None or "hierarchy_row" not in portfolio_context:
            raise ValueError("one-lot policy needs a bound decision date")
        rows=portfolio_context["hierarchy_row"].reshape(-1).long()
        slot=self.slots.index_select(0,rows).long()
        data=self.values.index_select(0,rows).float()
        visible=portfolio_context["candidate_mask"].bool()
        if visible.ndim!=2 or visible.shape[1]!=self.slot_count:raise ValueError("invalid futures action-axis")
        live=(slot<self.slot_count)&visible.gather(1,slot.clamp_max(self.slot_count-1))
        z=self.local(data[...,:NATIVE_WIDTH])
        count=live.sum(-1,keepdim=True).clamp_min(1)
        regime=self.market((z*live[...,None]).sum(1)/count).float()
        fore=data[...,NATIVE_WIDTH:]
        # Both sides use returns per unit of prior initial margin. A pending
        # exit costs risk capacity; its unobserved cash P&L is never set to zero.
        enter,exit_prob=fore[...,:2],fore[...,2:4]
        unit=fore[...,4:6]/fore[...,6:8].clamp_min(.25)
        risk_price=torch.sigmoid(regime[:,1:2])[:,None,:]
        edge=enter*(exit_prob*unit.clamp(-5,5)-(1.-exit_prob)*risk_price)*fore[...,8:9]
        value=edge+.5*torch.tanh(self.side(z).float())
        value=value.masked_fill(~live[...,None],0.)
        scale=(.01+value.square().sum((1,2))/(2*count.squeeze(1))).sqrt()
        sharpness=1.0+4.0*torch.sigmoid(regime[:,0])
        # Each day's prior mass is split equally between cash and all orders
        # together. Adding otherwise identical quiet listings cannot dilute cash.
        logits=(value*(sharpness/scale)[:,None,None]-(2.*count.float()).log()[...,None]).masked_fill(~live[...,None],-1.e4)
        probs=torch.softmax(torch.cat((regime[:,2:3],logits.flatten(1)),dim=-1),dim=-1)[:,1:].reshape_as(value)
        signed=.25*(probs[...,0]-probs[...,1])
        # Padding maps to a private sentinel. Active destinations are unique.
        dense=signed.new_zeros((len(rows),self.slot_count+1)).scatter(1,slot,signed)[:,:self.slot_count]
        packet=torch.stack((dense,visible.float()),dim=-1)
        if return_scores:return packet,dense.masked_fill(~visible,-1.e4)
        if return_aux:return packet,{"futures_actions":dense,"futures_candidate_mask":visible,"futures_action_scores":dense}
        return packet

    def forward_from_panel_slab(self,feature_slab,mask=None,temperature=None,symbol_indices=None,return_aux=None,
                                return_scores=False,portfolio_context=None,**kwargs):
        return self.forward(feature_slab,mask,temperature,return_aux,symbol_indices,return_scores,portfolio_context,**kwargs)
