"""Causal cross-sectional JEPA for research. Future pairs exist only in the loss."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from typing import NamedTuple

import torch
from torch import nn
from torch.nn import functional as F

MODES = ("jepa_relative", "jepa_level", "jepa_utility")
HORIZONS = (1, 5, 20)
EMA = .96
WEIGHT = .10
CONTRACT = dict(abi="causal_market_jepa_v1", horizons=list(HORIZONS), ema=EMA,
                coefficient=WEIGHT, factors=4, latent=64, pairing="local_owned_contiguous_v1")


class Forecast(NamedTuple):
    inputs: torch.Tensor
    mask: torch.Tensor
    assets: torch.Tensor
    factors: torch.Tensor
    future_assets: torch.Tensor
    future_factors: torch.Tensor


class FactorTokenizer(nn.Module):
    """A shared per-stock projection and unordered learned factor portfolios."""
    def __init__(self, width, latent, factors):
        super().__init__()
        self.project = nn.Sequential(nn.LayerNorm(width), nn.Linear(width,latent,bias=False),
                                     nn.GELU(), nn.Linear(latent,latent,bias=False))
        self.attention = nn.Linear(latent,factors,bias=False)

    def forward(self,x,mask):
        h = self.project(x)
        z = F.layer_norm(h,(h.size(-1),)).masked_fill(~mask[...,None],0.)
        scores = self.attention(z).transpose(1,2).masked_fill(~mask[:,None,:],-1.e9)
        alpha = scores.softmax(-1).masked_fill(~mask[:,None,:],0.)
        pooled = alpha.bmm(z)
        return z, F.layer_norm(pooled,(pooled.size(-1),))


def _without_peers(change, eligible):
    """Subtract other eligible instruments' mean change only from the label."""
    count = eligible.sum(1,keepdim=True).unsqueeze(-1)
    active = change.masked_fill(~eligible[...,None],0.)
    return change - (active.sum(1,keepdim=True)-active)/(count-1).clamp_min(1)


class MarketJEPA(nn.Module):
    def __init__(self,width,mode):
        super().__init__()
        if mode not in MODES:
            raise ValueError("unknown JEPA loss")
        self.mode = mode
        n, k = CONTRACT["latent"], CONTRACT["factors"]
        self.online = FactorTokenizer(width,n,k)
        self.teacher = deepcopy(self.online).requires_grad_(False)
        self.global_context = nn.Linear(n*k,n,bias=False)
        self.forecast = nn.Sequential(nn.Linear(n,n),nn.GELU(),nn.Linear(n,n*len(HORIZONS)))
        self.decode = nn.Linear(n,width,bias=False)
        self._capture = None

    @contextmanager
    def recording(self):
        """One forward only. Never store teacher outputs, labels or pending graphs."""
        if self._capture is not None:
            raise RuntimeError("overlapping JEPA forwards")
        bucket = []
        self._capture = bucket
        try:
            yield bucket
        finally:
            self._capture = None

    def predict(self,x,mask):
        # No time aggregation here. Each query sees its current cross section
        # and the causal history already encoded in x.
        z, factors = self.online(x,mask)
        context = self.global_context(factors.flatten(1))[:,None]
        both = torch.cat((z,factors),dim=1)
        delta = self.forecast(both+context).unflatten(-1,(len(HORIZONS),-1))
        prediction = both.unsqueeze(2) + delta
        forecast = Forecast(x,mask,z,factors,prediction[:,:z.size(1)],prediction[:,z.size(1):])
        # The policy sees only its own forecasts, including in training.
        signal = delta[:,:z.size(1)].mean(2)+delta[:,z.size(1):].mean((1,2))[:,None]
        y = (x + .25*self.decode(signal)).masked_fill(~mask[...,None],0.)
        return y, forecast

    def forward(self,x,mask):
        with torch.autocast(x.device.type,enabled=False):
            y,forecast = self.predict(x.float(),mask)
        if self._capture is not None:
            if self._capture:
                raise RuntimeError("multiple JEPA calls within a single local batch")
            self._capture.append(forecast)
        return y

    @torch.no_grad()
    def update_target(self):
        # Called once after a verified full-trajectory optimizer step. The
        # shared market stem is detached. Only the small tokenizer has an EMA.
        for target,online in zip(self.teacher.parameters(),self.online.parameters(),strict=True):
            target.lerp_(online,1.-EMA)

    def objective(self,forecast,valid,rows,*,offset=0,count=None):
        """Return a SUM over local anchor dates. DDP supplies the global denominator."""
        n = len(forecast.inputs)
        if count is None:
            count=n-offset
        if (offset<0 or count<1 or count+offset>n or valid.numel()!=n
                or len(rows)!=n or forecast.mask.shape!=forecast.inputs.shape[:2]):
            raise ValueError("unaligned JEPA ownership")
        sl=slice(offset,offset+count)
        x,mask,z,factors,pred,pred_f=(v[sl] for v in forecast)
        with torch.autocast(x.device.type,enabled=False):
            with torch.no_grad():
                teacher,tf=self.teacher(x.detach(),mask)
            active=valid.reshape(-1)[sl].bool() & (mask.sum(1)>1)
            ids=torch.as_tensor(rows[sl],device=x.device,dtype=torch.long)
            losses = []
            evidence=[]
            for j,h in enumerate(HORIZONS):
                if count<=h:
                    continue
                # A repeated padded tail, a skipped row, or a disabled sample
                # invalidates the complete pair, even across an interior gap.
                real=(active.unfold(0,h+1,1).all(-1) &
                      (ids.diff().unfold(0,h,1)==1).all(-1))
                eligible=mask[:-h]&mask[h:]
                number=eligible.sum(1)
                real=real & (number>1)
                change=teacher[h:]-teacher[:-h]
                relative=self.mode=="jepa_relative"
                target=(teacher[:-h]+_without_peers(change,eligible)) if relative else teacher[h:]
                def error(left,right):
                    return ((left-right).square().mean(-1).masked_fill(~eligible,0.).sum(1)
                            /number.clamp_min(1))
                asset=error(pred[:-h,:,j],target)
                persist=error(teacher[:-h],target)
                raw=error(pred[:-h,:,j],teacher[h:])
                naive=error(teacher[:-h],teacher[h:])
                market=(pred_f[:-h,:,j]-tf[h:]).square().mean((1,2))
                frozen=(tf[:-h]-tf[h:]).square().mean((1,2))
                weighted=(.75*asset+.25*market)*real
                losses.append(weighted.sum())
                evidence.append(torch.stack([real.sum(),*((a.detach()*real).sum() for a in
                    (asset,persist,market,frozen,raw,naive))]).to(torch.float64))
            # A variance floor makes a constant latent state costly. Log the
            # achieved dispersion separately; it is not a guarantee.
            num=mask.sum(1,keepdim=True).clamp_min(1)
            variance=(z.square().sum(1)/num-(z.sum(1)/num).square()).clamp_min(0.)
            spread=(variance+1.e-5).sqrt()
            regularizer=F.relu(.5-spread).mean(1)
            penalty=(regularizer*active).sum()
            total=sum(losses,pred.sum()*0.)/len(HORIZONS) + .1*penalty
            zero=total.new_zeros(7,dtype=torch.float64)
            stats=torch.cat([*(evidence+[zero]*(len(HORIZONS)-len(evidence))),
                torch.stack((active.sum(), (spread.detach().mean(1)*active).sum(),
                             penalty.detach(),total.detach())).double()])
            return total * (0. if self.mode=="jepa_utility" else WEIGHT),stats


def diagnostics(stats):
    out={}
    for j,h in enumerate(HORIZONS):
        n,a,b,m,f,raw,base=stats[j*7:(j+1)*7]
        out[f"jepa_{h}d_pairs"]=n
        for label,v in (("prediction",a),("persistence",b),("factor",m),
                        ("factor_persistence",f),("unconditioned",raw),("unchanged",base)):
            out[f"jepa_{h}d_{label}"]=v/max(n,1.)
    n,spread,penalty,total=stats[-4:]
    out.update(jepa_spread=spread/max(n,1.),jepa_variance_penalty=penalty/max(n,1.),
               jepa_loss=total/max(n,1.))
    return out
