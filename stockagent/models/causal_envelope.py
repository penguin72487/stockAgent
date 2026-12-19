"""Temporal aggregation of full-coordinate market history with a late nonlinear readout."""
from __future__ import annotations

import numpy as np
import torch
from torch.nn import functional as F
from torch.utils.checkpoint import checkpoint

from stockagent.data.decision_prefix import ABI, STRIDE, prefix_bank
from stockagent.data.factorized_panel import FactorizedPanelSlab
from stockagent.models.decision_rate import DecisionRate, Packet, SPAN, _prefix
from stockagent.models.factorized_sparse_projection import project_factorized_sparse_rows

CONTRACT = dict(history_upload=ABI, anchor_stride=STRIDE, temporal="affine_scan_late_gate_v2",
                selection="positive_logit_and_rare_lane_v1", bounded_scan="disjoint_three_tiles_v1")


def historical_boundaries(t):
    """Inception and all available dyadic distances from a completed boundary."""
    left = int(t)//STRIDE
    return (0, *(STRIDE*(left-(1<<i)) for i in range(left.bit_length()) if (1<<i)<left))


def _anchor_projection(model, slab, boundary, *, tiles=0):
    # Projection is linear before SwiGLU. One dense product per boundary
    # replaces projecting every intervening historical stock-day again.
    candle = model.candle_encoder
    bank = prefix_bank(model,slab.source)
    before = bank.previous_tiles(boundary,tiles,candle) if tiles else bank.before(boundary,candle)
    x = before.to(slab.device,non_blocking=True)
    normalized = candle.input_norm.weight.float() * x
    bias = getattr(candle.input_norm,"bias",None)
    if bias is not None:
        normalized = normalized + bias.float()
    return F.linear(normalized,candle.joint_projection.proj.weight.float(),
                    candle.joint_projection.proj.bias)


class CausalEnvelope(DecisionRate):
    """The trainer slab determines ownership of targets, not memory duration.

    The six weights depend exclusively on the current source row. For an
    affine map A and weights summing to one, sum(w A(x)) = A(sum(w x)).
    Delay all signal nonlinearities until after the full-width time mixture.
    """
    uses_prefix = True

    def __init__(self, width, mode):
        super().__init__(width,mode)
        self.horizon = SPAN[mode]
        self.mode = mode
        self.open_history = mode in {"span_variable","span_open"} or mode.startswith("jepa_")
        del self.windows

    def pack(self,h):
        if self.priority is None:
            return Packet(h,torch.full_like(h[...,0],32,dtype=torch.uint8),None,None)
        # No fixed high-precision quota. The learned decision determines
        # whether detail is sent, even when no ordinary item is upgraded.
        x = h.detach()
        scale = x.abs().amax(-1,keepdim=True)
        mag = (x.abs()/torch.where(scale>0,scale,1.)*128).floor().clamp_max(127.)
        lo = torch.copysign(_prefix(scale,mag,2),x)
        hi = torch.copysign(_prefix(scale,mag,8),x)
        logit = self.priority(h).squeeze(-1)
        surprise = (x-lo).abs().amax(-1)
        rare = torch.zeros_like(logit,dtype=torch.bool).scatter_(1,surprise.argmax(1,keepdim=True),True)
        take = logit > 0
        rate = torch.full_like(logit,2,dtype=torch.uint8).masked_fill(take,8).masked_fill(rare,32)
        y = torch.where(rare[...,None],x,torch.where(take[...,None],hi,lo))
        prob = logit.sigmoid().masked_fill(rare,0.)
        y = y + (h-x) + (prob-prob.detach())[...,None]*(hi-lo)
        return Packet(y,rate,scale,mag)

    def _mix(self,candle,p,loc,carry,boundary,start,earlier,tail):
        # Never derive a short window by subtracting an inception-sized sum.
        current = p.index_select(0,loc)
        cue = candle._finish_embedding(candle._activate_projected(current))
        weights = self.retention(cue).softmax(-1)
        prefix = F.pad(p.cumsum(0),(0,0,0,0,1,0))
        end = loc + 1
        stop = prefix.index_select(0,end)
        mix = weights[...,:1] * current
        for i,k in enumerate((2,4,8,16,self.horizon),1):
            if k == 256 and tail is not None:
                current_block = stop - prefix[boundary-start]
                mean = (current_block + carry*(3*STRIDE) + tail) / 256.
            elif k is None:
                subtotal = stop - prefix[boundary-start]
                if boundary:
                    subtotal = subtotal + carry*boundary
                mean = subtotal / (start+end).view(-1,1,1)
                if earlier:
                    # Online softmax over an expanding set of feature means.
                    # Anchor selection uses the current date, never the batch end.
                    def affinity(summary):
                        token = candle._activate_projected(summary)
                        return F.cosine_similarity(cue, token, dim=-1).unsqueeze(-1) * 4.
                    mass = affinity(mean).exp()
                    numerator = mass*mean
                    for when, old_mean in earlier:
                        context = (subtotal-old_mean*when)/(start+end-when).view(-1,1,1)
                        coefficient = affinity(context).exp()
                        numerator = torch.addcmul(numerator,coefficient,context)
                        mass = mass+coefficient
                    mean = numerator/mass
            else:
                first = (end-k).clamp_min(0)
                mean = (stop-prefix.index_select(0,first))/(end-first).view(-1,1,1)
            mix = torch.addcmul(mix,mean,weights[...,i:i+1])
        context = candle._finish_embedding(candle._activate_projected(mix))
        # An observation can influence several stocks through the decoder.
        return self.source(context + .25*cue)

    def _source_block(self,model,features,rows):
        candle = model.candle_encoder
        device = candle.candle_query.device
        boundary = int(rows[0])//STRIDE*STRIDE if self.horizon is None else 0
        start = max(0,int(rows[0])-(self.horizon or 16)+1)
        if self.horizon is None:
            start = min(start,boundary)
        tiled = self.horizon==256 and rows[0]>=256
        if tiled:
            boundary = int(rows[0])//STRIDE*STRIDE
            start = min(boundary,int(rows[0])-15)
        loc = torch.as_tensor(rows-start,device=device)
        slab = FactorizedPanelSlab(features,np.arange(start,int(rows[-1])+1),device=device)
        p = project_factorized_sparse_rows(model,slab,before_activation=True)
        anchor = _anchor_projection(model,slab,boundary,tiles=3 if tiled else 0) if boundary else None
        tail = None
        if tiled:
            # [t-255, t] = an expiring suffix + three complete tiles +
            # this block's causal prefix. No full 256-row projection.
            left = np.arange(int(rows[0])-255,boundary-3*STRIDE)
            if len(left):
                past = FactorizedPanelSlab(features,left,device=device)
                raw = project_factorized_sparse_rows(model,past,before_activation=True)
                suffix = F.pad(raw.flip(0).cumsum(0).flip(0),(0,0,0,0,0,1))
                tail = suffix.index_select(0,loc-loc[0])
            else:
                tail = 0.
        old = historical_boundaries(rows[0])[1:] if self.open_history else ()
        earlier = [(b,_anchor_projection(model,slab,b)) for b in old]
        if (self.mode == "state_control" and model.training and torch.is_grad_enabled()
                and getattr(model, "factorized_encoder_checkpoint", True)):
            # Keep the small projected sequence. Recompute only dense time mixing,
            # never the immutable CSR projection or the historical anchor upload.
            def mix(projected, prior):
                return self._mix(candle, projected, loc, prior, boundary, start, earlier, tail)
            return checkpoint(mix, p, anchor, use_reentrant=False)
        return self._mix(candle,p,loc,anchor,boundary,start,earlier,tail)

    def source_rows(self,model,features,targets):
        rows = np.asarray(targets,dtype=np.int64)
        if (rows.ndim!=1 or not rows.size or rows.min()<0 or rows.max()>=features.shape[0]
                or not np.isin(np.diff(rows),[0,1]).all()):
            raise ValueError("expected chronological source sessions, with optional repeated padding")
        with torch.autocast(model.candle_encoder.candle_query.device.type,enabled=False):
            cuts = np.flatnonzero(np.diff(rows // STRIDE))+1
            batches = np.split(rows,cuts) if self.open_history or self.horizon==256 else [rows]
            return torch.cat([self._source_block(model,features,b) for b in batches],dim=0)

    def encode_slab(self,model,slab):
        targets = slab.rows[model.lookback-1:]
        with torch.autocast(slab.device.type,enabled=False):
            if self.mode == "state_control":
                return self.source_rows(model, slab.source, targets)
            def features(_):
                h = self.source_rows(model,slab.source,targets)
                return self.decode(self.pack(h).value)
            if model.training and torch.is_grad_enabled() and getattr(model,"factorized_encoder_checkpoint",True):
                return checkpoint(features,model.candle_encoder.candle_query,use_reentrant=False)
            return features(None)
