"""CUDA parity candidate for this exact frozen, two-input score ABI.
It owns a private normalized FP32 slab only during one grid.
The reference projection and separately rematerialized backward GEMMs
preserve the complete symbol/feature geometry and reduction order.
"""
import torch
from stockagent.live.score_delta_layout import need
from stockagent.live.score_delta_projection import _stamp, _stamp_tensor
from stockagent.live.score_attribution import select_score_vector, _scope_reduce
from stockagent.training.runtime import autocast_context

class DeviceGrid:
    def __init__(self, reference_model, host):
        self.host = host
        self.network = reference_model
        self.pair = pair = host.pair
        self.candle = c = reference_model.candle_encoder
        self.mask = host.mask.cuda()
        self.shared = host.common.cuda()
        self.typed = c.causal_feature_active_mask.float()
        self.scale = c.causal_feature_rms_scale
        self.snapshot = _stamp(reference_model)
        need(c.projection_fp32 and not c.sanitize_inputs and not c.training, 'geometry')
        need(all(not p.requires_grad and p.device.type=='cuda' and p.dtype==torch.float32
                 for p in reference_model.parameters()), 'runtime')
        need(torch.equal(pair.scale,self.scale.cpu()) and torch.equal(pair.typed,self.typed.cpu()),'normalization')
        need(not torch.is_inference_mode_enabled() and not torch.is_autocast_enabled('cuda'),'context')
        self.ids = host.ids.cuda()
        self.cols = host.cols.cuda()
        self.delta = host.delta.cuda()
        self.image = pair.output.cuda()
        self.tensors = (self.mask,self.shared,self.typed,self.scale,self.ids,self.cols,self.delta)
        self.pins = tuple(map(_stamp_tensor,self.tensors))
        self.generation = _stamp_tensor(self.image)
        self.closed = False
        self.check()

    def check(self):
        self.host._guard()
        need(not self.closed and self.snapshot==_stamp(self.network)
             and self.generation==_stamp_tensor(self.image)
             and self.pins==tuple(map(_stamp_tensor,(self.mask,self.shared,self.typed,self.scale,self.ids,self.cols,self.delta)))
             and not any(x.training for x in self.network.modules()),'mutable inputs')

    @torch.no_grad()
    def patch(self, theta):
        self.pair.patch(theta)
        values = self.pair.output.view(-1).index_select(0,self.host.ids)
        self.image.view(-1).index_copy_(0,self.ids,values.cuda())
        self.generation = _stamp_tensor(self.image)

    @torch.no_grad()
    def effects(self, grad, targets):
        days,symbols,features = self.pair.shape
        out = {k:torch.empty(3,days,features,dtype=torch.float64) for k in targets}
        for l,r,i,j in self.host.steps:
            begin,end = l//symbols,r//symbols
            with torch.enable_grad():
                local = self.image[begin:end].detach().unsqueeze(0).requires_grad_(True)
                h = self.candle._forward_base_with_zero_extra(local)
                ids = self.ids[i:j] - l*features
                cols = self.cols[i:j]
                active = self.typed.index_select(0,cols)
                scale = self.scale.index_select(0,cols)
                for n,(k,upstream) in enumerate(zip(targets,grad,strict=True)):
                    dx, = torch.autograd.grad(h,local,upstream[:,begin:end],retain_graph=n+1<len(targets))
                    part = dx[0]
                    values = part.reshape(-1).index_select(0,ids)
                    values.mul_(active).div_(scale).mul_(self.delta[i:j])
                    part.mul_(0.)
                    part.view(-1).index_copy_(0,ids,values)
                    out[k][:,begin:end].copy_(_scope_reduce(part,stock=k,common=self.shared))
                    del dx,part,values
                del h,local,ids,active,scale
        return out

    def compute(self,theta,targets):
        self.check()
        need(not torch.is_autocast_enabled('cuda') and not torch.is_inference_mode_enabled(),'context')
        need(targets and len(set(targets))==len(targets)
             and all(type(i)==int and 0<=i<self.mask.shape[1] and self.host.mask[0,i] for i in targets),'targets')
        self.closed=True
        self.patch(theta)
        with autocast_context(torch.device('cuda'),torch.bfloat16):
            with torch.inference_mode():
                site = self.candle._forward_base_with_zero_extra(self.image.unsqueeze(0))
            sites = site.clone().detach().requires_grad_(True)
            hidden = self.network._add_window_positions(sites,self.mask.size(1),None)
            out = self.network._forward_embedded(hidden,self.mask,return_aux=True)
            selected = select_score_vector(out,declared=self.pair.score_field)
            need(selected is not None and selected[1].shape==self.mask[0].shape,'axis')
            vector=selected[1]
            grads=[torch.autograd.grad(vector[i],sites,retain_graph=k+1<len(targets))[0].detach()
                   for k,i in enumerate(targets)]
            need(torch.isfinite(vector[self.mask[0]]).all() and all(torch.isfinite(v).all() for v in grads),'finite')
            del out,site,sites,hidden,selected,vector
            parts=self.effects(grads,targets)
            need(all(torch.isfinite(t).all() for t in parts.values()),'reductions')
        self.closed=False
        self.check()
        return parts
