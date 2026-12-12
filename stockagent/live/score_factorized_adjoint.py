"""Native full-shape Factorized stem values with a row-local rematerialized VJP.

The production forward is not changed. Only this private gradient evaluation
uses chunked backward. Forward GEMM geometry stays full-size because changing
it has previously changed published scores at the last bits.
"""

import torch


def _native_embedding(candle, x, device):
    with torch.inference_mode():
        raw = x.to(device=device, copy=True).unsqueeze(0)
        embedding, _ = candle(raw, return_aux=False, owned_inference=True)
        del raw
    # The tail's backward needs an ordinary rather than inference tensor.
    return embedding.clone()


class _RowLocalCandle(torch.autograd.Function):
    @staticmethod
    def forward(ctx, x, candle, device, dtype, amp_enabled, work_elements):
        ctx.save_for_backward(x)
        ctx.candle, ctx.device, ctx.dtype = candle, device, dtype
        ctx.amp_enabled, ctx.work_elements = amp_enabled, work_elements
        return _native_embedding(candle, x, device)

    @staticmethod
    def backward(ctx, grad):
        if torch.is_grad_enabled():
            raise RuntimeError("the row-local score adjoint does not admit higher derivatives")
        original, = ctx.saved_tensors
        candle, device = ctx.candle, ctx.device
        dates, symbols, features = original.shape
        result = torch.empty_like(original, memory_format=torch.contiguous_format)
        left = original.reshape(dates * symbols, features)
        host = result.reshape(dates * symbols, features)
        upstream = grad.reshape(dates * symbols, -1)
        rows = max(1, ctx.work_elements // features)
        for i in range(0, len(left), rows):
            k = min(i + rows, len(left))
            with torch.enable_grad(), torch.autocast(device.type, dtype=ctx.dtype, enabled=ctx.amp_enabled):
                x = left[i:k].to(device, copy=True).reshape(1, 1, k-i, features).requires_grad_(True)
                y, _ = candle(x, return_aux=False)
                dx, = torch.autograd.grad(y, x, upstream[i:k].reshape_as(y), retain_graph=False)
            host[i:k].copy_(dx.reshape(k-i, features))
            del dx, x, y
        return result, None, None, None, None, None


def _validate_row_local(model, window, mask):
    candle = model.candle_encoder
    if (model.training or not torch.is_grad_enabled() or not window.requires_grad
            or window.dtype != torch.float32 or window.device.type != "cpu" or not window.is_contiguous()
            or tuple(window.shape) != (model.lookback, mask.size(1), model.num_features)
            or model._input_basis_enabled() or model._raw_temporal_basis_enabled()
            or model.temporal_basis_feature_encoder is not None or model.daily_context_encoder is not None
            or candle.causal_feature_window_rms_normalization or not candle.causal_feature_rms_normalization
            or candle.causal_feature_compression != "none" or candle.categorical_feature_indices
            or candle.feature_svd_components or candle.feature_bottleneck_dim
            or any(p.requires_grad for p in model.parameters())
            or any(isinstance(m, torch.nn.Dropout) and m.p != 0 for m in model.modules())):
        raise NotImplementedError("unsupported factorized row-local score adjoint")
    return candle, candle.candle_query.device


def factorized_score_adjoint(model, window, mask, *, max_work_elements=96_000_000):
    candle, device = _validate_row_local(model, window, mask)
    embedding = _RowLocalCandle.apply(window, candle, device, torch.get_autocast_dtype(device.type),
                                      torch.is_autocast_enabled(device.type), max_work_elements)
    embedding = model._add_window_positions(embedding, int(mask.size(1)), None)
    return model._forward_embedded(embedding, mask, return_aux=True)


def factorized_reduced_integrand(model, window, mask, targets, common, *, observed, baseline,
                                  score_field=None, max_work_elements=96_000_000):
    """VJP first in latent space, multiply/reduce while each source tile is hot."""
    from .score_attribution import _scope_reduce, select_score_vector

    candle, device = _validate_row_local(model, window, mask)
    sites = _native_embedding(candle, window, device).detach().requires_grad_(True)
    embedded = model._add_window_positions(sites, int(mask.size(1)), None)
    selected = select_score_vector(model._forward_embedded(embedded, mask, return_aux=True), declared=score_field)
    if selected is None or selected[1].shape != (window.shape[1],):
        raise ValueError("unsupported factorized score axis")
    vector = selected[1]
    cotangents = [torch.autograd.grad(vector[i], sites, retain_graph=k+1<len(targets))[0].detach()
                  for k,i in enumerate(targets)]
    del vector, selected, embedded, sites
    dates, symbols, features = window.shape
    outputs={i:torch.empty((3,dates,features),dtype=torch.float64,device="cpu") for i in targets}
    shared=common.to(device=device)
    steps=max(1,max_work_elements//(symbols*features))
    for left in range(0,dates,steps):
        right=min(dates,left+steps)
        raw=window[left:right].detach().to(device,copy=True).unsqueeze(0).requires_grad_(True)
        h,_=candle(raw,return_aux=False)
        delta=observed[left:right].to(device)-baseline[left:right].to(device)
        for pos,(i,detached) in enumerate(zip(targets,cotangents,strict=True)):
            deriv,=torch.autograd.grad(h,raw,detached[:,left:right],retain_graph=pos+1<len(targets))
            effect=_scope_reduce(deriv[0]*delta,stock=i,common=shared)
            outputs[i][:,left:right].copy_(effect)
            del deriv,effect
        del raw,h,delta
    return outputs
