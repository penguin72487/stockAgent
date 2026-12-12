"""Offline saved activations: offload without changing the native backward layout."""
import math
import torch


def _pack(t):
    value=t.detach()
    if value.device.type!="cuda" or value.layout!=torch.strided or value.numel()==0:
        return value
    shape,strides=tuple(value.shape),value.stride()
    # An expanded attention bias can represent many equal rows. Save each once;
    # the GPU kernel also inspects strides of singleton dimensions for alignment.
    small=tuple(1 if s==0 else n for n,s in zip(shape,strides))
    occupied=1
    for stride,n in sorted((s,n) for s,n in zip(strides,small) if n>1):
        if stride<occupied:return value  # overlapping non-broadcast view: keep native storage
        occupied+=(n-1)*stride
    if occupied>2*math.prod(small)+64:return value  # do not inflate sparse views on restore
    reduced=value.as_strided(small,strides)
    return value.device,shape,strides,small,reduced.to("cpu",copy=True)


def _unpack(packed):
    if isinstance(packed,torch.Tensor):return packed
    device,shape,strides,small,host=packed
    if small==shape and host.stride()==strides:
        direct=host.to(device)
        if direct.stride()==strides:return direct
        del direct
    # Restore padding/strides, not merely logical values: SDPA's efficient
    # backward rejects a strideM of 2746 even when its 2746 values are equal.
    out=torch.empty_strided(small,strides,dtype=host.dtype,device=device)
    out.copy_(host)
    return out.as_strided(shape,strides)


def offload_intermediates():
    return torch.autograd.graph.saved_tensors_hooks(_pack,_unpack)
