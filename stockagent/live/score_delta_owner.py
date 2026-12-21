"""Explicit single-use adapter for the isolated, release-pinned attribution worker.
Requires the exact forward, input pair and frozen precomputed CUDA DeviceGrid.
The normal production loader is deliberately left untouched.
"""
from __future__ import annotations

from pathlib import Path
from hashlib import sha256
import inspect
import torch

from .completed_inference_cache import identity_digest
from .score_delta_cuda import DeviceGrid


def bind_prepared_forward(forward, grid, job, reference):
    if type(grid) is not DeviceGrid:
        raise ValueError("a verified CUDA device grid is required")
    grid.check()
    if (getattr(forward,"prepared_for_gradient",None) is not None or
        not callable(getattr(forward,"gradient_endpoint",None)) or
        not callable(getattr(forward,"reduced_integrand",None)) or
        getattr(forward,"evaluated_code_sha256",None)!=job["code_sha256"] or
        inspect.getclosurevars(forward.reduced_integrand).nonlocals.get("model") is not grid.network or
        job["window"]["kind"]!="factorized_members" or reference["window"]["kind"]!="factorized_members" or
        job["runtime"]["device"]!="cuda" or job["runtime"]["amp_dtype"]!="torch.bfloat16" or
        job.get("retention") is not None or reference.get("retention") is not None or
        job["checkpoint"]["sha256"]!=reference["checkpoint"]["sha256"] or
        any(job[n]!=reference[n] for n in ("symbols","features","runtime","score_field","code_sha256","resolved_config_sha256")) or
        grid.pair.receipts!=(job["receipt_id"],reference["receipt_id"]) or
        grid.pair.score_field!=job["score_field"] or tuple(grid.pair.eligible)!=tuple(job["mask"])):
        raise ValueError("prepared owner model or input pair mismatch")
    grid.pair.prove()
    modules=("score_attribution","score_attribution_worker","score_delta_layout","score_delta_inputs",
             "score_delta_projection","score_delta_cuda","score_delta_owner","score_coalition_progress")
    def implementation():
        from importlib import import_module
        return identity_digest([(n,sha256(Path(import_module("."+n,__package__).__file__).read_bytes()).hexdigest())
                                for n in modules])
    stamp=implementation()
    def factory(observed,baseline):
        if (observed.device.type!="cpu" or baseline.device.type!="cpu" or
            observed.dtype!=torch.float32 or baseline.dtype!=torch.float32 or
            implementation()!=stamp):
            raise ValueError("prepared gradient runtime drift")
        grid.check()
        return grid
    forward.prepared_implementation=stamp
    forward.prepared_for_gradient=factory
    return forward
