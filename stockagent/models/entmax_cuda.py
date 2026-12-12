"""Fused FP32 Entmax 1.5 and its implicit first-order derivative."""
from __future__ import annotations

import torch
import triton
import triton.language as tl


@triton.jit
def _entmax15(logits, masks, output, width: tl.constexpr, block: tl.constexpr):
    columns = tl.arange(0, block)
    index = tl.program_id(0) * width + columns
    value = tl.load(logits + index, columns < width, other=0.0)
    value = tl.where(value == value, value, 0.0)
    value = tl.minimum(tl.maximum(value, -3.4028234663852886e38), 3.4028234663852886e38)
    valid = tl.load(masks + index, columns < width, other=False)
    count = tl.sum(valid.to(tl.int32), axis=0)
    maximum = tl.max(tl.where(valid, value, -1e9), axis=0)
    upper = maximum
    lower = maximum - 2.0 * tl.sqrt(tl.maximum(count, 1).to(tl.float32))
    for _ in range(32):
        midpoint = (lower + upper) * 0.5
        active = tl.maximum(value - midpoint, 0.0) * 0.5
        mass = tl.sum(tl.where(valid, active * active, 0.0), axis=0)
        lower = tl.where(mass > 1.0, midpoint, lower)
        upper = tl.where(mass > 1.0, upper, midpoint)
    active = tl.maximum(value - (lower + upper) * 0.5, 0.0) * 0.5
    probability = tl.where(valid, active * active, 0.0)
    denominator = tl.sum(probability, axis=0)
    tl.store(output + index, probability / tl.maximum(denominator, 1e-12), columns < width)


@triton.jit
def _entmax15_vjp(probabilities, cotangents, output, width: tl.constexpr, block: tl.constexpr):
    columns = tl.arange(0, block)
    index = tl.program_id(0) * width + columns
    valid = columns < width
    probability = tl.load(probabilities + index, valid, other=0.0)
    cotangent = tl.load(cotangents + index, valid, other=0.0)
    root = tl.sqrt(probability)
    correction = tl.sum(root * cotangent, axis=0) / tl.maximum(tl.sum(root, axis=0), 1.1754943508222875e-38)
    tl.store(output + index, root * (cotangent - correction), valid)


def entmax15_forward(logits: torch.Tensor, mask: torch.Tensor) -> torch.Tensor:
    """The fused path accepts contiguous FP32 logits and a contiguous Bool mask."""
    rows, width = logits.shape
    probabilities = torch.empty_like(logits)
    _entmax15[(rows,)](logits, mask, probabilities, width, triton.next_power_of_2(width),
                      num_warps=8, enable_fp_fusion=False)
    return probabilities


def entmax15_vjp(probabilities: torch.Tensor, cotangent: torch.Tensor) -> torch.Tensor:
    rows, width = probabilities.shape
    gradient = torch.empty_like(probabilities)
    _entmax15_vjp[(rows,)](probabilities, cotangent.contiguous(), gradient, width,
                          triton.next_power_of_2(width), num_warps=8, enable_fp_fusion=False)
    return gradient
