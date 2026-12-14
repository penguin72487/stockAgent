"""Research utilities for causal precision allocation, independent of execution.

All functions use a source packet or a prior calibration tape. There is no
fill/return argument on the route that chooses the detail for a new session.
"""
from dataclasses import dataclass
from typing import NamedTuple

import numpy as np


class Planes(NamedTuple):
    scale: np.ndarray
    bits: np.ndarray


def encode(x: np.ndarray) -> Planes:
    """Channel-first bitplanes per token, FP32 amplitude and sign-magnitude code.

    Keeping the top b planes gives a valid code without reading the other planes.
    Equally sized data blocks must have a width divisible by eight.
    """
    if x.dtype != np.float32 or x.ndim < 2 or x.shape[-1] % 8 or not x.shape[-1]:
        raise ValueError("need complete, byte-aligned FP32 token vectors")
    if not np.isfinite(x).all():
        raise ValueError("nonfinite source")
    scale = np.abs(x).max(axis=-1)
    z = np.divide(np.abs(x), scale[..., None], out=np.zeros_like(x), where=scale[..., None] > 0)
    mag = np.minimum((z * 128).astype(np.int16), 127).astype(np.uint8)
    q = mag | (np.signbit(x).astype(np.uint8) << 7)
    bits = np.stack([np.packbits((q >> i) & 1, axis=-1) for i in range(7, -1, -1)], axis=0)
    return Planes(scale, bits)


def decode(p: Planes, depth: int) -> np.ndarray:
    if (depth < 2 or depth > 8 or p.bits.shape[0] < depth or p.bits.dtype != np.uint8
            or p.scale.dtype != np.float32 or p.bits.shape[1:-1] != p.scale.shape):
        raise ValueError("invalid bitplane prefix")
    sign = np.unpackbits(p.bits[0], axis=-1)
    mag = np.zeros_like(sign)
    for i in range(1, depth):
        mag = (mag << 1) | np.unpackbits(p.bits[i], axis=-1)
    output = (mag.astype("f4") / ((1 << (depth - 1)) - 1)) * p.scale[..., None]
    return np.where(sign.astype(bool), -output, output)


def payload(shape: tuple[int, ...], depth: int) -> int:
    if (not shape or any(v < 1 for v in shape) or shape[-1] % 8
            or depth not in (2, 3, 4, 5, 6, 7, 8, 16, 32)):
        raise ValueError("invalid dimensions or precision")
    return int(np.prod(shape[:-1])) * (shape[-1] * depth // 8 + (4 if depth <= 8 else 0))


def proposal_features(weights: np.ndarray) -> np.ndarray:
    """Observable from the current low-precision proposal and its immediate past.

    No after-cost labels, test-set ranks, realized holding state or future
    prices enter the gate. Proposed exposure is distinct from actual fills.
    """
    if weights.ndim != 2 or len(weights) < 1 or not np.isfinite(weights).all():
        raise ValueError("invalid proposal")
    w = weights.astype(np.float64)
    absolute = np.abs(w)
    turnover = np.abs(np.diff(w, axis=0, prepend=np.zeros_like(w[:1]))).sum(1)
    return np.column_stack([absolute.sum(1), w.sum(1), (w*w).sum(1), absolute.max(1),
                            np.log1p((absolute > 0).sum(1)), turnover])


@dataclass(frozen=True)
class DecisionValue:
    center: np.ndarray
    spread: np.ndarray
    coefficient: np.ndarray
    intercept: float
    cutoff: float
    share: float

    @classmethod
    def fit(cls, proposals: np.ndarray, gains: np.ndarray, share: float):
        """Ridge estimate of marginal after-cost log utility per extra packet.

        Calibration uses two separately executed fixed policies. Their difference
        is a proxy because account states can diverge. It is never the reported
        return of the adaptive policy.
        """
        x = proposal_features(proposals)
        y = np.asarray(gains, dtype=np.float64)
        if len(x) < 20 or y.shape != (len(x),) or not np.isfinite(y).all() or not 0 < share < 1:
            raise ValueError("invalid calibration")
        mu, std = x.mean(0), np.maximum(x.std(0), 1.e-8)
        z = (x - mu) / std
        # Unit regularization relative to mean cross-product; no test tuning.
        slope = np.linalg.solve(z.T @ z + len(z)*np.eye(z.shape[1]), z.T @ (y - y.mean()))
        predictions = y.mean() + z @ slope
        cutoff = float(np.quantile(predictions, 1. - share))
        return cls(mu, std, slope, float(y.mean()), cutoff, share)

    def predict(self, proposals):
        return self.intercept + ((proposal_features(proposals) - self.center) / self.spread) @ self.coefficient


def paced_choice(value, threshold, count):
    """Sequential decisions under a known calendar quota. No future rankings.

    Enforce the exact packet budget for matched comparisons. When all remaining
    sessions must be upgraded, do so and explicitly record this forced count.
    """
    v = np.asarray(value, dtype=np.float64)
    if (v.ndim != 1 or not np.isfinite(v).all() or not np.isfinite(threshold)
            or int(count) != count or not 0 <= count <= len(v)):
        raise ValueError("invalid horizon or budget")
    decisions = np.zeros(len(v), dtype=bool)
    used = forced = 0
    for i, price in enumerate(v):
        if used == count:
            break
        need = count - used
        must = need == len(v) - i
        decisions[i] = must or price > threshold
        forced += int(must and price <= threshold)
        used += int(decisions[i])
    return decisions, forced


def periodic_choice(n, count, offset=0):
    if not 0 <= count <= n or n <= 0:
        raise ValueError("bad fixed allocation")
    return np.roll(np.diff((np.arange(n + 1)*count) // n) > 0, offset)


def session_precision(initial, policy, lookback=32):
    """Pay for the initial history once, then write each incoming row only once."""
    rates = np.asarray(policy)
    if (lookback < 1 or rates.ndim != 1 or not len(rates)
            or not np.isin(np.r_[initial, rates], [2, 4, 6, 8, 16, 32]).all()):
        raise ValueError("bad input precision")
    return np.r_[np.full(lookback-1, initial), rates].astype(np.int16)
