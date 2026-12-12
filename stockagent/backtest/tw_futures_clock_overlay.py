"""Fixed margin requests for two separately funded, chronologically ordered futures accounts."""
from __future__ import annotations

import numpy as np


def match_contract_lanes(early_ids: np.ndarray, late_ids: np.ndarray) -> np.ndarray:
    """Map each later physical contract to its earlier lane for that day; zero means unknown."""
    a, b = np.asarray(early_ids), np.asarray(late_ids)
    if a.ndim != 2 or b.ndim != 2 or len(a) != len(b) or any(
        v.dtype.kind not in "iu" or (v < 0).any() for v in (a, b)
    ):
        raise ValueError("contract identifiers must be nonnegative integer day-by-lane arrays")
    result = np.full(b.shape, -1, dtype=np.int32)
    for day, (early, late) in enumerate(zip(a, b, strict=True)):
        ei, li = np.flatnonzero(early), np.flatnonzero(late)
        if len(np.unique(early[ei])) != len(ei) or len(np.unique(late[li])) != len(li):
            raise ValueError("a physical contract occurs in multiple lanes at one clock")
        _, ep, lp = np.intersect1d(early[ei], late[li], assume_unique=True, return_indices=True)
        result[day, li[lp]] = ei[ep]
    return result


def fixed_clock_requests(early: np.ndarray, late: np.ndarray, lane_map: np.ndarray, *, incremental: bool):
    """Keep visibility intact and debit corroborating 08:45 requests before 09:00 funding."""
    a, b = np.asarray(early), np.asarray(late)
    if a.ndim != 3 or b.ndim != 3 or len(a) != len(b) or a.shape[-1] != 2 or b.shape[-1] != 2:
        raise ValueError("both clock packets require aligned days, lanes and signed request/visibility")
    for raw in (a, b):
        if (raw.dtype != np.float32 or not np.isfinite(raw).all()
                or not ((raw[..., 1] == 0) | (raw[..., 1] == 1)).all()
                or np.any((raw[..., 0] != 0) & (raw[..., 1] == 0))):
            raise ValueError("invalid signed request or visibility")
    if lane_map.shape != b.shape[:2] or lane_map.dtype.kind not in "iu" or np.any(
        (lane_map < -1) | (lane_map >= a.shape[1])
    ):
        raise ValueError("invalid late-to-early physical contract mapping")
    first, second = a.copy(), b.copy()
    if incremental:
        previous = np.take_along_axis(a[..., 0], np.maximum(lane_map, 0), axis=1)
        w = second[..., 0]
        overlap = (lane_map >= 0) & (np.sign(previous) == np.sign(w))
        w -= np.where(overlap, np.sign(w) * np.minimum(np.abs(previous), np.abs(w)), 0.)
    for book in (first, second):
        w = book[..., 0]
        w *= 4. / np.maximum(1., 4. * np.abs(w).sum(axis=1, keepdims=True))
    return first, second
