"""Causal decision rules on the two frozen accounts' signed margin requests."""
from __future__ import annotations

import numpy as np

POLICIES = (
    "orthogonal_clock", "matched_sides", "session_agreement", "session_contrast",
    "clock_band", "settled_wealth", "learned_readout",
)


def double_funded_clock_request(packet: np.ndarray) -> np.ndarray:
    """Double the signed request up to the account's own available margin."""
    if (packet.dtype != np.float32 or packet.ndim != 3 or packet.shape[-1] != 2
            or not np.isfinite(packet).all() or not np.isin(packet[..., 1], (0, 1)).all()):
        raise ValueError("invalid funded clock request")
    weight = packet[..., 0].astype(np.float64)
    gross = np.abs(weight).sum(axis=1, keepdims=True)
    if (gross > 1.00001).any() or np.any((weight != 0) & (packet[..., 1] == 0)):
        raise ValueError("original requests exceed approved margin or visibility")
    result = packet.copy()
    result[..., 0] = (2.0 * weight) / np.maximum(1.0, 2.0 * gross)
    return result


def session_coordinates(forecast):
    """Map both prequential residual forecasts to bounded dimensionless coordinates."""
    v = np.asarray(forecast, dtype=np.float64)
    if v.shape[-1] != 4 or not np.isfinite(v).all():
        raise ValueError("expected finite intraday/overnight means and scales")
    support = (v[..., 2:] > 0).all(axis=-1)
    means = v[..., :2]
    z = np.divide(means, np.abs(means) + v[..., 2:], out=np.zeros_like(means),
                  where=support[..., None])
    day, night = z[..., 0], z[..., 1]
    agreement = np.where(day * night > 0, np.sign(day) * np.minimum(np.abs(day), np.abs(night)), 0.)
    return np.stack((day, night, agreement), axis=-1), support


def _rescale(values, budget, *, fill=False):
    gross = np.abs(values).sum(axis=-1, keepdims=True)
    ratio = np.divide(budget, gross, out=np.zeros_like(gross), where=gross > 0)
    return values * (ratio if fill else np.minimum(1., ratio))


def _center(score, valid):
    count = valid.sum(axis=-1, keepdims=True)
    mean = np.where(valid, score, 0.).sum(axis=-1, keepdims=True) / np.maximum(count, 1)
    return np.where(valid, score - mean, 0.)


def _clock_band(early, late, matched, physical, budget, visible):
    out = np.zeros_like(late)
    previous = {}
    for i in range(len(out)):
        index = np.flatnonzero(visible[i] & (physical[i] > 0))
        old = np.array([previous.get(int(key), 0.) for key in physical[i, index]])
        a, b = early[i, index], late[i, index]
        target = np.where(matched[i, index], np.clip(old, np.minimum(a, b), np.maximum(a, b)), b)
        out[i, index] = _rescale(target, budget[i])
        # Only a continuously observed, identical physical contract carries a target.
        previous = dict(zip(physical[i, index].tolist(), out[i, index].tolist(), strict=True))
    return out


def clock_policy_requests(name, packets, physical_ids, late_to_early, forecasts, prior_equity, coefficients):
    """Return executable requests. Input packets already include the enrolled fourfold sizing rule."""
    if name not in POLICIES:
        raise ValueError(f"unknown clock rule {name}")
    clocks = ("0845", "0900")
    dates = len(packets["0845"])
    out = {}
    for clock in clocks:
        packet = np.asarray(packets[clock])
        ids = np.asarray(physical_ids[clock])
        if (packet.dtype != np.float32 or packet.ndim != 3 or packet.shape[-1] != 2
                or packet.shape[0] != dates or ids.shape != packet.shape[:2]
                or not np.isfinite(packet).all() or not np.isin(packet[..., 1], (0, 1)).all()
                or np.any((packet[..., 0] != 0) & ((packet[..., 1] == 0) | (ids <= 0)))):
            raise ValueError("invalid original signed margin, contract or visibility")
        w = packet[..., 0].astype(np.float64)
        visible = packet[..., 1].astype(bool) & (ids > 0)
        budget = np.abs(w).sum(axis=-1, keepdims=True)
        if np.any(budget > 1.00001):
            raise ValueError("original request exceeds own-equity budget")
        if name in {"orthogonal_clock", "clock_band"} and clock == "0900":
            lane = np.asarray(late_to_early)
            first = packets["0845"]
            if lane.shape != w.shape or lane.dtype.kind not in "iu" or np.any((lane < -1) | (lane >= first.shape[1])):
                raise ValueError("invalid physical clock mapping")
            take = np.maximum(lane, 0)
            matched = (lane >= 0) & (np.take_along_axis(first[..., 1], take, axis=1) > 0) & visible
            early = np.where(matched, np.take_along_axis(first[..., 0], take, axis=1), 0.).astype(np.float64)
            if np.any(matched & (np.take_along_axis(physical_ids["0845"], take, axis=1) != ids)):
                raise ValueError("cross-clock comparison crosses a contract identity")
            if name == "clock_band":
                w = _clock_band(early, w, matched, ids, budget, visible)
            else:
                norm = (early * early).sum(axis=1, keepdims=True)
                alpha = np.divide((w * early).sum(axis=1, keepdims=True), norm,
                                  out=np.zeros_like(norm), where=norm > 0)
                w = _rescale(w - alpha * early, budget)
        elif name == "matched_sides":
            long = np.maximum(w, 0.)
            short = np.maximum(-w, 0.)
            pairs = np.minimum(long.sum(axis=1, keepdims=True), short.sum(axis=1, keepdims=True))
            w = _rescale(long, pairs) - _rescale(short, pairs)
        elif name in {"session_agreement", "session_contrast", "learned_readout"}:
            x, allowed = session_coordinates(forecasts[clock])
            if allowed.shape != w.shape:
                raise ValueError("forecast shape differs from the dated physical lanes")
            valid = visible & allowed
            if name == "session_agreement":
                score = np.where(valid, x[..., 2], 0.)
            elif name == "session_contrast":
                score = _center(x[..., 0] - x[..., 1], valid)
            else:
                coef = np.asarray(coefficients[clock])
                if coef.shape != (3,) or not np.isfinite(coef).all():
                    raise ValueError("invalid frozen readout")
                score = _center(x @ coef, valid)
            w = _rescale(score, budget, fill=True)
        elif name == "settled_wealth":
            eq = np.asarray(prior_equity, dtype=np.float64)
            if eq.shape != (dates, 2) or np.any(~np.isfinite(eq)) or np.any(eq < 0):
                raise ValueError("invalid preceding settled sleeve equity")
            total = eq.sum(axis=1, keepdims=True)
            share = np.divide(2 * eq[:, clocks.index(clock), None], total,
                              out=np.zeros_like(total), where=total > 0)
            w = _rescale(w * share, np.ones_like(total))
        out[clock] = packet.copy()
        out[clock][..., 0] = w
    return out
