"""Fold-local, causal portfolio policies for measuring asymmetric TX participation.

The fitting proxy is linear in six predecision books. No print, settlement or
same-day TX direction enters the policy. Integer allocation belongs to the ledger.
"""
from __future__ import annotations

import numpy as np


CASES = (
    "short_priority", "risk_parity_sides", "wrong_way_memory", "revision_spread",
    "absolute_replication", "signed_covariance", "two_regime_mgda",
    "separate_direction", "asymmetric_sizing", "second_clock_hedge",
)


def basis(x, f, row, n):
    """Operate only on visible lanes. Center relative signals within the decision."""
    if x.shape != (len(row), 31) or f.shape != (len(row), 4):
        raise ValueError("wrong feature ABI")
    if len(row) and (row.min() < 0 or row.max() >= n):
        raise ValueError("decision outside calendar")
    x = x.astype(np.float64, copy=False)
    f = f.astype(np.float64, copy=False)
    def total(v):
        return np.bincount(row, v, minlength=n)
    eligible = np.isfinite(f).all(1) & (f[:, 2:] > 0).all(1) & (x[:, 23] > 0)
    if not np.isfinite(x[:, [1, 2, 4, 23, 25, 28, 29]]).all():
        raise ValueError("invalid visible state")
    # Each sleeve is funded in margin units. More liquid contracts receive
    # more weight, but today's volume never determines availability.
    scale = np.exp(np.clip(.55*x[:, 2]+.45*x[:, 4], -10, 11)) * eligible
    mass = total(scale)
    w = scale / np.maximum(mass[row], 1e-12)
    d, g = np.tanh(np.where(eligible[:, None], f[:, :2], 0.) /
                   np.where(eligible[:, None], np.maximum(f[:, 2:], .1), 1.)).T
    vol = np.maximum(x[:, 25], .005)
    prev = np.tanh(x[:, 1] / vol)
    context = np.column_stack([np.ones(n)] + [total(w * v) for v in
        (d, g, np.abs(d), np.abs(g), prev, np.abs(prev), d*g, x[:, 29])])
    relative = []
    for v in (d, g, prev, np.sign(d)*np.minimum(np.abs(d), np.abs(g))*(d*g > 0),
              np.tanh(vol/.02)):
        spread = w * (v-total(w*v)[row])
        relative.append(spread / np.maximum(total(np.abs(spread))[row], 1e-8))
    return context, np.column_stack([w, *relative])


def reduce_pairs(row, weights, intraday, gap, n):
    """Keep the gap on its actual next decision date. Never label an absent pair."""
    if len(row) == 0 or row.min() < 0 or row.max() >= n-1:
        raise ValueError("unsupported training window")
    def pack(values, offset):
        return np.column_stack([np.bincount(row+offset, w*values, minlength=n)
                                for w in weights.T])
    present = np.bincount(row, minlength=n) > 0
    keep = present & np.r_[False, present[:-1]]
    return pack(intraday, 0), pack(gap, 1), keep


def linear_books(a, b, tx, ridge):
    # The first portfolio tracks a bounded absolute TX payoff. The second
    # targets opposite side-specific slopes, ignoring between-regime levels.
    x = (a + b) / .01
    y = np.minimum(np.abs(tx), .03) / .01
    def fit(u, v):
        gram = u.T@u + len(u)*ridge*np.eye(u.shape[1])
        co = np.linalg.solve(gram, u.T@v)
        return co / max(1., np.abs(co).sum())
    groups = (tx > 0, tx < 0)
    if min(g.sum() for g in groups) < 2:
        raise ValueError("insufficient regime support")
    def whiten(z):
        return np.concatenate([(z[g]-z[g].mean(axis=0))*np.sqrt(len(x)/(2*g.sum()))
                               for g in groups])
    return fit(x, y), fit(whiten(x), whiten(y))


def action(x, u, v):
    z = np.tanh(x@u)@v
    return z/(1.+np.abs(z).sum(-1, keepdims=True))


def two_losses(params, sample, *, gradient=False):
    """Both regime gradients in one reverse pass. Inputs at t and t-1 are distinct."""
    x, a, b, target, masks = sample
    u, v = params
    h = np.tanh(x@u)
    z = h@v
    den = 1.+np.abs(z).sum(1, keepdims=True)
    act = z/den
    err = np.sum(act[1:]*a + act[:-1]*b, axis=1) - target
    root = np.hypot(err, 1.)
    losses = masks@(root - 1.)
    if not gradient:
        return losses
    seed = (masks*(err/root))[..., None]
    adj = np.zeros((2, *act.shape), dtype=np.float64)
    adj[:, 1:] = seed*a
    adj[:, :-1] += seed*b
    dz = (adj - np.sign(z)*np.sum(adj*act, axis=2, keepdims=True))/den
    du = x.T@((dz@v.T)*(1.-h*h))
    dv = h.T@dz
    return losses, np.concatenate([du.reshape(2, -1), dv.reshape(2, -1)], axis=1)


def unit_mgda(grads):
    """For two unit vectors the minimum-norm convex weight is exactly 1/2."""
    if grads.ndim != 2 or grads.shape[0] != 2 or not np.isfinite(grads).all():
        raise ValueError("expected two finite gradients")
    norm = np.linalg.norm(grads, axis=1)
    if np.any(norm == 0):
        return np.zeros(grads.shape[1]), None
    unit = grads/norm[:, None]
    return unit.mean(0), float(unit[0]@unit[1])


def shared_step(grads, proposal):
    """Remove the opposed component of the optimizer displacement in parameter space.

    The unit sum and difference are orthogonal. Removing only the difference
    equalizes both normalized slopes. If momentum points uphill, use the
    unit bisector instead. A zero gradient has no strict common descent.
    """
    direction, cosine = unit_mgda(grads)
    if cosine is None or cosine <= -1 + 1.e-12:
        return np.zeros_like(proposal)
    left, right = grads/np.linalg.norm(grads, axis=1, keepdims=True)
    delta = left-right
    move = proposal.copy()
    if delta@delta > 1.e-20:
        move -= delta*((delta@move)/(delta@delta))
    if np.max(grads@move) >= 0.:
        move = -direction*np.linalg.norm(proposal)
    return move


def lagged_state(log_return, tx):
    """At row t observe the completed historical control only through row t-1."""
    if len(tx) != len(log_return) or not np.isfinite([log_return, tx]).all():
        raise ValueError("incomplete control history")
    risk = np.zeros(len(tx))
    for i in range(1, len(tx)):
        risk[i] = .9*risk[i-1] + (max(0., -log_return[i-1]) if tx[i-1] < 0 else 0.)
    bank = np.maximum(0., np.r_[0., np.cumsum(log_return[:-1])])
    return np.exp(-risk/.05), 1.-np.exp(-bank/.1)


def orders(base, consensus, collateral, mask, features, forecast, model, past,
           early=None):
    """Return funded packets and the 08:45 prediction for the second decision."""
    if base.ndim != 3 or base.shape[2] != 2 or forecast.shape != (*mask.shape, 4):
        raise ValueError("incompatible axes")
    for packet in (base, consensus, collateral):
        if (packet.shape != base.shape or not np.isfinite(packet).all()
                or not np.array_equal(packet[..., 1], mask)
                or np.any(np.abs(packet[..., 0]).sum(1) > 1.00001)
                or np.any(packet[..., 0]*base[..., 0] < 0)
                or np.any((base[..., 0] == 0) & (packet[..., 0] != 0))):
            raise ValueError("inconsistent parent packet")
    n = len(mask)
    row, lane = np.nonzero(mask)
    x = features[row, lane]
    f = forecast[row, lane]
    ctx, book = basis(x, f, row, n)
    raw, size, reserve = [p[row, lane, 0].astype(np.float64) for p in (base, consensus, collateral)]
    def total(v):
        return np.bincount(row, v, minlength=n)
    def fund(v, target):
        return v * (target/np.maximum(total(np.abs(v)), 1e-12))[row]
    def cap(v):
        return v / np.maximum(1., total(np.abs(v)))[row]
    def pair(long, short, risk):
        l, s = total(long*risk), total(-short*risk)
        both = np.minimum(l, s)
        return long*(both/np.maximum(l, 1e-12))[row] + short*(both/np.maximum(s, 1e-12))[row]
    budget = total(np.abs(raw))
    long, short = size.clip(0), np.minimum(raw, size).clip(max=0)
    cut = np.divide(reserve, raw, out=np.zeros_like(raw), where=raw != 0).clip(0, 1)
    def protect(l):
        room = (1.+total(short)).clip(0, 1)
        return short + fund(l, np.minimum(total(l), room))
    risk = np.maximum(x[:, 25], .005)/np.maximum(x[:, 23], .01)
    recall, surplus = lagged_state(*past)
    timing = action(ctx, model["u"], model["v"])
    def portfolio(co):
        return book@co if co.ndim == 1 else (book*co[row]).sum(1)
    def separate(direction):
        # Preserve selection inside each side. Unavailable sides stay in cash.
        t = np.tanh(6*direction)
        return fund(long, budget*(1+t)/2)+fund(short, budget*(1-t)/2)
    pred = np.zeros(mask.shape, dtype=np.float64)
    valid = np.isfinite(f).all(1) & (f[:, 2:] > 0).all(1)
    pred[row[valid], lane[valid]] = np.tanh(f[valid, :2].astype(float).sum(1) /
                                           np.maximum(f[valid, 2:].astype(float).sum(1), .1))
    if early is None:
        revision = pred[row, lane]
        hedge = raw
    else:
        earlier, support, early_delta = early
        common = valid & support[row, lane]
        revision = np.where(common, pred[row, lane]-earlier[row, lane], 0.)
        # Offset earlier exposure with a funded liquid basket, never with a
        # realized mark or a fill from the other account.
        hedge = raw-book[:, 0]*((early_delta + total(raw/np.maximum(x[:, 23], .01))) /
                    np.maximum(total(book[:, 0]/np.maximum(x[:, 23], .01)), 1e-8))[row]
    support = np.zeros_like(mask, dtype=bool)
    support[row, lane] = valid
    revised = book[:, 0]*revision
    revised = pair(revised.clip(0), revised.clip(max=0), np.ones_like(raw))
    candidates = (
        protect(long*cut), pair(long, short, risk), protect(long*recall[row]),
        fund(revised, budget), portfolio(model["absolute"]), portfolio(model["signed"]),
        portfolio(timing), separate(timing[:, 0]),
        protect(raw.clip(0)*cut + (long-raw.clip(0)).clip(0)*surplus[row]), hedge,
    )
    out = {}
    for name, value in zip(CASES, candidates, strict=True):
        packet = base.copy()
        packet[..., 0] = 0
        packet[row, lane, 0] = cap(value)
        if not np.isfinite(packet).all() or np.any(np.abs(packet[..., 0]).sum(1) > 1.00001):
            raise ValueError("invalid funded orders")
        out[name] = packet
    return out, (pred, support, total(raw/np.maximum(x[:, 23], .01)))
