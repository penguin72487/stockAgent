"""Prior-only structured model with a discrete L1 turnover penalty and quadratic inventory risk."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import torch

ABI = "marginal_inventory_v1"
WIDTH = 7
FAMILIES = ("joint", "dual", "regime")
BLOCK = 63


def need(ok, why):
    if not ok:
        raise ValueError(why)


def rms_window(x, mask, fast):
    """Same trailing RMS for every clock. Signed fixed-point squares have exact int64 prefix differences."""
    ticks = (x.clamp(-6.0, 6.0) * 4096.0).round().long().masked_fill(~mask, 0)
    rows = torch.stack((ticks.square().sum(1), mask.sum(1)), 1)
    if fast:
        prefix = torch.cat([torch.zeros_like(rows[:1]), rows.cumsum(0)])
        right = torch.arange(1, len(x) + 1)
        sums = prefix[right] - prefix[(right - 20).clamp_min(0)]
    else:
        sums = torch.stack([rows[max(i - 19, 0) : i + 1].sum(0) for i in range(len(x))])
    return (
        ((sums[:, 0].double() / sums[:, 1].clamp_min(1)).sqrt() / 4096.0)
        .float()
        .clamp_min(0.1)
    )


def features(obs, im, fields, *, fast=True):
    # Row-major eligible pairs. Never use a slot index as an issuer or a time-series identifier.
    mask = obs.eligible
    i, j = mask.nonzero(as_tuple=True)
    price = im[i, j]
    need((price > 0).all() and torch.isfinite(price).all(), "invalid known margin")
    xs = []
    scales = []
    for value in (obs.stock, obs.future):
        raw = (value / 0.02).clamp(-6, 6)
        rms = rms_window(raw, mask, fast)
        scales.append(rms)
        xs.append((raw[i, j] / rms[i]).clamp(-6, 6))
    a, b = xs
    n = mask.sum(1).clamp_min(1)

    def mean(x):
        return x.new_zeros(len(mask)).index_add_(0, i, x) / n

    ma, mb = mean(a), mean(b)
    days = torch.arange(1, len(mask) + 1)
    prefix = torch.cat([ma.new_zeros(1), ma.double().cumsum(0)])
    lag = ((prefix[days] - prefix[(days - 5).clamp_min(0)]) / days.clamp_max(5)).float()
    u = a - ma[i]
    v = b - mb[i]
    liq, spread, tenor = fields.unbind(1)
    need(torch.isfinite(fields).all(), "nonfinite prior fields")
    size = (price.log() - 10.0) * 0.5
    r = ma[i]
    core = [
        torch.ones_like(a),
        u,
        v,
        r,
        mb[i],
        lag[i],
        size,
        liq / 6.0,
        (spread * 100.0).clamp(-3, 3),
        tenor / 4.0,
    ]
    expanded = core + [u * r, v * r, u * lag[i], v * lag[i], u * v, u * size, v * size]
    return dict(
        i=i,
        j=j,
        mask=mask,
        price=price,
        core=torch.stack(core, 1),
        interaction=torch.stack(expanded, 1),
        rms_id=torch.stack(scales, 1),
    )


def observations(f):
    # The only additional model covariates are prior-session activity, spread and tenor.
    return f[..., [2, 7, 8]]


def labels(state, market, end):
    """Development labels only. Match transfers by prior slot, never by next array index."""
    i, j = state["i"], state["j"]
    need(end <= len(market.observed.eligible), "fit cutoff")
    take = i < end - 1
    t = i[take]
    s = j[take]
    e = market.execution[:end]
    now = e[t, s]
    # Account-only rows cannot silently be skipped by one-step targets.
    consecutive = torch.as_tensor(market.calendar.decision_indices[:end]).diff() == 1
    raw = e[1:, :, 29]
    nslot = e.shape[1]
    present = (raw > 0) & (raw <= nslot) & (raw == raw.round())
    origin = (raw.long() - 1).clamp(0, nslot - 1)
    rows = torch.arange(1, nslot + 1).expand_as(origin)
    dest = torch.zeros_like(origin).scatter_add_(1, origin, rows * present)
    counts = torch.zeros_like(origin).scatter_add_(1, origin, present.long())
    following = e[t + 1, (dest[t, s] - 1).clamp(0, nslot - 1)]
    valid = (
        consecutive[t]
        & (counts[t, s] == 1)
        & (following[:, 30] == 1)
        & (following[:, 31] == 1)
        & (now[:, 2] <= 0.5)
    )
    valid &= (
        (following[:, 15] > 0)
        & (following[:, 3] > 0)
        & torch.isfinite(following[:, 32])
    )
    fill = (now[:, 1] > 0.5) & (now[:, 3] > 0) & (now[:, 4] > 0)
    valid &= fill
    im = state["price"][take]
    day = (now[:, 4] - now[:, 3]) / im
    gap = (following[:, 3] - following[:, 15] + following[:, 32]) / im
    cost = (now[:, 5] + now[:, 6]) / im
    y = torch.stack(
        [day.clamp(-1, 1), gap.clamp(-1, 1), cost.clamp(0.0, 0.2), fill.float()], 1
    )
    need(
        torch.isfinite(y[valid]).all() and torch.isfinite(cost).all(), "invalid target"
    )
    return y, valid, t


def moments(x, y, valid, t, end, *, recent, fast):
    """Block b only uses outcomes completed before its first decision. Same sufficient statistics for all hyperparameters."""
    w = x[: len(t)].double()
    y = y.double()
    n = w.size(1)

    # Separate heads for fully matched return paths and for known-at-training historical costs and eligibility.
    def one(ids, cols):
        boundaries = list(range(0, end, BLOCK)) + [end]
        grams = []
        rights = []
        for lo, hi in zip(boundaries, boundaries[1:]):
            a = max(0, lo - 1)
            b = max(0, hi - 1)
            begin, finish = torch.searchsorted(t, torch.tensor([a, b])).tolist()
            z = w[begin:finish][ids[begin:finish]]
            v = y[begin:finish, cols][ids[begin:finish]]
            grams.append(z.T @ z)
            rights.append(z.T @ v)

        # The slower oracle re-adds the same blocks in temporal order.
        def combine(parts):
            result = [torch.zeros_like(parts[0])]
            decay = 0.70 if recent else 1.0
            for k, m in enumerate(parts):
                if fast:
                    acc = decay * result[-1] + m
                else:
                    acc = result[0]
                    for chunk in parts[: k + 1]:
                        acc = decay * acc + chunk
                result.append(acc)
            return torch.stack(result)

        g, h = combine(grams), combine(rights)
        eye = torch.eye(n, dtype=torch.float64)
        return torch.linalg.solve(g + eye * (10.0 + 0.002 * g[:, :1, :1]), h).float()

    return torch.cat(
        [one(valid, slice(0, 2)), one(torch.ones_like(valid), slice(2, 4))], 2
    )


def predict(x, i, coefs, end):
    # Leave the last full or partial training block frozen when the sample is extended.
    result = x.new_zeros((len(x), 4))
    for b, beta in enumerate(coefs):
        lo = min(b * BLOCK, end)
        hi = min((b + 1) * BLOCK, end) if b < len(coefs) - 1 else int(i[-1]) + 1
        start, stop = torch.searchsorted(i, torch.tensor([lo, hi])).tolist()
        result[start:stop] = x[start:stop] @ beta
    return result


@dataclass(frozen=True)
class Policy:
    family: str
    parameters: tuple

    def __post_init__(self):
        need(
            self.family in FAMILIES
            and len(self.parameters) == 12
            and all(type(x) in (int, float) and abs(x) < 100 for x in self.parameters),
            "invalid model",
        )

    def encode(self):
        return dict(abi=ABI, family=self.family, parameters=list(self.parameters))

    @classmethod
    def decode(cls, x):
        need(
            set(x) == {"abi", "family", "parameters"} and x["abi"] == ABI,
            "numeric input only",
        )
        return cls(x["family"], tuple(x["parameters"]))

    def packet(self, state, pred, *, ablation="none"):
        need(
            ablation in ("none", "myopic", "no_inventory", "tied"),
            "unknown intervention",
        )
        z = state["core"]
        p = z.new_tensor(self.parameters)
        day, gap, cost, reach = pred.unbind(1)
        # Estimated known-before-execution costs, never current prices or taxes.
        cost = cost.clamp(0.00001, 0.06)
        reach = reach.clamp(0.0001, 1)
        regime = z[:, 3]
        persistence = z[:, 5]
        adapt = torch.tanh(p[0] + p[1] * regime + p[2] * persistence)
        if self.family == "joint" or ablation == "tied":
            edge = (day + gap) * (1 + 0.5 * adapt)
        else:
            carry = (
                gap * (1.0 - adapt) if ablation != "myopic" else torch.zeros_like(gap)
            )
            edge = day * (1.0 + adapt) + carry
        # Translate predicted marginal growth into a concave value curve.
        risk = (0.01 + 0.04 * torch.sigmoid(p[3])) * (
            1.0 + torch.sigmoid(p[4]) * z[:, 2].abs()
        )
        scaled = edge / risk
        confidence = reach.pow(torch.sigmoid(p[5]))
        barrier = cost * (0.1 + 2.0 * torch.sigmoid(p[6]))
        signal = scaled.sign() * torch.relu(scaled.abs() - barrier / risk)
        mass = confidence * signal.abs().clamp(max=10.0).pow(
            1.0 + torch.sigmoid(p[7]) * 2.0
        )
        i, j = state["i"], state["j"]
        normal = z.new_zeros(len(state["mask"])).index_add_(0, i, mass)
        budget = 0.2 * torch.sigmoid(1.0 + p[8] + p[9] * regime.abs())
        magnitude = budget * mass / normal[i].clamp_min(1.0)
        center = signal.sign() * magnitude
        band = (0.2 + 3.0 * torch.sigmoid(p[10])) * cost / risk
        # A positive width in units of previous IM gives a genuine hold region even near zero edge.
        band = (
            magnitude + state["price"] / 1.0e7 * torch.sigmoid(p[11])
        ) * band.clamp_max(4.0)
        out = z.new_zeros((*state["mask"].shape, WIDTH))
        out[i, j] = torch.stack(
            [
                center,
                torch.ones_like(center),
                state["price"],
                band,
                cost,
                torch.full_like(center, float(ablation != "no_inventory")),
                torch.full_like(center, 0.2),
            ],
            1,
        )
        need(torch.isfinite(out).all(), "bad proposal")
        return out


def solve(row, q, equity, alive, advance, prior):
    """Nearest integer at the interval proximal optimum, followed by a conservative portfolio cap."""
    center, valid, im, band, cost, track, limit = row.unbind(-1)
    eligible = (valid > 0.5) & alive & advance
    unit = torch.where(
        im > 0, im, prior[:, 1].nan_to_num().clamp_min(0.0)
    ) / equity.float().clamp_min(1.0)
    old = q.float() * unit
    held = old * track
    target = held.clamp(min=center - band, max=center + band)
    unit_cost = unit * (1.0 + 2.0 * cost)
    lots = torch.where(eligible, (target / unit.clamp_min(1.0e-12)).round(), 0.0)
    used = (lots.abs() * unit_cost).sum()
    locked = old.abs().masked_fill(eligible, 0.0).sum()
    free = (limit.amax() - locked).clamp_min(0.0)
    ratio = (free / used.clamp_min(1.0e-12)).clamp_max(1.0)
    return lots.sign() * torch.floor(lots.abs() * ratio) * unit_cost


@contextmanager
def numerical_packet():
    """Isolated worker dispatch for a separate research ABI. No changes to the order or funding engines."""
    from stockagent.models import futures_account_policy as api

    old_check = api.is_futures_account_policy_packet
    old_resolve = api.resolve_futures_account_policy

    def recognize(x, *, exact_futures=False):
        return (exact_futures and x.ndim == 3 and x.size(-1) == WIDTH) or old_check(
            x, exact_futures=exact_futures
        )

    def resolve(row, q, equity, *, alive, advance, previous_inventory_marks=None, **kw):
        if row.size(-1) != WIDTH:
            return old_resolve(
                row,
                q,
                equity,
                alive=alive,
                advance=advance,
                previous_inventory_marks=previous_inventory_marks,
                **kw,
            )
        need(
            not torch.is_grad_enabled()
            and not kw.get("return_selector")
            and previous_inventory_marks is not None,
            "research-only input",
        )
        return solve(row, q, equity, alive, advance, previous_inventory_marks)

    api.is_futures_account_policy_packet = recognize
    api.resolve_futures_account_policy = resolve
    try:
        yield
    finally:
        api.is_futures_account_policy_packet = old_check
        api.resolve_futures_account_policy = old_resolve
