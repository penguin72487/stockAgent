"""Training-only stopping-time targets and a numeric portfolio policy. Decisions see predictors only."""

from __future__ import annotations
import torch
import numpy as np

if __package__:
    from stockagent.research import inventory_policy as ip
else:
    import inventory_policy as ip

HORIZON = 10
NAMES = ("delay", "stopping", "freedom")
ABI = "physical_next_opportunity_v1"


def usable(x, side):
    return (
        (x[..., 1] > 0.5)
        & (x[..., 8] >= 1)
        & (x[..., 18 if side == "buy" else 19] > 0.5)
    )


def successors(x):
    """Destination-to-origin custody records inverted only for one-to-one unchanged units."""
    n, m = x.shape[:2]
    raw = x[:, :, 29]
    valid = (raw > 0) & (raw <= m) & (raw == np.floor(raw))
    a, b = np.nonzero(valid)
    u = raw[a, b].astype(np.int64) - 1
    unique = np.bincount(a * m + u, minlength=n * m).reshape(n, m) == 1
    out = np.full((n, m), -1, np.int32)
    ok = unique[a, u] & (x[a, b, 30] == 1) & (x[a, b, 31] == 1)
    out[a[ok], u[ok]] = b[ok]
    return out


def duration_targets(state, market, unknown, n):
    """Capped wait, blocked-session fraction, path movement and foregone mobility per starting IM.

    Maturity is fixed at t+10 even for early exits. Never classify missing custody, unknown
    evidence or omitted account days as a known lock. Expiry is a competing termination.
    """
    x = market.execution[:n].numpy()
    index = state["i"].numpy()
    ii, jj = np.nonzero(market.observed.eligible[: n - HORIZON].numpy())
    ip.need(
        np.array_equal(ii, index[: len(ii)])
        and np.array_equal(jj, state["j"].numpy()[: len(ii)]),
        "misaligned eligibility",
    )
    nxt = successors(x)
    chain = np.asarray(market.calendar.decision_indices[:n])
    im = state["price"].numpy()[: len(ii)].astype("f8")
    result = {}
    for side in ("buy", "sell"):
        # The named side is the future order required to reduce a current holding.
        pos = jj.copy()
        active = ~unknown[ii, jj] & (x[ii, jj, 2] < 0.5)
        ok = active.copy()
        daymove = (x[ii, jj, 4] - x[ii, jj, 3]).astype("f8")
        started = usable(x[ii, jj], "buy" if side == "sell" else "sell")
        duration = np.zeros(len(ii), "i4")
        voluntary = np.zeros(len(ii), bool)
        expiry = np.zeros(len(ii), bool)
        mobility = np.zeros(len(ii), "f8")
        for h in range(1, HORIZON + 1):
            ix = np.flatnonzero(active)
            t = ii[ix] + h
            s = nxt[t, pos[ix]]
            accept = (
                (s >= 0) & (chain[t] - chain[t - 1] == 1) & ~unknown[t, s.clip(min=0)]
            )
            reject = ix[~accept]
            ok[reject] = False
            active[reject] = False
            ix = ix[accept]
            t = t[accept]
            s = s[accept]
            pos[ix] = s
            now = x[t, s]
            reach = usable(now, side)
            end = now[:, 2] > 0.5
            mark = np.where(reach, now[:, 3], now[:, 4])
            delta = (mark.astype("f8") - now[:, 15] + now[:, 32]) / im[ix]
            good = (mark > 0) & (now[:, 15] > 0) & np.isfinite(delta)
            ok[ix[~good]] = False
            daymove[ix] += np.where(good, delta, 0.0) * im[ix]
            # Observed volatility while unable to release collateral, not a hindsight trade.
            mobility[ix] += np.where(~reach & good, np.abs(delta), 0.0)
            duration[ix] = h
            voluntary[ix] = reach
            expiry[ix] = ~reach & end
            active[ix[reach | end | ~good]] = False
        full = ok & started
        ip.need(full.any(), "no observable entry labels")
        values = np.column_stack(
            [
                duration / HORIZON,
                1.0 - voluntary.astype(float),
                np.clip(daymove / im, -1.0, 1.0),
                np.minimum(mobility, 2.0),
            ]
        )
        ip.need(np.isfinite(values[full]).all(), "bad horizon return")
        result[side] = dict(
            values=torch.from_numpy(values[full].copy()).float(),
            rows=torch.from_numpy(np.flatnonzero(full)),
            mature=torch.from_numpy(ii[full] + HORIZON - 1),
            stats=dict(
                entered=int(started.sum()),
                observed=int(full.sum()),
                excluded=int((started & ~ok).sum()),
                next_day=int((full & voluntary & (duration == 1)).sum()),
                voluntary=int((full & voluntary).sum()),
                expiry=int((full & expiry).sum()),
                censored=int((full & active).sum()),
                restricted_mean=float(duration[full].mean()),
                distribution=np.bincount(
                    duration[full & voluntary], minlength=HORIZON + 1
                )[1:].tolist(),
            ),
        )
    return result


def learn(state, targets, n, fast=True):
    bank = {}
    for name in ("core", "interaction"):
        for side, labels in targets.items():
            x = state[name][labels["rows"]]
            t = labels["mature"]
            co = ip.moments(
                x,
                labels["values"],
                torch.ones_like(t, dtype=torch.bool),
                t,
                n,
                recent=name == "interaction",
                fast=fast,
            )
            bank[name + "_" + side] = co.tolist()
    return bank


def predict(state, bank, n, reset):
    out = {}
    for label, weights in bank.items():
        name, side = label.split("_")
        w = torch.tensor(weights, dtype=torch.float32)
        out[name, side] = ip.predict(
            state[name], state["i"], w[-1:] if reset else w, 0 if reset else n
        )
    return out


def payload(name, params):
    ip.need(
        name in NAMES
        and len(params) == 12
        and all(type(x) in (int, float) and abs(x) < 100 for x in params),
        "bad numeric model",
    )
    return dict(abi=ABI, family=name, parameters=list(params))


def packet(model, state, daily, wait, intervention="none"):
    """Dilute the edge of a new commitment while collateral cannot be redeployed."""
    family = model["family"]
    ip.need(
        payload(family, model["parameters"]) == model
        and intervention in ("none", "no_wait", "no_option", "no_inventory"),
        "unsupported model",
    )
    kind = "interaction" if family == "freedom" else "core"
    pred = daily[kind]
    p = pred.new_tensor(model["parameters"])
    near, gap, cost, reach = pred.unbind(1)
    one = near + gap
    # Learned movement to the next executable opposite side for a one-lot holder.
    sell = wait[kind, "sell"]
    buy = wait[kind, "buy"]

    def adjusted(future):
        length, blocked, move, mobility = future.unbind(1)
        span = (length * HORIZON).clamp(1, HORIZON)
        alpha = 0.0 if family == "delay" else torch.sigmoid(p[0])
        raw = (1.0 - alpha) * one + alpha * (move / span)
        exposure = (
            1.0
            + torch.sigmoid(p[1]) * (span - 1.0)
            + torch.sigmoid(p[2]) * blocked.clamp(0, 1)
        )
        premium = (
            mobility.clamp(0, 2) / span * torch.sigmoid(p[9])
            if family == "freedom" and intervention != "no_option"
            else 0.0
        )
        return raw / exposure.sqrt(), premium

    positive, pc = adjusted(sell)
    negative, nc = adjusted(buy)
    long = torch.relu(positive - pc)
    short = torch.relu(-negative - nc)
    edge = torch.where(long > short, long, torch.where(short > long, -short, 0.0))
    if intervention == "no_wait":
        edge = one
    # Pass the net edge through the previous inventory prox, with a fixed common response.
    z = [0.0, 0.0, 0.0, *model["parameters"][3:]]
    z[9] = 0.0
    packed = torch.stack([edge, torch.zeros_like(edge), cost, reach], 1)
    return ip.Policy("joint", tuple(z)).packet(
        state,
        packed,
        ablation="no_inventory" if intervention == "no_inventory" else "none",
    )
