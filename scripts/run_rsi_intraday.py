"""Bounded opportunity study. Fit numeric decisions on past-only moments with physical replay."""

import argparse
import hashlib
import inspect
import json
import os
import time
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context

import numpy as np
import polars as pl
import torch
from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.backtest import tw_day_trade_carry as cash
from stockagent.backtest import tw_stock_futures_day_trade as tx
from stockagent.data.tw_stock_futures_minute import EVENT_MINUTES, TAPE_FIELDS

ROOT = Path("artifacts/markets/tw_rsi_opportunity_20261221_v1")
PANEL = Path("data_rsi_opportunity_20261221_v1")
PIN = {
    "cash": "335d6a2b7f374396854e86c9270a62a849c9e4b83bb06a76e32e677de0ee69ce",
    "tx": "6361e8a81e51b05fab49562337507a3dd67239249f860ec1ceda915d8b8d77a9",
}
FAMILIES = ("level", "condition", "tail")
TERMS = ((0.0, 0.95), (0.4, 0.95), (0.9, 0.95), (1.25, 0.95), (0.4, 0.60), (0.9, 0.60))
CAP = 10_000_000
G = {}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def digest(p):
    return hashlib.sha256(
        json.dumps(p, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def plan():
    inputs = [PANEL / "cash/manifest.json", PANEL / "tx-final.parquet"]
    check([sha256_file(p) for p in inputs] == list(PIN.values()), "unbound tape")
    return dict(
        schema="intraday-opportunity-v2",
        inputs=PIN,
        capacity="TX one front-month, floor half, 08:46 through 13:30; shares 2019 top32 physical short fee + exact FIFO and terminal policy",
        start="2020-03-02",
        fit_end="2021-12-31",
        valid=[2022, 2023],
        historical=[2024, 2025],
        sealed=2026,
        code=sha256_file(Path(__file__)),
        ledger=[sha256_file(Path(inspect.getfile(m))) for m in (tx, cash)],
        architectures=FAMILIES,
        terms=TERMS,
        capital=CAP,
        selection="18 per asset, trailing prequential fit maximin halves from day 65, freeze heads, validate once per family. Require annual min >1bp per day and DD <=15%, no residual/default; otherwise cash. No retraining on review.",
        architecture="read once before fork, rolling sufficient statistics with expanding refit every 32 dates, share one head per family, one state per ledger, no differentiable or GPU tape",
        workers=18,
    )


def stock(years):
    manifest = json.loads((PANEL / "cash/manifest.json").read_bytes())
    out = []
    for yr in years:
        p = PANEL / "cash" / f"{yr}.pt"
        check(
            sha256_file(p) == manifest["blocks"][str(yr)]["sha256"], "stock slice hash"
        )
        obj = torch.load(p, map_location="cpu", weights_only=True)
        check(
            list(obj["symbols"]) == manifest["symbols"]
            and obj["source"] == manifest["source"],
            "projection",
        )
        out.append(obj)
    days = [day for o in out for day in o["days"]]
    a = {k: torch.cat([o["arrays"][k] for o in out]) for k in out[0]["arrays"]}
    sessions = tuple(cash.DayTradeCarrySession(**s) for o in out for s in o["sessions"])
    check(
        all(
            str(s.day) == day or str(s.day).isnumeric()
            for day, s in zip(days, sessions, strict=True)
        ),
        "session dates",
    )
    fees = out[0]["fees"]
    allowed = a["day_trade_eligible_mask"].bool() & a["tradable_mask"].bool()
    buy = allowed & a["day_trade_can_buy_open_mask"].bool()
    sell = (
        allowed
        & a["day_trade_can_sell_open_mask"].bool()
        & a["day_trade_can_short_open_mask"].bool()
    )
    first = torch.stack([s.entry_price for s in sessions]).double().numpy()
    last = a["close_prices"].double().numpy()
    vol = a["daily_volumes"].double().numpy()
    proxy = torch.stack([s.daily_proxy_mask.bool() for s in sessions])
    gap = torch.stack([s.source_gap_mask.bool() for s in sessions])
    return dict(
        days=days,
        labels=move(last, first),
        market=move(last, lag(last)),
        volume=vol,
        ledger=(sessions, fees, buy, sell, proxy),
        evidence=dict(
            rows=len(days),
            assets=32,
            proxy=int(proxy.sum()),
            source_gap=int(gap.sum()),
            eligible=int((buy | sell).sum()),
            entry_volume_positive=int(
                (torch.stack([s.entry_volume for s in sessions]) > 0).sum()
            ),
            fees=[float(f[0]) for f in fees],
        ),
    )


def future(years):
    table = pl.read_parquet(PANEL / "tx-final.parquet").filter(
        pl.col("date").dt.year().is_in(years)
        & (pl.col("date").cast(pl.String) >= "2020-03-02")
    )
    check(
        table["evidence"].str.starts_with("verified").all()
        and (table["product"] == "TX").all()
        and (table["multiplier"] == 200).all()
        and (table["fee"] == 60).all(),
        "unresolved execution evidence",
    )
    bars = np.asarray(table["bars"].to_list(), np.float64)
    days = list(map(str, table["date"].to_list()))
    check(bars.shape == (len(days), len(EVENT_MINUTES), 5), "event grid")
    label = move(bars[:, -1, 0:1], bars[:, 0, 0:1])
    volume = bars[:, :, 4].sum(1, keepdims=True)
    bars[:, :, 4] = np.floor(bars[:, :, 4] * 0.5)
    x = torch.zeros((len(days), 1, 2, TAPE_FIELDS), dtype=torch.float64)
    x[:, 0, 0, :3] = torch.tensor(
        table.select("multiplier", "fee", "tax").to_numpy(), dtype=x.dtype
    )
    x[:, 0, 0, 3:] = torch.from_numpy(bars.reshape(len(days), -1))
    return dict(
        days=days,
        labels=label,
        market=table["prior_move"].to_numpy().astype(float)[:, None],
        volume=volume,
        ledger=x,
        evidence=dict(
            rows=len(days),
            eligible=int((bars[:, 0, 4] > 0).sum()),
            events=list(EVENT_MINUTES),
            max_fee=float(x[:, 0, 0, 1].max()),
            taxes=sorted(set(table["tax"])),
        ),
    )


def move(y, x):
    ok = (y > 0) & (x > 0) & np.isfinite(y) & np.isfinite(x)
    return np.log(np.divide(y, x, out=np.full_like(y, np.nan, dtype=float), where=ok))


def lag(x):
    return np.vstack((np.full_like(x[:1], np.nan), x[:-1]))


def roll(x, n):
    # Prefix differences for every rolling mean/RMS across model families.
    c = np.concatenate((np.zeros_like(x[:1]), np.cumsum(x, axis=0)))
    indices = np.arange(len(x))
    return (c[indices + 1] - c[np.maximum(0, indices + 1 - n)]) / np.minimum(
        n, indices + 1
    )[:, None]


def features(market, labels, volume):
    raw = lag(market)
    r, d, v = [
        np.where(np.isfinite(z), z, 0)
        for z in (raw, lag(labels), lag(np.log1p(np.maximum(volume, 0))))
    ]
    rms = np.sqrt(roll(r * r, 32) + 1e-6)
    a = (r / rms).clip(-4, 4)
    b = (d / rms).clip(-4, 4)
    drift = roll(a, 6)
    liquid = (v - roll(v, 20)).clip(-3, 3)
    risk = np.sqrt(roll(a * a, 6) + 1e-6)
    shared = np.broadcast_to(np.mean(a, axis=1, keepdims=True), a.shape)
    base = [
        np.ones_like(r),
        a,
        b,
        drift,
        liquid,
        risk,
        (~np.isfinite(raw)).astype(float),
    ]
    return {
        "level": np.stack(base, -1),
        "condition": np.stack(
            base + [a * b, shared * drift, (a - shared) * risk, liquid * b, abs(a - b)],
            -1,
        ),
        "tail": np.stack(
            base
            + [
                np.minimum(a, 0) ** 2,
                np.maximum(a, 0) ** 2,
                drift * risk,
                abs(b) * liquid,
                np.minimum(shared, 0) * b,
            ],
            -1,
        ),
    }


def learn(x, y, fit):
    # Only finalized prior labels enter the expanding estimator. Each block is
    # scored by its predecessor. Review loads the last fit snapshot unchanged.
    out = np.zeros_like(y)
    dim = x.shape[-1]
    mat = np.zeros((dim, dim))
    rhs = np.zeros(dim)
    last = 0
    total = 0
    raw_ss = 0.0
    raw_n = 0
    for k in [*range(64, fit, 32), fit]:
        keep = np.isfinite(y[last:k])
        f = x[last:k][keep]
        target = np.clip(y[last:k][keep], -0.10, 0.10)
        mat += f.T @ f
        rhs += f.T @ target
        total += len(f)
        beta = np.linalg.solve(mat + np.eye(dim) * (0.03 * total + 1e-6), rhs)
        # Only earlier blocks may set this block's action threshold. For
        # the first forecast, derive RMS from the existing training Gram.
        variance = raw_ss / raw_n if raw_n else (beta @ mat @ beta) / max(total, 1)
        scale = float(np.sqrt(max(variance, 1e-18)))
        check(np.isfinite(scale), "nonfinite prediction scale")
        stop = min(k + 32, fit)
        raw = x[k:stop] @ beta
        out[k:stop] = raw / scale
        raw_ss += float(np.square(raw).sum())
        raw_n += raw.size
        last = k
    return out, dict(beta=beta.tolist(), scale=scale, n=total)


def action(z, band, budget):
    # Equal attention budget on at most three strong claims, no use of today's
    # volume, tradability, close, borrow availability or fills for ranking.
    strongest = np.argsort(-np.abs(z), axis=1, kind="stable")[:, :3]
    score = np.take_along_axis(z, strongest, axis=1)
    x = np.where(np.abs(score) > band, np.sign(score), 0)
    out = np.zeros_like(z)
    np.put_along_axis(
        out, strongest, budget * x / np.maximum(1, abs(x).sum(1, keepdims=True)), axis=1
    )
    return out


def measure(ret, turn):
    nav = np.exp(ret.cumsum())
    draw = 1 - nav / np.maximum.accumulate(np.r_[1.0, nav])[1:]
    x = np.expm1(ret)
    down = float(np.sqrt(np.mean(np.minimum(0, x) ** 2)))
    return dict(
        days=len(x),
        net=float(nav[-1] - 1),
        mdd=float(draw.max()),
        sharpe=float(x.mean() / x.std() * np.sqrt(252)) if x.std() > 0 else None,
        sortino=float(x.mean() / down * np.sqrt(252)) if down else None,
        bp=float(ret.mean() * 1e4),
        traded=int((turn > 0).sum()),
    )


@torch.inference_mode()
def replay(kind, tape, weights):
    n = len(weights)
    if kind == "tx":
        r = tx.run_tw_stock_futures_day_trade_integer_torch(
            torch.tensor(weights, dtype=torch.float64),
            tape[:n],
            initial_capital=CAP,
            scheduled_events=True,
            use_compile=False,
        )
        remain = r.residual_contract_quantities_history
        fills = r.contract_quantities_history
        check(bool((fills.round() == fills).all()), "non-integer contracts")
        last = float(r.final_equity_scale)
        alive = bool(r.final_alive)
        extra = dict(
            contracts=int(abs(fills).sum()),
            long=int((fills > 0).sum()),
            short=int((fills < 0).sum()),
            proxy_requests=0,
        )
    else:
        sessions, fees, buy, sell, proxy = tape
        w = torch.tensor(weights, dtype=torch.float64)
        mask = torch.where(w >= 0, buy[:n], sell[:n])
        b, s, f, rbt = fees
        r = cash.run_day_trade_carry_sessions(
            w,
            sessions[:n],
            can_enter=mask,
            buy_fee_rate=b,
            day_sell_fee_rate=s,
            normal_sell_fee_rate=f,
            rebate_rate=rbt,
            initial_capital=CAP,
            event_compression=True,
            require_minute_nav_grad=False,
        )
        remain = r.shares_history
        alive = bool(r.final_state.alive) and not bool(r.settlement_default.any())
        last = float(r.final_state.last_nav) / CAP
        extra = dict(proxy_requests=int(((w != 0) & mask & proxy[:n]).sum()))
    ret = r.strategy_returns.double().numpy()
    turn = r.turnovers.double().numpy()
    check(np.isfinite(ret).all() and np.isfinite(turn).all(), "nonfinite account")
    if alive:
        if kind == "tx":
            # Compare native FP32 account levels per transition, not just the terminal cumulative drift.
            levels = r.equity_scale_history.double().numpy()
            check(
                np.max(abs(np.diff(np.log(np.r_[1.0, levels])) - ret)) < 4e-7,
                "step identity",
            )
            extra["fp32_nav_drift"] = float(np.exp(ret.sum()) - last)
        check(
            np.isclose(np.exp(ret.sum()), last, rtol=8e-6 if kind == "tx" else 2e-7),
            "return identity",
        )
    return (
        ret,
        turn,
        dict(
            survived=alive,
            residual_days=int((remain.reshape(n, -1) != 0).any(1).sum()),
            last=last,
            **extra,
        ),
    )


def account(job):
    key, phase = job
    family, j = key.rsplit("-", 1)
    target = action(G["forecast"][family], *TERMS[int(j)])
    n = G["fit"] if phase == "fit" else len(G["days"])
    t = time.monotonic()
    ret, turn, metadata = replay(G["kind"], G["ledger"], target[:n])
    indices = np.arange(64, n) if phase == "fit" else np.arange(G["fit"], n)
    if phase == "historical":
        indices = np.arange(n)
    blocks = (
        np.array_split(indices, 2)
        if phase == "fit"
        else [
            indices[np.asarray([G["days"][i][:4] == year for i in indices])]
            for year in (("2022", "2023") if phase == "valid" else ("2024", "2025"))
        ]
    )
    stats = measure(ret[indices], turn[indices])
    score = min(measure(ret[b], turn[b])["bp"] for b in blocks)
    ok = metadata["survived"] and not metadata["residual_days"]
    root = G["root"] / phase
    np.savez(
        root / (key + ".npz"), ret=ret, turn=turn, w=target[:n], days=G["days"][:n]
    )
    return dict(
        key=key,
        score=score,
        ok=ok,
        stats=stats,
        ledger=metadata,
        elapsed=time.monotonic() - t,
    )


def choose(rows):
    ordered = sorted(
        [r for r in rows if r["ok"] and r["score"] > 1 and r["stats"]["mdd"] <= 0.15],
        key=lambda r: (-r["score"], r["key"]),
    )
    return ordered[0]["key"] if ordered else "cash"


def load(kind, years):
    data = (stock if kind == "cash" else future)(years)
    days = data["days"]
    check(
        days == sorted(set(days))
        and days[-1][:4] < "2026"
        and len(days)
        == sum(
            {2020: 211, 2021: 244, 2022: 246, 2023: 239, 2024: 242, 2025: 243}[y]
            for y in years
        ),
        "unmatched calendar",
    )
    return data


def run(kind, root):
    global G
    start = time.monotonic()
    G = load(kind, [2020, 2021, 2022, 2023])
    fit = sum(s < "2022" for s in G["days"])
    G.update(kind=kind, root=root, fit=fit)

    def calc():
        return features(G["market"], G["labels"], G["volume"])

    x = calc()
    heads = {}
    G["forecast"] = {}
    for family in FAMILIES:
        pred, head = learn(x[family], G["labels"], fit)
        pred[fit:] = (x[family][fit:] @ np.asarray(head["beta"])) / head["scale"]
        heads[family] = head
        G["forecast"][family] = pred
    atomic_write_json(
        root / "heads.json", dict(heads=heads, evidence=G["evidence"], fit=fit)
    )

    def work(phase, keys):
        (root / phase).mkdir()
        print(kind, phase, len(keys), round(time.monotonic() - start, 3), flush=True)
        with ProcessPoolExecutor(
            max_workers=min(len(keys), 18), mp_context=get_context("fork")
        ) as workers:
            rows = list(workers.map(account, [(k, phase) for k in keys]))
        atomic_write_json(root / (phase + ".json"), rows)
        return rows

    train = work("fit", [f"{k}-{j}" for k in FAMILIES for j in range(len(TERMS))])
    keys = [
        max(
            [r for r in train if r["ok"] and r["key"].startswith(k + "-")],
            key=lambda r: r["score"],
        )["key"]
        for k in FAMILIES
    ]
    atomic_write_json(root / "lock.json", keys)
    valid = work("valid", keys)
    for key in keys:
        with (
            np.load(root / "fit" / (key + ".npz")) as a,
            np.load(root / "valid" / (key + ".npz")) as b,
        ):
            for field in ("w", "ret", "turn"):
                check(np.array_equal(a[field], b[field][:fit]), "prefix " + field)
    pick = choose(valid)
    atomic_write_json(
        root / "selection.json",
        dict(keys=keys, selected=pick, control="flat", fallback="cash"),
    )
    prior = G
    G = load(kind, [2024, 2025])
    G.update(kind=kind, root=root, fit=0, forecast={})
    history = features(
        *[
            np.concatenate([prior[k][-96:], G[k]])
            for k in ("market", "labels", "volume")
        ]
    )
    for k, h in json.loads((root / "heads.json").read_bytes())["heads"].items():
        G["forecast"][k] = (history[k][96:] @ np.asarray(h["beta"])) / h["scale"]
    work("historical", keys)
    atomic_write_json(
        root / "summary.json",
        dict(
            seconds=time.monotonic() - start,
            historical=G["evidence"],
            selected=pick,
            sealed=True,
        ),
    )
    print(kind, pick, time.monotonic() - start, flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=("plan", "probe", "run"))
    p.add_argument("--expected")
    p.add_argument("--tag", default="intraday_v2")
    args = p.parse_args()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    study = plan()
    key = digest(study)
    print(key, flush=True)
    if args.mode == "plan":
        return
    if args.mode == "probe":
        for kind in ("tx", "cash"):
            d = load(kind, [2020, 2021, 2022, 2023])
            print(kind, d["evidence"], d["days"][0], flush=True)
            print(
                replay(
                    kind,
                    d["ledger"],
                    np.full((5, d["labels"].shape[1]), 0.91 / d["labels"].shape[1]),
                )[-1],
                flush=True,
            )
        return
    check(
        key == args.expected
        and os.environ.get("CONTAINER_ID") == "64811964"
        and args.tag.isidentifier(),
        "pin/peer",
    )
    root = ROOT / args.tag
    root.mkdir()
    atomic_write_json(root / "study.json", study)
    for kind in ("tx", "cash"):
        (root / kind).mkdir()
        run(kind, root / kind)


if __name__ == "__main__":
    main()
