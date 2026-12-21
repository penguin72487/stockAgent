"""Audit an existing solvent, fully advancing portfolio. Cannot select baskets or create unverified fills."""

from __future__ import annotations
import torch
from stockagent.backtest.tw_futures_portfolio import _transfer_margin_inventory
from stockagent.data import tw_futures_margin as f
from stockagent.data.tw_futures_account_calendar import (
    aggregate_account_log_returns_to_decisions,
)
from stockagent.research.aqrs_tw import digest


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def transfer(q, x):
    return _transfer_margin_inventory(q, x, whole_contracts=True)


def components(chosen, previous, x):
    prior, event, ok = torch.vmap(transfer)(previous, x)
    check(ok.all(), "invalid inventory transfer")
    # Only use already reported, surviving portfolios. An incomplete forced close
    # would have defaulted in the authoritative executor and cannot use this shortcut.
    expiry = x[..., 2] > 0.5
    close = torch.where(expiry, chosen, 0)
    delta = chosen - prior
    net = chosen - close

    def money(q, value):
        check(torch.isfinite(value[q != 0]).all(), "missing valuation")
        return (q.float() * value.nan_to_num()).sum(1)

    gap = money(prior, x[..., 3] - x[..., f.PREVIOUS_MARK]) + event
    day = money(chosen, x[..., 4] - x[..., 3]) + money(
        close, x[..., f.TERMINAL_MARK] - x[..., 4]
    )
    entry = money(delta.abs(), x[..., 5] + x[..., 6])
    settle = money(close.abs(), x[..., 5] + x[..., 7])
    fees = money(delta.abs() + close.abs(), x[..., 5])
    traded = (
        delta.abs().float() * x[..., 3].nan_to_num()
        + close.abs().float() * x[..., f.TERMINAL_MARK].nan_to_num()
    ).sum(1)
    return dict(
        gap=gap,
        session=day,
        entry=entry,
        terminal=settle,
        fee=fees,
        traded=traded,
        residual_im=money(net, x[..., f.END_INITIAL]),
        chosen_im=money(chosen, x[..., f.INITIAL]),
        residual_lots=net.abs().sum(1),
        orders_lots=delta.abs().sum(1),
        exit_lots=close.abs().sum(1),
    )


@torch.inference_mode()
def audit(calendar, execution, chosen, expected, capital, *, return_evidence=False):
    check(
        expected["alive"]
        and chosen.dtype == torch.long
        and chosen.device.type == "cpu",
        "solvent CPU proof required",
    )
    check(
        execution.shape == (*chosen.shape, 38)
        and len(chosen) == len(calendar.dates) == expected["account_days"]
        and calendar.fingerprint == expected["calendar"],
        "wrong calendar",
    )
    check(digest(chosen.numpy()) == expected["lots_sha"], "unverified trajectory")
    carry = chosen.masked_fill(execution[..., 2] > 0.5, 0)
    previous = torch.cat([torch.zeros_like(carry[:1]), carry[:-1]])
    columns = []
    for start in range(0, len(chosen), 96):
        sl = slice(start, start + 96)
        columns.append(components(chosen[sl], previous[sl], execution[sl]))
    z = {k: torch.cat([row[k] for row in columns]) for k in columns[0]}
    # Keep the few path-dependent FP32 operations in the original order.
    wealth = torch.tensor(float(capital), dtype=torch.float32)
    logs = []
    turnover = []
    for gap, entry, day, terminal, traded in zip(
        *(z[k] for k in ("gap", "entry", "session", "terminal", "traded"))
    ):
        open_equity = wealth + gap
        end = open_equity - entry + day - terminal
        check(open_equity > 0 and end > 0, "out of scope portfolio")
        logs.append(torch.log1p(end / wealth - 1.0))
        turnover.append(traded / open_equity)
        wealth = end
    returns = aggregate_account_log_returns_to_decisions(calendar, torch.stack(logs))
    check(returns.double().tolist() == expected["log_returns"], "nonidentical net path")
    check(
        float(wealth / float(capital)) == expected["terminal"]
        and float(torch.stack(turnover).double().sum()) == expected["turnover"],
        "terminal or turnover mismatch",
    )
    if return_evidence:
        return returns, wealth / float(capital), torch.stack(turnover)
    return z
