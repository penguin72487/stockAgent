"""Outcome-based regression checks for numerical opportunity research."""

from types import SimpleNamespace as NS

import numpy as np
import torch
import polars as pl
import pytest

from scripts import run_rsi_intraday as day
from scripts import fit_rsi_reservation as later
from scripts import audit_rsi_opportunity_clock as clock
from scripts import audit_rsi_opportunity as check
from stockagent.research import opportunity_policy as o


def samples():
    n, width = 11, 6
    tape = torch.zeros(n, width, 38)
    tape[:, :, 3:5] = 100
    tape[:, :, 15] = 100
    tape[:, :, 29] = torch.arange(1, width + 1)
    tape[:, :, 30:32] = 1
    tape[0, :, [1, 8, 18, 19]] = 1
    tape[1, 0, [1, 8, 18]] = 1
    tape[2, 0, [1, 8, 19]] = 1
    tape[3, 1, 2] = 1
    tape[1, 2, 1] = 1
    tape[1, 2, 19] = 1
    tape[1, 3, 29] = 0
    tape[1, 4, 30] = 2
    mask = torch.zeros(n, width, dtype=torch.bool)
    mask[0] = True
    i, j = mask.nonzero(as_tuple=True)
    unknown = np.zeros((n, width), bool)
    unknown[1, 5] = True
    state = dict(i=i, j=j, price=torch.ones(len(i)) * 100)
    market = NS(
        execution=tape,
        observed=NS(eligible=mask),
        calendar=NS(decision_indices=np.arange(n)),
    )
    return state, market, unknown, n


def test_opposite_side_and_integer_exit_not_just_any_print():
    targets = o.duration_targets(*samples())
    b, s = targets["buy"], targets["sell"]
    assert b["stats"]["next_day"] == 1 and s["stats"]["next_day"] == 0
    assert s["stats"]["distribution"][1] == 1
    assert s["stats"]["expiry"] == s["stats"]["censored"] == 1
    assert s["stats"]["excluded"] == 3
    assert s["rows"].tolist() == [0, 1, 2]
    # The moments API admits t only from t+2. The t+10 result closes before t+11.
    assert s["mature"].tolist() == [9, 9, 9]
    assert s["values"][:, 0].tolist() == pytest.approx([0.2, 0.3, 1.0])


def test_duplicate_mapping_not_a_fill_and_intervening_account_day_excluded():
    args = samples()
    args[1].execution[1, 1, 29] = 1
    assert o.successors(args[1].execution.numpy())[1, 0] == -1
    args[1].calendar.decision_indices[1:] += 1
    with pytest.raises(ValueError, match="no observable"):
        o.duration_targets(*args)


def test_wait_labels_never_cross_the_maturity_boundary():
    from stockagent.research.inventory_policy import moments

    # Day 63 is not available to a fit whose first prediction is made at 63.
    t = torch.tensor([61, 62])
    x = torch.ones(2, 2)
    y = torch.ones(2, 4)

    def run(fast):
        return moments(
            x, y, torch.ones(2, dtype=torch.bool), t, 126, recent=True, fast=fast
        )

    b = run(True)
    y[1] *= 33
    c = run(True)
    assert (
        torch.equal(c, run(False))
        and torch.equal(b[:2], c[:2])
        and not torch.equal(b[2], c[2])
    )


def test_gap_and_rule_categories_are_disjoint():
    rows = pl.DataFrame(
        dict(
            status=[
                "unverified_execution_quarantined",
                "daily_not_executable",
                "daily_not_executable",
                "daily_not_executable",
                "verified_no_window_trade",
            ]
            + ["observed_minute"] * 6,
            entry_volume=[0, 0, 0, 0, 0, 2, 1, 2, 2, 2, 2],
            outright_volume=[2, None, 0, None, 2, 2, 2, 2, 2, 2, 2],
            official_row_observed=[True, False] + [True] * 9,
        )
    )
    x = np.zeros((11, 38))
    x[6:, 1] = 1
    x[8:, 8] = 1
    x[9:, 18] = 1
    x[10, 19] = 1
    r = clock.counts(rows, x, np.ones(len(x), bool))
    assert set(r["waterfall"].values()) == {1}
    assert r["positive_capacity"] == 2


@pytest.mark.parametrize("family", day.FAMILIES)
def test_day_scores_are_causal_and_refit_does_not_touch_future(family):
    rng = np.random.default_rng(734)
    p, y, v = [rng.normal(0, 0.02, (197, 4)) for _ in range(3)]

    def calc():
        return day.features(p, y, v)[family]

    x = calc()
    a, h = day.learn(x, y, 130)
    for data in (p, y, v):
        data[130:] = 1234.0
    nxt = calc()
    b, j = day.learn(nxt, y, 130)
    assert np.array_equal(nxt[:131], x[:131])
    assert h == j and np.array_equal(a, b)
    y[64:96] = np.nan
    assert np.array_equal(day.learn(calc(), y, 130)[0][:65], a[:65])


def test_exact_tx_fees_and_missing_exit_fail_closed():
    tape = torch.zeros((1, 1, 2, day.TAPE_FIELDS), dtype=torch.float64)
    tape[0, 0, 0, :3] = torch.tensor([200.0, 60.0, 0.00002])
    bars = tape[0, 0, 0, 3:].view(-1, 5)
    bars[:, :4] = 10000
    bars[:, 4] = 1
    w = np.array([[0.25]])
    logs, turn, info = day.replay("tx", tape, w)
    # One 2m contract. Both the entry and the market exit cost 60 plus 40.
    assert info["contracts"] == 1 and not info["residual_days"] and turn[0] > 0
    assert np.expm1(logs[0]) * 1e7 == pytest.approx(-200.0, abs=0.01)
    bars[1:, 4] = 0
    assert not day.replay("tx", tape, w)[2]["survived"]


def test_lower_bound_can_choose_cash_or_a_unique_proposal():
    x = np.array([[[1.0], [2.0]]])
    w = np.array([[[0.22], [-0.5]]])
    for uncertainty, want, choice in [(3.0, 0.0, -1), (0.0, -0.5, 1)]:
        a, i = later.decide(x, w, dict(b=[1.0], cov=[[uncertainty]]))
        assert a.item() == want and i.item() == choice
    assert (
        day.choose([dict(key="x", score=1.0, ok=True, stats=dict(mdd=0.01))]) == "cash"
    )


def test_closed_plan_never_reads_later_holdouts(monkeypatch):
    if not (check.BASE / "overnight.sha256").exists():
        pytest.skip("external run evidence")
    from pathlib import Path
    from scripts import report_rsi_opportunity as report

    original = Path.open

    def guarded(p, *args, **kwargs):
        if p.is_relative_to(check.ROOT):
            assert not set(p.parts).intersection({"historical", "review", "diagnostic"})
            assert p.name not in (
                "history.json",
                "history.npz",
                "historical.json",
                "report.json",
                "summary.json",
            )
        return original(p, *args, **kwargs)

    monkeypatch.setattr(Path, "open", guarded)
    out = report.proposal()
    assert not out["launch"] and not out["armed"] and out["through"] == "2023-12-29"
