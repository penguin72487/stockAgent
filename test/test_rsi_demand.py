"""Causality, symmetry, whole contracts, and fail-closed numerical selection."""

import json
import numpy as np
import pytest
import torch
from stockagent.research.aqrs_tw import Observations
from stockagent.research import demand_policy as p
from scripts import run_rsi_demand as owner
from scripts import audit_rsi_demand as checker

CFG = json.loads(checker.CONFIG.read_bytes())
LAYOUTS = p.make_layouts(CFG["encoders"])


def fixture():
    rng = torch.Generator().manual_seed(15)
    a, b = torch.randn((2, 40, 32), generator=rng) * 0.02
    mask = torch.rand((40, 32), generator=rng) > 0.35
    mask[11] = False
    mask[39] = True
    a[~mask] = float("nan")
    cash = 1e4 + torch.rand(mask.shape, generator=rng) * 1e5
    return a, b, mask, cash


def action(model, a, b, mask, cash):
    packed = p.pack(Observations(a, b, mask), cash, 1e7)
    return model.request(packed, 0.2)


@pytest.mark.parametrize("family", LAYOUTS)
def test_pit_reflection_and_parameter_handoff(family):
    a, b, m, im = fixture()
    policy = p.Policy.decode(owner.draws(CFG, LAYOUTS[family], 0, [])[0])
    y = action(policy, a, b, m, im)
    assert torch.equal(y[:21], action(policy, a[:21], b[:21], m[:21], im[:21]))
    assert torch.count_nonzero(y) > 0 and torch.count_nonzero(y[~m]) == 0
    assert (y.abs().sum(1) <= 0.200001).all()
    if family not in {"gate", "gate_lots"}:
        assert torch.equal(y, -action(policy, -a, -b, m, im))
    if family == "gate":
        assert torch.equal(
            y,
            owner.NumericPolicy(p.GATE, policy.params).request(
                Observations(a, b, m), 0.2
            ),
        )
    with pytest.raises(ValueError):
        p.Policy.decode(dict(policy.encode(), forecast=0.5))
    with pytest.raises(ValueError):
        p.Policy.decode(dict(policy.encode(), parameters=[float("nan")] * 12))


def test_reference_cost_prefix_tie_and_cash():
    w = torch.tensor(
        [[0.05, -0.05, 0], [0.01, 0.02, -0.03], [0, 0, 0], [0.01, 0.01, 0.02]]
    )
    c = torch.tensor(
        [[0.09, 0.09, 0.02], [0.007, 0.05, 0.02], [0.1, 0.1, 0.1], [0.09, 0.10, 0.06]]
    )
    y = p.allocate_lots(w, c)
    assert torch.count_nonzero(y[[0, 2, 3]]) == 0
    assert torch.allclose(y[1], torch.tensor([0.015, 0, -0.045]))
    assert torch.all((y == 0) | (y.abs() >= c - 1e-7))
    assert torch.all(y.abs().sum(1) <= w.abs().sum(1) + 1e-7)
    assert torch.equal(p.allocate_lots(-w, c), -y)
    with pytest.raises(ValueError):
        p.allocate_lots(w, c * 0)
    with pytest.raises(ValueError):
        a, b, m, im = fixture()
        action(p.Policy(LAYOUTS["gate"], (1.0,) * 12), a, b, m, im * 0)


def test_layout_accepts_no_commands():
    with pytest.raises(ValueError):
        p.make_layouts(
            dict(CFG["encoders"], first=dict(CFG["encoders"]["first"], direction="buy"))
        )
    with pytest.raises(ValueError):
        p.Policy(dict(LAYOUTS["split"], lot_aware="false"), (1.0,) * 12)
    for stage in ("diagnostic", "review", "timing", "final"):
        with pytest.raises(ValueError):
            owner.score({}, [], stage, CFG["evaluation"])


def test_selection_must_clear_every_cell_and_can_abstain():
    def row(k, v, mdd, alive=True):
        return dict(
            family=k,
            id=k,
            scores=dict(minimum=v, worst_bp=4.0, worst_mdd=mdd, alive=alive),
        )

    cases = [
        row("boundary", 1.0, -0.01),
        row("tail", 5.0, -0.16),
        row("ruin", 8.0, 0.0, False),
    ]
    result = owner.decide(cases, CFG["evaluation"])
    assert result == checker.independently_choose(cases) and result["choice"] == "cash"
    cases.extend([row("twin", 1.2, -0.15), row("best", 1.2, -0.1)])
    result = owner.decide(cases, CFG["evaluation"])
    assert result == checker.independently_choose(cases)
    assert result["choice"] == "best" and result["armed"] is False


def test_changed_ledger_and_changed_dates_are_rejected():
    a = dict(
        long=[True],
        short=[False],
        both=[False],
        active=[True],
        log_returns=[0.1],
        terminal=1.0,
        account_days=1,
        action_sha="x" * 64,
        lots_sha="y" * 64,
    )
    with pytest.raises(ValueError, match="reconciliation"):
        checker.certify(a, 1)
    with pytest.raises(ValueError, match="not all"):
        checker.certify(a, 2)


def test_validation_score_never_counts_fit_pnl():
    day = ["2018-01-02", "2019-01-02", "2021-01-04"]
    rows = {
        k: dict(
            log_returns=[0.8, 0.01, 0.02],
            active=[1] * 3,
            long=[1] * 3,
            short=[0] * 3,
            both=[0] * 3,
            alive=True,
        )
        for k in checker.CLOCKS
    }
    rules = CFG["evaluation"]
    expected = owner.score(rows, day, "validation", rules)
    assert expected["minimum"] == pytest.approx(100)
    rows["0900"]["log_returns"][0] = -0.8
    assert expected == owner.score(rows, day, "validation", rules)
    rows["0900"]["log_returns"][2] = -0.001
    assert owner.score(rows, day, "validation", rules)["minimum"] == pytest.approx(-10)


def test_reload_is_an_operation_on_the_same_slice():
    from scripts.benchmark_rsi_demand import source_period

    assert source_period("reload") == source_period("diagnostic") == "diagnostic"
    with pytest.raises(KeyError):
        source_period("review")


def test_certified_trajectory_charges_entry_and_terminal_and_keeps_overnight():
    from stockagent.data.tw_futures_account_calendar import (
        build_futures_account_calendar,
    )
    from stockagent.research.demand_attribution import audit, digest

    dates = np.asarray(["2021-02-05", "2021-02-17"], dtype="datetime64[D]")
    cal = build_futures_account_calendar(dates, dates, np.zeros(2, dtype=bool))
    q = torch.ones(2, 1, dtype=torch.long)
    ex = torch.zeros(2, 1, 38)
    ex[:, :, 5:8] = torch.tensor([2.0, 1.0, 2.0])
    ex[:, 0, 3:5] = torch.tensor([[100.0, 110.0], [120.0, 125.0]])
    ex[1, 0, 15] = 110.0
    ex[1, 0, 2] = 1.0
    ex[1, 0, 24] = 125.0
    ex[1, 0, 29:32] = 1.0
    start = torch.tensor(1.0e7)
    mid = start + 7
    end = mid + 11
    proof = dict(
        alive=True,
        account_days=2,
        calendar=cal.fingerprint,
        lots_sha=digest(q.numpy()),
        terminal=float(end / start),
        turnover=float(100 / start) + float(125 / (mid + 10)),
        log_returns=[
            float(torch.log1p(mid / start - 1)),
            float(torch.log1p(end / mid - 1)),
        ],
    )
    record = audit(cal, ex, q, proof, 1e7)
    assert record["residual_lots"].tolist() == [1, 0]
    assert record["fee"].tolist() == [2.0, 2.0]
    assert record["entry"].tolist() == [3.0, 0.0]
    assert record["terminal"].tolist() == [0.0, 4.0]
    assert record["gap"].tolist() == [0.0, 10.0]
    with pytest.raises(ValueError, match="unverified"):
        audit(cal, ex, -q, proof, 1e7)
    with pytest.raises(ValueError, match="net path"):
        audit(cal, ex, q, dict(proof, log_returns=[0.0, 0.0]), 1e7)


def test_next_plan_works_on_a_development_only_directory(monkeypatch, tmp_path):
    from scripts import plan_rsi_demand as planner

    def stub(k, lots, net):
        return dict(
            policy=dict(parameters=[k], layout=dict(lot_aware=lots)),
            scores=dict(
                minimum=net,
                clocks={c: dict(net=net, mdd=net - 0.9) for c in checker.CLOCKS},
            ),
        )

    rows = {"left": stub(1, False, 0.03)}
    fixture = {
        "selection.json": dict(
            study=checker.IDENTITY, validation=rows, decision=dict(survivors=[])
        ),
        "fixed-pairs.json": {"left_toggle": stub(1, True, -0.02)},
        "fit-lock.json": rows,
    }
    for k, v in fixture.items():
        (tmp_path / k).write_text(json.dumps(v))
    monkeypatch.setattr(
        planner, "PINS", {k: checker.file_sha(tmp_path / k) for k in fixture}
    )
    result = planner.build(tmp_path)
    assert result["questions"][0]["cases"] == 2 and not result["launch"]
    (tmp_path / "selection.json").write_text("{}")
    with pytest.raises(ValueError, match="receipt"):
        planner.build(tmp_path)
