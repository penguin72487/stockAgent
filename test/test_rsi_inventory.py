"""Regression checks for the offline marginal-inventory family."""

import numpy as np
import torch
import pytest
from types import SimpleNamespace
from stockagent.research import inventory_policy as ip
from stockagent.research.aqrs_tw import Observations
from stockagent.models import futures_account_policy as core
from scripts import run_rsi_inventory as o


def state(rows=211):
    gen = torch.Generator().manual_seed(401)
    x, y = torch.randn(2, rows, 14, generator=gen) * 0.02
    mask = torch.rand(rows, 14, generator=gen) > 0.31
    if rows > 11:
        mask[11] = False
    margin = 500.0 + torch.rand((rows, 14), generator=gen) * 30000.0
    return (
        Observations(x, y, mask),
        margin,
        torch.randn(int(mask.sum()), 3, generator=gen),
    )


def test_shared_rms_prefix_and_mask():
    obs, im, fields = state()
    ref = ip.features(obs, im, fields, fast=False)
    fast = ip.features(obs, im, fields, fast=True)
    assert all(torch.equal(fast[k], ref[k]) for k in ref)
    x, y, m = obs.stock.clone(), obs.future.clone(), obs.eligible.clone()
    x[56:] = 1e6
    y[56:] *= -10
    x[~m] = float("nan")
    check = ip.features(Observations(x, y, m), im, fields)
    for name in ("core", "interaction"):
        k = ref["i"] < 56
        assert torch.equal(check[name][k], ref[name][k])
    assert torch.equal(fast["rms_id"][:56], check["rms_id"][:56])


def test_cross_fitting_uses_only_matured_labels():
    s = ip.features(*state())
    t = s["i"]
    x = s["interaction"]
    y = torch.randn(len(t), 4, generator=torch.Generator().manual_seed(22))
    end = 211
    pred = []
    for fast in [True, False]:
        fit = ip.moments(x, y, t % 3 != 0, t, end, recent=True, fast=fast)
        pred.append(ip.predict(x, t, fit, end))
    assert torch.equal(pred[0], pred[1])
    assert not pred[0][t < 63].count_nonzero()
    y[t >= 62] += 100
    after = ip.predict(
        x, t, ip.moments(x, y, t % 3 != 0, t, end, recent=True, fast=True), end
    )
    assert torch.equal(pred[0][t < 126], after[t < 126])
    assert not torch.equal(pred[0][t >= 126], after[t >= 126])


def test_contract_transfer_not_slot_or_future_mask():
    ex = torch.zeros(3, 2, 38)
    ex[..., 1] = 1.0
    ex[..., 3:5] = 100.0
    ex[..., 5] = 1.0
    ex[1, 1, 29:32] = torch.tensor([1.0, 1.0, 1.0])
    ex[1, 1, 15] = 96.0
    ex[1, 1, 32] = 2.0
    ex[2, 0, 29:32] = torch.tensor([2.0, 1.0, 1.0])
    ex[2, 0, 15] = 100.0
    ex[1, 0, 3] = 1010.0
    meta = SimpleNamespace(
        execution=ex,
        observed=SimpleNamespace(eligible=torch.ones(3, 2, dtype=torch.bool)),
        calendar=SimpleNamespace(decision_indices=np.array([0, 1, 3])),
    )
    data = dict(
        i=torch.tensor([0, 1, 2]),
        j=torch.tensor([0, 1, 0]),
        price=torch.tensor([100.0, 100.0, 100.0]),
    )
    y, ok, t = ip.labels(data, meta, 3)
    assert ok.tolist() == [True, False] and t.tolist() == [0, 1]
    assert y[0, 1] == pytest.approx(0.06) and y[0, 2] == pytest.approx(0.01)
    ex[1, 1, 31] = 3.0
    assert not ip.labels(data, meta, 3)[1][0]


def resolve(center, old, band=0.006, enabled=True, qty_price=1000.0, budget=0.2):
    packet = torch.tensor([[center, 1.0, qty_price, band, 0.0, float(enabled), budget]])
    return float(
        ip.solve(
            packet,
            torch.tensor([old]),
            torch.tensor(100000.0),
            torch.tensor(True),
            torch.tensor(True),
            torch.ones(1, 3),
        )
    )


@pytest.mark.parametrize("h", [-3, 0, 1, 3])
def test_integer_marginal_value_matches_brute_force(h):
    for center in (-0.032, 0.001, 0.012, 0.034):
        w = resolve(center, h)
        value = lambda k: (
            -0.5 * (k * 0.01 - center) ** 2 - 0.006 * abs(k * 0.01 - h * 0.01)
        )
        assert value(round(w / 0.01)) == pytest.approx(
            max(map(value, range(-10, 11))), abs=1e-9
        )
    assert resolve(0.013, 1) == pytest.approx(0.01)
    assert resolve(0.004, 0) == 0
    assert resolve(0.2, 1, qty_price=30000.0) == 0
    assert abs(resolve(0.8, 10)) <= 0.200001


def test_policy_isolation_even_on_error():
    predicate = core.is_futures_account_policy_packet
    resolver = core.resolve_futures_account_policy
    assert not predicate(torch.zeros(1, 2, 7), exact_futures=True)
    with pytest.raises(RuntimeError):
        with ip.numerical_packet():
            assert core.is_futures_account_policy_packet(
                torch.zeros(1, 2, 7), exact_futures=True
            )
            assert not core.is_futures_account_policy_packet(
                torch.zeros(1, 2, 7), exact_futures=False
            )
            raise RuntimeError("abort")
    assert (
        core.resolve_futures_account_policy is resolver
        and core.is_futures_account_policy_packet is predicate
    )
    with pytest.raises(ValueError):
        ip.Policy.decode(
            dict(ip.Policy("joint", (0.0,) * 12).encode(), direction="sell")
        )


def test_fast_prepare_rejects_any_changed_eligible_source():
    data = SimpleNamespace(
        cfg=dict(periods=dict(fit=["2021-01-03", "2021-01-03", 1])),
        days=np.array(["2021-01-03"], dtype="datetime64[D]"),
        clock={},
    )
    for c in o.CLOCKS:
        data.clock[c] = dict(
            account_dates=data.days,
            account_only_mask=np.array([False]),
            candidate_mask=np.ones((1, 1), bool),
            candidate_features=np.zeros((1, 1, 31), "f4"),
        )
    data.clock["0900"]["candidate_features"][0, 0, 7] = 1.0
    with pytest.raises(ValueError, match="observable column"):
        o.twin(data, "fit", None)


def test_parallel_verification_rejects_stale_file_even_when_digest_is_unchanged(
    tmp_path,
):
    from concurrent.futures import Future
    from stockagent.research.inventory_throughput import ParallelSource, verify

    f = tmp_path / "input.npy"
    f.write_bytes(b"original")
    result = verify(f)
    loader = ParallelSource.__new__(ParallelSource)
    job = Future()
    job.set_result(result)
    loader.pins = {f: (result[1], job)}
    loader.read = {}
    other = tmp_path / "other.npy"
    other.write_bytes(f.read_bytes())
    other.replace(f)
    with pytest.raises(ValueError, match="stale"):
        loader.check(f, result[1])
    assert not loader.read


def test_split_clocks_retains_interventions_and_candidate_order():
    from concurrent.futures import ThreadPoolExecutor
    from stockagent.research.inventory_throughput import split_clocks

    engine = SimpleNamespace(
        CLOCKS=o.CLOCKS,
        run_arm=lambda policy, clock, condition: (policy, clock, condition),
    )
    with ThreadPoolExecutor(2) as pool:
        result = list(split_clocks(pool, engine, [4, 3], ["tied", "myopic"]))
        assert result[0]["0900"] == (4, "0900", "tied") and result[1]["0845"] == (
            3,
            "0845",
            "myopic",
        )
        with pytest.raises(ValueError):
            list(split_clocks(pool, engine, [1, 2], ["tied"]))


def test_development_only_plan_and_drift_rejection(tmp_path, monkeypatch):
    import json
    from scripts import audit_rsi_inventory as a

    def model(v):
        return dict(
            scores=dict(clocks={c: dict(net=v, mdd=-0.01, active=3) for c in o.CLOCKS})
        )

    sel = dict(
        study=a.STUDY, validation=dict(regime=model(0.1)), decision=dict(survivors=[])
    )
    interventions = dict(tied=model(0.15), myopic=model(0.08), no_inventory=model(0.09))
    for name, doc in [("selection.json", sel), ("interventions.json", interventions)]:
        (tmp_path / name).write_text(json.dumps(doc))
    monkeypatch.setattr(
        a, "PINS", {p.name: a.a.file_sha(p) for p in tmp_path.iterdir()}
    )
    result = a.proposal(tmp_path)
    assert not result["launch"] and len(result["architecture_only"]["guidance"]) == 3
    (tmp_path / "selection.json").write_text("{}")
    with pytest.raises(ValueError, match="development pin"):
        a.proposal(tmp_path)


def test_idle_prefix_reuse_protects_account_only_boundary():
    from stockagent.data.tw_futures_account_calendar import (
        build_futures_account_calendar,
    )
    from stockagent.research import inventory_throughput as perf

    dates = np.asarray(
        ["2024-02-02", "2024-02-05", "2024-02-06", "2024-02-15"], dtype="datetime64[D]"
    )
    only = np.array([False, False, True, False])
    calendar = build_futures_account_calendar(dates[~only], dates, only)
    market = SimpleNamespace(
        calendar=calendar,
        execution=torch.zeros((3, 4, 38)),
        events=torch.zeros((1, 4, 38)),
    )
    packet = torch.zeros(3, 4, ip.WIDTH)
    with torch.inference_mode(), ip.numerical_packet():
        prefix = perf.flat_prefix(market, 2, ip.WIDTH)
        packet[0, 0, 0] = 0.01
        with pytest.raises(ValueError, match="non-cash"):
            perf.continuation(market, packet, prefix)
        packet[0, 0, 0] = 0.0
        sliced = perf.continuation(market, packet, prefix)
        reference = perf.run_futures_account_calendar_torch(
            calendar,
            packet,
            market.execution,
            market.events,
            initial_capital=1e7,
            return_weights_history=True,
            return_margin_audit=False,
        )
        assert torch.equal(sliced.decision_log_returns, reference.decision_log_returns)
        assert len(sliced.account_ledger.strategy_returns) == 4
        for field in (
            "final_alive",
            "equity_scale_history",
            "contract_quantities_history",
            "residual_contract_quantities_history",
            "requested_weights_history",
        ):
            assert torch.equal(
                getattr(sliced.account_ledger, field),
                getattr(reference.account_ledger, field),
            )
