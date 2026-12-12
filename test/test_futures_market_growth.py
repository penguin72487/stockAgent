from types import SimpleNamespace

import numpy as np
import pytest
import torch

from stockagent.training.return_adjoint import (
    observed_training_tx_factor, return_adjoint_contract, return_adjoint_weights,
    trajectory_metric_loss, tx_market_growth_loss,
)


@pytest.mark.parametrize("multi", [False, True])
def test_fee_net_market_growth_matches_explicit_rolling_book_and_vjp(multi):
    gen = np.random.default_rng(2011)
    m = gen.normal(0.001, 0.01, size=91)
    r = 0.6 * m + gen.normal(0., 0.01, size=len(m))
    objective = "trajectory_tx_multihorizon_growth" if multi else "trajectory_tx_independent_growth"

    def reference(x):
        value = -252 * x.mean() + 0.25 * np.corrcoef(np.expm1(x),np.expm1(m))[0,1]**2
        if multi:
            cost = [252/h * np.maximum(0., -np.convolve(x,np.ones(h),"valid")).mean() for h in (5,63)]
            value += .25 * np.mean(cost)
        return value

    market = torch.tensor(m, requires_grad=True)
    value, weights = return_adjoint_weights(torch.tensor(r),objective,(0,len(r)),benchmark=market)
    assert value.item() == pytest.approx(reference(r), abs=1e-12)
    policy_direction = gen.normal(size=len(r))
    expected = (reference(r + 1e-7*policy_direction)-reference(r-1e-7*policy_direction))/2e-7
    assert np.dot(-252/len(r)*weights.numpy(),policy_direction) == pytest.approx(expected, rel=1e-6,abs=1e-7)
    assert market.grad is None
    assert return_adjoint_contract(objective,dated_futures=True)["model_forward_passes"] == 2
    with pytest.raises(ValueError,match="single chronological account"):
        trajectory_metric_loss(torch.tensor(r),objective,(0,3,len(r)),benchmark=market)


def test_market_factor_never_uses_validation_values_or_padding_in_training():
    daily = SimpleNamespace(benchmark_log_returns=np.array([3.,1.,2.,4.,5.]),
                            benchmark_observed_returns_mask=np.array([False,True,True,True,True]))
    rows = np.array([1,2]); validation = [np.array([3,4])]
    value = observed_training_tx_factor(daily,rows,validation,"cpu")
    daily.benchmark_log_returns[3:] = -9.
    torch.testing.assert_close(observed_training_tx_factor(daily,rows,validation,"cpu"),value)
    assert value.tolist() == [1.,2.]
    for invalid in [np.array([0,1]),np.array([1,1]),np.array([2,1]),np.array([1,5])]:
        with pytest.raises(ValueError,match="observed TX"):
            observed_training_tx_factor(daily,invalid,validation,"cpu")
    daily.benchmark_observed_returns_mask[3]=False
    with pytest.raises(ValueError,match="observed TX"):
        observed_training_tx_factor(daily,rows,validation,"cpu")


@pytest.mark.parametrize("market", [np.array([-.05, .02, -.01, .03, -.03]), np.full(5, .01)])
def test_stress_shortfall_and_max_log_drawdown_adjoint(market):
    objective = "trajectory_tx_downside_shortfall"
    actual = np.array([-.011, .019, -.006, .004, -.002])

    def reference(x):
        base = tx_market_growth_loss(torch.tensor(x), torch.log1p(torch.tensor(market)),
                                     "trajectory_tx_independent_growth").item()
        state = np.r_[0., np.cumsum(x)]
        stress = np.minimum(market, 0.) ** 2
        shortfall = np.average(np.maximum(-x, 0.), weights=stress) if stress.any() else 0.
        return base + 126. * shortfall + .5 * np.max(np.maximum.accumulate(state) - state)

    value, weights = return_adjoint_weights(torch.tensor(actual), objective, (0, len(actual)),
                                            benchmark=torch.log1p(torch.tensor(market)))
    assert value.item() == pytest.approx(reference(actual), abs=1e-12)
    direction = np.array([.3, .5, -.7, .8, 1.1])
    expected = (reference(actual + 1e-7 * direction) - reference(actual - 1e-7 * direction)) / 2e-7
    assert np.dot(-252 / len(actual) * weights.numpy(), direction) == pytest.approx(expected, rel=1e-6)


@pytest.mark.parametrize("signs", [[1,-1,0,1,-1], [0,0,0,0,0], [1,0,1,1,1]])
def test_regime_growth_and_adjoint_match_independent_finite_difference(signs):
    objective = "trajectory_tx_regime_growth"
    r = np.array([.004, -.005, .002, .001, -.003])
    m = np.array(signs) * .01
    def reference(x):
        value = tx_market_growth_loss(torch.tensor(x), torch.tensor(m), "trajectory_tx_multihorizon_growth").item()
        if (m > 0).any() and (m < 0).any():
            value += 126. * (x.mean() - min(x[m > 0].mean(),x[m < 0].mean()))
        return value
    val, w = return_adjoint_weights(torch.tensor(r), objective, (0,len(r)), benchmark=torch.tensor(m))
    assert val.item() == pytest.approx(reference(r))
    grad = np.array([(reference(r + row*1.e-7)-reference(r - row*1.e-7))/2.e-7 for row in np.eye(len(r))])
    np.testing.assert_allclose(w.numpy() * (-252./len(r)),grad,atol=1.e-7,rtol=1.e-6)
    assert return_adjoint_contract(objective,dated_futures=True)["abi"] == "dated_tx_worst_regime_growth_v1"


def test_market_loss_prices_either_sign_and_cash_has_a_growth_gradient():
    objective="trajectory_tx_independent_growth"
    market = torch.tensor([.01,-.01,.02,-.02],dtype=torch.float64)
    for sign in (-1,1):
        r=torch.log1p(sign * market)
        loss=tx_market_growth_loss(r,torch.log1p(market),objective)
        assert float(loss + 252*r.mean()) == pytest.approx(.25)
    r=torch.zeros_like(market,requires_grad=True)
    value=tx_market_growth_loss(r,market,objective)
    value.backward()
    assert value.item()==0 and torch.all(r.grad == -63.)
    with pytest.raises(FloatingPointError):
        tx_market_growth_loss(r,torch.full_like(market,float("nan")),objective)


def test_validation_curve_restarts_rolling_windows_at_each_fold_boundary():
    from stockagent.training.trainer import _batched_loss_from_backtest_segments
    objective="trajectory_tx_multihorizon_growth"
    g=torch.Generator().manual_seed(71)
    r=torch.randn(150,generator=g,dtype=torch.float64)*.008
    m=torch.randn(150,generator=g,dtype=torch.float64)*.013
    args=dict(gamma_sharpe=1.,gamma_excess=0.,gamma_cvar=0.,cvar_alpha=.05,
              gamma_drawdown=0.,drawdown_target=0.,gamma_turnover=0.,gamma_underperformance=0.,
              excess_target=0.,cvar_budget=0.,drawdown_budget=0.,turnover_budget=0.,gamma_cvar_budget=0.,
              gamma_drawdown_budget=0.,gamma_turnover_budget=0.,objective=objective)
    actual=_batched_loss_from_backtest_segments(r,m,torch.zeros_like(r),[0,69,150],**args)
    expected=torch.stack([tx_market_growth_loss(r[s],m[s],objective) for s in (slice(0,69),slice(69,None))])
    torch.testing.assert_close(actual.double(),expected,atol=1e-6,rtol=1e-6)
