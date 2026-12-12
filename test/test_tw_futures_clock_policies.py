import numpy as np
import pytest
import torch

from stockagent.backtest.tw_futures_clock_overlay import match_contract_lanes
from stockagent.backtest.tw_futures_clock_policies import POLICIES, clock_policy_requests, session_coordinates
from stockagent.backtest.tw_futures_clock_policies import double_funded_clock_request
from stockagent.backtest.tw_futures_portfolio import _choose_funded_group_quantities, _funding_sum


def sample():
    ids = {"0845": np.array([[1, 2, 3], [2, 1, 4], [3, 1, 4]]),
           "0900": np.array([[2, 1, 3], [1, 4, 2], [4, 1, 3]])}
    weights = {"0845": [[.2, -.4, 0], [.3, .1, -.2], [.05, .1, -.1]],
               "0900": [[-.1, .5, .1], [.2, -.3, .45], [.15, -.3, .05]]}
    packets = {c: np.stack([np.array(w, dtype="f4"), np.ones((3, 3), dtype="f4")], -1) for c, w in weights.items()}
    forecasts = {c: np.array([[[.2, -.1, 1, 2], [-1, -.3, 3, 2], [.4, .2, .8, 1]]] * 3) for c in ids}
    equity = np.array([[5, 5], [4, 6], [7, 3]])
    return packets, ids, match_contract_lanes(ids["0845"], ids["0900"]), forecasts, equity, {c: [1, -2, .3] for c in ids}


@pytest.mark.parametrize("name", POLICIES)
def test_future_days_and_later_clock_cannot_change_an_earlier_decision(name):
    packets, ids, mapping, forecasts, equity, fit = sample()
    expected = clock_policy_requests(name, packets, ids, mapping, forecasts, equity, fit)
    for c in packets:
        np.testing.assert_array_equal(expected[c][..., 1], packets[c][..., 1])
        assert (np.abs(expected[c][..., 0]).sum(1) <= 1.000001).all()
        packets[c][2, :, 0] *= -1
        forecasts[c][2, :, :2] *= -1
    equity[2] = [9, 1]
    changed = clock_policy_requests(name, packets, ids, mapping, forecasts, equity, fit)
    for c in packets:
        np.testing.assert_array_equal(changed[c][:2], expected[c][:2])
    packets["0900"][..., 0] *= -1
    forecasts["0900"][..., :2] *= -1
    after = clock_policy_requests(name, packets, ids, mapping, forecasts, equity, fit)
    np.testing.assert_array_equal(after["0845"], changed["0845"])


def test_orthogonality_matched_margin_and_physical_inventory():
    packets, ids, mapping, forecasts, eq, fit = sample()
    def policy(name):return clock_policy_requests(name, packets, ids, mapping, forecasts, eq, fit)
    early = np.take_along_axis(packets["0845"][..., 0], mapping, axis=1)
    np.testing.assert_allclose(np.sum(early * policy("orthogonal_clock")["0900"][..., 0], 1), 0, atol=1e-7)
    for a in policy("matched_sides").values():
        np.testing.assert_allclose(a[..., 0].sum(axis=1), 0, atol=1e-7)
    # Yesterday's target for physical 1 was .2, not the target previously at today's slot.
    band=policy("clock_band")["0900"][..., 0]
    np.testing.assert_allclose(band[0], [-.1, .2, 0], atol=1e-7)
    np.testing.assert_allclose(band[1], [.2, -.2, .3], atol=1e-7)
    incorrect=mapping.copy();incorrect[0,0]=0
    with pytest.raises(ValueError,match="identity"):
        clock_policy_requests("orthogonal_clock",packets,ids,incorrect,forecasts,eq,fit)


def test_missing_and_discordant_horizons_never_generate_agreement():
    x,allowed=session_coordinates(np.array([[5.,-3.,1.,2.],[5.,3.,1.,0.]]))
    np.testing.assert_array_equal(allowed,[True,False])
    np.testing.assert_array_equal(x[:,2],0)


def test_leverage_uses_only_original_signed_budget_and_keeps_visibility():
    old = np.array([[[.1, 1], [-.2, 1], [0., 0]], [[.6, 1], [-.2, 1], [0., 1]]], dtype="f4")
    new = double_funded_clock_request(old)
    np.testing.assert_allclose(new[..., 0], [[.2, -.4, 0.], [.75, -.25, 0.]])
    np.testing.assert_array_equal(new[..., 1], old[..., 1])
    np.testing.assert_array_equal(double_funded_clock_request(old[:1]), new[:1])
    old[0, 2, 0] = .1
    with pytest.raises(ValueError, match="visibility"):
        double_funded_clock_request(old)


@pytest.mark.parametrize("margin", [True, False])
@pytest.mark.parametrize("equity,forced,hold", [(0.,False,False),(999.,False,True),(1e7,False,True),(105.,True,True)])
def test_sparse_funding_preserves_full_width_oracle(margin,equity,forced,hold):
    g=151;target=torch.zeros(g);target[[3,75,121]]=torch.tensor([90.,40.,10.])
    prior=torch.zeros((g,2),dtype=torch.long)
    if hold:prior[103,0]=2;prior[75,1]=-1
    valid=torch.ones((g,2),dtype=torch.bool);caps=torch.full((g,2),3,dtype=torch.long)
    collateral=torch.full((g,2),20.);fees=torch.full((g,2),.3333);reserve=collateral+fees
    allow=valid.clone();allow[75,1]=False
    args=(target,torch.sign(target),target/(equity or 1.),torch.tensor(equity),valid,valid,collateral,fees,caps,
          prior,reserve,torch.tensor(forced),allow if margin else None,valid if margin else None)
    oracle=_choose_funded_group_quantities(*args)
    with torch.inference_mode():actual=_choose_funded_group_quantities(*args)
    for a,b in zip(actual,oracle,strict=True):
        if b is None:assert a is None
        else:assert torch.equal(a,b)
    ix=torch.tensor([0,3,75,103,121]);v=torch.tensor([1.e7,0.1,1.125,0.5,2.])
    assert torch.equal(_funding_sum(v,(ix,g)),_funding_sum(torch.zeros(g).index_copy_(0,ix,v)))
