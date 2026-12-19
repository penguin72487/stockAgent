"""Causal exposure limits for signed integer futures policies."""
import torch
import pytest

from stockagent.models.decision_control import (
    CONTRACT, MARGIN, NATIVE, DIRECTIONS, DecisionControl, risk_limits, rebalance,
)
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config


def panel():
    f = torch.zeros(3, 4, MARGIN + 5)
    f[..., MARGIN-1:MARGIN+5] = torch.tensor([1001., 100., .1, .075, .02, 1.])
    f[..., 1] = .02
    f[..., NATIVE] = torch.arange(4)
    mask = torch.tensor([[1,1,0,0],[0,1,1,0],[0,0,0,0]], dtype=torch.bool)
    f[~mask] = float("nan")
    return f, mask


def test_budget_sides_and_reversal():
    f, mask = panel()
    w = mask.float() / 2
    x = torch.tensor([[1.,-1.,1.,0.]]).repeat(3,1)
    def weights(d):
        return risk_limits(w,x,torch.zeros_like(w),1.,f,mask,d)[0]
    neutral, trend, reverse = map(weights,(0,1,-1))
    torch.testing.assert_close(neutral, w * .1)
    assert trend[0,0] > neutral[0,0] > reverse[0,0] > 0
    assert trend[0,1] < neutral[0,1] < reverse[0,1]
    f[..., 1].neg_()
    torch.testing.assert_close(weights(1), reverse)
    for v in [neutral, trend, reverse]:
        assert v[~mask].count_nonzero() == 0
        assert (v.sum(-1) <= .100001).all()


def test_missing_volatility_never_means_zero_risk():
    f, mask = panel()
    f[..., MARGIN+4] = 0.
    for d in (-1,0,1):
        w = mask.float()/2
        torch.testing.assert_close(risk_limits(w,w,torch.zeros_like(w),1.,f,mask,d)[0],w*.02)


def test_nonbinding_risk_preserves_actions_even_when_unused_capital_is_large():
    f, mask = panel()
    weight = mask.float()/2
    center = torch.tensor([[.06, -.02, .08, 0.]]).expand_as(weight)
    radius = torch.full_like(weight, .01)
    cap, c, b = risk_limits(weight, center, radius, .25, f, mask, 0)
    old = weight*.25
    for held in (-1., -.002, 0., .003, 1.):
        h = torch.full_like(weight, held)
        torch.testing.assert_close(rebalance(c,b,h,cap),rebalance(center*old,radius*old,h,old))
    assert cap.sum(1).max() < .025


@pytest.mark.parametrize("mode", DIRECTIONS)
def test_shock_bound_gradient_and_no_future_input(mode):
    torch.manual_seed(82)
    model = DecisionControl(16, futures=True, mode=mode)
    f, mask = panel()
    f[1,1,MARGIN+1] = .2
    x = torch.randn(3,4,16,requires_grad=True)
    def act(a, fields):
        return model(a,mask,dict(candidate_features=fields,candidate_mask=mask))
    packet = act(x, f)
    flat, eligible, _, cap, center, band = packet.unbind(-1)
    assert torch.isfinite(packet).all() and packet[~mask].count_nonzero() == 0
    assert torch.equal(eligible.bool(), mask) and (flat.abs() <= cap).all()
    risk = (.02/f[..., MARGIN+1]).masked_fill(~mask, 0.)
    assert ((cap*risk).sum(-1) <= .020001).all()
    assert (cap.sum(-1) <= 1.).all() and (band>=0).all()
    perm = [2,1,3,0]
    shuffled = model(x,mask,dict(candidate_features=f[:,perm],candidate_mask=mask[:,perm]))
    torch.testing.assert_close(shuffled, packet[:,perm])
    g = f.clone()
    g[1:,:,1] = -.25
    torch.testing.assert_close(act(x, g)[0],packet[0],rtol=0,atol=0)
    (center.sum()+flat.sum()+band.sum()).backward()
    for grad in (x.grad,model.readout[-1].weight.grad,model.budget.weight.grad):
        assert torch.isfinite(grad).all() and grad.norm()>0
    with pytest.raises(ValueError, match="futures"):
        DecisionControl(16, futures=False, mode=mode)


def test_contract_distinguishes_old_and_new_semantics():
    def spec(mode):
        d = _project_temporal_basis_model_config({"decision_rate_mode":mode})
        return d["decision_rate_contract"]["control"]
    assert spec("state_control") == CONTRACT
    assert {spec(k)["allocation"]["direction"] for k in DIRECTIONS} == {0,1,-1}
