from types import SimpleNamespace

import pytest
import torch

from stockagent.models.cross_sectional_all_futures import CrossSectionalAllFuturesModel
from stockagent.training.multiobjective import TASK_OBJECTIVES
from stockagent.training.return_adjoint import (
    ReturnAdjointTape, return_adjoint_contract, task_return_gradients, trajectory_metric_loss,
)


@pytest.mark.parametrize("raw", [
    [0.], [.01, .02, .01], [0., 0., 0., 0.],
    [.03, -.02, .02, -.02, .04], [-.01, .01, -.01, 0.], [-1000., 0., 1e-8],
    [1e-7, -1e-8, 0., 2e-8], torch.randn(177, generator=torch.Generator().manual_seed(52)).mul(.01),
])
def test_continuous_task_seeds_match_independent_losses(raw):
    leaf = torch.as_tensor(raw, dtype=torch.float64).requires_grad_(True)
    values, seeds = task_return_gradients(leaf, (0, len(leaf)))
    for i, objective in enumerate(TASK_OBJECTIVES):
        value = trajectory_metric_loss(leaf, objective, (0, len(leaf)))
        grad, = torch.autograd.grad(value, leaf)
        torch.testing.assert_close(values[i], value, rtol=1e-12, atol=1e-13)
        torch.testing.assert_close(seeds[i], grad, rtol=1e-10, atol=1e-11)
    assert not seeds.requires_grad


def test_replay_has_exact_primal_live_vjp_and_keeps_padding_inert():
    ref = torch.tensor([[[.1, 1.], [.03, 1.]]])
    r = torch.tensor([.01], dtype=torch.float64)
    tape = ReturnAdjointTape.create(1, ref.device, expected=r, expected_actions=ref, replay_recorded_market=True)
    current = torch.cat([ref + torch.tensor([1e-7, 0.]), torch.zeros_like(ref)]).requires_grad_()
    tape.record_actions(0, current[:1])
    bound = tape.market_packet_for_replay(0, current)
    assert torch.equal(bound[:1], ref) and torch.equal(bound[1:], current[1:])
    (g,) = torch.autograd.grad(bound[:1].sum(), current)
    assert torch.equal(g[0],torch.ones_like(g[0])) and g[1].count_nonzero() == 0
    tape.record(0,r,torch.ones_like(r,dtype=torch.bool))
    torch.testing.assert_close(tape.finish(),r)
    assert tape.actions is None and 0 < tape.action_errors.item() < 5e-7
    for bad in (ref + .001, ref + torch.tensor([0.,-1.]), ref * float("nan")):
        tape.reset_recording()
        tape.record_actions(0,bad)
        tape.record(0,r,torch.ones_like(r,dtype=torch.bool))
        with pytest.raises(RuntimeError,match="fixed market policy"):
            tape.finish()
    tape.reset_recording()
    tape.record_actions(0,ref)
    tape.record(0,r+.000371,torch.ones_like(r,dtype=torch.bool))
    with pytest.raises(RuntimeError,match="policy_action_max_abs_error=0;"):
        tape.finish()


def test_missing_action_measurement_is_explicit_and_abi_is_opt_in():
    r=torch.zeros(1,dtype=torch.float64)
    tape=ReturnAdjointTape.create(1,r.device,expected=r)
    tape.record(0,r+.000371,torch.ones_like(r,dtype=torch.bool))
    with pytest.raises(RuntimeError,match="policy_action_max_abs_error=unavailable"):
        tape.finish()
    objective="trajectory_mgda_l2_parameter"
    assert "policy_replay" not in return_adjoint_contract(objective,dated_futures=True)
    assert return_adjoint_contract(objective,dated_futures=True,recorded_market_packet=True)["policy_replay"]["visibility"]=="exact"


def test_fraction_conserves_signed_signal_and_learns_only_from_multiple_contracts():
    stock=torch.tensor([[[.8],[-.6],[.4]]],requires_grad=True)
    ix=torch.tensor([[0,0,0,1,1,2,2]])
    valid=torch.tensor([[1,1,1,1,1,0,0]],dtype=torch.bool)
    front=torch.tensor([[1,0,0,0,1,0,0]],dtype=torch.bool)
    def route(mode, logit=None):
        model=SimpleNamespace(futures_underlying_score=mode,futures_underlying_score_weight=torch.ones(1,1),
                              issuer_preference_logit=logit)
        return CrossSectionalAllFuturesModel._linked_issuer_scores(model,stock,ix,valid,front if mode!="own" else None)
    a,b=route("own"),route("own_preferred")
    x=route("own_half_preferred")
    p=torch.tensor(0.,requires_grad=True)
    learned=route("own_learned_preference",p)
    torch.testing.assert_close(x,(a+b)/2)
    torch.testing.assert_close(learned,x)
    sums=torch.zeros(1,3).scatter_add(1,ix,learned)
    torch.testing.assert_close(sums,torch.tensor([[.8,-.6,0.]]))
    gp,=torch.autograd.grad(learned[0,0],p,retain_graph=True)
    torch.testing.assert_close(gp,(b[0,0]-a[0,0])*.25)
    torch.testing.assert_close(torch.autograd.grad(sums.sum(),p)[0],torch.tensor(0.),atol=1e-7,rtol=0.)
