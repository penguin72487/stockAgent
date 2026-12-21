"""Financial oracles for the compact two-stage controller."""
import numpy as np
import pytest
import torch

from stockagent.models.decision_control import (
    DecisionControl, risk_targets, plan, rebalance, resolve_control, MARGIN, NATIVE, compose_signals,
)
from stockagent.models.futures_account_policy import (
    is_futures_account_policy_packet, futures_account_policy_version, futures_account_policy_width,
    resolve_futures_account_policy,
)
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config
from stockagent.models.decision_rate import install
from stockagent.models.financial_transformer_futures import FinancialTransformerFuturesModel
from stockagent.data.factorized_panel import FactorizedPanelSlab
from stockagent.backtest.tw_futures_portfolio import run_tw_futures_portfolio_integer_torch
from test_tw_futures_margin import tape
from test_decision_rate import _market


def test_rank_one_solution_and_gradient():
    torch.manual_seed(39)
    x = torch.randn(3,9,2,dtype=torch.double,requires_grad=True)
    b = torch.randn(3,9,dtype=torch.double,requires_grad=True)
    mask = torch.rand(3,9) > .5
    mask[0] = False
    y = risk_targets(x,b,mask)
    f = b.masked_fill(~mask,0.)
    oracle = torch.linalg.solve(torch.eye(9)+f.unsqueeze(-1)*f.unsqueeze(-2),
                                x.masked_fill(~mask[...,None],0.))
    torch.testing.assert_close(y,oracle)
    for a,g in zip(torch.autograd.grad(y.square().sum(),(x,b)),
                   torch.autograd.grad(oracle.square().sum(),(x,b)),strict=True):
        torch.testing.assert_close(a,g)


def test_two_step_solution_matches_independent_grid_and_gradients():
    torch.manual_seed(43)
    a,b,h = torch.randn(3,32,dtype=torch.double,requires_grad=True).unbind()
    inertia,cost,cap = torch.rand(3,32,dtype=torch.double,requires_grad=True).unbind()
    center,band = plan(a,b,inertia,cost)
    w = rebalance(center,band,h,cap)
    def value(z):
        u = (b + z*inertia)/(1+inertia)
        return .5*((z-a).square()+(u-b).square()+inertia*(z-u).square())+cost*(z-h).abs()
    grid = torch.linspace(-1,1,5001,dtype=torch.double)[:,None]*cap
    assert torch.all(value(w) <= value(grid).amin(0)+1e-12)
    def solve(a,b,h,inertia,cost,cap):
        return rebalance(*plan(a,b,inertia,cost),h,cap)
    assert torch.autograd.gradcheck(solve,(a,b,h,inertia,cost,cap))
    assert torch.autograd.grad(w.sum(),b)[0].abs().sum()>0


@pytest.mark.parametrize("mode", ["state_control", "state_compose"])
def test_cash_permutation_empty_day_and_causality(mode):
    torch.manual_seed(28)
    m = DecisionControl(64,futures=False,mode=mode)
    x = torch.randn(5,80,64,requires_grad=True)
    mask = torch.rand(5,80)>.25
    mask[-1] = False
    w = m(x,mask,None)
    assert w[~mask].count_nonzero()==0 and w.abs().sum(1).max()<=1.
    index = torch.randperm(80)
    y = x.detach().clone()
    y[3:] = 1e4
    z = m(y[:,index],mask[:,index],None)
    torch.testing.assert_close(w[:3,index],z[:3],atol=1e-6,rtol=1e-5)
    w[:3].square().sum().backward()
    assert x.grad[3:].count_nonzero()==0
    assert all(p.grad is not None and p.grad.norm()>0 for p in m.parameters())


def test_account_no_trade_locked_inventory_and_valuation():
    row = torch.tensor([[.15,1.,100.,.6,.20,.05],[0.,0.,0.,0.,0.,0.]])
    def step(q,nav=1000.,alive=True,advance=True):
        return resolve_futures_account_policy(row,torch.tensor(q),torch.tensor(nav),initial_capital=1000.,
                 alive=torch.tensor(alive),advance=torch.tensor(advance),
                 previous_inventory_marks=torch.tensor([[1000.,100.,75.],[1000.,100.,75.]]))
    assert step([0,0])[0].item()==pytest.approx(.15)
    assert step([2,0])[0].item()==pytest.approx(.2)
    assert step([4,0])[0].item()==pytest.approx(.25)
    assert step([2,0],2000.)[0].item()==pytest.approx(.15)
    assert step([0,5])[0].item()==pytest.approx(.075)
    for y in (step([0,10]),step([0,0],advance=False),step([0,0],alive=False)):
        assert y.count_nonzero()==0
    # An interior held request transmits both inventory and NAV adjoints.
    q = torch.tensor([2.,0.],requires_grad=True)
    nav = torch.tensor(1000.,requires_grad=True)
    v = resolve_control(row,q,nav,True,True,detach_state=False)
    gq,gnav = torch.autograd.grad(v[0],(q,nav))
    torch.testing.assert_close(gq,torch.tensor([.1,0.]))
    assert gnav.item()==pytest.approx(-.0002)


def test_checkpoint_and_shape_are_distinct():
    assert futures_account_policy_width(None,output_mode="projection_l1",state_control=True)==6
    assert futures_account_policy_version(6)==6
    x=torch.zeros(2,7,6)
    assert is_futures_account_policy_packet(x,exact_futures=True)
    assert not is_futures_account_policy_packet(x)
    fields=_project_temporal_basis_model_config(dict(decision_rate_mode="state_control"))
    assert fields["decision_rate_contract"]["control"]["futures_steps"]==2
    with pytest.raises(ValueError):
        futures_account_policy_width(None,output_mode="projection_l1",state_control=True,market_only=True)


def test_six_field_packet_reaches_public_loss_and_applies_before_gap():
    from stockagent.backtest.simulator import run_backtest_torch
    from stockagent.training.loss import risk_aware_loss

    # Day two carries the actual number of lots through a no-trade band.
    p = torch.zeros(3,1936,6)
    p[:,0] = torch.tensor([.15,1.,100.,.4,.20,.05])
    p[1,0] = torch.tensor([.08,1.,100.,.4,.16,.08])
    p.requires_grad_()
    x = tape(3,1936)
    x[:,1:,1] = 0
    x[1,0,3:5] += 2
    x[2,0,4] += 10
    mask = torch.ones(3,1936,dtype=torch.bool)
    returns = torch.zeros(3,1936)
    bench = torch.zeros(3)
    common = dict(execution_mode="tw_stock_context_futures_portfolio",
                  portfolio_activation="pre_normalized",day_trade_execution_initial_capital=10_000.,
                  futures_portfolio_recoverable_backward=True,long_only=False)
    result = run_backtest_torch(p,returns,mask,bench,0.,0.,overnight_returns=x,**common)
    assert result.futures_contract_quantities_history[:2,0].tolist()==[15,15]
    assert result.requested_weights_history[1,0].item()==pytest.approx(.15)
    assert result.futures_account_policy_packet.shape==p.shape
    loss = risk_aware_loss(p,returns,mask,benchmark_returns=bench,buy_fee_rate=0.,
            sell_fee_rate=0.,objective="log_utility",overnight_log_returns=x,
            concentration_weight=0.,gamma_turnover=0.,**common)
    torch.testing.assert_close(loss.detach(), -252*result.strategy_returns.mean(),rtol=1e-6,atol=1e-6)
    loss.backward()
    assert torch.isfinite(p.grad).all()
    assert p.grad[...,4:].abs().sum()>0


@pytest.mark.parametrize("mode", ["state_control", "state_compose"])
@pytest.mark.parametrize("futures",[True,False])
def test_controller_accepts_single_compiled_graph(futures,mode):
    model=DecisionControl(64,futures=futures,references=futures,mode=mode)
    x=torch.randn(4,9,64,requires_grad=True)
    valid=torch.ones(4,9,dtype=torch.bool)
    ctx=None
    if futures:
        f=torch.zeros(4,9,MARGIN+5+model.extra)
        f[...,MARGIN-1:MARGIN+5]=torch.tensor([1001.,100.,.1,.075,.02,1.])
        ctx=dict(candidate_features=f,candidate_mask=valid)
    compiled=torch.compile(model,backend="eager",fullgraph=True)
    y=compiled(x,valid,ctx)
    torch.testing.assert_close(y,model(x,valid,ctx))
    y.square().sum().backward()
    assert x.grad is not None and torch.isfinite(x.grad).all()


@pytest.mark.parametrize("mode", ["state_control", "state_compose"])
def test_causal_contracts_physical_state_and_gradients(mode):
    torch.manual_seed(503)
    model=DecisionControl(64,futures=True,mode=mode)
    x=torch.randn(3,8,64,requires_grad=True)
    tradable=torch.ones(3,8,dtype=torch.bool)
    f=torch.zeros(3,8,MARGIN+5)
    f[...,1:NATIVE]=torch.randn(3,8,NATIVE-1)
    f[...,NATIVE]=torch.arange(8)
    f[...,MARGIN-1:] = torch.tensor([1001.,100.,.1,.075,.02,1.])
    mask=tradable.clone()
    mask[:,7]=False
    packet=model(x,tradable,dict(candidate_features=f,candidate_mask=mask))
    y=f.clone()
    y[1:,:,:NATIVE]=1.e5
    alt=model(x,tradable,dict(candidate_features=y,candidate_mask=mask))
    torch.testing.assert_close(packet[0],alt[0])
    assert packet.shape==(3,8,6) and packet[:,7].count_nonzero()==0
    assert packet[...,3].sum(1).max()<=1.
    execs=tape(3,8)
    execs[:,:,4]+=torch.arange(8)*.5-2
    execs[...,5]=.5
    def run(p,back):
        return run_tw_futures_portfolio_integer_torch(p,execs,initial_capital=100000.,
                                                       recoverable_backward=back)
    exact=run(packet.detach(),False)
    result=run(packet,True)
    for name in ("strategy_returns","contract_quantities_history","turnovers","margin_audit_history",
                 "final_equity_scale","final_alive"):
        torch.testing.assert_close(getattr(result,name),getattr(exact,name),rtol=0,atol=0)
    assert result.contract_quantities_history.count_nonzero()>0
    (-result.strategy_returns.sum()).backward()
    assert x.grad.norm()>0 and torch.isfinite(x.grad).all()
    assert all(p.grad is not None and p.grad.norm()>0 for p in model.parameters())
    assert model.readout[-1].weight.grad[5].norm()>0
    if mode == "state_compose":
        assert torch.all(model.readout[-1].weight.grad[-4:].norm(dim=-1)>0)


def test_composition_oracle_and_no_masked_gradient():
    v = torch.randn(2,4,4,dtype=torch.double,requires_grad=True)
    g = torch.randn_like(v,requires_grad=True)
    m = torch.tensor([[True,False,True,True],[False]*4])
    y = compose_signals(v, g, m)
    ids = [0,2,3]
    avg = v[0,ids].mean(dim=0)
    unscaled = []
    for j in ids:
        delta = v[0,j]-avg
        candidates = torch.stack((avg[:2],delta[:2],delta[2:]*avg[2:].tanh(),avg[:2]*0))
        unscaled.append(g[0,j,:3].softmax(0) @ candidates[:3])
    z = torch.stack(unscaled)
    expected = (z / (z.square().mean(0)+.05**2).sqrt()).tanh()
    expected *= (1-g[0,ids].softmax(-1)[:,3:4])
    torch.testing.assert_close(y[0,ids], expected)
    abstain=g.detach().clone()
    abstain[...,3]=1000
    assert not compose_signals(v,abstain,m).count_nonzero()
    assert not compose_signals(v*0,g,m).count_nonzero()
    assert not y[~m].count_nonzero()
    assert torch.autograd.gradcheck(lambda x,z:compose_signals(x,z,m),(v,g))
    y.sum().backward()
    assert not v.grad[~m].count_nonzero() and not g.grad[~m].count_nonzero()
    config = _project_temporal_basis_model_config({"decision_rate_mode":"state_compose"})
    assert config["decision_rate_contract"]["control"]["abi"]=="state_compose_v2"


@pytest.mark.filterwarnings("ignore:Sparse CSR tensor support")
def test_issuer_signal_reaches_control_through_real_slab(tmp_path):
    features=_market(tmp_path)
    model=FinancialTransformerFuturesModel(lookback=32,num_features=96,num_symbols=9,
        d_model=64,attention_mode="market_token",num_market_tokens=2,temporal_heads=2,
        temporal_layers=0,use_time_pos=False,use_symbol_pos=False,portfolio_mode="long_short",
        portfolio_output_mode="projection_l1",center_long_short_logits=False,
        futures_denomination_hard_projection=False, futures_margin_budget_output=True,
        futures_margin_amount_context=True, futures_notional_score_coordinates=True,
        futures_account_state_feedback=True, futures_causal_account_policy=True,
        feature_bottleneck_dim=0,dropout=0.,return_aux=False,input_dropout=0.,candle_dropout=0.,
        candle_projection_fp32=True,factorized_sparse_projection=True,factorized_compact_projection=True,
        factorized_sparse_cache_bytes=1024**2,factorized_input_compile=False)
    install(model,"state_control")
    f=torch.zeros(2,1936,MARGIN+5)
    f[:,:6,1:NATIVE]=torch.randn(2,6,NATIVE-1)
    f[:,:6,NATIVE]=torch.arange(6)
    f[...,MARGIN-1:]=torch.tensor([1001.,100.,.1,.075,.02,1.])
    ctx=dict(candidate_features=f,candidate_mask=torch.arange(1936).expand(2,-1)<6)
    actions=model.forward_from_panel_slab(FactorizedPanelSlab(features,np.arange(33)),
        torch.ones(2,9,dtype=torch.bool),return_aux=False,portfolio_context=ctx)
    assert actions.shape==(2,1936,6)
    actions[...,0].square().sum().backward()
    assert model.candle_encoder.joint_projection.proj.weight.grad.norm()>0
    assert model.decision_rate.retention.weight.grad.norm()>0
    assert model.decision_control.readout[-1].weight.grad.norm()>0
