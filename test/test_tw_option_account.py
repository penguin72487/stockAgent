import pytest
import torch

from stockagent.backtest.tw_option_account import (
    OptionAccountState, book_option_account_event, settle_option_account_event,
)


def tensor(values):
    return torch.tensor(values,dtype=torch.float64)


def initial(n=5):
    return OptionAccountState(tensor(100_000.),tensor(100_000.),tensor([0.]*n),torch.tensor(True))


def settle(state,**overrides):
    n=state.contracts.numel()
    args=dict(settlement_mask=torch.ones(n,dtype=torch.bool),
        settlement_cash_twd_per_contract=tensor([0.]*n),
        settlement_tax_twd_per_contract=tensor([0.]*n),
        settlement_fee_twd_per_contract=tensor([0.]*n),
        continuing_mark_values_twd=tensor([float('nan')]*n),
        expiry_event_ns=torch.full((n,),1_000_000_000,dtype=torch.int64),
        source_available_ns=torch.full((n,),2_000_000_000,dtype=torch.int64),
        event_ns=torch.tensor(2_000_000_000,dtype=torch.int64))
    return settle_option_account_event(state,**(args|overrides))


def test_premium_cash_carry_marks_and_expiry_reconcile_for_multiple_physical_options():
    q=tensor([2.,-1.,0.,0.,0.])
    opened=book_option_account_event(initial(),contracts=q,cash_flow_twd=tensor(-6030.),
        mark_values_twd=tensor([5000.,4000.,float('nan'),float('nan'),float('nan')]),
        financial_cost_twd=tensor(30.))
    assert opened.state.cash.item()==93970. and opened.state.equity.item()==99970.
    marked=book_option_account_event(opened.state,contracts=q,cash_flow_twd=tensor(0.),
        mark_values_twd=tensor([6000.,3500.,float('nan'),float('nan'),float('nan')]),
        financial_cost_twd=tensor(0.))
    assert marked.state.cash.item()==93970. and marked.state.equity.item()==102470.
    ended=settle(marked.state,settlement_cash_twd_per_contract=tensor([7000.,3000.,0.,0.,0.]),
        settlement_tax_twd_per_contract=tensor([20.,20.,0.,0.,0.]))
    assert ended.state.cash.item()==104910. and ended.state.equity.item()==104910.
    assert ended.financial_cost_twd.item()==60. and ended.gross_pnl_twd.item()==2500.
    torch.testing.assert_close(ended.state.contracts,torch.zeros(5,dtype=torch.float64))
    cumulative=(1+opened.net_return)*(1+marked.net_return)*(1+ended.net_return)-1
    assert cumulative.item()==pytest.approx(.0491)


@pytest.mark.parametrize('quantity,cash,expected_return',[(1.,90000.,-.1),(-1.,110000.,.1)])
def test_zero_payoff_expires_without_a_fake_quote_or_exercise_tax(quantity,cash,expected_return):
    state=OptionAccountState(tensor(cash),tensor(100000.),tensor([quantity]),torch.tensor(True))
    event=settle(state)
    assert event.net_return.item()==pytest.approx(expected_return)
    assert event.state.cash.item()==cash and event.state.contracts.item()==0.


@pytest.mark.parametrize('fault',['early_expiry','early_publication','missing_clock','fractional_tax',
                                  'zero_payoff_tax','missing_cash','fractional_contract'])
def test_expiry_rejects_unproved_clocks_cash_and_statutory_contract_amounts(fault):
    state=OptionAccountState(tensor(90000.),tensor(100000.),tensor([1.]),torch.tensor(True))
    kwargs={}
    if fault=='early_expiry':kwargs=dict(event_ns=torch.tensor(900_000_000,dtype=torch.int64))
    elif fault=='early_publication':kwargs=dict(event_ns=torch.tensor(1_500_000_000,dtype=torch.int64))
    elif fault=='missing_clock':kwargs=dict(source_available_ns=torch.tensor([0],dtype=torch.int64))
    elif fault=='fractional_tax':kwargs=dict(settlement_cash_twd_per_contract=tensor([10.]),settlement_tax_twd_per_contract=tensor([.5]))
    elif fault=='zero_payoff_tax':kwargs=dict(settlement_tax_twd_per_contract=tensor([1.]))
    elif fault=='missing_cash':kwargs=dict(settlement_cash_twd_per_contract=tensor([float('nan')]))
    else:state=OptionAccountState(state.cash,state.equity,tensor([.5]),state.alive)
    with pytest.raises(RuntimeError):settle(state,**kwargs)


def test_missing_source_on_an_unheld_option_does_not_block_the_account():
    state=initial(2)
    event=settle(state,source_available_ns=torch.zeros(2,dtype=torch.int64),
        settlement_cash_twd_per_contract=tensor([float('nan')]*2))
    assert event.state.equity.item()==100000. and event.net_return.item()==0.


def test_only_expiring_legs_are_removed_and_remaining_marks_still_need_sources():
    state=OptionAccountState(tensor(90000.),tensor(100000.),tensor([1.,1.]),torch.tensor(True))
    kwargs=dict(settlement_mask=torch.tensor([True,False]),
        settlement_cash_twd_per_contract=tensor([4000.,float('nan')]),
        continuing_mark_values_twd=tensor([float('nan'),6000.]))
    event=settle(state,**kwargs)
    torch.testing.assert_close(event.state.contracts,tensor([0.,1.]))
    assert event.state.cash.item()==94000. and event.state.equity.item()==100000.
    kwargs['continuing_mark_values_twd']=tensor([float('nan')]*2)
    with pytest.raises(RuntimeError,match='valuation'):settle(state,**kwargs)


@pytest.mark.parametrize('start_quantity',[0.,1.])
def test_whole_forward_option_account_preserves_the_selected_surrogate_gradient(start_quantity):
    target=tensor([start_quantity]).requires_grad_()
    q=target+(target.round()-target).detach()
    state=initial(1)
    opened=book_option_account_event(state,contracts=q,cash_flow_twd=-q.sum()*100.,
        mark_values_twd=tensor([100.]),financial_cost_twd=tensor(0.))
    marked=book_option_account_event(opened.state,contracts=q,cash_flow_twd=tensor(0.),
        mark_values_twd=tensor([120.]),financial_cost_twd=tensor(0.))
    loss=-torch.log(marked.state.equity/state.equity)
    loss.backward()
    assert target.grad is not None and torch.isfinite(target.grad).all() and target.grad.item()<0.
    assert marked.state.equity.item()==100000.+20.*start_quantity
    assert target.grad.item()==pytest.approx(-20./marked.state.equity.item())


@pytest.mark.parametrize('start_quantity',[0.,1.])
def test_cash_expiry_preserves_known_deliverable_gradient_at_zero_integer_position(start_quantity):
    target=tensor([start_quantity]).requires_grad_()
    q=target+(target.round()-target).detach()
    state=initial(1)
    opened=book_option_account_event(state,contracts=q,cash_flow_twd=-q.sum()*100.,
        mark_values_twd=tensor([100.]),financial_cost_twd=tensor(0.))
    ended=settle(opened.state,settlement_cash_twd_per_contract=tensor([120.]))
    ended.state.equity.backward()
    assert ended.state.equity.item()==100000.+20.*start_quantity
    assert target.grad.item()==pytest.approx(20.)
    assert ended.state.contracts.item()==0.


def test_unobserved_unheld_expiry_has_no_deliverable_gradient():
    target=tensor([0.]).requires_grad_()
    q=target+(target.round()-target).detach()
    state=OptionAccountState(tensor(100000.),tensor(100000.),q,torch.tensor(True))
    ended=settle(state,settlement_cash_twd_per_contract=tensor([120.]),
        source_available_ns=torch.tensor([0],dtype=torch.int64))
    ended.state.equity.backward()
    assert target.grad.item()==0.


def test_default_is_absorbing_across_later_marks_and_cash_events():
    state=OptionAccountState(tensor(5000.),tensor(1000.),tensor([-1.]),torch.tensor(True))
    dead=book_option_account_event(state,contracts=state.contracts,cash_flow_twd=tensor(0.),
        mark_values_twd=tensor([6000.]),financial_cost_twd=tensor(0.))
    assert dead.state.equity.item()==-1000. and dead.net_return.item()==-2.
    later=book_option_account_event(dead.state,contracts=tensor([10.]),cash_flow_twd=tensor(1e9),
        mark_values_twd=tensor([1.]),financial_cost_twd=tensor(0.))
    assert not later.state.alive.item() and later.state.equity.item()==-1000.
    assert later.net_return.item()==0. and later.state.contracts.item()==0.
