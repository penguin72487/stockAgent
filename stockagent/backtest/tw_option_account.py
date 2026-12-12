"""Shared premium-cash option account events over fixed physical identities.

Contract selection, executable fills, dated margins/taxes, and original expiry
evidence belong to the source/execution adapters. This layer books their cash
and valuation events, preserving positions across dates. A valuation or cash
settlement never becomes a market fill. All monetary inputs are in TWD.
"""
from __future__ import annotations

from dataclasses import dataclass
import torch

OPTION_ACCOUNT_EVENT_ABI = 'tw_option_premium_cash_physical_account_event_v1'


@dataclass(frozen=True, slots=True)
class OptionAccountState:
    cash: torch.Tensor
    equity: torch.Tensor
    contracts: torch.Tensor
    alive: torch.Tensor

    def detached(self) -> OptionAccountState:
        return OptionAccountState(cash=self.cash.detach().clone(), equity=self.equity.detach().clone(),
            contracts=self.contracts.detach().clone(), alive=self.alive.detach().clone())


@dataclass(frozen=True, slots=True)
class OptionAccountEvent:
    state: OptionAccountState
    net_return: torch.Tensor
    gross_pnl_twd: torch.Tensor
    financial_cost_twd: torch.Tensor
    cash_flow_twd: torch.Tensor


def require_option_account(predicate: torch.Tensor, message: str) -> None:
    """A device assertion avoids a host synchronization at every event."""
    torch._assert_async(predicate.reshape(()), message)


def book_option_account_event(state: OptionAccountState, *, contracts: torch.Tensor,
        cash_flow_twd: torch.Tensor, mark_values_twd: torch.Tensor,
        financial_cost_twd: torch.Tensor, whole_contracts: bool = True) -> OptionAccountEvent:
    """Book one already sourced event and include the full prior-NAV gap.

    Mark changes do not change cash. Premium trades and expiry cash settlement
    do change cash, exactly once. Explicit ``whole_contracts=False`` is only for
    the existing continuous two-leg research adapter.
    """
    if (contracts.ndim != 1 or contracts.shape != state.contracts.shape
            or mark_values_twd.shape != contracts.shape
            or cash_flow_twd.numel()!=1 or financial_cost_twd.numel()!=1):
        raise ValueError('option account event requires aligned physical legs and scalar cash/cost')
    if type(whole_contracts) is not bool:
        raise ValueError('option whole-contract policy must be explicit')
    dtype = torch.float64 if state.cash.dtype==torch.float64 else torch.float32
    device = state.cash.device
    q=contracts.to(device=device,dtype=dtype)
    prior_q=state.contracts.to(device=device,dtype=dtype)
    cash=state.cash.to(dtype=dtype).reshape(())
    prior_equity=state.equity.to(device=device,dtype=dtype).reshape(())
    alive=state.alive.to(device=device,dtype=torch.bool).reshape(())
    change=cash_flow_twd.to(device=device,dtype=dtype).reshape(())
    cost=financial_cost_twd.to(device=device,dtype=dtype).reshape(())
    marks=mark_values_twd.to(device=device,dtype=dtype)
    require_option_account((~alive | (torch.isfinite(q)&torch.isfinite(prior_q))).all(),
        'option account quantities must be finite')
    if whole_contracts:
        require_option_account((~alive | ((q==q.round()) & (prior_q==prior_q.round()))).all(),
            'option account requires whole physical contracts')
    require_option_account(~alive | (torch.isfinite(cash)&torch.isfinite(prior_equity)
        &(prior_equity>0)&torch.isfinite(change)&torch.isfinite(cost)&(cost>=0)),
        'live option account requires finite prior cash/equity and event cash/cost')
    require_option_account((~alive | (q==0) | (torch.isfinite(marks)&(marks>=0))).all(),
        'held option lacks a finite event valuation')
    q=torch.where(alive,q,torch.zeros_like(q))
    change=torch.where(alive,change,torch.zeros_like(change))
    cost=torch.where(alive,cost,torch.zeros_like(cost))
    # An unknown unheld leg must not produce 0*NaN. Retain known marks at q=0:
    # their marginal asset value is essential to an integer-quantity surrogate
    # gradient, otherwise the account sees only the premium payment at entry.
    values=torch.where(torch.isfinite(marks)&(marks>=0),marks,torch.zeros_like(marks))
    cash_after=cash+change
    equity=cash_after+(q*values).sum()
    require_option_account(~alive | torch.isfinite(equity),'option account valuation overflowed')
    still_alive=alive&torch.isfinite(equity)&(equity>0)
    ending_q=torch.where(still_alive,q,torch.zeros_like(q))
    ending_cash=torch.where(still_alive,cash_after,equity)
    returns=torch.where(alive,equity/prior_equity.clamp_min(torch.finfo(dtype).tiny)-1.,
                        torch.zeros_like(prior_equity))
    return OptionAccountEvent(OptionAccountState(ending_cash,equity,ending_q,still_alive),
        returns,equity+cost-prior_equity,cost,change)


def settle_option_account_event(state: OptionAccountState, *, settlement_mask: torch.Tensor,
        settlement_cash_twd_per_contract: torch.Tensor, settlement_tax_twd_per_contract: torch.Tensor,
        settlement_fee_twd_per_contract: torch.Tensor, continuing_mark_values_twd: torch.Tensor,
        expiry_event_ns: torch.Tensor, source_available_ns: torch.Tensor,
        event_ns: torch.Tensor) -> OptionAccountEvent:
    """Settle whole held legs from explicit dated final-cash inputs.

    Product-specific adapters must supply actual cash deliverables and the
    applicable per-contract statutory rounded tax; TXO point-value or tax rules
    cannot stand in for adjusted stock, ETF, gold, or foreign-currency terms.
    No bid/ask, trade turnover, or filled-order record is invented at expiry.
    """
    n=state.contracts.shape
    arrays=(settlement_mask,settlement_cash_twd_per_contract,settlement_tax_twd_per_contract,
        settlement_fee_twd_per_contract,continuing_mark_values_twd,expiry_event_ns,source_available_ns)
    if state.contracts.ndim!=1 or any(x.shape!=n for x in arrays) or event_ns.numel()!=1:
        raise ValueError('option expiry inputs must align to the complete physical account')
    if settlement_mask.dtype!=torch.bool or any(x.dtype!=torch.int64 for x in
            (expiry_event_ns,source_available_ns,event_ns)):
        raise ValueError('option expiry requires a boolean mask and original int64 event clocks')
    device=state.cash.device
    dtype=torch.float64 if state.cash.dtype==torch.float64 else torch.float32
    q=state.contracts.to(device=device,dtype=dtype)
    mask=settlement_mask.to(device=device)
    clock=event_ns.to(device=device).reshape(())
    expiry=expiry_event_ns.to(device=device);known=source_available_ns.to(device=device)
    selected=mask&(q!=0)&state.alive.to(device=device,dtype=torch.bool)
    require_option_account((~selected | ((expiry>0)&(known>0)&(clock>=expiry)&(clock>=known))).all(),
        'option final cash cannot precede expiry or source availability')
    cash=settlement_cash_twd_per_contract.to(device=device,dtype=dtype)
    tax=settlement_tax_twd_per_contract.to(device=device,dtype=dtype)
    fee=settlement_fee_twd_per_contract.to(device=device,dtype=dtype)
    valid_cash=(torch.isfinite(cash)&(cash>=0)&torch.isfinite(tax)
        &(tax>=0)&(tax==tax.round())&torch.isfinite(fee)&(fee>=0))
    require_option_account((~selected | valid_cash).all(),
        'option final cash/whole-TWD statutory tax/fee is missing or invalid')
    require_option_account((~selected | (cash>0) | (tax==0)).all(),
        'zero-payoff option must not incur an exercised-contract tax')
    # Keep a known deliverable even at rounded q=0 so its marginal value is
    # present in the quantity surrogate. Missing unheld legs remain inert;
    # they neither block the account nor acquire a fabricated expiry value.
    observed=(mask&state.alive.to(device=device,dtype=torch.bool)&valid_cash
        &(expiry>0)&(known>0)&(clock>=expiry)&(clock>=known)&((cash>0)|(tax==0)))
    cash=torch.where(observed,cash,torch.zeros_like(cash))
    costs=torch.where(observed,tax+fee,torch.zeros_like(tax))
    change=(q*cash-q.abs()*costs).sum()
    return book_option_account_event(state,contracts=torch.where(mask,torch.zeros_like(q),q),
        cash_flow_twd=change,mark_values_twd=continuing_mark_values_twd,
        financial_cost_twd=(q.abs()*costs).sum(),whole_contracts=True)
