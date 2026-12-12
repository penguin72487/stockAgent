import numpy as np
import pytest

from stockagent.backtest.tw_futures_clock_overlay import fixed_clock_requests, match_contract_lanes


def test_increment_debits_matching_physical_contract_and_preserves_early_decision():
    ids = match_contract_lanes(np.array([[1, 2, 3, 0]]), np.array([[2, 1, 5, 3]]))
    assert ids.tolist() == [[1, 0, -1, 2]]
    first = np.array([[[.04, 1], [-.05, 1], [.03, 1], [0, 0]]], dtype="f4")
    late = np.array([[[-.07, 1], [-.04, 1], [.02, 1], [.02, 1]]], dtype="f4")
    early, second = fixed_clock_requests(first, late, ids, incremental=True)
    np.testing.assert_allclose(second[0, :, 0], [-.08, -.16, .08, 0.], atol=1e-7)
    np.testing.assert_array_equal(second[...,1],late[...,1])
    np.testing.assert_array_equal(early,fixed_clock_requests(first,late,ids,incremental=False)[0])
    np.testing.assert_array_equal(early,fixed_clock_requests(first,late*0,ids,incremental=True)[0])


def test_margin_cap_is_per_account_and_missing_ids_do_not_cancel():
    raw=np.array([[[.6,1],[-.4,1]]],dtype="f4")
    first,second=fixed_clock_requests(raw,raw,np.array([[0,-1]]),incremental=True)
    np.testing.assert_allclose(first[0,:,0],[.6,-.4])
    np.testing.assert_allclose(second[0,:,0],[0.,-1.])
    with pytest.raises(ValueError,match="multiple lanes"):
        match_contract_lanes(np.array([[2,2]]),np.array([[2,3]]))
    hidden=raw.copy();hidden[...,1]=0
    with pytest.raises(ValueError,match="visibility"):
        fixed_clock_requests(hidden,raw,np.array([[0,1]]),incremental=True)
def test_cpu_funding_shortcut_keeps_exact_indices_across_cash_boundaries():
    import torch
    from stockagent.backtest.tw_futures_portfolio import _globally_funded_group_candidate_indices_impl
    cash=torch.tensor([[45.,0.,42.],[53.,0.,51.]])
    exposure=torch.tensor([[50.,0.,40.],[60.,0.,50.]])
    for equity,allowed in ((98.,[[1,1,1],[1,1,1]]),(97.,[[1,1,1],[1,1,1]]),
                           (3.,[[1,0,1],[1,0,1]]),(50.,[[0,0,0],[1,1,1]])):
        args=dict(cash_required=cash,candidate_exposure=exposure,target_exposure=torch.tensor([50.,60.]),
                  capacity_ok=torch.tensor(allowed,dtype=torch.bool),target_cash=torch.tensor([90.,90.]),
                  equity=torch.tensor(equity),target_candidate_count=1)
        reference=_globally_funded_group_candidate_indices_impl(**args)
        with torch.inference_mode():
            result=_globally_funded_group_candidate_indices_impl(**args)
        assert all(torch.equal(a,b) for a,b in zip(reference,result,strict=True))
