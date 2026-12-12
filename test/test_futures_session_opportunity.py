import json
from types import SimpleNamespace

import numpy as np
import pytest
import torch

from downloader.artifact_io import sha256_file
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.tw_futures_horizon import CHANNELS, CONTRACT, verify_attached_horizon
from stockagent.models.futures_horizon_policy import FuturesSessionOpportunity
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config


def pinned(tmp_path, values, dates=("2026-01-02","2026-01-05")):
    path=tmp_path/"forecasts.npy"
    np.save(path,np.asarray(values,dtype="f2"))
    manifest=tmp_path/"manifest.json"
    symbols=["a","b","c"]
    manifest.write_text(json.dumps(dict(contract=CONTRACT,channels=CHANNELS,days=len(dates),
        forecasts_sha256=sha256_file(path),date_sha256=axis_hash(dates),slot_sha256=axis_hash(symbols),
        snapshot_sha256="s")))
    return manifest,sha256_file(manifest)


def test_two_components_are_signed_fee_aware_and_have_a_live_gradient(tmp_path):
    path,digest=pinned(tmp_path,[[[.8,0,.2,.2],[-.5,-.2,.2,.2],[4,5,0,0]],[[0,0,0,0]]*3])
    actor=FuturesSessionOpportunity(2,3,path,digest)
    token=torch.tensor([[[1.,0.],[0.,1.],[1.,1.]],[[1.,0.],[0.,1.],[1.,1.]]])
    visible=torch.ones(2,3,dtype=torch.bool);visible[:,2]=False; rows=torch.arange(2)
    residual=torch.zeros(2,3,requires_grad=True)
    score,budget=actor(token,residual,rows,visible,torch.zeros(2,3))
    assert score[0,0]>0 and score[0,1]<0 and score[0,2]==0
    assert 0<budget[0,0]<1 and budget[1,0]==0 and not score[1].any()
    expensive,cash=actor(token,residual,rows,visible,torch.full((2,3),.01))
    assert (expensive.abs()<=score.abs()).all() and cash[0,0]<budget[0,0]
    grad,hidden=torch.autograd.grad(score[0].sum(),(actor.reliability.weight,residual))
    assert grad.norm()>0 and torch.isfinite(grad).all() and not hidden[1].any() and hidden[0,2]==0
    native=torch.tensor([[0.,0.,0.],[1.,-1.,1.]],requires_grad=True)
    fallback,_=actor(token,native,rows,visible,torch.zeros_like(native))
    assert fallback[1,0]>0 and fallback[1,1]<0 and fallback[1,2]==0
    native_grad,=torch.autograd.grad(fallback[1].sum(),native)
    assert native_grad[1,0]>0 and native_grad[1,1]>0 and native_grad[1,2]==0
    with torch.no_grad():actor.reliability.weight[0,0]+=.001
    plus=actor(token,residual,rows,visible,torch.zeros_like(residual))[0][0].sum()
    torch.testing.assert_close((plus-score[0].sum())/.001,grad[0,0],rtol=.005,atol=2e-4)
    assert "forecasts" not in actor.state_dict()
    np.save(tmp_path/"forecasts.npy",np.zeros((2,3,4),dtype="f2"))
    with pytest.raises(ValueError,match="changed"):FuturesSessionOpportunity(2,3,path,digest)


def test_wrong_dates_clock_or_slot_order_cannot_enter_account(tmp_path):
    path,digest=pinned(tmp_path, np.zeros((2,3,4)))
    dates=np.asarray(["2026-01-02","2026-01-05"],dtype="datetime64[D]")
    daily=SimpleNamespace(dates=dates,symbols=["a","b","c"])
    panel=SimpleNamespace(dates=dates,stock_context_futures_portfolio_daily=daily)
    f=SimpleNamespace(futures_horizon_manifest_path=path,futures_horizon_manifest_sha256=digest)
    cfg=SimpleNamespace(training=SimpleNamespace(financial_transformer=f))
    verify_attached_horizon(panel,cfg,snapshot_sha="s")
    with pytest.raises(ValueError,match="clock"):verify_attached_horizon(panel,cfg,snapshot_sha="wrong")
    daily.symbols.reverse()
    with pytest.raises(ValueError,match="axes"):verify_attached_horizon(panel,cfg,snapshot_sha="s")
    historical=_project_temporal_basis_model_config({})
    assert _project_temporal_basis_model_config(dict(futures_horizon_manifest_path=None,
            futures_horizon_manifest_sha256=None))==historical
    assert _project_temporal_basis_model_config(vars(f))["futures_horizon_contract"]==CONTRACT


def test_normal_actor_and_integer_account_receive_same_signed_packet(tmp_path):
    from stockagent.models.financial_transformer_futures import FinancialTransformerFuturesModel
    from stockagent.data.tw_stock_context_futures_portfolio import TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS
    from test_futures_causal_account_policy import tape, account
    torch.manual_seed(17)
    torch.set_num_threads(2)
    values=np.zeros((2,1936,4),dtype="f2")
    values[:,:2]=[[3.,1.,.4,.4],[-2.,-1.,.5,.5]]
    path,digest=pinned(tmp_path,values)
    m=FinancialTransformerFuturesModel(lookback=4,num_features=3,num_symbols=2,d_model=8,
        attention_mode="market_token",num_market_tokens=2,temporal_heads=2,temporal_layers=1,
        temporal_pooling="last",temporal_query_mode="last_only",use_symbol_pos=False,portfolio_mode="long_short",
        portfolio_output_mode="projection_l1",center_long_short_logits=False,futures_denomination_hard_projection=False,
        futures_margin_budget_output=True,futures_margin_amount_context=True,futures_causal_account_policy=True,
        feature_bottleneck_dim=2,dropout=0.,return_aux=False,futures_account_state_feedback=False,
        futures_market_only_score_mode="absolute",futures_market_gross_budget="fixed_quarter",
        futures_horizon_manifest_path=path,futures_horizon_manifest_sha256=digest).eval()
    n=len(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS)
    features=torch.zeros(2,1936,n+5);features[...,n-1]=1004.
    features[...,n:]=torch.tensor([100.,.1,.75,.02,1.])
    visible=torch.zeros(2,1936,dtype=torch.bool);visible[:,:2]=True
    ctx=dict(candidate_features=features,candidate_mask=visible,hierarchy_row=torch.arange(2))
    x=torch.randn(2,4,2,3);stock=torch.ones(2,2,dtype=torch.bool)
    packet=m(x,stock,portfolio_context=ctx)
    assert packet.shape==(2,1936,2) and torch.equal(packet[...,1].bool(),visible)
    assert (packet[:,0,0]>0).all() and (packet[:,1,0]<0).all()
    assert (packet[...,0].abs().sum(-1)<=.25).all() and not packet[:,2:,0].any()
    tape_input=tape(2,1936);tape_input[0,0,4]+=40
    book=account(packet,tape_input,recoverable_backward=True)
    assert book.contract_quantities_history.count_nonzero()>0
    grad,=torch.autograd.grad(book.strategy_returns.sum(),m.futures_horizon_policy.reliability.weight)
    assert torch.isfinite(grad).all() and grad.norm()>0


def test_feature_packet_is_independent_of_realized_fills_and_settlement():
    import pandas as pd
    from scripts.prepare_tw_futures_session_opportunity import features
    days=np.array(["2026-09-22","2026-09-23","2026-09-24"],dtype="datetime64[D]")
    frame=pd.DataFrame({
        "i":[1,1,1], "remaining":[10,10,10], "open":[100.,100.,100.], "close":[101.,99.,100.],
        "high":[105.,106.,101.], "low":[98.,95.,99.], "settlement":[100.,100.,100.],
        "close1":[100.,99.,100.], "close5":[98.,105.,99.], "volume":[200.,300.,50.],
        "open_interest":[20.,35.,60.], "opening_quote":[np.nan,100.,98.], "is_open":[0,1,1],
        "fill":[100.,104.,99.], "mark":[102.,100.,101.], "next_fill":[101.,98.,100.]})
    original=features(frame,days)
    changed=frame.copy()
    changed.loc[0,["fill","next_fill"]]=np.nan
    changed.loc[1,"mark"]=150.
    new=features(changed,days)
    np.testing.assert_array_equal(original[0],new[0])
    assert np.isnan(new[2][0]).all() and not np.array_equal(original[2][1],new[2][1])
