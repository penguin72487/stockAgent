from dataclasses import dataclass
import json
from types import SimpleNamespace

import numpy as np
import pytest
import torch
from downloader.artifact_io import sha256_file
from scripts.prepare_tw_futures_one_lot_rows import one_lot_outcomes,native_features,FEATURES
from stockagent.data import tw_futures_margin as m
from stockagent.data.futures_one_lot_value import CONTRACT,NATIVE_WIDTH,FORECAST_WIDTH,calendar_only_panel,read_source
from stockagent.models.futures_one_lot_value import FuturesOneLotValuePolicy
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config


def test_attempt_costs_and_unobserved_exit_use_independent_masks():
    a=np.zeros((5,38),dtype="f4");a[:,1]=1;a[:,3:5]=1000;a[:,5:7]=[3,2];a[:,8]=1
    a[:,m.INITIAL]=150;a[:,m.POSITION_UNIT]=1;a[:,m.POSITION_LIMIT]=100;a[:,m.CAN_BUY:m.CAN_SELL+1]=1
    b=a.copy();b[:,3]=1025;b[:,6]=4;b[1,m.CAN_SELL]=0
    entry,exit_,net=one_lot_outcomes(a,b,np.array([2,2,1,0,2]),np.array([2,2,2,2,1]),
       np.ones(5,dtype=bool),np.ones(5,dtype=bool),np.full(5,200.))
    np.testing.assert_array_equal(entry[0],[1,1]);np.testing.assert_allclose(net[0],[6.5,-18.5])
    np.testing.assert_array_equal(exit_[1],[0,1]);assert np.isnan(net[1,0])
    assert (entry[2]==0).all() and np.isnan(net[2]).all() and np.isnan(entry[3]).all()
    assert (exit_[4]==0).all() and np.isnan(net[4]).all()
    assert len(FEATURES)==native_features(np.zeros((2,31)),np.zeros(2),np.zeros(2)).shape[1]==NATIVE_WIDTH


def test_native_policy_is_stock_input_independent_and_reserves_cash(tmp_path):
    vals=np.zeros((3,3,NATIVE_WIDTH+FORECAST_WIDTH),dtype="f2")
    vals[0,:,NATIVE_WIDTH:]=[[1,1,1,1,1,-1,1,1,1],[1,1,1,1,-1,1,1,1,1],[0]*9]
    np.save(tmp_path/"values.npy",vals);np.save(tmp_path/"slots.npy",np.asarray([[0,3,4],[1,4,4],[4,4,4]],dtype="i2"))
    path=tmp_path/"manifest.json";path.write_text(json.dumps(dict(contract=CONTRACT,native_width=NATIVE_WIDTH,
        forecast_width=FORECAST_WIDTH,days=3,lanes=3,arrays={k:sha256_file(tmp_path/(k+".npy")) for k in ("slots","values")})))
    actor=FuturesOneLotValuePolicy(32,path,sha256_file(path),4)
    mask=torch.tensor([[1,0,0,1],[0,1,0,0],[0,0,0,0]],dtype=torch.bool)
    ctx=dict(candidate_mask=mask,hierarchy_row=torch.arange(3))
    out=actor(torch.randn(3,2,7),portfolio_context=ctx)
    torch.testing.assert_close(out,actor.forward_from_panel_slab(torch.randn(9,1,2),portfolio_context=ctx))
    assert torch.equal(out[...,1].bool(),mask) and not out[...,0].masked_select(~mask).any()
    assert out[0,0,0]>0 and out[0,3,0]<0 and (out[...,0].abs().sum(1)<=.25).all()
    out[0,0,0].backward()
    assert actor.side.bias.grad.abs().sum()>0 and torch.isfinite(actor.market.weight.grad).all()
    assert "slots" not in actor.state_dict() and "values" not in actor.state_dict()
    with pytest.raises(ValueError):read_source(path,"0"*64)
    assert _project_temporal_basis_model_config({})==_project_temporal_basis_model_config(
        dict(futures_one_lot_manifest_path=None,futures_one_lot_manifest_sha256=None))


def test_calendar_uses_real_dates_and_preserves_account_axes():
    @dataclass
    class Panel:
        dates:np.ndarray
        symbols:list
        features:object
        feature_names:list
    d=np.asarray(["2026-01-02","2026-01-05"],dtype="datetime64[D]")
    p=Panel(d,["a","b"],object(),["old"])
    new=calendar_only_panel(p)
    assert new.dates is d and new.symbols is p.symbols
    np.testing.assert_array_equal(new.features[:,:,0],[[4,4],[0,0]])
