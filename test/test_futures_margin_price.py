import pytest
import torch
import json
from types import SimpleNamespace

import numpy as np
from downloader.artifact_io import sha256_file

from scripts.export_tw_futures_margin_price import EXPORT_CONTRACT, restore_coefficients
from stockagent.data.futures_margin_price import CHANNELS, CONTRACT
from stockagent.models.futures_margin_price import margin_demand
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config


def test_margin_shadow_price_matches_scalar_bisection_and_has_correct_derivatives():
    raw=torch.tensor([[.08,-.04,.015,.003],[.004,-.002,.001,.050],[.0,.0,.0,.0]],dtype=torch.double,requires_grad=True)
    risk=torch.tensor([[.14,.20,.22,.25],[.30,.40,.50,.40],[.20,.30,.40,.50]],dtype=torch.double,requires_grad=True)
    cost=torch.full_like(raw,.001)
    lots=torch.full_like(raw,.01)
    live=torch.tensor([[1,1,1,0],[1,1,0,0],[0,0,0,0]],dtype=torch.bool)
    price=torch.tensor(1.3,dtype=torch.double,requires_grad=True)
    weights=margin_demand(raw,risk,cost,lots,live,price)
    with torch.no_grad():
        expected=torch.zeros_like(weights)
        for t in range(len(raw)):
            d=price*risk[t].square()
            s=raw[t].abs()-cost[t]-.5*d*lots[t]
            low,high=0.,max(0.,float(s.max()))
            for _ in range(60):
                mid=(low+high)/2
                if (((s-mid).clamp_min(0)/d)*live[t]).sum()>1:low=mid
                else:high=mid
            expected[t]=raw[t].sign()*((s-high).clamp_min(0)/d)*live[t]
    torch.testing.assert_close(weights,expected,rtol=1e-10,atol=1e-12)
    assert weights[0].abs().sum().item()==pytest.approx(1.)
    assert 0<weights[1].abs().sum()<1 and not weights[2].any()
    assert torch.autograd.gradcheck(lambda a,b,c:margin_demand(a,b,cost,lots,live,c),(raw,risk,price))


def test_first_lot_cost_and_checkpoint_compatibility():
    common=torch.tensor([[.03,.03]])
    eq=margin_demand(common,torch.ones_like(common),torch.zeros_like(common),torch.tensor([[.20,.01]]),
                     torch.ones_like(common,dtype=torch.bool),torch.tensor(1.))
    assert eq[0,0]==0 and eq[0,1]>0
    assert _project_temporal_basis_model_config({})==_project_temporal_basis_model_config(
        dict(futures_margin_price_manifest_path=None,futures_margin_price_manifest_sha256=None))


def test_frozen_coefficients_restore_missing_zero_and_bind_data(tmp_path):
    slots=np.array([[0,1,2]],dtype="int16")
    basis=np.zeros((1,3,len(CHANNELS)),dtype="float32")
    basis[0,:2,0]=[.1,-.13]
    basis[0,:2,4:]=[.2,.002,.015,.8]
    for name,array in (("slots",slots),("values",basis)):np.save(tmp_path/(name+".npy"),array)
    manifest=tmp_path/"manifest.json"
    manifest.write_text(json.dumps(dict(contract=CONTRACT,channels=CHANNELS,days=1,lanes=3,slot_count=2,
        arrays={k:sha256_file(tmp_path/(k+".npy")) for k in ("slots","values")})))
    digest=sha256_file(manifest)
    financial=SimpleNamespace(futures_margin_price_manifest_path=str(manifest),futures_margin_price_manifest_sha256=digest)
    cfg=SimpleNamespace(training=SimpleNamespace(financial_transformer=financial),data=SimpleNamespace(tw_futures_portfolio_slot_count=2))
    card=dict(contract=EXPORT_CONTRACT,basis_sha256=digest,signals={CHANNELS[0]:.5},log_risk_price=0.)
    frozen=restore_coefficients(cfg,card)
    torch.testing.assert_close(frozen.signal_weights,torch.tensor([.5,0.,0.,0.]))
    row=torch.tensor([0]);mask=torch.tensor([[True,True]])
    action=frozen(row,portfolio_context=dict(hierarchy_row=row,candidate_mask=mask))
    assert action[0,0,0]>0 and action[0,1,0]<0 and not action.requires_grad
    with pytest.raises(ValueError,match="incompatible"):
        restore_coefficients(cfg,{**card,"basis_sha256":"0"*64})
