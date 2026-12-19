import copy

import numpy as np
import pytest
import torch

from stockagent.models.market_jepa import EMA, MODES, MarketJEPA, diagnostics, _without_peers
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config


@pytest.mark.parametrize("mode",MODES)
def test_market_forecasts_only_read_current_and_past(mode):
    torch.manual_seed(17)
    model=MarketJEPA(128,mode)
    x=torch.randn(24,9,128,requires_grad=True)
    mask=torch.ones(x.shape[:2],dtype=torch.bool)
    mask[:,0]=False
    with model.recording() as packet:
        action=model(x,mask)
    single=packet.pop()
    future=x.detach().clone()
    future[9:]=torch.randn_like(future[9:])*10
    future[:,0]=100
    newmask=mask.clone();newmask[10:12]=False
    with torch.no_grad():
        changed=model(future,newmask)
    assert torch.equal(action[:9],changed[:9])
    assert not action[:,0].count_nonzero()
    assert not torch.autograd.grad(action[8].square().mean(),x,retain_graph=True)[0][9:].count_nonzero()
    valid=torch.ones(24,dtype=torch.bool)
    loss,stats=model.objective(single,valid,np.arange(24))
    assert bool(loss>0)==(mode!="jepa_utility")
    d=diagnostics(stats.tolist())
    assert [d[f"jepa_{k}d_pairs"] for k in (1,5,20)]==[23,19,4]
    assert d['jepa_spread']>0 and torch.isfinite(stats).all()
    (loss+action.square().mean()).backward()
    assert all(p.grad is None for p in model.teacher.parameters())
    assert all(p.grad is not None and torch.isfinite(p.grad).all() and p.grad.norm()>0
               for p in model.parameters() if p.requires_grad)
    first=copy.deepcopy(model.teacher.state_dict())
    torch.optim.SGD(model.parameters(),lr=.01).step()
    assert all(torch.equal(t,first[k]) for k,t in model.teacher.state_dict().items())
    model.update_target()
    for k,t in model.teacher.state_dict().items():
        torch.testing.assert_close(t,first[k]*EMA+model.online.state_dict()[k]*(1-EMA))
    restored=MarketJEPA(128,mode)
    restored.load_state_dict(model.state_dict(),strict=True)
    assert torch.equal(restored.eval()(x,mask),model.eval()(x,mask))
    assert model._capture is None


def test_mask_calendar_and_ownership_isolate_padded_or_unowned_dates():
    m=MarketJEPA(64,"jepa_relative")
    x=torch.randn(11,4,64)
    mask=torch.ones((11,4),dtype=torch.bool)
    mask[1]=False
    valid=torch.ones(11,dtype=torch.bool);valid[5]=False
    rows=np.array([1,2,3,4,5,6,7,8,8,10,11])
    _,packet=m.predict(x,mask)
    loss,stats=m.objective(packet,valid,rows,offset=2,count=8)
    # Only 3->4, 4->5, 7->8 remain in the owned span.
    assert stats[0]==3 and stats[7]==stats[14]==0
    x[:2]*=100;x[10]*=-20
    _,p2=m.predict(x,mask)
    torch.testing.assert_close(loss,m.objective(p2,valid,rows,offset=2,count=8)[0])
    _,p3=m.predict(x,torch.zeros_like(mask))
    zero,total=m.objective(p3,valid,rows)
    assert zero==0 and torch.isfinite(total).all()
    zero.backward()


def test_leave_one_out_target_and_timing_contract():
    change=torch.tensor([[[1.],[3.],[11.],[900.]]])
    mask=torch.tensor([[True,True,True,False]])
    diff=_without_peers(change,mask)
    torch.testing.assert_close(diff[0,:3,0],torch.tensor([-6.,-3.,9.]))
    configs=[_project_temporal_basis_model_config(dict(decision_rate_mode=k)) for k in (*MODES,"span_open")]
    assert len({str(c) for c in configs})==4
    assert "jepa" not in configs[-1]["decision_rate_contract"]
    assert all("jepa" in c["decision_rate_contract"] for c in configs[:3])


def test_targets_are_detached_and_future_only():
    m=MarketJEPA(64,"jepa_relative")
    x=torch.randn(6,7,64,requires_grad=True)
    _,packet=m.predict(x,torch.ones(6,7,dtype=torch.bool))
    loss,_=m.objective(packet,torch.ones(6),np.arange(6))
    loss.backward()
    # The last row is never a predictor, but still participates in the
    # explicitly symmetric anti-collapse penalty. Remove that term here.
    clean=x.detach().clone().requires_grad_()
    _,f=m.predict(clean,packet.mask)
    z=f.assets
    spread=((z.square().mean(1)-z.mean(1).square()).clamp_min(0.)+1.e-5).sqrt()
    (.01*torch.relu(.5-spread).mean(1).sum()).backward()
    torch.testing.assert_close(x.grad[-1],clean.grad[-1],atol=1.e-7,rtol=1.e-5)
    assert x.grad[:-1].norm()>0
