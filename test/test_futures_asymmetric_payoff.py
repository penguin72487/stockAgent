import numpy as np
import pytest
import torch

from scripts.analyze_tw_futures_directional_returns import analyze
from stockagent.models import futures_asymmetric_payoff as ap


def test_mgda_update_after_momentum_and_conflicts():
    grad = np.array([[30., 4., 0.], [-1., .3, .01]])
    proposal = np.array([1., .2, 1.])
    assert np.max(grad@proposal) > 0
    corrected = ap.shared_step(grad, proposal)
    assert np.all(grad@corrected < 0)
    np.testing.assert_allclose(*(grad@corrected/np.linalg.norm(grad,axis=1)),atol=1.e-13)
    for g in (np.array([grad[0], -grad[0]]), np.array([grad[0],np.zeros(3)])):
        np.testing.assert_array_equal(ap.shared_step(g,proposal),0.)
    with pytest.raises(ValueError):
        ap.unit_mgda(np.full((2,3),np.nan))


def test_separate_vjps_at_both_session_boundaries():
    rng = np.random.default_rng(63)
    sample = [rng.normal(size=s) for s in ((14, 9),(13,6),(13,6),(13,),(2,13))]
    params = [rng.normal(size=s) for s in ((9,8),(8,6))]
    values,grads = ap.two_losses(params,sample,gradient=True)
    u,v = [torch.tensor(w,requires_grad=True) for w in params]
    x,a,g,y,h = map(torch.tensor,sample)
    z = torch.tanh(x@u)@v
    pos = z/(1+z.abs().sum(1,keepdim=True))
    err = (pos[1:]*a + pos[:-1]*g).sum(1) - y
    losses = h@(torch.sqrt(1+err.square())-1.)
    for j,loss in enumerate(losses):
        torch_grad = torch.cat([p.flatten() for p in torch.autograd.grad(loss,(u,v),retain_graph=True)])
        np.testing.assert_allclose(values[j],loss.detach(),atol=1.e-12)
        np.testing.assert_allclose(grads[j],torch_grad,atol=1.e-12)


def test_same_physical_gap_at_next_mark_only_and_missing_not_zero():
    row = np.array([0,1,3,3])
    a,b,used = ap.reduce_pairs(row,np.ones((4,1)),np.arange(4.),np.arange(4.)+5,5)
    np.testing.assert_array_equal(used,[False,True,False,False,False])
    np.testing.assert_array_equal(a[:,0],[0,1,0,5,0])
    np.testing.assert_array_equal(b[:,0],[0,5,6,0,15])
    with pytest.raises(ValueError):
        ap.reduce_pairs(row+1,np.ones((4,1)),np.arange(4.),np.arange(4.),5)


def test_both_clocks_causal_visibility_no_lookahead_and_funding():
    rng=np.random.default_rng(420)
    m,n=12,23
    mask=rng.random((m,n))>.12
    base=np.zeros((m,n,2),dtype=np.float32)
    base[...,1]=mask
    base[...,0]=mask*rng.uniform(-.05,.05,size=(m,n))
    size=base.copy()
    size[...,0]*=1.15
    reserve=base.copy()
    reserve[...,0]*=.5
    x=rng.normal(size=(m,n,31))
    x[...,23]=.12
    x[...,25]=.013
    f=rng.normal(size=(m,n,4))
    f[...,2:]=1.
    model={k:rng.normal(size=s) for k,s in (("absolute",6),("signed",6),("u",(9,8)),("v",(8,6)))}
    y,tx=rng.normal(0.,.02,size=(2,m))
    args=base,size,reserve,mask,x,f,model,(y,tx)
    original,early=ap.orders(*args)
    second,_=ap.orders(*args,early)
    assert tuple(original)==ap.CASES
    for values in (original,second):
        for packet in values.values():
            assert (np.abs(packet[...,0]).sum(1)<=1.00001).all()
            np.testing.assert_array_equal(packet[...,1],mask)
            np.testing.assert_array_equal(packet[...,0][~mask],0.)
    y[4:]=-100.
    tx[4:]=.001
    f[5:]*=-1.
    x[5:]+=11.
    fresh,earlier=ap.orders(*args)
    late,_=ap.orders(*args,earlier)
    for k in original:
        np.testing.assert_array_equal(original[k][:5],fresh[k][:5])
        np.testing.assert_array_equal(second[k][:5],late[k][:5])
    size[...,1]=0.
    with pytest.raises(ValueError):
        ap.orders(*args)


def test_flat_resamples_are_undefined_and_both_estimators_agree():
    rng=np.random.default_rng(12)
    tx=rng.normal(0.,.01,177)
    series={"TX":tx,"rare":np.r_[.01,np.zeros(175),-.02],
            "flat":np.zeros(177),"convex":np.abs(tx),"ordinary":rng.normal(size=177)}
    direct=analyze(series,draws=511)
    paired=analyze(series,draws=511,compact=True)
    for name in series:
        for side in ("up","down"):
            d,p=[obj["cases"][name][side] for obj in (direct,paired)]
            assert d["valid_replicates"]==p["valid_replicates"]
            if d["rho_ci95"] is None:
                assert p["rho_ci95"] is None
            else:
                np.testing.assert_allclose(d["rho_ci95"],p["rho_ci95"],atol=1.e-12,rtol=0)
    assert paired["cases"]["convex"]["up"]["rho"]==pytest.approx(1.)
    assert paired["cases"]["convex"]["down"]["rho"]==pytest.approx(-1.)
