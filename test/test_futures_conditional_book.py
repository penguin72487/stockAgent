import numpy as np
import pytest

from stockagent.models.futures_conditional_book import CASES, basis, fit, moments, observations, propose, quadratic_basis


def test_same_weights_and_gradient_as_direct_year_deletion():
    rng=np.random.default_rng(19)
    clock=np.column_stack((rng.normal(size=(72,2)),rng.uniform(.1,2.,size=(72,2))))
    session=np.repeat(np.arange(12),6)
    legs=rng.normal(size=(72,2))
    legs[0]=np.nan
    years=np.repeat(np.arange(2018,2022),3)
    x,y,w,down,year,idx=observations(clock,legs,session,years)
    assert len(y)==71 and np.bincount(idx,weights=w).tolist()==pytest.approx([1.]*12)
    trained=fit(x,y,w,down,year)
    from stockagent.models.futures_conditional_book import coefficients
    for j,deleted in enumerate(trained["years"]):
        keep=year!=deleted
        direct=coefficients(*moments(x[keep],y[keep,0],w[keep]))
        np.testing.assert_allclose(trained["deleted"][:,j],direct,atol=1.e-11,rtol=0)
    assert trained["regularized_gradient_max"] < 1.e-10
    h=rng.normal(size=(x.shape[1],2))
    i,j=np.triu_indices(x.shape[1])
    np.testing.assert_allclose(quadratic_basis(x)@((h[i]*h[j])*np.where(i==j,1.,2.)[:,None]),(x@h)**2,atol=1.e-11)


def test_signed_books_are_prefix_causal_and_never_spread_across_products():
    f=np.array([[[1.,.2,1.,1.],[-1.,-.2,1.,1.],[.4,0.,1.,1.],[0,0,0,0]]]*2)
    p=np.array([[[.15,1.],[-.2,1.],[.25,1.],[0.,0.]]]*2,dtype=np.float32)
    groups=np.array([[1,1,2,-1]]*2);m=np.array([[202603,202604,202603,0]]*2)
    k=basis(f[0,:3]).shape[1]
    co=np.zeros((k,7));co[1,0]=1.;co[0,1]=1.;co[0,3]=1.
    model=dict(coeff=co,down=co[:,0],deleted=np.repeat(co[:,0,None],3,axis=1),net_linear=np.zeros((k,3)),
               net_hidden=np.zeros((k,2)),net_output=np.zeros((2,3)),net_scale=np.ones(3))
    res=propose(p,f,groups,m,model)
    f[1,:,:2]*=-10
    changed=propose(p,f,groups,m,model)
    for name in CASES:
        np.testing.assert_array_equal(res[name][0],changed[name][0])
        np.testing.assert_array_equal(p[...,1],res[name][...,1])
        assert np.abs(res[name][...,0]).sum(1).max()<=1.000001
        assert (res[name][:,-1,0]==0).all()
    spread=res["term_exchange"][0,:,0]-.5*p[0,:,0]
    assert spread[0]==pytest.approx(-spread[1]) and spread[0]>0 and spread[2]==pytest.approx(0)
    assert res["residual_growth"][0,1,0]<0<res["residual_growth"][0,0,0]
