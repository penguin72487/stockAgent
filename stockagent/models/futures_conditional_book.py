"""Fold-local conditional moments and signed futures margin requests."""
from __future__ import annotations

import numpy as np


CASES = {
    "residual_growth": "剔除市場成分的成長配置",
    "stress_conviction": "兩種市場狀態下的多空",
    "path_collateral": "按持倉路徑保留保證金",
    "term_exchange": "同商品跨月多空",
    "year_consensus": "跨年一致才加槓桿",
    "funded_path_net": "雙因子路徑風險網路",
}
TARGETS = ("return", "return_squared", "market", "market_squared", "cross",
           "long_excursion", "short_excursion")
RIDGE = 0.001


def basis(f):
    """Dimensionless forecast coordinates available at this clock."""
    day, night, day_scale, night_scale = np.asarray(f,np.float64).T
    if not np.isfinite(f).all() or np.any(day_scale <= 0) or np.any(night_scale <= 0):
        raise ValueError("conditional basis requires two supported forecasts")
    d = day / (np.abs(day) + day_scale)
    n = night / (np.abs(night) + night_scale)
    asymmetry = (day_scale - night_scale) / (day_scale + night_scale)
    return np.column_stack((np.ones_like(d), d, n, np.abs(d), np.abs(n), d*n,
                            asymmetry, d*asymmetry, n*asymmetry))


def observations(forecasts, raw, session, years):
    """Both realized legs and the leave-one-out market enter labels only."""
    complete = np.isfinite(raw).all(1) & (forecasts[:,2:] > 0).all(1) & np.isfinite(forecasts).all(1)
    ix = np.flatnonzero(complete)
    count = np.bincount(session[ix],minlength=len(years))
    ix = ix[count[session[ix]] >= 3]
    day, night = raw[ix].T
    terminal = day + night
    date = session[ix]
    total = np.bincount(date,weights=terminal,minlength=len(years))
    market = (total[date]-terminal)/(count[date]-1)
    target = np.column_stack((terminal, terminal**2, market, market**2, terminal*market,
                              np.maximum.reduce((np.zeros_like(day),-day,-terminal)),
                              np.maximum.reduce((np.zeros_like(day),day,terminal))))
    down_count = np.bincount(date[market<0],minlength=len(years))
    return (basis(forecasts[ix]),target,1.0/count[date],
            (market<0)/np.maximum(1,down_count[date]),years[date],date)


def coefficients(gram, cross):
    penalty = np.eye(gram.shape[0]) * (RIDGE * gram[0,0])
    penalty[0,0] = 0
    if gram[0,0] <= 0:
        raise ValueError("no observations for conditional fit")
    return np.linalg.solve(gram+penalty,cross)


def moments(x, y, w):
    weighted = x.T * w
    return weighted @ x, weighted @ y


def fit(x, y, w, down, years):
    """One sufficient-statistic pass per year serves all leave-year-out models."""
    groups = np.unique(years)
    if len(groups)<3 or not np.isfinite(y).all():
        raise ValueError("insufficient closed training years")
    blocks = [moments(x[years==v],y[years==v],w[years==v]) for v in groups]
    g,h = (sum(v) for v in zip(*blocks))
    mean = coefficients(g,h)
    stress = coefficients(*moments(x,y[:,0],down))
    deleted = np.stack([coefficients(g-gy,h[:,0]-hy[:,0]) for gy,hy in blocks],axis=1)
    grad = (g @ mean-h) / g[0,0] + RIDGE*np.vstack((np.zeros_like(mean[:1]),mean[1:]))
    return dict(coeff=mean,down=stress,deleted=deleted,years=groups,
                regularized_gradient_max=np.asarray(np.abs(grad).max()))


def session_scale(values, rows, budgets):
    sums = np.bincount(rows,weights=np.abs(values),minlength=len(budgets))
    return values * (budgets/np.maximum(sums,1.e-15))[rows]


def quadratic_basis(x):
    """One coordinate per distinct monomial, including the intercept in x."""
    i,j=np.triu_indices(x.shape[1])
    return x[:,i]*x[:,j]


def path_net(x, model):
    return (x@model["net_linear"] + (x@model["net_hidden"])**2 @ model["net_output"])*model["net_scale"]


def propose(packet, forecasts, curve_groups, maturities, model):
    """Each output remains an ordinary causal two-channel packet for the exact account."""
    packet = np.asarray(packet)
    weights = packet[...,0]
    visible = packet[...,1] > 0
    if (not np.isfinite(packet).all() or forecasts.shape != (*weights.shape,4)
            or curve_groups.shape!=weights.shape or maturities.shape!=weights.shape
            or np.any(np.abs(weights).sum(1)>1.00001)):
        raise ValueError("incompatible funded request or forecast axes")
    valid = visible & np.isfinite(forecasts).all(-1) & (forecasts[...,2:]>0).all(-1)
    row,lane = np.nonzero(valid)
    x = basis(forecasts[row,lane])
    pred = x @ model["coeff"]
    mean, second, common, m2, joint, long_loss, short_loss = pred.T
    # Forecasts and training targets are in percent. Floors regularize a
    # variance estimate near zero; the ledger always receives unscaled prices.
    risk = np.sqrt(np.maximum(second,0.01))
    beta = (joint-mean*common)/np.maximum(m2-common**2,0.01)
    residual = (mean-beta*common)/risk
    stressed = x @ model["down"]
    consensus = np.maximum(0,np.minimum(mean,stressed))-np.maximum(0,np.minimum(-mean,-stressed))
    base = weights[row,lane].astype(np.float64)
    budget = np.abs(weights).sum(1,dtype=np.float64)
    # Only a genuinely two-sided curve can fund a spread in the same product.
    group = curve_groups[row,lane]; month=maturities[row,lane]
    spread = np.zeros(len(row))
    ix = np.flatnonzero((group>=0)&(month>0))
    if len(ix):
        groups = np.column_stack((row[ix],group[ix]))
        _,rev = np.unique(groups,axis=0,return_inverse=True)
        order = np.lexsort((lane[ix],month[ix],rev))
        ends = np.r_[0,np.flatnonzero(np.diff(rev[order]))+1,len(order)]
        near,far = ix[order[ends[:-1]]],ix[order[ends[1:]-1]]
        distinct = month[near]!=month[far]
        near,far = near[distinct],far[distinct]
        advantage = np.tanh((mean[near]-mean[far])/(risk[near]+risk[far]))
        spread[near],spread[far]=advantage,-advantage
    sign = np.sign(base)
    adverse = np.where(sign>=0,long_loss,short_loss).clip(0)
    margin_weight = 1/(1+adverse/risk)
    stable = ((x @ model["deleted"]) * sign[:,None] > 0).all(1)
    net_mean,net_long,net_short = path_net(x,model).T
    net_risk = np.where(net_mean>=0,net_long,net_short).clip(0)
    values = {
        "residual_growth": session_scale(np.tanh(residual),row,budget),
        "stress_conviction": 0.5*base + 0.5*session_scale(np.tanh(consensus/risk),row,budget),
        "path_collateral": base*margin_weight,
        "term_exchange": 0.5*base + 0.5*session_scale(spread,row,budget),
        "year_consensus": base*(1+stable),
        "funded_path_net": session_scale(np.tanh(net_mean/(risk+net_risk)),row,budget),
    }
    out = {}
    for case,v in values.items():
        item=packet.copy()
        # Preserve the explicitly registered core wherever a forecast is absent.
        prior={"residual_growth":0., "stress_conviction":0.5, "term_exchange":0.5,
               "path_collateral":1., "year_consensus":1., "funded_path_net":0.}[case]
        item[...,0] = weights*prior
        item[row,lane,0] = v
        item[...,0] *= (1 / np.maximum(1,np.abs(item[...,0]).sum(1,dtype=np.float64)))[:,None]
        if not np.isfinite(item).all():
            raise ValueError(f"nonfinite {case} packet")
        out[case]=item
    return out
