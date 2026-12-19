from copy import deepcopy

import numpy as np
import pytest
import torch

from stockagent.data.factorized_panel import FactorizedPanelFeatures, FactorizedPanelSlab, write_array_block
from stockagent.models.decision_rate import ABI, PROFILES, SPAN, DecisionRate, install
from stockagent.models.financial_transformer import FinancialTransformerModel
from stockagent.research.decision_rate import encode, decode, payload
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config
from stockagent.research.decision_description import (conditional_tile, describe_encoder, frontier,
    planes_stream, model_stream, routed_stream, selector, unselect, residual)
from stockagent.research.decision_rate import (DecisionValue, paced_choice, periodic_choice,
    session_precision)


@pytest.mark.parametrize("mode", sorted(PROFILES.keys()-SPAN.keys()))
def test_daily_budget_is_hard_and_causal(mode):
    torch.manual_seed(11)
    codec = DecisionRate(32, mode)
    x = torch.randn(8, 128, 32)
    x[:, 0] = 0
    q = codec.pack(x)
    if codec.priority is not None:
        data, restored = routed_stream(x.numpy(), q.precision.numpy())
        assert len(data) == (q.precision.numel()+3)//4 + sum(
            payload((int((q.precision == i).sum()),32),i) for i in (2,8,32))
    else:
        data, restored = planes_stream(x.flatten(0,1).numpy(), codec.profile.bits)
    np.testing.assert_array_equal(restored.reshape(x.shape), q.value.detach().numpy())
    if mode == "direct":
        assert torch.equal(x, q.value)
    else:
        p = encode(x.numpy())
        for bits in (2, 4, 8, 32):
            reference = x if bits == 32 else torch.from_numpy(decode(p, bits))
            close = q.precision == bits
            assert torch.equal(q.value[close], reference[close])
        if codec.priority is not None:
            assert torch.all((q.precision == 32).sum(1) == 1)
            assert torch.all((q.precision == 8).sum(1) == 128 * codec.profile.thirds // 3)
        assert payload(tuple(x.shape), 4) == x.numel() // 2 + 4 * 8 * 128
    y = codec(x)
    x[5:] *= -10
    assert torch.equal(y[:5], codec(x)[:5])
    tied = codec.pack(torch.zeros_like(x))
    if codec.priority is not None:
        assert (tied.precision[:, 0] == 32).all()
    assert torch.isfinite(tied.value).all()


def test_checkpoint_and_description():
    f = _project_temporal_basis_model_config
    assert f({}) == f({"decision_rate_mode": "off"})
    assert f({"decision_rate_mode": "adaptive4"})["decision_rate_contract"]["abi"] == ABI
    assert f({"decision_rate_mode": "small"}) != f({"decision_rate_mode": "medium"})


def _market(tmp_path):
    torch.manual_seed(42)
    rng = np.random.default_rng(100)
    base = rng.normal(size=(35, 9, 2)).astype("f4")
    individual = rng.normal(size=(35, 9, 93)).astype("f4")
    np.save(tmp_path/"common.npy", np.zeros((35, 1), "f4"))
    block = write_array_block(tmp_path/"x.zst", individual, omit_zero_columns=True)
    features = FactorizedPanelFeatures(tmp_path, {
        "common": {"path": "common.npy"}, "individual_channels": list(map(str, range(93))),
        "common_channels": ["a"], "blocks": [{"start": 0, "shape": [35,9,93],
        "symbol_blocks": [{**block,"symbol_start": 0}]}]}, base)
    return features


@pytest.mark.filterwarnings("ignore:Sparse CSR tensor support")
def test_financial_actor_sparse_training_and_window_equivalence(tmp_path):
    features = _market(tmp_path)
    model = FinancialTransformerModel(lookback=32, num_features=96, num_symbols=9, d_model=32,
        attention_mode="market_token", temporal_layers=1, temporal_heads=2, cross_heads=2,
        num_market_tokens=2, market_layers=1, head_hidden_dim=8, dropout=0., input_dropout=0.,
        candle_dropout=0., candle_projection_fp32=True, factorized_compact_projection=True,
        factorized_sparse_projection=True, factorized_sparse_cache_bytes=1024**2,
        factorized_input_compile=False, portfolio_output_mode="projection_l1", return_aux=False)
    before = sum(p.numel() for p in model.parameters())
    install(model, "small")
    assert sum(p.numel() for p in model.parameters()) < before
    clone = deepcopy(model)
    mask = torch.ones(4,9,dtype=torch.bool)
    mask[1,4] = False
    def run(m, start, stop):
        return m.forward_from_panel_slab(FactorizedPanelSlab(features,np.arange(start,stop+31)),mask[start:stop])
    actions = run(model,0,4)
    assert actions[1,4] == 0
    loss = -torch.log1p((actions * torch.randn_like(actions) * .01).sum(1)).mean()
    loss.backward()
    for name, p in model.named_parameters():
        if "decision_rate." in name or name.endswith((".mix", ".basis")):
            assert p.grad is not None and torch.isfinite(p.grad).all() and p.grad.norm()>0, name
    clone.load_state_dict(model.state_dict(), strict=True)
    with torch.no_grad():
        clone.eval()
        torch.testing.assert_close(actions, torch.cat([run(clone,0,2),run(clone,2,4)]), atol=1e-5,rtol=1e-5)
    with pytest.raises(ValueError,match="factorized slab"):
        model.forward_from_panel_slab(torch.randn(35,9,96), mask)
    report = describe_encoder(clone, features, np.arange(35))
    assert report["rectangles"] == 3 and sum(report["precision_counts"].values()) == 315
    assert report["logical_fp32_bits"] == 35 * 9 * 96 * 32
    assert model_stream(model.state_dict(), {}) == model_stream(clone.state_dict(), {})


@pytest.mark.filterwarnings("ignore:Sparse CSR tensor support")
@pytest.mark.parametrize("mode", ["direct", "adaptive4", "small", "span_open", "span_variable",
                                  "jepa_relative", "jepa_level", "jepa_utility"])
def test_dated_contract_scores_depend_on_coded_stock_inputs(tmp_path,mode):
    from stockagent.data.tw_stock_context_futures_portfolio import TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS
    from stockagent.models.financial_transformer_futures import FinancialTransformerFuturesModel
    features = _market(tmp_path)
    model = FinancialTransformerFuturesModel(lookback=32, num_features=96, num_symbols=9,
        d_model=128 if mode in SPAN else 32, attention_mode="market_token", num_market_tokens=2, temporal_heads=2,
        temporal_layers=0 if mode in SPAN else 1, use_time_pos=mode not in SPAN,
        temporal_pooling="last", temporal_query_mode="last_only",
        use_symbol_pos=False, portfolio_mode="long_short", portfolio_output_mode="projection_l1",
        center_long_short_logits=False, futures_denomination_hard_projection=False,
        futures_margin_budget_output=True, futures_margin_amount_context=True,
        futures_market_only_score_mode="absolute", futures_market_gross_budget="fixed_quarter",
        futures_notional_score_coordinates=True, futures_account_state_feedback=False,
        futures_causal_account_policy=True, feature_bottleneck_dim=0, dropout=0., return_aux=False,
        input_dropout=0., candle_dropout=0., candle_projection_fp32=True,
        factorized_sparse_projection=True, factorized_compact_projection=True,
        factorized_sparse_cache_bytes=1024**2, factorized_input_compile=False)
    install(model,mode)
    n = len(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS)
    candidates = torch.zeros(2,1936,n+5)
    candidates[:,:6,1:18] = torch.randn(2,6,17)
    candidates[...,n-1] = 1004
    candidates[...,-5:] = torch.tensor([100., .1, .75, .02, 1.])
    mask = torch.arange(1936).expand(2,-1)<6
    context = dict(candidate_features=candidates, candidate_mask=mask)
    actions=model.forward_from_panel_slab(FactorizedPanelSlab(features,np.arange(33)),
        torch.ones(2,9,dtype=torch.bool), return_aux=False, portfolio_context=context)
    assert actions.shape==(2,1936,2) and torch.equal(actions[...,1].bool(),mask)
    assert actions[...,0][~mask].count_nonzero()==0
    (actions[...,0]*torch.randn_like(actions[...,0])).sum().backward()
    for name, p in model.named_parameters():
        if "decision_rate.world.teacher." in name:
            assert not p.requires_grad and p.grad is None
            continue
        if "decision_rate." in name or name.endswith((".mix", ".basis")):
            assert p.grad is not None and torch.isfinite(p.grad).all() and p.grad.norm()>0, name


def test_archive_keeps_support_signs_and_rejects_mixed_fronts():
    x = np.zeros((3,24,32), "f4")
    groups = np.tile(np.arange(24)%2, (3,1))
    x[:,::2] = np.arange(32)
    x[:,1::2] = -np.arange(32,dtype="f4")
    assert np.signbit(x[0,1,0])
    assert residual(x, np.zeros_like(x)) and conditional_tile(x,groups)
    assert conditional_tile(np.zeros_like(x),groups)
    r = selector([2,8,32], [2,8,32])
    with pytest.raises(ValueError,match="padding"):
        unselect(bytes([r[0] | 1]),[2,8,32],3)
    rows = {k: dict(cohort="same",cost=c,log_bp_day=v) for k,c,v in
            [("first",1,0),("dominated",2,0),("third",3,1),("tie",3,1),("worse",3,-1)]}
    assert frontier(rows,"cost") == ["first","third","tie"]
    rows["tie"]["cohort"]="another market"
    with pytest.raises(ValueError,match="different"):
        frontier(rows,"cost")


def test_paced_acquisition_does_not_peek_at_future_opportunities():
    rng = np.random.default_rng(815)
    w = rng.standard_normal((181,12))
    gate = DecisionValue.fit(w, rng.normal(size=181), 1/3)
    before = gate.predict(w)
    w[50:] *= 999.
    later = gate.predict(w)
    np.testing.assert_array_equal(before[:50],later[:50])
    y, _ = paced_choice(before, gate.cutoff, 60)
    z, _ = paced_choice(later, gate.cutoff, 60)
    assert np.array_equal(y[:50],z[:50])
    assert y.sum() == z.sum() == periodic_choice(181,60).sum() == 60
    depth = session_precision(4,np.where(y,8,2))
    assert len(depth)==212 and (depth[:31]==4).all()
