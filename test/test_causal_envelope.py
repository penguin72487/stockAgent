"""Uncompressed chronological oracles for the decision envelope."""
from copy import deepcopy
import numpy as np
import pytest
import torch

from stockagent.data.factorized_panel import FactorizedPanelFeatures, FactorizedPanelSlab, write_array_block
from stockagent.data.decision_prefix import prefix_bank
from stockagent.models.decision_rate import SPAN,install
from stockagent.models.decision_control import DIRECTIONS
from stockagent.models.financial_transformer_futures import FinancialTransformerFuturesModel
from stockagent.models.financial_transformer import FinancialTransformerModel
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config
from stockagent.research.decision_description import frontier, workflow_receipt, describe_encoder
from stockagent.models.market_jepa import diagnostics
from stockagent.research.jepa_evaluation import score_split

pytestmark=pytest.mark.filterwarnings("ignore:Sparse CSR tensor support")


def test_frozen_split_prediction_has_no_block_seams_or_missing_tail(tmp_path):
    features = source(tmp_path)
    rows = np.arange(272, 313)
    alive = np.ones((330, 9), dtype=bool)
    alive[289:294,2] = False
    model = actor("jepa_relative", 128, 7)
    world = model.decision_rate.world
    slab = FactorizedPanelSlab(features, np.arange(rows[0]-6, rows[-1]+1))
    with world.recording() as packet:
        z = model.forward_from_panel_slab(slab, torch.from_numpy(alive[rows]))
    aux,stats = world.objective(packet[0], torch.ones(len(rows)), rows)
    ((z*torch.arange(9)).sum()+aux).backward()
    assert world.forecast[-1].weight.grad.norm()>0 and world.decode.weight.grad.norm()>0
    assert all(p.grad is None for p in world.teacher.parameters())
    with pytest.raises(ValueError,match="frozen"):
        score_split(model,features,alive,rows)
    model.eval()
    expected = diagnostics(stats.tolist())
    for block in (7,41):
        metrics = score_split(model,features,alive,rows,block=block)
        for key,value in expected.items():
            assert metrics[key] == pytest.approx(value, rel=1.e-4, abs=1.e-6), key
        assert [metrics[f"jepa_{h}d_pairs"] for h in (1,5,20)] == [40,36,21]
        assert metrics["factor_effective_rank"] >= 1
        # Before the first optimizer step online and EMA encoders agree.
        for what in ("asset", "factor", "raw"):
            key = f"jepa_5d_{what}"
            assert metrics[key+"_online_skill"] == pytest.approx(metrics[key+"_skill"],abs=1.e-4)
    with torch.no_grad():
        for p in world.forecast.parameters():
            p.zero_()
        world.teacher.project[1].weight.mul_(-1)
    hold = score_split(model,features,alive,rows)
    assert hold["jepa_1d_raw_online_skill"] == pytest.approx(0.)
    assert abs(hold["jepa_1d_raw_skill"]) > 1.e-5
    with pytest.raises(ValueError,match="contiguous"):
        score_split(model,features,alive,rows[::2])


def source(root,change=None):
    root.mkdir(exist_ok=True)
    rng = np.random.default_rng(183)
    base = rng.standard_normal((330,9,2)).astype("f4")
    if change is not None:
        base[change,:,0] += 27
    a = rng.standard_normal((330,9,22)).astype("f4")
    a[a<1.2] = 0
    np.save(root/"common.npy",rng.standard_normal((330,1)).astype("f4"))
    blocks=[]
    for first in range(0,330,29):
        subset=a[first:first+29]
        proof=write_array_block(root/f"{first}.zst",subset,omit_zero_columns=True)
        blocks.append(dict(start=first,shape=list(subset.shape),symbol_blocks=[dict(proof,symbol_start=0)]))
    return FactorizedPanelFeatures(root,dict(blocks=blocks, common=dict(path="common.npy"),
        common_channels=["x"],individual_channels=list(map(str,range(22)))),base)


def actor(mode,width=64,transport=7):
    torch.manual_seed(728)
    # Use the real account adapter for the futures-only allocation policies.
    # The dense causal oracle and all instrument rows remain unchanged.
    futures = mode in DIRECTIONS
    model_type = FinancialTransformerFuturesModel if futures else FinancialTransformerModel
    account = dict(
        portfolio_mode="long_short", center_long_short_logits=False,
        futures_denomination_hard_projection=False, futures_margin_budget_output=True,
        futures_margin_amount_context=True, futures_notional_score_coordinates=True,
        futures_account_state_feedback=True, futures_causal_account_policy=True,
    ) if futures else {}
    m=model_type(lookback=transport,num_features=25,num_symbols=9,d_model=width,
        attention_mode="market_token",temporal_layers=0,temporal_heads=4,cross_heads=4,
        num_market_tokens=2,market_layers=1,head_hidden_dim=16,use_symbol_pos=False,use_time_pos=False,
        dropout=0.,input_dropout=0.,candle_dropout=0.,candle_projection_fp32=True,
        factorized_compact_projection=True,factorized_sparse_projection=True,
        factorized_sparse_cache_bytes=1024**2,factorized_input_compile=False,
        portfolio_output_mode="projection_l1",return_aux=False,**account)
    install(m,mode)
    if futures:
        assert m.decision_control.futures and m.decision_control.allocation==mode
    return m


def dense_outputs(model,features,targets):
    candle=model.candle_encoder
    # Normalize raw rows first. The wide mean here is taken before *any*
    # learnable projection, independently of the optimized associative scan.
    x=candle.input_norm(torch.tensor(features[np.arange(max(targets)+1)]))
    layer=candle.joint_projection.proj
    current=candle._finish_embedding(candle._activate_projected(layer(x[targets])))
    weights=model.decision_rate.retention(current).softmax(-1)
    horizons=(1,2,4,8,16,model.decision_rate.horizon)
    means=torch.stack([torch.stack([x[max(0,t+1-(h or (t+1))):t+1].mean(0)
        for t in targets]) for h in horizons],dim=-1)
    if model.decision_rate.open_history:
        for j,t in enumerate(targets):
            at=64*(t//64)
            begins=[0]
            offset=64
            while at>offset:
                begins.append(at-offset)
                offset*=2
            candidates=torch.stack([x[first:t+1].mean(0) for first in begins])
            scores=torch.nn.functional.cosine_similarity(current[j],
                candle._activate_projected(layer(candidates)),dim=-1)*4
            means[j,...,-1]=(candidates*scores.softmax(0).unsqueeze(-1)).sum(0)
    wide=(means*weights.unsqueeze(-2)).sum(-1)
    context=candle._finish_embedding(candle._activate_projected(layer(wide)))
    return model.decision_rate.source(context+.25*current)


@pytest.mark.parametrize("mode",SPAN)
def test_raw_coordinates_first_forward_and_adjoint(tmp_path,mode):
    f=source(tmp_path)
    m=actor(mode)
    ref=deepcopy(m)
    for targets in ([0,1,2],[63,64,65],[254,255,256,257],[258,259,260,260],
                    [318,319,320,321],[319,319],[320]):
        m.zero_grad();ref.zero_grad()
        expected=dense_outputs(ref,f,targets)
        actual=m.decision_rate.source_rows(m,f,targets)
        torch.testing.assert_close(actual,expected,atol=2e-5,rtol=3e-5)
        cotangent=torch.randn_like(expected)
        (actual*cotangent).sum().backward()
        (expected*cotangent).sum().backward()
        for (name,p),(other,q) in zip(m.named_parameters(),ref.named_parameters(),strict=True):
            assert name==other and (p.grad is None)==(q.grad is None)
            if p.grad is not None:
                torch.testing.assert_close(p.grad,q.grad,atol=1.5e-4,rtol=2e-4)


@pytest.mark.parametrize("mode",SPAN)
def test_full_vs_short_clocks_and_future_invariance(tmp_path,mode):
    def run(tags,change):
        f=source(tmp_path/tags,change)
        m=actor(mode,128)
        with torch.no_grad():
            return m.decision_rate.source_rows(m,f,[295,296])
    z=run("original",None)
    assert torch.equal(z,run("future",slice(297,None)))
    old=run("older",slice(0,35))
    middle=run("middle",slice(100,130))
    assert torch.equal(z,old) == (SPAN[mode] is not None)
    assert torch.equal(z,middle) == (SPAN[mode]==32)


def test_verified_reuse_and_undamaged_source(tmp_path,monkeypatch):
    monkeypatch.setenv("STOCKAGENT_SPARSE_ROW_DISK_CACHE_DIR",str(tmp_path/"csr"))
    monkeypatch.setenv("STOCKAGENT_DECISION_PREFIX_CACHE",str(tmp_path/"anchors"))
    f=source(tmp_path/"source")
    m=actor("span_full")
    ref=deepcopy(m)
    bank=prefix_bank(m,f)
    x=bank.before(256,m.candle_encoder)
    reopened=prefix_bank(ref,f)
    assert torch.equal(x,reopened.before(256,ref.candle_encoder))
    assert reopened.hits==1 and reopened.built==0
    path=bank._file(256)
    with np.load(path) as doc:
        a,meta=doc['values'],doc['metadata']
    a[0,2]+=.125
    np.savez(path,values=a,metadata=meta)
    new=actor("span_full")
    with pytest.raises(ValueError,match="incompatible"):
        prefix_bank(new,f).before(256,new.candle_encoder)


def test_bounded_tiles_never_derive_from_the_all_history_cache(tmp_path):
    f=source(tmp_path)
    m=actor("span_256")
    bank=prefix_bank(m,f)
    first=bank.previous_tiles(256,3,m.candle_encoder)
    assert set(bank.tiles)=={128,192,256} and not bank.states and bank.cursor==0
    second=bank.previous_tiles(320,3,m.candle_encoder)
    assert bank.built==4 and not torch.equal(first,second)
    assert torch.equal(first,bank.previous_tiles(256,3,m.candle_encoder))
    assert bank.built==4
    with pytest.raises(ValueError):
        bank.previous_tiles(64,2,m.candle_encoder)


@pytest.mark.parametrize("mode", ["span_full","span_variable","span_open"])
def test_action_independent_of_transport_and_checkpoint(tmp_path,mode):
    f=source(tmp_path)
    # The unused positional table has a different size and consumes a
    # different number of random draws. Match every actual weight explicitly.
    reference=actor(mode,128,32).state_dict()
    def run(transport,checkpoint):
        m=actor(mode,128,transport)
        m.load_state_dict({k:(v[:,:transport] if k=="time_position" else v)
                           for k,v in reference.items()},strict=True)
        m.factorized_encoder_checkpoint=checkpoint
        mask=torch.ones(4,9,dtype=torch.bool)
        mask[:,2]=False
        z=m.forward_from_panel_slab(FactorizedPanelSlab(f,np.arange(301-transport,304)),mask)
        assert z[:,2].count_nonzero()==0
        (z*torch.arange(9)).sum().backward()
        for name,p in m.named_parameters():
            if "decision_rate." in name:
                assert p.grad is not None and torch.isfinite(p.grad).all() and p.grad.norm()>0,name
        return z.detach()
    torch.testing.assert_close(run(1,False),run(32,True),rtol=1.e-5,atol=1.e-5)
    fingerprints=[_project_temporal_basis_model_config(dict(decision_rate_mode=k))["decision_rate_contract"]
                  for k in ("span_full","span_256","span_32")]
    assert len({x["horizon"] for x in fingerprints})==3


@pytest.mark.parametrize("mode",["span_full","span_open","span_variable"])
def test_measured_description_handles_history_and_precision(tmp_path,mode):
    f=source(tmp_path)
    m=actor(mode,64).eval()
    record=describe_encoder(m,f,np.arange(278,318))
    assert sum(record["precision_counts"].values())==40*9
    if mode!="span_variable":
        assert record["z"]["bits"]==40*9*64*32
    else:
        assert record["precision_counts"]["32"]==40


def test_control_replays_only_dense_mix_with_identical_gradients(tmp_path, monkeypatch):
    from stockagent.models import causal_envelope as ca
    from stockagent.training.trainer import _PanelSlabForwardWrapper
    from torch.utils.checkpoint import checkpoint

    features = source(tmp_path)
    model = actor("state_control",64,32)
    wrapped = _PanelSlabForwardWrapper(model)
    targets = np.arange(252,264)
    slab = FactorizedPanelSlab(features,np.arange(targets[0]-31,targets[-1]+1))
    mask = torch.ones(len(targets),9,dtype=torch.bool)
    original = ca.project_factorized_sparse_rows
    calls = []
    def count(*args,**kw):
        calls.append(tuple(args[1].rows))
        return original(*args,**kw)
    monkeypatch.setattr(ca,"project_factorized_sparse_rows",count)
    def run():
        calls.clear()
        model.zero_grad(set_to_none=True)
        y = wrapped(slab,mask)
        y.square().sum().backward()
        grads = {k:p.grad.clone() for k,p in model.named_parameters() if p.grad is not None}
        return y.detach(),grads,list(calls)
    actual,grads,new_calls = run()
    model.factorized_encoder_checkpoint=False
    def replay(m,inputs):
        def inner(_):
            return m.decision_rate.source_rows(m,inputs.source,inputs.rows[31:])
        return checkpoint(inner,m.candle_encoder.candle_query,use_reentrant=False)
    monkeypatch.setattr(model.decision_rate,"encode_slab",replay)
    expected,oracle,old_calls = run()
    assert new_calls and old_calls==new_calls*2 and grads.keys()==oracle.keys()
    torch.testing.assert_close(actual,expected,atol=0,rtol=0)
    for name in grads:
        torch.testing.assert_close(grads[name],oracle[name],atol=0,rtol=0)


def test_utility_time_and_cost_are_independent():
    rows={key:dict(cohort="2025",bits=b,log_bp_day=v,wall=w)
          for key,b,v,w in [("small_slow",4,2,100),("large_fast",16,2,5),("inferior",20,1,20)]}
    assert frontier(rows,"bits")==["small_slow"]
    assert frontier(rows,"bits",other_costs=("wall",))==["small_slow","large_fast"]
    timing=[dict(epoch=i,complete_epoch_wall_s_max_rank=t,timing_rank_count=2)
            for i,t in enumerate([400,33,3,55,4],1)]
    curve=[dict(epoch=i,val_mean=-1.,improved=i==1,train_deferred_validation_retries=int(i==4))
           for i in range(1,6)]
    info=workflow_receipt(timing,curve,world_size=2,complete_seconds=520)
    assert info["epoch3_plus_median_s"]==4 and info["epoch3_plus_max_s"]==55
    assert info["first_epoch_s"]==400 and info["retries"]==1
    for bad in (timing[:-1],timing[::-1],[dict(t,timing_rank_count=1) for t in timing]):
        with pytest.raises(ValueError):
            workflow_receipt(bad,curve,world_size=2)
    with pytest.raises(ValueError,match="fold time"):
        workflow_receipt(timing,curve,world_size=2,complete_seconds=40)
