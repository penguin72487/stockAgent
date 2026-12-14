"""Causality, immutable inputs and sparse-action identity for both accounts."""
from dataclasses import dataclass, replace
import json
from types import SimpleNamespace as NS

import numpy as np
import pytest
import torch

from downloader.artifact_io import sha256_file
from scripts.prepare_tw_adaptive_market import lane_map, peers, summaries
from stockagent.data import adaptive_market as data
from stockagent.models.adaptive_market import AdaptiveMarketPolicy
from stockagent.training.checkpoint_contract import _project_temporal_basis_model_config


@dataclass
class Panel:
    dates: np.ndarray
    symbols: list
    features: np.ndarray
    feature_names: list
    stock_context_futures_portfolio_daily: object = None


def inputs(root, *, futures):
    rng = np.random.default_rng(51)
    axis = np.arange("2025-01-01", "2025-05-15", dtype="datetime64[D]")
    n = len(axis)
    symbols = ["x", "a", "v"]
    days = axis[126:131]
    slots = list("abcdef")
    gap = rng.standard_normal((5, 3, 1)).astype("f4") * 0.001
    panel = Panel(days, symbols, gap, [data.GAP], NS(dates=days, symbols=slots))
    arrays = {}
    for name, shape in [("values", (n, 3, 22)), ("market", (n, 8))]:
        x = rng.standard_normal(shape).astype("f4") * 0.01
        p = root / (name + ".npy")
        np.save(p, x)
        arrays[name] = {"sha256": sha256_file(p)}
    mode = "tw_stock_context_futures_portfolio" if futures else "tw_day_trade"
    m = dict(execution=mode, inputs=14726, contract=data.SOURCE, dates=axis.astype(str).tolist(),
             symbol_sha256=data.axis_hash(symbols), features=22, horizons=[1, 2, 4],
             slot_count=6 if futures else 0, arrays=arrays)
    if futures:
        a = np.tile(np.array([0, 2, 3, 6, 6], dtype="i2"), (n, 1))
        p = root / "0845-lanes.npy"
        np.save(p, a)
        m.update(clock="0845", first_row=125, decision_rows=len(days), date_sha256=data.axis_hash(days),
                 slot_sha256=data.axis_hash(slots), snapshot_sha256="7"*64,
                 lanes={"shape": list(a.shape), "sha256": sha256_file(p)})
    path = root / "manifest.json"
    path.write_text(json.dumps(m))
    f = NS(adaptive_market_manifest_path=str(path), adaptive_market_manifest_sha256=sha256_file(path))
    cfg = NS(training=NS(financial_transformer=f), trading=NS(execution_mode=mode),
             data=NS(day_trade_open_feature=True, tw_futures_portfolio_slot_count=len(slots)))
    return panel, cfg, path


def test_stock_pointer_boundary_open_and_causality(tmp_path):
    torch.manual_seed(111)
    p, cfg, path = inputs(tmp_path, futures=False)
    result = data.attach_panel(p, cfg)
    x = torch.from_numpy(result.features)
    assert x[:, 0, :2].tolist() == [[0,126], [0,127], [1,0], [1,1], [1,2]]
    np.testing.assert_array_equal(x[:, :, 2].numpy(), p.features[:, :, 0])
    policy = AdaptiveMarketPolicy(path, sha256_file(path), 3, 16, futures=False)
    mask = torch.tensor([[True, True, False], [False, False, False]])
    output = policy(x[:3].unfold(0, 2, 1).movedim(-1, 1), mask)
    assert output.shape == mask.shape and not output[~mask].any()
    assert torch.all(output.abs().sum(-1) <= 1.00001)
    policy.values[129:].fill_(-5555)
    policy.common[129:].fill_(555)
    torch.testing.assert_close(output, policy.forward_from_panel_slab(x[:3], mask))
    assert set(policy.state_dict()).isdisjoint({"values", "common", "slots"})
    output[0, 0].backward()
    assert all(p.grad is not None and torch.isfinite(p.grad).all() for p in policy.parameters())
    with pytest.raises(ValueError, match="ordering"):
        data.attach_panel(replace(p, symbols=p.symbols[::-1]), cfg)
    with pytest.raises(ValueError, match="opening"):
        data.attach_panel(replace(p, feature_names=["wrong"]), cfg)


def test_futures_lanes_equal_dense_actions_and_parameter_gradients(tmp_path):
    torch.manual_seed(43)
    panel, cfg, path = inputs(tmp_path, futures=True)
    assert data.GAP not in data.attach_panel(panel, cfg).feature_names
    data.verify_snapshot(panel, cfg, "7"*64)
    with pytest.raises(ValueError, match="calendar"):
        data.verify_snapshot(panel, cfg, "0"*64)
    policy = AdaptiveMarketPolicy(path, sha256_file(path), 3, 16, futures=True)
    mask = torch.tensor([[1,0,1,1,0,0], [0,0,0,0,0,0]], dtype=torch.bool)
    raw = torch.randn(2, 6, 31)*.001
    raw[0, :, 18] = torch.tensor([0,1,-1,2,0,0])
    ctx = dict(candidate_features=raw, candidate_mask=mask, hierarchy_row=torch.tensor([0,1]))
    action = policy(None, portfolio_context=ctx)
    assert action.shape == (2, 6, 2) and not action[...,0][~mask].any()
    torch.testing.assert_close(action[...,1], mask.float())
    assert torch.all(action[...,0].abs().sum(-1) <= .25001)
    cotangent = torch.randn_like(action)
    g = torch.autograd.grad((action*cotangent).sum(), tuple(policy.parameters()))
    assert sum(x.abs().sum() for x in g) > 0
    policy.values[127:].fill_(110)
    policy.common[127:].fill_(110)
    policy.slots = torch.arange(6).expand(len(policy.values), 6).contiguous()
    raw[~mask] = 20
    raw[..., 0] = 77
    raw[..., 12:18] = -44
    raw[..., 24:] = 444
    dense = policy.forward_from_panel_slab(None, portfolio_context=ctx)
    torch.testing.assert_close(action, dense)
    g2 = torch.autograd.grad((dense*cotangent).sum(), tuple(policy.parameters()))
    for a, b in zip(g, g2, strict=True):
        torch.testing.assert_close(a, b, atol=2e-6, rtol=1e-5)


def test_input_and_resume_reject_changed_content(tmp_path):
    _, cfg, path = inputs(tmp_path, futures=True)
    sha = sha256_file(path)
    with pytest.raises(ValueError, match="digest"):
        data.checked_source(path, "1"*64)
    (tmp_path / "market.npy").write_bytes(b"wrong")
    with pytest.raises(ValueError, match="values changed"):
        data.load_arrays(path, sha, 3)
    f = vars(cfg.training.financial_transformer)
    projected = _project_temporal_basis_model_config(f)
    assert projected["adaptive_information_contract"] == data.CONTRACT
    assert projected["adaptive_market_manifest_sha256"] == sha
    assert _project_temporal_basis_model_config(dict.fromkeys(f)) == _project_temporal_basis_model_config({})


def test_peer_history_has_no_future_self_or_named_groups():
    r = np.array([[1, 2, -1, -2], [3, 1, 5, 2], [9, -2, 4, 8], [0, 0, 0, 0]], "f4")
    ok = np.ones_like(r, dtype=bool)
    result = peers(r, ok)
    np.testing.assert_array_equal(result[2, :, 0], [-2, 9, 8, 4])
    r[2, 0] = -9
    r[3] = 12
    assert peers(r, ok)[2, 0, 0] == -2
    np.testing.assert_array_equal(peers(r, ok)[:2], result[:2])
    ok[1, 0] = False
    assert peers(r, ok)[2, 0, 2] == 0
    np.testing.assert_allclose(peers(r, ok)[2, 0, 0], (-2 + 4 + 8) / 3)
    group = [3, 0, 1, 2]
    np.testing.assert_array_equal(peers(r[:, group], ok[:, group]), peers(r, ok)[:, group])
    old = np.array([[0., 2., -4., 3.]], "f4")
    now = np.array([[6., 2., -3., 0.]], "f4")
    np.testing.assert_allclose(summaries(now, old), summaries(now[:, group], old[:, group]))
    assert np.isfinite(summaries(now * 0, old * 0)).all()


def test_lane_map_preserves_every_visible_member_and_prior_position():
    mask = np.zeros((4, 20), bool)
    mask[1, 9] = True
    mask[2, :17] = True
    mask[3, [0, 19]] = True
    lanes = lane_map(mask, np.arange(1, 5), 6)
    assert lanes.shape == (6, 32) and (lanes[[0, 1, 5]] == 20).all()
    for i in range(len(mask)):
        row = lanes[i+1]
        np.testing.assert_array_equal(row[row<20], np.flatnonzero(mask[i]))
    with pytest.raises(ValueError):
        lane_map(mask, np.array([0, 1, 2, 4]), 6)
