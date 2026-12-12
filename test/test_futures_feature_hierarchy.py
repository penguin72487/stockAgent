from datetime import datetime
import hashlib
import json
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest
import torch

from scripts import prepare_tw_futures_feature_hierarchy as prepare
from stockagent.data import futures_feature_hierarchy as data
from stockagent.models.futures_feature_hierarchy import (
    FuturesFeatureHierarchy,
    exclude_verified_hierarchy_buffers,
    leave_one_out,
)
from stockagent.training.trainer import (
    _derivative_portfolio_context,
    _pad_derivative_candidate_context_first_dim,
)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def panel(tmp_path):
    days = ["2023-06-29", "2023-06-30", "2023-07-03", "2023-07-04"]
    stocks = ["a", "b", "c", "d", "e"]
    rng = np.random.default_rng(716)
    rand = lambda *shape: rng.normal(size=shape).astype("float32")
    sectors = len(data.SECTORS) + 1
    ids = np.array([[1, 1, 2, 1, 0]] * 4, dtype="uint8")
    arrays = dict(
        global_values=rand(4, 2),
        taiwan_values=rand(4, 3),
        calendar=data.calendar_values(days),
        venue_values=rand(4, 3, len(data.VENUE_FEATURES)),
        sector_values=rand(4, sectors, len(data.SECTOR_FEATURES)),
        venue_ids=ids,
        official_ids=np.zeros_like(ids),
        exposure_ids=ids,
        permuted_ids=ids[:, [2, 0, 1, 3, 4]],
    )
    arrays["venue_values"][:, 0] = arrays["sector_values"][:, 0] = 0
    manifest = dict(
        contract=data.CONTRACT,
        dates=4,
        stocks=5,
        date_sha256=data.axis_hash(days),
        symbol_sha256=data.axis_hash(stocks),
        global_channels=["g1", "g2"],
        taiwan_channels=["t1", "t2", "t3"],
        arrays={},
    )
    for name, a in arrays.items():
        path = tmp_path / (name + ".npy")
        np.save(path, a, allow_pickle=False)
        manifest["arrays"][name] = dict(
            shape=list(a.shape), dtype=a.dtype.str, sha256=digest(path)
        )
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    return path, digest(path), days, stocks


def test_projection_matches_broadcast_forward_and_all_gradients(panel):
    path, sha, _, _ = panel
    torch.manual_seed(735)
    net = FuturesFeatureHierarchy(8, "peers", path, sha, 5)
    x = torch.randn(3, 5, 8, requires_grad=True)
    m = torch.tensor(
        [[1, 1, 1, 1, 0], [1, 1, 0, 1, 1], [1, 0, 0, 0, 0]], dtype=torch.bool
    )
    rows = torch.tensor([2, 0, 3])
    cotangent = torch.randn_like(x)
    torch.testing.assert_close(net(x, m, rows), x, atol=0, rtol=0)
    with torch.no_grad():
        net.output.weight.normal_()

    def run(broadcast):
        net.project_per_stock = broadcast
        result = net(x, m, rows)
        g = torch.autograd.grad((result * cotangent).sum(), (x, *net.parameters()))
        return result, g

    a, ga = run(False)
    b, gb = run(True)
    torch.testing.assert_close(a, b)
    for l, r in zip(ga, gb):
        torch.testing.assert_close(l, r, atol=3e-5, rtol=2e-5)
    assert all(v.isfinite().all() for v in ga) and net.state_dict().keys().isdisjoint(
        data.ARRAYS
    )
    net.mode = "flat"
    assert not torch.equal(net(x, m, rows), a)
    net.mode = "official_only"
    assert not torch.equal(net(x, m, rows), a)
    net.mode = "no_calendar"
    assert not torch.equal(net(x, m, rows), a)


def test_issuer_cannot_be_its_own_peer_and_missing_group_has_no_gradient():
    x = torch.tensor(
        [[[1.0], [3.0], [7.0], [11.0], [77.0], [13.0]]], requires_grad=True
    )
    y = leave_one_out(
        x,
        torch.tensor([[1, 1, 2, 0, 1, 1]]),
        torch.tensor([[1, 1, 1, 1, 0, 1]], dtype=torch.bool),
        3,
    )
    torch.testing.assert_close(
        y.flatten(), torch.tensor([8.0, 7.0, 0.0, 0.0, 0.0, 2.0])
    )
    (g,) = torch.autograd.grad(y[0, 0].sum(), x)
    torch.testing.assert_close(
        g.flatten(), torch.tensor([0.0, 0.5, 0.0, 0.0, 0.0, 0.5])
    )


def test_small_gain_allows_first_update_into_peer_parameters(panel):
    path, sha, _, _ = panel
    torch.manual_seed(91)
    inputs = torch.randn(3, 5, 8)
    mask = torch.ones(3, 5, dtype=torch.bool)
    rows = torch.tensor([2, 0, 3])
    for gain in (0.0, 0.02):
        torch.manual_seed(907)
        net = FuturesFeatureHierarchy(8, "peers", path, sha, 5, initial_gain=gain)
        net(inputs, mask, rows).square().sum().backward()
        assert bool(net.sector_peers.weight.grad.norm() > 0) == bool(gain)
        assert net.output.weight.grad.norm() > 0


@pytest.mark.parametrize("mode", ["peers", "official_only", "permuted", "no_calendar"])
def test_ordered_peer_membership_matches_all_model_gradients(panel, monkeypatch, mode):
    path, digest, _, _ = panel
    torch.manual_seed(149)
    a=FuturesFeatureHierarchy(8,mode,path,digest,5,initial_gain=.02)
    monkeypatch.setenv("STOCKAGENT_ORDERED_PEER_REDUCTION","1")
    b=FuturesFeatureHierarchy(8,mode,path,digest,5,initial_gain=.02)
    b.load_state_dict(a.state_dict(),strict=True)
    raw=torch.randn(3,5,8);rows=torch.tensor([2,0,2])
    mask=torch.tensor([[1,0,1,1,1],[1,1,0,1,1],[0,0,0,0,0]],dtype=torch.bool)
    u=torch.randn_like(raw)
    def result(net):
        inputs=raw.clone().requires_grad_()
        out=net(inputs,mask,rows)
        return (out,*torch.autograd.grad(out,(inputs,*net.parameters()),u))
    for x,y in zip(result(a),result(b),strict=True):
        torch.testing.assert_close(x,y,rtol=2e-5,atol=2e-6)


def test_civil_horizons_and_past_normalization():
    days = ["2024-02-29", "2024-03-01", "2024-03-05"]
    a = data.calendar_values(days)
    np.testing.assert_array_equal(a[0, 3:6], a[2, :3])
    assert a[0, 2] == 0
    x = np.arange(25, dtype="float32").reshape(5, 5)
    x2 = x.copy()
    x2[-1] += 10000
    np.testing.assert_array_equal(
        prepare.expanding_scale(x)[:-1], prepare.expanding_scale(x2)[:-1]
    )
    rng = np.random.default_rng(15)
    z = rng.normal(size=(126, 3))
    np.testing.assert_array_equal(
        prepare.pairwise_sector_exposure(z[:, [2, 0]], z), [3, 1]
    )
    np.testing.assert_array_equal(
        prepare.pairwise_sector_exposure(z[:39, [2, 0]], z[:39]), [0, 0]
    )


def test_ddp_source_exclusion_keeps_ordinary_buffer_and_checks_peer(panel, monkeypatch):
    path, sha, _, _ = panel
    root = torch.nn.Module()
    root.branch = FuturesFeatureHierarchy(8, "peers", path, sha, 5)
    root.register_buffer("ordinary", torch.ones(1))
    monkeypatch.setattr(torch.distributed, "get_world_size", lambda: 2)
    monkeypatch.setattr(
        torch.distributed,
        "all_gather_object",
        lambda out, local: out.__setitem__(slice(None), [local, local]),
    )
    assert exclude_verified_hierarchy_buffers(root) == {
        "branch." + name for name in data.ARRAYS
    }
    assert "ordinary" not in root._ddp_params_and_buffers_to_ignore
    assert all(
        name not in root._ddp_params_and_buffers_to_ignore
        for name, _ in root.named_parameters()
    )
    monkeypatch.setattr(
        torch.distributed,
        "all_gather_object",
        lambda out, local: out.__setitem__(
            slice(None), [local, [("branch", "0" * 64)]]
        ),
    )
    with pytest.raises(ValueError, match="across ranks"):
        exclude_verified_hierarchy_buffers(root)


def test_dated_group_key_is_pinned_and_batch_order_is_preserved(panel):
    path, sha, days, stocks = panel
    f = SimpleNamespace(
        futures_hierarchy_mode="peers",
        futures_hierarchy_manifest_path=path,
        futures_hierarchy_manifest_sha256=sha,
    )
    cfg = SimpleNamespace(training=SimpleNamespace(financial_transformer=f))
    data.validate_axes(SimpleNamespace(dates=days, symbols=stocks), cfg)
    with pytest.raises(ValueError, match="axes"):
        data.validate_axes(SimpleNamespace(dates=days, symbols=stocks[::-1]), cfg)
    batch = dict(
        derivative_candidate_features=torch.ones(2, 3, 4),
        derivative_candidate_mask=torch.ones(2, 3, dtype=torch.bool),
        derivative_panel_index=torch.tensor([3, 1]),
    )
    ctx = _derivative_portfolio_context(
        _pad_derivative_candidate_context_first_dim(batch, target_rows=4)
    )
    assert (
        ctx["hierarchy_row"].tolist() == [3, 1, 0, 0]
        and not ctx["candidate_mask"][2:].any()
    )
    with (path.parent / "exposure_ids.npy").open("ab") as file:
        file.write(b"x")
    with pytest.raises(ValueError, match="payload changed"):
        data.load_arrays(path, sha, len(stocks))


def test_old_sector_available_after_announcement_new_sector_after_effective(
    tmp_path, monkeypatch
):
    (tmp_path / "receipts").mkdir()
    path = tmp_path / "events.parquet"
    pl.DataFrame(
        dict(
            source_kind=["official_change"],
            market=["sii"],
            symbol=["9934"],
            source_url=["https://www.twse.com.tw/example"],
            announced_on=[datetime(2023, 6, 28)],
            effective_on=[datetime(2023, 7, 3)],
            old_category=["其他"],
            category=["居家生活"],
        )
    ).write_parquet(path)
    (tmp_path / "receipts/security_categories_history-test.json").write_text(
        json.dumps(dict(parquet_path=path.name, sha256=digest(path)))
    )
    monkeypatch.setattr(prepare, "read_source_parquet", pl.read_parquet)
    monkeypatch.setattr(
        prepare,
        "frozen_daily",
        lambda *args: pl.DataFrame(
            schema={
                k: pl.String
                for k in (
                    "公司代號",
                    "產業別",
                    "出表日期",
                    "SecuritiesCompanyCode",
                    "SecuritiesIndustryCode",
                    "Date",
                    "_downloaded_at_utc",
                )
            }
        ).lazy(),
    )
    ds = np.array(
        ["2023-06-27", "2023-06-28", "2023-06-29", "2023-06-30", "2023-07-03"],
        dtype="datetime64[D]",
    )
    group, _ = prepare.official_membership(
        tmp_path, tmp_path, ds, ["9934"], np.ones((5, 1), dtype="uint8"), {}
    )
    cats = list(data.SECTORS)
    assert group[:, 0].tolist() == [
        0,
        0,
        cats.index("20") + 1,
        cats.index("20") + 1,
        cats.index("38") + 1,
    ]
