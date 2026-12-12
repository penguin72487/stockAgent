import copy
import hashlib
import io
import json
from types import SimpleNamespace

import numpy as np
import pytest
import torch
import torch.distributed as dist
import torch.multiprocessing as mp

from stockagent.data import tw_futures_issuer_route as route
from stockagent.training.benchmark_receipt import validation_losses_for_timed_epochs
from stockagent.training.multiobjective import (
    TASK_NAMES,
    combine_task_gradients,
    periodic_mgda_coefficients,
    save_periodic_mgda_calibration,
)
from stockagent.training.return_adjoint import (
    return_adjoint_contract,
    task_return_gradients,
)


def _distributed_refresh_worker(rank, rendezvous):
    dist.init_process_group(
        "gloo", init_method="file://" + rendezvous, rank=rank, world_size=2
    )
    try:
        torch.set_num_threads(1)
        generator = torch.Generator().manual_seed(71 + rank)
        x = torch.randn(8, 5, dtype=torch.double, generator=generator)
        p = torch.nn.Parameter(torch.linspace(-0.008, 0.007, 5, dtype=torch.double))
        opt = torch.optim.SGD([p], lr=0.001)
        for epoch in (1, 2):
            r = (x @ p).tanh()
            chunks = [torch.empty_like(r) for _ in range(2)]
            dist.all_gather(chunks, r.detach())
            _, all_cot = task_return_gradients(torch.cat(chunks), (0, 2 * len(r)))
            cot = all_cot[:, rank * len(r) : (rank + 1) * len(r)]
            rows = torch.stack(
                [
                    torch.autograd.grad(r, p, grad_outputs=c, retain_graph=True)[0]
                    for c in cot
                ]
            )
            dist.all_reduce(rows)
            rows /= 2
            if epoch == 1:
                g, diag = combine_task_gradients(rows, "mgda_l2", seed=42, step=1)
                save_periodic_mgda_calibration(opt.param_groups[0], 1, 4, diag)
            else:
                w = r.new_tensor(periodic_mgda_coefficients(opt.param_groups[0], 2, 4))
                (g,) = torch.autograd.grad(r, p, grad_outputs=w @ cot)
                dist.all_reduce(g)
                g /= 2
                torch.testing.assert_close(g, w @ rows)
            p.grad = g
            opt.step()
        other = p.detach().clone()
        dist.broadcast(other, 0)
        torch.testing.assert_close(p, other, rtol=0, atol=0)
    finally:
        dist.destroy_process_group()


@pytest.mark.skipif(not dist.is_gloo_available(), reason="requires two Gloo ranks")
def test_periodic_global_parameter_weights_commute_with_rank_reduction(tmp_path):
    mp.spawn(
        _distributed_refresh_worker, args=(str(tmp_path / "gloo"),), nprocs=2, join=True
    )


def test_timed_validation_uses_per_epoch_value_even_when_best_stays_fixed():
    rows = [
        dict(epoch=i, val_mean=v, best_val_loss=-3.0)
        for i, v in enumerate([-3.0, -1.0, 2.0, 0.0], 1)
    ]
    assert validation_losses_for_timed_epochs(rows, epochs=4) == [-3.0, -1.0, 2.0, 0.0]
    for bad in (
        rows[1:],
        rows[::-1],
        [*rows[:-1], {"epoch": 4, "best_val_loss": -3}],
        [*rows[:-1], {"epoch": 4, "val_mean": float("nan")}],
    ):
        with pytest.raises(ValueError):
            validation_losses_for_timed_epochs(bad, epochs=4)


def test_periodic_weighted_current_return_vjp_matches_sum_and_checkpoint_resume():
    dtype = torch.double
    x = torch.tensor(
        [[0.3, -0.7], [-0.2, 0.45], [0.1, 0.2], [-0.4, -0.2], [0.2, 0.4], [-0.3, 0.1]],
        dtype=dtype,
    )
    p = torch.nn.Parameter(torch.tensor([0.012, -0.008], dtype=dtype))
    optimizer = torch.optim.SGD([p], lr=0.001)

    def grads():
        ret = torch.sin(x @ p)
        _, seeds = task_return_gradients(ret.detach(), (0, len(ret)))
        rows = torch.stack(
            [
                torch.autograd.grad(ret, p, grad_outputs=s, retain_graph=True)[0]
                for s in seeds
            ]
        )
        return ret, seeds, rows

    ret, seeds, rows = grads()
    mixed, diag = combine_task_gradients(rows, "mgda_l2", seed=42, step=1)
    save_periodic_mgda_calibration(optimizer.param_groups[0], 1, 4, diag)
    raw = p.new_tensor(periodic_mgda_coefficients(optimizer.param_groups[0], 2, 4))
    torch.testing.assert_close(raw @ rows, mixed)
    with torch.no_grad():
        p.add_(torch.tensor([0.0007, -0.002], dtype=dtype))
    ret, seeds, rows = grads()
    (current,) = torch.autograd.grad(ret, p, grad_outputs=raw @ seeds)
    torch.testing.assert_close(current, raw @ rows)
    checkpoint = io.BytesIO()
    torch.save(optimizer.state_dict(), checkpoint)
    checkpoint.seek(0)
    new = torch.optim.SGD([p], lr=0.2)
    new.load_state_dict(torch.load(checkpoint, weights_only=True))
    assert periodic_mgda_coefficients(new.param_groups[0], 4, 4) == tuple(raw.tolist())
    assert periodic_mgda_coefficients(new.param_groups[0], 5, 4) is None
    with pytest.raises(ValueError):
        periodic_mgda_coefficients({}, 3, 4)
    with pytest.raises(ValueError):
        periodic_mgda_coefficients(new.param_groups[0], 6, 4)
    bad = copy.deepcopy(diag)
    bad["raw_coefficient_" + TASK_NAMES[-1]] = float("inf")
    with pytest.raises(ValueError):
        save_periodic_mgda_calibration({}, 5, 4, bad)
    unchanged = return_adjoint_contract(
        "trajectory_mgda_l2_parameter", dated_futures=True, record_log_gradient=True
    )
    changed = return_adjoint_contract(
        "trajectory_mgda_l2_parameter",
        dated_futures=True,
        record_log_gradient=True,
        mgda_refresh_interval=4,
    )
    assert (
        unchanged["abi"] != changed["abi"] and changed["reuse_trajectory_passes"] == 2
    )


def test_prior_contract_order_is_masked_deterministic_and_independent_of_later_rows():
    f = np.zeros((2, 8, len(route.COLUMNS)), np.float32)
    f[:, :, route.UNDERLYING] = [0, 0, 0, 1, 1, 1, 2, -1]
    f[:, :, route.TENOR] = [2, 1, 1, 1, 1, 1, np.nan, 0]
    f[:, :, route.VOLUME] = [100, 7, 7, 5, 9, 9, 0, 0]
    f[:, :, route.CASH_REQUIREMENT] = [1, 1000, 100, 5, 20, 20, np.nan, 1]
    mask = np.ones(f.shape[:2], bool)
    mask[0, 2] = False
    mask[1, 4] = False
    out = route.preferred_issuer_slots(f, mask, 3)
    assert np.flatnonzero(out[0]).tolist() == [1, 4, 6]
    assert np.flatnonzero(out[1]).tolist() == [2, 5, 6]
    f[1, :, route.TENOR] = np.arange(8)
    mask[1] = False
    assert np.array_equal(route.preferred_issuer_slots(f, mask, 3)[0], out[0])
    f[0, 0, route.UNDERLYING] = 0.4
    with pytest.raises(ValueError):
        route.preferred_issuer_slots(f, mask, 3)


def test_route_provenance_shape_content_and_stable_axes(tmp_path):
    dates = np.asarray(["2026-01-02", "2026-01-05"], dtype="datetime64[D]")
    symbols = ["a", "b"]
    data = np.zeros((2, 11), bool)
    data[0, 10] = True
    data[1, 9] = True
    member = tmp_path / "preferred.npy"
    np.save(member, np.packbits(data, axis=1, bitorder="little"))

    def sha(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    path = tmp_path / "manifest.json"
    path.write_text(
        json.dumps(
            dict(
                contract=route.CONTRACT,
                stocks=2,
                slots=11,
                dates=2,
                date_sha256=route.axis_hash(dates),
                symbol_sha256=route.axis_hash(symbols),
                snapshot_sha256="a" * 64,
                packed_sha256=sha(member),
            )
        )
    )
    digest = sha(path)
    model = SimpleNamespace(
        futures_underlying_score="own_preferred",
        futures_issuer_route_path=str(path),
        futures_issuer_route_sha256=digest,
    )
    cfg = SimpleNamespace(training=SimpleNamespace(financial_transformer=model))
    panel = SimpleNamespace(dates=dates, symbols=symbols)
    route.verify_attached_route(panel, cfg, snapshot_sha="a" * 64)
    np.testing.assert_array_equal(
        route.load_preferred_slots(path, digest, stocks=2, slots=11), data
    )
    with pytest.raises(ValueError):
        route.verify_attached_route(panel, cfg, snapshot_sha="b" * 64)
    panel.symbols = symbols[::-1]
    with pytest.raises(ValueError):
        route.verify_attached_route(panel, cfg, snapshot_sha="a" * 64)
    with member.open("ab") as f:
        f.write(b"!")
    with pytest.raises(ValueError):
        route.load_preferred_slots(path, digest, stocks=2, slots=11)
