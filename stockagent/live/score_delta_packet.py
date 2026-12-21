"""Explicit bounded worker entry for a version-locked factorized score replay.

Use inside the existing worker lock, admitted GPU turn and memory reservation.
No implicit dispatch, task creation, fallback or change to numerical acceptance.
"""
from __future__ import annotations
import copy
import os
from types import SimpleNamespace
import inspect
from hashlib import sha256
from pathlib import Path
from time import perf_counter
import math
import torch
from . import score_attribution_worker as worker
from .score_delta_inputs import prepare
from .score_delta_layout import need
from .score_delta_projection import FrozenScores
from .score_delta_owner import bind_prepared_forward
from .score_delta_cuda import DeviceGrid
from .completed_inference_cache import identity_digest


def _windows(pair, original, reference):
    inputs = tuple(pair.raw)
    expected = tuple(copy.deepcopy(x) for x in (original, reference))
    need(len(inputs) == 2 and inputs[0].data_ptr() != inputs[1].data_ptr()
         and all(x.dtype == torch.float32 and x.device.type == "cpu" and not x.requires_grad
                 and tuple(x.shape) == tuple(pair.shape) for x in inputs), "raw endpoint storage")
    versions = tuple((id(x), x._version) for x in inputs)
    ids = tuple(j["receipt_id"] for j in expected)
    def check():
        pair.prove()
        pair.guard()
        need(pair.receipts == ids and tuple((id(x), x._version) for x in pair.raw) == versions,
             "stale prepared inputs")
    def load(job, side):
        need(type(side) is int and side in (0, 1) and job == expected[side], "changed packet selection")
        check()
        return inputs[side]
    return load


def _eligible(job, base):
    return (base is not None and all(rec.get("retention") is None and "_anchor" not in rec
            and rec["window"]["kind"] == "factorized_members" for rec in (job, base))
            and job["runtime"]["device"] == "cuda" and job["runtime"]["amp_dtype"] == "torch.bfloat16"
            and all(job[k] == base[k] for k in ("symbols", "features", "runtime", "score_field",
                                               "code_sha256", "resolved_config_sha256"))
            and job["checkpoint"]["sha256"] == base["checkpoint"]["sha256"]
            and worker._comparable_reference(base, job))


def admit_controls(root, directory, job, base, batch, max_nodes, claimed):
    """Only fixed, fully published groups may enter the prepared gradient lane."""
    if not _eligible(job, base):
        return None
    index = directory / "group_index.json"
    projection = directory / "group_projection.json"
    ledger = directory / "prepared_owner.json"
    if not index.is_file() or not projection.is_file():
        return None
    receipts = job["receipt_id"], base["receipt_id"]
    stamp = dict(contract="prepared_gradient_owner_v1", receipts=list(receipts), batch=batch, max_nodes=max_nodes)
    previous = worker.read_object(ledger, 8192) if claimed else None
    if previous is not None:
        need({k: previous.get(k) for k in stamp} == stamp
             and worker._SHA.fullmatch(str(previous.get("implementation", ""))), "prepared owner mismatch")
    work = root / "gradient_work" / job["market"]
    def old_cursor():
        return any(os.path.lexists(work / (job["key"] + "-" + str(n) + ".npz"))
                   for n in worker._GRADIENT_NODES)
    if old_cursor():
        return None
    if not claimed:
        # Never reinterpret a partial report, candidate or previously untracked experiment.
        if any(p.name.startswith("stock_") and p.name.endswith(".json") for p in directory.iterdir()):
            return None
        if work.is_dir() and any(p.name.startswith(job["key"]+"-prepared-") for p in work.iterdir()):
            raise worker.StudyDeferred("pending", component="prepared_orphan")
    paths = (index, projection, directory/"reference.json", Path(job["execution_weights_path"]))
    observed = tuple(worker.generation(p) for p in paths)
    def check():
        if (observed != tuple(worker.generation(p) for p in paths) or old_cursor()
                or any(p.is_symlink() for p in paths[:3])):
            raise worker.StudyDeferred("original_changed", component="prepared_controls")
    targets = worker._manifest_targets(job)
    expected, _, selected = targets
    if not selected or worker.read_object(index, 192 * 1024) != worker._projection_index(job, base, expected, selected):
        return None
    groups = worker._groups(job)
    names, _, by_feature, _ = groups
    axes = {"groups": names, "features": job["features"], "feature_group": by_feature,
            "window_dates": job["window_dates"]}
    def unavailable():
        raise worker.StudyDeferred("pending", component="prepared_projection")
    group = worker._group_projection(directory, job, base, unavailable,
                                     shape=(len(names),len(expected)), axes=axes)
    need(type(group.get("exact")) is bool and all(type(group.get(k)) is int and group[k] > 0
         for k in ("paths", "coalitions")), "incomplete projection")
    check()
    def claim(implementation):
        nonlocal previous
        check()
        record = dict(stamp, implementation=implementation)
        if previous is None:
            need(not os.path.lexists(ledger), "prepared claim changed")
            worker.write_private_json(ledger, record)
            previous = record
        need(previous == record == worker.read_object(ledger, 8192), "prepared implementation changed")
    return SimpleNamespace(receipts=receipts, targets=targets, groups=groups,
                           projection=group, check=check, claim=claim)


def compute_prepared_packet(root, directory, *, batch, deadline, input_budget_bytes, max_nodes, controls=None):
    """Owner-bound opt-in only. input_budget_bytes covers FusedRMS storage, not total RSS."""
    need(type(input_budget_bytes) is int and input_budget_bytes > 0 and math.isfinite(deadline)
         and type(batch) is int and batch > 0 and max_nodes in worker._GRADIENT_NODES,
         "invalid bounded reservation")
    job = worker._prove_object(directory)
    base = worker._bound_reference(root, directory, job)
    need(_eligible(job, base), "ineligible factorized reference")
    if controls is not None:
        need(controls.receipts == (job["receipt_id"],base["receipt_id"]), "changed packet selection")
        controls.check()
    def factory(current, mask):
        need(current == job and tuple(mask.tolist()) == tuple(job["mask"]), "score identity")
        forward = worker._load_forward(current, mask)
        need(forward.evaluated_code_sha256 == current["code_sha256"]
             and callable(getattr(forward, "reduced_integrand", None)), "mismatched frozen scorer")
        net = inspect.getclosurevars(forward.reduced_integrand).nonlocals["model"]
        need(not net.training and all(not p.requires_grad and p.device.type == "cuda"
                                      and p.dtype == torch.float32 for p in net.parameters()), "frozen model")
        # Copy weights only, never the data cube. Preserve the native model and its device.
        model = copy.deepcopy(net).cpu()
        refresh = getattr(controls,"refresh_budget",None)
        cap = input_budget_bytes if refresh is None else min(input_budget_bytes, refresh())
        pair = prepare(root, directory, model.candle_encoder, cap=cap, keep_endpoints=True)
        load = _windows(pair, current, base)
        def activate(observed, reference):
            need(load(current, 0) is observed and load(base, 1) is reference, "endpoint identity")
            need(perf_counter() < deadline, "expired turn")
            grid = DeviceGrid(net, FrozenScores(model, pair))
            bind_prepared_forward(forward, grid, current, base)
            forward.prepared_implementation = identity_digest(
                [forward.prepared_implementation, sha256(Path(__file__).read_bytes()).hexdigest()])
            if controls is not None:
                controls.claim(forward.prepared_implementation)
        forward.input_for_packet = load
        forward.admit_prepared_gradient = activate
        return forward
    factory.prepared_controls = controls
    return worker.compute_packet(root, directory, job, base, batch=batch, device="cpu",
                                 max_nodes=max_nodes, deadline=deadline, forward_factory=factory)
