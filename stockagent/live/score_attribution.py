"""Signed local attribution of the actual published score head.

This module belongs to the offline worker. It never changes the live scoring
function, trading mask, weights or paper ledger.
"""

from __future__ import annotations

from itertools import permutations
import math
import random
from typing import Callable, Sequence

import numpy as np
import torch

from .score_attribution_store import select_score_head
from .score_ig_precision import completeness_budget

IG_CONTRACT = "score_path_integrated_gradients_v1"
REPLACEMENT_CONTRACT = "same_model_group_to_historical_reference_v1"
SHAP_CONTRACT = "historical_reference_group_shapley_v1"
_SCOPES = ("stock", "shared", "peers")


def select_score_vector(output, *, declared: str | None = None) -> tuple[str, torch.Tensor] | None:
    """Use precisely the masked live score path, never its raw-score alias."""
    from stockagent.training.runtime import extract_weights_and_aux

    _, aux = extract_weights_and_aux(output)
    name, tensor = select_score_head(aux, expected=declared)
    if name is None:
        return None
    if not isinstance(tensor, torch.Tensor) or tensor.ndim != 2 or tensor.size(0) != 1:
        raise ValueError("attribution requires one ordered [1, symbol] score head")
    return name, tensor[0]


def reproduce_scores(forward, observed: torch.Tensor, mask: torch.Tensor,
                     expected: np.ndarray) -> tuple[np.ndarray, float, bool]:
    """The full eligible score vector, not only the rounded displayed stock."""
    with torch.no_grad():
        got = forward(observed).detach().float().cpu().numpy()
    axis = mask.detach().cpu().numpy()
    want = np.asarray(expected, dtype=np.float32)
    if axis.shape != want.shape or got.shape != want.shape or not axis.any():
        return got, math.inf, False
    a, b = got[axis], want[axis]
    if not np.isfinite(a).all() or not np.isfinite(b).all():
        return got, math.inf, False
    error = float(np.max(np.abs(a.astype(np.float64) - b)))
    return got, error, np.array_equal(a, b)


def _scope_reduce(product, *, stock: int, common: torch.Tensor) -> torch.Tensor:
    # A shared value may be broadcast in the original model. Sum its effects
    # across copies exactly once into the same feature/date cell.
    full = product.sum(dim=1, dtype=torch.float64)
    own = product[:, stock, :].to(torch.float64)
    zero = torch.zeros((), dtype=torch.float64, device=product.device)
    return torch.stack((torch.where(common, zero, own),
                        torch.where(common, full, zero),
                        torch.where(common, zero, full - own)))


def integrated_gradients(
    forward: Callable, observed: torch.Tensor, baseline: torch.Tensor,
    target: Sequence[int], shared_features: Sequence[bool],
    *, nodes: int, observed_scores: np.ndarray, baseline_scores: np.ndarray, checkpoint=None,
    prepared_node=None,
) -> dict[int, dict]:
    """Re-use each quadrature forward across all symbols in this work packet.

    The gradient is of one symbol's score, not a sum of model scores (which can
    even be identically zero for cross-sectional centering). Reduction happens
    on the device before one transfer per result.
    """
    if observed.ndim != 3 or observed.shape != baseline.shape:
        raise ValueError("IG requires matching [lookback, symbol, feature] inputs")
    if len(shared_features) != observed.shape[-1] or not target or not 1 <= nodes <= 256:
        raise ValueError("invalid attribution scope or quadrature count")
    if len(set(target)) != len(target) or any(not 0 <= j < observed.shape[1] for j in target):
        raise ValueError("invalid attribution target axis")
    common = torch.as_tensor(shared_features, dtype=torch.bool, device=observed.device)
    shape = (len(_SCOPES), observed.shape[0], observed.shape[2])
    areas = {i: torch.zeros(shape, device=observed.device, dtype=torch.float64) for i in target}
    missing_gradient = set()
    pos=checkpoint.restore(areas,missing_gradient) if checkpoint is not None else 0
    if not torch.equal(observed, baseline):
        if nodes<=128:
            xs, weights = np.polynomial.legendre.leggauss(nodes)
        else:
            from scipy.special import roots_legendre
            xs,weights=roots_legendre(nodes)
            if (not np.isfinite(xs).all() or not np.isfinite(weights).all()
                    or (weights<=0.).any() or not math.isclose(float(weights.sum()),2.,rel_tol=1e-12)):
                raise ValueError("invalid higher-order Legendre quadrature")
        reduced = getattr(forward,"reduced_integrand",None)
        if prepared_node is not None and (not callable(prepared_node) or reduced is None):
            raise ValueError("prepared nodes require a reduced integrand")
        with torch.enable_grad():
            for idx,(point,mass) in enumerate(zip(xs,weights,strict=True)):
                if idx<pos:continue
                if checkpoint is not None:checkpoint.before(idx,areas,missing_gradient)
                theta = (float(point) + 1.0) * 0.5
                at = None if prepared_node is not None else torch.lerp(baseline, observed, theta).requires_grad_(True)
                if reduced is not None:
                    if prepared_node is not None:
                        # The bounded, input-only reduction lives in the caller.
                        # Keep quadrature order, FP64 accumulation, checkpoint,
                        # completeness and report ownership in this one loop.
                        parts=prepared_node(theta,target,common,observed=observed,baseline=baseline)
                    else:
                        parts=reduced(at,target,common,observed=observed,baseline=baseline)
                    if set(parts)!=set(target) or any(v.shape!=shape or v.dtype!=torch.float64 for v in parts.values()):
                        raise ValueError("invalid reduced gradient axes")
                    for index,part in parts.items():
                        areas[index].add_(part,alpha=float(mass)*.5)
                    del at,parts
                    if checkpoint is not None:checkpoint.completed(idx+1,areas,missing_gradient)
                    continue
                out = forward(at)
                if out.shape != (observed.shape[1],):
                    raise ValueError("score axis changed during attribution")
                if not out.requires_grad:
                    missing_gradient.update(target)
                    break
                pending = [index for index in target if index not in missing_gradient]
                for position, index in enumerate(pending):
                    grad, = torch.autograd.grad(out[index], at,
                        retain_graph=position + 1 < len(pending), allow_unused=True)
                    if grad is None:
                        missing_gradient.add(index)
                        continue
                    # Don't allocate another full-universe tensor for delta or
                    # grad*delta (Factorized can exceed 5 GiB).
                    per_day = observed.shape[1] * observed.shape[2]
                    chunk = max(1, 2_000_000 // max(1, per_day))
                    for start in range(0, observed.shape[0], chunk):
                        end = start + chunk
                        product = grad[start:end] * (observed[start:end] - baseline[start:end])
                        part = _scope_reduce(product, stock=index, common=common)
                        areas[index][:,start:end].add_(part, alpha=float(mass) * 0.5)
                        del part, product
                    del grad
                del at, out
                if checkpoint is not None:checkpoint.completed(idx+1,areas,missing_gradient)
                if len(missing_gradient) == len(target):
                    break
    results = {}
    for index, area in areas.items():
        if index in missing_gradient:
            results[index] = {"status": "unsupported_gradient", "nodes": nodes}
            continue
        cells = area.detach().cpu().numpy()
        observed_score, baseline_score = float(observed_scores[index]), float(baseline_scores[index])
        residual = observed_score - baseline_score - float(cells.sum(dtype=np.float64))
        tolerance = completeness_budget(observed_score, baseline_score)
        if not np.isfinite(cells).all() or not math.isfinite(residual):
            results[index] = {"status": "nonfinite", "nodes": nodes}
        else:
            results[index] = {"status": "verified" if abs(residual) <= tolerance else "residual_exceeds_tolerance",
                "nodes": nodes, "residual": residual, "tolerance": tolerance,
                "feature_effects": cells.sum(axis=(0, 1)).tolist(),
                "scope_effects": dict(zip(_SCOPES, cells.sum(axis=(1, 2)).tolist(), strict=True)),
                "signed_time_matrix": cells.sum(axis=0).tolist()}
    return results


def _shap_paths(group_count: int, samples: int, seed: int):
    if group_count <= 4:
        return list(permutations(range(group_count))), True
    if type(samples) is not int or not 2 <= samples <= 128 or samples % 2:
        raise ValueError("approximate group SHAP needs an even number of paired permutations")
    randomizer = random.Random(seed)
    paths = []
    order = list(range(group_count))
    for _ in range(samples // 2):
        randomizer.shuffle(order)
        paths.extend((tuple(order), tuple(reversed(order))))
    return paths, False


def group_attribution(forward: Callable, observed: torch.Tensor, baseline: torch.Tensor,
                      groups: Sequence[Sequence[int]], *, expected: np.ndarray,
                      eligible: np.ndarray, samples: int = 8, seed: int = 123,scenario_cache=None) -> dict:
    """One complete score vector per unique coalition, shared by all stocks.

    This is a fixed, jointly observed historical-reference game, not a claim
    of conditional Shapley values. In each coalition all cells of one feature
    group move together; interaction is allocated by marginal contributions.
    """
    if observed.ndim != 3 or observed.shape != baseline.shape or not groups:
        raise ValueError("group attribution requires matched non-empty inputs")
    if len(groups) > 24 or any(not columns for columns in groups):
        raise ValueError("invalid feature-group axis")
    if sorted(col for columns in groups for col in columns) != list(range(observed.shape[-1])):
        raise ValueError("groups must partition the complete ordered feature axis")
    seen = np.asarray(eligible, dtype=bool)
    if seen.shape != (observed.shape[1],) or not seen.any():
        raise ValueError("group attribution requires the original eligibility mask")
    count, full = len(groups), (1 << len(groups)) - 1
    discovered = {full: np.asarray(expected, dtype=np.float64)}
    if discovered[full].shape != seen.shape or not np.isfinite(discovered[full][seen]).all():
        raise ValueError("group attribution requires reproduced original scores")
    paths, exact = _shap_paths(count, samples, seed)
    by_column = np.empty(observed.shape[-1], dtype=np.int32)
    for i, cols in enumerate(groups):
        by_column[list(cols)] = i
    by_column = tuple(int(n) for n in by_column)

    def value(coalition):
        result = discovered.get(coalition)
        if result is None and scenario_cache is not None:
            result=scenario_cache.get(coalition)
            if result is not None:discovered[coalition]=result
        if result is None:
            if scenario_cache is not None:scenario_cache.before()
            if coalition == 0:
                scenario = baseline
            else:
                use_current = torch.as_tensor([bool(coalition & (1 << i)) for i in by_column],
                    dtype=torch.bool, device=observed.device)
                scenario = torch.where(use_current, observed, baseline)
            with torch.no_grad():
                result = forward(scenario).detach().float().cpu().numpy().astype(np.float64)
            if result.shape != seen.shape or not np.isfinite(result[seen]).all():
                raise ValueError("coalition returned a different score axis or non-finite eligible scores")
            discovered[coalition] = result
            if scenario_cache is not None:scenario_cache.add(coalition,result)
        return np.where(seen, result, 0.)

    reference, current = value(0), value(full)
    sums = np.zeros((count, len(current)), dtype=np.float64)
    squares = np.zeros_like(sums)
    for order in paths:
        prior_key, prior = 0, reference
        for group in order:
            key = prior_key | (1 << group)
            next_value = value(key)
            effect = next_value - prior
            sums[group] += effect
            squares[group] += np.square(effect)
            prior_key, prior = key, next_value
    replacements = np.asarray([value(full ^ (1 << i)) for i in range(count)])
    mean = sums / len(paths)
    return {"baseline_scores": reference, "replacement_scores": replacements,
            "shap": mean, "path_std": np.sqrt(np.maximum(0., squares / len(paths) - mean * mean)),
            "shap_residual": current - reference - mean.sum(axis=0), "paths": len(paths),
            "coalitions": len(discovered), "exact": exact, "seed": seed}
