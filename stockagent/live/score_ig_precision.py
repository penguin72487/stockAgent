"""Conservative, resumable numerical evidence for full-axis score rankings."""

from __future__ import annotations

import math


CONTRACT = "score_ig_signed_grid_agreement_v1"
ORDERS = (8, 16, 32, 64, 128, 256)
SCOPES = ("stock", "shared", "peers")


def completeness_budget(score, reference):
    return max(1e-4, .005 * abs(score - reference))


def grid_budget(matrix_l1, previous_matrix_l1):
    # This is an empirical refinement threshold, not an integral error bound.
    # Absolute path mass avoids making near-zero net scores a new tolerance
    # bug. The original net-score completeness test still independently gates.
    return max(1e-4, .005 * max(matrix_l1, previous_matrix_l1))


def _arrays(result):
    import numpy as np

    cells = np.asarray(result["signed_time_matrix"], np.float64)
    scopes = np.asarray([result["scope_effects"][s] for s in SCOPES], np.float64)
    if cells.ndim != 2 or not cells.size or not np.isfinite(cells).all() or not np.isfinite(scopes).all():
        raise ValueError("invalid signed quadrature grids")
    return cells, scopes


def compare_grids(prior, current):
    """Compare every signed date/feature cell before reducing to a rank."""
    import numpy as np

    nodes = current["nodes"]
    if nodes not in ORDERS:
        raise ValueError("invalid quadrature order")
    evidence = {"contract": CONTRACT, "nodes": nodes, "state": "awaiting_second_grid"}
    if prior is None:
        return evidence
    old_order = prior["nodes"]
    if old_order not in ORDERS or nodes != old_order * 2:
        return evidence
    old, old_scope = _arrays(prior)
    new, new_scope = _arrays(current)
    if old.shape != new.shape:
        raise ValueError("signed quadrature grids use different axes")
    delta = new-old
    delta_l1 = float(np.abs(delta).sum(dtype=np.float64))
    scope_l1 = float(np.abs(new_scope-old_scope).sum(dtype=np.float64))
    new_l1, old_l1 = (float(np.abs(a).sum(dtype=np.float64)) for a in (new, old))
    budget = grid_budget(new_l1, old_l1)
    if not all(math.isfinite(v) for v in (delta_l1, scope_l1, new_l1, old_l1)):
        raise ValueError("nonfinite quadrature comparison")
    return {**evidence, "state": ("grid_agreement" if max(delta_l1, scope_l1) <= budget else "grid_disagreement"),
            "previous_nodes": old_order, "cell_delta_l1": delta_l1, "scope_delta_l1": scope_l1,
            "matrix_l1": new_l1, "previous_matrix_l1": old_l1, "budget": budget}


def candidate_record(stamp, result):
    """Private scratch nested in the existing atomic report/retirement unit."""
    return {"identity": stamp, **{k: result[k] for k in ("nodes", "signed_time_matrix", "scope_effects")}}


def read_candidate(report, stamp, shape):
    from .score_attribution_store import RESULT_LIMIT, read_object

    try:
        value = read_object(report, RESULT_LIMIT)["private_grid_candidate"]
        if value["identity"] != stamp or value["nodes"] not in ORDERS:
            return None
        cells, _ = _arrays(value)
        return value if cells.shape == shape else None
    except (OSError, KeyError, TypeError, ValueError):
        return None


def public_evidence(value, method, *, matrix=None):
    """Validate projected scalars independently; do not trust a reported budget."""
    if value is None:
        return None  # A legacy report is an additive estimate, not grid evidence.
    if not isinstance(value, dict) or value.get("contract") != CONTRACT or value.get("nodes") != method.get("nodes"):
        raise ValueError("quadrature evidence identity differs")
    state, nodes = value.get("state"), value.get("nodes")
    if type(nodes) is not int or nodes not in ORDERS:
        raise ValueError("invalid grid order")
    out = {"contract": CONTRACT, "state": state, "nodes": nodes}
    if value.get("node_cap_reached") is True and method["status"] != "verified":
        out["node_cap_reached"] = True
    if state == "awaiting_second_grid":
        if method["status"] == "verified":
            raise ValueError("a single grid cannot approve a new rank")
        return out
    fields = ("cell_delta_l1", "scope_delta_l1", "matrix_l1", "previous_matrix_l1", "budget")
    earlier = value.get("previous_nodes")
    if (type(earlier) is not int or earlier not in ORDERS or nodes != 2 * earlier
            or any(type(value.get(k)) not in (int, float) or not math.isfinite(value[k]) or value[k] < 0
                   for k in fields)):
        raise ValueError("invalid grid comparison scalars")
    budget = grid_budget(value["matrix_l1"], value["previous_matrix_l1"])
    okay = max(value["cell_delta_l1"], value["scope_delta_l1"]) <= budget
    if (not math.isclose(value["budget"], budget, rel_tol=1e-12)
            or state != ("grid_agreement" if okay else "grid_disagreement")
            or (method["status"] == "verified" and not okay)):
        raise ValueError("grid convergence was not demonstrated")
    if matrix is not None and not math.isclose(math.fsum(abs(v) for row in matrix for v in row),
                                               value["matrix_l1"], rel_tol=1e-12, abs_tol=1e-12):
        raise ValueError("grid evidence does not identify the rendered matrix")
    return out | {"previous_nodes": value["previous_nodes"], **{k: value[k] for k in fields}}
