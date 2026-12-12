"""Private-web acceptance of a stock's exact-revision score study.

Keep mutable web policy outside the producer's scoring dependency closure.
The store's projection validates array shape, quadrature and additivity; a
projection alone is not proof of the source vector, target or baseline.
"""
from __future__ import annotations

from datetime import date
from functools import lru_cache
import math
from pathlib import Path
import re

from . import score_attribution_store as store
from .score_attribution_store import (
    CAPTURE_CONTRACT, CONTRACT, INPUT_LIMIT, RESULT_LIMIT, _finite, digest_file,
    generation, read_object, report_name, revision_directory,
)

_METHODS = {"ready", "partial", "group_ready"}


@lru_cache(maxsize=12)
def _sealed_input_axes(path, observed):
    """Recheck a capture once per file generation without importing the Torch producer."""
    from .score_input_backfill import seal

    original = read_object(path, INPUT_LIMIT)
    receipt = original.pop("receipt_id")
    if (original.get("contract") != CAPTURE_CONTRACT or original.get("status") != "captured"
            or seal(original) != receipt or generation(path) != observed):
        raise ValueError("original score input seal changed")
    # Do not retain the full window recipe in a web process.
    fields = ("contract", "market", "day", "key", "score_field", "code_sha256", "execution_weights_sha256",
              "execution_weights_path", "signal_id", "phase", "session_date", "retention", "features", "symbols",
              "mask", "window_dates")
    return {"receipt_id": receipt, **{k: original[k] for k in fields if k in original}}


@lru_cache(maxsize=12)
def _published_target_axes(path, observed, expected_sha, market, signal_id):
    from .signal_artifacts import read_execution_weight_rows

    if (path.name != "execution_weights.json" or path.resolve(strict=True) != path
            or observed[2] > 16 * 1024**2 or digest_file(path) != expected_sha):
        raise ValueError("published score member changed")
    rows = read_execution_weight_rows(path, market=market, signal_id=signal_id)
    if generation(path) != observed:
        raise ValueError("published scores changed during read")
    return ([r["symbol"] for r in rows], [r.get("score") for r in rows],
            [r["target_weight"] for r in rows], [r.get("tradable") for r in rows])


def _target_column(original, proof, symbol, score):
    """Bind a web-visible method to the independent full-vector oracle and the actual target."""
    from .score_reference_inputs import score_digest

    if not proof or proof["status"] != "verified":
        raise ValueError("method has no independent original score proof")
    weights = Path(original["execution_weights_path"])
    ids, scores, weights_axis, tradable = _published_target_axes(
        weights, generation(weights), original["execution_weights_sha256"], original["market"], original["signal_id"])
    mask = original["mask"]
    if (ids != original["symbols"] or len(mask) != len(ids)
            or any(type(e) is not bool or t is not None and (type(t) is not bool or t != e)
                   for e,t in zip(mask,tradable,strict=True))
            or score_digest(scores, mask) != proof["score_sha256"]):
        raise ValueError("published eligible score vector differs from its independent proof")
    col = ids.index(symbol)
    if not mask[col] or not weights_axis[col] or not _finite(score) or score != scores[col]:
        raise ValueError("attribution differs from the selected published target")
    return col


def _bound_reference(directory, original):
    ref = read_object(directory/"reference.json", 8192)
    if (ref.get("input_receipt") != original["receipt_id"] or not isinstance(ref.get("receipt_id"),str)
            or re.fullmatch(r"[a-f0-9]{64}",ref["receipt_id"]) is None):
        raise ValueError("study has no bound historical reference")
    return ref


def _checked_projection(result, original, detail):
    if not detail:
        return result
    if any(result[k] != original[k] for k in ("features", "window_dates")):
        raise ValueError("method does not use the original ordered axes")
    shap = result["methods"]["group_shap"]
    n = len(result["groups"])
    if (any(x < 0 for x in shap["path_std"]) or
            shap["exact"] and (n > 4 or shap["paths"] != math.factorial(n) or shap["coalitions"] != 2**n)
            or not shap["exact"] and (shap["paths"] < 2 or shap["paths"] % 2)):
        raise ValueError("inconsistent SHAP evidence")
    return result


def read_score_attribution(root, *, market, day, key, symbol, score, allowed, detail, phase=None):
    """Only authorized, original-vector-bound methods or an honest unavailable state."""
    from .score_verification import _location, read_score_proof
    from .tw_signal_versions import close_head, is_current_close, rolling_input_root

    if not allowed:
        return {"status": "restricted"}
    args = dict(market=market, day=day, key=key, symbol=symbol, score=score, allowed=True, detail=detail, phase=phase)
    identity = {"market": market,"day": day,"key": key}
    try:
        rolling = phase in {None, "close"} and close_head(root, market).is_file() and is_current_close(root,market,day,key)
        if phase == "close" and close_head(root,market).is_file() and not rolling:
            return {"status":"missing_original"}
        scope = rolling_input_root(root,market,day,key) if rolling else root
        d = revision_directory(scope,market,day,key)
        target = d/report_name(symbol)
        member = target if detail else target.with_suffix(".status.json")
        group_file = d/"group_index.json"
        has_stock = member.is_file()
        # Preserve the canonical producer's detailed failure/queue explanation
        # for an unstudied symbol; never promote a report that raced this test.
        fallback = None
        group = None
        if not has_stock and group_file.is_file():
            group = store._stable_group_object(group_file, generation(group_file), 192*1024)
        if not has_stock and (group is None or symbol not in group["targets"]):
            fallback = store.read_score_attribution(root, **args)
            if fallback["status"] in _METHODS:
                return {"status":"pending"}
            if fallback.get("original_score_verified") is not True:
                return fallback

        proof_path = _location(root,market,day,key,rolling=rolling)
        source = d/"input.json"
        witnesses = {p:generation(p) for p in (source, proof_path, d/"capture.json")}
        header = read_object(d/"capture.json",8192)
        original = _sealed_input_axes(source, witnesses[source])
        if (any(header.get(k) != v or original.get(k) != v for k,v in identity.items())
                or header.get("contract") != CAPTURE_CONTRACT or header.get("status") != "captured"
                or header.get("receipt_id") != original["receipt_id"] or header.get("score_field") != original["score_field"]
                or header.get("phase","opening") != original.get("phase","opening")
                or phase is not None and phase != original.get("phase","opening")
                or bool(original.get("retention")) != rolling):
            raise ValueError("capture does not match this publication")
        proof = read_score_proof(root, original)
        if proof and proof["status"] == "score_mismatch":
            return {"status":"score_mismatch"}
        weights_path = Path(original["execution_weights_path"])
        witnesses[weights_path] = generation(weights_path)
        col = _target_column(original, proof, symbol, score)
        if fallback is not None:
            result = fallback
        else:
            ref_path = d/"reference.json"
            witnesses[ref_path] = generation(ref_path)
            ref = _bound_reference(d, original)
            if has_stock:
                witnesses[member] = generation(member)
                body = read_object(member, RESULT_LIMIT if detail else 8192)
                if (body.get("contract") != CONTRACT or body.get("symbol") != symbol or body.get("status") not in _METHODS
                        or any(body.get(k) != v for k,v in identity.items()) or body.get("input_receipt") != original["receipt_id"]
                        or body.get("score_field") != original["score_field"] or body.get("score") != score
                        or not detail and (target.is_symlink() or not 0 < generation(target)[2] <= RESULT_LIMIT)):
                    raise ValueError("method does not belong to this stock score")
                evidence = body
                result = store._public_body(body, detail=detail)
            else:
                # A repeated score in a different slot is not evidence for this stock.
                witnesses[group_file] = generation(group_file)
                evidence = store._stable_group_object(group_file, witnesses[group_file], 192*1024)
                original_col, original_score = evidence["targets"][symbol]
                if type(original_col) is not int or original_col != col or original_score != score:
                    raise ValueError("group target differs from original stock axis")
                result = store._shared_group_study(d,header,identity,symbol,score,detail)
                if result is None:
                    raise ValueError("group changed during read")
            if (evidence.get("reference_input_receipt") != ref["receipt_id"]
                    or date.fromisoformat(evidence["reference_day"]) >= date.fromisoformat(original.get("session_date", day))):
                raise ValueError("method does not belong to the bound earlier reference")
            result = _checked_projection(result, original, detail)
        if (any(generation(p) != observed for p,observed in witnesses.items())
                or rolling and not is_current_close(root,market,day,key)):
            raise ValueError("score evidence changed during read")
        return result
    except (OSError, KeyError, ValueError, TypeError, IndexError, AttributeError, OverflowError):
        return {"status":"source_changed"}
