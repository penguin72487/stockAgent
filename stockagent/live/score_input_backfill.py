"""Read-only, provenance-marked reconstruction of missing opening inputs.

Never registers an original capture, changes a publication, or writes a ledger.
The owner website may project the receipt; no compute or tensor reads in HTTP.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import re
from time import perf_counter

from .score_attribution_store import (
    digest_file, generation, read_object, revision_directory,
)

CONTRACT = "tw_opening_input_reconstruction_v1"
LIMIT = 2 * 1024**2
_SHA = re.compile(r"[a-f0-9]{64}")


def seal(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                    allow_nan=False).encode("utf-8")).hexdigest()


def manifest_path(root, session, market):
    revision_directory(root, market, session, "0"*32)
    path = root / "reconstructions" / "v1" / session / market / "manifest.json"
    if path.resolve() != path:
        raise ValueError("redirected score reconstruction")
    return path


@lru_cache(maxsize=32)
def _manifest(path, witness):
    body = read_object(path, LIMIT)
    given = body.pop("seal", None)
    if (generation(path) != witness or body["contract"] != CONTRACT or body["seal_version"] != 1
            or given != seal(body) or not _SHA.fullmatch(body["member_sha256"])
            or (body["session"], body["market"]) != (path.parent.parent.name, path.parent.name)):
        raise ValueError("unverified reconstruction receipt")
    return body | {"seal": given}


def read_manifest(path):
    return _manifest(path, generation(path))


def owner_projection(root, *, session, market, key, signal_id):
    """Only safe, bounded provenance; caller must already have checked owner."""
    try:
        body = read_manifest(manifest_path(root, session, market))
        row = body["revisions"][key]
        if row["signal_id"] != signal_id:
            return None
        member = manifest_path(root, session, market).with_name(body["member_sha256"]+".npz")
        if member.is_symlink() or member.stat().st_size != body["member_bytes"]:
            return None
        proof = read_replay_proof(member.parent, body, key)
        return {"kind": CONTRACT, "reconstructed_at": body["reconstructed_at"],
                "published_at": row["published_at"], "feature_cutoff": body["feature_cutoff"],
                "price_source": "recorded_per_revision",
                "unresolved_reference_count": row["unresolved_reference_count"],
                "original_input_proven": False, "score_verification": proof["status"] if proof else "awaiting_replay",
                **({"maximum_score_error":proof["maximum_score_error"]} if proof else {})}
    except (OSError, ValueError, TypeError, KeyError):
        return None


def read_replay_proof(folder, receipt, key):
    try:
        body = read_object(folder/"score_comparisons"/(key+".json"), 8192)
        if body["input_manifest"] != receipt["seal"] or body["key"] != key or body.get("original_input_proven") is not False:
            return None
        from .score_reference_inputs import equivalent_score_implementation
        if not equivalent_score_implementation(receipt["job"]["code_sha256"], body.get("evaluated_code_sha256")):
            return None
        completed = datetime.fromisoformat(body["verified_at"])
        prepared = datetime.fromisoformat(receipt["reconstructed_at"])
        if completed.utcoffset() is None or prepared.utcoffset() is None or completed < prepared:
            return None
        count = body["eligible_count"]
        if type(count) is not int or not 0 <= count <= len(receipt["job"]["symbols"]):
            return None
        error, state = body["maximum_score_error"], body["status"]
        if error is not None and (type(error) not in (int, float) or not math.isfinite(error) or error < 0):
            return None
        if state == "no_eligible_scores":
            return body if count == 0 and error is None else None
        if not count:
            return None
        original, replayed = body.get("original_scores_sha256"), body.get("reconstructed_scores_sha256")
        if state == "matched_published_scores":
            if error == 0. and isinstance(original, str) and _SHA.fullmatch(original) and original == replayed:
                return body
        elif state == "differs_from_published_scores":
            unequal, nonfinite = body["unequal_finite_scores"], body["nonfinite_eligible_scores"]
            if (type(unequal) is int and type(nonfinite) is int and min(unequal, nonfinite) >= 0
                    and 0 < unequal + nonfinite <= count and (nonfinite > 0 or error is not None and error > 0)):
                return body
    except (OSError, ValueError, TypeError, KeyError):
        pass
    return None


def score_difference(expected, actual, eligible, symbols, *, overlay_witness, prior_trade_fallback_count):
    """Keep independently inspectable mismatch scope, without turning it into an explanation."""
    import numpy as np
    from .score_reference_inputs import score_digest

    want = np.asarray(expected,dtype=np.float32)
    got = np.asarray(actual,dtype=np.float32)
    valid = np.asarray(eligible,dtype=bool)
    if want.ndim!=1 or want.shape!=got.shape or want.shape!=valid.shape or len(symbols)!=want.size or not valid.any():
        raise ValueError("score difference axes changed")
    indices=np.flatnonzero(valid)
    a,b=got[indices],want[indices]
    finite=np.isfinite(a)&np.isfinite(b)
    err=np.abs(a[finite].astype(np.float64)-b[finite])
    idx=indices[finite]
    larger=np.flatnonzero(err>0.)
    if larger.size:
        exhibit=larger[np.argsort(-err[larger],kind="stable")[:8]]
    else:
        exhibit=[]
    return {
        "original_scores_sha256":score_digest(want,valid) if np.isfinite(b).all() else None,
        "reconstructed_scores_sha256":score_digest(got,valid) if np.isfinite(a).all() else None,
        "unequal_finite_scores":int(larger.size),
        "nonfinite_eligible_scores":int((~finite).sum()),
        "largest_differences":[{"symbol":symbols[i],"published":float(want[i]),"reconstructed":float(got[i]),
                                 "absolute_error":float(err[j])} for j,i in ((j,idx[j]) for j in exhibit)],
        # A digest proves one column. It cannot establish the full historical
        # panel, or attribute remaining error to the open with no evidence.
        "historical_input_difference"
        :("opening_overlay_differs" if overlay_witness=="differs"
          else "opening_overlay_matches_other_input_or_runtime_requires_review" if overlay_witness=="matched"
          else "opening_overlay_not_identifiable_from_original_receipt"),
        "restored_prior_trade_references":prior_trade_fallback_count,
    }


def verify_reconstructions(root, *, deadline, allowed):
    """Admit reconstructed inputs to an isolated original-model comparator."""
    import numpy as np
    import torch
    from .score_attribution import reproduce_scores
    from .score_attribution_store import write_private_json
    from .score_attribution_worker import _check_score_implementation, _load_forward, _manifest_targets, load_window, StudyDeferred
    from .tw_signal_versions import read_version

    def time_left():
        return perf_counter() < deadline and allowed()

    metrics = Counter()
    for path in sorted((root/"reconstructions"/"v1").glob("*/*/manifest.json"),reverse=True):
        if not time_left():
            break
        try:
            body = read_manifest(path)
            waiting = [(key,row) for key,row in body["revisions"].items()
                       if read_replay_proof(path.parent,body,key) is None]
            if not waiting:
                continue
            job = body["job"]
            # Reject incompatible evaluators before hashing and loading a
            # potentially multigiabyte immutable panel. No source read can
            # resolve an unapproved implementation pair.
            _check_score_implementation(job)
            member = path.with_name(body["member_sha256"]+".npz")
            if member.is_symlink() or digest_file(member) != body["member_sha256"]:
                raise ValueError("reconstructed inputs changed")
            with np.load(member,allow_pickle=False) as data:
                gap, masks = data["gap"], data["eligible"]
            if not time_left():
                break
            # One private copy per mode/day; changing the last feature must
            # not invalidate or mutate the cache of original input tensors.
            work=load_window(root,job,"cpu").clone()
            for key,row in waiting:
                if not time_left():
                    return dict(metrics)
                try:
                    source = read_version(root,body["market"],body["session"],"opening",key)
                    if any(source[k]!=row[k] for k in ("signal_id","published_at","summary_path")):
                        raise ValueError("publication clock or identity changed")
                    raw=Path(source["summary_path"])
                    if digest_file(raw) != row["summary_sha256"]:
                        raise ValueError("original summary changed")
                    saved = {**job,"key":key,"day":body["session"],"signal_id":row["signal_id"],
                             "execution_weights_path":str(raw.with_name("execution_weights.json")),
                             "execution_weights_sha256":row["execution_weights_sha256"],
                             "mask":masks[row["row"]].tolist()}
                    expected,eligible,_ = _manifest_targets(saved)
                    mask = torch.as_tensor(eligible)
                    if not eligible.any():
                        state, maximum, evaluator, diff = "no_eligible_scores", math.inf, _check_score_implementation(saved), {}
                    else:
                        work[-1,:,job["gap_column"]].copy_(torch.as_tensor(gap[row["row"]]))
                        forward = _load_forward(saved,mask)
                        got,maximum,match = reproduce_scores(forward,work,mask,expected)
                        state = "matched_published_scores" if match else "differs_from_published_scores"
                        evaluator = forward.evaluated_code_sha256
                        diff = score_difference(expected, got, eligible, job["symbols"],
                            overlay_witness=row.get("overlay_witness","not_recorded"),
                            prior_trade_fallback_count=row.get("prior_trade_fallback_count",0))
                    output = {"input_manifest":body["seal"],"key":key,"status":state,
                              "verified_at":datetime.now(timezone.utc).isoformat(),
                              "eligible_count":int(eligible.sum()),
                              "maximum_score_error":maximum if math.isfinite(maximum) else None,
                              "evaluated_code_sha256":evaluator,
                              "original_input_proven":False, **diff}
                    write_private_json(path.parent/"score_comparisons"/(key+".json"),output)
                    metrics[state]+=1
                except StudyDeferred as error:
                    metrics[error.state]+=1
                    break
                except (OSError,ValueError,TypeError,KeyError,RuntimeError) as error:
                    metrics[type(error).__name__]+=1
                    break
            del work
        except (OSError,ValueError,TypeError,KeyError,RuntimeError) as error:
            metrics[type(error).__name__]+=1
    return dict(metrics)


def archive_member(directory, gap, mask):
    """A single immutable member per mode/day; full-file verify before publish."""
    import os
    import tempfile
    import numpy as np

    if (gap.dtype != np.float32 or gap.ndim != 2 or mask.dtype != np.bool_
            or mask.shape != gap.shape or not len(gap) or not np.isfinite(gap).all()):
        raise ValueError("invalid reconstruction matrix")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=directory, prefix=".reconstruction-", delete=False) as temporary:
        pending = Path(temporary.name)
    try:
        with pending.open("wb") as stream:
            np.savez_compressed(stream, gap=gap, eligible=mask)
            stream.flush()
            os.fsync(stream.fileno())
        key = digest_file(pending)
        size = pending.stat().st_size
        path = directory / (key+".npz")
        pending.chmod(0o400)
        try:
            os.link(pending, path, follow_symlinks=False)
        except FileExistsError:
            pass
        if path.is_symlink() or path.stat().st_mode & 0o222 or digest_file(path) != key:
            raise ValueError("invalid reconstruction member")
        fd = os.open(directory, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return key, size
    finally:
        pending.unlink(missing_ok=True)


def completed_trade_fallback(closes, volumes, alive, days, order, end):
    """Previous panel close or its most recent genuine trade, through the cutoff only."""
    import numpy as np

    if (type(end) is not int or not 0 <= end < len(days)
            or closes.shape != volumes.shape or closes.shape != alive.shape or len(closes) != len(days)):
        raise ValueError("unaligned completed-trade reference")
    prior = np.array(closes[end,order], dtype=np.float64, copy=True)
    absent = ~np.isfinite(prior)|(prior<=0.)
    symbols = np.asarray(order,dtype=np.int64)[absent]
    prior[absent] = np.nan
    fallback_days = np.full(len(order),None,dtype=object)
    if symbols.size:
        d = closes[:end+1,symbols]
        v = volumes[:end+1,symbols]
        genuine = np.asarray(alive[:end+1,symbols],dtype=bool)&np.isfinite(d)&(d>0.)&np.isfinite(v)&(v>0.)
        indices = end-np.argmax(genuine[::-1],axis=0)
        available = genuine.any(axis=0)
        positions = np.flatnonzero(absent)[available]
        prior[positions] = d[indices[available],np.flatnonzero(available)]
        fallback_days[positions] = np.asarray(days,dtype=object)[indices[available]]
    return prior, fallback_days


def reconstruct_gap(*, day, prices, bases, price_days, previous_close, observed_float32, log_clip=None):
    """Rebuild the known price overlay, not the original capture.

    Provenance, including a prior-session carry, is essential. Unknown prices
    produce the model's neutral encoding, never an invented open.
    """
    import numpy as np
    from stockagent.data.panel import TW_MAX_ABS_DAILY_PRICE_LOG_RETURN

    raw = np.array(prices, dtype=np.float64, copy=True)
    previous = np.asarray(previous_close, dtype=np.float64)
    if raw.ndim != 1 or previous.shape != raw.shape or len(bases) != len(raw) or len(price_days) != len(raw):
        raise ValueError("opening overlay axes differ")
    actual = np.asarray([kind == "session_open" and at == day
                         for kind, at in zip(bases, price_days, strict=True)])
    carry = np.asarray([kind in {"last_real_trade_carried_no_first_print", "last_real_trade_provisional_source_unknown"}
                        and isinstance(at, str) and len(at) == 10 and at < day
                        for kind, at in zip(bases, price_days, strict=True)])
    if observed_float32:
        raw[actual] = raw[actual].astype(np.float32)
    admitted = (actual | carry) & np.isfinite(raw) & (raw > 0.)
    denominator = np.isfinite(previous) & (previous > 0.)
    values = np.zeros(len(raw), dtype=np.float64)
    good = admitted & denominator
    with np.errstate(invalid="ignore", divide="ignore", over="ignore"):
        values[good] = np.log(raw[good] / previous[good])
    bound = TW_MAX_ABS_DAILY_PRICE_LOG_RETURN if log_clip is None else log_clip
    if not 0. < bound <= 1.:
        raise ValueError("invalid opening-log clip")
    values[~np.isfinite(values) | (abs(values) > bound)] = 0.
    return values.astype(np.float32), admitted & ~denominator
