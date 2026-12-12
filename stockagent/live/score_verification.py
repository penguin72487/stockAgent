"""Independent private proof of a published revision's full eligible score vector."""

from datetime import datetime, timezone
import math
from pathlib import Path
import re

from .score_attribution_store import read_object, revision_directory, write_private_json

_VERSION = "tw_original_score_verification_v1"
_SHA = re.compile(r"[0-9a-f]{64}")


def _location(root, market, day, key, *, rolling):
    revision_directory(root, market, day, key)
    folder = root / "score_verification"
    path = folder / "current_close" / (market + ".json") if rolling else folder / day / market / (key + ".json")
    if path.resolve() != path:
        raise ValueError("redirected original score proof")
    return path


def _identity(job):
    return {"contract": _VERSION, **{k: job[k] for k in ("market", "day", "key", "receipt_id", "score_field",
                                      "execution_weights_sha256", "code_sha256")}}


def read_score_proof(root: Path, job: dict):
    try:
        path = _location(root, job["market"], job["day"], job["key"], rolling=bool(job.get("retention")))
        body = read_object(path, 8192)
        if any(body.get(k) != v for k, v in _identity(job).items()):
            return None
        if body.get("evaluated_code_sha256") != job["code_sha256"]:
            from .score_reference_inputs import equivalent_score_implementation
            if not equivalent_score_implementation(job["code_sha256"], body.get("evaluated_code_sha256")):
                return None
        state = body.get("status")
        if state == "verified":
            sha = body.get("score_sha256")
            if (not isinstance(sha, str) or not _SHA.fullmatch(sha) or body.get("maximum_score_error") != 0.
                    or body.get("eligible_count") != sum(job["mask"]) or body["eligible_count"] <= 0):
                return None
        elif state == "no_eligible_scores":
            if body.get("eligible_count") != 0 or any(job["mask"]):
                return None
        elif state != "score_mismatch":
            return None
        return body
    except (OSError, ValueError, KeyError, TypeError):
        return None


def commit_score_proof(root: Path, job: dict, *, eligible, expected, got, maximum_error, exact,
                       evaluated_code_sha256=None):
    from .score_reference_inputs import equivalent_score_implementation, score_digest

    path = _location(root, job["market"], job["day"], job["key"], rolling=bool(job.get("retention")))
    count = int(eligible.sum())
    if eligible.tolist() != job["mask"]:
        raise ValueError("score verification eligibility changed")
    applied=evaluated_code_sha256 or job["code_sha256"]
    if not equivalent_score_implementation(job["code_sha256"],applied):
        raise ValueError("unreviewed score evaluator")
    fields = {"eligible_count": count, "maximum_score_error": maximum_error if math.isfinite(maximum_error) else None,
              "evaluated_code_sha256":applied}
    if not count:
        status = "no_eligible_scores"
    elif exact:
        if maximum_error != 0. or score_digest(got, eligible) != score_digest(expected, eligible):
            raise ValueError("independent score proof could not be reconciled")
        status = "verified"
        fields["score_sha256"] = score_digest(got, eligible)
    else:
        status = "score_mismatch"
    body = {**_identity(job), **fields, "status": status}
    previous = read_score_proof(root, job)
    if previous is not None and all(previous.get(k) == v for k, v in body.items()):
        return previous
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    body["verified_at"] = datetime.now(timezone.utc).isoformat()
    write_private_json(path, body)
    return body
