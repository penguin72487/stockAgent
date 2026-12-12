"""Private input receipts and explicitly projected per-version score studies."""

from __future__ import annotations

from datetime import date, datetime
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import re

from .score_ig_precision import completeness_budget, public_evidence


CONTRACT = "tw_score_attribution_v1"
CAPTURE_CONTRACT = "tw_score_inputs_v1"
SCORE_FIELDS = ("centered_score_logits", "score_logits", "rank_logits")
INPUT_LIMIT = 16 * 1024**2
RESULT_LIMIT = 24 * 1024**2
_SAFE_MARKET = re.compile(r"[a-zA-Z0-9_-]{1,100}")
_OPAQUE = re.compile(r"[0-9a-f]{32}")
KNOWN_STATES = frozenset({"ready", "partial", "group_ready", "waiting_baseline", "waiting_original_files",
    "original_changed", "score_mismatch", "score_code_mismatch", "unsupported_score_head", "calculation_failed",
    "pending", "missing_original", "restricted", "source_changed", "awaiting_capture_commit",
    "capture_not_admitted", "capture_capacity_deferred"})


def select_score_head(aux, *, expected=None):
    if isinstance(aux, dict):
        for name in SCORE_FIELDS:
            if (value := aux.get(name)) is not None:
                if expected is not None and name != expected:
                    raise ValueError("score head differs from publication")
                return name, value
    return None, None


def attribution_root(repo: Path) -> Path:
    return Path(repo) / "service_data/tw_score_attribution/v1"


def revision_directory(root: Path, market: str, day: str, key: str) -> Path:
    if not _SAFE_MARKET.fullmatch(market) or not _OPAQUE.fullmatch(key) or date.fromisoformat(day).isoformat() != day:
        raise ValueError("invalid score attribution identity")
    return Path(root) / "revisions" / day / market / key


def reference_commit_path(root: Path, market: str, session: str, phase: str, key: str) -> Path:
    """Dated, exact hyperlink proof; trade date and actual publication day can differ."""
    revision_directory(root, market, session, key)
    if phase not in {"preopen", "futures_preopen", "close"}:
        raise ValueError("invalid score reference phase")
    return root / "reference_commits" / session / market / phase / (key + ".json")


def captured_revisions(root: Path):
    """Yield small validated headers without importing Torch or touching model inputs."""
    from .tw_signal_versions import is_current_close, rolling_input_root
    for pointer in (root / "close_latest").glob("*.json"):
        try:
            row = read_object(pointer, 8192)
            m, d, k = row["market"], row["day"], row["key"]
            if pointer.stem != m or not is_current_close(root, m, d, k):
                continue
            scope = rolling_input_root(root, m, d, k)
            directory = revision_directory(scope, m, d, k)
            path = directory / "capture.json"
            if path.resolve(strict=True) != path:
                continue
            header = read_object(path, 8192)
            if (header.get("contract"),header.get("status"),header.get("phase"),header.get("day"),
                    header.get("market"),header.get("key")) == (CAPTURE_CONTRACT,"captured","close",d,m,k):
                yield directory, "close", generation(path)[3]
        except (OSError, TypeError, ValueError, KeyError):
            continue
    for day in (root / "revisions").glob("*"):
        if not day.is_dir() or day.is_symlink():
            continue
        for market in day.iterdir():
            if not market.is_dir() or market.is_symlink():
                continue
            for directory in market.iterdir():
                if not directory.is_dir() or directory.is_symlink():
                    continue
                try:
                    header_path = directory / "capture.json"
                    witness = generation(header_path)
                    header = read_object(header_path, 8192)
                    if (header.get("status") == "captured" and header.get("contract") == CAPTURE_CONTRACT
                            and (header.get("day"), header.get("market"), header.get("key")) ==
                            (day.name, market.name, directory.name)
                            and revision_directory(root, market.name, day.name, directory.name) == directory):
                        yield directory, header.get("phase", "opening"), witness[3]
                except (OSError, TypeError, ValueError):
                    continue


def report_name(symbol: str) -> str:
    return "stock_" + hashlib.sha256(symbol.encode("utf-8")).hexdigest() + ".json"


def digest_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def generation(path: Path) -> tuple[int, int, int, int, int]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def read_object(path: Path, limit: int) -> dict:
    before = generation(path)
    if before[2] > limit or path.is_symlink():
        raise ValueError("attribution object is oversized or redirected")
    data = json.loads(path.read_bytes())
    if not isinstance(data, dict) or generation(path) != before:
        raise ValueError("attribution object changed")
    return data


def write_private_json(path: Path, body: dict) -> None:
    from downloader.artifact_io import atomic_write_bytes

    payload = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
    atomic_write_bytes(path, payload + b"\n", durable=True, mode=0o600)


def _finite(value):
    return type(value) in (float, int) and math.isfinite(value)


def _finite_list(items, length):
    return isinstance(items, list) and len(items) == length and all(_finite(x) for x in items)


def score_ig_tolerance(score: float, reference_score: float) -> float:
    """The published completeness criterion, not a proof of ranking accuracy."""
    return completeness_budget(score, reference_score)


def _public_body(body: dict, *, detail: bool) -> dict:
    # Never proxy a private receipt. Only the named score-space effects and
    # ordered, validated axes leave this function. Raw inputs are not persisted
    # in the report, and paths/models/source manifests are never returned.
    status = body["status"]
    if status not in {"ready", "partial", "group_ready"}:
        return {"status": status}
    scalar = {k: body.get(k) for k in ("score", "reference_score", "reproduction_error", "shap_residual")}
    if not all(_finite(x) for x in scalar.values()) or scalar["reproduction_error"] != 0:
        raise ValueError("invalid attribution score")
    if body.get("score_field") not in SCORE_FIELDS or not isinstance(body.get("reference_day"), str):
        raise ValueError("invalid attribution baseline")
    reference_day = date.fromisoformat(body["reference_day"]).isoformat()
    methods = body["methods"]
    ig = methods["integrated_gradients"]
    state = ig["status"]
    if (state not in {"verified", "residual_exceeds_tolerance", "nonfinite", "unsupported_gradient", "pending"}
            or (status == "ready") != (state == "verified")
            or type(methods["group_shap"]["exact"]) is not bool):
        raise ValueError("unknown or inconsistent integration evidence")
    ig_limit = score_ig_tolerance(scalar["score"], scalar["reference_score"])
    if state == "verified" and (detail or "residual" in ig or "tolerance" in ig):
        if (not math.isfinite(ig_limit) or not _finite(ig.get("residual")) or not _finite(ig.get("tolerance"))
                or not math.isclose(ig["tolerance"], ig_limit, rel_tol=1e-12)
                or abs(ig["residual"]) > ig_limit):
            raise ValueError("integration result exceeded the canonical tolerance")
    precision = public_evidence(body.get("rank_precision"), ig, matrix=ig.get("signed_time_matrix") if detail else None)
    policy_fields = {"status": status, **scalar, "score_field": body["score_field"],
        "reference_day": reference_day, "method_states": {
            "integrated_gradients": methods["integrated_gradients"]["status"],
            "replacement": "verified", "shap": "exact" if methods["group_shap"]["exact"] else "sampled"}}
    if precision is not None:
        policy_fields["rank_precision"] = precision
    if not detail:
        return policy_fields
    groups = body["groups"]
    def names(subject, width):
        if (not isinstance(subject, list) or not 1 <= len(subject) <= width
                or any(not isinstance(x, str) or not 1 <= len(x) <= 256 for x in subject)
                or len(set(subject)) != len(subject)):
            raise ValueError("invalid attribution ordered axis")
        return subject
    groups = names(groups, 24)
    features = names(body["features"], 60_000)
    dated = names(body["window_dates"], 2048)
    if any(date.fromisoformat(day).isoformat() != day for day in dated) or dated != sorted(dated):
        raise ValueError("invalid attribution window")
    group_index = body["feature_group"]
    if (not isinstance(group_index, list) or len(group_index) != len(features)
            or any(type(i) is not int or not 0 <= i < len(groups) for i in group_index)
            or set(group_index) != set(range(len(groups)))):
        raise ValueError("features do not cover ordered attribution groups")
    rep, shap = methods["replacement"], methods["group_shap"]
    for field in (rep["scores"], rep["effects"], shap["effects"], shap["path_std"]):
        if not _finite_list(field, len(groups)):
            raise ValueError("invalid attribution group effects")
    if (type(shap["exact"]) is not bool or type(shap["paths"]) is not int or not 1 <= shap["paths"] <= 128
            or type(shap["coalitions"]) is not int or not 1 <= shap["coalitions"] <= 4096):
        raise ValueError("invalid attribution SHAP evidence")
    if (abs(scalar["shap_residual"]) > 1e-7
            or not math.isclose(scalar["score"], scalar["reference_score"] + math.fsum(shap["effects"]),
                                abs_tol=1e-7, rel_tol=1e-10)
            or any(not math.isclose(scalar["score"], a+b, abs_tol=1e-7, rel_tol=1e-10)
                   for a, b in zip(rep["scores"], rep["effects"], strict=True))):
        raise ValueError("signed group result did not reconcile")
    safe_ig = {"status": state, "nodes": ig.get("nodes")}
    if state == "verified":
        effects, matrix = ig["feature_effects"], ig["signed_time_matrix"]
        if (not _finite_list(effects, len(features))
                or not isinstance(matrix, list) or len(matrix) != len(dated)
                or any(not _finite_list(row, len(features)) for row in matrix)
                or not math.isclose(scalar["score"], scalar["reference_score"] + math.fsum(effects) + ig["residual"],
                                    abs_tol=1e-7, rel_tol=1e-10)):
            raise ValueError("signed integration result did not reconcile")
        scope = ig["scope_effects"]
        if set(scope) != {"shared", "stock", "peers"} or not all(_finite(x) for x in scope.values()):
            raise ValueError("invalid score contribution scope")
        if (not math.isclose(math.fsum(scope.values()), math.fsum(effects), abs_tol=1e-7, rel_tol=1e-10)
                or any(not math.isclose(a, math.fsum(col), abs_tol=1e-7, rel_tol=1e-10)
                       for a, col in zip(effects, zip(*matrix, strict=True), strict=True))):
            raise ValueError("score matrix does not match signed totals")
        safe_ig.update({k: ig[k] for k in (
            "residual", "tolerance", "scope_effects", "feature_effects", "signed_time_matrix")})
    elif state == "residual_exceeds_tolerance":
        if _finite(ig.get("residual")) and _finite(ig.get("tolerance")):
            safe_ig.update(residual=ig["residual"], tolerance=ig["tolerance"])
    return {**policy_fields, "groups": groups, "features": features, "window_dates": dated,
        "feature_group": group_index, "methods": {"integrated_gradients": safe_ig,
            "replacement": {"scores": rep["scores"], "effects": rep["effects"]},
            "group_shap": {k: shap[k] for k in ("effects", "path_std", "exact", "paths", "coalitions")}}}


@lru_cache(maxsize=8)
def _stable_group_object(path: Path, witness: tuple, limit: int) -> dict:
    result = read_object(path, limit)
    if generation(path) != witness:
        raise ValueError("group projection changed during read")
    return result


def _shared_group_study(directory, job, expected, symbol, score, detail):
    index_path = directory / "group_index.json"
    index = _stable_group_object(index_path, generation(index_path), 192 * 1024)
    if (index.get("contract") != CONTRACT or index.get("input_receipt") != job.get("receipt_id")
            or any(index.get(k) != v for k,v in expected.items())):
        raise ValueError("unverified group index")
    item = index["targets"].get(symbol)
    if item is None:
        return None
    col, verified_score = item
    if score != verified_score or type(col) is not int or col < 0:
        raise ValueError("group score differs from the original version")
    path = directory / "group_projection.json"
    if not detail:
        if path.is_symlink() or not 0 < generation(path)[2] <= RESULT_LIMIT:
            raise ValueError("missing or invalid group projection")
        return {"status": "group_ready", "method_states": {"integrated_gradients": "pending"}}
    projection = _stable_group_object(path, generation(path), RESULT_LIMIT)
    if (projection.get("contract") != CONTRACT or projection.get("input") != index["input_receipt"]
            or projection.get("reference") != index["reference_input_receipt"]):
        raise ValueError("group projection identity mismatch")
    effects = [row[col] for row in projection["shap"]]
    scores = [row[col] for row in projection["replacement_scores"]]
    body = {**projection["axes"], "status": "group_ready", "score": verified_score,
            "reference_day": index["reference_day"], "score_field": job["score_field"],
            "reference_score": projection["baseline_scores"][col], "reproduction_error": 0.,
            "shap_residual": projection["shap_residual"][col], "methods": {
                "integrated_gradients": {"status": "pending"},
                "replacement": {"effects": [verified_score - v for v in scores], "scores": scores},
                "group_shap": {"effects": effects, "path_std": [row[col] for row in projection["path_std"]],
                               **{k: projection[k] for k in ("exact", "paths", "coalitions")}}}}
    return _public_body(body, detail=True)


def _committed_original_score(root, directory, header, identity, rolling):
    # Do not decode a wide input manifest if no independent proof exists.
    from .score_verification import _location, read_score_proof

    if not _location(root, identity["market"], identity["day"], identity["key"], rolling=rolling).is_file():
        return None
    original = read_object(directory / "input.json", INPUT_LIMIT)
    if (all(original.get(k) == v for k,v in identity.items())
            and original.get("receipt_id") == header.get("receipt_id")
            and original.get("score_field") == header.get("score_field")
            and bool(original.get("retention")) == rolling):
        return read_score_proof(root, original)
    return None


def read_score_attribution(root: Path, *, market: str, day: str, key: str, symbol: str,
                           score, allowed: bool, detail: bool, phase: str | None = None) -> dict:
    """Only called after the existing website has authenticated the signal key."""
    directory = revision_directory(root, market, day, key)
    if not allowed:
        return {"status": "restricted"}
    rolling = False
    if phase in {None, "close"}:
        from .tw_signal_versions import close_head, is_current_close, rolling_input_root
        if close_head(root, market).is_file():
            if is_current_close(root, market, day, key):
                directory = revision_directory(rolling_input_root(root, market, day, key), market, day, key)
                rolling = True
            elif phase == "close":
                return {"status": "missing_original"}
    expected = {"market": market, "day": day, "key": key}
    try:
        job = read_object(directory / "capture.json", 8192)
        if (job.get("contract") != CAPTURE_CONTRACT or any(job.get(k) != v for k,v in expected.items())
                or (phase is not None and job.get("phase") is not None and job["phase"] != phase)):
            return {"status": "source_changed"}
    except FileNotFoundError:
        return {"status": "missing_original"}
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        return {"status": "source_changed"}
    if job.get("status") != "captured":
        if job.get("failure_reason") in {"filesystem_reserve", "physical_backing_reserve", "capacity_probe_failed",
                                         "capacity_deferred", "physical_backing_headroom_unconfirmed", "not_enrolled"}:
            return {"status": "capture_capacity_deferred"}
        state = job.get("status")
        return {"status": state if state in KNOWN_STATES else "missing_original"}
    try:
        # The overview never decodes a potentially wide heatmap, just its
        # small projection. Full data belongs to the exact-revision endpoint.
        target = directory / report_name(symbol)
        path = target if detail else target.with_suffix(".status.json")
        try:
            body = read_object(path, RESULT_LIMIT if detail else 8*1024)
            if not detail and (target.is_symlink() or not 0 < generation(target)[2] <= RESULT_LIMIT):
                raise ValueError("missing or invalid stock attribution detail")
        except FileNotFoundError:
            try:
                group = _shared_group_study(directory, job, expected, symbol, score, detail)
            except FileNotFoundError:
                group = None
            if group is not None:
                return group
            try:
                state = read_object(directory / "progress.json", 8*1024)
            except FileNotFoundError:
                state = {}
            if state and any(state.get(k) != v for k,v in expected.items()):
                return {"status": "source_changed"}
            receipt = state.get("input_receipt")
            if receipt is not None and receipt != job.get("receipt_id"):
                return {"status": "source_changed"}
            progress = state.get("status")
            proof = _committed_original_score(root, directory, job, expected, rolling)
            if proof and proof["status"] == "verified":
                if progress == "waiting_baseline" and receipt == job.get("receipt_id") and state.get("original_score_verified") is True:
                    return {"status": "waiting_baseline", "original_score_verified": True}
                if progress in {"waiting_original_files", "score_code_mismatch", "score_mismatch"}:
                    seen = state.get("updated_at")
                    try:
                        older = not seen or datetime.fromisoformat(proof["verified_at"]) >= datetime.fromisoformat(seen)
                    except (ValueError, KeyError, TypeError):
                        older = False
                    if older:
                        return {"status": "pending", "original_score_verified": True}
                if progress in {None, "pending", "group_ready", "ready", "partial"}:
                    return {"status": "pending", "original_score_verified": True}
            elif proof and proof["status"] == "score_mismatch":
                return {"status": "score_mismatch"}
            if progress == "waiting_baseline":
                return {"status": "pending"}
            # Whole-revision progress does not establish a result for a stock
            # that is absent from the positively verified group index.
            return {"status": state["status"] if state.get("status") in KNOWN_STATES
                    - {"ready", "partial", "group_ready"} else "pending"}
        if (body.get("contract") != CONTRACT or body.get("symbol") != symbol
                or any(body.get(k) != v for k,v in expected.items()) or body.get("status") not in KNOWN_STATES
                or body.get("input_receipt") != job.get("receipt_id")
                or body.get("score_field") != job.get("score_field")
                or not _finite(score) or body.get("score") != score):
            return {"status": "source_changed"}
        return _public_body(body, detail=detail)
    except FileNotFoundError:
        return {"status": "pending"}
    except (OSError, ValueError, KeyError, TypeError, IndexError, OverflowError, AttributeError):
        return {"status": "source_changed"}
