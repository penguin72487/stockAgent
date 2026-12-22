"""Offline replay and resumable publication for day-trade score attribution."""

from __future__ import annotations

from collections import OrderedDict
from collections import Counter
from contextlib import nullcontext
from datetime import datetime, time, timedelta, timezone
from functools import lru_cache
from itertools import zip_longest
from hashlib import sha256
import math
import os
from pathlib import Path
import re
from time import perf_counter
from types import SimpleNamespace

import numpy as np
import torch

from .score_attribution import group_attribution, integrated_gradients, reproduce_scores, select_score_vector
from .score_coalition_progress import PacketYield
from .score_ig_precision import (CONTRACT as GRID_CONTRACT, ORDERS as _GRADIENT_NODES,
                                  candidate_record, compare_grids, public_evidence, read_candidate)
from .score_verification import commit_score_proof, read_score_proof
from .score_attribution_capture import TAIPEI, _array_digest, _code_fingerprint
from .score_attribution_store import (
    CAPTURE_CONTRACT, CONTRACT, INPUT_LIMIT, RESULT_LIMIT, SCORE_FIELDS, digest_file, generation,
    captured_revisions, read_object, report_name, revision_directory, write_private_json,
)

_SHA = re.compile(r"[a-f0-9]{64}")
_VERIFIED_BASES: OrderedDict[tuple, None] = OrderedDict()
_WINDOW_WORK_BYTES=12*1024**3  # process-local, never a second on-disk panel
_WINDOW_WORK: OrderedDict[tuple, tuple[torch.Tensor,int]] = OrderedDict()
_GRADIENT_ABI = "live_eval_aux_exact_stride_backward_v3"
_WIDE_GRADIENT_ABI = "live_native_stem_reduced_integrand_v2"


class StudyDeferred(RuntimeError):
    def __init__(self, state, *, component=None):
        self.state = state
        self.component = component
        super().__init__(state)


class _OwnedFactorizedScenario:
    """Retain the exact full-shape native kernel with one device transfer.

    The reconstruction already passed byte/manifest checks on the host. The
    live encoder is allowed to sanitize its own capture in place.
    """
    _stockagent_factorized_live_window = True

    def __init__(self, values):
        self.values, self.shape = values, values.shape

    def materialize(self, device):
        return self.values.to(device=device, copy=True).unsqueeze(0)


def outside_priority_window(now: datetime) -> bool:
    # Exclude both scheduled preopen paths, the whole equity session, and
    # post-close liquidation. The unit has a second time-bound watchdog.
    clock = now.astimezone(TAIPEI).time()
    return clock >= time(14, 30) or clock < time(7, 35)


def _prove_object(directory):
    from .completed_inference_cache import identity_digest

    header = read_object(directory / "capture.json", 8192)
    job = read_object(directory / "input.json", INPUT_LIMIT)
    if (header.get("contract") != CAPTURE_CONTRACT or job.get("contract") != CAPTURE_CONTRACT
            or header.get("status") != "captured" or job.get("status") != "captured"
            or any(header.get(k) != job.get(k) for k in ("market", "day", "key", "receipt_id", "score_field"))
            or job.get("receipt_id") != identity_digest({key: value for key, value in job.items() if key != "receipt_id"})):
        raise StudyDeferred("original_changed", component="capture_seal")
    return job


def _ordered_candidates(root: Path, headers=None):
    # Enumerate only consumed receipts, not the complete signal/report tree.
    # Across sessions prefer recent signal days, but within a session work in
    # clock order; the timer's persisted cursor below prevents mode starvation.
    grouped = {}
    for directory, _, mtime in (captured_revisions(root) if headers is None else headers):
        key = directory.parent.parent.name
        grouped.setdefault(key, {}).setdefault(directory.parent.name, []).append((mtime, directory))
    return [(day, {m: [p for _, p in sorted(versions)] for m, versions in sorted(grouped[day].items())})
            for day in sorted(grouped, reverse=True)]


def _phase_work_order(days, phases):
    """Give newest visible phases a turn, then keep older revisions in the rotation."""
    agenda = []
    for _, modes in days:
        first = { (mode, phases.get(p, "opening")): p for mode, rows in modes.items() for p in rows }
        agenda.extend(first.values())
        primary = set(first.values())
        queues = ([p for p in reversed(versions) if p not in primary] for versions in modes.values())
        agenda.extend(p for batch in zip_longest(*queues) for p in batch if p is not None)
    return agenda


def _clock(text):
    stamp = datetime.fromisoformat(text)
    if stamp.utcoffset() is None:
        raise ValueError("missing attribution clock offset")
    return stamp


def _possible_reference_day(candidate_day, target_day, phase):
    # A previous session's last close can be re-emitted the next morning.
    # The storage date is an index hint, not the economic observation date.
    return candidate_day < target_day or phase == "close" and candidate_day == target_day


def _comparable_reference(earlier, job):
    from .score_reference_inputs import equivalent_score_implementation, earlier_session
    return (earlier["market"] == job["market"] and _possible_reference_day(earlier["day"],job["day"],job.get("phase","opening"))
            and (earlier["day"] != job["day"] or bool(earlier.get("session_date") and job.get("session_date")))
            and earlier_session(earlier,job)
            and _clock(earlier["published_at"]) < _clock(job["published_at"])
            and earlier.get("phase", "opening") == job.get("phase", "opening")
            and equivalent_score_implementation(earlier["code_sha256"], job["code_sha256"])
            and earlier["resolved_config_sha256"] == job["resolved_config_sha256"]
            and earlier["checkpoint"]["sha256"] == job["checkpoint"]["sha256"]
            and earlier["score_field"] == job["score_field"]
            and earlier.get("runtime") == job.get("runtime")
            and earlier.get("shared_features") == job.get("shared_features")
            and earlier["features"] == job["features"] and earlier["symbols"] == job["symbols"]
            and len(earlier["window_dates"]) == len(job["window_dates"])
            and all(a <= b for a,b in zip(earlier["window_dates"], job["window_dates"], strict=True)))


def _prior_input(days, job, anchors=()):
    from .completed_inference_cache import identity_digest
    from .score_reference_inputs import ANCHOR

    best=None
    def consider(candidate):
        nonlocal best
        if _comparable_reference(candidate, job) and (best is None or
                (candidate["window_dates"][-1],_clock(candidate["published_at"])) >
                (best["window_dates"][-1],_clock(best["published_at"]))):
            best=candidate
    for a in anchors:
        # Only a sealed earlier input may unlock the comparison, not a cached
        # score or a summary bearing the right phase/session labels.
        proof = a.get("_anchor",{})
        if (isinstance(proof,dict) and _SHA.fullmatch(str(proof.get("scores_sha256",""))) and
                proof.get("seal") == identity_digest({"contract":ANCHOR, "input":{k:v for k,v in a.items() if k!="_anchor"},
                                                       "scores_sha256":proof["scores_sha256"]})):
            consider(a)
    for date_key, modes in days:
        if not _possible_reference_day(date_key,job["day"],job.get("phase","opening")):
            continue
        if best and date_key < best["window_dates"][-1]:break
        for path in reversed(modes.get(job["market"], [])):
            if path.name == job["key"] and date_key == job["day"]:
                continue
            try:
                earlier = _prove_object(path)
                consider(earlier)
            except (OSError, KeyError, TypeError, ValueError, StudyDeferred):
                continue
    if best is None:raise StudyDeferred("waiting_baseline")
    return best


def _bound_reference(root, directory, job):
    from .score_reference_inputs import equivalent_score_implementation

    try:
        ref = read_object(directory / "reference.json", 8192)
    except FileNotFoundError:
        return None
    if ref.get("input_receipt") != job["receipt_id"]:
        raise StudyDeferred("original_changed")
    if ref.get("source_kind")=="close_reference_input_v1":
        from .score_reference_inputs import read_anchor
        target=read_anchor(root,job["market"],ref["day"],ref["key"])
        if target["_anchor"]["seal"]!=ref.get("reference_seal"):raise StudyDeferred("original_changed")
    elif ref.get("source_kind") is None:
        target = _prove_object(revision_directory(root, job["market"], ref["day"], ref["key"]))
    else:
        raise StudyDeferred("original_changed")
    if target["receipt_id"] != ref.get("receipt_id") or not _comparable_reference(target, job):
        raise StudyDeferred("original_changed")
    if target["code_sha256"]!=job["code_sha256"] and (
            ref.get("earlier_score_verified") is not True or not _SHA.fullmatch(str(ref.get("earlier_score_digest","")))
            or ref.get("earlier_code_sha256")!=target["code_sha256"]
            or not equivalent_score_implementation(job["code_sha256"],ref.get("evaluated_code_sha256"))):
        raise StudyDeferred("original_changed")
    return target


def _base(root, proof):
    key = proof["sha256"]
    if not _SHA.fullmatch(key):
        raise StudyDeferred("original_changed")
    path = root / "input_bases" / (key + ".npy")
    before = generation(path)
    if path.is_symlink() or path.stat().st_mode & 0o222:
        raise StudyDeferred("original_changed")
    values = np.load(path, mmap_mode="r", allow_pickle=False)
    if values.dtype != np.float32 or list(values.shape) != proof["shape"] or values.nbytes != proof["bytes"]:
        raise StudyDeferred("original_changed")
    witness = str(path), before, key
    if witness not in _VERIFIED_BASES:
        if _array_digest(values) != key:
            raise StudyDeferred("original_changed")
        _VERIFIED_BASES[witness] = None
        if len(_VERIFIED_BASES) > 32:
            _VERIFIED_BASES.popitem(last=False)
    if generation(path) != before:
        raise StudyDeferred("original_changed")
    return values


def _factorized_window_rows(features, rows):
    """Decode each physical block once, scattering into the final ordered window.

    The canonical codec supplies the logical positions and proves omitted
    columns are positive zero. The result remains full-shape Float32, including
    signed zero in stored values. Do not decode the same compressed block for
    each of its dates or run a wide NumPy finite mask for each date.
    """
    order = features.symbol_indices
    base_end = features.base.shape[-1]
    common_start = features.shape[-1] - features.common.shape[-1]
    values = np.zeros((len(rows), *features.shape[1:]), dtype=np.float32)
    # Normalize only the two raw sources, after conversion to the native
    # Float32 layout. Codec members have already passed the finite check.
    base = features.base[rows[:, None], order[None, :]]
    common = np.asarray(features.common[rows], dtype=np.float32)
    values[..., :base_end] = np.nan_to_num(base, nan=0., posinf=0., neginf=0.)
    values[..., common_start:] = np.nan_to_num(common, nan=0., posinf=0., neginf=0.)[:, None, :]
    for dates, stocks, columns, member in features.compact_transfer_rectangles(rows):
        # The codec's rectangles are disjoint. Skip only bits equal to +0.
        # Negative zero must survive. Limit the temporary indices to a single
        # output date and keep contiguous high-density writes on the native path.
        for date, block in zip(dates, member, strict=True):
            bits = block.view(np.uint32)
            if np.count_nonzero(bits) * 4 < bits.size:
                i, j = np.nonzero(bits)
                values[date, stocks[i], columns[j]] = block[i, j]
            else:
                values[date][np.ix_(stocks, columns)] = block
    return torch.from_numpy(values)


@lru_cache(maxsize=4096)
def _verify_factorized_member(path, signature, expected_sha):
    if digest_file(path) != expected_sha or generation(path) != signature:
        raise StudyDeferred("original_changed", component="factorized_member_digest_or_generation")


def _factorized_source_readset(source, manifest, *, verify):
    """Bind the complete member inventory to immutable local file generations."""
    from stockagent.data.factorized_panel import factorized_member_proofs

    root = source.resolve(strict=True)
    witness = []
    for proof in factorized_member_proofs(manifest):
        path = (root / proof["path"]).resolve(strict=True)
        if not path.is_relative_to(root):
            raise StudyDeferred("original_changed")
        signature = generation(path)
        if verify:
            _verify_factorized_member(path, signature, proof["sha256"])
        witness.append((path, signature))
    return root, witness


def _study_math_identity(job, reference, expected, eligible):
    """Private resumable-work key; never a public publication identity.

    A close can be re-emitted with a new key and receipt but the very same
    model inputs. Reuse numeric work only for two identical source windows,
    masks, scorer/runtime ABIs, ordered axes, and unrounded eligible scores.
    """
    from .completed_inference_cache import identity_digest
    from .score_reference_inputs import score_digest

    def window(j):
        fields = ("phase", "session_date", "code_sha256", "resolved_config_sha256", "runtime",
                  "score_field", "window", "window_dates", "mask", "symbols", "features", "shared_features")
        return {k:j.get(k) for k in fields} | {"checkpoint_sha256":j["checkpoint"]["sha256"]}
    return identity_digest(["score_pair_work_math_v1", window(job), window(reference), score_digest(expected, eligible)])


def _work_window(key):
    item=_WINDOW_WORK.get(key)
    if item is not None:
        tensor,version=item
        if tensor._version==version:
            _WINDOW_WORK.move_to_end(key)
            return tensor
        del _WINDOW_WORK[key]


def _remember_work_window(key, tensor):
    if tensor.device.type!="cpu" or tensor.is_inference() or tensor.nbytes>_WINDOW_WORK_BYTES:
        return
    _WINDOW_WORK[key]=(tensor,tensor._version)
    _WINDOW_WORK.move_to_end(key)
    while sum(v.nbytes for v,_ in _WINDOW_WORK.values())>_WINDOW_WORK_BYTES:
        _WINDOW_WORK.popitem(last=False)


def load_window(root: Path, job: dict, device, *, _scratch=None) -> torch.Tensor:
    """Reconstruct one window. The opening lane may own one unshared CPU base."""
    if _scratch is not None and (torch.device(device).type != "cpu" or job["window"].get("overlay") is not None):
        raise ValueError("opening scratch requires an unmodified CPU base")
    from .completed_inference_cache import identity_digest
    if "_anchor" in job:
        from .score_reference_inputs import anchor_window_root
        root=anchor_window_root(root,job)
    elif job.get("retention") is not None:
        from .tw_signal_versions import CLOSE_LATEST, rolling_input_root
        if job["retention"] != CLOSE_LATEST or job.get("phase") != "close":
            raise StudyDeferred("original_changed")
        root = rolling_input_root(root, job["market"], job["day"], job["key"])

    window = job["window"]
    shape = len(job["window_dates"]), len(job["symbols"]), len(job["features"])
    reuse=None
    if window["kind"] == "dense":
        values = _base(root, window["base"])
        if values.shape != shape:
            raise StudyDeferred("original_changed")
        result = torch.tensor(values, dtype=torch.float32, device=device)
    elif window["kind"] == "factorized_members":
        from stockagent.data.factorized_panel import FactorizedPanelFeatures

        ref = window["factorized"]
        if not _SHA.fullmatch(ref):
            raise StudyDeferred("original_changed")
        contract = read_object(root / "factorized" / (ref + ".json"), INPUT_LIMIT)
        if identity_digest(contract) != ref:
            raise StudyDeferred("original_changed")
        source = Path(contract["root"])
        manifest = contract["manifest"]
        witness = _factorized_source_readset(source, manifest, verify=True)
        order = np.asarray(window["symbol_indices"], dtype=np.int64)
        rows = np.asarray(window["rows"], dtype=np.int64)
        base = _base(root, contract["base"])
        if (order.shape != (shape[1],) or rows.shape != (shape[0],) or len(set(order.tolist())) != len(order)
                or np.any(order < 0) or np.any(order >= base.shape[1])
                or np.any(rows < 0) or np.any(rows >= base.shape[0])):
            raise StudyDeferred("original_changed")
        if torch.device(device).type=="cpu":
            # Verify the vault's own BASE and every source-member generation
            # before reusing values. Different models may share these exact
            # inputs, but not a mask, checkpoint or score result.
            reuse=(ref,witness[0],tuple(witness[1]),
                   identity_digest([window,job["symbols"],job["features"],job["window_dates"]]))
            # Scratch belongs to one synchronous opening pass. Never lend it
            # to a public reader, or write an overlay into a borrowed tensor.
            if _scratch is not None and reuse not in _scratch:
                _scratch.clear()
            owned = _scratch.get(reuse) if _scratch is not None else None
            cached = owned if owned is not None else _work_window(reuse)
            if cached is not None:
                if _factorized_source_readset(source,manifest,verify=False)!=witness:
                    raise StudyDeferred("original_changed")
                if _scratch is not None and owned is None:
                    cached = cached.clone()
                    _scratch[reuse] = cached
                return cached
        features = FactorizedPanelFeatures(witness[0], manifest, base, symbols=order, cache_bytes=128*1024**2,
            date_offset=contract["date_offset"], max_slab_bytes=2*1024**3, transfer_mode="dense_cpu")
        if features.shape[1:] != shape[1:]:
            raise StudyDeferred("original_changed")
        result = _factorized_window_rows(features, rows).to(device=device)
        if _factorized_source_readset(source, manifest, verify=False) != witness:
            raise StudyDeferred("original_changed", component="factorized_readset_changed_during_decode")
    else:
        raise StudyDeferred("original_changed")
    overlay = window.get("overlay")
    if overlay is not None:
        column, values = overlay["column"], overlay["values"]
        if not 0 <= column < shape[2] or len(values) != shape[1] or not all(math.isfinite(v) for v in values):
            raise StudyDeferred("original_changed")
        result[-1, :, column] = torch.tensor(values, dtype=torch.float32, device=device)
    if reuse is not None:
        if _scratch is None:
            _remember_work_window(reuse,result)
        else:
            _scratch[reuse] = result
    return result


def _check_score_implementation(job):
    from .completed_inference_cache import loaded_implementation_identity
    from .score_reference_inputs import equivalent_score_implementation

    evaluated = _code_fingerprint(loaded_implementation_identity())
    if not equivalent_score_implementation(job["code_sha256"], evaluated):
        raise StudyDeferred("score_code_mismatch")
    return evaluated


def _load_forward(job: dict, mask: torch.Tensor):
    from stockagent.training.runtime import autocast_context, call_model, resolve_amp_dtype, resolve_device
    from stockagent.training.runtime_configuration import configure_inference_runtime
    from .completed_inference_cache import configuration_identity, file_identity
    from .signal_engine import _cached_checkpoint, _checkpoint_cache_key, _cached_live_model, load_config
    evaluated_implementation = _check_score_implementation(job)
    proof = job["checkpoint"]
    checkpoint = Path(proof["path"])
    if file_identity(checkpoint)["sha256"] != proof["sha256"]:
        raise StudyDeferred("original_changed", component="checkpoint_digest")
    config = load_config(Path(job["config_path"]))
    runtime = job["runtime"]
    config.environment.device = runtime["environment_device"]
    if configuration_identity(config) != job["resolved_config_sha256"]:
        raise StudyDeferred("waiting_original_files")
    configure_inference_runtime(config)
    device = resolve_device(config)
    amp = resolve_amp_dtype(config.environment.amp_dtype)
    if (str(device), str(torch.__version__), torch.version.cuda, str(amp),
            torch.get_float32_matmul_precision(), bool(torch.backends.cuda.matmul.allow_tf32),
            bool(torch.backends.cudnn.allow_tf32), torch.get_num_threads()) != (
            runtime["device"], runtime["torch"], runtime["cuda"], runtime["amp_dtype"], runtime["matmul_precision"],
            runtime["tf32"], runtime["cudnn_tf32"], runtime["threads"]):
        raise StudyDeferred("waiting_original_files")
    payload, key, _ = _cached_checkpoint(checkpoint)
    if _checkpoint_cache_key(checkpoint) != key or file_identity(checkpoint)["sha256"] != proof["sha256"]:
        raise StudyDeferred("original_changed", component="checkpoint_changed_during_load")
    panel = SimpleNamespace(feature_names=job["features"], symbols=job["symbols"], num_symbols=len(job["symbols"]))
    model, _ = _cached_live_model(config=config, checkpoint_key=key, state_dict=payload["model_state_dict"],
        panel=panel, runtime_device=device)
    # Independent handle in this process. The live owner has no shared GPU
    # model/allocator. Input gradients do not need parameter gradients.
    model.requires_grad_(False)
    used_mask = mask.to(device=device).unsqueeze(0)
    factorized = job["window"]["kind"] == "factorized_members"

    def _call(window, *, derivative=False):
        from .score_adjoint import offload_intermediates
        stream = factorized and not derivative
        # In all cases the original model still runs on its admitted device.
        # Host storage and differentiable transfer do not change that device.
        memory = (offload_intermediates()
                  if derivative and window.requires_grad and device.type == "cuda" else nullcontext())
        with (torch.inference_mode() if not derivative else nullcontext()), memory, autocast_context(device, amp):
            if factorized and derivative and device.type == "cuda":
                from .score_factorized_adjoint import factorized_score_adjoint

                out = factorized_score_adjoint(model, window, used_mask)
            else:
                value = _OwnedFactorizedScenario(window) if stream else window.to(device=device).unsqueeze(0)
                # The native fast path that omits candle aux is explicitly inference-only.
                out = call_model(model, value, used_mask, return_aux=True, materialize_candle_aux=derivative)
            try:
                selected = select_score_vector(out, declared=job["score_field"])
            except ValueError as e:
                raise StudyDeferred("unsupported_score_head") from e
            if selected is None:
                raise StudyDeferred("unsupported_score_head")
            return selected[1]

    def forward(window):
        return _call(window, derivative=window.requires_grad)

    forward.gradient_endpoint = lambda window: _call(window, derivative=True)
    forward.native_device = device
    forward.evaluated_code_sha256 = evaluated_implementation
    if factorized and device.type=="cuda":
        def reduced(window,targets,common,*,observed,baseline):
            from .score_factorized_adjoint import factorized_reduced_integrand
            with autocast_context(device,amp):
                return factorized_reduced_integrand(model,window,used_mask,targets,common,
                    observed=observed,baseline=baseline,score_field=job["score_field"])
        forward.reduced_integrand=reduced
    return forward


def _manifest_targets(job):
    from .signal_artifacts import read_execution_weight_rows

    path = Path(job["execution_weights_path"])
    before = generation(path)
    if path.name != "execution_weights.json" or digest_file(path) != job["execution_weights_sha256"]:
        raise StudyDeferred("original_changed", component="published_weights_digest")
    rows = read_execution_weight_rows(path, market=job["market"], signal_id=job["signal_id"])
    if [row["symbol"] for row in rows] != job["symbols"] or generation(path) != before:
        raise StudyDeferred("original_changed", component="published_weights_order_or_generation")
    eligible = np.asarray(job["mask"], dtype=bool)
    if (len(eligible) != len(rows) or any(type(x) is not bool for x in job["mask"])
            or job["score_field"] not in SCORE_FIELDS):
        raise StudyDeferred("unsupported_score_head")
    expected = np.asarray([row.get("score") if type(row.get("score")) in (float, int) else float("nan") for row in rows])
    targets = [i for i, row in enumerate(rows) if eligible[i] and row["target_weight"] != 0.]
    return expected, eligible, targets


def _groups(job):
    from stockagent.explainability import _feature_group
    from stockagent.data.tw_public_features import MARKET_FEATURE_COLUMNS

    shared = set(job["shared_features"]) | set(MARKET_FEATURE_COLUMNS)
    tagged, direct = OrderedDict(), []
    names = job["features"]
    for idx, feature in enumerate(names):
        tag = _feature_group(feature)
        if feature == "next_session_open_gap_logret":
            tag = "Opening gap"
        tagged.setdefault(tag, []).append(idx)
        direct.append(feature in shared)
    by_feature = [None] * len(names)
    for group, columns in enumerate(tagged.values()):
        for idx in columns:
            by_feature[idx] = group
    return list(tagged), list(tagged.values()), by_feature, direct


def _public_progress(directory, job, state, **fields):
    fields.setdefault("input_receipt", job["receipt_id"])
    write_private_json(directory / "progress.json", {"contract": CONTRACT,
        **{k: job[k] for k in ("market", "day", "key")},
        "status": state, "worker_abi":_GRADIENT_ABI,"updated_at": datetime.now(timezone.utc).isoformat(), **fields})


def _group_projection(directory, job, baseline_job, build, *, shape, axes):
    """A scenario runs once for the whole universe, not once per stock packet."""
    path = directory / "group_projection.json"
    stamp = {"contract": CONTRACT, "input": job["receipt_id"], "reference": baseline_job["receipt_id"]}
    arrays = ("baseline_scores", "shap_residual", "replacement_scores", "shap", "path_std")
    try:
        record = read_object(path, RESULT_LIMIT)
        if any(record.get(k) != v for k, v in stamp.items()) or record.get("axes") != axes:
            raise ValueError("scenario anchor changed")
        restored = {**record, **{k: np.asarray(record[k], dtype=np.float64) for k in arrays}}
        if any(restored[k].shape != (shape[1:] if i < 2 else shape)
               or not np.isfinite(restored[k]).all() for i, k in enumerate(arrays)):
            raise ValueError("invalid scenario output axis")
        return restored
    except (OSError, ValueError, KeyError, TypeError):
        result = build()
        write_private_json(path, {**stamp, "axes": axes,
            **{k: v.tolist() if k in arrays else v for k,v in result.items()}})
        return result


def compute_packet(root: Path, directory: Path, job: dict, baseline_job: dict | None, *, batch: int,
                   forward_factory=None, device=None, max_nodes: int = 32,groups_only=False,deadline=None):
    """Compute the next non-zero signal packet, retaining completed siblings."""
    if job.get("retention") is not None:
        from .tw_signal_versions import CLOSE_LATEST, close_input_use, rolling_input_root
        scope = rolling_input_root(root, job["market"], job["day"], job["key"])
        if (job["retention"] != CLOSE_LATEST or job.get("phase") != "close" or
                directory != revision_directory(scope, job["market"], job["day"], job["key"])):
            raise StudyDeferred("original_changed")
        with close_input_use(root, job["market"], job["day"], job["key"]) as current:
            if not current:
                return 0
            return _compute_packet(root, directory, job, baseline_job, batch=batch, forward_factory=forward_factory,
                                   device=device, max_nodes=max_nodes,groups_only=groups_only,deadline=deadline)
    return _compute_packet(root, directory, job, baseline_job, batch=batch, forward_factory=forward_factory,
                           device=device, max_nodes=max_nodes,groups_only=groups_only,deadline=deadline)


def _next_quadrature(report, status, max_nodes):
    """Resume an unverified publication from its last completed order."""
    if status.get("status") != "partial":
        return None
    method = status.get("methods", {}).get("integrated_gradients", {})
    state = method.get("status")
    grid = status.get("rank_precision") or {}
    new_grid = grid.get("contract") == GRID_CONTRACT
    if (state != "residual_exceeds_tolerance" and not (new_grid and state == "pending")
            or not new_grid and max_nodes <= 32):
        return None
    nodes = method.get("nodes")
    if nodes is None:  # Older summaries omitted the order. The sealed result has it.
        body = read_object(report, RESULT_LIMIT)
        if any(body.get(k) != status.get(k) for k in ("input_receipt", "symbol", "score", "gradient_abi")):
            raise ValueError("gradient witness does not identify the same input")
        method = body["methods"]["integrated_gradients"]
        if method["status"] != "residual_exceeds_tolerance":
            raise ValueError("gradient witness differs from its summary")
        nodes = method["nodes"]
    if type(nodes) is not int or nodes not in _GRADIENT_NODES or new_grid and grid.get("nodes") != nodes:
        raise ValueError("invalid prior quadrature order")
    return next((n for n in _GRADIENT_NODES if nodes < n <= max_nodes), None)


def _has_rank_refinement(directory, job, max_nodes):
    required_abi = (_WIDE_GRADIENT_ABI if job.get("window", {}).get("kind", "factorized_members") == "factorized_members"
                    else _GRADIENT_ABI)
    for summary in directory.glob("stock_*.status.json"):
        try:
            status = read_object(summary, 8192)
            if (status.get("input_receipt") == job["receipt_id"] and status.get("gradient_abi") == required_abi
                    and _next_quadrature(directory / report_name(status["symbol"]), status, max_nodes) is not None):
                return True
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return False


def _prepared_stamp(abi,work_key,receipts,active,nodes,implementation):
    from .completed_inference_cache import identity_digest
    if (not all(isinstance(k,str) and _SHA.fullmatch(k) for k in (work_key,implementation,*receipts))
        or len(receipts)!=2 or not active or len(set(active))!=len(active)
        or any(type(i)!=int or i<0 for i in active) or type(nodes)!=int or nodes not in _GRADIENT_NODES):
        raise ValueError("invalid prepared gradient identity")
    return identity_digest(["score_prepared_node_v1",abi,work_key,list(receipts),list(active),nodes,implementation])


def _prepared_node(grid,observed,reference,shared,receipts,eligible,active):
    # Only a role-local factory may supply the admitted, pinned device grid.
    # No metadata read from a request can opt an ordinary packet in.
    ids=tuple(active)
    shared=tuple(shared)
    versions=(observed._version,reference._version)
    def check():
        grid.check()
        if (grid.pair.receipts!=receipts or tuple(grid.pair.common)!=shared
            or tuple(grid.pair.shape)!=tuple(observed.shape) or observed.shape!=reference.shape
            or tuple(grid.pair.eligible)!=tuple(eligible)
            or (observed._version,reference._version)!=versions):
            raise ValueError("prepared gradient input changed")
    check()
    axes=observed,reference
    common_axis=torch.as_tensor(shared,dtype=torch.bool,device=observed.device)
    def evaluate(theta,targets,common,*,observed,baseline):
        check()
        if (observed is not axes[0] or baseline is not axes[1] or tuple(targets)!=ids
            or not torch.equal(common,common_axis)):
            raise ValueError("prepared gradient axis changed")
        result=grid.compute(theta,ids)
        check()
        return result
    def finish():
        check()
        grid.pair.prove()
    finish()
    return evaluate,finish


def _projection_index(job, baseline_job, expected, targets):
    return {"contract": CONTRACT, **{k: job[k] for k in ("market", "day", "key")},
        "input_receipt": job["receipt_id"], "reference_input_receipt": baseline_job["receipt_id"],
        "reference_day": baseline_job.get("session_date",baseline_job["day"]),
        "targets": {job["symbols"][i]: [i, float(expected[i])] for i in targets}}


def _compute_packet(root, directory, job, baseline_job, *, batch, forward_factory, device, max_nodes,groups_only=False,deadline=None):
    controls = getattr(forward_factory, "prepared_controls", None)
    expected, eligible, targets = _manifest_targets(job) if controls is None else controls.targets
    gradient_abi=_WIDE_GRADIENT_ABI if job["window"]["kind"]=="factorized_members" else _GRADIENT_ABI
    proof=read_score_proof(root,job)
    if not eligible.any():
        commit_score_proof(root,job,eligible=eligible,expected=expected,got=None,maximum_error=math.inf,exact=False)
        _public_progress(directory,job,"unsupported_score_head",input_receipt=job["receipt_id"],
                         reason="no_eligible_scores")
        return 0
    outstanding = []
    resume_nodes = {}
    partial = stable = legacy = 0
    for idx in targets:
        report = directory / report_name(job["symbols"][idx])
        try:
            status = read_object(report.with_suffix(".status.json"), 8192)
            if (status["input_receipt"] == job["receipt_id"] and status.get("score") == expected[idx]
                    and (status.get("status")=="ready" or status.get("status")=="partial"
                         and status.get("gradient_abi")==gradient_abi) and report.is_file()):
                resume = _next_quadrature(report, status, max_nodes)
                if resume is None:
                    partial+=int(status.get("status")=="partial")
                    verified = status.get("status") == "ready"
                    confirmed = (status.get("rank_precision") or {}).get("state") == "grid_agreement"
                    stable += int(verified and confirmed)
                    legacy += int(verified and not confirmed)
                    continue
                resume_nodes[idx] = resume
        except (OSError, ValueError, KeyError, TypeError):
            pass
        outstanding.append(idx)
    if not outstanding and proof is not None and proof["status"]=="verified":
        _public_progress(directory, job, "partial" if partial else "ready", positions=len(targets),
                         completed=len(targets),partial_positions=partial,gradient_abi=gradient_abi,
                         grid_verified_positions=stable,legacy_rank_positions=legacy)
        return 0
    if batch < 1:
        raise ValueError("packet must contain one or more symbols")
    started = perf_counter()
    def admit(stage):
        if deadline is not None and perf_counter() >= deadline-2.:
            raise PacketYield(0, stage)

    # Keep observed/reference/coalition/gradient storage off the scarce
    # device; _load_forward retains the native GPU and precision contract.
    storage_device = torch.device("cpu" if device is None else device)
    mask = torch.as_tensor(eligible, device=storage_device)
    if forward_factory is None:
        forward_factory = _load_forward
    admit("forward_admission")
    forward = forward_factory(job, mask)
    # Endpoint and complete original eligible score vector are proved before
    # any baseline operation. Equal rounded display scores are insufficient.
    admit("original_input_admission")
    packet_input = getattr(forward, "input_for_packet", None)
    if packet_input is not None and (deadline is None or groups_only or storage_device.type != "cpu"):
        raise ValueError("prepared inputs require the bounded gradient owner")
    observed = (load_window(root, job, storage_device) if packet_input is None
                else packet_input(job, 0))
    reproduced, max_error, exact = reproduce_scores(forward, observed, mask, expected)
    commit_score_proof(root,job,eligible=eligible,expected=expected,got=reproduced,maximum_error=max_error,exact=exact,
                       evaluated_code_sha256=getattr(forward,"evaluated_code_sha256",None))
    if not exact:
        _public_progress(directory, job, "score_mismatch",input_receipt=job["receipt_id"],
                         maximum_score_error=max_error if math.isfinite(max_error) else None)
        return 0
    if not outstanding:
        if not targets:
            _public_progress(directory,job,"waiting_baseline" if baseline_job is None else "group_ready",
                             input_receipt=job["receipt_id"],original_score_verified=True,maximum_score_error=0.,
                             positions=0,reason="no_nonzero_targets")
        # Repair the independent proof without erasing previously reported
        # ranking or baseline state for an already served revision.
        return 0
    if baseline_job is None:
        _public_progress(directory, job, "waiting_baseline", input_receipt=job["receipt_id"],
                         original_score_verified=True, maximum_score_error=max_error)
        return 0
    fixed = _bound_reference(root, directory, job)
    if controls is not None and fixed != baseline_job:
        raise StudyDeferred("original_changed")
    if fixed is not None:
        baseline_job = fixed
    elif not _comparable_reference(baseline_job, job):
        raise StudyDeferred("waiting_baseline")
    admit("reference_input_admission")
    reference = (load_window(root, baseline_job, storage_device) if packet_input is None
                 else packet_input(baseline_job, 1))
    if fixed is None:
        oracle = {}
        if baseline_job.get("_anchor"):
            oracle.update(source_kind="close_reference_input_v1",reference_seal=baseline_job["_anchor"]["seal"])
        if baseline_job["code_sha256"] != job["code_sha256"]:
            # A change confined to publication is still not license to relabel
            # an old receipt. Reproduce its complete earlier score vector too,
            # under its own mask. The subsequent SHAP game keeps TODAY'S mask.
            from .score_reference_inputs import score_digest
            if baseline_job.get("_anchor"):
                earlier_mask=np.asarray(baseline_job["mask"],dtype=bool)
                want=baseline_job["_anchor"]["scores_sha256"]
            else:
                earlier_expected,earlier_mask,_=_manifest_targets(baseline_job)
                want=score_digest(earlier_expected,earlier_mask)
            earlier_forward=forward_factory(job,torch.as_tensor(earlier_mask,device=storage_device))
            evaluated=getattr(earlier_forward,"evaluated_code_sha256",job["code_sha256"])
            with torch.inference_mode():
                actual=earlier_forward(reference).detach().float().cpu().numpy()
            del earlier_forward
            if score_digest(actual,earlier_mask)!=want:
                raise StudyDeferred("original_changed")
            oracle.update({"earlier_score_verified":True,"earlier_score_digest":want,
                    "earlier_eligible":int(earlier_mask.sum()),"earlier_code_sha256":baseline_job["code_sha256"],
                    "evaluated_code_sha256":evaluated})
        write_private_json(directory / "reference.json", {"input_receipt": job["receipt_id"],
            **oracle,
            **{k: baseline_job[k] for k in ("day", "key", "receipt_id")}})
    labels, columns, by_feature, shared = _groups(job) if controls is None else controls.groups
    axes = {"groups": labels, "features": job["features"], "feature_group": by_feature, "window_dates": job["window_dates"]}
    cache=None
    work_key=_study_math_identity(job,baseline_job,reproduced,eligible) if deadline is not None else None
    def build_groups():
        nonlocal cache
        if deadline is not None:
            from .completed_inference_cache import identity_digest
            from .score_coalition_progress import CoalitionProgress
            path=root/"group_work"/job["market"]/(("latest_close" if job.get("retention") else job["key"])+".npz")
            key=identity_digest(["group_score_cache_v2",work_key,columns])
            cache=CoalitionProgress(path,key,eligible,len(columns),deadline,lambda:outside_priority_window(datetime.now(TAIPEI)))
        return group_attribution(forward,observed,reference,columns,expected=reproduced,eligible=eligible,scenario_cache=cache)
    if controls is None:
        group = _group_projection(directory,job,baseline_job,build_groups,shape=(len(labels),len(expected)),axes=axes)
    else:
        controls.check()
        group = controls.projection
    if cache is not None:
        if job.get("retention"):
            cache.flush()  # one rolling numeric slot; no superseded signal is retained here
        else:
            cache.discard_verified_work()
    # All targets can inspect both shared group methods immediately, without
    # waiting for a symbol-level gradient or thousands of per-symbol fsyncs.
    index_path = directory / "group_index.json"
    if controls is None:
        index = _projection_index(job, baseline_job, expected, targets)
        try:
            previous = read_object(index_path, 192 * 1024)
        except (OSError, ValueError):
            previous = None
        if previous != index:
            write_private_json(index_path, index)
    if groups_only:
        attached={}
        try:
            existing=read_object(directory/"progress.json",8192)
            attached={k:existing[k] for k in ("native_path","native_at_ig_completed") if k in existing}
        except (OSError,ValueError,TypeError):
            pass
        _public_progress(directory,job,"group_ready",positions=len(targets),completed=len(targets)-len(outstanding),**attached)
        return 0
    # Wide (>14k feature) models keep the full universe and ordered axes.
    # Bound only concurrent single-stock adjoints, not their coverage.
    cell_bytes=3*len(job["window_dates"])*len(job["features"])*8
    selected = outstanding[:min(batch,max(1,(16*1024**2)//max(1,cell_bytes)))]
    ig = {i: {"status": "unsupported_gradient", "nodes": None} for i in selected}
    rank_precision, next_grid = {}, set()
    from .completed_inference_cache import identity_digest

    def candidate_stamp(i):
        return identity_digest([GRID_CONTRACT, gradient_abi, job["receipt_id"], baseline_job["receipt_id"],
                                job["symbols"][i], float(expected[i]), float(group["baseline_scores"][i])])

    def target_report(i):
        return directory / report_name(job["symbols"][i])

    grid_shape = (len(job["window_dates"]),len(job["features"]))
    last_grid = {i: read_candidate(target_report(i), candidate_stamp(i), grid_shape) for i in selected}
    ig_cursors=[]
    try:
        grad_endpoint = getattr(forward, "gradient_endpoint", forward)
        # Factorized native forward is inference-only. A gradient-enabled
        # adapter is admissible only if BOTH exact original endpoints agree.
        def derivative_matches(window,want):
            # no_grad and requires_grad dispatch can choose different native kernels.
            # Verify exactly the mode used to differentiate; release each graph here.
            with torch.enable_grad():
                value=grad_endpoint(window.detach().requires_grad_(True))
                got=value.detach().float().cpu().numpy()
                expected_vector=np.asarray(want,dtype=np.float32)
                return (value.requires_grad and got.shape==expected_vector.shape==eligible.shape
                        and np.isfinite(got[eligible]).all() and np.array_equal(got[eligible],expected_vector[eligible]))
        admit("gradient_admission")
        differentiable = derivative_matches(observed,reproduced) and derivative_matches(reference,group["baseline_scores"])
        if controls is not None and not differentiable:
            raise ValueError("prepared gradient endpoint mismatch")
        if differentiable and packet_input is not None:
            admit("prepared_gradient_admission")
            forward.admit_prepared_gradient(observed, reference)
            if not callable(getattr(forward, "prepared_for_gradient", None)):
                raise ValueError("prepared owner not bound")
        remaining = selected
        for nodes in (n for n in _GRADIENT_NODES if differentiable and n <= max_nodes):
            if not remaining:
                break
            active = [i for i in remaining if resume_nodes.get(i, 8) <= nodes]
            if not active:
                continue
            stage=None
            prepared=None
            factory=getattr(forward,"prepared_for_gradient",None)
            if factory is not None and deadline is None:
                raise ValueError("prepared gradient requires the bounded cursor owner")
            if deadline is not None:
                from .score_coalition_progress import GradientProgress
                slot="latest_close" if job.get("retention") else job["key"]
                path=root/"gradient_work"/job["market"]/(slot+"-"+str(nodes)+".npz")
                stamp=identity_digest([gradient_abi,work_key,active,nodes])
                if factory is not None:
                    receipts=(job["receipt_id"],baseline_job["receipt_id"])
                    stamp=_prepared_stamp(gradient_abi,work_key,receipts,active,nodes,forward.prepared_implementation)
                    path=path.with_name(slot+"-prepared-"+stamp+".npz")
                    grid=factory(observed,reference)
                    prepared,finish=_prepared_node(grid,observed,reference,shared,receipts,eligible,active)
                stage=GradientProgress(path,stamp,nodes,deadline,lambda:outside_priority_window(datetime.now(TAIPEI)))
                ig_cursors.append(stage)
            checks = integrated_gradients(forward, observed, reference, active, shared, nodes=nodes,
                observed_scores=reproduced, baseline_scores=group["baseline_scores"],checkpoint=stage,
                **({"prepared_node":prepared} if prepared is not None else {}))
            if prepared is not None:
                finish()
            refine = []
            for i, checked in checks.items():
                ig[i] = checked
                next_grid.discard(i)
                if checked["status"] not in {"verified", "residual_exceeds_tolerance"}:
                    rank_precision.pop(i, None)
                    continue
                evidence = compare_grids(last_grid[i], checked)
                rank_precision[i] = evidence
                if checked["status"] == "verified" and evidence["state"] != "grid_agreement":
                    # Additivity by itself does not establish full-axis stability.
                    ig[i] = checked | {"status": "pending"}
                if ig[i]["status"] != "verified" and nodes == max_nodes:
                    evidence["node_cap_reached"] = True
                if ig[i]["status"] != "verified":
                    last_grid[i] = checked
                    if nodes < max_nodes:
                        refine.append(i)
                        next_grid.add(i)
            if deadline is not None:
                # Commit the finished grid before a new order can hit the deadline.
                selected = active
                break
            remaining = [i for i in remaining if i not in active] + refine
    except PacketYield:
        raise
    except torch.cuda.OutOfMemoryError:
        # A temporarily unavailable device allocation is not an unsupported
        # model derivative or a verified zero.
        _public_progress(directory,job,"pending",wait_reason="gradient_device_memory",input_receipt=job["receipt_id"])
        raise StudyDeferred("pending")
    except (RuntimeError, NotImplementedError):
        if controls is not None:
            raise  # A lost prepared input or checkpoint never becomes an "unsupported" report.
        # Real group forward evidence remains independently useful; never
        # publish an incomplete integral as a signed decomposition.
        for idx in selected:
            if ig[idx]["status"] != "verified":
                ig[idx] = {"status": "unsupported_gradient", "nodes": None}
                rank_precision.pop(idx, None)
                next_grid.discard(idx)
    if controls is not None:
        controls.check()
    for idx in selected:
        stock = job["symbols"][idx]
        current = float(expected[idx])
        before = float(group["baseline_scores"][idx])
        replacements = group["replacement_scores"][:, idx].tolist()
        shap = group["shap"][:, idx].tolist()
        method = ig[idx]
        if method["status"] != "verified":
            method = {k: v for k, v in method.items() if k in {"status", "nodes", "residual", "tolerance"}}
        body = {"contract": CONTRACT, **{k: job[k] for k in ("market", "day", "key", "score_field")},
                "symbol": stock, "status": "ready" if method["status"] == "verified" else "partial",
                "gradient_abi":gradient_abi,
                "input_receipt": job["receipt_id"], "score": current, "reference_day": baseline_job.get("session_date",baseline_job["day"]),
                "reference_score": before, "reference_input_receipt": baseline_job["receipt_id"],
                "reproduction_error": max_error, "shap_residual": float(group["shap_residual"][idx]),
                **axes, "methods": {"integrated_gradients": method,
                    "replacement": {"scores": replacements, "effects": [current-x for x in replacements]},
                    "group_shap": {"effects": shap, "path_std": group["path_std"][:,idx].tolist(),
                        **{k: group[k] for k in ("exact", "paths", "coalitions")}}}}
        if idx in rank_precision:
            body["rank_precision"] = public_evidence(rank_precision[idx], method,
                matrix=method.get("signed_time_matrix"))
            if method["status"] != "verified" and last_grid[idx] is not None:
                body["private_grid_candidate"] = candidate_record(candidate_stamp(idx), last_grid[idx])
        report = directory / report_name(stock)
        # The precise source receipt and calculations remain private. The web
        # role projects only authorized fields from this immutable version.
        from .score_attribution_store import _public_body
        prior_native = None
        if method["status"] != "verified" and report.is_file():
            prior = read_object(report, RESULT_LIMIT)
            if all(prior.get(k) == body[k] for k in ("input_receipt", "reference_input_receipt", "symbol", "score")):
                native = prior.get("methods", {}).get("native_path")
                if native and native.get("status") == "verified":
                    prior_native = native
                    body["methods"]["native_path"] = native
        _public_body(body, detail=True)
        write_private_json(report, body)
        if report.stat().st_size > RESULT_LIMIT:
            raise ValueError("attribution result exceeds the bounded reader")
        overview = {k: v for k, v in body.items() if k not in {
            "groups", "features", "window_dates", "feature_group", "methods", "private_grid_candidate"}}
        overview["methods"] = {"integrated_gradients": {k: method[k] for k in ("status", "nodes", "residual", "tolerance") if k in method},
                "group_shap": {"exact": group["exact"]}}
        if prior_native is not None:
            overview["methods"]["native_path"] = {k:prior_native[k] for k in ("status","contract")}
        write_private_json(report.with_suffix(".status.json"), overview)
    complete=len(targets)-len(outstanding)+sum(i not in next_grid for i in selected)
    partial+=sum(ig[i]["status"]!="verified" for i in selected)
    stable+=sum(ig[i]["status"]=="verified" for i in selected)
    progress_file=directory/"progress.json"
    native_ready={}
    if progress_file.is_file():
        older=read_object(progress_file,8192)
        if older.get("native_path",{}).get("status")=="verified":
            native_ready["native_path"]=older["native_path"]
    _public_progress(directory, job, "pending" if complete<len(targets) else "partial" if partial else "ready",
                     positions=len(targets), completed=complete,partial_positions=partial,gradient_abi=gradient_abi,
                     grid_verified_positions=stable,legacy_rank_positions=legacy,
                     packet_seconds=round(perf_counter()-started, 3),**native_ready)
    for stage in ig_cursors:stage.discard_verified_work()
    return len(selected)


def _work_inventory(root,headers):
    from .score_reference_inputs import anchor_inventory
    days=_ordered_candidates(root,headers)
    phases={p:phase for p,phase,_ in headers}
    by_phase={phase:_ordered_candidates(root,[item for item in headers if item[1]==phase])
              for phase in set(phases.values())}
    anchors={p.parent.name:None for p,phase,_ in headers if phase=="close"}
    for m in anchors:
        try:anchors[m]=anchor_inventory(root,m)
        except (OSError,KeyError,ValueError,TypeError):anchors[m]=[]  # the maintenance receipt records this market's failure
    return days,_phase_work_order(days,phases),by_phase,anchors,phases


def _current_opening_work(root, work):
    """Order current formal heads independently of the retained-revision cursor."""
    from .tw_signal_versions import _live_head

    days, _, by_phase, anchors, phases = work
    opening = by_phase.get("opening", [])
    if not opening:
        return None
    day, markets = opening[0]
    heads = []
    for market, captured in markets.items():
        row = _live_head(root, market, day, "opening")
        if row is not None:
            expected = revision_directory(root, market, day, row["key"])
            if expected in captured:
                heads.append(expected)
    # Keep the *full* comparable history; a current-only baseline inventory
    # would falsely label every recent opening as lacking a predecessor.
    return (days, heads, by_phase, anchors, phases) if heads else None


def interrupted_current_opening_rank(root, headers):
    """Cheap eligibility hint for borrowing *otherwise unused* verification time.

    Require an actual current formal head, its own sealed capture, bound
    comparable reference and unfinished work. This hint does not admit any
    numeric result: the normal worker rechecks every receipt before computing.
    """
    from .tw_signal_versions import _live_head
    dates = [p.parent.parent.name for p, phase, _ in headers if phase == "opening"]
    if not dates:
        return False
    day = max(dates)
    modes = {p.parent.name for p, phase, _ in headers if phase == "opening" and p.parent.parent.name == day}
    for mode in sorted(modes):
        try:
            head = _live_head(root, mode, day, "opening")
            if head is None:
                continue
            directory = revision_directory(root, mode, day, head["key"])
            cap = read_object(directory/"capture.json", 8192)
            progress = read_object(directory/"progress.json", 8192)
            ref = read_object(directory/"reference.json", 8192)
            state = progress.get("status")
            if state not in {"pending", "group_ready"} and state not in _SOURCE_RETRY_STATES:
                continue
            if (cap.get("status") == "captured" and cap.get("contract") == CAPTURE_CONTRACT
                    and cap.get("phase", "opening") == "opening" and (cap.get("market"),cap.get("day"),cap.get("key")) == (mode,day,head["key"])
                    and progress.get("contract") == CONTRACT
                    and (progress.get("market"),progress.get("day"),progress.get("key")) == (mode,day,head["key"])
                    and cap["receipt_id"] == ref["input_receipt"] == progress["input_receipt"]):
                if state in _SOURCE_RETRY_STATES and _source_retry_wait(root,directory,_prove_object(directory),progress,datetime.now(TAIPEI)):
                    continue
                return True
        except (OSError, KeyError, ValueError, TypeError, StudyDeferred):
            continue
    return False


def _native_turn(progress):
    # A large portfolio must not wait for the very last stock's IG before the
    # first non-convergent stocks can get their independent exact decomposition.
    if progress.get("gradient_abi")!=_GRADIENT_ABI:return False
    if progress.get("status")=="partial":
        return progress.get("native_path",{}).get("status")!="verified"
    return (progress.get("status")=="pending" and progress.get("partial_positions",0)>0
            and progress.get("native_at_ig_completed")!=progress.get("completed"))


def _shared_native_turn(job, progress, directory):
    """A narrow latest-close matrix can cover all targets with one replay."""
    from .tw_signal_versions import CLOSE_LATEST

    native = progress.get("native_path", {}).get("status")
    return (job.get("retention") == CLOSE_LATEST and job.get("phase") == "close"
            and len(job["features"]) <= 128 and (directory/"group_index.json").is_file()
            and progress.get("status") != "ready" and native != "verified"
            and (native != "deferred" or progress.get("completed") != progress.get("native_at_ig_completed")))


_SOURCE_RETRY_STATES = {"original_changed", "waiting_original_files", "score_code_mismatch"}
_SOURCE_RETRY_SECONDS = (300, 600, 1200, 1800)


def _source_retry_tag(root, directory, job):
    """Cheap invalidation hint, never an admission proof. Deep member repairs
    also become eligible on the bounded clock even if top-level files didn't change.
    """
    paths = [directory/"capture.json",directory/"input.json",directory/"reference.json"]
    def members(scope, item):
        for name in ("config_path","execution_weights_path"):
            if item.get(name):
                paths.append(Path(item[name]))
        if item.get("checkpoint",{}).get("path"):
            paths.append(Path(item["checkpoint"]["path"]))
        window = item.get("window",{})
        if window.get("kind") == "factorized_members" and _SHA.fullmatch(str(window.get("factorized",""))):
            paths.append(scope/"factorized"/(window["factorized"]+".json"))
        elif _SHA.fullmatch(str(window.get("base",{}).get("sha256",""))):
            paths.append(scope/"input_bases"/(window["base"]["sha256"]+".npy"))
    scope = directory.parents[3]
    members(scope,job)
    try:
        ref = _bound_reference(root,directory,job)
        if ref is not None:
            if ref.get("_anchor"):
                from .score_reference_inputs import anchor_window_root
                scope = anchor_window_root(root,ref)
            else:
                scope = root
                earlier = revision_directory(root,ref["market"],ref["day"],ref["key"])
                paths.extend((earlier/"capture.json",earlier/"input.json"))
            members(scope,ref)
    except (OSError,ValueError,TypeError,KeyError,StudyDeferred):
        pass  # the authoritative bound-reference check is repeated on admission
    stamps = []
    for path in paths:
        try:
            stamps.append(generation(path))
        except OSError as exc:
            stamps.append(exc.errno)
    return sha256(repr((job["receipt_id"],os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE"),stamps)).encode()).hexdigest()


def _defer_source(root, directory, job, state, previous, *, now, stage):
    """Only the native rank lane retries; keep original scores and the immutable baseline."""
    tag = _source_retry_tag(root,directory,job)
    prior = previous.get("source_retry",{})
    same = (isinstance(prior,dict) and previous.get("status") == state and prior.get("tag")==tag
            and type(prior.get("attempt")) is int and 1 <= prior["attempt"] <= len(_SOURCE_RETRY_SECONDS))
    attempt = min(len(_SOURCE_RETRY_SECONDS), prior["attempt"]+1) if same else 1
    delay = _SOURCE_RETRY_SECONDS[attempt-1]
    proof = read_score_proof(root,job)
    verified = proof is not None and proof["status"]=="verified"
    fields = {"original_score_verified":verified}
    if verified:
        fields["maximum_score_error"]=0.
    _public_progress(directory,job,state,**fields,blocked_on=stage,
        source_retry={"tag":tag,"attempt":attempt,"checked_at":now.isoformat(),"retry_at":(now+timedelta(seconds=delay)).isoformat()})
    return {"status":"source_deferred","market":job["market"],"day":job["day"],"phase":job.get("phase","opening"),
            "source_state":state,"blocked_on":stage,"retry_after_s":delay}


def _source_retry_wait(root,directory,job,progress,now):
    retry = progress.get("source_retry")
    if not isinstance(retry,dict) or type(retry.get("attempt")) is not int or not 1 <= retry["attempt"] <= len(_SOURCE_RETRY_SECONDS):
        return False
    try:
        checked, after = _clock(retry["checked_at"]), _clock(retry["retry_at"])
        return (checked <= now < after and (after-checked).total_seconds()==_SOURCE_RETRY_SECONDS[retry["attempt"]-1]
                and retry["tag"]==_source_retry_tag(root,directory,job))
    except (ValueError,TypeError,KeyError,OSError):
        return False


def _dispatch_packet(root, directory, job, reference, *, bound, batch, deadline, max_nodes,
                     reserve_inputs=None):
    """One already locked, GPU-admitted turn. Only the caller may grant additional RAM."""
    owner = directory / "prepared_owner.json"
    claimed = os.path.lexists(owner)
    if (reserve_inputs is not None and bound is not None and reference is bound
            and deadline is not None and math.isfinite(deadline) and deadline > perf_counter()+2.
            and job["window"]["kind"] == "factorized_members"):
        from . import score_delta_packet as packet
        controls = packet.admit_controls(root, directory, job, bound, batch, max_nodes, claimed)
        if controls is not None:
            with reserve_inputs(directory, *controls.receipts) as budget:
                if budget is None:
                    raise StudyDeferred("pending", component="prepared_memory")
                controls.refresh_budget = getattr(reserve_inputs, "remaining", None)
                return packet.compute_prepared_packet(root, directory, batch=batch, deadline=deadline,
                    input_budget_bytes=budget, max_nodes=max_nodes, controls=controls)
    if claimed:
        raise StudyDeferred("pending", component="prepared_owner")
    return compute_packet(root, directory, job, reference, batch=batch, deadline=deadline,
                          max_nodes=max_nodes,
                          groups_only=reference is not None and not (directory/"group_index.json").exists())


def run_one_packet(root: Path, *, batch: int, now: datetime, work=None, deferred=None, deadline=None,
                   current_close_only=False, current_opening_only=False, reserve_inputs=None) -> dict:
    if not outside_priority_window(now):
        return {"status": "priority_window"}
    if work is None:
        work=_work_inventory(root,list(captured_revisions(root)))
    days,agenda=work[:2]
    by_phase,anchors,phases=work[2:] if len(work)>2 else ({},{},{})
    if not agenda:
        return {"status": "idle"}
    cursor = root / ("last_current_close_packet.json" if current_close_only else
                     "last_current_opening_packet.json" if current_opening_only else "last_packet.json")
    try:
        previous = read_object(cursor, 8192)["revision"]
        at = [path.relative_to(root).as_posix() for path in agenda].index(previous) + 1
        agenda = agenda[at:] + agenda[:at]
    except (OSError, KeyError, TypeError, ValueError):
        pass
    for directory in agenda:
        if deadline is not None and perf_counter() >= deadline:
            return {"status": "time_budget"}
        if deferred is not None and directory in deferred:
            continue
        phase=phases.get(directory)
        comparable_days=by_phase.get(phase,days)
        market=directory.parent.name
        if phase and (phase!="close" or not anchors.get(market)) and not any(
                _possible_reference_day(day,directory.parent.parent.name,phase) and
                any(p != directory for p in modes.get(market,())) for day,modes in comparable_days):
            # A confirmed first-day revision cannot gain a predecessor during a
            # frozen agenda. Avoid decoding its full model input every five minutes.
            try:
                seen=read_object(directory/"progress.json",8192)
                if (seen.get("status")=="waiting_baseline" and seen.get("original_score_verified") is True
                        and seen["input_receipt"]==read_object(directory/"capture.json",8192)["receipt_id"]
                        and not (directory/"reference.json").exists()
                        and read_score_proof(root,_prove_object(directory)) is not None):continue
            except (KeyError,OSError,ValueError,StudyDeferred):pass
        try:
            job = _prove_object(directory)
        except (OSError, ValueError, KeyError, TypeError, StudyDeferred):
            continue
        progress = {}
        max_nodes = 256 if current_close_only or current_opening_only else 64
        try:
            progress = read_object(directory / "progress.json", 8192)
            if (progress.get("contract") != CONTRACT or progress.get("input_receipt") != job["receipt_id"]
                    or any(progress.get(k) != job[k] for k in ("market","day","key"))):
                progress = {}
            if progress.get("status") in _SOURCE_RETRY_STATES and _source_retry_wait(root,directory,job,progress,now):
                continue
            shared_path = _shared_native_turn(job,progress,directory)
            if shared_path or len(job["features"])<=128 and _native_turn(progress):
                from .score_feature_path import advance_revision
                ref=_bound_reference(root,directory,job)
                if ref is not None:
                    try:
                        t=65. if deadline is None else min(65.,deadline-perf_counter()-2.)
                        if t<3:return {"status":"time_budget"}
                        write_private_json(cursor,{"revision":directory.relative_to(root).as_posix()})
                        receipt=advance_revision(root,directory,job,ref,seconds=t,publish_unranked=shared_path,packed=shared_path)
                        if progress.get("native_path")!=receipt or progress.get("native_at_ig_completed")!=progress.get("completed"):
                            write_private_json(directory/"progress.json",progress|{"native_path":receipt,
                                               "native_at_ig_completed":progress.get("completed")})
                        if deferred is not None:deferred.add(directory)
                        if receipt["status"] in {"verified","native_path_pending"}:
                            write_private_json(cursor,{"revision":directory.relative_to(root).as_posix()})
                            return {"status":"proof_updated","market":job["market"],"day":job["day"],"phase":job.get("phase","opening")}
                    except (OSError,ValueError,TypeError,KeyError,RuntimeError) as err:
                        if deferred is not None:deferred.add(directory)
                        write_private_json(directory/"progress.json",progress|{"native_path":{"status":"deferred","error_type":type(err).__name__},
                                           "native_at_ig_completed":progress.get("completed")})
            score_witness=read_score_proof(root,job)
            done_score=score_witness is not None
            gradient_abi=_WIDE_GRADIENT_ABI if job["window"]["kind"]=="factorized_members" else _GRADIENT_ABI
            if ((progress.get("status")=="score_mismatch" and done_score and score_witness["status"]=="score_mismatch"
                 or progress.get("status")=="unsupported_score_head" and done_score and score_witness["status"]=="no_eligible_scores")
                    and progress.get("worker_abi")==_GRADIENT_ABI
                    or done_score and score_witness["status"]=="verified" and (progress.get("status") in {"ready","partial"} and progress.get("gradient_abi")==gradient_abi
                       and not (progress["status"]=="partial" and _has_rank_refinement(directory, job, max_nodes))
                       or progress.get("positions")==0 and progress.get("reason")=="no_nonzero_targets")):
                continue
        except (OSError, ValueError, KeyError, TypeError):
            pass
        if not outside_priority_window(datetime.now(TAIPEI)):
            return {"status": "priority_window"}
        try:
            reference_failure=None
            stage="reference"
            bound = None
            try:
                bound = _bound_reference(root, directory, job)
                reference = bound or _prior_input(comparable_days,job,
                                anchors.get(market,()) if job.get("phase")=="close" else ())
            except (OSError, StudyDeferred, ValueError, KeyError, TypeError) as error:
                state=error.state if isinstance(error,StudyDeferred) else "waiting_original_files"
                stored=read_score_proof(root,job)
                if state!="waiting_baseline":
                    if stored is not None:raise
                    reference_failure=state
                elif (progress.get("status") == "waiting_baseline" and progress.get("original_score_verified") is True
                        and progress.get("input_receipt") == job["receipt_id"] and stored is not None):
                    continue
                reference = None
            write_private_json(cursor, {"revision": directory.relative_to(root).as_posix()})
            stage="rank_inputs_or_calculation"
            count = _dispatch_packet(root, directory, job, reference, bound=bound, batch=batch,
                                     deadline=deadline, max_nodes=max_nodes, reserve_inputs=reserve_inputs)
            if reference_failure is not None:
                checked=read_score_proof(root,job)
                if checked is not None and checked["status"]=="verified":
                    if deferred is not None:
                        deferred.add(directory)
                    if reference_failure in _SOURCE_RETRY_STATES:
                        return _defer_source(root,directory,job,reference_failure,progress,now=now,stage="reference")
                    _public_progress(directory,job,reference_failure,original_score_verified=True,
                                     maximum_score_error=0.,blocked_on="reference")
            if count:
                return {"status": "computed", "market": job["market"], "day": job["day"],
                        "phase": job.get("phase", "opening"), "symbols": count}
            return {"status": "proof_updated", "market": job["market"], "day": job["day"],
                    "phase": job.get("phase", "opening")}
        except PacketYield as error:
            retained = {k:progress[k] for k in ("positions","completed","partial_positions","gradient_abi",
                        "grid_verified_positions","legacy_rank_positions","native_path","native_at_ig_completed") if k in progress}
            witness = read_score_proof(root, job)
            _public_progress(directory,job,"pending",input_receipt=job["receipt_id"],
                original_score_verified=witness is not None and witness["status"] == "verified",
                partial_stage=error.stage,completed_steps=error.completed,**retained)
            return {"status":"time_budget"}
        except (FileNotFoundError, StudyDeferred) as error:
            if deferred is not None:
                deferred.add(directory)
            state = error.state if isinstance(error, StudyDeferred) else "waiting_original_files"
            if state in _SOURCE_RETRY_STATES:
                component = error.component if isinstance(error,StudyDeferred) else None
                return _defer_source(root,directory,job,state,progress,now=now,stage=component or stage)
            try:
                unchanged = read_object(directory / "progress.json", 8192).get("status") == state
            except (OSError, ValueError):
                unchanged = False
            if not unchanged:
                _public_progress(directory, job, state)
        except (OSError, ValueError, RuntimeError, TypeError, KeyError) as error:
            if deferred is not None:
                deferred.add(directory)
            _public_progress(directory, job, "calculation_failed", error_type=type(error).__name__)
            return {"status": "calculation_failed", "market": job["market"], "day": job["day"], "error_type": type(error).__name__}
    return {"status": "idle"}


def _latest_rank_turn(root, now, session):
    """Alternate whole GPU quanta. Splitting every slice can yield zero durable work twice."""
    cursor = root / "rank_quantum_turn.json"
    try:
        saved = read_object(cursor, 8192)
        latest = saved.get("session") != session or saved.get("lane") != "latest"
    except FileNotFoundError:
        latest = True
    except (OSError, ValueError, TypeError):
        latest = int(now.timestamp() // 1500) % 2 == 0
    try:
        write_private_json(cursor, {"session": session, "lane": "latest" if latest else "retained"})
    except OSError:
        # Filesystem errors must not suppress the compute or starve either queue.
        latest = int(now.timestamp() // 1500) % 2 == 0
    return latest


def run_available_packets(root: Path, *, batch: int, headers, seconds: float, clock=None,
                          prefer_close=False, prefer_opening=False, spare_current=False,
                          reserve_inputs=None) -> dict:
    """Reuse the process and agenda across packets without consuming the trading window."""
    started = perf_counter()
    deadline = started + seconds
    clock = clock or (lambda: datetime.now(TAIPEI))
    inventory=list(headers)
    from .tw_signal_versions import is_current_close
    if prefer_close and prefer_opening or spare_current and not prefer_opening:
        raise ValueError("one preferred phase per worker quantum")
    current=[(p,phase,mtime) for p,phase,mtime in inventory if prefer_close and phase=="close"
             and is_current_close(root,p.parent.name,p.parent.parent.name,p.name)]
    close_work=_work_inventory(root,current) if current else None
    work = None if close_work else _work_inventory(root,inventory)
    opening_work = _current_opening_work(root, work) if prefer_opening else None
    preferred = None
    if opening_work is not None:
        # The agendas share the same historical baseline universe. Keep a separate
        # turn per latest observed session; no change to scoring, numerical grids,
        # original source gates, the absolute deadline or the native GPU owner.
        session = opening_work[1][0].parent.parent.name
        now = clock()
        if spare_current and outside_priority_window(now):
            preferred = "spare_latest"
        elif outside_priority_window(now):
            preferred = "latest" if _latest_rank_turn(root, now, session) else "retained"
        if preferred not in {"latest", "spare_latest"}:
            opening_work = None
    if spare_current and opening_work is None:
        return {"status":"idle","errors":0,"current_opening_packets":0,"rank_quantum":None}
    opening_packets = 0
    totals = {}
    source_deferrals = {}
    deferred = set()
    failures = 0
    symbols = 0
    count = 0
    while perf_counter() < deadline:
        if close_work:
            outcome=run_one_packet(root,batch=batch,now=clock(),work=close_work,deferred=deferred,
                                   deadline=deadline,current_close_only=True,reserve_inputs=reserve_inputs)
            if outcome["status"]=="idle":
                close_work=None
                work=_work_inventory(root,inventory)
                continue
        elif opening_work is not None:
            outcome = run_one_packet(root, batch=batch, now=clock(), work=opening_work,
                                     deferred=deferred, deadline=deadline, current_opening_only=True,
                                     reserve_inputs=reserve_inputs)
            if outcome["status"] == "idle":
                if spare_current:
                    status = "idle"
                    break  # donate only to proven current work, not to the full archive
                opening_work = None
                continue
            opening_packets += int(outcome["status"] not in {"priority_window", "time_budget"})
        else:
            outcome = run_one_packet(root, batch=batch, now=clock(), work=work,
                                     deferred=deferred, deadline=deadline, reserve_inputs=reserve_inputs)
        status = outcome["status"]
        if status in {"idle", "priority_window", "time_budget"}:
            break
        count += 1
        if status=="source_deferred":
            source_deferrals[outcome["market"]] = {k:outcome[k] for k in ("day","phase","source_state","blocked_on","retry_after_s")}
        failures += int(status == "calculation_failed")
        symbols += outcome.get("symbols", 0)
        if "phase" in outcome:
            phase = outcome["phase"]
            totals[phase] = totals.get(phase, 0) + 1
    else:
        status = "time_budget"
    return {"status": status, "packets": count, "symbols": symbols, "packet_stocks": symbols, "errors": failures,
            "packets_by_phase": totals, "current_opening_packets": opening_packets, "rank_quantum": preferred,
            "source_deferrals":source_deferrals,
            "work_seconds": round(perf_counter()-started, 3)}


def verify_close_head_scores(root, headers, *, deadline, clock=None):
    """Prove the latest close vectors without making SHAP or IG a prerequisite."""
    return verify_reference_scores(root, headers, phases=("close",), deadline=deadline, clock=clock).get("close", {})


def verify_reference_scores(root, headers, *, phases, deadline, clock=None):
    """Verify original committed reference inputs without a comparison baseline.

    Only close is replaceable. A retained 08:30/08:45 input must match its
    own exact dated publication, and must never create an opening proof.
    """
    from .tw_signal_versions import close_input_use, read_version

    if not phases or not set(phases) <= {"close", "preopen", "futures_preopen"}:
        raise ValueError("unsupported reference phase")

    clock = clock or (lambda: datetime.now(TAIPEI))
    metrics = {phase: Counter() for phase in phases}
    candidates = sorted((item for item in headers if item[1] in metrics),
                        key=lambda item: (item[0].parent.parent.name, item[2]), reverse=True)
    earliest = {}
    for path, phase, _ in candidates:
        market_day = path.parent.parent.name
        slot = (path.parent.name, phase)
        earliest[slot] = min(earliest.get(slot, market_day), market_day)
    for directory, phase, _ in candidates:
        if perf_counter() >= deadline or not outside_priority_window(clock()):
            break
        market, day, key = directory.parent.name, directory.parent.parent.name, directory.name
        try:
            lease = close_input_use(root, market, day, key) if phase == "close" else nullcontext(True)
            with lease as current:
                if not current:
                    continue
                job = _prove_object(directory)
                if (job.get("phase") != phase or (job["market"], job["day"], job["key"]) != (market, day, key)):
                    raise StudyDeferred("original_changed")
                if phase != "close":
                    publication = read_version(root, market, job["session_date"], phase, key)
                    if (publication["signal_id"] != job["signal_id"] or job.get("retention")
                            or _clock(publication["published_at"]) != _clock(job["published_at"])
                            or _clock(job["published_at"]) > clock()):
                        raise StudyDeferred("reference_publication_mismatch")
                witness = read_score_proof(root, job)
                if witness is None:
                    expected, eligible, _ = _manifest_targets(job)
                    mask = torch.as_tensor(eligible)
                    if eligible.any():
                        forward = _load_forward(job, mask)
                        got, error, exact = reproduce_scores(forward, load_window(root, job, "cpu"), mask, expected)
                        code = forward.evaluated_code_sha256
                    else:
                        got, error, exact, code = None, math.inf, False, None
                    witness = commit_score_proof(root, job, eligible=eligible, expected=expected, got=got,
                        maximum_error=error, exact=exact, evaluated_code_sha256=code)
                    metrics[phase][witness["status"]] += 1
                if (phase != "close" and witness["status"] == "verified" and earliest[(market, phase)] == day
                        and not (directory/"reference.json").exists() and not (directory/"group_index.json").exists()):
                    try:
                        prior = read_object(directory/"progress.json", 8192)
                    except FileNotFoundError:
                        prior = {}
                    if not prior or (prior.get("status") == "pending" and prior.get("input_receipt") == job["receipt_id"]):
                        _public_progress(directory, job, "waiting_baseline", original_score_verified=True,
                                         maximum_score_error=0., reason="no_earlier_captured_same_phase")
        except StudyDeferred as error:
            metrics[phase][error.state] += 1
        except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
            metrics[phase][type(error).__name__] += 1
    return {name: dict(counts) for name, counts in metrics.items() if counts}


def _opening_proof_inventory(root, day, modes):
    # Scheduling hint only; individual consumers still verify the score proof.
    # An atomic replacement, in-place edit or a new capture changes this key.
    digest = sha256(b"terminal-opening-evidence-v1\0")
    digest.update(os.fsencode(os.getenv("STOCKAGENT_SERVICE_CODE_RELEASE", "")))
    try:
        for market, directories in sorted(modes.items()):
            for d in directories:
                paths = (d/"input.json", d/"capture.json",
                         root/"score_verification"/day/market/(d.name+".json"))
                if any(p.is_symlink() for p in paths):
                    return None
                digest.update(repr((market, d.name, tuple(generation(p) for p in paths))).encode("ascii"))
    except (OSError, UnicodeError):
        return None
    return digest.hexdigest()


def _pending_opening_day(root, day, modes, *, deadline, clock):
    before = _opening_proof_inventory(root, day, modes)
    cache = root / "score_verification" / day / ".checked_opening_inventory.json"
    if before:
        try:
            if read_object(cache, 8192).get("terminal_inventory") == before:
                return []
        except (OSError, ValueError):
            pass
    agenda=[]
    for market, directories in modes.items():
        scope = root/"score_verification"/day/market
        pending=[]
        for directory in directories:
            if perf_counter() >= deadline or not outside_priority_window(clock()):
                return agenda
            try:
                # A plausible-looking sidecar can belong to a different mask,
                # evaluator or weights. Use the same oracle as the consumer.
                if (scope/(directory.name+".json")).is_file() and read_score_proof(root, _prove_object(directory)) is not None:
                    continue
            except (OSError,ValueError,KeyError,TypeError,StudyDeferred):
                pass
            pending.append(directory)
        if pending:
            # Give the least-verified market the next quantum, without
            # evicting a model/tensor and loading a different one for each row.
            agenda.append((len(pending)/len(directories),market,pending))
    if not agenda and before and before == _opening_proof_inventory(root, day, modes):
        try:
            write_private_json(cache, {"terminal_inventory": before})
        except OSError:
            pass  # optional scheduling hint; do not invalidate the underlying proofs
    return agenda


def _opening_day_rotation(groups, cursor):
    """Alternate the current session and unfinished prior sessions under the one worker lease."""
    if len(groups) <= 1:
        return groups
    latest, older = groups[0], groups[1:]
    previous = next((i for i, (day, _) in enumerate(older) if day == cursor.get("last_older")), None)
    if previous is not None:
        older = older[previous+1:] + older[:previous+1]
    return older + [latest] if cursor.get("last_worked") == latest[0] else [latest] + older


def _opening_overlay(work, overlay, score):
    """Apply only the last quote column for one synchronous score."""
    column, values = overlay["column"], overlay["values"]
    if (type(column) is not int or not 0 <= column < work.size(2)
            or len(values) != work.size(1) or not all(math.isfinite(v) for v in values)):
        raise StudyDeferred("original_changed")
    target = work[-1, :, column]
    saved = target.clone()
    try:
        target.copy_(torch.as_tensor(values,dtype=torch.float32))
        version = work._version
        result = score(work)
        if work._version != version:
            raise StudyDeferred("original_changed", component="opening_window_mutated")
        return result
    finally:
        target.copy_(saved)


def verify_recent_opening_scores(root, headers, *, deadline, clock=None):
    """Bounded evidence-only lane; don't drop pending jobs at the next date rollover."""
    from .completed_inference_cache import identity_digest

    clock = clock or (lambda: datetime.now(TAIPEI))
    groups = _ordered_candidates(root,(item for item in headers if item[1]=="opening"))
    metrics = Counter()
    if not groups or not outside_priority_window(clock()) or perf_counter() >= deadline:
        return {}
    cursor_path = root / "last_opening_score_session.json"
    try:
        cursor = read_object(cursor_path, 8192)
    except (OSError, ValueError, TypeError):
        cursor = {}
    for day, modes in _opening_day_rotation(groups, cursor):
        agenda = _pending_opening_day(root, day, modes, deadline=deadline, clock=clock)
        if perf_counter() >= deadline or not outside_priority_window(clock()):
            return dict(metrics)
        if agenda:
            try:
                write_private_json(cursor_path, {"last_worked": day,
                    "last_older": day if day != groups[0][0] else cursor.get("last_older")})
            except OSError:
                metrics["resume_cursor_unavailable"] += 1
            break
    else:
        return dict(metrics)
    scratch = {}
    for _,market,directories in sorted(agenda,key=lambda pair:(-pair[0],pair[1])):
        reusable, work = None, None
        for path in directories:
            if perf_counter() >= deadline or not outside_priority_window(clock()):
                return dict(metrics)
            try:
                job = _prove_object(path)
                expected,eligible,_ = _manifest_targets(job)
                mask = torch.as_tensor(eligible)
                if eligible.any():
                    forward = _load_forward(job,mask)
                    overlay = job["window"].get("overlay")
                    if overlay is None:
                        got, error, exact = reproduce_scores(forward,load_window(root,job,"cpu"),mask,expected)
                    else:
                        base = {k:v for k,v in job["window"].items() if k!="overlay"}
                        key = identity_digest([base,job["window_dates"],job["symbols"],job["features"]])
                        if reusable != key:
                            reusable, work = None, None
                            work = load_window(root,{**job,"window":base},"cpu",_scratch=scratch)
                            reusable = key
                        got, error, exact = _opening_overlay(work,overlay,
                            lambda tensor: reproduce_scores(forward,tensor,mask,expected))
                    code = forward.evaluated_code_sha256
                else:
                    got,error,exact,code = None,math.inf,False,None
                witness = commit_score_proof(root,job,eligible=eligible,expected=expected,got=got,
                    maximum_error=error,exact=exact,evaluated_code_sha256=code)
                metrics[witness["status"]]+=1
            except StudyDeferred as error:
                scratch.clear()
                reusable, work = None, None
                metrics[error.state]+=1
                if error.state in {"waiting_original_files", "score_code_mismatch"}:
                    break
            except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
                scratch.clear()
                metrics[type(error).__name__]+=1
                break
        del work
    return dict(metrics)
