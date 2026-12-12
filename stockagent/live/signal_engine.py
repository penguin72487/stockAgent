from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
from contextlib import ExitStack, nullcontext
from concurrent.futures import Future
import hashlib
import json
import math
import os
import stat
import threading
import time
import uuid
import weakref
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from functools import lru_cache, wraps
from pathlib import Path
from typing import Any, Callable, TYPE_CHECKING
from zoneinfo import ZoneInfo

import numpy as np
import torch

# Bind before importing the live model/config/data closure. The Discord role
# binds even earlier because it imports some of those modules before this one.
from stockagent.live.completed_inference_cache import loaded_implementation_identity

loaded_implementation_identity()

if TYPE_CHECKING:
    from stockagent.data.factorized_panel import FactorizedLiveWindow

from stockagent.backtest.simulator import run_backtest_torch
from stockagent.backtest.tw_execution import normalize_execution_mode
from stockagent.config import (
    DAY_TRADE_OPEN_GAP_FEATURE,
    ExperimentConfig,
    external_panel_data_kwargs,
    load_config as _load_config_uncached,
    load_config_cached as _load_config_cached,
)
from stockagent.data.panel import (
    PANEL_CACHE_VERSION,
    TW_MAX_ABS_DAILY_PRICE_LOG_RETURN,
    PanelData,
    build_panel,
    build_tail_panel,
    load_panel_cache_v2_exact,
    slice_panel_start,
)
from stockagent.data.panel_cache import save_panel_cache_v2
from stockagent.live.portfolio_state import (
    build_rebalance_rows,
    classify_rebalance_action,
    estimate_benchmark_return,
    estimate_drifted_weights,
    portfolio_risk_summary,
)
from stockagent.live.market_config import live_panel_disk_cache_root as _live_panel_disk_cache_root
from stockagent.live.market_config import OPENING_OBSERVED_REFERENCE_POLICY, OPENING_PROVISIONAL_REFERENCE_POLICY
from stockagent.live.quote_provider import (
    PriceSnapshot,
    fetch_shared_day_trade_stock_snapshots,
    fetch_shioaji_stock_snapshots,
    fetch_tw_mis_last_prices,
    fetch_tw_mis_opening_snapshot,
    fetch_tw_mis_session_snapshot,
    fetch_yahoo_last_prices,
    load_prices_csv,
    load_symbol_name_map,
    seed_tw_opening_snapshot_cache,
    tw_session_open_observed_mask,
    tw_session_no_open_print_mask,
)
from stockagent.live.report_formatter import format_signal_message, is_display_position_row
from stockagent.live.market_status import cumulative_recent_returns, short_file_fingerprint
from stockagent.live.tw_public_source_guard import live_tw_public_source_read_guard
from stockagent.live.feature_source_contract import inspect_live_feature_source, require_live_feature_source
from stockagent.live.time_display import DEFAULT_DISPLAY_TIMEZONE, display_timezone_label
from stockagent.models.factory import build_model
from stockagent.models.temporal_basis_fit import (
    temporal_basis_overrides_from_state_dict,
)
from stockagent.training.inference_contract import (
    align_panel_to_checkpoint_universe,
    build_inference_checkpoint_manifest,
    checkpoint_manifest_symbols,
    configure_inference_runtime,
    validate_checkpoint_manifest,
)
from stockagent.training.runtime import (
    autocast_context,
    call_model,
    extract_weights_and_aux,
    load_checkpoint,
    load_model_state_dict,
    resolve_amp_dtype,
    resolve_device,
)

# Reject a source edit racing role imports, not only a later model request.
loaded_implementation_identity()


@dataclass(slots=True)
class LiveSignalResult:
    summary: dict[str, Any]
    weights_rows: list[dict[str, Any]]
    rebalance_rows: list[dict[str, Any]]
    decision_rows: list[dict[str, Any]]
    message: str
    output_dir: str | None = None
    _complete_artifacts: Callable[[], None] | None = field(default=None, repr=False)
    _reference_score_handoff: Callable[[dict], None] | None = field(default=None, repr=False)
    _opening_priority_rows: list[dict[str, Any]] | None = field(default=None, repr=False)

    def capture_committed_reference(self, pointer: dict) -> None:
        """Consume the in-memory evidence once, after the canonical head commit."""
        handoff, self._reference_score_handoff = self._reference_score_handoff, None
        if handoff is not None:
            handoff(pointer)


class LiveSignalProjection:
    """Single-use CPU continuation; the producing owner has finished all CUDA work.

    The generator owns this inference's arrays, configuration and source proof.
    It may move to a CPU worker, never resume a model or accept newer inputs.
    A failed continuation is not retryable by resuming its exhausted frame.
    """

    def __init__(self, iterator, *, source_lease=None):
        self._iterator = iterator
        self._claim = threading.Lock()
        self._started = False
        self._release_owner = None
        self._source_lease = source_lease

    def retain_owner(self, release):
        """Transfer only a per-mode CPU/publication lease, never the GPU lock."""
        with self._claim:
            if self._started or self._release_owner is not None:
                raise RuntimeError("signal CPU projection owner already assigned or consumed")
            self._release_owner = release
        return self

    def finish(self) -> LiveSignalResult:
        with self._claim:
            if self._started:
                raise RuntimeError("signal CPU projection already consumed")
            self._started = True
        try:
            next(self._iterator)
        except StopIteration as complete:
            return complete.value
        finally:
            try:
                self._iterator.close()
            finally:
                try:
                    if self._source_lease is not None:
                        self._source_lease.close()
                finally:
                    if self._release_owner is not None:
                        self._release_owner()
        raise RuntimeError("signal CPU projection yielded a second GPU boundary")


def _cpu_projection_boundary(function):
    """Keep the ordinary synchronous API; only the serialized owner opts out."""
    @wraps(function)
    def run(*args, _defer_cpu_projection=False, **kwargs):
        sources = ExitStack()
        quote = kwargs.get("_prefetched_quote")
        capsule = getattr(quote, "prepared_input", None)
        template = getattr(quote, "request_template", None)
        if (_defer_cpu_projection and isinstance(capsule, PreparedLiveInputCapsule)
                and isinstance(template, dict)
                and template.get("opening_model_reference_policy") == OPENING_PROVISIONAL_REFERENCE_POLICY):
            # Acquired only by the admitted GPU owner AFTER input preparation;
            # no queued GPU claimant or unresolved input producer holds it.
            # Retain exactly this accepted generation through its CPU publish.
            # Overlapping next-mode readers may share the OS-fenced member
            # scan, while external sentinels still receive fresh checks.
            sources.enter_context(live_tw_public_source_read_guard(
                template["parquet_root"], share_generation=True))
        try:
            iterator = function(*args, **kwargs)
            boundary = next(iterator)
        except StopIteration as complete:
            sources.close()
            return complete.value
        except BaseException:
            sources.close()
            raise
        if boundary != "cpu_projection_ready_v1":
            iterator.close()
            sources.close()
            raise RuntimeError("invalid signal CPU projection boundary")
        projection = LiveSignalProjection(iterator, source_lease=sources)
        return projection if _defer_cpu_projection else projection.finish()
    return run


def _materialize_live_output_cpu(value):
    """Detach every output/aux before another mode can own the GPU runtime.

    Preserve dtype, ordered containers and scalar metadata. No rounding,
    dropped aux, reduced symbol axis, or reuse of a mutable GPU buffer.
    """
    if isinstance(value, torch.Tensor):
        return value.detach().to(device="cpu", copy=True)
    if isinstance(value, dict):
        return {key: _materialize_live_output_cpu(item) for key, item in value.items()}
    if isinstance(value, tuple):
        items = [_materialize_live_output_cpu(item) for item in value]
        return type(value)(*items) if hasattr(value, "_fields") else tuple(items)
    if isinstance(value, list):
        return [_materialize_live_output_cpu(item) for item in value]
    if value is None or type(value) in (str, int, float, bool):
        return value
    raise TypeError(f"unsupported live output at CPU boundary: {type(value).__name__}")


def finalize_live_signal_artifacts(result: LiveSignalResult) -> None:
    """Finish a published signal once; failures remain incomplete and retryable.

    The scheduler owns the result until completion. This does not run inference
    or emit another execution pointer/signal, and needs no model-runtime lock.
    """
    complete = result._complete_artifacts
    if complete is not None:
        complete()
        result._complete_artifacts = None


def _complete_latest_signal_pointer(path: Path, pointer: dict[str, Any]) -> bool:
    """Do not resurrect an unpublished signal or roll back a newer publication."""
    from stockagent.live.signal_artifacts import signal_publication_lease
    with signal_publication_lease(path.parent):
        try:
            current = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return False
        if current.get("signal_id") != pointer["signal_id"]:
            return False
        _atomic_write_json(path, {**pointer, "artifact_complete": True})
        return True


def _publish_signal_pointer(root: Path, summary: dict[str, Any], pointer: dict[str, Any],
                            timings: dict[str, Any] | None = None) -> Path:
    from stockagent.live.signal_artifacts import (OpeningSignalParentChanged,
        signal_publication_pointer, signal_publication_lease)
    path = root / signal_publication_pointer(summary)
    requested = time.perf_counter()
    # flock is held by an independent open descriptor for this root; it
    # serializes threads AND processes for this head, not all seven modes.
    with signal_publication_lease(root):
        if timings is not None:
            timings["head_lease_wait_ms"] = round((time.perf_counter() - requested) * 1000, 3)
        revision = summary.get("opening_signal_revision")
        versioned = (path.name == "latest_signal.json" and summary.get("execution_mode") == "tw_day_trade"
                     and summary.get("execution_preview_only") is True and
                     str(summary.get("market") or "").startswith("tw_day_trade") and
                     all(pointer.get(field) for field in ("market","signal_id","summary_path","execution_weights_path",
                                                          "artifact_published_at")) and summary.get("asof_date"))
        current = None
        if path.name == "latest_signal.json" and isinstance(revision, dict) and revision.get("parent_signal_id"):
            # The CPU projection may finish after a different publisher has
            # advanced this mode. Keep its private artifact but never move
            # the execution head back or fork an existing paper cohort.
            try:
                current = json.loads(path.read_text(encoding="utf-8"))
            except FileNotFoundError as exc:
                raise OpeningSignalParentChanged("opening execution head disappeared") from exc
            if (not isinstance(current, dict) or current.get("market") != pointer["market"]
                    or current.get("signal_id") != revision["parent_signal_id"]):
                raise OpeningSignalParentChanged("new opening head no longer matches the admitted parent")
        if versioned:
            from .tw_signal_versions import publication_receipt, recover_committed_opening
            # Preserve the previous native head before it can be replaced. This
            # only writes if the post-commit index was interrupted last time.
            if current is None:
                try:
                    current = json.loads(path.read_bytes())
                except (OSError, ValueError, TypeError):
                    pass
            try:
                if isinstance(current, dict) and "publication_version" in current:
                    recover_committed_opening(Path(__file__).resolve().parents[2], root, current)
            except (OSError, TypeError, KeyError, ValueError):
                import logging
                logging.getLogger(__name__).exception("previous opening version index recovery deferred: market=%s",
                                                       summary.get("market"))
            pointer["publication_clock_at"] = datetime.now(timezone.utc).isoformat(timespec="microseconds")
            try:
                pointer["publication_version"] = publication_receipt(
                    summary, Path(pointer["summary_path"]), "opening", pointer)
            except (OSError, TypeError, KeyError, ValueError):
                import logging
                logging.getLogger(__name__).exception("opening version identity unavailable: market=%s",
                                                       summary.get("market"))
        _atomic_write_json(path, pointer, timings=timings)
    return path


@dataclass(frozen=True, slots=True)
class PreparedLiveInputCapsule:
    """Accepted panel attachment, not a claim that every upstream source is ready.

    Only exact fresh source/config/checkpoint/axis fences permit reuse. No OS
    lease survives preparation or waits for GPU admission/provider I/O.
    """
    panel: PanelData = field(repr=False, compare=False)
    configuration: str
    checkpoint_key: str
    panel_end_date: str | None
    axes: str
    epoch: int
    base_cache_key: str
    panel_kwargs: dict[str, Any] = field(repr=False, compare=False)
    tail_rows: int
    factorized_members: str | None
    observation: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)


_LIVE_PREPARED_INPUTS: OrderedDict[tuple, PreparedLiveInputCapsule] = OrderedDict()


def _prepared_input_key(config_path, checkpoint_key, panel_end_date):
    return str(Path(config_path).resolve()), checkpoint_key, panel_end_date


def _remember_prepared_live_input(panel, *, config, config_path, checkpoint_key,
                                  panel_end_date, observation, source_spec):
    """Called only after canonical panel AND model-contract acceptance."""
    from stockagent.live.completed_inference_cache import configuration_identity

    if source_spec is None:
        return None
    capsule = PreparedLiveInputCapsule(panel=panel, configuration=configuration_identity(config),
        checkpoint_key=checkpoint_key, panel_end_date=panel_end_date,
        axes=_live_input_axes(panel), epoch=live_panel_cache_epoch(),
        base_cache_key=observation["base_cache_key"], panel_kwargs=source_spec[0],
        tail_rows=source_spec[1], factorized_members=observation.get("factorized_members_fingerprint"),
        observation=deepcopy(observation))
    if _reuse_prepared_live_input(capsule, config=config, checkpoint_key=checkpoint_key,
                                  panel_end_date=panel_end_date) is None:
        raise RuntimeError("live input generation changed during capsule preparation; retry")
    key = _prepared_input_key(config_path, checkpoint_key, panel_end_date)
    with _LIVE_PANEL_CACHE_LOCK:
        _LIVE_PREPARED_INPUTS[key] = capsule
        _LIVE_PREPARED_INPUTS.move_to_end(key)
        while len(_LIVE_PREPARED_INPUTS) > _LIVE_MODEL_INPUT_CACHE_MAX_ENTRIES:
            _LIVE_PREPARED_INPUTS.popitem(last=False)
    return capsule


def _live_input_axes(panel):
    digest = hashlib.sha256()
    for axis in (panel.symbols, panel.feature_names):
        # JSON framing preserves empty names and embedded separators too.
        digest.update(json.dumps(list(axis), ensure_ascii=False, separators=(",", ":")).encode())
        digest.update(b"\0")
    dates = np.asarray(panel.dates)
    digest.update(str((dates.dtype, dates.shape)).encode())
    digest.update(dates.tobytes())
    return digest.hexdigest()


def _reuse_prepared_live_input(capsule, *, config, checkpoint_key, panel_end_date):
    from stockagent.live.completed_inference_cache import configuration_identity

    if not isinstance(capsule, PreparedLiveInputCapsule):
        return None
    if (capsule.configuration != configuration_identity(config)
            or capsule.checkpoint_key != checkpoint_key
            or capsule.panel_end_date != panel_end_date
            or capsule.epoch != live_panel_cache_epoch()
            or capsule.axes != _live_input_axes(capsule.panel)):
        return None
    with live_tw_public_source_read_guard(config.data.parquet_root, share_generation=True) as generation:
        current_key = _live_panel_cache_key(config, live_tail_rows=capsule.tail_rows,
            panel_kwargs=capsule.panel_kwargs, source_read_generation=generation)
        if current_key != capsule.base_cache_key:
            return None
        members = (hashlib.sha256(repr(_factorized_member_signatures(
            Path(config.data.factorized_feature_manifest).resolve(strict=True))).encode()).hexdigest()
            if config.data.factorized_feature_manifest else None)
        if members != capsule.factorized_members:
            return None
        return capsule.panel


@dataclass(frozen=True, slots=True)
class PrefetchedLiveQuote:
    request_key: str
    snapshot: PriceSnapshot
    workflow_started: float
    workflow_started_utc: datetime
    quote_started: float
    quote_finished: float
    requested_at_utc: datetime
    received_at_utc: datetime
    preparation_queue_ms: float | None = None
    request_template: dict[str, Any] | None = field(default=None, repr=False, compare=False)
    cache_only_refresh_ms: float | None = None
    input_cache_observation: dict[str, Any] | None = field(default=None, repr=False, compare=False)
    prepared_input: PreparedLiveInputCapsule | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class DenseOpeningWindow:
    """Immutable normalized base plus one new opening-gap column, not new facts."""
    base: np.ndarray
    column: int
    values: np.ndarray
    transport_stats: dict[str, Any] = field(default_factory=dict, compare=False)

    @property
    def shape(self):
        return self.base.shape

    def materialize(self):
        value = self.base.copy()
        value[-1, :, self.column] = self.values
        return value

    def last_row(self):
        """Own only the current S-by-F row for the unchanged feature report."""
        value = self.base[-1].copy()
        value[:, self.column] = self.values
        return value


_LIVE_QUOTE_INFLIGHT: dict[str, Future[PrefetchedLiveQuote]] = {}
_LIVE_QUOTE_INFLIGHT_LOCK = threading.Lock()
# Unbounded in production. Frozen benchmarks can inject a CPU-only guard;
# source calls, quorum waits and provider workers never hold that guard.
# The two-slot experiment did not establish a stable full-flow/tail benefit.
_LIVE_QUOTE_PREPARATION_SLOTS = nullcontext()


LIVE_SIGNAL_WEIGHTS_NAME = "live_signal_weights.parquet"
ProgressCallback = Callable[[dict[str, Any]], None]


def load_config(path, *, source_signatures=None):
    """Keep the canonical loader ABI for source-bound preopen preparation."""
    return (_load_config_uncached(path, source_signatures=source_signatures)
            if source_signatures is not None else _load_config_cached(path))


_LIVE_PANEL_CACHE_MAX_ENTRIES = 3
_LIVE_PANEL_CACHE: OrderedDict[str, PanelData] = OrderedDict()
_LIVE_PANEL_CACHE_LOCK = threading.Lock()
_LIVE_PANEL_CACHE_EPOCH = 0


@dataclass
class _LivePanelBuild:
    future: Future = field(default_factory=Future)
    progress: tuple[str, int, int] | None = None


_LIVE_PANEL_BUILDS: dict[tuple, _LivePanelBuild] = {}
_LIVE_CHECKPOINT_CACHE_MAX_ENTRIES = 8
_LIVE_CHECKPOINT_CACHE: OrderedDict[str, dict[str, Any]] = OrderedDict()
_LIVE_CHECKPOINT_CACHE_LOCK = threading.Lock()
_LIVE_MODEL_CACHE_MAX_ENTRIES = 8
_LIVE_MODEL_CACHE: OrderedDict[str, torch.nn.Module] = OrderedDict()
_LIVE_MODEL_CACHE_LOCK = threading.Lock()
# Invalidation drops Tensor references, not necessarily allocator reservations.
# Keep the obligation until the serialized idle owner has flushed them once.
_LIVE_CUDA_CACHE_RELEASE_PENDING = False
_LIVE_MODEL_INPUT_CACHE_MAX_ENTRIES = 8
_LIVE_MODEL_INPUT_CACHE_MAX_BYTES = 6 * 1024**3
_LIVE_MODEL_INPUT_CACHE: OrderedDict[
    str, tuple[weakref.ReferenceType[np.ndarray], np.ndarray]
] = OrderedDict()
# Normalized windows share the panel single-flight/eviction owner. Separate
# locks let simultaneous cold callers allocate the same multi-GiB window.
_LIVE_MODEL_INPUT_CACHE_LOCK = _LIVE_PANEL_CACHE_LOCK
_LIVE_DENSE_DEVICE_CACHE: OrderedDict[tuple, tuple] = OrderedDict()
_LIVE_DENSE_DEVICE_CACHE_LOCK = threading.Lock()
_LIVE_DENSE_DEVICE_CACHE_MAX_BYTES = 1024**3
OPENING_LAST_TRADE_REFERENCE_CONTRACT = "last_real_completed_trade_no_first_print_model_only_v2"
_LIVE_LAST_TRADE_REFERENCE_CACHE: OrderedDict = OrderedDict()
_LIVE_SESSION_RULE_SOURCE_CACHE: OrderedDict = OrderedDict()
_LIVE_ALIGNED_PANEL_CACHE: OrderedDict[
    tuple[int, str], tuple[PanelData, PanelData]
] = OrderedDict()
# Small, immutable expected manifests only. No panel, model, checkpoint or GPU
# buffer is pinned here. Financial validation still runs for every request.
_LIVE_CHECKPOINT_MANIFEST_CACHE: OrderedDict[tuple, bytes] = OrderedDict()
_LIVE_CHECKPOINT_MANIFEST_CACHE_MAX_BYTES = 16 * 1024**2
_LIVE_FACTORIZED_PANEL_CACHE: OrderedDict[tuple, tuple] = OrderedDict()
_LIVE_RAW_TAIL_SOURCE_CACHE: Any = None
_LIVE_RAW_TAIL_SOURCE_CACHE_LOCK = threading.Lock()
_LIVE_RAW_TAIL_SOURCE_CACHE_MAX_BYTES = 64 * 1024**2
_LIVE_COMPLETED_SOURCE_IDENTITIES: dict[str, str] = {}


def completed_panel_source_fingerprint(
    config_path: str | Path, *, rule_data_dir: str | Path | None = None,
) -> str:
    """Fence persisted close signals to the current canonical source generation."""
    config = load_config(config_path)
    with live_tw_public_source_read_guard(config.data.parquet_root):
        return _completed_panel_identity(config, rule_data_dir=rule_data_dir)


def _completed_panel_identity(config: ExperimentConfig, *, rule_data_dir=None) -> str:
    from stockagent.live.completed_inference_cache import (
        configuration_identity, identity_digest, source_fingerprint,
    )
    return identity_digest({"source": source_fingerprint(config, rule_data_dir=rule_data_dir),
        "configuration": configuration_identity(config), "code": loaded_implementation_identity(),
        "torch": str(torch.__version__), "numpy": np.__version__})


def _observe_completed_panel_identity(config_path: str | Path, fingerprint: str) -> bool:
    """Invalidate changed known sources, not another mode's first observation.

    Each panel/attachment already has its own complete source-bound key. The
    first completed-session read for a different configuration therefore must
    not evict the panels and device inputs prepared by earlier modes. A changed
    identity for an observed configuration retains the global invalidation and
    warmup epoch fence; final completed-source validation is also unchanged.
    """
    source_key = str(Path(config_path).resolve())
    with _LIVE_PANEL_CACHE_LOCK:
        previous = _LIVE_COMPLETED_SOURCE_IDENTITIES.get(source_key)
        _LIVE_COMPLETED_SOURCE_IDENTITIES[source_key] = fingerprint
    changed = previous is not None and previous != fingerprint
    if changed:
        clear_live_panel_memory_cache()
    return changed


def _env_enabled(name: str, default: bool = True) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return bool(default)
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _live_panel_load_workers(configured_workers: int) -> int:
    """Bound small-file live I/O concurrency to the CPUs visible to this process.

    Training configurations describe the machines on which they were measured
    and can legitimately request dozens of panel workers.  A Discord process
    can run on a much smaller host, where that same value only adds scheduler,
    decompression, and filesystem contention.  Keep an explicit low value, and
    otherwise cap live-tail reads at half of the available logical CPUs.  The
    environment override is an operational tuning knob and does not alter the
    model or panel cache contract.
    """

    configured = max(0, int(configured_workers))
    if configured <= 1:
        return configured
    raw_cap = str(os.getenv("STOCKAGENT_LIVE_PANEL_LOAD_WORKERS", "")).strip()
    try:
        override = int(raw_cap) if raw_cap else 0
    except ValueError:
        override = 0
    available_cpus = max(1, int(os.cpu_count() or 1))
    live_cap = override if override > 0 else max(1, available_cpus // 2)
    return min(configured, live_cap)


def _live_raw_tail_source_cache():
    """Lazily share verified original rows across policy-specific live panels.

    No import/I/O/GPU work while idle. Operational capacity is not a model or
    panel semantic setting, so the callback stays outside cache-key kwargs.
    """
    global _LIVE_RAW_TAIL_SOURCE_CACHE
    raw = os.getenv("STOCKAGENT_LIVE_RAW_TAIL_CACHE_BYTES", str(_LIVE_RAW_TAIL_SOURCE_CACHE_MAX_BYTES))
    try:
        capacity = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("raw tail cache capacity must be an integer byte count") from exc
    if not 0 <= capacity <= _LIVE_RAW_TAIL_SOURCE_CACHE_MAX_BYTES:
        raise ValueError("raw tail cache capacity must be between 0 and 64 MiB")
    with _LIVE_RAW_TAIL_SOURCE_CACHE_LOCK:
        cache = _LIVE_RAW_TAIL_SOURCE_CACHE
        if cache is None or cache.max_bytes != capacity:
            from downloader.live_tail_source_cache import LiveTailSourceCache
            if cache is not None:
                cache.clear()
            _LIVE_RAW_TAIL_SOURCE_CACHE = LiveTailSourceCache(max_bytes=capacity)
        return _LIVE_RAW_TAIL_SOURCE_CACHE


def live_panel_cache_epoch() -> int:
    """Return the process-local invalidation generation for warmup receipts.

    This proves only that a global clear has not happened since warmup; it is
    not a proof that an individual LRU entry or upstream source still exists.
    """
    with _LIVE_PANEL_CACHE_LOCK:
        return _LIVE_PANEL_CACHE_EPOCH


def clear_live_panel_memory_cache() -> None:
    global _LIVE_PANEL_CACHE_EPOCH, _LIVE_CUDA_CACHE_RELEASE_PENDING
    from stockagent.data.factorized_panel import FactorizedDateView
    with _LIVE_PANEL_CACHE_LOCK:
        _LIVE_PREPARED_INPUTS.clear()
        had_factorized_device_inputs = False
        for entry in _LIVE_FACTORIZED_PANEL_CACHE.values():
            # Attachment entries retain (base owner, attached view), unlike
            # the plain panel cache. Idle eviction must retire the attached
            # packet owner before dropping either reference.
            panel = entry[1] if isinstance(entry, tuple) and len(entry) == 2 else entry
            features = getattr(panel, "features", None)
            source = features.source if isinstance(features, FactorizedDateView) else features
            cache = getattr(source, "_cache", None)
            if cache is not None:
                had_factorized_device_inputs |= cache.retire_live_device_packets()
        _LIVE_PANEL_CACHE_EPOCH += 1
        _LIVE_PANEL_CACHE.clear()
        _LIVE_FACTORIZED_PANEL_CACHE.clear()
        _LIVE_ALIGNED_PANEL_CACHE.clear()
        _LIVE_CHECKPOINT_MANIFEST_CACHE.clear()
        _LIVE_SESSION_RULE_SOURCE_CACHE.clear()
    with _LIVE_MODEL_INPUT_CACHE_LOCK:
        _LIVE_MODEL_INPUT_CACHE.clear()
        _LIVE_LAST_TRADE_REFERENCE_CACHE.clear()
    with _LIVE_DENSE_DEVICE_CACHE_LOCK:
        had_device_inputs = bool(_LIVE_DENSE_DEVICE_CACHE)
        _LIVE_DENSE_DEVICE_CACHE.clear()
    if had_device_inputs or had_factorized_device_inputs:
        with _LIVE_MODEL_CACHE_LOCK:
            _LIVE_CUDA_CACHE_RELEASE_PENDING = True
    with _LIVE_RAW_TAIL_SOURCE_CACHE_LOCK:
        if _LIVE_RAW_TAIL_SOURCE_CACHE is not None:
            # Increment its epoch too: an in-flight decode may return to its
            # caller but cannot repopulate buffers released by idle eviction.
            _LIVE_RAW_TAIL_SOURCE_CACHE.clear()


def clear_live_inference_memory_cache() -> None:
    """Clear panel, checkpoint, and GPU-model caches after a deployment change."""

    global _LIVE_CUDA_CACHE_RELEASE_PENDING
    from stockagent.config import clear_config_snapshot_cache

    clear_config_snapshot_cache()
    clear_live_panel_memory_cache()
    with _LIVE_CHECKPOINT_CACHE_LOCK:
        _LIVE_CHECKPOINT_CACHE.clear()
    with _LIVE_MODEL_CACHE_LOCK:
        _LIVE_CUDA_CACHE_RELEASE_PENDING |= bool(_LIVE_MODEL_CACHE)
        _LIVE_MODEL_CACHE.clear()


def _live_inference_cpu_cache_retained() -> bool:
    """Inspect existing references only; never allocate a cache or probe CUDA."""
    with _LIVE_PANEL_CACHE_LOCK:
        if (_LIVE_PANEL_CACHE
                or _LIVE_FACTORIZED_PANEL_CACHE or _LIVE_ALIGNED_PANEL_CACHE
                or _LIVE_CHECKPOINT_MANIFEST_CACHE):
            return True
    with _LIVE_CHECKPOINT_CACHE_LOCK:
        if _LIVE_CHECKPOINT_CACHE:
            return True
    with _LIVE_MODEL_INPUT_CACHE_LOCK:
        if _LIVE_MODEL_INPUT_CACHE:
            return True
    with _LIVE_DENSE_DEVICE_CACHE_LOCK:
        if _LIVE_DENSE_DEVICE_CACHE:
            return True
    with _LIVE_RAW_TAIL_SOURCE_CACHE_LOCK:
        return (_LIVE_RAW_TAIL_SOURCE_CACHE is not None
                and bool(_LIVE_RAW_TAIL_SOURCE_CACHE.stats()["entries"]))


def live_cuda_allocator_observation() -> dict[str, Any]:
    """Observe this process's PyTorch allocator without initializing CUDA.

    These counters exclude non-PyTorch and other-process allocations. Cache
    count is opportunistic so the heartbeat never waits for a model build.
    """
    observation: dict[str, Any] = {
        "status": "uninitialized", "device": None, "allocated_bytes": None,
        "reserved_bytes": None, "model_cache_entries": None,
    }
    if _LIVE_MODEL_CACHE_LOCK.acquire(blocking=False):
        try:
            observation["model_cache_entries"] = len(_LIVE_MODEL_CACHE)
        finally:
            _LIVE_MODEL_CACHE_LOCK.release()
    try:
        if torch.cuda.is_initialized():
            device = torch.cuda.current_device()
            stats = torch.cuda.memory_stats(device)
            observation.update(status="available", device=device,
                allocated_bytes=stats.get("allocated_bytes.all.current"),
                reserved_bytes=stats.get("reserved_bytes.all.current"))
    except Exception as exc:
        # Observability is never a trading-signal or service-liveness gate.
        observation.update(status="unavailable", error_type=type(exc).__name__)
    return observation


def release_idle_live_cuda_cache() -> bool:
    """Release retained inference models after the caller has excluded live work.

    Clearing a model reference alone leaves PyTorch's allocator reservation in
    VRAM.  This is intentionally separate from normal cache invalidation: the
    caller must gate it to off-hours and serialize against model inference.
    """

    global _LIVE_CUDA_CACHE_RELEASE_PENDING

    with _LIVE_MODEL_CACHE_LOCK:
        has_models = bool(_LIVE_MODEL_CACHE)
        cuda_release_pending = has_models or _LIVE_CUDA_CACHE_RELEASE_PENDING
    if not cuda_release_pending and not _live_inference_cpu_cache_retained():
        return False
    clear_live_inference_memory_cache()
    import gc

    gc.collect()
    with _LIVE_MODEL_CACHE_LOCK:
        # Clearing input/panel caches above may create a CUDA obligation even
        # when the initial model cache was empty. Claim it before flushing so
        # a concurrent later invalidation can leave a new obligation pending.
        cuda_release_pending |= _LIVE_CUDA_CACHE_RELEASE_PENDING
        _LIVE_CUDA_CACHE_RELEASE_PENDING = False
    try:
        if cuda_release_pending and torch.cuda.is_initialized():
            # cuBLAS owns allocations outside Python Tensor references. The
            # documented clear hook releases them without changing GEMM workspace
            # size, precision or kernel policy. Only the serialized idle owner may
            # call this; ordinary live invalidation keeps its warm workspaces.
            torch.cuda.synchronize()
            clear_workspaces = getattr(torch._C, "_cuda_clearCublasWorkspaces", None)
            if clear_workspaces is not None:
                clear_workspaces()
            torch.cuda.empty_cache()
            # The device allocator above does not return page-locked host buffers.
            # The public API exists in our verified runtime; older runtimes retain
            # their existing behavior rather than invoking an unguarded private API.
            empty_host_cache = getattr(getattr(torch, "accelerator", None), "empty_host_cache", None)
            if empty_host_cache is not None:
                empty_host_cache()
    except BaseException:
        if cuda_release_pending:
            # Failed work remains retryable, including after cache references
            # have already been dropped. Do not discard a concurrent request.
            with _LIVE_MODEL_CACHE_LOCK:
                _LIVE_CUDA_CACHE_RELEASE_PENDING = True
        raise
    return True


def _checkpoint_cache_key(path: Path) -> str:
    stat = path.stat()
    return f"{path.resolve()}:{stat.st_size}:{stat.st_mtime_ns}:{stat.st_ctime_ns}"


def _cached_checkpoint(path: Path) -> tuple[dict[str, Any], str, bool]:
    key = _checkpoint_cache_key(path)
    with _LIVE_CHECKPOINT_CACHE_LOCK:
        payload = _LIVE_CHECKPOINT_CACHE.get(key)
        if payload is not None:
            _LIVE_CHECKPOINT_CACHE.move_to_end(key)
            return payload, key, True
    payload = load_checkpoint(path)
    with _LIVE_CHECKPOINT_CACHE_LOCK:
        _LIVE_CHECKPOINT_CACHE[key] = payload
        _LIVE_CHECKPOINT_CACHE.move_to_end(key)
        while len(_LIVE_CHECKPOINT_CACHE) > _LIVE_CHECKPOINT_CACHE_MAX_ENTRIES:
            _LIVE_CHECKPOINT_CACHE.popitem(last=False)
    return payload, key, False


def _cached_aligned_panel(
    panel: PanelData,
    *,
    checkpoint_key: str,
    checkpoint_payload: dict[str, Any],
    state_dict: dict[str, Any],
    fold_dir: Path,
    context: str,
    progress_callback: Callable[[str, int, int], None] | None = None,
) -> tuple[PanelData, bool]:
    """Retain the exact alignment of an immutable cached panel/checkpoint pair.

    Holding the source object proves identity even after CPython reuses an id.
    Legacy checkpoints still resolve their mutable weight-table universe on
    every call. Manifest validation remains outside this cache on every call.
    """

    symbols = checkpoint_manifest_symbols(checkpoint_payload)
    key = (id(panel), checkpoint_key)
    def build(progress):
        progress("checkpoint_alignment", 0, 1)
        aligned = align_panel_to_checkpoint_universe(
            panel, fold_dir, state_dict,
            checkpoint_symbols=symbols, context=context, allow_missing_masked=True,
        )
        progress("checkpoint_alignment", 1, 1)
        return (panel, aligned), False, "aligned"

    if symbols is None:
        # Legacy weight-table membership is mutable, not a reusable identity.
        return build(lambda *_: None)[0][1], False
    cached, hit, _tier = _shared_live_panel_build(
        key, build, progress_callback, cache=_LIVE_ALIGNED_PANEL_CACHE,
        max_entries=_LIVE_MODEL_INPUT_CACHE_MAX_ENTRIES,
    )
    return cached[1], hit


def _cached_inference_checkpoint_manifest(
    panel: PanelData,
    config: ExperimentConfig,
    *,
    checkpoint: dict[str, Any],
) -> tuple[dict[str, Any], bool]:
    """Reuse complete schema-4 expected semantics, never a validation result.

    The admitted TW/FinancialTransformer builder consumes configuration,
    ordered symbol/feature axes and process environment, not current quotes or
    training-array values. Legacy schemas and other products retain the full
    canonical builder. Hash every consumed axis on each call: object id, TTL
    and a previous source receipt are not semantic identities. Source leases,
    feature admission and checkpoint generation checks remain with their
    existing owners. This cache holds bytes so no caller can mutate a later
    request's expected contract. The checkpoint is validated again by callers.
    """
    from stockagent.live.completed_inference_cache import configuration_identity

    manifest = checkpoint.get("experiment_manifest")
    admitted = (
        isinstance(manifest, dict)
        and type(manifest.get("schema_version")) is int
        and manifest["schema_version"] == 4
        and config.trading.execution_mode == "tw_day_trade"
        and config.training.model_name == "financial_transformer"
    )
    if not admitted:
        return build_inference_checkpoint_manifest(panel, config, checkpoint=checkpoint), False
    # Retain conservative runtime invalidation, excluding only the canonical
    # quote-transport receipt root: the schema-4 model-scope builder never
    # consumes prices/receipts. Progressive/offline revisions change this path
    # without changing expected model semantics. Source/quote admission stays
    # with its own owner and every checkpoint is still validated below.
    # Only a digest is retained; environment values never enter telemetry.
    identity = (
        configuration_identity(config),
        tuple(str(value) for value in panel.symbols),
        tuple(str(value) for value in panel.feature_names),
        int(panel.num_symbols),
        tuple(sorted((name, value) for name, value in os.environ.items()
                     if name != "STOCKAGENT_TW_OPENING_SNAPSHOT_ROOT")),
    )
    # Offline comparisons legitimately replace the canonical builder. A weak
    # callable identity prevents a warm cache from hiding the control/oracle
    # path, without retaining its closure or permitting recycled object ids.
    try:
        builder_identity = weakref.ref(build_inference_checkpoint_manifest)
        hash(builder_identity)
    except TypeError:
        return build_inference_checkpoint_manifest(panel, config, checkpoint=checkpoint), False
    key = (builder_identity, hashlib.sha256(repr(identity).encode("utf-8")).hexdigest())

    def build(_progress):
        expected = build_inference_checkpoint_manifest(panel, config, checkpoint=checkpoint)
        encoded = json.dumps(expected, ensure_ascii=False, separators=(",", ":"),
                             allow_nan=False).encode("utf-8")
        return encoded, False, "built"

    encoded, hit, _tier = _shared_live_panel_build(
        key, build, cache=_LIVE_CHECKPOINT_MANIFEST_CACHE,
        max_entries=_LIVE_MODEL_INPUT_CACHE_MAX_ENTRIES,
        cache_byte_budget=_LIVE_CHECKPOINT_MANIFEST_CACHE_MAX_BYTES,
    )
    return json.loads(encoded), hit


def _model_cache_key(
    *,
    checkpoint_key: str,
    runtime_device: torch.device,
    panel: PanelData,
    lookback: int,
    config: ExperimentConfig | None = None,
) -> str:
    digest = hashlib.sha256()
    digest.update(checkpoint_key.encode("utf-8"))
    digest.update(str(runtime_device).encode("utf-8"))
    digest.update(str(int(lookback)).encode("ascii"))
    digest.update("\0".join(panel.feature_names).encode("utf-8"))
    digest.update("\0".join(panel.symbols).encode("utf-8"))
    if config is not None:
        from stockagent.live.completed_inference_cache import configuration_identity
        digest.update(configuration_identity(config).encode())
    return digest.hexdigest()


def _cached_live_model(
    *,
    config: ExperimentConfig,
    checkpoint_key: str,
    state_dict: dict[str, Any],
    panel: PanelData,
    runtime_device: torch.device,
) -> tuple[torch.nn.Module, bool]:
    loaded_implementation_identity()
    key = _model_cache_key(
        checkpoint_key=checkpoint_key,
        runtime_device=runtime_device,
        panel=panel,
        lookback=config.training.lookback,
        config=config,
    )
    with _LIVE_MODEL_CACHE_LOCK:
        cached = _LIVE_MODEL_CACHE.get(key)
        if cached is not None:
            _LIVE_MODEL_CACHE.move_to_end(key)
            return cached, True
        model = build_model(
            config=config,
            lookback=config.training.lookback,
            num_features=len(panel.feature_names),
            num_symbols=panel.num_symbols,
            feature_names=panel.feature_names,
            temporal_basis_overrides=(
                temporal_basis_overrides_from_state_dict(state_dict)
            ),
        ).to(runtime_device)
        load_model_state_dict(
            model,
            state_dict,
            strict_no_fallback=bool(config.training.strict_no_fallback),
        )
        model.eval()
        _LIVE_MODEL_CACHE[key] = model
        _LIVE_MODEL_CACHE.move_to_end(key)
        while len(_LIVE_MODEL_CACHE) > _LIVE_MODEL_CACHE_MAX_ENTRIES:
            _LIVE_MODEL_CACHE.popitem(last=False)
        return model, False


def _hash_panel_source_members(digest, members) -> str:
    for path, generation in members:
        digest.update(str(path).encode("utf-8"))
        if generation is None:
            digest.update(b":missing")
            continue
        digest.update(repr(generation).encode("ascii"))
    return digest.hexdigest()


def _live_panel_cache_key(
    config: ExperimentConfig,
    *,
    live_tail_rows: int,
    panel_kwargs: dict[str, Any],
    source_read_generation=None,
) -> str:
    from stockagent.data import partitioned_parquet
    from stockagent.live.completed_inference_cache import _parquet_source_generations

    digest = hashlib.sha256()
    root = Path(config.data.parquet_root).resolve()
    digest.update(str(root).encode("utf-8"))
    digest.update(str(int(live_tail_rows)).encode("ascii"))
    # Worker count changes only throughput. The configured start boundary is
    # applied canonically after loading the shared unsliced live tail, so two
    # otherwise identical modes do not rebuild the same recent dates.
    semantic_panel_kwargs = {
        key: value
        for key, value in panel_kwargs.items()
        if key not in {"panel_load_workers", "panel_start_date", "panel_cache_root"}
    }
    digest.update(repr(sorted(semantic_panel_kwargs.items())).encode("utf-8"))
    # Directory mtimes cannot detect an in-place repair, nor a replacement
    # inside an immutable partition namespace. Enumerate consumed members;
    # do not invalidate a correct panel for unrelated status-file churn.
    sentinel_paths = [root / "symbols.csv"]
    external_path = panel_kwargs.get("external_feature_path")
    if external_path:
        resolved_external = Path(str(external_path))
        logical = partitioned_parquet.logical_origin(resolved_external)
        sentinel_paths.extend(
            [
                resolved_external,
                logical.with_suffix(".summary.json"),
            ]
        )
        for directory in (logical.parent, logical.parent.parent):
            sentinel_paths.extend(
                [
                    directory / "tw_corporate_action_reference.parquet",
                    directory / "tw_corporate_action_reference.summary.json",
                    directory / "tw_corporate_action_entitlements.parquet",
                    directory / "tw_corporate_action_entitlements.summary.json",
                ]
            )
    if source_read_generation is None:
        return _hash_panel_source_members(digest, _parquet_source_generations(
            sentinel_paths, feature_roots=(root, root / "_hot_tail")))
    # Share only work covered by this exact OS read transaction. External
    # sentinels still receive the same fresh per-call generation checks.
    features = source_read_generation.get(
        ("stock_feature_generations_v1", str(root)),
        lambda: tuple(_parquet_source_generations(
            (), feature_roots=(root, root / "_hot_tail"))),
    )
    sentinels = tuple(_parquet_source_generations(sentinel_paths))

    def finish():
        generations = dict(features)
        generations.update(sentinels)
        return _hash_panel_source_members(digest, sorted(generations.items()))

    # Same digest bytes as before: avoid sorting/serializing the entire
    # symbol generation separately for each mode with the same panel ABI.
    return source_read_generation.get(
        ("live_panel_source_digest_v1", digest.digest(), sentinels), finish)


def _live_panel_disk_backend_key(
    config: ExperimentConfig,
    *,
    live_tail_rows: int,
    panel_kwargs: dict[str, Any],
) -> str:
    """Identify panel semantics independently from the changing source day."""

    semantic_panel_kwargs = {
        key: value
        for key, value in panel_kwargs.items()
        if key not in {"panel_load_workers", "panel_start_date", "panel_cache_root"}
    }
    payload = {
        "schema_version": 1,
        "parquet_root": str(Path(config.data.parquet_root).resolve()),
        "live_tail_rows": int(live_tail_rows),
        "panel_kwargs": sorted(semantic_panel_kwargs.items()),
    }
    digest = hashlib.sha256(
        repr(payload).encode("utf-8")
    ).hexdigest()
    # Old tail panels could put a symbol's next *available* session's open on
    # an earlier row. Only gap-consuming models need their cached base rebuilt;
    # other services keep their existing cache and startup characteristics.
    includes = panel_kwargs.get("feature_include") or ()
    excludes = panel_kwargs.get("feature_exclude") or ()
    version = ("live-tail-v2-aligned-gap" if DAY_TRADE_OPEN_GAP_FEATURE in includes
               and DAY_TRADE_OPEN_GAP_FEATURE not in excludes else "live-tail-v1")
    return f"{version}:{digest}"


def _shared_live_panel_build(key, builder, progress_callback=None, *,
                             cache=None, max_entries=None, cache_byte_budget=None,
                             cache_size=len, cache_valid=None):
    """One immutable panel per source/feature revision, not one per requester.

    Joiners relay only actual builder milestones, never a periodic heartbeat.
    Failures fan out unchanged and are retryable on the next call. Eviction
    fences an old build from repopulating caches or attracting new callers.
    The caller still owns the canonical source read lease for the entire read.
    Base loading, factorized attachment and checkpoint alignment retain their
    separate LRU capacities but share this same failure/epoch/progress owner.
    """
    if cache is None:
        cache = _LIVE_PANEL_CACHE
    if max_entries is None:
        max_entries = _LIVE_PANEL_CACHE_MAX_ENTRIES
    def report(event):
        if progress_callback is not None:
            try:
                progress_callback(*event)
            except Exception:
                pass  # Observation cannot change a correct panel/result.

    with _LIVE_PANEL_CACHE_LOCK:
        cached = cache.get(key)
        if cached is not None and cache_valid is not None and not cache_valid(cached):
            cache.pop(key, None)
            cached = None
        if cached is not None:
            cache.move_to_end(key)
        flight_key = (_LIVE_PANEL_CACHE_EPOCH, id(cache), key)
        flight = _LIVE_PANEL_BUILDS.get(flight_key)
        owner = flight is None
        if cached is None and owner:
            flight = _LivePanelBuild()
            _LIVE_PANEL_BUILDS[flight_key] = flight
    if cached is not None:
        report(("memory_cache", 1, 1))
        return cached, True, "memory"
    if not owner:
        last_progress = None
        while True:
            with _LIVE_PANEL_CACHE_LOCK:
                event = flight.progress
            if event is not None and event != last_progress:
                report(event)
                last_progress = event
            if flight.future.done():
                panel, hit, tier = flight.future.result()
                return panel, hit, f"shared-{tier}"
            try:
                flight.future.result(timeout=0.05)
            except TimeoutError:
                if flight.future.done():
                    flight.future.result()  # Preserve a real builder TimeoutError.

    def progress(phase, done, total):
        event = (str(phase), int(done), int(total))
        with _LIVE_PANEL_CACHE_LOCK:
            flight.progress = event
        report(event)

    try:
        result = builder(progress)
        with _LIVE_PANEL_CACHE_LOCK:
            if (flight_key[0] == _LIVE_PANEL_CACHE_EPOCH
                    and (cache_byte_budget is None or cache_size(result[0]) <= cache_byte_budget)):
                cache[key] = result[0]
                cache.move_to_end(key)
                while (len(cache) > max_entries
                       or (cache_byte_budget is not None
                           and sum(map(cache_size, cache.values())) > cache_byte_budget)):
                    cache.popitem(last=False)
        flight.future.set_result(result)
        return result
    except BaseException as exc:
        flight.future.set_exception(exc)
        raise
    finally:
        with _LIVE_PANEL_CACHE_LOCK:
            if _LIVE_PANEL_BUILDS.get(flight_key) is flight:
                _LIVE_PANEL_BUILDS.pop(flight_key, None)


def _cached_normalized_model_window(
    panel: PanelData,
    *,
    panel_idx: int,
    lookback: int,
    factorized_stream: bool = False,
) -> np.ndarray | FactorizedLiveWindow:
    """Reuse the pre-open normalized base window; only the open-gap row changes."""

    # ``id(panel)`` alone is not a durable cache identity: an aligned panel is
    # short lived when an opening attempt fails, and CPython may reuse that id
    # for the next strategy. That previously returned a cached 24-feature GELU
    # window to a 99-feature model. Retain a weak identity proof for the actual
    # feature array and validate the complete tensor contract on every hit.
    key = f"{id(panel.features)}:{int(panel_idx)}:{int(lookback)}"
    expected_shape = (
        int(lookback),
        int(panel.num_symbols),
        len(panel.feature_names),
    )
    if (factorized_stream and getattr(panel.features, "_stockagent_factorized_features", False)
            and os.environ.get("STOCKAGENT_LIVE_FACTORIZED_STREAM", "1") != "0"):
        from stockagent.data.factorized_panel import FactorizedLiveWindow
        return FactorizedLiveWindow(panel.features, int(panel_idx)-int(lookback)+1,
                                    int(panel_idx)+1)
    def valid(entry):
        return entry[0]() is panel.features and tuple(entry[1].shape) == expected_shape

    def build(_report):
        with _LIVE_MODEL_INPUT_CACHE_LOCK:
            previous_entry = _LIVE_MODEL_INPUT_CACHE.get(
                f"{id(panel.features)}:{int(panel_idx)-1}:{int(lookback)}")
            previous = previous_entry[1] if previous_entry is not None and valid(previous_entry) else None
        value = _normalize_model_window(panel, panel_idx=int(panel_idx), lookback=int(lookback),
                                        expected_shape=expected_shape, previous=previous)
        return (weakref.ref(panel.features), value), False, "normalized"

    entry, _hit, _tier = _shared_live_panel_build(
        key, build, cache=_LIVE_MODEL_INPUT_CACHE,
        max_entries=_LIVE_MODEL_INPUT_CACHE_MAX_ENTRIES,
        cache_byte_budget=_LIVE_MODEL_INPUT_CACHE_MAX_BYTES,
        cache_size=lambda item: item[1].nbytes, cache_valid=valid,
    )
    return entry[1]


def _normalize_model_window(panel, *, panel_idx, lookback, expected_shape, previous=None):
    """One privately owned normalization; no source/model/quote identity changes."""
    start = int(panel_idx) - int(lookback) + 1
    if previous is not None and getattr(panel.features, "_stockagent_factorized_features", False):
        # Consecutive historical windows share lookback-1 immutable rows.
        # Preserve the previous buffer (opening-gap code may still hold it)
        # and decode/normalize only the genuinely new source row.
        value = np.empty(expected_shape, dtype=np.float32)
        value[:-1] = previous[1:]
        value[-1] = np.nan_to_num(panel.features[int(panel_idx)], nan=0.0,
                                  posinf=0.0, neginf=0.0).astype(np.float32, copy=False)
    elif getattr(panel.features, "_stockagent_factorized_features", False):
        # The factorized reader decodes a private dense slab. A 32-session
        # window can exceed 5 GiB: copying it and creating three full-size
        # nan_to_num masks crosses the service's memory.high and stalls the
        # owner. Sanitize bounded chunks of that owned allocation instead.
        # Never mutate a view into source/cache storage or change FP32 values.
        decoded = panel.features[start : int(panel_idx) + 1]
        value = np.asarray(decoded)
        if (value.dtype != np.float32 or not value.flags.owndata
                or not value.flags.writeable or not value.flags.c_contiguous):
            value = np.array(decoded, dtype=np.float32, order="C", copy=True)
        flat = value.reshape(-1)
        chunk_values = 1024 * 1024
        for offset in range(0, flat.size, chunk_values):
            np.nan_to_num(flat[offset : offset + chunk_values], copy=False,
                          nan=0.0, posinf=0.0, neginf=0.0)
    else:
        value = np.nan_to_num(
            panel.features[start : int(panel_idx) + 1],
            nan=0.0, posinf=0.0, neginf=0.0,
        ).astype(np.float32, copy=False)
    value = np.ascontiguousarray(value, dtype=np.float32)
    value.flags.writeable = False
    return value


def _factorized_live_stream_admitted(config: ExperimentConfig) -> bool:
    """Use owned transport only for the tested plain, full-width input ABI."""
    candle = config.training.financial_transformer
    return bool(config.data.factorized_feature_manifest
        and config.training.model_name == "financial_transformer"
        and candle.causal_feature_rms_normalization
        and candle.causal_feature_compression == "none"
        and not candle.causal_feature_window_rms_normalization
        and not candle.temporal_basis_families
        and not candle.feature_svd_components
        and not candle.feature_bottleneck_dim
        and not candle.daily_context_layers
        and not (candle.dropout or candle.input_dropout or candle.candle_dropout))


def _require_supported_live_execution(execution_mode: object) -> str:
    """Resolve the live execution contract without fabricating account state.

    Historical inference has the complete recurrent cash/claim state inside the
    canonical executor.  The live signal store currently persists only weights,
    so non-naive modes are emitted as model-target previews below.  They must not
    be passed through the naive simulator or persisted as executed holdings.
    """
    return normalize_execution_mode(execution_mode)


def _require_single_target_live_weights(
    weights: torch.Tensor,
    *,
    execution_mode: str,
    expected_symbols: int,
) -> torch.Tensor:
    """Fail closed instead of collapsing phase-aware actions into legacy targets."""

    if weights.dim() == 3:
        raise RuntimeError(
            f"{execution_mode} produced phase-aware model actions with shape "
            f"{tuple(weights.shape)} ([B,P,S]); live signal preview currently "
            "supports only single-target [B,S] output and will not choose or "
            "collapse an open/close phase."
        )
    if weights.dim() != 2 or tuple(weights.shape) != (1, int(expected_symbols)):
        raise RuntimeError(
            "live signal model output must have shape [1,S]; "
            f"got {tuple(weights.shape)} for S={int(expected_symbols)}"
        )
    return weights


def _emit_progress(
    callback: ProgressCallback | None,
    *,
    label: str,
    step: int,
    total: int,
    message: str,
) -> None:
    if callback is None:
        return
    try:
        callback(
            {
                "label": label,
                "step": int(step),
                "total": int(total),
                "message": str(message),
                "timestamp": datetime.now().isoformat(timespec="seconds"),
            }
        )
    except Exception:
        return


def _date_string(value: object) -> str:
    raw_text = str(value).replace("T", " ")
    has_time = ":" in raw_text
    try:
        dt = np.asarray(value).astype("datetime64[s]")
        text = str(np.datetime_as_string(dt, unit="s")).replace("T", " ")
        if text.endswith(" 00:00:00") and not has_time:
            return text[:10]
        return text
    except Exception:
        text = raw_text
        if len(text) >= 19 and not text.endswith(" 00:00:00"):
            return text[:19]
        if len(text) >= 19 and has_time:
            return text[:19]
        return text[:10] if len(text) >= 10 else text


def _datetime64_second(value: object) -> np.datetime64 | None:
    text = str(value or "").replace("T", " ").strip()
    if not text or text.lower() in {"nat", "none", "null"}:
        return None
    try:
        return np.datetime64(text.replace(" ", "T"), "s")
    except Exception:
        try:
            return np.datetime64(text[:10], "D").astype("datetime64[s]")
        except Exception:
            return None


def _build_panel(
    config: ExperimentConfig,
    *,
    live_tail: bool = False,
    panel_end_date: str | None = None,
    progress_callback: Callable[[str, int, int], None] | None = None,
    cache_observation: dict[str, Any] | None = None,
) -> tuple[PanelData, bool, str]:
    # Training-only factorized inputs must not become a six-column live panel,
    # including through a hot/disk cache made for a different checkpoint ABI.
    require_live_feature_source(config.data)
    # Fence the cache fingerprint AND every source read, not just the final
    # entitlement load. An exclusive updater can replace several individually
    # atomic files; those intermediate files are not a published generation.
    with live_tw_public_source_read_guard(
        config.data.parquet_root, share_generation=True,
    ) as source_read_generation:
        panel, hit, tier = _build_panel_from_stable_source(
            config, live_tail=live_tail, progress_callback=progress_callback,
            source_read_generation=source_read_generation,
            **({"cache_observation": cache_observation} if cache_observation is not None else {}),
        )
        if str(panel_end_date or "").strip().lower() in {"", "latest", "last"}:
            panel_end_date = None
        if config.data.factorized_feature_manifest:
            # Cache the bounded attachment against the original base owner,
            # not a fresh slice object whose id changes on every retry.
            panel = _cached_factorized_live_panel(
                panel, config, progress_callback, panel_end_date=panel_end_date,
                **({"cache_observation": cache_observation} if cache_observation is not None else {}))
            return panel, hit, tier
        if panel_end_date is not None:
            # Historical opening inference needs only t-1. A newer daily base
            # publication must not require a not-yet-built t feature projection.
            # Slice before factorized attachment; never relax its coverage gate.
            from stockagent.data.panel import slice_panel_end

            panel = slice_panel_end(panel, panel_end_date)
        return panel, hit, tier


def _cached_factorized_live_panel(panel, config, progress_callback=None, *, panel_end_date=None,
                                  cache_observation=None):
    """Retain one verified attachment/cache across warmup and quote prefetch.

    The entire immutable-member identity belongs in the flight/cache key, not
    just the manifest mtime. Checking it before AND after attachment rejects a
    changed member rather than blessing new bytes with an old SHA receipt.
    """
    from stockagent.data.factorized_panel import attach_factorized_live_features
    path = Path(config.data.factorized_feature_manifest).resolve(strict=True)
    signatures = _factorized_member_signatures(path)
    key = (id(panel), str(path), config.data.factorized_host_cache_bytes,
           str(panel_end_date) if panel_end_date is not None else None, signatures)
    if cache_observation is not None:
        cache_observation["factorized_members_fingerprint"] = hashlib.sha256(repr(signatures).encode()).hexdigest()

    def build(progress):
        progress("factorized_attachment", 0, 1)
        from stockagent.data.panel import slice_panel_end
        bounded = slice_panel_end(panel, panel_end_date) if panel_end_date is not None else panel
        attached = attach_factorized_live_features(
            bounded, path, host_cache_bytes=config.data.factorized_host_cache_bytes,
            progress_callback=progress,
        )
        after = _factorized_member_signatures(path)
        if after != signatures:
            changed = [(before[0], before[1:], current[1:])
                       for before, current in zip(signatures, after) if before != current]
            raise RuntimeError(f"factorized members changed during live attachment: {changed[:3]}")
        progress("factorized_attachment", 1, 1)
        return (panel, attached), False, "attached"

    entry, _hit, _tier = _shared_live_panel_build(
        key, build, progress_callback, cache=_LIVE_FACTORIZED_PANEL_CACHE,
        max_entries=2,
    )
    if cache_observation is not None:
        cache_observation.update(factorized_cache_hit=bool(_hit), factorized_cache_tier=_tier)
    return entry[1]


@lru_cache(maxsize=8)
def _factorized_manifest_members(manifest_path: Path, generation: tuple) -> tuple[str, ...]:
    from stockagent.data.factorized_panel import factorized_member_proofs
    from stockagent.live.completed_inference_cache import file_generation

    manifest = json.loads(manifest_path.read_bytes())
    if file_generation(manifest_path) != generation:
        raise RuntimeError("factorized manifest changed during member-list read")
    root = os.fspath(manifest_path.parent)
    return (os.fspath(manifest_path), *(os.path.join(root, p["path"])
                                       for p in factorized_member_proofs(manifest)))


def _factorized_member_signatures(manifest_path: Path) -> tuple:
    from stockagent.live.completed_inference_cache import file_generation
    generation = file_generation(manifest_path)
    members = _factorized_manifest_members(manifest_path, generation)
    # Immutable shards share a few deep directories. Resolve those parents
    # once per scan, NOT once per member or once per process. Every member is
    # still stat-ed on every call; no TTL may bless a changed source generation.
    parents: dict[str, tuple[str, tuple[int, ...]]] = {}

    def directory_generation(path):
        info = os.stat(path)
        return info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns

    signatures = []
    for path in members:
        directory, name = os.path.split(path)
        entry = parents.get(directory)
        if entry is None:
            parent = os.path.realpath(directory, strict=True)
            entry = parents[directory] = (parent, directory_generation(parent))
        parent = entry[0]
        target = os.path.join(parent, name)
        info = os.lstat(target)
        if stat.S_ISLNK(info.st_mode) or name in {"", ".", ".."}:
            # Final-component symlinks retain the original resolved target
            # identity, including rejection of missing targets.
            target = os.path.realpath(target, strict=True)
            info = os.stat(target)
        signatures.append((target, info.st_dev, info.st_ino, info.st_size,
                           info.st_mtime_ns, info.st_ctime_ns))
    # Source owners hold a read lease around attachment. Also fence parent
    # retargeting within this scan instead of reusing an old resolved ancestor.
    if any(os.path.realpath(path, strict=True) != resolved or directory_generation(resolved) != generation
           for path, (resolved, generation) in parents.items()):
        raise RuntimeError("factorized member parent changed during generation scan")
    if file_generation(manifest_path) != generation:
        raise RuntimeError("factorized manifest changed during generation scan")
    return tuple(signatures)


def _build_panel_from_stable_source(
    config: ExperimentConfig,
    *,
    live_tail: bool = False,
    progress_callback: Callable[[str, int, int], None] | None = None,
    source_read_generation=None,
    cache_observation: dict[str, Any] | None = None,
) -> tuple[PanelData, bool, str]:
    live_tail_rows = int(getattr(config.data, "live_tail_panel_rows", 0) or 0)
    external_kwargs = external_panel_data_kwargs(config.data)
    configured_panel_load_workers = int(config.data.panel_load_workers)
    panel_kwargs = {
        "benchmark_name": config.data.benchmark_name,
        "usd_only_trading_pairs": config.data.usd_only_trading_pairs,
        "tradable_mode": config.data.tradable_mode,
        "trading_volume_policy": config.data.trading_volume_policy,
        "security_filter": config.data.security_filter,
        "strict_no_fallback": config.training.strict_no_fallback,
        "panel_backend": config.data.panel_backend,
        "panel_load_workers": (
            _live_panel_load_workers(configured_panel_load_workers)
            if live_tail
            else configured_panel_load_workers
        ),
        "panel_cache_root": config.data.panel_cache_root or None,
        **external_kwargs,
        "feature_include": config.data.feature_include,
        "feature_exclude": config.data.feature_exclude,
        "feature_zero_fill": config.data.feature_zero_fill,
        "feature_availability_indicators": config.data.feature_availability_indicators,
        "feature_shift_next_session": config.data.feature_shift_next_session,
        "panel_start_date": config.data.panel_start_date,
    }
    if live_tail:
        if live_tail_rows <= 0:
            live_tail_rows = max(int(config.training.lookback) + 8, 48)
        cache_key = _live_panel_cache_key(
            config,
            live_tail_rows=live_tail_rows,
            panel_kwargs=panel_kwargs,
            source_read_generation=source_read_generation,
        )
        if cache_observation is not None:
            with _LIVE_PANEL_CACHE_LOCK:
                cache_observation.update(contract="exact_live_panel_cache_observation_v1",
                    base_cache_key=cache_key, panel_cache_epoch=_LIVE_PANEL_CACHE_EPOCH,
                    resident_before=cache_key in _LIVE_PANEL_CACHE,
                    resident_base_keys=list(_LIVE_PANEL_CACHE))
                cache_observation["_capsule_source_spec"] = (deepcopy(panel_kwargs), live_tail_rows)
        panel, hit, tier = _shared_live_panel_build(
            cache_key,
            lambda progress: _load_live_tail_panel(
                config, live_tail_rows=live_tail_rows, panel_kwargs=panel_kwargs,
                cache_key=cache_key, progress_callback=progress,
            ),
            progress_callback,
        )
        if cache_observation is not None:
            with _LIVE_PANEL_CACHE_LOCK:
                cache_observation.update(resident_after=cache_key in _LIVE_PANEL_CACHE,
                    base_cache_hit=bool(hit), base_cache_tier=tier)
        return (
            slice_panel_start(panel, config.data.panel_start_date),
            hit,
            tier,
        )
    return (
        build_panel(
            config.data.parquet_root,
            **panel_kwargs,
        ),
        False,
        "rebuilt-full",
    )


def _load_live_tail_panel(config, *, live_tail_rows, panel_kwargs, cache_key,
                          progress_callback):
    """The shared owner's exact, unsliced disk/build path."""
    disk_backend_key = _live_panel_disk_backend_key(
        config, live_tail_rows=live_tail_rows, panel_kwargs=panel_kwargs,
    )
    disk_cache_root = _live_panel_disk_cache_root()
    progress_callback("disk_cache_lookup", 0, 1)
    if _env_enabled("STOCKAGENT_LIVE_PANEL_DISK_CACHE", True):
        try:
            cached = load_panel_cache_v2_exact(
                disk_cache_root, source_hash=cache_key,
                backend_key=disk_backend_key, source_paths=[],
            )
        except Exception as exc:
            print(f"[panel] live disk cache read failed; rebuilding error={type(exc).__name__}: {exc}", flush=True)
            cached = None
        if cached is not None:
            progress_callback("disk_cache", 1, 1)
            print(f"[panel] live disk cache hit dates={cached.num_dates} symbols={cached.num_symbols} root={disk_cache_root}", flush=True)
            return cached, True, "disk"
    progress_callback("panel_source_read", 0, 1)
    panel = build_tail_panel(
        config.data.parquet_root, tail_rows=live_tail_rows,
        raw_tail_reader=_live_raw_tail_source_cache().read,
        benchmark_name=config.data.benchmark_name,
        usd_only_trading_pairs=config.data.usd_only_trading_pairs,
        tradable_mode=config.data.tradable_mode,
        trading_volume_policy=config.data.trading_volume_policy,
        security_filter=config.data.security_filter,
        strict_no_fallback=config.training.strict_no_fallback,
        panel_load_workers=int(panel_kwargs["panel_load_workers"]),
        **external_panel_data_kwargs(config.data),
        feature_include=config.data.feature_include,
        feature_exclude=config.data.feature_exclude,
        feature_zero_fill=config.data.feature_zero_fill,
        feature_availability_indicators=config.data.feature_availability_indicators,
        feature_shift_next_session=config.data.feature_shift_next_session,
        # Each caller applies its own start boundary after retrieval.
        panel_start_date=None, progress_callback=progress_callback,
    )
    progress_callback("panel_built", 1, 1)
    if _env_enabled("STOCKAGENT_LIVE_PANEL_DISK_CACHE", True):
        try:
            save_panel_cache_v2(
                disk_cache_root, panel, source_hash=cache_key,
                backend_key=disk_backend_key, version=PANEL_CACHE_VERSION,
                # A sliding tail shifts its byte boundaries every session;
                # keep this already bounded projection on the NPY path.
                chunk_storage=False,
            )
            print(f"[panel] live disk cache committed dates={panel.num_dates} symbols={panel.num_symbols} root={disk_cache_root}", flush=True)
        except Exception as exc:
            print(f"[panel] live disk cache write failed; continuing with rebuilt panel error={type(exc).__name__}: {exc}", flush=True)
    progress_callback("panel_cache_committed", 1, 1)
    return panel, False, "rebuilt"


def _discover_latest_fold(output_dir: str | Path) -> int:
    candidates: list[int] = []
    for path in Path(output_dir).glob("fold_*/checkpoint_best.pt"):
        try:
            candidates.append(int(path.parent.name.removeprefix("fold_")))
        except ValueError:
            continue
    if not candidates:
        raise FileNotFoundError(f"No checkpoint_best.pt found under {output_dir}")
    return max(candidates)


def _resolve_checkpoint(output_dir: str | Path, fold_id: int | None, checkpoint_path: str | Path | None) -> tuple[int, Path]:
    if checkpoint_path is not None:
        path = Path(checkpoint_path)
        if not path.exists():
            raise FileNotFoundError(path)
        if fold_id is not None:
            return int(fold_id), path
        try:
            return int(path.parent.name.removeprefix("fold_")), path
        except ValueError:
            return -1, path

    resolved_fold = _discover_latest_fold(output_dir) if fold_id is None else int(fold_id)
    path = Path(output_dir) / f"fold_{resolved_fold:02d}" / "checkpoint_best.pt"
    if not path.exists():
        raise FileNotFoundError(path)
    return resolved_fold, path


def _read_table(path: Path):
    import polars as pl

    if path.suffix == ".parquet":
        return pl.read_parquet(path)
    if path.suffix == ".csv":
        return pl.read_csv(path, infer_schema_length=None)
    raise ValueError(f"Unsupported table format: {path}")


def _is_intraday_frequency(frequency: object) -> bool:
    text = str(frequency or "").strip().lower().replace("_", "-")
    if not text:
        return False
    if text in {
        "bar",
        "intraday",
        "minute",
        "minutes",
        "1m",
        "1min",
        "1-min",
        "1-minute",
        "15m",  # legacy artifact compatibility
        "15min",
        "15-min",
        "15-minute",
    }:
        return True
    return text.endswith("m") and text[:-1].isdigit()


def _tail_panel_dates(panel: PanelData, rows: int) -> PanelData:
    count = max(1, int(rows))
    if int(panel.num_dates) <= count:
        return panel
    slc = slice(int(panel.num_dates) - count, int(panel.num_dates))
    return PanelData(
        dates=panel.dates[slc],
        symbols=list(panel.symbols),
        feature_names=list(panel.feature_names),
        features=panel.features[slc],
        returns_1d=panel.returns_1d[slc],
        tradable_mask=panel.tradable_mask[slc],
        alive_mask=panel.alive_mask[slc],
        benchmark_returns=panel.benchmark_returns[slc],
        close_prices=panel.close_prices[slc],
        can_buy_mask=panel.can_buy_mask[slc] if panel.can_buy_mask is not None else None,
        can_sell_mask=panel.can_sell_mask[slc] if panel.can_sell_mask is not None else None,
        can_short_open_mask=panel.can_short_open_mask[slc] if panel.can_short_open_mask is not None else None,
        can_short_open_open_mask=(
            panel.can_short_open_open_mask[slc]
            if panel.can_short_open_open_mask is not None
            else None
        ),
        force_short_cover_mask=panel.force_short_cover_mask[slc] if panel.force_short_cover_mask is not None else None,
        force_exit_mask=panel.force_exit_mask[slc] if panel.force_exit_mask is not None else None,
        daily_volumes=panel.daily_volumes[slc] if panel.daily_volumes is not None else None,
        open_prices=panel.open_prices[slc] if panel.open_prices is not None else None,
        intraday_returns=panel.intraday_returns[slc] if panel.intraday_returns is not None else None,
        day_trade_eligible_mask=(
            panel.day_trade_eligible_mask[slc]
            if panel.day_trade_eligible_mask is not None
            else None
        ),
        day_trade_can_short_open_mask=(
            panel.day_trade_can_short_open_mask[slc]
            if panel.day_trade_can_short_open_mask is not None
            else None
        ),
        day_trade_can_buy_open_mask=(
            panel.day_trade_can_buy_open_mask[slc]
            if panel.day_trade_can_buy_open_mask is not None
            else None
        ),
        day_trade_can_sell_open_mask=(
            panel.day_trade_can_sell_open_mask[slc]
            if panel.day_trade_can_sell_open_mask is not None
            else None
        ),
        raw_close_returns_1d=(
            panel.raw_close_returns_1d[slc]
            if panel.raw_close_returns_1d is not None
            else None
        ),
        unresolved_corporate_action_mask=(
            panel.unresolved_corporate_action_mask[slc]
            if panel.unresolved_corporate_action_mask is not None
            else None
        ),
        cash_dividend_yield=(
            panel.cash_dividend_yield[slc]
            if panel.cash_dividend_yield is not None
            else None
        ),
        cash_dividend_payment_delay_sessions=(
            panel.cash_dividend_payment_delay_sessions[slc]
            if panel.cash_dividend_payment_delay_sessions is not None
            else None
        ),
        short_capacity_shares=(
            panel.short_capacity_shares[slc]
            if panel.short_capacity_shares is not None
            else None
        ),
        short_margin_rate=(
            panel.short_margin_rate[slc]
            if panel.short_margin_rate is not None
            else None
        ),
    )


def _candidate_weights_paths(output_dir: str | Path, fold_id: int, *, prefer_live_weights: bool = True) -> list[Path]:
    fold_dir = Path(output_dir) / f"fold_{int(fold_id):02d}"
    live_names = (LIVE_SIGNAL_WEIGHTS_NAME, "live_signal_weights.csv")
    artifact_names = ("daily_weights.parquet", "daily_weights.csv")
    names = (*live_names, *artifact_names) if prefer_live_weights else (*artifact_names, *live_names)
    paths: list[Path] = []
    for name in names:
        path = fold_dir / name
        if path.exists():
            paths.append(path)
    return paths


def _load_previous_weights(
    symbols: list[str],
    *,
    output_dir: str | Path,
    fold_id: int,
    weights_path: str | Path | None,
    asof_date: str | None,
    prefer_live_weights: bool = True,
    strictly_before_asof: bool = False,
) -> tuple[np.ndarray, str | None, str | None]:
    if weights_path is not None:
        explicit_path = Path(weights_path)
        paths = (
            _candidate_weights_paths(
                output_dir,
                fold_id,
                prefer_live_weights=True,
            )
            if prefer_live_weights
            else []
        )
        if explicit_path not in paths:
            paths.append(explicit_path)
    else:
        paths = _candidate_weights_paths(
            output_dir,
            fold_id,
            prefer_live_weights=prefer_live_weights,
        )
    if not paths:
        return np.zeros((len(symbols),), dtype=np.float64), None, None

    last_seen_path: str | None = None
    best_row: dict[str, Any] | None = None
    best_date: np.datetime64 | None = None
    best_path: str | None = None
    best_rank: int | None = None
    for path in paths:
        if not path.exists():
            continue
        last_seen_path = str(path)
        frame = _read_table(path)
        if "date" not in frame.columns or frame.height == 0:
            continue

        if asof_date:
            asof = _datetime64_second(asof_date)
            keep = []
            for raw in frame.get_column("date").to_list():
                raw_dt = _datetime64_second(raw)
                if asof is None or raw_dt is None:
                    keep.append(True)
                elif strictly_before_asof:
                    keep.append(bool(raw_dt < asof))
                else:
                    keep.append(bool(raw_dt <= asof))
            if any(keep):
                import polars as pl

                frame = frame.filter(pl.Series(keep))
            else:
                continue

        frame = frame.sort("date")
        row = frame.tail(1).to_dicts()[0]
        row_date = _datetime64_second(row.get("date"))
        path_rank = paths.index(path)
        if row_date is None:
            if best_row is None:
                best_row = row
                best_path = str(path)
                best_rank = path_rank
            continue
        if best_date is None or row_date > best_date or (row_date == best_date and path_rank < int(best_rank or 0)):
            best_row = row
            best_date = row_date
            best_path = str(path)
            best_rank = path_rank

    if best_row is None:
        return np.zeros((len(symbols),), dtype=np.float64), None, last_seen_path
    weights = np.zeros((len(symbols),), dtype=np.float64)
    for idx, symbol in enumerate(symbols):
        value = best_row.get(symbol)
        if value is None:
            continue
        try:
            weights[idx] = float(value)
        except Exception:
            continue
    return weights, _date_string(best_row.get("date")), best_path


def _resolve_panel_index(panel: PanelData, panel_date: str | None, lookback: int) -> int:
    if panel_date is None or str(panel_date).strip().lower() in {"", "latest", "last"}:
        idx = int(panel.num_dates - 1)
    else:
        target_dt = _datetime64_second(panel_date)
        dates_s = np.asarray(panel.dates).astype("datetime64[s]")
        matches = np.flatnonzero(dates_s == target_dt) if target_dt is not None else np.array([], dtype=np.int64)
        if matches.size == 0:
            target = np.datetime64(str(panel_date)[:10], "D")
            dates = np.asarray(panel.dates).astype("datetime64[D]")
            matches = np.flatnonzero(dates == target)
        if matches.size == 0:
            raise ValueError(f"panel_date={panel_date!r} not found in panel dates")
        idx = int(matches[-1])
    if idx < int(lookback) - 1:
        raise ValueError(f"panel index {idx} does not have lookback={lookback} history")
    return idx


def _resolve_usable_panel_index(panel: PanelData, panel_date: str | None, lookback: int) -> tuple[int, str | None]:
    idx = _resolve_panel_index(panel, panel_date, lookback)
    mask = np.asarray(panel.tradable_mask[idx], dtype=bool)
    if bool(mask.any()):
        return idx, None

    min_idx = int(lookback) - 1
    for candidate in range(idx - 1, min_idx - 1, -1):
        candidate_mask = np.asarray(panel.tradable_mask[candidate], dtype=bool)
        if bool(candidate_mask.any()):
            original = _date_string(panel.dates[idx])
            usable = _date_string(panel.dates[candidate])
            return candidate, f"panel `{original}` 沒有可交易標的，改用最近可用資料 `{usable}`。"

    raise ValueError(
        f"panel_date={_date_string(panel.dates[idx])!r} has no tradable symbols, "
        f"and no earlier usable row exists with lookback={lookback}"
    )


def _previous_usable_panel_date(panel: PanelData, panel_idx: int, lookback: int) -> str | None:
    min_idx = int(lookback) - 1
    for candidate in range(int(panel_idx) - 1, min_idx - 1, -1):
        candidate_mask = np.asarray(panel.tradable_mask[candidate], dtype=bool)
        if bool(candidate_mask.any()):
            return _date_string(panel.dates[candidate])
    return None


def _find_panel_date_index(panel: PanelData, date_text: str | None) -> int | None:
    if not date_text:
        return None
    target_dt = _datetime64_second(date_text)
    dates_s = np.asarray(panel.dates).astype("datetime64[s]")
    matches = np.flatnonzero(dates_s == target_dt) if target_dt is not None else np.array([], dtype=np.int64)
    if matches.size == 0:
        try:
            target = np.datetime64(str(date_text)[:10], "D")
        except Exception:
            return None
        dates = np.asarray(panel.dates).astype("datetime64[D]")
        matches = np.flatnonzero(dates == target)
    if matches.size == 0:
        return None
    return int(matches[-1])


def _weights_file_has_date(path: Path, date_text: str | None) -> bool:
    if not date_text:
        return False
    if not path.exists():
        return False
    try:
        frame = _read_table(path)
    except Exception:
        return False
    if "date" not in frame.columns or frame.height == 0:
        return False
    target = _datetime64_second(date_text)
    for raw in frame.get_column("date").to_list():
        raw_dt = _datetime64_second(raw)
        if target is not None and raw_dt is not None:
            if raw_dt == target:
                return True
            continue
        if _date_string(raw) == _date_string(date_text):
            return True
    return False


def _live_weights_has_date(fold_dir: str | Path, date_text: str | None) -> bool:
    return _weights_file_has_date(
        Path(fold_dir) / LIVE_SIGNAL_WEIGHTS_NAME,
        date_text,
    )


def _weights_history_has_date(fold_dir: str | Path, date_text: str | None) -> bool:
    root = Path(fold_dir)
    return any(
        _weights_file_has_date(root / name, date_text)
        for name in (
            LIVE_SIGNAL_WEIGHTS_NAME,
            "live_signal_weights.csv",
            "daily_weights.parquet",
            "daily_weights.csv",
        )
    )


def write_live_weights_history(
    fold_dir: str | Path,
    summary: dict[str, Any],
    weights_rows: list[dict[str, Any]],
) -> str | None:
    if not weights_rows:
        return None
    date_text = str(
        summary.get("weights_date")
        or summary.get("panel_data_date")
        or summary.get("panel_date")
        or summary.get("asof_date")
        or ""
    ).strip()
    if not date_text:
        return None

    import polars as pl

    path = Path(fold_dir) / LIVE_SIGNAL_WEIGHTS_NAME
    row: dict[str, Any] = {"date": date_text}
    for item in weights_rows:
        symbol = str(item.get("symbol") or "").strip()
        if not symbol:
            continue
        try:
            row[symbol] = float(item.get("target_weight") or 0.0)
        except Exception:
            row[symbol] = 0.0
    new_frame = pl.DataFrame([row], infer_schema_length=None)
    if path.exists():
        existing = pl.read_parquet(path)
        combined = pl.concat([existing, new_frame], how="diagonal_relaxed")
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        combined = new_frame
    combined = combined.sort("date").unique(subset=["date"], keep="last", maintain_order=True).sort("date")
    combined.write_parquet(path)
    return str(path)


def _tw_opening_minimum_coverage() -> float:
    return min(
        1.0,
        max(
            0.0,
            float(
                os.getenv("STOCKAGENT_TW_OPENING_MIN_COVERAGE", "0.90")
                or "0.90"
            ),
        ),
    )


def _fetch_tw_opening_source(
    symbols: list[str], fallback: np.ndarray, *, parquet_root: str | Path,
    fetch_mis: Callable[..., PriceSnapshot],
    tw_trading_universe: dict[str, Any] | None = None,
) -> tuple[PriceSnapshot, bool]:
    """Race all available sources; keep successful opening facts on every retry."""
    from stockagent.live.opening_price_acquisition import OPENING_FAN_IN, configured_opening_providers

    source_symbols, source_fallback = symbols, fallback
    if tw_trading_universe is not None:
        source_symbols = list(tw_trading_universe["symbols"])
        prices = dict(zip(symbols, fallback))
        source_fallback = np.asarray([prices.get(s, np.nan) for s in source_symbols], dtype=np.float64)
    def read_scope():
        if tw_trading_universe is None:
            return fetch_mis(allow_network=False)
        return fetch_tw_mis_opening_snapshot(source_symbols, source_fallback, parquet_root=parquet_root, allow_network=False)
    result = OPENING_FAN_IN.fetch(
        source_symbols, source_fallback, parquet_root=parquet_root,
        providers=configured_opening_providers(parquet_root, broker_fetch=fetch_shared_day_trade_stock_snapshots),
        minimum_coverage=_tw_opening_minimum_coverage(),
        cache_reader=read_scope,
        poll_opening_snapshots=True,
    )
    if tw_trading_universe is not None:
        scoped = fetch_mis(allow_network=False)
        scoped.transport_timing = {**(result.transport_timing or {}), "official_trading_universe": tw_trading_universe}
        return scoped, True
    return result, True


class TWOpeningInputCoveragePending(RuntimeError):
    """Retryable input readiness, not an inference or model failure."""

    code = "tw_opening_input_coverage_pending"

    def __init__(self, message: str, coverage: dict[str, Any]):
        self.coverage = dict(coverage)
        super().__init__(message)


def _opening_reference_policy(value: str, *, observation: str) -> str:
    policy = str(value).strip().lower()
    if policy not in {OPENING_OBSERVED_REFERENCE_POLICY, OPENING_PROVISIONAL_REFERENCE_POLICY}:
        raise ValueError(f"unsupported opening reference policy: {value!r}")
    if policy == OPENING_PROVISIONAL_REFERENCE_POLICY and observation != "session_open":
        raise ValueError("provisional prior-trade references require session_open observation")
    return policy


def _provisional_opening_reference_mask(
    *, policy: str, last_trades: np.ndarray, observed_open: np.ndarray,
    no_print_proof: np.ndarray,
) -> np.ndarray:
    # Unknown remains unknown in the source. This opt-in admits only a MODEL
    # reference, never source coverage, executable quotes, capacity or fills.
    return (np.isfinite(last_trades) & (last_trades > 0.0)
            & ~observed_open & ~no_print_proof
            if policy == OPENING_PROVISIONAL_REFERENCE_POLICY
            else np.zeros_like(observed_open, dtype=bool))


def _require_day_trade_opening_coverage(
    *, live_session: bool, active: int, opens: int, responses: int,
    required: int, model_observation: str, no_prints: int = 0,
    provisional_references: int = 0,
    reference_policy: str = OPENING_OBSERVED_REFERENCE_POLICY,
) -> None:
    # A source-proven absence with a verified last-trade reference can resolve
    # a model input. Callers exclude missing reference provenance. An
    # unknown/failed rows require the separately selected provisional policy;
    # neither carried basis is ever an observed opening/fill price.
    policy = _opening_reference_policy(reference_policy, observation=model_observation)
    if provisional_references and policy != OPENING_PROVISIONAL_REFERENCE_POLICY:
        raise ValueError("provisional references require their explicit model-only policy")
    inputs = responses if model_observation == "latest_quote" else opens + no_prints + provisional_references
    if not live_session or inputs < required:
        coverage = {"active": active, "opens": opens, "responses": responses,
            "required": required, "no_prints": no_prints, "basis": model_observation}
        if policy == OPENING_PROVISIONAL_REFERENCE_POLICY:
            coverage.update(provisional_references=provisional_references, reference_policy=policy)
        raise TWOpeningInputCoveragePending(
            "same-session TW model input coverage is not ready; retry immediately: "
            f"observed_inputs={inputs} required_inputs={required} "
            f"observed_quotes={responses} observed_opens={opens} active={active} "
            f"observed_no_prints={no_prints} provisional_references={provisional_references} "
            f"basis={model_observation} reference_policy={policy}",
            coverage,
        )


def _merge_tw_opening_shioaji_fallback(
    primary: PriceSnapshot,
    backup: PriceSnapshot,
    missing_indices: np.ndarray,
) -> PriceSnapshot:
    """Overlay only causally observed missing rows from the broker backup."""

    size = len(primary.prices)
    missing = np.asarray(missing_indices, dtype=np.int64)
    backup_available = (
        np.asarray(backup.available_mask, dtype=bool)
        if backup.available_mask is not None
        else np.zeros((len(missing),), dtype=bool)
    )
    if backup_available.shape != (len(missing),):
        raise ValueError(
            "Shioaji opening fallback coverage shape mismatch: "
            f"available={backup_available.shape} expected={(len(missing),)}"
        )
    accepted_local = np.flatnonzero(backup_available)
    target_indices = missing[accepted_local]

    primary_available = (
        np.asarray(primary.available_mask, dtype=bool).copy()
        if primary.available_mask is not None
        else np.zeros((size,), dtype=bool)
    )
    prices = np.asarray(primary.prices, dtype=np.float64).copy()
    if accepted_local.size:
        primary_available[target_indices] = True
        prices[target_indices] = np.asarray(backup.prices, dtype=np.float64)[
            accepted_local
        ]

    valid_backup_open = tw_session_open_observed_mask(backup)

    def merged_float_array(name: str) -> np.ndarray | None:
        primary_values = getattr(primary, name)
        backup_values = getattr(backup, name)
        if primary_values is None and backup_values is None:
            return None
        output = (
            np.asarray(primary_values, dtype=np.float64).copy()
            if primary_values is not None
            else np.full((size,), np.nan, dtype=np.float64)
        )
        if backup_values is None or accepted_local.size <= 0:
            return output
        values = np.asarray(backup_values, dtype=np.float64)
        local_rows = accepted_local
        if name == "open_prices":
            local_rows = np.flatnonzero(backup_available & valid_backup_open)
        output[missing[local_rows]] = values[local_rows]
        return output

    def merged_int_array(name: str) -> np.ndarray | None:
        primary_values = getattr(primary, name)
        backup_values = getattr(backup, name)
        if primary_values is None and backup_values is None:
            return None
        output = (
            np.asarray(primary_values, dtype=np.int64).copy()
            if primary_values is not None
            else np.zeros((size,), dtype=np.int64)
        )
        if backup_values is not None and accepted_local.size:
            values = np.asarray(backup_values, dtype=np.int64)
            output[target_indices] = values[accepted_local]
        return output

    def merged_simtrade_flags() -> np.ndarray | None:
        primary_values = primary.simtrade_flags
        backup_values = backup.simtrade_flags
        if primary_values is None and backup_values is None:
            return None
        output = (
            np.asarray(primary_values, dtype=np.int8).copy()
            if primary_values is not None
            else np.full((size,), -1, dtype=np.int8)
        )
        if backup_values is not None and accepted_local.size:
            values = np.asarray(backup_values, dtype=np.int8)
            output[target_indices] = values[accepted_local]
        return output

    shared_provenance = (
        "+shared_day_trade_engine"
        if "shared_day_trade_engine" in str(backup.source)
        else ""
    )
    primary_observed_count = int(
        np.count_nonzero(
            np.asarray(primary.available_mask, dtype=bool)
            if primary.available_mask is not None
            else np.zeros((size,), dtype=bool)
        )
    )
    merged_source = (
        str(backup.source)
        if primary_observed_count == 0 and accepted_local.size == size
        else f"{primary.source}{shared_provenance}+shioaji_missing_fallback"
    )
    return PriceSnapshot(
        prices=prices,
        source=merged_source,
        timestamp=backup.timestamp or primary.timestamp,
        available_count=int(primary_available.sum()),
        requested_count=int(primary.requested_count or size),
        available_mask=primary_available,
        open_prices=merged_float_array("open_prices"),
        high_prices=merged_float_array("high_prices"),
        low_prices=merged_float_array("low_prices"),
        volumes=merged_float_array("volumes"),
        upper_limit_prices=merged_float_array("upper_limit_prices"),
        lower_limit_prices=merged_float_array("lower_limit_prices"),
        bid_prices=merged_float_array("bid_prices"),
        ask_prices=merged_float_array("ask_prices"),
        bid_volumes=merged_float_array("bid_volumes"),
        ask_volumes=merged_float_array("ask_volumes"),
        reference_prices=merged_float_array("reference_prices"),
        timestamps_ms=merged_int_array("timestamps_ms"),
        exchange_timestamps_ms=merged_int_array("exchange_timestamps_ms"),
        no_open_print_timestamps_ms=merged_int_array("no_open_print_timestamps_ms"),
        simtrade_flags=merged_simtrade_flags(),
        transport_timing=(
            dict(backup.transport_timing)
            if isinstance(backup.transport_timing, dict)
            else dict(primary.transport_timing)
            if isinstance(primary.transport_timing, dict)
            else None
        ),
    )


def _price_snapshot(
    *,
    source: str,
    symbols: list[str],
    fallback_prices: np.ndarray,
    parquet_root: str | Path,
    prices_csv: str | Path | None,
    yahoo_chunk_size: int,
    request_mask: np.ndarray | None = None,
    require_official_tw_session_open: bool = False,
    force_fresh: bool = False,
    tw_latest_quote_cache_seconds: float = 0.0,
    tw_latest_quote_force_refresh: bool = False,
    tw_trading_universe: dict[str, Any] | None = None,
    opening_model_reference_policy: str = OPENING_OBSERVED_REFERENCE_POLICY,
) -> PriceSnapshot:
    source_norm = str(source).strip().lower()
    if opening_model_reference_policy not in {OPENING_OBSERVED_REFERENCE_POLICY, OPENING_PROVISIONAL_REFERENCE_POLICY}:
        raise ValueError(f"unsupported opening reference policy: {opening_model_reference_policy!r}")
    provisional_reference = opening_model_reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY
    if provisional_reference and (not require_official_tw_session_open or
            source_norm not in {"tw", "twse", "tpex", "mis", "tw_mis"}):
        raise ValueError("provisional opening transport requires canonical TW opening cache")
    if source_norm == "panel":
        prices = np.asarray(fallback_prices, dtype=np.float64).copy()
        return PriceSnapshot(
            prices=prices,
            source="panel_close",
            available_count=int(np.isfinite(prices).sum()),
            requested_count=len(symbols),
        )
    if source_norm == "csv":
        if prices_csv is None:
            raise ValueError("--prices-csv is required when price_source=csv")
        return load_prices_csv(prices_csv, symbols, fallback_prices)
    if source_norm == "yahoo":
        return fetch_yahoo_last_prices(
            symbols,
            fallback_prices,
            parquet_root=parquet_root,
            chunk_size=yahoo_chunk_size,
        )
    if source_norm in {"shioaji", "sj", "sinopac", "永豐"}:
        indices = np.arange(len(symbols), dtype=np.int64)
        if request_mask is not None:
            normalized_mask = np.asarray(request_mask, dtype=bool)
            if normalized_mask.shape != (len(symbols),):
                raise ValueError("Shioaji request_mask must have shape [symbols]")
            indices = np.flatnonzero(normalized_mask)
        if indices.size <= 0:
            raise RuntimeError("Shioaji active-universe request is empty")
        requested_symbols = [symbols[int(idx)] for idx in indices]
        partial = fetch_shioaji_stock_snapshots(
            requested_symbols,
            np.asarray(fallback_prices, dtype=np.float64)[indices],
            cache_ttl_seconds=(
                0.0
                if force_fresh
                else max(
                    0.0,
                    float(
                        os.getenv(
                            "STOCKAGENT_SHIOAJI_SIGNAL_CACHE_SECONDS",
                            "15",
                        )
                        or "15"
                    ),
                )
            ),
        )
        if require_official_tw_session_open:
            # Snapshot.open is an official exchange session field.  Accept it
            # only when Snapshot.ts proves today's Taipei session, so a
            # pre-open request cannot reuse yesterday's open.  MIS is queried
            # only when Shioaji supplies no same-session open at all.
            today = datetime.now(ZoneInfo("Asia/Taipei")).date()

            def accepted_opens(
                snapshot: PriceSnapshot,
                *,
                exchange_timestamp: bool = False,
            ) -> np.ndarray:
                values = (
                    np.asarray(snapshot.open_prices, dtype=np.float64).copy()
                    if snapshot.open_prices is not None
                    else np.full((len(snapshot.prices),), np.nan, dtype=np.float64)
                )
                timestamp_values = (
                    snapshot.exchange_timestamps_ms
                    if exchange_timestamp
                    else snapshot.timestamps_ms
                )
                timestamps = (
                    np.asarray(timestamp_values, dtype=np.int64)
                    if timestamp_values is not None
                    else np.zeros((len(values),), dtype=np.int64)
                )
                same_session = np.asarray(
                    [
                        timestamp_ms > 0
                        and (
                            # Shioaji market-data timestamps already encode
                            # Taiwan market wall time.  Decode the numeric clock
                            # without a timezone shift.  MIS/local receipt
                            # timestamps are real epochs and still convert from
                            # UTC to Taipei below.
                            datetime.fromtimestamp(
                                int(timestamp_ms) / 1000.0,
                                tz=timezone.utc,
                            ).date()
                            if exchange_timestamp
                            else datetime.fromtimestamp(
                                int(timestamp_ms) / 1000.0,
                                tz=timezone.utc,
                            )
                            .astimezone(ZoneInfo("Asia/Taipei"))
                            .date()
                        )
                        == today
                        for timestamp_ms in timestamps
                    ],
                    dtype=bool,
                )
                values[~same_session] = np.nan
                return values

            # Shioaji Snapshot.open is an official exchange session field.  It
            # is valid only when Snapshot.ts proves the same Taipei session.
            # A same-session Shioaji Snapshot.open is already exchange-derived
            # opening-auction evidence. Query MIS only for the unresolved
            # symbols, including contracts that Shioaji could not resolve. A
            # partial Shioaji success must not prevent those symbols from
            # receiving an official same-session open.
            official_opens = accepted_opens(
                partial,
                exchange_timestamp=True,
            )
            shioaji_open_count = int(
                np.count_nonzero(
                    np.isfinite(official_opens) & (official_opens > 0.0)
                )
            )
            mis_open_count = 0
            missing = np.flatnonzero(
                ~(np.isfinite(official_opens) & (official_opens > 0.0))
            )
            if missing.size:
                official = fetch_tw_mis_last_prices(
                    [requested_symbols[int(idx)] for idx in missing],
                    np.asarray(partial.prices, dtype=np.float64)[missing],
                    parquet_root=parquet_root,
                    chunk_size=yahoo_chunk_size,
                    empty_chunk_retry_attempts=0,
                )
                first_opens = accepted_opens(official)
                valid_first = np.isfinite(first_opens) & (first_opens > 0.0)
                official_opens[missing[valid_first]] = first_opens[valid_first]
                mis_open_count += int(np.count_nonzero(valid_first))
            # MIS occasionally returns a non-empty but partial large batch.
            # Retry only unresolved symbols in compact batches; a non-empty
            # response is not proof of complete coverage.
            for _attempt in range(2):
                missing = np.flatnonzero(
                    ~(np.isfinite(official_opens) & (official_opens > 0.0))
                )
                if missing.size <= 0:
                    break
                retry = fetch_tw_mis_last_prices(
                    [requested_symbols[int(idx)] for idx in missing],
                    np.asarray(partial.prices, dtype=np.float64)[missing],
                    parquet_root=parquet_root,
                    chunk_size=yahoo_chunk_size,
                    empty_chunk_retry_attempts=0,
                )
                retry_opens = accepted_opens(retry)
                valid_retry = np.isfinite(retry_opens) & (retry_opens > 0.0)
                official_opens[missing[valid_retry]] = retry_opens[valid_retry]
                mis_open_count += int(np.count_nonzero(valid_retry))
            partial.open_prices = official_opens
            if shioaji_open_count > 0:
                partial.source = f"{partial.source}+shioaji_session_open"
            if mis_open_count > 0:
                partial.source = f"{partial.source}+official_mis_session_open"
            if shioaji_open_count <= 0 and mis_open_count <= 0:
                partial.source = f"{partial.source}+session_open_unavailable"
        if indices.size == len(symbols):
            return partial

        size = len(symbols)

        def expanded(values: np.ndarray | None, *, integer: bool = False):
            if values is None:
                return None
            fill = 0 if integer else np.nan
            dtype = np.int64 if integer else np.float64
            output = np.full((size,), fill, dtype=dtype)
            output[indices] = np.asarray(values, dtype=dtype)
            return output

        prices = np.asarray(fallback_prices, dtype=np.float64).copy()
        prices[indices] = np.asarray(partial.prices, dtype=np.float64)
        available_mask = np.zeros((size,), dtype=bool)
        if partial.available_mask is not None:
            available_mask[indices] = np.asarray(partial.available_mask, dtype=bool)
        return PriceSnapshot(
            prices=prices,
            source=f"{partial.source}+active_universe_subset",
            timestamp=partial.timestamp,
            available_count=int(partial.available_count),
            requested_count=int(indices.size),
            available_mask=available_mask,
            open_prices=expanded(partial.open_prices),
            high_prices=expanded(partial.high_prices),
            low_prices=expanded(partial.low_prices),
            volumes=expanded(partial.volumes),
            upper_limit_prices=expanded(partial.upper_limit_prices),
            lower_limit_prices=expanded(partial.lower_limit_prices),
            bid_prices=expanded(partial.bid_prices),
            ask_prices=expanded(partial.ask_prices),
            bid_volumes=expanded(partial.bid_volumes),
            ask_volumes=expanded(partial.ask_volumes),
            reference_prices=expanded(partial.reference_prices),
            timestamps_ms=expanded(partial.timestamps_ms, integer=True),
            exchange_timestamps_ms=expanded(
                partial.exchange_timestamps_ms,
                integer=True,
            ),
            no_open_print_timestamps_ms=expanded(partial.no_open_print_timestamps_ms, integer=True),
            transport_timing=(
                dict(partial.transport_timing)
                if isinstance(partial.transport_timing, dict)
                else None
            ),
        )
    if source_norm in {"tw", "twse", "tpex", "mis", "tw_mis"}:
        indices = np.arange(len(symbols), dtype=np.int64)
        if request_mask is not None:
            normalized_mask = np.asarray(request_mask, dtype=bool)
            if normalized_mask.shape != (len(symbols),):
                raise ValueError("TW request_mask must have shape [symbols]")
            indices = np.flatnonzero(normalized_mask)
        if indices.size <= 0:
            raise RuntimeError("TW active-universe request is empty")
        requested_symbols = [symbols[int(idx)] for idx in indices]
        requested_fallback = np.asarray(fallback_prices, dtype=np.float64)[indices]

        def fetch_mis_opening(*, allow_network: bool = True, force_missing_retry: bool = False) -> PriceSnapshot:
            return fetch_tw_mis_opening_snapshot(
                requested_symbols,
                requested_fallback,
                parquet_root=parquet_root,
                chunk_size=yahoo_chunk_size,
                cache_ttl_seconds=max(
                    1.0,
                    float(
                        os.getenv(
                            "STOCKAGENT_TW_OPENING_SNAPSHOT_CACHE_SECONDS",
                            # The opening-auction price is immutable for the
                            # trading session.  Keep the one causal full-market
                            # observation shared across every model and retry;
                            # the cache key already rolls over by session date.
                            "21600",
                        )
                        or "21600"
                    ),
                ),
                max_parallel_requests=max(
                    1,
                    int(
                        os.getenv(
                            "STOCKAGENT_TW_OPENING_PARALLEL_REQUESTS",
                            "16",
                        )
                        or "16"
                    ),
                ),
                allow_network=allow_network,
                force_missing_retry=force_missing_retry,
            )

        fallback_errors: list[str] = []
        opening_cache_hit = False
        if provisional_reference:
            # Source collection stays with its existing owner. A model deadline
            # must not wait for fan-in, retry the network or log in separately.
            snapshot = fetch_mis_opening(allow_network=False)
            snapshot.transport_timing = {
                **(snapshot.transport_timing or {}),
                "model_reference_policy": opening_model_reference_policy,
                "model_transport_policy": "canonical_received_facts_only_no_network_v1",
            }
            opening_cache_hit = True
        elif require_official_tw_session_open:
            # The paper engine authenticates and resolves Contract V2 at 08:55.
            # Use that already-hot session as the opening source instead of
            # first waiting for a full MIS sweep and then logging in a second
            # Shioaji process. Snapshot.open is accepted by the merge helper
            # only when its exchange timestamp proves today's Taipei session.
            snapshot, opening_cache_hit = _fetch_tw_opening_source(
                requested_symbols, requested_fallback, parquet_root=parquet_root,
                fetch_mis=fetch_mis_opening,
                **({"tw_trading_universe": tw_trading_universe} if tw_trading_universe is not None else {}),
            )
        elif force_fresh and (
            float(tw_latest_quote_cache_seconds) > 0.0
            or bool(tw_latest_quote_force_refresh)
        ):
            # The first 13:30 model refreshes the session-row cache; every
            # following model consumes the exact same received quote rows and
            # requests only universe deltas. This is never enabled for live
            # intraday /signal_now calls, which retain a zero-TTL boundary.
            snapshot = fetch_tw_mis_session_snapshot(
                requested_symbols,
                requested_fallback,
                parquet_root=parquet_root,
                chunk_size=yahoo_chunk_size,
                cache_ttl_seconds=float(tw_latest_quote_cache_seconds),
                max_parallel_requests=16,
                force_refresh=bool(tw_latest_quote_force_refresh),
                allow_network=True,
            )
        else:
            snapshot = fetch_tw_mis_last_prices(
                requested_symbols,
                requested_fallback,
                parquet_root=parquet_root,
                chunk_size=yahoo_chunk_size,
                empty_chunk_retry_attempts=1 if force_fresh else None,
                minimum_response_coverage=(
                    _tw_opening_minimum_coverage() if force_fresh else 1.0
                ),
                max_parallel_requests=16 if force_fresh else None,
                request_timeout_seconds=1.5 if force_fresh else None,
            )
        observed_mask = (
            np.asarray(snapshot.available_mask, dtype=bool)
            if snapshot.available_mask is not None
            else np.zeros((len(requested_symbols),), dtype=bool)
        )
        if observed_mask.shape != (len(requested_symbols),):
            raise ValueError(
                "TW source coverage shape mismatch: "
                f"available={observed_mask.shape} "
                f"expected={(len(requested_symbols),)}"
            )
        source_coverage = (
            float(np.count_nonzero(observed_mask)) / len(requested_symbols)
            if requested_symbols
            else 0.0
        )
        minimum_coverage = _tw_opening_minimum_coverage()
        if source_coverage < minimum_coverage and not provisional_reference:
            missing = np.flatnonzero(~observed_mask)
            if force_fresh and not require_official_tw_session_open:
                try:
                    # Reuse the already healthy simulation-only Shioaji session
                    # owned and contract-warmed by the paper engine. Opening a
                    # Discord-process login at 09:00 adds authentication latency
                    # and consumes a scarce account connection.
                    shared_backup = fetch_shared_day_trade_stock_snapshots(
                        [requested_symbols[int(idx)] for idx in missing],
                        requested_fallback[missing],
                        timeout_seconds=(
                            4.0 if require_official_tw_session_open else None
                        ),
                        purpose=(
                            "opening_signal"
                            if require_official_tw_session_open
                            else "latest_quote"
                        ),
                    )
                    snapshot = _merge_tw_opening_shioaji_fallback(
                        snapshot,
                        shared_backup,
                        missing,
                    )
                    observed_mask = np.asarray(
                        snapshot.available_mask, dtype=bool
                    )
                    missing = np.flatnonzero(~observed_mask)
                except Exception as exc:
                    fallback_errors.append(
                        f"shared_engine_{type(exc).__name__}"
                    )
            try:
                # A zero TTL makes this a causal request boundary.  Shioaji
                # Snapshot accepts at most 500 contracts per call; its provider
                # owns that batching and preserves the response receipt time.
                current_coverage = (
                    float(np.count_nonzero(observed_mask))
                    / len(requested_symbols)
                    if requested_symbols
                    else 0.0
                )
                if missing.size and current_coverage < minimum_coverage:
                    backup = fetch_shioaji_stock_snapshots(
                        [requested_symbols[int(idx)] for idx in missing],
                        requested_fallback[missing],
                        cache_ttl_seconds=0.0,
                    )
                    snapshot = _merge_tw_opening_shioaji_fallback(
                        snapshot,
                        backup,
                        missing,
                    )
            except Exception as exc:
                fallback_errors.append(f"direct_shioaji_{type(exc).__name__}")
        if fallback_errors:
            snapshot.source = (
                f"{snapshot.source}+fallback_unavailable_"
                + "_".join(fallback_errors)
            )
        if snapshot.available_count <= 0 and not require_official_tw_session_open:
            return PriceSnapshot(
                prices=np.asarray(fallback_prices, dtype=np.float64).copy(),
                source=(
                    "panel_close:fallback_tw_mis_unavailable"
                    + (f"+{snapshot.source}" if force_fresh else "")
                ),
                available_count=0,
                available_mask=np.zeros((len(symbols),), dtype=bool),
            )
        if require_official_tw_session_open and not opening_cache_hit and snapshot.available_count > 0:
            seed_tw_opening_snapshot_cache(
                requested_symbols,
                snapshot,
                parquet_root=parquet_root,
            )
        if indices.size != len(symbols):
            # Even an entirely unavailable opening snapshot must be expanded
            # back onto the model axis. Missing evidence is not a shorter model.
            size = len(symbols)

            def expanded(values: np.ndarray | None, *, integer: bool = False):
                if values is None:
                    return None
                fill = 0 if integer else np.nan
                dtype = np.int64 if integer else np.float64
                output = np.full((size,), fill, dtype=dtype)
                output[indices] = np.asarray(values, dtype=dtype)
                return output

            prices = np.asarray(fallback_prices, dtype=np.float64).copy()
            prices[indices] = np.asarray(snapshot.prices, dtype=np.float64)
            available_mask = np.zeros((size,), dtype=bool)
            if snapshot.available_mask is not None:
                available_mask[indices] = np.asarray(
                    snapshot.available_mask, dtype=bool
                )
            snapshot = PriceSnapshot(
                prices=prices,
                source=f"{snapshot.source}+active_universe_subset",
                timestamp=snapshot.timestamp,
                available_count=int(snapshot.available_count),
                requested_count=int(indices.size),
                available_mask=available_mask,
                open_prices=expanded(snapshot.open_prices),
                high_prices=expanded(snapshot.high_prices),
                low_prices=expanded(snapshot.low_prices),
                volumes=expanded(snapshot.volumes),
                upper_limit_prices=expanded(snapshot.upper_limit_prices),
                lower_limit_prices=expanded(snapshot.lower_limit_prices),
                bid_prices=expanded(snapshot.bid_prices),
                ask_prices=expanded(snapshot.ask_prices),
                bid_volumes=expanded(snapshot.bid_volumes),
                ask_volumes=expanded(snapshot.ask_volumes),
                reference_prices=expanded(snapshot.reference_prices),
                timestamps_ms=expanded(snapshot.timestamps_ms, integer=True),
                exchange_timestamps_ms=expanded(
                    snapshot.exchange_timestamps_ms, integer=True
                ),
                no_open_print_timestamps_ms=expanded(snapshot.no_open_print_timestamps_ms, integer=True),
                transport_timing=(
                    dict(snapshot.transport_timing)
                    if isinstance(snapshot.transport_timing, dict)
                    else None
                ),
            )
        return snapshot
    raise ValueError(
        f"price_source must be one of panel/csv/yahoo/tw/shioaji, got {source!r}"
    )


def _write_outputs(result: LiveSignalResult, output_root: str | Path, asof_date: str) -> str:
    import polars as pl

    output_dir = Path(output_root) / str(asof_date)
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "summary.json").write_text(
        json.dumps(result.summary, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    (output_dir / "discord_message.md").write_text(result.message, encoding="utf-8")
    pl.DataFrame(result.weights_rows, infer_schema_length=None).write_parquet(output_dir / "target_weights.parquet")
    pl.DataFrame(result.rebalance_rows, infer_schema_length=None).write_parquet(output_dir / "rebalance.parquet")
    pl.DataFrame(result.decision_rows, infer_schema_length=None).write_parquet(output_dir / "decision_explanations.parquet")
    _write_text_artifacts(result, output_dir)
    return str(output_dir)


def _signal_output_dir(output_root: str | Path, asof_date: str, signal_id: str | None) -> Path:
    root = Path(output_root) / str(asof_date)
    if signal_id:
        return root / str(signal_id)
    return root


def _write_outputs_to_dir(result: LiveSignalResult, output_dir: str | Path) -> str:
    import polars as pl

    path = Path(output_dir)
    path.mkdir(parents=True, exist_ok=True)
    # summary.json is already committed with the immutable execution target.
    # Only the caller writes the final summary after these rich payloads finish.
    (path / "discord_message.md").write_text(result.message, encoding="utf-8")
    # Optional prices/explanation fields can be null throughout the first 100
    # rows. Infer over the complete bounded universe, not a sampled prefix;
    # strict typing still rejects incompatible values rather than dropping them.
    pl.DataFrame(result.weights_rows, infer_schema_length=None).write_parquet(path / "target_weights.parquet")
    pl.DataFrame(result.rebalance_rows, infer_schema_length=None).write_parquet(path / "rebalance.parquet")
    pl.DataFrame(result.decision_rows, infer_schema_length=None).write_parquet(path / "decision_explanations.parquet")
    _write_text_artifacts(result, path)
    return str(path)


def _atomic_write_json(path: Path, payload: dict[str, Any], *, timings=None) -> None:
    """Publish the complete JSON contract; whitespace is not execution data."""
    _atomic_publish_json(path, payload, allow_nan=True, timings=timings)


def _atomic_write_compact_json(path: Path, payload: dict[str, Any], *, timings=None) -> None:
    """Durably publish strict, latency-sensitive local IPC JSON."""
    _atomic_publish_json(path, payload, allow_nan=False, timings=timings)


def _atomic_publish_json(path: Path, payload: dict[str, Any], *, allow_nan: bool,
                         indent: int | None = None, timings=None) -> None:
    """One encoder/writer for signal artifacts and their execution pointer.

    Keep the previous NaN policy of each caller, every field and float value.
    Flush the file before publishing its name and sync the receiving directory
    on Linux. A unique owned temporary cannot collide with another publisher.
    """

    from stockagent.private_json import compact_plain_bytes

    path.parent.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    encoded = ((compact_plain_bytes(payload, allow_nan=allow_nan) if indent is None else
                json.dumps(payload, ensure_ascii=False, indent=indent,
                           allow_nan=allow_nan).encode("utf-8")) + b"\n")
    encoded_at = time.perf_counter()
    temporary = path.with_suffix(path.suffix + f".{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("xb") as handle:
            handle.write(encoded)
            handle.flush()
            flushed_at = time.perf_counter()
            os.fsync(handle.fileno())
            synced_at = time.perf_counter()
        os.replace(temporary, path)
        if (path.name == "latest_signal.json" and payload.get("artifact_complete") is not True
                and isinstance(payload.get("publication_version"), dict)):
            # Both names are in this exact directory. The same already-fsynced
            # payload and the normal directory fsync below commit the head AND
            # its version, without an attribution queue or a second file flush.
            try:
                from .tw_signal_versions import link_published_opening
                link_published_opening(path, payload)
                if timings is not None:
                    timings["opening_version_retained"] = True
            except (OSError, ValueError, TypeError, KeyError):
                import logging
                logging.getLogger(__name__).exception("opening version link deferred; committed head retained")
                if timings is not None:
                    timings["opening_version_retained"] = False
        renamed_at = time.perf_counter()
        if hasattr(os, "O_DIRECTORY"):
            descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        if timings is not None:
            timings.update(encoded_bytes=len(encoded),
                encode_ms=round((encoded_at - started) * 1000, 3),
                write_flush_ms=round((flushed_at - encoded_at) * 1000, 3),
                file_sync_ms=round((synced_at - flushed_at) * 1000, 3),
                rename_ms=round((renamed_at - synced_at) * 1000, 3),
                directory_sync_ms=(round((time.perf_counter() - renamed_at) * 1000, 3)
                                   if hasattr(os, "O_DIRECTORY") else None))
    finally:
        temporary.unlink(missing_ok=True)


def _make_signal_id(market: str, asof_date: str) -> str:
    prefix = str(market or "default").strip() or "default"
    stamp = datetime.now().strftime("%H%M%S")
    return f"{prefix}-{asof_date}-{stamp}-{uuid.uuid4().hex[:6]}"


def _display_zone(timezone_name: str | None) -> ZoneInfo:
    try:
        return ZoneInfo(str(timezone_name or DEFAULT_DISPLAY_TIMEZONE))
    except Exception:
        return ZoneInfo(DEFAULT_DISPLAY_TIMEZONE)


def _now_text(timezone_name: str | None) -> str:
    return datetime.now(_display_zone(timezone_name)).strftime("%Y-%m-%d %H:%M:%S")


def _normalize_daily_bar_time(value: str | None) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    parts = text.split(":")
    try:
        hour = int(parts[0])
        minute = int(parts[1]) if len(parts) > 1 else 0
        second = int(parts[2]) if len(parts) > 2 else 0
    except Exception:
        return None
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None
    return f"{hour:02d}:{minute:02d}:{second:02d}"


def _daily_bar_timestamp(value: str | None, daily_bar_time: str | None) -> str | None:
    if not value:
        return value
    bar_time = _normalize_daily_bar_time(daily_bar_time)
    if bar_time is None:
        return value
    text = str(value).replace("T", " ").strip()
    if len(text) < 10:
        return value
    normalized = text[:19]
    time_part = normalized[11:].strip() if len(normalized) > 10 else ""
    has_non_midnight_time = ":" in time_part and time_part not in {"00:00", "00:00:00"}
    if has_non_midnight_time:
        return normalized
    return f"{text[:10]} {bar_time}"


def _parse_local_datetime(value: str | None, timezone_name: str | None) -> datetime | None:
    text = str(value or "").strip().replace("T", " ")
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text[:19])
    except Exception:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_display_zone(timezone_name))
    return parsed


def _daily_price_timestamp(
    *,
    price_snapshot: PriceSnapshot,
    resolved_asof: str,
    panel_display_date: str | None,
    daily_bar_time: str | None,
    source_timezone: str | None,
    intraday_frequency: bool,
) -> str | None:
    source = str(price_snapshot.source or "").strip().lower()
    if intraday_frequency:
        return price_snapshot.timestamp or panel_display_date
    if source.startswith("panel") or source in {"panel", "close", "panel_close"}:
        return panel_display_date

    close_time = _normalize_daily_bar_time(daily_bar_time)
    asof_dt = _parse_local_datetime(resolved_asof, source_timezone)
    if close_time is not None and asof_dt is not None:
        hour, minute, second = (int(part) for part in close_time.split(":"))
        close_dt = asof_dt.replace(hour=hour, minute=minute, second=second, microsecond=0)
        if asof_dt >= close_dt:
            return close_dt.strftime("%Y-%m-%d %H:%M:%S")
    return price_snapshot.timestamp or resolved_asof


def _opening_price_receipt_timing(
    *,
    price_snapshot: PriceSnapshot,
    observed_mask: np.ndarray,
    required_count: int,
    session_date: str,
    display_timezone: str,
    quote_requested_at: str,
    quote_received_at: str,
    signal_ready_at: str,
    no_print_mask: np.ndarray | None = None,
) -> dict[str, Any]:
    """Measure causal local quote receipt without pretending it is venue RTT."""

    result: dict[str, Any] = {
        "schema_version": 2,
        "clock": "unix_epoch_ms_local_source_result_receipt",
        "measurement_boundary": "09:00_gate_to_local_quote_coverage_to_signal_ready",
        "receipt_scope": "current_snapshot_local_receipts_not_first_session_quorum",
        "input_coverage_basis": "same_session_open_or_observed_no_print" if no_print_mask is not None else "observed_quotes",
        "observed_count": int(np.count_nonzero(observed_mask)),
        "observed_no_print_count": 0,
        "resolved_input_count": int(np.count_nonzero(observed_mask)),
        "timestamped_count": 0,
        "required_count": max(0, int(required_count)),
        "quality": "unavailable",
        "first_receipt_at": None,
        "coverage_receipt_at": None,
        "last_receipt_at": None,
        "first_receipt_from_open_ms": None,
        "coverage_receipt_from_open_ms": None,
        "last_receipt_from_open_ms": None,
        "quote_request_to_coverage_ms": None,
        "coverage_to_quote_response_ms": None,
        "coverage_to_signal_ready_ms": None,
    }
    normalized_mask = np.asarray(observed_mask, dtype=bool)
    if normalized_mask.ndim != 1:
        return result
    if no_print_mask is not None:
        candidate = np.asarray(no_print_mask, dtype=bool)
        if candidate.shape != normalized_mask.shape:
            result["quality"] = "invalid_no_print_mask"
            return result
        # Use exactly the canonical input proof, never absence of a price or
        # volume alone. This changes timing only, not sizing/execution masks.
        absence = candidate & ~normalized_mask & tw_session_no_open_print_mask(
            price_snapshot, session_date=session_date,
        )
        result["observed_no_print_count"] = int(np.count_nonzero(absence))
        normalized_mask = normalized_mask | absence
        result["resolved_input_count"] = int(np.count_nonzero(normalized_mask))
    values = price_snapshot.timestamps_ms
    if values is None:
        return result
    try:
        timestamps = np.asarray(values, dtype=np.int64)
    except (TypeError, ValueError, OverflowError):
        result["quality"] = "invalid_receipt_timestamps"
        return result
    if timestamps.shape != normalized_mask.shape:
        return result
    ordered = np.sort(timestamps[normalized_mask & (timestamps > 0)])
    result["timestamped_count"] = int(ordered.size)
    required = max(0, int(required_count))
    if ordered.size <= 0 or required <= 0 or ordered.size < required:
        result["quality"] = "insufficient_timestamped_coverage"
        return result

    zone = ZoneInfo(display_timezone or DEFAULT_DISPLAY_TIMEZONE)
    try:
        gate = datetime.fromisoformat(f"{session_date}T09:00:00").replace(
            tzinfo=zone
        )

        def parsed_wall(value: str) -> datetime:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=zone)

        requested = parsed_wall(quote_requested_at)
        received = parsed_wall(quote_received_at)
        ready = parsed_wall(signal_ready_at)
    except (TypeError, ValueError):
        result["quality"] = "invalid_wall_clock"
        return result

    try:
        first = datetime.fromtimestamp(int(ordered[0]) / 1000.0, tz=timezone.utc)
        coverage = datetime.fromtimestamp(int(ordered[required - 1]) / 1000.0, tz=timezone.utc)
        last = datetime.fromtimestamp(int(ordered[-1]) / 1000.0, tz=timezone.utc)
    except (OSError, OverflowError, ValueError):
        result["quality"] = "invalid_receipt_timestamps"
        return result
    if not (gate <= first <= coverage <= last <= received <= ready and requested <= received):
        result["quality"] = "invalid_receipt_clock_order"
        return result
    reused_snapshot = coverage < requested

    def milliseconds(later: datetime, earlier: datetime) -> float:
        return round((later - earlier).total_seconds() * 1000.0, 3)

    result.update(
        {
            "quality": "observed_reused_snapshot" if reused_snapshot else "observed",
            "first_receipt_at": first.astimezone(zone).isoformat(
                timespec="milliseconds"
            ),
            "coverage_receipt_at": coverage.astimezone(zone).isoformat(
                timespec="milliseconds"
            ),
            "last_receipt_at": last.astimezone(zone).isoformat(
                timespec="milliseconds"
            ),
            "first_receipt_from_open_ms": milliseconds(first, gate),
            "coverage_receipt_from_open_ms": milliseconds(coverage, gate),
            "last_receipt_from_open_ms": milliseconds(last, gate),
            # A later mode may reuse the first mode's opening snapshot. Its
            # local receipt precedes this mode's quote request, so these two
            # durations do not describe this request's transport latency.
            "quote_request_to_coverage_ms": None if reused_snapshot else milliseconds(coverage, requested),
            "coverage_to_quote_response_ms": None if reused_snapshot else milliseconds(received, coverage),
            "coverage_to_signal_ready_ms": milliseconds(ready, coverage),
        }
    )
    return result


def _snapshot_local_timestamp(
    snapshot: PriceSnapshot,
    *,
    timezone_name: str | None,
    fallback: str,
) -> str:
    raw = str(snapshot.timestamp or fallback).strip()
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except Exception:
        parsed = None
    if parsed is None:
        return raw
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_display_zone(timezone_name))
    return parsed.astimezone(_display_zone(timezone_name)).strftime("%Y-%m-%d %H:%M:%S")


def _last_completed_trade_reference(panel: PanelData, panel_idx: int) -> tuple[np.ndarray, np.ndarray]:
    """Last real completed-session close, not an auction reference or midpoint.

    Resolve once per immutable panel/row (including preopen warmup), scan only
    unresolved symbols backwards. ``alive_mask`` is observation coverage, not
    proof of listing/delisting; a missing day must not erase the last trade.
    Missing volume cannot prove a trade. No quote/fill/source row is modified.
    """
    closes = panel.close_prices
    volumes = getattr(panel, "daily_volumes", None)
    alive = getattr(panel, "alive_mask", None)
    dates = panel.dates
    sources = (closes, volumes, alive, dates)
    key = (*map(id, sources), int(panel_idx))
    if not all(isinstance(source, np.ndarray) for source in sources):
        return _compute_last_completed_trade_reference(panel, panel_idx)

    def valid(entry):
        return (all(ref() is source for ref, source in zip(entry[0], sources))
                and all(values.shape == (panel.num_symbols,) for values in entry[1]))

    def build(_report):
        result = _compute_last_completed_trade_reference(panel, panel_idx)
        return (tuple(weakref.ref(source) for source in sources), result), False, "last_real_trade"

    entry, _hit, _tier = _shared_live_panel_build(
        key, build, cache=_LIVE_LAST_TRADE_REFERENCE_CACHE,
        max_entries=_LIVE_MODEL_INPUT_CACHE_MAX_ENTRIES, cache_valid=valid,
    )
    return entry[1]


def _compute_last_completed_trade_reference(panel, panel_idx):
    closes, volumes = panel.close_prices, getattr(panel, "daily_volumes", None)
    alive, dates = getattr(panel, "alive_mask", None), panel.dates
    size = panel.num_symbols
    prices = np.full(size, np.nan, dtype=np.float64)
    trade_dates = np.full(size, np.datetime64("NaT"), dtype="datetime64[D]")
    if volumes is not None and alive is not None:
        if (np.shape(closes) != np.shape(volumes) or np.shape(alive) != np.shape(closes)
                or np.shape(closes) != (len(dates), size) or not 0 <= panel_idx < len(dates)):
            raise ValueError("last-trade reference requires aligned completed panel rows")
        pending = np.ones(size, dtype=bool)
        for row in range(panel_idx, -1, -1):
            indices = np.flatnonzero(pending)
            if not indices.size:
                break
            values = np.asarray(closes[row])[indices]
            quantities = np.asarray(volumes[row])[indices]
            good = (np.asarray(alive[row], dtype=bool)[indices] & np.isfinite(values)
                    & (values > 0.) & np.isfinite(quantities) & (quantities > 0.))
            selected = indices[good]
            prices[selected] = values[good]
            trade_dates[selected] = np.datetime64(dates[row], "D")
            pending[selected] = False
    prices.flags.writeable = trade_dates.flags.writeable = False
    return prices, trade_dates


def _day_trade_live_model_window(
    panel: PanelData,
    *,
    panel_idx: int,
    lookback: int,
    price_snapshot: PriceSnapshot,
    resolved_asof: str,
    source_timezone: str | None,
    base_model_window: np.ndarray | FactorizedLiveWindow | None = None,
    model_observation: str = "session_open",
    opening_reference_policy: str = OPENING_OBSERVED_REFERENCE_POLICY,
    preopen_quote_priority: bool = False,
    defer_dense_overlay: bool = False,
    counterfactual_official_open_session: str | None = None,
) -> tuple[np.ndarray | FactorizedLiveWindow, str, str, bool, np.ndarray]:
    """Build a same-session observation without inventing a completed daily bar.

    ``session_open`` is the 09:00 model observation contract, not a fill. The explicit
    ``latest_quote`` mode replaces the live gap input with the freshly observed
    last-price gap.  It remains non-opening for the day-trade executor, while a
    distinct close-to-next-open paper adapter may consume it at its own 13:25
    decision gate.
    """

    observation = str(model_observation or "session_open").strip().lower()
    reference_policy = _opening_reference_policy(opening_reference_policy, observation=observation)
    if observation not in {"session_open", "latest_quote"}:
        raise ValueError(
            "day_trade_model_observation must be session_open or latest_quote, "
            f"got {model_observation!r}"
        )

    start = int(panel_idx) - int(lookback) + 1
    base = (
        (base_model_window if getattr(base_model_window, "_stockagent_factorized_live_window", False)
         else np.asarray(base_model_window, dtype=np.float32))
        if base_model_window is not None
        else np.nan_to_num(
            panel.features[start : panel_idx + 1],
            nan=0.0,
            posinf=0.0,
            neginf=0.0,
        ).astype(np.float32, copy=False)
    )
    expected_shape = (
        int(lookback),
        int(panel.num_symbols),
        len(panel.feature_names),
    )
    if tuple(base.shape) != expected_shape:
        raise ValueError(
            "day-trade model input contract mismatch: "
            f"window={tuple(base.shape)} expected={expected_shape}; "
            "refusing to reuse a normalized window from another panel/schema"
        )
    feature_cutoff = _date_string(panel.dates[panel_idx])
    source = str(price_snapshot.source or "").strip().lower()
    # Warm the small provenance projection before 09:00 as well as reusing it
    # after quotes arrive. It is separate from model feature normalization.
    last_trades = _last_completed_trade_reference(panel, panel_idx)[0] if observation == "session_open" else None
    if source.startswith("panel"):
        if preopen_quote_priority and DAY_TRADE_OPEN_GAP_FEATURE in panel.feature_names:
            # Private acquisition preview, not the formal 09:00 decision. Reuse
            # this warmup inference with last-known trade / prior-close inputs;
            # a historical next-session open must never leak into its last row.
            closes = np.asarray(panel.close_prices[panel_idx], dtype=np.float64)
            usable = np.isfinite(last_trades) & (last_trades > 0) & np.isfinite(closes) & (closes > 0)
            gap = np.zeros(panel.num_symbols, dtype=np.float64)
            gap[usable] = np.log(last_trades[usable] / closes[usable])
            gap[~np.isfinite(gap) | (np.abs(gap) > TW_MAX_ABS_DAILY_PRICE_LOG_RETURN)] = 0.
            gap = gap.astype(np.float32)
            index = panel.feature_names.index(DAY_TRADE_OPEN_GAP_FEATURE)
            if getattr(base, "_stockagent_factorized_live_window", False):
                base = base.with_last_feature(index, gap)
            elif defer_dense_overlay and not base.flags.writeable and base.flags.c_contiguous:
                gap.flags.writeable = False
                base = DenseOpeningWindow(base, index, gap)
            else:
                base = base.copy()
                base[-1, :, index] = gap
        return base, feature_cutoff, feature_cutoff, False, np.zeros((panel.num_symbols,), dtype=bool)

    decision_time = _snapshot_local_timestamp(
        price_snapshot,
        timezone_name=source_timezone,
        fallback=resolved_asof,
    )
    if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY:
        # The model's decision clock is not the last quote's receipt clock.
        # Keep the source timestamp untouched, even if every source is absent.
        decision = datetime.fromisoformat(resolved_asof.replace("Z", "+00:00"))
        decision = decision.replace(tzinfo=_display_zone(source_timezone)) if decision.tzinfo is None else decision
        decision_time = decision.astimezone(_display_zone(source_timezone)).strftime("%Y-%m-%d %H:%M:%S")
    live_session = decision_time[:10] > feature_cutoff[:10]
    if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY and (
            not live_session or decision_time[11:19] < "09:00:00"):
        raise ValueError("provisional opening references require a later session at or after 09:00")
    observed_open = np.zeros((panel.num_symbols,), dtype=bool)
    if not live_session:
        return base, feature_cutoff, decision_time, False, observed_open

    observed_prices = (
        price_snapshot.open_prices
        if observation == "session_open"
        else price_snapshot.prices
    )
    if observed_prices is None:
        # Explicit no-first-print evidence may still carry a reference when
        # the provider has no opening-price column at all.
        observed_prices = np.full(panel.num_symbols, np.nan)
    observed_prices_np = np.asarray(observed_prices, dtype=np.float64)
    if observed_prices_np.shape != (panel.num_symbols,):
        raise ValueError(
            "day-trade live observation shape mismatch: "
            f"prices={observed_prices_np.shape} expected={(panel.num_symbols,)}"
        )
    closes_np = np.asarray(panel.close_prices[panel_idx], dtype=np.float64)
    # Training's opening-gap ABI uses the immediately preceding panel row's
    # close and zero-fills when it is absent.  A last real trade from an older
    # session remains a valid *price reference*, but is not a substitute gap
    # denominator: a suspension or capital reduction can change the price basis.
    reference_closes = closes_np
    observed_open = (
        np.isfinite(observed_prices_np)
        & (observed_prices_np > 0.0)
    )
    if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY:
        # This policy decouples decision time from the latest source receipt.
        # A prior-session or trial open must not become fresh merely because
        # the model now has an independently valid 09:00 decision clock.
        if counterfactual_official_open_session is None:
            observed_open &= tw_session_open_observed_mask(price_snapshot, session_date=decision_time[:10])
        else:
            # A dated official daily row can identify that session's open in a
            # retrospective scenario, but it cannot prove when the first
            # print arrived. Never turn the date into a fake exchange clock.
            if (not str(price_snapshot.source).startswith("csv:")
                    or counterfactual_official_open_session != decision_time[:10]
                    or price_snapshot.available_mask is None):
                raise ValueError("counterfactual official open requires a same-session CSV observation mask")
            available = np.asarray(price_snapshot.available_mask, dtype=bool)
            if available.shape != (panel.num_symbols,):
                raise ValueError("counterfactual official open availability shape mismatch")
            observed_open &= available
    if observation == "latest_quote":
        # ``prices`` contains panel-close fallbacks for unresolved rows.  Only
        # provider-observed rows may enter a latest-quote inference.
        available = price_snapshot.available_mask
        observed_open &= (
            np.asarray(available, dtype=bool)
            if available is not None
            else np.zeros((panel.num_symbols,), dtype=bool)
        )
        # Delivery time measures latency; the source timestamp establishes
        # the quote session. A newly received yesterday-close is not fresh.
        timestamps = price_snapshot.exchange_timestamps_ms
        if timestamps is None:
            timestamps = price_snapshot.timestamps_ms
        if timestamps is None:
            observed_open &= False
        else:
            timestamps_np = np.asarray(timestamps, dtype=np.int64)
            if timestamps_np.shape != (panel.num_symbols,):
                raise ValueError(
                    "day-trade latest quote timestamp shape mismatch: "
                    f"timestamps={timestamps_np.shape} "
                    f"expected={(panel.num_symbols,)}"
                )
            decision_date = decision_time[:10]
            same_session = np.asarray(
                [
                    timestamp_ms > 0
                    and datetime.fromtimestamp(
                        int(timestamp_ms) / 1000.0,
                        tz=timezone.utc,
                    )
                    .astimezone(_display_zone(source_timezone))
                    .date()
                    .isoformat()
                    == decision_date
                    for timestamp_ms in timestamps_np
                ],
                dtype=bool,
            )
            observed_open &= same_session
    try:
        gap_idx = panel.feature_names.index(DAY_TRADE_OPEN_GAP_FEATURE)
    except ValueError:
        return base, feature_cutoff, decision_time, True, observed_open
    # A source-proven no-first-print carries the LAST REAL completed trade,
    # which can predate yesterday. A zero-volume adjusted reference/midpoint
    # is not a trade. The explicitly selected provisional policy can also use
    # that reference for unknown MODEL inputs, without acquiring a no-print
    # proof, source coverage or execution eligibility.
    # The cached training panel stores both next-session open and previous
    # close as FP32 before the opening-gap calculation.  Preserve the source
    # quote itself for execution/provenance, but use the same representation
    # here; casting only the final logarithm gives different model input bits.
    with np.errstate(over="ignore", invalid="ignore"):
        model_observed_prices = observed_prices_np.astype(np.float32).astype(np.float64)
    gap = np.zeros((panel.num_symbols,), dtype=np.float64)
    computable_gap = (observed_open & np.isfinite(model_observed_prices) & (model_observed_prices > 0.0)
                      & np.isfinite(reference_closes) & (reference_closes > 0.0))
    gap[computable_gap] = np.log(
        model_observed_prices[computable_gap] / reference_closes[computable_gap]
    )
    if observation == "session_open":
        no_print_proof = tw_session_no_open_print_mask(price_snapshot, session_date=decision_time[:10])
        carried = ((no_print_proof | _provisional_opening_reference_mask(
            policy=reference_policy, last_trades=last_trades,
            observed_open=observed_open, no_print_proof=no_print_proof))
            & ~observed_open & np.isfinite(last_trades) & (last_trades > 0.0))
        carried &= np.isfinite(reference_closes) & (reference_closes > 0.0)
        gap[carried] = np.log(last_trades[carried] / reference_closes[carried])
    # Use the training panel's exact sanitizer, including exceptional
    # instruments without ordinary limits; do not introduce a new live ABI.
    gap[~np.isfinite(gap) | (np.abs(gap) > TW_MAX_ABS_DAILY_PRICE_LOG_RETURN)] = 0.0
    gap = gap.astype(np.float32)
    if getattr(base, "_stockagent_factorized_live_window", False):
        window = base.with_last_feature(gap_idx, gap)
    elif defer_dense_overlay and not base.flags.writeable and base.flags.c_contiguous:
        gap.flags.writeable = False
        window = DenseOpeningWindow(base, gap_idx, gap)
    else:
        window = base.copy()
        window[-1, :, gap_idx] = gap
    return window, feature_cutoff, decision_time, True, observed_open


def _apply_futures_preview_feature(window, panel: PanelData, mask: np.ndarray, cut):
    """Replace only the last-row gap on the existing normalized preview axis."""
    from stockagent.live.tw_day_trade_daily_references import PreparedReferencePending
    from stockagent.live.tw_day_trade_futures_preview import CONTRACT

    if DAY_TRADE_OPEN_GAP_FEATURE not in panel.feature_names:
        raise PreparedReferencePending("checkpoint does not use the opening-gap feature")
    feature = panel.feature_names.index(DAY_TRADE_OPEN_GAP_FEATURE)
    gaps = {row.subscription.symbol: row.gap for row in cut.prints}
    indices, values = [], []
    for index, symbol in enumerate(panel.symbols):
        symbol = str(symbol).upper().removesuffix(".TW").removesuffix(".TWO")
        gap = gaps.get(symbol)
        if mask[index] and gap is not None and abs(gap) <= TW_MAX_ABS_DAILY_PRICE_LOG_RETURN:
            indices.append(index)
            values.append(gap)
    if not indices:
        raise PreparedReferencePending("no accepted futures ticks on this checkpoint's usable axis")
    factorized = getattr(window, "_stockagent_factorized_live_window", False)
    # Read one contiguous last-row feature slice. Both the immutable base and
    # the engine's true cash-opening tensor remain completely untouched.
    column = np.array(window[-1][:, feature], dtype=np.float32, copy=True)
    column[indices] = values
    column.flags.writeable = False
    result = (window.with_last_feature(feature, column) if factorized
              else DenseOpeningWindow(window, feature, column))
    return result, {
        "contract": CONTRACT, "input_generation": cut.generation, "used_count": len(indices),
        "observed_count": len(cut.prints), "subscription_count": cut.subscribed_count,
    }


def _session_rule_source_identity(rule_root: str, parquet_root: str) -> tuple:
    paths = [Path(rule_root) / f"{v}_day_trade_eligibility.parquet" for v in ("twse", "tpex")]
    paths.append(Path(parquet_root) / "symbols.csv")
    return tuple((s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
                 for path in paths for s in [path.stat()])


def _session_day_trade_rule_universe(rule_root, parquet_root, session_date, source_identity):
    """One accepted source generation, independently projected onto each model axis.

    Six ordered checkpoint universes must not scan the same two Parquets six
    times. The canonical eligibility loader still owns all membership, venue,
    short-sale and coverage semantics. No TTL, quote or model output is cached.
    """
    from stockagent.live.tw_day_trade_simulation import load_live_eligibility, load_symbol_metadata

    key = (rule_root, parquet_root, session_date, source_identity)

    def build(_report):
        metadata = load_symbol_metadata(Path(parquet_root))
        rules, coverage = load_live_eligibility(
            rule_data_dir=Path(rule_root), parquet_root=Path(parquet_root),
            symbols=tuple(metadata), trading_date=date.fromisoformat(session_date),
            require_latest=False,
        )
        if not all(bool(item.get("covered")) for item in coverage.values()):
            raise RuntimeError(f"exact-session model eligibility unavailable: {coverage}")
        if _session_rule_source_identity(rule_root, parquet_root) != source_identity:
            raise RuntimeError("exact-session eligibility source changed during preparation")
        return (rules, coverage), False, "session_rule_source"

    entry, _hit, _tier = _shared_live_panel_build(
        key, build, cache=_LIVE_SESSION_RULE_SOURCE_CACHE, max_entries=8,
    )
    if _session_rule_source_identity(rule_root, parquet_root) != source_identity:
        raise RuntimeError("exact-session eligibility source changed during preparation")
    return entry


@lru_cache(maxsize=16)
def _cached_session_day_trade_rules(
    rule_root: str,
    parquet_root: str,
    symbols: tuple[str, ...],
    session_date: str,
    source_identity: tuple[tuple[int, ...], ...],
) -> tuple[np.ndarray, np.ndarray, dict[str, Any]]:
    # File identity is part of the key: source acceptance/replacement must
    # invalidate the hot cache. Failures are never cached by lru_cache.
    rules, coverage = _session_day_trade_rule_universe(
        rule_root, parquet_root, session_date, source_identity,
    )
    # An unknown symbol keeps the canonical unknown-venue/false policy. It
    # must not inherit another model's axis or become eligible by position.
    eligible = np.asarray([s in rules and rules[s].covered and rules[s].eligible for s in symbols], dtype=bool)
    short = np.asarray([s in rules and rules[s].short_open for s in symbols], dtype=bool)
    return eligible, short, {"source": "official_exact_session", "coverage": coverage}


def _day_trade_model_eligibility(
    panel: PanelData, *, session_date: str, parquet_root: str | Path,
    rule_data_dir: str | Path | None = None,
) -> tuple[np.ndarray, np.ndarray, dict[str, Any]]:
    """Match training's policy universe, never a future fill-availability mask.

    Completed-session inference uses that session, not tomorrow's eligibility.
    Historical replay may use the exact dated panel row. Opening inference
    loads the accepted same-session rules because its feature panel ends at t-1.
    Observed opening prices/limits/depth remain separate executor constraints.
    """
    idx = _find_panel_date_index(panel, session_date)
    if idx is not None and panel.day_trade_eligible_mask is not None:
        eligible = np.asarray(panel.day_trade_eligible_mask[idx], dtype=bool).copy()
        # A directional panel mask may also encode realized open/close limits.
        # It is executor-only and MUST NOT change cross-stock model attention.
        short = (
            np.asarray(panel.day_trade_can_sell_open_mask[idx], dtype=bool).copy()
            if panel.day_trade_can_sell_open_mask is not None else eligible.copy()
        )
        return eligible, short, {"source": "exact_session_panel", "session_date": session_date}
    from stockagent.live.tw_day_trade_simulation import resolve_day_trade_rule_data_dir

    root = resolve_day_trade_rule_data_dir(
        rule_data_dir, parquet_root=Path(parquet_root), repo_root=Path(__file__).resolve().parents[2],
    )
    identity = _session_rule_source_identity(str(root), str(parquet_root))
    eligible, short, proof = _cached_session_day_trade_rules(
        str(root.resolve()), str(Path(parquet_root).resolve()), tuple(panel.symbols),
        str(session_date)[:10], identity,
    )
    # An axis-cache hit does not enter the shared builder; fence that path too.
    if _session_rule_source_identity(str(root), str(parquet_root)) != identity:
        raise RuntimeError("exact-session eligibility source changed during projection")
    return eligible.copy(), short.copy(), deepcopy(proof)


def _day_trade_same_session_quote_observed_mask(
    price_snapshot: PriceSnapshot,
    observed_open: np.ndarray,
) -> np.ndarray:
    """Separate quote-source coverage from the occurrence of an opening trade.

    Live TW adapters receipt observations in the current process/session.  A
    returned MIS/Shioaji row therefore proves the source answered even when an
    illiquid instrument has no official ``open`` yet.  The missing open remains
    false and is still excluded from the model and execution masks.
    """

    open_mask = np.asarray(observed_open, dtype=bool)
    available = price_snapshot.available_mask
    if available is None:
        return open_mask.copy()
    available_mask = np.asarray(available, dtype=bool)
    if available_mask.shape != open_mask.shape:
        raise ValueError(
            "day-trade quote coverage shape mismatch: "
            f"available={available_mask.shape} expected={open_mask.shape}"
        )
    return available_mask | open_mask


def _decision_weights_timestamp(
    *,
    panel_data_date: str,
    resolved_asof: str,
    uses_realtime_daily_prices: bool,
) -> str:
    if uses_realtime_daily_prices:
        return str(resolved_asof)
    return str(panel_data_date)


def _finite_float_or_none(value: Any) -> float | None:
    try:
        number = float(value)
    except Exception:
        return None
    if not math.isfinite(number):
        return None
    return number


def _finite_float_column(values: np.ndarray) -> list[float | None]:
    """Build one nullable output column without per-symbol NumPy ufunc calls.

    This preserves float64 and signed zero. It is only an output projection;
    source arrays, financial reductions and missing-price masks are unchanged.
    """
    column = np.asarray(values, dtype=np.float64)
    if column.ndim != 1:
        raise ValueError("finite float column must have one symbol axis")
    result = column.tolist()
    for index in np.flatnonzero(~np.isfinite(column)):
        result[int(index)] = None
    return result


def _position_stock_return(weight: float, price_return: float | None) -> float | None:
    raw_return = _finite_float_or_none(price_return)
    if raw_return is None:
        return None
    position = _finite_float_or_none(weight)
    if position is None:
        return None
    if abs(position) < 1e-12:
        return 0.0
    return raw_return if position > 0.0 else -raw_return


def _position_portfolio_contribution(weight: float, price_return: float | None) -> float | None:
    raw_return = _finite_float_or_none(price_return)
    position = _finite_float_or_none(weight)
    if raw_return is None or position is None:
        return None
    return position * raw_return


def _position_returns_for_finite_price(
    weight: float, price_return: float | None,
) -> tuple[float | None, float | None]:
    """Project both position returns from the already-sanitized price column.

    The caller supplies a Python float weight and a finite Python float (or
    None) from ``_finite_float_column``. Keep the original scalar operations,
    including signed zero and the small-position rule; this is not a financial
    reduction or a new missing-price policy.
    """
    if price_return is None or not math.isfinite(weight):
        return None, None
    stock_return = (0.0 if abs(weight) < 1e-12 else
                    price_return if weight > 0.0 else -price_return)
    return stock_return, weight * price_return


def _fmt_md_value(value: Any, *, pct: bool = False, digits: int = 4) -> str:
    # Rows already contain Python float scalars in the usual reporting path.
    # Keep the general conversion fallback for other callers and the exact
    # non-finite/text escaping contract; do not re-convert each scalar.
    number = (value if math.isfinite(value) else None) if type(value) is float else _finite_float_or_none(value)
    if number is None:
        text = "" if value is None else str(value)
    elif pct:
        text = f"{number * 100:.{digits}f}%"
    else:
        text = f"{number:.{digits}f}"
    return text.replace("|", "\\|").replace("\n", " ")


def _fmt_md_text(value: Any) -> str:
    text = "" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ")


def _aux_scalar_by_symbol(
    aux: dict[str, torch.Tensor] | None,
    key: str,
    symbol_count: int,
    *,
    reduction: str = "mean",
) -> np.ndarray | None:
    if aux is None:
        return None
    tensor = aux.get(key)
    if tensor is None:
        return None
    try:
        arr = tensor[0].detach().float().cpu().numpy().astype(np.float64)
    except Exception:
        return None
    if arr.ndim == 0:
        return None
    if arr.shape[0] != int(symbol_count):
        return None
    if arr.ndim == 1:
        out = arr
    elif reduction == "norm":
        out = np.linalg.norm(arr.reshape((arr.shape[0], -1)), axis=1)
    else:
        out = np.nanmean(arr.reshape((arr.shape[0], -1)), axis=1)
    return np.asarray(out, dtype=np.float64)


def _abs_rank(values: np.ndarray | None, symbol_count: int) -> np.ndarray:
    ranks = np.zeros((int(symbol_count),), dtype=np.int64)
    if values is None:
        return ranks
    arr = np.nan_to_num(np.asarray(values, dtype=np.float64), nan=0.0, posinf=0.0, neginf=0.0)
    order = np.argsort(-np.abs(arr))
    ranks[order] = np.arange(1, len(order) + 1, dtype=np.int64)
    return ranks


def _constraint_note(
    *,
    tradable: bool,
    can_buy: bool,
    can_sell: bool,
    current_weight: float,
    target_weight: float,
) -> str:
    if not tradable:
        return "not_tradable"
    if target_weight > current_weight and not can_buy:
        return "buy_blocked"
    if target_weight < current_weight and not can_sell:
        return "sell_blocked"
    return ""


def _position_status(
    *,
    tradable: bool,
    current_weight: float,
    target_weight: float,
    model_weight: float,
    eps: float = 1e-9,
) -> str:
    current_active = abs(float(current_weight)) > float(eps)
    target_active = abs(float(target_weight)) > float(eps)
    model_active = abs(float(model_weight)) > float(eps)
    if not tradable:
        if current_active or target_active:
            return "locked_untradable"
        return "untradable"
    if target_active:
        return "active"
    if model_active:
        return "model_flattened_by_constraints"
    return "flat"


def _decision_reason(action: str, score: float | None, model_weight: float, constraint: str) -> str:
    pieces: list[str] = []
    if score is None:
        pieces.append("score_unavailable")
    elif score > 0.0:
        pieces.append("positive_score")
    elif score < 0.0:
        pieces.append("negative_score")
    else:
        pieces.append("neutral_score")
    if model_weight > 0.0:
        pieces.append("model_long")
    elif model_weight < 0.0:
        pieces.append("model_short")
    else:
        pieces.append("model_flat")
    pieces.append(f"action_{action.lower()}")
    if constraint:
        pieces.append(constraint)
    return "; ".join(pieces)


def _build_decision_rows(
    *,
    symbols: list[str],
    symbol_names: dict[str, str],
    asof_date: str,
    panel_date: str,
    model_weights: np.ndarray,
    current_weights: np.ndarray,
    target_weights: np.ndarray,
    scores: np.ndarray | None,
    current_prices: np.ndarray,
    base_prices: np.ndarray,
    price_returns: np.ndarray,
    tradable_mask: np.ndarray,
    can_buy_mask: np.ndarray,
    can_sell_mask: np.ndarray,
    aux: dict[str, torch.Tensor] | None,
    raw_scores: np.ndarray | None = None,
    weight_rows_by_symbol: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    symbol_count = len(symbols)
    score_arr = None
    if scores is not None:
        score_arr = np.asarray(scores, dtype=np.float64)
    raw_score_arr = None
    if raw_scores is not None:
        raw_score_arr = np.asarray(raw_scores, dtype=np.float64)
    score_ranks = _abs_rank(score_arr, symbol_count)
    raw_score_ranks = _abs_rank(raw_score_arr, symbol_count)
    target_ranks = _abs_rank(target_weights, symbol_count)
    gate = _aux_scalar_by_symbol(aux, "stock_market_gate", symbol_count, reduction="mean")
    market_delta_norm = _aux_scalar_by_symbol(aux, "z_market_delta", symbol_count, reduction="norm")

    # Convert immutable one-dimensional output views once, rather than create
    # NumPy scalar objects repeatedly in the Python row loop. These are not
    # model inputs or reduced values; float64 and signed zero remain unchanged.
    current_column = np.asarray(current_weights, dtype=np.float64).tolist()
    target_column = np.asarray(target_weights, dtype=np.float64).tolist()
    model_column = np.asarray(model_weights, dtype=np.float64).tolist()
    tradable_column = np.asarray(tradable_mask, dtype=bool).tolist()
    buy_column = np.asarray(can_buy_mask, dtype=bool).tolist()
    sell_column = np.asarray(can_sell_mask, dtype=bool).tolist()
    gate_column = _finite_float_column(gate) if gate is not None else None
    market_delta_column = _finite_float_column(market_delta_norm) if market_delta_norm is not None else None
    score_ranks, raw_score_ranks, target_ranks = (
        ranks.tolist() for ranks in (score_ranks, raw_score_ranks, target_ranks))

    rows: list[dict[str, Any]] = []
    for idx, symbol in enumerate(symbols):
        meta = weight_rows_by_symbol[str(symbol)] if weight_rows_by_symbol is not None else None
        current_weight = current_column[idx]
        target_weight = target_column[idx]
        model_weight = model_column[idx]
        current_price = meta["current_price"] if meta is not None else _finite_float_or_none(current_prices[idx])
        tradable = tradable_column[idx]
        can_buy = buy_column[idx]
        can_sell = sell_column[idx]
        delta_weight = float(target_weight - current_weight)
        # The metadata is produced from these same weights in this inference.
        # Do not classify an identical symbol/action again for its second view.
        action = meta["action"] if meta is not None else classify_rebalance_action(
            current_weight, target_weight, delta_weight=delta_weight)
        score = (meta["score"] if meta is not None else _finite_float_or_none(score_arr[idx])) if score_arr is not None else None
        raw_score = (
            (meta["raw_score"] if meta is not None else _finite_float_or_none(raw_score_arr[idx]))
            if raw_score_arr is not None
            else score
        )
        raw_price_return = meta["price_return"] if meta is not None else _finite_float_or_none(price_returns[idx])
        constraint = _constraint_note(
            tradable=tradable,
            can_buy=can_buy,
            can_sell=can_sell,
            current_weight=current_weight,
            target_weight=target_weight,
        )
        rows.append(
            {
                "date": asof_date,
                "panel_date": panel_date,
                "symbol": str(symbol),
                "name": str(symbol_names.get(str(symbol), "")),
                "action": action,
                "decision_reason": _decision_reason(action, score, model_weight, constraint),
                "constraint": constraint,
                "score": score,
                "raw_score": raw_score,
                "abs_score_rank": score_ranks[idx],
                "abs_raw_score_rank": raw_score_ranks[idx],
                "model_weight": model_weight,
                "current_weight": current_weight,
                "target_weight": target_weight,
                "delta_weight": delta_weight,
                "abs_delta_weight": abs(delta_weight),
                "abs_target_rank": target_ranks[idx],
                "trade_price": current_price,
                "current_price": current_price,
                "base_price": meta["base_price"] if meta is not None else _finite_float_or_none(base_prices[idx]),
                "price_return": raw_price_return,
                "stock_return": meta["stock_return"] if meta is not None else _position_stock_return(current_weight, raw_price_return),
                "portfolio_contribution": meta["portfolio_contribution"] if meta is not None else _position_portfolio_contribution(current_weight, raw_price_return),
                "tradable": tradable,
                "can_buy": can_buy,
                "can_sell": can_sell,
                "position_status": meta["position_status"] if meta is not None else _position_status(
                    tradable=tradable,
                    current_weight=current_weight,
                    target_weight=target_weight,
                    model_weight=model_weight,
                ),
                "stock_market_gate": gate_column[idx] if gate_column is not None else None,
                "market_delta_norm": market_delta_column[idx] if market_delta_column is not None else None,
            }
        )
    rows.sort(
        key=lambda row: (
            float(row.get("abs_delta_weight") or 0.0),
            abs(float(row.get("target_weight") or 0.0)),
            abs(float(row.get("score") or 0.0)),
        ),
        reverse=True,
    )
    return rows


def _top_position_rows_from_weights(rows: list[dict[str, Any]], top_n: int) -> list[dict[str, Any]]:
    limit = max(0, int(top_n))
    if limit == 0:
        return []
    sorted_rows = sorted(
        rows,
        key=lambda row: (
            abs(float(row.get("target_weight") or 0.0)),
            abs(float(row.get("current_weight") or 0.0)),
            abs(float(row.get("delta_weight") or 0.0)),
        ),
        reverse=True,
    )
    out: list[dict[str, Any]] = []
    for row in sorted_rows:
        weight = float(row.get("target_weight") or 0.0)
        if not is_display_position_row(row):
            continue
        out.append(
            {
                "symbol": str(row.get("symbol") or ""),
                "name": str(row.get("name") or ""),
                "weight": weight,
                "abs_weight": abs(weight),
                "current_weight": float(row.get("current_weight") or 0.0),
                "target_weight": weight,
                "delta_weight": float(row.get("delta_weight") or 0.0),
                "current_price": row.get("current_price"),
                "open_price": row.get("open_price"),
                "model_weight": float(row.get("model_weight") or 0.0),
                "score": row.get("score"),
                "raw_score": row.get("raw_score", row.get("score")),
                "abs_raw_score_rank": row.get("abs_raw_score_rank"),
                "tradable": bool(row.get("tradable", True)),
                "can_buy": bool(row.get("can_buy", True)),
                "can_sell": bool(row.get("can_sell", True)),
                "position_status": str(row.get("position_status") or ""),
            }
        )
        if len(out) >= limit:
            break
    return out


def _markdown_table(title: str, rows: list[dict[str, Any]], columns: list[tuple[str, str, str]]) -> str:
    lines = [f"# {title}", "", f"rows: {len(rows)}", ""]
    lines.append("| " + " | ".join(label for label, _, _ in columns) + " |")
    lines.append("| " + " | ".join("---" for _ in columns) + " |")
    for row in rows:
        cells: list[str] = []
        for _, key, kind in columns:
            if kind == "pct":
                cells.append(_fmt_md_value(row.get(key), pct=True, digits=4))
            elif kind == "price":
                cells.append(_fmt_md_value(row.get(key), digits=4))
            elif kind == "float":
                cells.append(_fmt_md_value(row.get(key), digits=6))
            else:
                cells.append(_fmt_md_text(row.get(key)))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def _action_counts(rows: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in rows:
        action = str(row.get("action") or "UNKNOWN")
        counts[action] = counts.get(action, 0) + 1
    return dict(sorted(counts.items()))


def _top_action_rows(rows: list[dict[str, Any]], action: str, limit: int = 15) -> list[dict[str, Any]]:
    action_upper = action.upper()
    matched = [row for row in rows if str(row.get("action") or "").upper() == action_upper]
    return sorted(
        matched,
        key=lambda row: (
            abs(float(row.get("delta_weight") or 0.0)),
            abs(float(row.get("target_weight") or 0.0)),
            abs(float(row.get("score") or 0.0)),
        ),
        reverse=True,
    )[: max(0, int(limit))]


def _compact_decision_bullets(rows: list[dict[str, Any]], limit: int = 15) -> list[str]:
    lines: list[str] = []
    for row in rows[: max(0, int(limit))]:
        label = str(row.get("symbol") or "")
        name = str(row.get("name") or "").strip()
        if name:
            label += f" {name}"
        lines.append(
            "- "
            f"{label}: {row.get('action', 'HOLD')} "
            f"delta={_fmt_md_value(row.get('delta_weight'), pct=True, digits=2)} "
            f"target={_fmt_md_value(row.get('target_weight'), pct=True, digits=2)} "
            f"raw_score={_fmt_md_value(row.get('raw_score', row.get('score')), digits=4)} "
            f"score={_fmt_md_value(row.get('score'), digits=4)} "
            f"rank={row.get('abs_score_rank', '')} "
            f"px={_fmt_md_value(row.get('trade_price'), digits=2)} "
            f"reason={row.get('decision_reason', '')}"
        )
    return lines


def _decision_report_markdown(summary: dict[str, Any], decision_rows: list[dict[str, Any]]) -> str:
    explanation = summary.get("model_explanation", {}) if isinstance(summary.get("model_explanation"), dict) else {}
    counts = _action_counts(decision_rows)
    lines = [
        "# Live Decision Explanation Report",
        "",
        "## Signal",
        "",
        f"- signal_id: `{summary.get('signal_id', 'n/a')}`",
        f"- market: `{summary.get('market', 'n/a')}` {summary.get('market_label', '') or ''}".rstrip(),
        f"- asof_date: `{summary.get('asof_date', 'n/a')}`",
        f"- panel_date: `{summary.get('panel_date', 'n/a')}`",
        f"- fold: `{summary.get('fold_id', 'n/a')}`",
        f"- price_source: `{summary.get('price_source', 'n/a')}`",
        f"- explanation_source: {explanation.get('source', 'score/weight decision table')}",
        f"- confidence_proxy_score_std: {_fmt_md_value(explanation.get('confidence_proxy_score_std'), digits=6)}",
        "",
        "## Action Counts",
        "",
    ]
    for action in ("BUY", "SELL", "REDUCE", "EXIT", "HOLD"):
        lines.append(f"- {action}: {counts.get(action, 0)}")
    unknown = sum(value for key, value in counts.items() if key not in {"BUY", "SELL", "REDUCE", "EXIT", "HOLD"})
    if unknown:
        lines.append(f"- UNKNOWN: {unknown}")

    top_features = explanation.get("top_feature_drivers") if isinstance(explanation.get("top_feature_drivers"), list) else []
    if top_features:
        lines.extend(["", "## Market-Level Feature Drivers", ""])
        for row in top_features:
            if isinstance(row, dict):
                lines.append(
                    f"- {row.get('feature')}: weighted_abs_value={_fmt_md_value(row.get('weighted_abs_value'), digits=6)}"
                )

    top_scores = explanation.get("top_score_drivers") if isinstance(explanation.get("top_score_drivers"), list) else []
    if top_scores:
        lines.extend(["", "## Largest Score Drivers", ""])
        for row in top_scores:
            if not isinstance(row, dict):
                continue
            label = str(row.get("symbol") or "")
            name = str(row.get("name") or "").strip()
            if name:
                label += f" {name}"
            lines.append(
                f"- {label}: raw_score={_fmt_md_value(row.get('raw_score', row.get('score')), digits=6)} "
                f"target={_fmt_md_value(row.get('target_weight'), pct=True, digits=2)} "
                f"px={_fmt_md_value(row.get('current_price'), digits=2)}"
            )

    for action in ("BUY", "SELL", "REDUCE", "EXIT", "HOLD"):
        rows = _top_action_rows(decision_rows, action, limit=20 if action != "HOLD" else 10)
        if not rows:
            continue
        lines.extend(["", f"## Top {action}", ""])
        lines.extend(_compact_decision_bullets(rows, limit=len(rows)))

    lines.extend(
        [
            "",
            "## Field Guide",
            "",
            "- raw_score: original uncentered model score/logit from score_logits (rank_logits fallback).",
            "- score: model score/logit used for cross-sectional ranking. Positive usually supports long exposure; negative usually supports short or sell pressure.",
            "- model_weight: raw model portfolio weight before the trading simulator applies turnover, fee, leverage, and buy/sell constraints.",
            "- current_weight: drifted current holding before today's rebalance.",
            "- target_weight: final weight after the trading simulator and constraints.",
            "- delta_weight: target_weight minus current_weight. Positive means buy/add, negative means sell/reduce.",
            "- stock_market_gate: Transformer market-token gate when available. Higher means this stock's representation used more market-token context.",
            "- market_delta_norm: magnitude of market-token adjustment when available. Higher means market context changed the stock embedding more.",
            "- constraint: buy_blocked, sell_blocked, or not_tradable when the market mask affected the action.",
            "- position_status: active, flat, untradable, locked_untradable, or model_flattened_by_constraints. locked_untradable means the model assigned zero weight but the simulator preserved an existing position because the symbol cannot trade.",
            "- decision_reason: compact rule trace derived from score sign, model direction, action, and constraint.",
            "",
            "## Artifact Paths",
            "",
            f"- summary: `{summary.get('summary_path', 'n/a')}`",
            f"- full_table: `{summary.get('decision_explanation_path', 'n/a')}`",
            f"- markdown_table: `{summary.get('decision_explanation_markdown_path', 'n/a')}`",
        ]
    )
    return "\n".join(lines) + "\n"


def _write_text_artifacts(result: LiveSignalResult, output_dir: Path) -> None:
    positions = sorted(
        [
            row
            for row in result.weights_rows
            if is_display_position_row(row)
        ],
        key=lambda row: (abs(float(row.get("target_weight") or 0.0)), abs(float(row.get("delta_weight") or 0.0))),
        reverse=True,
    )
    (output_dir / "target_positions.md").write_text(
        _markdown_table(
            "Target Positions",
            positions,
            [
                ("symbol", "symbol", "text"),
                ("name", "name", "text"),
                ("target", "target_weight", "pct"),
                ("current", "current_weight", "pct"),
                ("delta", "delta_weight", "pct"),
                ("px", "current_price", "price"),
                ("open_px", "open_price", "price"),
                ("stock_ret", "stock_return", "pct"),
                ("pnl_contrib", "portfolio_contribution", "pct"),
                ("raw_score", "raw_score", "float"),
                ("score", "score", "float"),
                ("action", "action", "text"),
                ("status", "position_status", "text"),
            ],
        ),
        encoding="utf-8",
    )
    (output_dir / "rebalance.md").write_text(
        _markdown_table(
            "Rebalance",
            result.rebalance_rows,
            [
                ("symbol", "symbol", "text"),
                ("name", "name", "text"),
                ("action", "action", "text"),
                ("delta", "delta_weight", "pct"),
                ("now", "current_weight", "pct"),
                ("target", "target_weight", "pct"),
                ("px", "trade_price", "price"),
                ("open_px", "open_price", "price"),
                ("stock_ret", "stock_return", "pct"),
                ("pnl_contrib", "portfolio_contribution", "pct"),
                ("raw_score", "raw_score", "float"),
                ("status", "position_status", "text"),
            ],
        ),
        encoding="utf-8",
    )
    (output_dir / "decision_explanations.md").write_text(
        _markdown_table(
            "Decision Explanations",
            result.decision_rows,
            [
                ("symbol", "symbol", "text"),
                ("name", "name", "text"),
                ("action", "action", "text"),
                ("reason", "decision_reason", "text"),
                ("raw_score", "raw_score", "float"),
                ("score", "score", "float"),
                ("score_rank", "abs_score_rank", "text"),
                ("target", "target_weight", "pct"),
                ("current", "current_weight", "pct"),
                ("delta", "delta_weight", "pct"),
                ("px", "trade_price", "price"),
                ("open_px", "open_price", "price"),
                ("stock_ret", "stock_return", "pct"),
                ("pnl_contrib", "portfolio_contribution", "pct"),
                ("constraint", "constraint", "text"),
                ("status", "position_status", "text"),
                ("gate", "stock_market_gate", "float"),
                ("market_delta", "market_delta_norm", "float"),
            ],
        ),
        encoding="utf-8",
    )
    (output_dir / "model_explanation.json").write_text(
        json.dumps(result.summary.get("model_explanation", {}), indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    (output_dir / "decision_report.md").write_text(
        _decision_report_markdown(result.summary, result.decision_rows),
        encoding="utf-8",
    )


def _top_score_drivers(
    symbols: list[str],
    scores: np.ndarray | None,
    target_weights: np.ndarray,
    current_prices: np.ndarray,
    *,
    symbol_names: dict[str, str] | None,
    top_n: int = 8,
) -> list[dict[str, Any]]:
    if scores is None:
        return []
    score_arr = np.nan_to_num(np.asarray(scores, dtype=np.float64), nan=0.0, posinf=0.0, neginf=0.0)
    weights = np.nan_to_num(np.asarray(target_weights, dtype=np.float64), nan=0.0, posinf=0.0, neginf=0.0)
    prices = np.asarray(current_prices, dtype=np.float64)
    order = np.argsort(-np.abs(score_arr))
    rows: list[dict[str, Any]] = []
    for idx in order[: max(0, int(top_n))]:
        rows.append(
            {
                "symbol": str(symbols[int(idx)]),
                "name": str((symbol_names or {}).get(str(symbols[int(idx)]), "")),
                "score": float(score_arr[int(idx)]),
                "raw_score": float(score_arr[int(idx)]),
                "target_weight": float(weights[int(idx)]),
                "current_price": float(prices[int(idx)]) if np.isfinite(prices[int(idx)]) else None,
            }
        )
    return rows


def _raw_score_tensor_from_model_output(
    model_output: Any,
    aux: dict[str, torch.Tensor] | None,
) -> tuple[torch.Tensor | None, str | None]:
    containers: list[dict[str, Any]] = []
    if isinstance(aux, dict):
        containers.append(aux)
    if isinstance(model_output, dict) and model_output is not aux:
        containers.append(model_output)
    for container in containers:
        for key in ("score_logits", "rank_logits"):
            value = container.get(key)
            if isinstance(value, torch.Tensor):
                return value, key
    if (
        isinstance(model_output, tuple)
        and len(model_output) >= 2
        and isinstance(model_output[1], torch.Tensor)
    ):
        return model_output[1], "scores"
    return None, None


def _feature_driver_summary(
    feature_names: list[str],
    latest_features: np.ndarray,
    target_weights: np.ndarray,
    *,
    top_n: int = 8,
) -> list[dict[str, Any]]:
    feature_values = np.nan_to_num(np.asarray(latest_features, dtype=np.float64), nan=0.0, posinf=0.0, neginf=0.0)
    weights = np.abs(np.nan_to_num(np.asarray(target_weights, dtype=np.float64), nan=0.0, posinf=0.0, neginf=0.0))
    denom = float(weights.sum(dtype=np.float64))
    if denom <= 0.0 or feature_values.ndim != 2:
        return []
    scores = np.sum(np.abs(feature_values) * weights[:, None], axis=0) / denom
    order = np.argsort(-scores)
    rows: list[dict[str, Any]] = []
    for idx in order[: max(0, int(top_n))]:
        rows.append({"feature": str(feature_names[int(idx)]), "weighted_abs_value": float(scores[int(idx)])})
    return rows


def _risk_warnings(
    *,
    turnover: float,
    target_risk: dict[str, float],
    max_turnover_warning: float,
    max_top_weight_warning: float,
    max_gross_warning: float | None,
    recent_performance: dict[str, Any] | None,
) -> list[str]:
    warnings: list[str] = []
    if np.isfinite(turnover) and turnover > float(max_turnover_warning):
        warnings.append(f"turnover {turnover:.1%} exceeds {float(max_turnover_warning):.1%}")
    top_abs = float(target_risk.get("top_abs_weight", 0.0))
    if np.isfinite(top_abs) and top_abs > float(max_top_weight_warning):
        warnings.append(f"top weight {top_abs:.1%} exceeds {float(max_top_weight_warning):.1%}")
    gross = float(target_risk.get("gross", 0.0))
    if max_gross_warning is not None and np.isfinite(gross) and gross > float(max_gross_warning):
        warnings.append(f"gross exposure {gross:.1%} exceeds {float(max_gross_warning):.1%}")
    if recent_performance is not None:
        excess = recent_performance.get("excess_return")
        try:
            if float(excess) < 0.0:
                warnings.append(
                    f"recent {int(recent_performance.get('window_days', 0))}d underperformed benchmark by {abs(float(excess)):.1%}"
                )
        except Exception:
            pass
    return warnings


def _live_quote_request(
    *, config: ExperimentConfig, panel: PanelData, panel_idx: int,
    execution_mode: str, observation: str, price_source: str,
    prices_csv: str | Path | None, yahoo_chunk_size: int,
    tw_latest_quote_cache_seconds: float, tw_latest_quote_force_refresh: bool,
    opening_reference_policy: str = OPENING_OBSERVED_REFERENCE_POLICY,
) -> dict[str, Any]:
    request_mask = (np.asarray(panel.alive_mask[panel_idx], dtype=bool)
                    if execution_mode == "tw_day_trade" else None)
    universe = None
    if (execution_mode == "tw_day_trade"
            and price_source.lower() in {"tw", "twse", "tpex", "mis", "tw_mis", "shioaji"}):
        from stockagent.data.tw_current_trading_universe import official_scope_required, opening_scope
        if official_scope_required(config.data.parquet_root):
            request_mask, universe = opening_scope(panel.symbols, datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat())
    request = dict(
        source=price_source,
        symbols=panel.symbols,
        fallback_prices=np.asarray(panel.close_prices[panel_idx], dtype=np.float64),
        parquet_root=config.data.parquet_root,
        prices_csv=prices_csv,
        yahoo_chunk_size=yahoo_chunk_size,
        request_mask=request_mask,
        require_official_tw_session_open=(execution_mode == "tw_day_trade" and observation == "session_open"),
        force_fresh=(execution_mode == "tw_day_trade" and observation == "latest_quote"),
        tw_latest_quote_cache_seconds=float(tw_latest_quote_cache_seconds),
        tw_latest_quote_force_refresh=bool(tw_latest_quote_force_refresh),
    )
    if universe is not None:
        request["tw_trading_universe"] = universe
    if opening_reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY and not price_source.lower().startswith("panel"):
        request["opening_model_reference_policy"] = opening_reference_policy
    return request


def _live_quote_request_key(request: dict[str, Any]) -> str:
    digest = hashlib.sha256()
    for name, value in sorted(request.items()):
        digest.update(name.encode())
        if isinstance(value, np.ndarray):
            digest.update(str((value.dtype, value.shape)).encode())
            digest.update(value.tobytes())
        else:
            digest.update(repr(value).encode())
        digest.update(b"\0")
    return digest.hexdigest()


def _prepare_live_signal_inputs(config, *, config_path, output_dir, fold_id,
                                checkpoint_path, panel_date, report):
    """Prepare the source-fenced CPU attachment shared by quotes and references."""
    root = Path(output_dir if output_dir is not None else config.runner.output_dir)
    resolved_fold, checkpoint = _resolve_checkpoint(root, fold_id, checkpoint_path)
    report("checkpoint_load", 0)
    payload, checkpoint_key, _hit = _cached_checkpoint(checkpoint)
    report("panel_fingerprint", 0)
    input_cache_observation: dict[str, Any] = {}
    capsule_end = panel_date if config.data.factorized_feature_manifest else None
    with _LIVE_PANEL_CACHE_LOCK:
        capsule = _LIVE_PREPARED_INPUTS.get(_prepared_input_key(config_path, checkpoint_key, capsule_end))
    panel = _reuse_prepared_live_input(capsule, config=config, checkpoint_key=checkpoint_key,
                                        panel_end_date=capsule_end)
    prepared_reused = panel is not None
    if prepared_reused:
        input_cache_observation = dict(capsule.observation, preopen_source_fenced_capsule_reused=True)
    else:
        capsule = None
        panel, _hit, _tier = _build_panel(
            config, live_tail=True, panel_end_date=capsule_end,
            progress_callback=report, cache_observation=input_cache_observation,
        )
    report("panel_alignment", 0)
    if not prepared_reused:
        panel, _hit = _cached_aligned_panel(
            panel, checkpoint_key=checkpoint_key, checkpoint_payload=payload,
            state_dict=payload["model_state_dict"], fold_dir=root / f"fold_{resolved_fold:02d}",
            context="live input preparation", progress_callback=report,
        )
    source_spec = input_cache_observation.pop("_capsule_source_spec", None)
    if source_spec is not None:
        expected_manifest, _ = _cached_inference_checkpoint_manifest(panel, config, checkpoint=payload)
        validate_checkpoint_manifest(payload, expected_manifest, checkpoint_path=checkpoint, scope="model")
        capsule = _remember_prepared_live_input(panel, config=config, config_path=config_path,
            checkpoint_key=checkpoint_key, panel_end_date=capsule_end,
            observation=input_cache_observation, source_spec=source_spec)
    return panel, capsule, input_cache_observation


def prepare_preopen_reference_inputs(
    *, config_path: str | Path, panel_date: str, output_dir: str | Path | None = None,
    fold_id: int | None = None, checkpoint_path: str | Path | None = None, **_unused: Any,
) -> None:
    """Repair an invalidated reference attachment without quote or GPU work."""
    from stockagent.live.tw_day_trade_daily_references import PreparedReferencePending, preopen_window

    loaded_implementation_identity()
    with _LIVE_QUOTE_PREPARATION_SLOTS:
        if not preopen_window(datetime.now(timezone.utc)):
            raise PreparedReferencePending("preopen reference input admission is closed")
        config = load_config(config_path)
        require_live_feature_source(config.data)
        if _require_supported_live_execution(config.trading.execution_mode) != "tw_day_trade":
            raise ValueError("preopen reference inputs require TW day trade")
        panel, capsule, _observation = _prepare_live_signal_inputs(
            config, config_path=config_path, output_dir=output_dir, fold_id=fold_id,
            checkpoint_path=checkpoint_path, panel_date=panel_date, report=lambda *_: None,
        )
        index, _notice = _resolve_usable_panel_index(panel, panel_date, config.training.lookback)
        if capsule is None or _date_string(panel.dates[index])[:10] != panel_date:
            raise PreparedReferencePending("accepted price date is not in the prepared native inputs")


def prefetch_live_signal_prices(
    *, config_path: str | Path, output_dir: str | Path | None = None,
    fold_id: int | None = None, checkpoint_path: str | Path | None = None,
    panel_date: str | None = None, price_source: str = "panel",
    prices_csv: str | Path | None = None, yahoo_chunk_size: int = 80,
    day_trade_model_observation: str = "session_open",
    day_trade_opening_reference_policy: str = OPENING_OBSERVED_REFERENCE_POLICY,
    tw_latest_quote_cache_seconds: float = 0.0,
    tw_latest_quote_force_refresh: bool = False,
    progress_callback: ProgressCallback | None = None, **_unused: Any,
) -> PrefetchedLiveQuote:
    """Fetch independent I/O before acquiring the serialized model runtime.

    No model/runtime globals are changed here. The consumer compares the
    complete quote request again after acquiring its lock; a changed panel,
    mask, universe, or price contract invalidates this result. Overlapping
    identical quote requests share one in-flight result, never a completed TTL.
    """
    started, started_utc = time.perf_counter(), datetime.now(timezone.utc)
    reference_policy = _opening_reference_policy(
        day_trade_opening_reference_policy, observation=day_trade_model_observation)
    def report(phase, done=1, total=1):
        _emit_progress(progress_callback, label="opening_input", step=done,
                       total=total, message=phase)

    report("input_preparation_queue", 0)
    preparation_requested = time.perf_counter()
    with _LIVE_QUOTE_PREPARATION_SLOTS:
        preparation_queue_ms = (time.perf_counter() - preparation_requested) * 1000.0
        report("config_load", 0)
        config = load_config(config_path)
        require_live_feature_source(config.data)
        execution_mode = _require_supported_live_execution(config.trading.execution_mode)
        if execution_mode != "tw_day_trade" or day_trade_model_observation not in {"session_open", "latest_quote"}:
            raise ValueError("quote prefetch is restricted to TW day-trade opening/quote inputs")
        panel, capsule, input_cache_observation = _prepare_live_signal_inputs(
            config, config_path=config_path, output_dir=output_dir, fold_id=fold_id,
            checkpoint_path=checkpoint_path, panel_date=panel_date, report=report,
        )
        index, _notice = _resolve_usable_panel_index(panel, panel_date, config.training.lookback)
        report("quote_request_prepare", 0)
        request = _live_quote_request(
            config=config, panel=panel, panel_idx=index, execution_mode=execution_mode,
            observation=day_trade_model_observation, price_source=price_source,
            prices_csv=prices_csv, yahoo_chunk_size=yahoo_chunk_size,
            tw_latest_quote_cache_seconds=tw_latest_quote_cache_seconds,
            tw_latest_quote_force_refresh=tw_latest_quote_force_refresh,
            opening_reference_policy=reference_policy,
        )
    key = _live_quote_request_key(request)
    with _LIVE_QUOTE_INFLIGHT_LOCK:
        future = _LIVE_QUOTE_INFLIGHT.get(key)
        owner = future is None
        if owner:
            future = Future()
            _LIVE_QUOTE_INFLIGHT[key] = future
    if not owner:
        report("quote_join_wait", 0)
        from dataclasses import replace
        return replace(future.result(), prepared_input=capsule,
                       input_cache_observation=input_cache_observation)
    try:
        report("quote_transport", 0)
        quote_started, requested = time.perf_counter(), datetime.now(timezone.utc)
        snapshot = _price_snapshot(**request)
        quote_finished, received = time.perf_counter(), datetime.now(timezone.utc)
        report("quote_validation", 0)
        _reject_unready_opening_prefetch(
            request, snapshot, workflow_started_utc=started_utc,
            requested_at_utc=requested, received_at_utc=received,
            pre_quote_prepare_ms=(quote_started - started) * 1000.0,
            quote_fetch_ms=(quote_finished - quote_started) * 1000.0,
        )
        result = PrefetchedLiveQuote(
            key, snapshot, started, started_utc,
            quote_started, quote_finished, requested, received,
            preparation_queue_ms=preparation_queue_ms,
            request_template=request,
            input_cache_observation=input_cache_observation,
            prepared_input=capsule,
        )
        future.set_result(result)
        return result
    except BaseException as exc:
        future.set_exception(exc)
        raise
    finally:
        with _LIVE_QUOTE_INFLIGHT_LOCK:
            if _LIVE_QUOTE_INFLIGHT.get(key) is future:
                _LIVE_QUOTE_INFLIGHT.pop(key, None)


def refresh_provisional_opening_prefetch(previous: PrefetchedLiveQuote) -> PrefetchedLiveQuote:
    """Refresh accepted opening facts, not panel/config/checkpoint preparation.

    This is restricted to the canonical cache-only provisional MIS request.
    generate_live_signal STILL rebuilds and compares its complete request key
    under the current source/model contract before consuming this snapshot.
    No provider wait, new login, TTL readiness, or source guard is introduced.
    """
    from dataclasses import replace

    request = previous.request_template
    if (not isinstance(request, dict)
            or request.get("source", "").lower() not in {"tw", "twse", "tpex", "mis", "tw_mis"}
            or request.get("opening_model_reference_policy") != OPENING_PROVISIONAL_REFERENCE_POLICY
            or request.get("require_official_tw_session_open") is not True
            or request.get("force_fresh") is not False
            or _live_quote_request_key(request) != previous.request_key):
        raise ValueError("cache-only refresh requires the same provisional opening request")
    started, requested = time.perf_counter(), datetime.now(timezone.utc)
    snapshot = _price_snapshot(**request)
    finished, received = time.perf_counter(), datetime.now(timezone.utc)
    if _live_quote_request_key(request) != previous.request_key:
        raise ValueError("opening request changed during cache-only refresh")
    return replace(previous, snapshot=snapshot, quote_started=started, quote_finished=finished,
                   requested_at_utc=requested, received_at_utc=received,
                   cache_only_refresh_ms=(finished - started) * 1000.)


def _reject_unready_opening_prefetch(
    request: dict[str, Any], snapshot: PriceSnapshot, *,
    workflow_started_utc: datetime, requested_at_utc: datetime,
    received_at_utc: datetime, pre_quote_prepare_ms: float, quote_fetch_ms: float,
) -> None:
    """Reject a canonical pending quorum before entering the model mutex.

    This is only an early rejection, never a ready shortcut. The model owner
    keeps its original clock, fingerprint, eligibility and coverage validation.
    Counts are scoped to this exact mode mask, not another source's universe.
    """
    transport = snapshot.transport_timing or {}
    if (request.get("opening_model_reference_policy") == OPENING_PROVISIONAL_REFERENCE_POLICY
            or not request.get("require_official_tw_session_open")
            or transport.get("opening_quorum_ready") is not False):
        return
    size = len(snapshot.prices)
    mask = request.get("request_mask")
    active = np.ones(size, dtype=bool) if mask is None else np.asarray(mask, dtype=bool)
    if active.shape != (size,):
        raise ValueError("opening prefetch active mask must have shape [symbols]")
    opens = (np.asarray(snapshot.open_prices, dtype=np.float64)
             if snapshot.open_prices is not None else np.full(size, np.nan))
    if opens.shape != (size,):
        raise ValueError("opening prefetch prices must have shape [symbols]")
    observed_open = np.isfinite(opens) & (opens > 0.0)
    active_count = int(active.sum())
    try:
        _require_day_trade_opening_coverage(
            live_session=True, active=active_count,
            opens=int(np.count_nonzero(active & observed_open)),
            responses=int(np.count_nonzero(active & _day_trade_same_session_quote_observed_mask(snapshot, observed_open))),
            required=max(1, int(np.ceil(active_count * _tw_opening_minimum_coverage()))),
            model_observation="session_open",
            no_prints=int(np.count_nonzero(active & tw_session_no_open_print_mask(snapshot))),
        )
    except TWOpeningInputCoveragePending as exc:
        if request.get("tw_trading_universe") is not None:
            exc.coverage.update(denominator_contract="official_current_trading_symbols_in_model_v1",
                                official_trading_count=request["tw_trading_universe"]["official_trading_count"])
        exc.opening_prefetch_summary = {
            "signal_started_at": workflow_started_utc.isoformat(timespec="microseconds"),
            "price_source": snapshot.source,
            "price_request_started_at": requested_at_utc.isoformat(timespec="microseconds"),
            "price_response_received_at": received_at_utc.isoformat(timespec="microseconds"),
            "opening_input_coverage": dict(exc.coverage),
            "live_latency": {
                "pre_quote_prepare_ms": round(pre_quote_prepare_ms, 3),
                "quote_fetch_ms": round(quote_fetch_ms, 3),
                "quote_transport": dict(transport),
            },
        }
        raise


# This is a consumer ABI, not a change to the model/training/explainability ABI.
# Bump it if the live signal starts consuming another auxiliary value. Complete
# diagnostic tensors remain available from the ordinary model forward; they are
# not daily service dependencies merely because return_aux=True produces them.
_COMPLETED_SIGNAL_PROJECTION = "completed_tw_signal_values_v1"
_COMPLETED_CANDLE_AUX_POLICY = "candle_and_basis_diagnostics_metadata_only_v1"
_COMPLETED_SIGNAL_AUX_KEYS = frozenset({
    "score_logits", "rank_logits", "centered_score_logits",
    "stock_market_gate", "z_market_delta",
})


def _completed_signal_projection(output: Any) -> dict[str, Any]:
    """Retain every live value, without copying unused diagnostic allocations.

    Preserve the source field inventory separately so the existing explanation
    metadata stays truthful and unchanged. No tensor is quantized, recomputed,
    transferred or mutated here. The canonical cache owns isolated CPU copies.
    """
    weights, aux = extract_weights_and_aux(output)
    if isinstance(output, dict):
        projected = {key: value for key, value in output.items()
                     if key == "weights" or key in _COMPLETED_SIGNAL_AUX_KEYS}
    elif isinstance(output, tuple):
        scores = output[1] if len(output) >= 2 and isinstance(output[1], torch.Tensor) else None
        projected = (weights, scores, None if aux is None else
                     {key: value for key, value in aux.items() if key in _COMPLETED_SIGNAL_AUX_KEYS})
    else:
        projected = output
    _, retained_aux = extract_weights_and_aux(projected)
    return {"contract": _COMPLETED_SIGNAL_PROJECTION, "output": projected,
            "source_aux_fields": sorted(str(key) for key in aux) if aux is not None else [],
            "retained_aux_fields": sorted(str(key) for key in retained_aux)
            if retained_aux is not None else []}


def _completed_signal_projection_result(
    value: dict[str, Any], receipt: dict[str, Any],
) -> tuple[Any, dict[str, Any]]:
    if not isinstance(value, dict) or value.get("contract") != _COMPLETED_SIGNAL_PROJECTION:
        raise ValueError("completed signal cache has a different output projection")
    metadata = {key: value[key] for key in ("contract", "source_aux_fields", "retained_aux_fields")}
    return value["output"], {**receipt, "output_projection": metadata}


def _resident_forward_runtime_identity(model, device, amp_dtype):
    if any(module.training for module in model.modules()):
        return None
    try:
        # State is fixed by the resident model owner; version counters also
        # fence an unexpected in-place update outside the ordinary owner path.
        state = tuple((name, tensor.data_ptr(), tensor._version, tensor.dtype, tensor.device,
                       tuple(tensor.shape), tuple(tensor.stride()))
                      for group in (model.named_parameters(), model.named_buffers())
                      for name, tensor in group)
    except RuntimeError:
        return None  # inference tensors without version counters aren't cacheable
    device_index = torch.cuda.current_device() if device.type == "cuda" and device.index is None else device.index
    return (state, device, device_index, amp_dtype,
            torch.get_num_threads(), torch.get_float32_matmul_precision(),
            torch.are_deterministic_algorithms_enabled(), torch.backends.cuda.matmul.allow_tf32,
            torch.backends.cudnn.allow_tf32, torch.backends.cudnn.deterministic, torch.backends.cudnn.benchmark)


def _resident_forward_inputs(model, window, mask, device, amp_dtype):
    """Identify model math, not the source, time or depth of a newer execution quote."""
    from stockagent.live.completed_inference_cache import array_identity, window_identity

    if getattr(window, "_stockagent_factorized_live_window", False):
        from stockagent.data.factorized_panel import (
            FactorizedDateView, FactorizedLiveWindow, _live_host_packets_reusable,
        )
        if (not isinstance(window, FactorizedLiveWindow)
                or not isinstance(window.features, FactorizedDateView)
                or window.features.rows.flags.writeable
                or not _live_host_packets_reusable(window.features.source)
                or (window.overlay is not None and window.overlay[1].flags.writeable)):
            return None
        input_kind = "factorized"
        material = (window_identity(window), os.environ.get("STOCKAGENT_LIVE_FACTORIZED_STREAM", "1"))
        base = None
    else:
        overlay = window if isinstance(window, DenseOpeningWindow) else None
        base = overlay.base if overlay is not None else window
        if (type(base) is not np.ndarray or base.dtype != np.float32
                or base.flags.writeable or not base.flags.owndata or not base.flags.c_contiguous
                or (overlay is not None and overlay.values.flags.writeable)):
            return None
        with _LIVE_MODEL_INPUT_CACHE_LOCK:
            if not any(entry[1] is base and entry[0]() is not None
                       for entry in _LIVE_MODEL_INPUT_CACHE.values()):
                return None
            epoch = _LIVE_PANEL_CACHE_EPOCH
        input_kind = "dense"
        # This is the canonical privately owned normalized base. Full window
        # hashing would pay hundreds of MiB per quote. Match its live weak
        # identity separately, and hash every value of the mutable input axis.
        material = (epoch, base.shape, base.strides,
                    None if overlay is None else (overlay.column, array_identity(overlay.values)))
    runtime = _resident_forward_runtime_identity(model, device, amp_dtype)
    if runtime is not None:
        return (input_kind, material, array_identity(mask), runtime), base
    return None


def _reuse_resident_forward(model, window, mask, device, amp_dtype, forward, telemetry):
    """One exact CPU projection per resident model; a new feature always runs forward."""
    inputs = _resident_forward_inputs(model, window, mask, device, amp_dtype)
    if inputs is None:
        return forward(mask)
    identity, base = inputs
    previous = getattr(model, "_stockagent_live_exact_forward", None)
    if (previous is not None and previous[0] == identity
            and (previous[1]() if previous[1] is not None else None) is base):
        retained = previous[2]
        telemetry.update(contract=_COMPLETED_SIGNAL_PROJECTION, hit=True, input_kind=identity[0],
                         source_aux_fields=retained["source_aux_fields"].copy())
        _record_opening_feature_pair_input(model, identity, base, telemetry)
        return _materialize_live_output_cpu(retained["output"])
    output = forward(mask)
    after = _resident_forward_inputs(model, window, mask, device, amp_dtype)
    if after is None or after[0] != identity or after[1] is not base:
        return output
    retained = _completed_signal_projection(output)
    weights, aux = extract_weights_and_aux(retained["output"])
    # The output ABI is weights plus the small exact vectors the live consumer
    # actually reads. Decline novel large/non-scalar diagnostics, not the signal.
    values = (weights, *(aux or {}).values())
    if isinstance(retained["output"], tuple):
        values += (retained["output"][1],)
    if (any(value is not None and not isinstance(value, torch.Tensor) for value in values)
            or sum(value.nbytes for value in values if value is not None) > 1024**2):
        return output
    retained["output"] = _materialize_live_output_cpu(retained["output"])
    model._stockagent_live_exact_forward = (identity, weakref.ref(base) if base is not None else None, retained)
    telemetry.update(contract=_COMPLETED_SIGNAL_PROJECTION, hit=False, input_kind=identity[0],
                     source_aux_fields=retained["source_aux_fields"].copy())
    _record_opening_feature_pair_input(model, identity, base, telemetry)
    return _materialize_live_output_cpu(retained["output"])


def _record_opening_feature_pair_input(model, identity, base, telemetry):
    """Bind actual adjacent forwards without copying a window or re-running GPU.

    Reuse the exact resident-forward identities already measured above. A dense
    array is immutable and owned by the same live cache; a weak reference and a
    random generation guard against reuse of a Python address after eviction.
    A resident owner restart deliberately breaks comparison eligibility.
    """
    from secrets import token_hex

    kind, material, mask, runtime = identity
    if kind == "dense":
        if material[-1] is None or base is None:
            return
        column, overlay = material[-1]
        fixed = material[:-1]
    elif kind == "factorized":
        frozen, transport = material
        if frozen["overlay"] is None:
            return
        column, overlay = frozen["overlay"]["column"], frozen["overlay"]["values"]
        fixed = {k: v for k, v in frozen.items() if k != "overlay"}, transport
    else:
        return
    ticket = getattr(model, "_stockagent_opening_pair_owner", None)
    if ticket is None or (ticket[0]() if ticket[0] is not None else None) is not base:
        ticket = (weakref.ref(base) if base is not None else None, token_hex(16))
        model._stockagent_opening_pair_owner = ticket
    invariants_key = ticket[1], kind, fixed, mask, runtime, column
    saved = getattr(model, "_stockagent_opening_pair_proof", None)
    if saved is None or saved[0] != invariants_key:
        saved = invariants_key, hashlib.sha256(repr(invariants_key).encode()).hexdigest()
        model._stockagent_opening_pair_proof = saved
    telemetry["opening_pair_input"] = {"schema_version": 1, "column": column,
                                      "fixed_inputs": saved[1], "overlay": overlay["sha256"]}


def _dense_base_allocator_headroom(device, *, free, required):
    """Consider only wholly inactive native allocator blocks of this owner.

    CUDA device free memory excludes this process's reusable reserved blocks.
    Active blocks and inactive splits do not prove usable capacity. Memory
    statistics are optional evidence, not permission to evict another owner.
    """
    if free >= required:
        return True, 0
    if torch.cuda.get_allocator_backend() != "native":
        return False, 0
    facts = torch.cuda.memory_stats(device)
    keys = ("reserved_bytes.all.current", "active_bytes.all.current",
            "allocated_bytes.all.current", "inactive_split_bytes.all.current")
    if any(type(facts.get(key)) is not int or facts[key] < 0 for key in keys):
        return False, 0
    resident, active, allocated, split = (facts[key] for key in keys)
    idle = max(0, resident - max(active, allocated) - split)
    return free + idle >= required, idle


def _live_dense_base(
    base: np.ndarray, runtime_device: torch.device, config: ExperimentConfig,
    *, telemetry: dict | None = None,
) -> tuple[torch.Tensor | None, bool]:
    """Reuse a generation-fenced immutable FP32 base on the same CUDA device.

    Only the canonical normalized-input owner may admit a base. Each forward
    clones it before applying a quote overlay or letting a model see it.
    A capacity miss uses the ordinary same-device transport, not CPU inference.
    """
    def observe(**fields):
        if telemetry is not None:
            telemetry.update(fields)

    if (runtime_device.type != "cuda" or type(base) is not np.ndarray
            or base.dtype != np.float32 or base.flags.writeable
            or not base.flags.c_contiguous
            or base.nbytes > _LIVE_DENSE_DEVICE_CACHE_MAX_BYTES):
        observe(base_admission="ineligible_source_or_device")
        return None, False
    with _LIVE_MODEL_INPUT_CACHE_LOCK:
        if not any(entry[1] is base for entry in _LIVE_MODEL_INPUT_CACHE.values()):
            observe(base_admission="base_not_owned_by_current_panel_cache")
            return None, False
        epoch = _LIVE_PANEL_CACHE_EPOCH
    index = runtime_device.index
    if index is None:
        index = torch.cuda.current_device()
    device = torch.device("cuda", index)
    key = (epoch, id(base), index)
    with _LIVE_DENSE_DEVICE_CACHE_LOCK:
        entry = _LIVE_DENSE_DEVICE_CACHE.get(key)
        if entry is not None and entry[0]() is base:
            _LIVE_DENSE_DEVICE_CACHE.move_to_end(key)
            entry[1].record_stream(torch.cuda.current_stream(device))
            observe(base_admission="resident")
            return entry[1], True
        _LIVE_DENSE_DEVICE_CACHE.pop(key, None)
        while (_LIVE_DENSE_DEVICE_CACHE
               and sum(item[1].numel() * item[1].element_size()
                       for item in _LIVE_DENSE_DEVICE_CACHE.values())
               + base.nbytes > _LIVE_DENSE_DEVICE_CACHE_MAX_BYTES):
            _LIVE_DENSE_DEVICE_CACHE.popitem(last=False)
        free, _total = torch.cuda.mem_get_info(device)
        reserve = max(0.5, float(getattr(config.training, "vram_safety_margin_gb", 1.0))) * 1024**3
        admitted, idle = _dense_base_allocator_headroom(device, free=free, required=2 * base.nbytes + reserve)
        observe(base_allocator_device_free_bytes=free, base_allocator_reusable_bytes=idle,
                base_admission="available" if admitted else "not_enough_allocator_headroom")
        if not admitted:
            return None, False
        # Complete the initial copy before any other stream can reuse it.
        # torch.tensor owns a copy; from_numpy would expose read-only storage
        # as a writable tensor (and is rejected by strict-warning validation).
        try:
            tensor = torch.tensor(base, device=device).unsqueeze(0)
        except torch.OutOfMemoryError:
            observe(base_admission="optional_base_allocation_failed")
            return None, False
        if epoch == _LIVE_PANEL_CACHE_EPOCH:
            _LIVE_DENSE_DEVICE_CACHE[key] = (weakref.ref(base), tensor)
        return tensor, False


def _live_input_tensor(
    value: Any, *, runtime_device: torch.device, config: ExperimentConfig,
    non_blocking: bool, retain_base: bool = True,
) -> torch.Tensor:
    overlay = isinstance(value, DenseOpeningWindow)
    base = value.base if overlay else value
    cached, hit = (_live_dense_base(base, runtime_device, config,
                    telemetry=value.transport_stats if overlay else None)
                   if retain_base else (None, False))
    if cached is None:
        array = value.materialize() if overlay else value
        tensor = (torch.tensor(array, device=runtime_device).unsqueeze(0)
                  if not array.flags.writeable else
                  torch.from_numpy(array).unsqueeze(0).to(
                      device=runtime_device, non_blocking=non_blocking))
    else:
        tensor = cached.clone()
        if overlay:
            tensor[0, -1, :, value.column] = torch.tensor(value.values, device=runtime_device)
    if overlay:
        value.transport_stats.update({
            "contract": "immutable_dense_opening_overlay_v1",
            "base_cache_used": cached is not None, "base_cache_hit": hit,
            "base_bytes": int(base.nbytes),
            "host_to_device_bytes": int(
                (0 if hit else base.nbytes) + (value.values.nbytes if cached is not None else 0)),
            "cpu_full_window_copy": cached is None,
        })
    return tensor


def _observe_cuda_forward(events):
    """Read already completed stream markers; never synchronize to get metrics."""
    clocks = []
    for start, prepared, finished, owner_ms, input_ms, call_ms in events:
        row = {"resident_model_wall_ms": owner_ms, "input_enqueue_wall_ms": input_ms,
               "model_call_wall_ms": call_ms}
        try:
            if finished.query():
                row.update(input_stream_ms=round(start.elapsed_time(prepared), 3),
                           forward_stream_ms=round(prepared.elapsed_time(finished), 3))
        except RuntimeError:
            pass
        clocks.append(row)
    return {"contract": "actual_forward_stream_intervals_not_kernel_busy_v1", "calls": clocks}


def _live_forward_outputs(
    *, config: ExperimentConfig, config_path: str | Path, checkpoint: Path,
    checkpoint_key: str, state_dict: dict[str, Any], panel: PanelData,
    x_np: Any, mask_np: np.ndarray, runtime_device: torch.device,
    amp_dtype: torch.dtype | None, non_blocking: bool,
    include_unconstrained: bool, completed_cache: bool, panel_idx: int,
    source_fingerprint: str | None,
    loaded_config_identity: dict[str, Any] | None = None,
    loaded_checkpoint_identity: dict[str, Any] | None = None,
    retain_dense_base: bool = False,
    factorized_reuse_telemetry: dict[str, Any] | None = None,
    cuda_forward_events: list | None = None,
) -> tuple[Any, Any, bool, dict[str, Any] | None]:
    """One canonical forward; completed sessions cache only consumed signal values."""
    model_cache_hit = False
    model = None
    x = None

    def load_resident_model() -> None:
        nonlocal model_cache_hit, model
        # Only a real cache miss needs CUDA readiness or a resident GPU model.
        if model is None:
            device = resolve_device(config)
            model, model_cache_hit = _cached_live_model(
                config=config, checkpoint_key=checkpoint_key, state_dict=state_dict,
                panel=panel, runtime_device=device,
            )

    def forward(mask_values: np.ndarray) -> Any:
        nonlocal x
        requested = time.perf_counter()
        load_resident_model()
        resident_at = time.perf_counter()
        events = None
        if cuda_forward_events is not None:
            try:
                stream = torch.cuda.current_stream(runtime_device)
                events = [torch.cuda.Event(enable_timing=True) for _ in range(3)]
                events[0].record(stream)
            except RuntimeError:
                events = None
        with torch.inference_mode():
            if x is None:
                x = (x_np if getattr(x_np, "_stockagent_factorized_live_window", False) else
                     _live_input_tensor(x_np, runtime_device=runtime_device,
                                        config=config, non_blocking=non_blocking,
                                        retain_base=retain_dense_base))
            mask = torch.from_numpy(mask_values).unsqueeze(0).to(
                device=runtime_device, non_blocking=non_blocking)
            if events is not None:
                try:
                    events[1].record(stream)
                except RuntimeError:
                    events = None
            prepared_at = time.perf_counter()
            with autocast_context(runtime_device, amp_dtype):
                # The paper-signal consumer needs scores/gates, not allocated
                # candle/input-basis diagnostic tensors. Preserve their field
                # inventory/None metadata and the full original math route.
                # Ordinary non-day-trade live callers keep their full ABI.
                output = call_model(model, x, mask, return_aux=True,
                    materialize_candle_aux=False if (completed_cache
                        or config.trading.execution_mode == "tw_day_trade") else None)
                weights, _aux = extract_weights_and_aux(output)
                _require_single_target_live_weights(weights,
                    execution_mode=config.trading.execution_mode,
                    expected_symbols=panel.num_symbols)
            if events is not None:
                try:
                    finished_at = time.perf_counter()
                    events[2].record(stream)
                    cuda_forward_events.append((*events, round((resident_at-requested)*1000, 3),
                        round((prepared_at-resident_at)*1000, 3), round((finished_at-prepared_at)*1000, 3)))
                except RuntimeError:
                    pass
            return _completed_signal_projection(output) if completed_cache else output

    if not completed_cache:
        if factorized_reuse_telemetry is not None and not include_unconstrained:
            load_resident_model()
            with torch.inference_mode():
                output = _reuse_resident_forward(model, x_np, mask_np, runtime_device,
                    amp_dtype, forward, factorized_reuse_telemetry)
        else:
            output = forward(mask_np)
        raw = forward(np.ones_like(mask_np, dtype=bool)) if include_unconstrained else None
        return output, raw, model_cache_hit, None

    from stockagent.live.completed_inference_cache import (
        CONTRACT, array_identity, cached_forward, configuration_identity, file_identity,
        window_identity,
    )

    repo = Path(__file__).resolve().parents[2]
    identity = {
        "contract": CONTRACT, "output_profile": _COMPLETED_SIGNAL_PROJECTION,
        "candle_aux_policy": _COMPLETED_CANDLE_AUX_POLICY,
        "config": loaded_config_identity or file_identity(config_path),
        "checkpoint": loaded_checkpoint_identity or file_identity(checkpoint),
        "resolved_config": configuration_identity(config), "code": loaded_implementation_identity(),
        "symbols": panel.symbols, "features": panel.feature_names,
        "window_dates": [str(day) for day in panel.dates[
            panel_idx - int(config.training.lookback) + 1:panel_idx + 1]],
        "input": window_identity(x_np), "device": str(runtime_device),
        "torch": str(torch.__version__), "cuda": torch.version.cuda,
        "cpu_threads": torch.get_num_threads(),
        "amp_dtype": str(amp_dtype),
        "tf32": bool(torch.backends.cuda.matmul.allow_tf32),
        "factorized_transport": os.environ.get("STOCKAGENT_LIVE_FACTORIZED_STREAM", "1"),
    }

    def validate_identity() -> None:
        # Config/checkpoint identities precede their reads. Reject a deployment
        # racing the calculation, rather than label old tensors as a new model.
        for proof in [identity["config"], identity["checkpoint"], *identity["code"]]:
            if file_identity(proof["path"]) != proof:
                raise RuntimeError("completed inference identity changed; retry")
        if _checkpoint_cache_key(checkpoint) != checkpoint_key:
            raise RuntimeError("completed checkpoint changed after loading; retry")

    validate_identity()
    cache_root = Path(os.environ.get("STOCKAGENT_COMPLETED_INFERENCE_CACHE_ROOT") or
                      str(repo / "artifacts/cache/completed_live_inference"))
    output, receipt = cached_forward(cache_root,
        {**identity, "mask": array_identity(mask_np)}, lambda: forward(mask_np),
        validate_before_commit=validate_identity)
    output, receipt = _completed_signal_projection_result(output, receipt)
    # A source revision must rebuild prices/eligibility/display rows, but it
    # need not repeat GPU math when the complete input and mask are unchanged.
    # The generation fences the published summary, not this pure forward key.
    receipt = {**receipt, "accepted_source_generation": source_fingerprint}
    raw = None
    if include_unconstrained:
        all_symbols = np.ones_like(mask_np, dtype=bool)
        raw, raw_receipt = cached_forward(cache_root,
            {**identity, "mask": array_identity(all_symbols)}, lambda: forward(all_symbols),
            validate_before_commit=validate_identity)
        raw, raw_receipt = _completed_signal_projection_result(raw, raw_receipt)
        receipt = {**receipt, "unconstrained": raw_receipt}
    return output, raw, model_cache_hit, receipt


def _post_quote_prepare_timing(*, quote_finished: float, local_input_started: float,
                               inference_started: float) -> dict[str, Any]:
    """Split cumulative prefetched-quote age from this call's local work.

    The old interval intentionally starts at the original source receipt. With
    parallel prefetch and a serial model owner it also includes queue/setup
    time, not just normalization or overlay. Keep that end-to-end clock and
    expose its two non-overlapping components; never subtract queue time from
    the opening SLO or call wall-clock enqueue spans CUDA kernel timings.
    """
    return {
        "prepare_clock_contract": "quote_age_split_local_input_work_v1",
        "pre_inference_prepare_ms": round((inference_started - quote_finished) * 1000.0, 3),
        "quote_age_before_local_prepare_ms": round((local_input_started - quote_finished) * 1000.0, 3),
        "post_quote_local_prepare_ms": round((inference_started - local_input_started) * 1000.0, 3),
    }


@_cpu_projection_boundary
def generate_live_signal(
    *,
    market: str | None = None,
    market_label: str | None = None,
    config_path: str | Path = "configs/markets/tw.yaml",
    output_dir: str | Path | None = None,
    live_output_dir: str | Path | None = None,
    fold_id: int | None = None,
    checkpoint_path: str | Path | None = None,
    weights_path: str | Path | None = None,
    panel_date: str | None = None,
    asof_date: str | None = None,
    price_source: str = "panel",
    prices_csv: str | Path | None = None,
    yahoo_chunk_size: int = 80,
    device: str | None = None,
    top_n: int = 20,
    min_abs_delta: float = 0.001,
    signal_id: str | None = None,
    market_notice: str | None = None,
    benchmark_window_days: int = 20,
    max_turnover_warning: float = 1.5,
    max_top_weight_warning: float = 0.1,
    max_gross_warning: float | None = None,
    data_timezone: str | None = None,
    display_timezone: str | None = DEFAULT_DISPLAY_TIMEZONE,
    daily_bar_time: str | None = None,
    write: bool = True,
    publish_latest: bool = True,
    defer_rich_artifacts: bool = False,
    ensure_previous_signal: bool = True,
    previous_signal_backfill_limit: int = 8,
    progress_callback: ProgressCallback | None = None,
    progress_label: str | None = None,
    include_unconstrained_raw_scores: bool = False,
    day_trade_model_observation: str = "session_open",
    day_trade_opening_reference_policy: str = OPENING_OBSERVED_REFERENCE_POLICY,
    preopen_quote_priority: bool = False,
    day_trade_signal_update_policy: str = "opening_once_v1",
    _previous_opening_signal: dict[str, Any] | None = None,
    day_trade_rule_data_dir: str | Path | None = None,
    tw_latest_quote_cache_seconds: float = 0.0,
    tw_latest_quote_force_refresh: bool = False,
    use_completed_session_cache: bool = False,
    _panel_override: PanelData | None = None,
    _prefetched_quote: PrefetchedLiveQuote | None = None,
    _timing_sink: dict[str, Any] | None = None,
    _prepare_progressive_opening_input: bool = False,
    _prepared_preopen_reference: bool = False,
    _futures_preopen_cut: Any = None,
    _capture_close_reference: bool = False,
    _counterfactual_official_open_session: str | None = None,
    _counterfactual_completed_source_evidence: dict[str, Any] | None = None,
) -> LiveSignalResult:
    from stockagent.live.market_config import SIGNAL_UPDATE_PROGRESSIVE

    signal_started = time.perf_counter()
    local_request_started = signal_started
    signal_started_wall_utc = datetime.now(timezone.utc)
    telemetry = _timing_sink if _timing_sink is not None else {}
    telemetry["signal_summary"] = {
        "signal_started_at": signal_started_wall_utc.isoformat(timespec="microseconds"),
        "live_latency": {},
    }
    partial_summary = telemetry["signal_summary"]
    partial_latency = partial_summary["live_latency"]
    telemetry["signal_stage"] = "prepare"
    source_code_for_score = loaded_implementation_identity()
    quote_latency_ms = 0.0
    inference_latency_ms = 0.0
    progress_total = 17
    progress_name = str(progress_label or f"live-signal:{market or 'default'}").strip()
    _emit_progress(progress_callback, label=progress_name, step=1, total=progress_total, message="load config")
    completed_config_identity = None
    if use_completed_session_cache:
        from stockagent.live.completed_inference_cache import file_identity

        completed_config_identity = file_identity(config_path)
    priority_config_sources = {} if preopen_quote_priority else None
    config = (load_config(config_path, source_signatures=priority_config_sources)
              if preopen_quote_priority else load_config(config_path))
    require_live_feature_source(config.data)
    execution_mode = _require_supported_live_execution(config.trading.execution_mode)
    preopen_check = None
    if _futures_preopen_cut is not None and not _prepared_preopen_reference:
        raise ValueError("futures opening data may only enter the private preopen model preview")
    if _prepared_preopen_reference:
        from stockagent.live.tw_day_trade_daily_references import (
            PreparedReferenceInputPending, PreparedReferencePending, preopen_window,
        )

        if (execution_mode != "tw_day_trade" or str(price_source).lower() != "panel"
                or day_trade_model_observation != "session_open" or not panel_date
                or asof_date is not None or publish_latest or use_completed_session_cache):
            raise ValueError("preopen reference requires a private prepared panel-close forward")
        preopen_check = preopen_window
        if _futures_preopen_cut is not None:
            from stockagent.live.tw_day_trade_futures_preview import (
                FuturesOpeningCut, TAIPEI as FUTURES_TZ, futures_preview_window,
            )
            cut = _futures_preopen_cut
            if (not isinstance(cut, FuturesOpeningCut) or not cut.prints or preopen_quote_priority
                    or _prefetched_quote is not None or _panel_override is not None
                    or cut.session != signal_started_wall_utc.astimezone(FUTURES_TZ).date()
                    or cut.previous.isoformat() != str(panel_date)
                    or cut.cut_at > signal_started_wall_utc):
                raise ValueError("futures preview requires the already observed session cut and accepted panel")
            preopen_check = futures_preview_window
        if not preopen_check(datetime.now(timezone.utc)):
            raise PreparedReferencePending("preopen reference admission is closed")
    if _prepare_progressive_opening_input and (write or str(price_source).lower() != "panel"
            or execution_mode != "tw_day_trade" or day_trade_model_observation != "session_open"):
        raise ValueError("progressive dense input preparation requires a private panel-only day-trade preview")
    if preopen_quote_priority and (write or str(price_source).lower() != "panel"
            or execution_mode != "tw_day_trade" or day_trade_model_observation != "session_open"):
        raise ValueError("preopen quote priority is a private panel-only day-trade preview")
    normalized_day_trade_observation = str(
        day_trade_model_observation or "session_open"
    ).strip().lower()
    reference_policy = _opening_reference_policy(
        day_trade_opening_reference_policy, observation=normalized_day_trade_observation)
    if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY and execution_mode != "tw_day_trade":
        raise ValueError("provisional opening reference policy is restricted to TW day-trade models")
    counterfactual_open = _counterfactual_official_open_session is not None
    if counterfactual_open:
        try:
            replay_session = date.fromisoformat(str(_counterfactual_official_open_session))
            replay_clock = datetime.fromisoformat(str(asof_date).replace("Z", "+00:00"))
        except (TypeError, ValueError) as exc:
            raise ValueError("counterfactual opening requires a valid session and clock") from exc
        if replay_clock.tzinfo is None:
            replay_clock = replay_clock.replace(tzinfo=ZoneInfo("Asia/Taipei"))
        replay_clock = replay_clock.astimezone(ZoneInfo("Asia/Taipei"))
        now_taipei = datetime.now(ZoneInfo("Asia/Taipei"))
        same_day_completed = (
            replay_session == now_taipei.date()
            and _counterfactual_completed_source_evidence is not None
        )
        if (execution_mode != "tw_day_trade" or normalized_day_trade_observation != "session_open"
                or reference_policy != OPENING_PROVISIONAL_REFERENCE_POLICY
                or str(price_source).strip().lower() != "csv" or prices_csv is None
                or replay_clock.date() != replay_session
                or replay_clock.time().replace(tzinfo=None) < datetime.min.time().replace(hour=9)
                or (replay_session >= now_taipei.date() and not same_day_completed)
                or publish_latest or preopen_quote_priority or _prefetched_quote is not None
                or not live_output_dir
                or str(signal_id or "") != f"{market}-counterfactual-official-open-{replay_session.isoformat()}"):
            raise ValueError("counterfactual official open requires an isolated past-session paper CSV")
        if same_day_completed:
            from stockagent.live.tw_day_trade_completed_replay import verify_completed_open_sources
            if not write:
                raise ValueError("same-day counterfactual requires an isolated written paper artifact")
            verify_completed_open_sources(
                session=replay_session, observed_at=now_taipei, prices_csv=Path(prices_csv),
                raw_root=Path(config.data.parquet_root).resolve().parent / "raw",
                expected=_counterfactual_completed_source_evidence,
            )
    if execution_mode == "tw_day_trade":
        # This model starts an independent daily cohort; the paper executor
        # owns FIFO inventory. Reporting may read existing prior rows, but
        # generating older signals cannot improve today's target or holdings.
        ensure_previous_signal = False
        previous_signal_backfill_limit = 0
    if normalized_day_trade_observation not in {"session_open", "latest_quote"}:
        raise ValueError(
            "day_trade_model_observation must be session_open or latest_quote, "
            f"got {day_trade_model_observation!r}"
        )
    execution_preview_only = execution_mode != "naive"
    if device is not None:
        config.environment.device = str(device)
    os.environ["STOCKAGENT_STRICT_NO_FALLBACK"] = "1" if config.training.strict_no_fallback else "0"
    configure_inference_runtime(config)
    if getattr(config.training, "inference_backtest_autotune", None) is not None:
        os.environ["STOCKAGENT_BACKTEST_AUTOTUNE"] = (
            "1" if bool(config.training.inference_backtest_autotune) else "0"
        )
    if getattr(config.training, "inference_backtest_compile", None) is not None:
        os.environ["STOCKAGENT_BACKTEST_COMPILE"] = (
            "1" if bool(config.training.inference_backtest_compile) else "0"
        )

    runtime_prepared = time.perf_counter()
    resolved_output_dir = Path(output_dir if output_dir is not None else config.runner.output_dir)
    resolved_fold_id, checkpoint = _resolve_checkpoint(resolved_output_dir, fold_id, checkpoint_path)
    _emit_progress(progress_callback, label=progress_name, step=2, total=progress_total, message=f"checkpoint fold={resolved_fold_id}")
    market_id = str(market or "").strip()
    market_name = str(market_label or market_id or "").strip()
    source_timezone = str(data_timezone or display_timezone or DEFAULT_DISPLAY_TIMEZONE)
    display_timezone_name = str(display_timezone or DEFAULT_DISPLAY_TIMEZONE)
    display_tz = _display_zone(display_timezone_name)
    generated_at_text = datetime.now(display_tz).isoformat(timespec="seconds")
    signal_started_at_text = signal_started_wall_utc.astimezone(display_tz).isoformat(
        timespec="microseconds"
    )
    trading_frequency = str(getattr(config.trading, "frequency", "") or "")
    intraday_frequency = _is_intraday_frequency(trading_frequency)

    runtime_device = (torch.device(config.environment.device)
                      if use_completed_session_cache else resolve_device(config))
    amp_dtype = resolve_amp_dtype(config.environment.amp_dtype)
    non_blocking = bool(config.training.non_blocking_transfer and runtime_device.type == "cuda")

    completed_checkpoint_identity = (
        file_identity(checkpoint) if use_completed_session_cache else None)
    if _prepared_preopen_reference:
        with _LIVE_CHECKPOINT_CACHE_LOCK:
            if _checkpoint_cache_key(checkpoint) not in _LIVE_CHECKPOINT_CACHE:
                raise PreparedReferenceInputPending("waiting for the native checkpoint cache")
    checkpoint_payload, checkpoint_cache_key, checkpoint_cache_hit = _cached_checkpoint(checkpoint)
    checkpoint_prepared = time.perf_counter()
    _emit_progress(
        progress_callback,
        label=progress_name,
        step=3,
        total=progress_total,
        message=f"checkpoint loaded cache_hit={checkpoint_cache_hit}",
    )
    state_dict = checkpoint_payload.get("model_state_dict")
    if not isinstance(state_dict, dict):
        raise ValueError(f"Checkpoint does not contain model_state_dict: {checkpoint}")

    completed_source_fingerprint = None
    if use_completed_session_cache:
        if execution_mode != "tw_day_trade" or str(price_source).lower() != "panel":
            raise ValueError("completed inference cache requires TW day-trade panel close")
        with live_tw_public_source_read_guard(config.data.parquet_root):
            completed_source_fingerprint = _completed_panel_identity(
                config, rule_data_dir=day_trade_rule_data_dir)
        _observe_completed_panel_identity(config_path, completed_source_fingerprint)

    input_cache_observation: dict[str, Any] = {}
    prepared_panel = _reuse_prepared_live_input(
        getattr(_prefetched_quote, "prepared_input", None), config=config,
        checkpoint_key=checkpoint_cache_key,
        panel_end_date=panel_date if config.data.factorized_feature_manifest else None,
    ) if _panel_override is None else None
    if _prepared_preopen_reference:
        # The native warmup normally prepares the latest (unbounded) panel.
        # Its ordered axes and current source generation must still match.
        ends = (panel_date, None) if config.data.factorized_feature_manifest else (None,)
        for capsule_end in ends:
            with _LIVE_PANEL_CACHE_LOCK:
                capsule = _LIVE_PREPARED_INPUTS.get(
                    _prepared_input_key(config_path, checkpoint_cache_key, capsule_end))
            prepared_panel = _reuse_prepared_live_input(
                capsule, config=config, checkpoint_key=checkpoint_cache_key, panel_end_date=capsule_end)
            if prepared_panel is not None:
                input_cache_observation = dict(capsule.observation)
                break
        else:
            raise PreparedReferenceInputPending("waiting for an exact native input capsule")
    if _panel_override is not None:
        panel = _panel_override
        panel_cache_hit = True
        panel_cache_tier = "override"
    elif prepared_panel is not None:
        panel, panel_cache_hit, panel_cache_tier = prepared_panel, True, "source_fenced_capsule"
        if not _prepared_preopen_reference:
            input_cache_observation = dict(_prefetched_quote.input_cache_observation or {})
    else:
        panel, panel_cache_hit, panel_cache_tier = _build_panel(
            config,
            live_tail=True,
            panel_end_date=panel_date if config.data.factorized_feature_manifest else None,
            cache_observation=input_cache_observation,
            progress_callback=(
                (lambda phase, done, total: _emit_progress(
                    progress_callback,
                    label=progress_name,
                    step=3,
                    total=progress_total,
                    message=f"panel {phase} {done}/{total}",
                ))
                if progress_callback is not None else None
            ),
        )
    capsule_source_spec = input_cache_observation.pop("_capsule_source_spec", None)
    _emit_progress(progress_callback, label=progress_name, step=4, total=progress_total, message="panel ready")
    if prepared_panel is not None:
        alignment_cache_hit = True
    else:
        panel, alignment_cache_hit = _cached_aligned_panel(
            panel,
            checkpoint_key=checkpoint_cache_key,
            checkpoint_payload=checkpoint_payload,
            state_dict=state_dict,
            fold_dir=resolved_output_dir / f"fold_{resolved_fold_id:02d}",
            context=f"live signal {market_id or resolved_fold_id}",
            progress_callback=(
                (lambda phase, done, total: _emit_progress(
                    progress_callback, label=progress_name, step=4,
                    total=progress_total, message=f"{phase} {done}/{total}",
                )) if progress_callback is not None else None
            ),
        )
    saved_fold_id = checkpoint_payload.get("fold_id")
    if saved_fold_id is not None and int(saved_fold_id) != int(resolved_fold_id):
        raise RuntimeError(
            f"checkpoint fold mismatch: path requests {resolved_fold_id}, payload contains {saved_fold_id}"
        )
    checkpoint_contract_started = time.perf_counter()
    panel_prepared = checkpoint_contract_started
    expected_checkpoint_manifest, checkpoint_contract_cache_hit = _cached_inference_checkpoint_manifest(
        panel, config, checkpoint=checkpoint_payload,
    )
    checkpoint_contract_build_ms = (time.perf_counter() - checkpoint_contract_started) * 1000.0
    checkpoint_validation_started = time.perf_counter()
    validate_checkpoint_manifest(
        checkpoint_payload,
        expected_checkpoint_manifest,
        checkpoint_path=checkpoint,
        scope="model",
    )
    checkpoint_contract_validate_ms = (time.perf_counter() - checkpoint_validation_started) * 1000.0
    if execution_mode == "tw_day_trade" and capsule_source_spec is not None:
        _remember_prepared_live_input(panel, config=config, config_path=config_path,
            checkpoint_key=checkpoint_cache_key,
            panel_end_date=panel_date if config.data.factorized_feature_manifest else None,
            observation=input_cache_observation, source_spec=capsule_source_spec)
    manifest_prepared = time.perf_counter()
    _emit_progress(progress_callback, label=progress_name, step=5, total=progress_total, message="universe aligned")
    symbol_names = load_symbol_name_map(config.data.parquet_root)
    panel_idx, panel_fallback_notice = _resolve_usable_panel_index(panel, panel_date, config.training.lookback)
    panel_date_str = _date_string(panel.dates[panel_idx])
    if _prepared_preopen_reference and panel_date_str[:10] != str(panel_date)[:10]:
        raise PreparedReferencePending("latest accepted price date is not in the native inputs")
    panel_display_date = panel_date_str if intraday_frequency else _daily_bar_timestamp(panel_date_str, daily_bar_time)
    if panel_fallback_notice:
        market_notice = (
            f"{str(market_notice).strip()} {panel_fallback_notice}".strip()
            if market_notice
            else panel_fallback_notice
        )
    resolved_asof = asof_date or _now_text(source_timezone)
    _emit_progress(
        progress_callback,
        label=progress_name,
        step=6,
        total=progress_total,
        message=f"panel_date={panel_display_date}",
    )

    panel_prices = np.asarray(panel.close_prices[panel_idx], dtype=np.float64)
    quote_started = time.perf_counter()
    telemetry["signal_stage"] = "quote_fetch"
    partial_latency["pre_quote_prepare_ms"] = round((quote_started - signal_started) * 1000.0, 3)
    quote_requested_at_text = datetime.now(display_tz).isoformat(
        timespec="microseconds"
    )
    quote_request = _live_quote_request(
        config=config, panel=panel, panel_idx=panel_idx, execution_mode=execution_mode,
        observation=normalized_day_trade_observation, price_source=price_source,
        prices_csv=prices_csv, yahoo_chunk_size=yahoo_chunk_size,
        tw_latest_quote_cache_seconds=tw_latest_quote_cache_seconds,
        tw_latest_quote_force_refresh=tw_latest_quote_force_refresh,
        # The live provisional transport remains restricted to the canonical
        # opening cache. An explicitly isolated historical CSV is read through
        # the ordinary CSV reader and qualified separately below.
        opening_reference_policy=(OPENING_OBSERVED_REFERENCE_POLICY if counterfactual_open else reference_policy),
    )
    request_prepared = time.perf_counter()
    pre_quote_local_prepare_steps = {
        "configuration_and_runtime": round((runtime_prepared - local_request_started) * 1000, 3),
        "checkpoint_resolution_and_load": round((checkpoint_prepared - runtime_prepared) * 1000, 3),
        "panel_source_and_alignment": round((panel_prepared - checkpoint_prepared) * 1000, 3),
        "checkpoint_contract": round((manifest_prepared - panel_prepared) * 1000, 3),
        "symbols_calendar_and_quote_request": round((request_prepared - manifest_prepared) * 1000, 3),
    }
    partial_latency["pre_quote_local_prepare_steps_ms"] = pre_quote_local_prepare_steps
    quote_prefetched = bool(
        _prefetched_quote is not None
        and _prefetched_quote.request_key == _live_quote_request_key(quote_request)
        and 0.0 <= time.perf_counter() - _prefetched_quote.quote_finished <= 5.0
    )
    partial_summary["price_request_started_at"] = quote_requested_at_text
    try:
        price_snapshot = (
            _prefetched_quote.snapshot if quote_prefetched else _price_snapshot(**quote_request)
        )
    finally:
        partial_latency["quote_fetch_ms"] = round((time.perf_counter() - quote_started) * 1000.0, 3)
    quote_finished = time.perf_counter()
    local_input_started = quote_finished
    quote_received_at_text = datetime.now(display_tz).isoformat(
        timespec="microseconds"
    )
    if quote_prefetched:
        signal_started = _prefetched_quote.workflow_started
        signal_started_wall_utc = _prefetched_quote.workflow_started_utc
        signal_started_at_text = signal_started_wall_utc.astimezone(display_tz).isoformat(timespec="microseconds")
        quote_started, quote_finished = _prefetched_quote.quote_started, _prefetched_quote.quote_finished
        quote_requested_at_text = _prefetched_quote.requested_at_utc.astimezone(display_tz).isoformat(timespec="microseconds")
        quote_received_at_text = _prefetched_quote.received_at_utc.astimezone(display_tz).isoformat(timespec="microseconds")
        if _prefetched_quote.cache_only_refresh_ms is not None:
            partial_latency["cache_only_quote_refresh_ms"] = _prefetched_quote.cache_only_refresh_ms
    quote_latency_ms = (quote_finished - quote_started) * 1000.0
    partial_summary.update({"price_source": price_snapshot.source,
                            "price_response_received_at": quote_received_at_text})
    partial_latency["quote_transport"] = price_snapshot.transport_timing
    telemetry["signal_stage"] = "input_validation"
    if (
        execution_mode == "tw_day_trade"
        and normalized_day_trade_observation == "latest_quote"
        and (
            int(price_snapshot.available_count) <= 0
            or str(price_snapshot.source).startswith("panel")
        )
    ):
        raise RuntimeError(
            "latest TW quote set is unavailable; /signal_now refuses to infer "
            "from the previous close: "
            f"source={price_snapshot.source} "
            f"available={price_snapshot.available_count}/"
            f"{price_snapshot.requested_count or panel.num_symbols}"
        )
    if str(price_snapshot.source).startswith("panel_close:fallback_tw_mis_unavailable"):
        quote_notice = (
            "TWSE/TPEx MIS 本次未回傳任何盤中報價；本訊號明確改用最後完整收盤價，"
            "不視為盤中即時價格。"
        )
        market_notice = (
            f"{str(market_notice).strip()} {quote_notice}".strip()
            if market_notice
            else quote_notice
        )
    elif (
        str(price_snapshot.source).startswith("twse_tpex:mis")
        and int(price_snapshot.available_count)
        < int(price_snapshot.requested_count or panel.num_symbols)
    ):
        quote_notice = (
            "TWSE/TPEx MIS 即時報價覆蓋 "
            f"{price_snapshot.available_count}/"
            f"{price_snapshot.requested_count or panel.num_symbols}；"
            "未取得報價的標的沿用最後完整收盤價。"
        )
        market_notice = (
            f"{str(market_notice).strip()} {quote_notice}".strip()
            if market_notice
            else quote_notice
        )
    elif (
        str(price_snapshot.source).startswith("shioaji:")
        and int(price_snapshot.available_count)
        < int(price_snapshot.requested_count or panel.num_symbols)
    ):
        quote_notice = (
            "永豐 Shioaji snapshot 覆蓋本次模型存活標的 "
            f"{price_snapshot.available_count}/"
            f"{price_snapshot.requested_count or panel.num_symbols}；"
            "未取得 snapshot 的標的沿用最後完整收盤價，且沒有開盤價者不進入本次模型可交易遮罩。"
        )
        market_notice = (
            f"{str(market_notice).strip()} {quote_notice}".strip()
            if market_notice
            else quote_notice
        )
    current_prices = price_snapshot.prices
    day_trade_model_window: np.ndarray | FactorizedLiveWindow | None = None
    day_trade_feature_cutoff: str | None = None
    day_trade_live_session = False
    day_trade_observed_model_price = np.zeros((panel.num_symbols,), dtype=bool)
    day_trade_active_symbol_count = 0
    day_trade_active_open_count = 0
    day_trade_active_quote_count = 0
    day_trade_required_quote_count = 0
    day_trade_quote_observed_mask = np.zeros((panel.num_symbols,), dtype=bool)
    day_trade_open_coverage: float | None = None
    day_trade_quote_coverage: float | None = None
    day_trade_active_no_print_count = 0
    day_trade_no_print_observed_count = 0
    day_trade_no_print_reference_mask = np.zeros((panel.num_symbols,), dtype=bool)
    day_trade_provisional_reference_mask = np.zeros((panel.num_symbols,), dtype=bool)
    day_trade_provisional_reference_count = 0
    base_window_started = time.perf_counter()
    base_window_ready = opening_window_ready = base_window_started
    if execution_mode == "tw_day_trade":
        base_model_window = _cached_normalized_model_window(
            panel,
            panel_idx=panel_idx,
            lookback=config.training.lookback,
            factorized_stream=_factorized_live_stream_admitted(config),
        )
        base_window_ready = time.perf_counter()
        (
            day_trade_model_window,
            day_trade_feature_cutoff,
            day_trade_decision_time,
            day_trade_live_session,
            day_trade_observed_model_price,
        ) = _day_trade_live_model_window(
            panel,
            panel_idx=panel_idx,
            lookback=config.training.lookback,
            price_snapshot=price_snapshot,
            resolved_asof=resolved_asof,
            source_timezone=source_timezone,
            base_model_window=base_model_window,
            model_observation=normalized_day_trade_observation,
            opening_reference_policy=reference_policy,
            preopen_quote_priority=preopen_quote_priority,
            counterfactual_official_open_session=_counterfactual_official_open_session,
            defer_dense_overlay=((day_trade_signal_update_policy == SIGNAL_UPDATE_PROGRESSIVE
                                  or _prepare_progressive_opening_input)
                                 and runtime_device.type == "cuda"),
        )
        opening_window_ready = time.perf_counter()
        if not str(price_snapshot.source).startswith("panel"):
            active_mask = np.asarray(quote_request.get("request_mask") if quote_request.get("request_mask") is not None
                                     else panel.alive_mask[panel_idx], dtype=bool)
            day_trade_active_symbol_count = int(np.count_nonzero(active_mask))
            observed_open = (
                np.isfinite(np.asarray(price_snapshot.open_prices, dtype=np.float64))
                & (np.asarray(price_snapshot.open_prices, dtype=np.float64) > 0.0)
                if price_snapshot.open_prices is not None
                else np.zeros((panel.num_symbols,), dtype=bool)
            )
            if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY:
                # Count an actual same-session open even when its prior close
                # is absent: the training-compatible gap is then neutral, but
                # the observed price must not be mislabeled as provisional.
                observed_open = day_trade_observed_model_price
            day_trade_active_open_count = int(
                np.count_nonzero(active_mask & observed_open)
            )
            no_print_proof = tw_session_no_open_print_mask(price_snapshot,
                session_date=day_trade_decision_time[:10] if day_trade_live_session else None)
            last_trade_prices, _last_trade_dates = _last_completed_trade_reference(panel, panel_idx)
            day_trade_no_print_reference_mask = (no_print_proof & ~observed_open
                & np.isfinite(last_trade_prices) & (last_trade_prices > 0.0))
            day_trade_no_print_observed_count = int(np.count_nonzero(active_mask & no_print_proof))
            day_trade_active_no_print_count = int(np.count_nonzero(active_mask & day_trade_no_print_reference_mask))
            day_trade_provisional_reference_mask = _provisional_opening_reference_mask(
                policy=reference_policy, last_trades=last_trade_prices,
                observed_open=day_trade_observed_model_price, no_print_proof=no_print_proof)
            day_trade_provisional_reference_count = int(np.count_nonzero(
                active_mask & day_trade_provisional_reference_mask))
            quote_observed = (
                day_trade_observed_model_price
                if normalized_day_trade_observation == "latest_quote"
                else _day_trade_same_session_quote_observed_mask(
                    price_snapshot,
                    observed_open,
                )
            )
            day_trade_quote_observed_mask = active_mask & quote_observed
            day_trade_active_quote_count = int(
                np.count_nonzero(day_trade_quote_observed_mask)
            )
            minimum_coverage = _tw_opening_minimum_coverage()
            day_trade_required_quote_count = max(
                1,
                int(np.ceil(day_trade_active_symbol_count * minimum_coverage)),
            )
            if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY:
                # This policy promises a complete model input, not 90% newly
                # observed quotes. A genuinely missing prior trade still blocks.
                day_trade_required_quote_count = max(1, day_trade_active_symbol_count)
            day_trade_open_coverage = (
                day_trade_active_open_count / day_trade_active_symbol_count
                if day_trade_active_symbol_count > 0
                else 0.0
            )
            day_trade_quote_coverage = (
                day_trade_active_quote_count / day_trade_active_symbol_count
                if day_trade_active_symbol_count > 0
                else 0.0
            )
            partial_summary["opening_input_coverage"] = {
                "active": day_trade_active_symbol_count, "opens": day_trade_active_open_count,
                "no_prints": day_trade_active_no_print_count,
                "no_prints_observed": day_trade_no_print_observed_count,
                "no_print_reference_unavailable": day_trade_no_print_observed_count - day_trade_active_no_print_count,
                "responses": day_trade_active_quote_count, "required": day_trade_required_quote_count,
                "basis": normalized_day_trade_observation,
                "provisional_references": day_trade_provisional_reference_count,
                "reference_policy": reference_policy,
            }
            if quote_request.get("tw_trading_universe") is not None:
                partial_summary["official_trading_universe"] = quote_request["tw_trading_universe"]
                partial_summary["opening_input_coverage"].update(
                    denominator_contract="official_current_trading_symbols_in_model_v1",
                    official_trading_count=quote_request["tw_trading_universe"]["official_trading_count"])
            _require_day_trade_opening_coverage(
                live_session=day_trade_live_session,
                active=day_trade_active_symbol_count,
                opens=day_trade_active_open_count,
                responses=day_trade_active_quote_count,
                required=day_trade_required_quote_count,
                model_observation=normalized_day_trade_observation,
                no_prints=day_trade_active_no_print_count,
                provisional_references=day_trade_provisional_reference_count,
                reference_policy=reference_policy,
            )
        if day_trade_live_session:
            panel_date_str = day_trade_decision_time[:10]
            panel_display_date = day_trade_decision_time
    coverage_ready = time.perf_counter()
    _emit_progress(
        progress_callback,
        label=progress_name,
        step=7,
        total=progress_total,
        message=(
            "prices "
            f"source={price_snapshot.source} "
            f"available={price_snapshot.available_count}/"
            f"{price_snapshot.requested_count or panel.num_symbols} "
            f"decision={panel_display_date}"
        ),
    )

    previous_price_source = str(price_snapshot.source or "").strip().lower()
    uses_realtime_daily_prices = (
        not intraday_frequency
        and previous_price_source
        and previous_price_source not in {"panel", "panel_close", "close"}
        and not previous_price_source.startswith("panel")
    )
    expected_previous_data_date = (
        panel_date_str if uses_realtime_daily_prices else _previous_usable_panel_date(panel, panel_idx, config.training.lookback)
    )
    if execution_mode == "tw_day_trade" and day_trade_live_session:
        expected_previous_data_date = day_trade_feature_cutoff
    fold_dir = checkpoint.parent
    _emit_progress(progress_callback, label=progress_name, step=8, total=progress_total, message="check previous signal")
    if (
        ensure_previous_signal
        and int(previous_signal_backfill_limit) > 0
        and write
        and not intraday_frequency
        and expected_previous_data_date
        and not _weights_history_has_date(fold_dir, expected_previous_data_date)
    ):
        previous_asof = _daily_bar_timestamp(expected_previous_data_date, daily_bar_time) or expected_previous_data_date
        previous_notice = (
            f"自動補生上一交易日 `{previous_asof}` 的 live signal，作為本次上個訊號/持倉基準。"
        )
        generate_live_signal(
            market=market_id,
            market_label=market_name,
            config_path=config_path,
            output_dir=resolved_output_dir,
            live_output_dir=live_output_dir,
            fold_id=resolved_fold_id,
            checkpoint_path=checkpoint,
            weights_path=None,
            panel_date=expected_previous_data_date,
            asof_date=previous_asof,
            price_source="panel",
            prices_csv=None,
            yahoo_chunk_size=yahoo_chunk_size,
            device=device,
            top_n=top_n,
            min_abs_delta=min_abs_delta,
            signal_id=None,
            market_notice=previous_notice,
            benchmark_window_days=benchmark_window_days,
            max_turnover_warning=max_turnover_warning,
            max_top_weight_warning=max_top_weight_warning,
            max_gross_warning=max_gross_warning,
            data_timezone=data_timezone,
            display_timezone=display_timezone,
            daily_bar_time=daily_bar_time,
            write=True,
            ensure_previous_signal=True,
            previous_signal_backfill_limit=max(0, int(previous_signal_backfill_limit) - 1),
            progress_callback=progress_callback,
            progress_label=f"{progress_name}:previous",
            _panel_override=panel,
        )

    if execution_mode == "tw_day_trade":
        # The signal is a target allocation, not the account's carried state. Reading a
        # 2,700-column prior-weight parquet on the opening path cannot change
        # the model input, target, turnover, or executable order and cost about
        # 0.2 s on this host. Retain the prior close only as the price basis.
        previous_weights = np.zeros((panel.num_symbols,), dtype=np.float64)
        previous_weights_date = expected_previous_data_date or panel_date_str
        previous_weights_path = None
    else:
        previous_weights, previous_weights_date, previous_weights_path = (
            _load_previous_weights(
                panel.symbols,
                output_dir=resolved_output_dir,
                fold_id=resolved_fold_id,
                weights_path=weights_path,
                asof_date=expected_previous_data_date or panel_date_str,
                prefer_live_weights=True,
                # expected_previous_data_date is already the resolved prior
                # session for panel-close signals (or today's panel date for
                # realtime marks).
                strictly_before_asof=False,
            )
        )
    previous_weights_data_date = previous_weights_date
    previous_weights_display_date = (
        previous_weights_date if intraday_frequency else _daily_bar_timestamp(previous_weights_date, daily_bar_time)
    )
    _emit_progress(
        progress_callback,
        label=progress_name,
        step=9,
        total=progress_total,
        message=f"previous_weights={previous_weights_display_date or previous_weights_date or 'none'}",
    )
    if expected_previous_data_date and previous_weights_data_date:
        expected_prev_dt = _datetime64_second(expected_previous_data_date)
        actual_prev_dt = _datetime64_second(previous_weights_data_date)
        if expected_prev_dt is not None and actual_prev_dt is not None and actual_prev_dt != expected_prev_dt:
            expected_display = (
                expected_previous_data_date
                if intraday_frequency
                else _daily_bar_timestamp(expected_previous_data_date, daily_bar_time)
            )
            gap_notice = (
                f"上一筆持倉 `{previous_weights_display_date}` 不是上一個可用交易日 `{expected_display}`；"
                "可能有缺少的 live weights，需要補推論。"
            )
            market_notice = f"{str(market_notice).strip()} {gap_notice}".strip() if market_notice else gap_notice
    drift_base_idx = _find_panel_date_index(panel, previous_weights_date)
    if drift_base_idx is None:
        drift_base_idx = panel_idx
    drift_base_date = _date_string(panel.dates[drift_base_idx])
    drift_base_display_date = drift_base_date if intraday_frequency else _daily_bar_timestamp(drift_base_date, daily_bar_time)
    drift_base_prices = np.asarray(panel.close_prices[drift_base_idx], dtype=np.float64)
    drift = estimate_drifted_weights(previous_weights, drift_base_prices, current_prices)
    _emit_progress(progress_callback, label=progress_name, step=10, total=progress_total, message="mark previous holdings")
    account_ready = time.perf_counter()

    start = panel_idx - int(config.training.lookback) + 1
    x_np = (
        day_trade_model_window
        if day_trade_model_window is not None
        else _cached_normalized_model_window(
            panel,
            panel_idx=panel_idx,
            lookback=config.training.lookback,
            factorized_stream=_factorized_live_stream_admitted(config),
        )
    )
    mask_np = np.asarray(panel.tradable_mask[panel_idx], dtype=bool)
    futures_preview = None
    if _futures_preopen_cut is not None:
        if str(price_snapshot.source) != "panel_close" or day_trade_live_session:
            raise ValueError("futures preview must not use live execution prices")
        x_np, futures_preview = _apply_futures_preview_feature(x_np, panel, mask_np, _futures_preopen_cut)
    can_buy_np = np.asarray(panel.can_buy_mask[panel_idx] if panel.can_buy_mask is not None else mask_np, dtype=bool)
    can_sell_np = np.asarray(panel.can_sell_mask[panel_idx] if panel.can_sell_mask is not None else mask_np, dtype=bool)
    can_short_open_np = np.asarray(
        panel.can_short_open_mask[panel_idx]
        if panel.can_short_open_mask is not None
        else can_sell_np,
        dtype=bool,
    )
    # Preserve the completed-panel cash-market constraint before the temporary
    # tw_day_trade live adapter replaces its same-session masks.  The overnight
    # paper executor may reuse the model score, but it must still enforce the
    # ordinary short-sale rule and source-backed inventory available at 13:25.
    overnight_can_short_open_np = can_short_open_np.copy()
    overnight_short_capacity_shares_np = (
        np.asarray(panel.short_capacity_shares[panel_idx], dtype=np.float64)
        if panel.short_capacity_shares is not None
        else np.full((panel.num_symbols,), np.nan, dtype=np.float64)
    )
    force_short_cover_np = np.asarray(
        panel.force_short_cover_mask[panel_idx]
        if panel.force_short_cover_mask is not None
        else np.zeros_like(mask_np, dtype=bool),
        dtype=bool,
    )
    force_exit_np = np.asarray(
        panel.force_exit_mask[panel_idx]
        if panel.force_exit_mask is not None
        else np.zeros_like(mask_np, dtype=bool),
        dtype=bool,
    )
    day_trade_policy_proof: dict[str, Any] | None = None
    preopen_session_rule_preparation: dict[str, Any] | None = None
    day_trade_short_allowed: np.ndarray | None = None
    if execution_mode == "tw_day_trade":
        if preopen_quote_priority:
            # The panel preview still uses its completed-session model mask.
            # Prepare tomorrow/today's independently accepted source generation
            # now, rather than reading the same large rule Parquets at 09:00.
            prepared_at = time.perf_counter()
            _eligible, _short, rule_proof = _day_trade_model_eligibility(
                panel, session_date=resolved_asof[:10], parquet_root=config.data.parquet_root,
                rule_data_dir=day_trade_rule_data_dir,
            )
            # Read/verify the official membership and this model's intersection
            # in advance too. Building a request performs no quote acquisition
            # and does not substitute its mask for the completed-panel preview.
            prepared_request = _live_quote_request(
                config=config, panel=panel, panel_idx=panel_idx, execution_mode=execution_mode,
                observation="session_open", price_source="tw_mis", prices_csv=None,
                yahoo_chunk_size=yahoo_chunk_size, tw_latest_quote_cache_seconds=0.,
                tw_latest_quote_force_refresh=False, opening_reference_policy=reference_policy,
            )
            prepared_scope = prepared_request.get("tw_trading_universe") or {}
            preopen_session_rule_preparation = {
                "contract": "same_session_rules_prepared_without_changing_panel_preview_v1",
                "session_date": resolved_asof[:10], "symbol_count": panel.num_symbols,
                "elapsed_ms": round((time.perf_counter() - prepared_at) * 1000., 3),
                "proof": rule_proof,
                "official_scope": {key: prepared_scope.get(key) for key in (
                    "fingerprint", "session_date", "official_trading_count", "model_official_trading_count")},
            }
        mask_np, day_trade_short_allowed, day_trade_policy_proof = _day_trade_model_eligibility(
            panel, session_date=panel_date_str[:10], parquet_root=config.data.parquet_root,
            rule_data_dir=day_trade_rule_data_dir,
        )
    if execution_mode == "tw_day_trade" and day_trade_live_session:
        # Match the training policy mask BEFORE cross-stock attention/L1.
        # Missing prints block execution, not redistribute the model's risk.
        can_buy_np = mask_np & day_trade_observed_model_price
        can_sell_np = mask_np & day_trade_observed_model_price
        constraint_prices = (
            np.asarray(price_snapshot.open_prices, dtype=np.float64)
            if normalized_day_trade_observation == "session_open"
            and price_snapshot.open_prices is not None
            else np.asarray(current_prices, dtype=np.float64)
        )
        upper_np = (
            np.asarray(price_snapshot.upper_limit_prices, dtype=np.float64)
            if price_snapshot.upper_limit_prices is not None
            else np.full((panel.num_symbols,), np.nan, dtype=np.float64)
        )
        lower_np = (
            np.asarray(price_snapshot.lower_limit_prices, dtype=np.float64)
            if price_snapshot.lower_limit_prices is not None
            else np.full((panel.num_symbols,), np.nan, dtype=np.float64)
        )
        can_buy_np &= ~(
            np.isfinite(upper_np)
            & np.isclose(constraint_prices, upper_np, rtol=0.0, atol=1e-8)
        )
        can_sell_np &= ~(
            np.isfinite(lower_np)
            & np.isclose(constraint_prices, lower_np, rtol=0.0, atol=1e-8)
        )
        can_short_open_np = can_sell_np & day_trade_short_allowed
        force_short_cover_np = np.zeros_like(mask_np)
        force_exit_np = np.zeros_like(mask_np)
    execution_constraints_complete = True
    execution_constraints_notice: str | None = None
    current_weights = np.asarray(drift.weights, dtype=np.float64).copy()
    if execution_mode == "tw_day_trade":
        # The independent execution engine owns actual FIFO inventory. Do not
        # interpret yesterday's requested model weights as current holdings.
        current_weights = np.zeros_like(current_weights)

    unconstrained_aux: dict[str, torch.Tensor] | None = None
    unconstrained_raw_score_tensor: torch.Tensor | None = None
    unconstrained_raw_score_source: str | None = None
    inference_started = time.perf_counter()
    telemetry["signal_stage"] = "model_inference"
    prepare_clock_summary = _post_quote_prepare_timing(quote_finished=quote_finished,
        local_input_started=local_input_started, inference_started=inference_started)
    local_prepare_steps = {
        "notice_and_reference_setup": round((base_window_started - local_input_started) * 1000.0, 3),
        "normalized_base_window": round((base_window_ready - base_window_started) * 1000.0, 3),
        "opening_reference_overlay": round((opening_window_ready - base_window_ready) * 1000.0, 3),
        "opening_input_coverage": round((coverage_ready - opening_window_ready) * 1000.0, 3),
        "previous_account_projection": round((account_ready - coverage_ready) * 1000.0, 3),
        "execution_constraint_projection": round((inference_started - account_ready) * 1000.0, 3),
    }
    partial_latency.update(prepare_clock_summary, post_quote_prepare_steps_ms=local_prepare_steps)
    factorized_reuse = {} if (execution_preview_only and day_trade_live_session
        and day_trade_signal_update_policy == SIGNAL_UPDATE_PROGRESSIVE
        and isinstance(getattr(_prefetched_quote, "prepared_input", None), PreparedLiveInputCapsule)) else None
    cuda_forward_events = [] if execution_mode == "tw_day_trade" and runtime_device.type == "cuda" else None
    guard = (live_tw_public_source_read_guard(config.data.parquet_root)
             if use_completed_session_cache else nullcontext())
    with guard:
        if preopen_check is not None and not preopen_check(
                datetime.now(timezone.utc), admit=_futures_preopen_cut is not None):
            raise PreparedReferencePending("preopen reference yielded before model forward")
        if use_completed_session_cache:
            if day_trade_live_session or not str(price_snapshot.source).startswith("panel"):
                raise ValueError("completed inference cache refuses live observations")
            if _completed_panel_identity(config, rule_data_dir=day_trade_rule_data_dir) != completed_source_fingerprint:
                raise RuntimeError("completed source generation changed before inference; retry")
        model_output, unconstrained_output, model_cache_hit, completed_forward_cache = _live_forward_outputs(
            config=config, config_path=config_path, checkpoint=checkpoint,
            checkpoint_key=checkpoint_cache_key, state_dict=state_dict, panel=panel,
            x_np=x_np, mask_np=mask_np, runtime_device=runtime_device,
            amp_dtype=amp_dtype, non_blocking=non_blocking,
            include_unconstrained=include_unconstrained_raw_scores,
            completed_cache=use_completed_session_cache, panel_idx=panel_idx,
            source_fingerprint=completed_source_fingerprint,
            loaded_config_identity=completed_config_identity,
            loaded_checkpoint_identity=completed_checkpoint_identity,
            retain_dense_base=(day_trade_signal_update_policy == SIGNAL_UPDATE_PROGRESSIVE
                               or _prepare_progressive_opening_input),
            factorized_reuse_telemetry=factorized_reuse,
            cuda_forward_events=cuda_forward_events,
        )
    _emit_progress(progress_callback, label=progress_name, step=11, total=progress_total,
                   message=f"model result ready cache_hit={model_cache_hit}")
    with torch.inference_mode():
        model_weights_t, aux = extract_weights_and_aux(model_output)
        model_weights_t = _require_single_target_live_weights(
            model_weights_t, execution_mode=execution_mode, expected_symbols=panel.num_symbols)
        if include_unconstrained_raw_scores:
            # Inspection-only all-symbol mask retains its own exact cache key.
            _, unconstrained_aux = extract_weights_and_aux(unconstrained_output)
            unconstrained_raw_score_tensor, unconstrained_raw_score_source = _raw_score_tensor_from_model_output(
                unconstrained_output, unconstrained_aux)
        _emit_progress(progress_callback, label=progress_name, step=12, total=progress_total, message="model inference done")
        model_weights = model_weights_t[0].detach().float().cpu().numpy().astype(np.float64)
        # Quote gaps are independent execution constraints, not an all-model
        # publication barrier. Keep every model weight/score in weights_rows;
        # only the executor preview is blocked per symbol. No redistribution.
        if execution_preview_only:
            target_weights = model_weights.copy()
            if execution_mode == "tw_day_trade":
                if day_trade_live_session:
                    # Retain unsized opening targets. Missing prices block the
                    # corresponding executor order, not erase the immutable
                    # model request or redistribute it into another symbol.
                    target_weights[(target_weights > 0.0) & ~can_buy_np & day_trade_observed_model_price] = 0.0
                    target_weights[(target_weights < 0.0) & (
                        ~day_trade_short_allowed | (~can_short_open_np & day_trade_observed_model_price)
                    )] = 0.0
                    # Eligibility is proven; quote/depth/account/order receipts
                    # still belong to the paper executor, not model inference.
                    execution_constraints_complete = False
                    has_limit_snapshot = bool(
                        price_snapshot.upper_limit_prices is not None
                        and price_snapshot.lower_limit_prices is not None
                        and (
                            np.any(np.isfinite(price_snapshot.upper_limit_prices))
                            or np.any(np.isfinite(price_snapshot.lower_limit_prices))
                        )
                    )
                    execution_constraints_notice = (
                        "模型已於配重前套用同日當沖資格，執行目標另套用已知價格及賣先限制；"
                        "仍須由執行器驗證成交深度與帳戶資金，訊號不是成交回報。"
                        + ("漲跌停快照尚不完整。" if not has_limit_snapshot else "")
                    )
                else:
                    eligible = np.asarray(
                        panel.day_trade_eligible_mask[panel_idx],
                        dtype=bool,
                    )
                    can_buy_open = np.asarray(
                        panel.day_trade_can_buy_open_mask[panel_idx]
                        if panel.day_trade_can_buy_open_mask is not None
                        else np.zeros_like(mask_np),
                        dtype=bool,
                    )
                    can_sell_open = np.asarray(
                        panel.day_trade_can_sell_open_mask[panel_idx]
                        if panel.day_trade_can_sell_open_mask is not None
                        else np.zeros_like(mask_np),
                        dtype=bool,
                    )
                    long_allowed = eligible & can_buy_open & can_sell_np
                    short_allowed = eligible & can_sell_open & can_buy_np & can_short_open_np
                    target_weights[(target_weights > 0.0) & ~long_allowed] = 0.0
                    target_weights[(target_weights < 0.0) & ~short_allowed] = 0.0
            else:
                target_weights[(target_weights > 0.0) & ~can_buy_np] = 0.0
                target_weights[(target_weights < 0.0) & ~can_short_open_np] = 0.0
            target_weights[~mask_np] = 0.0
            turnover = float(np.abs(target_weights - current_weights).sum())
            estimated_trade_cost = None
        else:
            mask = torch.from_numpy(mask_np).unsqueeze(0).to(device=runtime_device, non_blocking=non_blocking)
            zero_returns = torch.zeros_like(model_weights_t, dtype=torch.float32)
            initial = torch.from_numpy(current_weights.astype(np.float32)).to(
                device=runtime_device,
                non_blocking=non_blocking,
            )
            backtest = run_backtest_torch(
                model_weights_t.float(),
                zero_returns,
                mask,
                torch.zeros((1,), device=runtime_device, dtype=torch.float32),
                buy_fee_rate=config.trading.buy_fee_rate,
                sell_fee_rate=config.trading.sell_fee_rate,
                long_only=config.trading.long_only,
                max_turnover_ratio=config.trading.max_turnover_ratio,
                gross_leverage=1.0,
                min_trade_weight=config.trading.min_trade_weight,
                portfolio_activation=config.trading.portfolio_activation,
                can_buy_mask=torch.from_numpy(can_buy_np).unsqueeze(0).to(device=runtime_device, non_blocking=non_blocking),
                can_sell_mask=torch.from_numpy(can_sell_np).unsqueeze(0).to(device=runtime_device, non_blocking=non_blocking),
                can_short_open_mask=torch.from_numpy(can_short_open_np).unsqueeze(0).to(
                    device=runtime_device,
                    non_blocking=non_blocking,
                ),
                force_short_cover_mask=torch.from_numpy(force_short_cover_np).unsqueeze(0).to(
                    device=runtime_device,
                    non_blocking=non_blocking,
                ),
                force_exit_mask=torch.from_numpy(force_exit_np).unsqueeze(0).to(
                    device=runtime_device,
                    non_blocking=non_blocking,
                ),
                return_weights_history=True,
                initial_weights=initial,
            )
            target_weights = backtest.final_weights.detach().float().cpu().numpy().astype(np.float64)
            turnover = float(backtest.turnovers[0].detach().float().cpu().item())
            estimated_trade_cost = -float(backtest.strategy_returns[0].detach().float().cpu().item())
    reused_forward = bool(factorized_reuse and factorized_reuse["hit"])
    if runtime_device.type == "cuda" and not (use_completed_session_cache or reused_forward):
        torch.cuda.synchronize(runtime_device)
    inference_finished = time.perf_counter()
    inference_latency_ms = (inference_finished - inference_started) * 1000.0
    partial_latency["model_inference_ms"] = round(inference_latency_ms, 3)
    if cuda_forward_events is not None:
        partial_latency["cuda_forward_stages"] = _observe_cuda_forward(cuda_forward_events)
    if getattr(x_np, "_stockagent_factorized_live_window", False):
        if reused_forward:
            partial_latency["factorized_input_transport"] = {"exact_forward_reused": True,
                "input_reconstruct_device_timing_complete": False}
        else:
            x_np.finish_reconstruction_timing()
            partial_latency["factorized_input_transport"] = dict(x_np.transport_stats)
    elif isinstance(x_np, DenseOpeningWindow):
        partial_latency["dense_input_transport"] = ({"exact_forward_reused": True} if reused_forward
                                                     else dict(x_np.transport_stats))
    telemetry["signal_stage"] = "format_and_publish"
    _emit_progress(progress_callback, label=progress_name, step=13, total=progress_total, message="trading constraints applied")

    if execution_preview_only:
        if execution_mode == "crypto_perpetual":
            preview_notice = (
                "crypto_perpetual 目前只顯示模型目標配置；尚未接入 Bybit 帳戶的"
                "即時保證金、既有合約數量、risk tier、未結資金費與成交回報，"
                "因此不代表可直接送出或已成交的委託。"
            )
        else:
            preview_notice = (
                f"{execution_mode} 目前顯示模型目標配置；尚未接入券商的即時可用現金、"
                "T+2 待交割款與成交回報，因此不代表已成交持倉。"
            )
        if execution_mode == "tw_day_trade":
            preview_notice += " 當沖配置僅限本交易時段，收盤前必須平倉，不會留作隔夜持倉。"
        market_notice = (
            f"{str(market_notice).strip()} {preview_notice}".strip()
            if market_notice
            else preview_notice
        )

    score_values: np.ndarray | None = None
    raw_score_values: np.ndarray | None = None
    raw_score_source: str | None = None
    published_score_field = None
    if include_unconstrained_raw_scores:
        raw_score_tensor = unconstrained_raw_score_tensor
        raw_score_source = unconstrained_raw_score_source
    else:
        raw_score_tensor, raw_score_source = _raw_score_tensor_from_model_output(
            model_output,
            aux,
        )
    if raw_score_tensor is not None:
        raw_score_values = (
            raw_score_tensor[0].detach().float().cpu().numpy().astype(np.float64)
        )
    if aux is not None:
        masked_raw_score_tensor = aux.get("score_logits")
        if masked_raw_score_tensor is None:
            masked_raw_score_tensor = aux.get("rank_logits")
        from .score_attribution_store import select_score_head
        published_score_field, score_tensor = select_score_head(aux)
        if score_tensor is not None:
            score_values = score_tensor[0].detach().float().cpu().numpy().astype(np.float64)
        if (
            raw_score_values is None
            and score_values is not None
            and not include_unconstrained_raw_scores
        ):
            raw_score_values = score_values.copy()
            raw_score_source = "centered_score_logits"

    # Materialize every CONSUMED auxiliary value, not historical token/candle
    # diagnostics that this API never reads. Reuse the canonical signal-value
    # inventory; preserve all source field names in explanation metadata.
    # Non-day-trade synchronous callers retain the same ownership boundary.
    materialize_started = time.perf_counter()
    source_aux_fields = (factorized_reuse["source_aux_fields"] if factorized_reuse
                         else sorted(str(key) for key in aux) if aux is not None else [])
    aux = _materialize_live_output_cpu({key: value for key, value in aux.items()
        if key in _COMPLETED_SIGNAL_AUX_KEYS}) if aux is not None else None
    model_output = None
    unconstrained_output = None
    model_weights_t = None
    raw_score_tensor = None
    if include_unconstrained_raw_scores:
        unconstrained_aux = None
        unconstrained_raw_score_tensor = None
    if aux is not None:
        masked_raw_score_tensor = None
        score_tensor = None
    if runtime_device.type == "cuda" and not reused_forward:
        torch.cuda.synchronize(runtime_device)
    partial_latency["gpu_output_materialized_at"] = datetime.now(display_tz).isoformat(timespec="microseconds")
    partial_latency["aux_cpu_materialization_ms"] = round((time.perf_counter() - materialize_started) * 1000, 3)
    score_runtime = None
    if (write and execution_mode == "tw_day_trade" and execution_preview_only and published_score_field
            and not _counterfactual_official_open_session and os.getenv("STOCKAGENT_TW_SCORE_CAPTURE") == "1"
            and (publish_latest or _prepared_preopen_reference or _capture_close_reference)):
        # Capture model/runtime state while this call still owns the model.
        # The following CPU continuation can overlap another mode changing
        # TF32, thread counts, and global inference settings.
        score_runtime = {"device": str(runtime_device), "torch": str(torch.__version__),
                         "cuda": torch.version.cuda, "amp_dtype": str(amp_dtype),
                         "environment_device": str(config.environment.device),
                         "tf32": bool(torch.backends.cuda.matmul.allow_tf32),
                         "cudnn_tf32": bool(torch.backends.cudnn.allow_tf32),
                         "matmul_precision": torch.get_float32_matmul_precision(),
                         "threads": torch.get_num_threads()}
    projection_ready = time.perf_counter()
    yield "cpu_projection_ready_v1"
    partial_latency["cpu_projection_queue_ms"] = round((time.perf_counter() - projection_ready) * 1000, 3)

    format_scores_finished = time.perf_counter()

    benchmark_simple = estimate_benchmark_return(
        panel.symbols,
        config.data.benchmark_name,
        drift_base_prices,
        current_prices,
        tradable_mask=mask_np,
    )
    rebalance_rows = build_rebalance_rows(
        panel.symbols,
        current_weights,
        target_weights,
        current_prices,
        drift_base_prices,
        symbol_names=symbol_names,
        min_abs_delta=min_abs_delta,
    )
    current_risk = portfolio_risk_summary(current_weights)
    target_risk = portfolio_risk_summary(target_weights)
    recent_performance = cumulative_recent_returns(
        checkpoint, window_days=benchmark_window_days,
        prefer_integer=not (execution_mode == "tw_day_trade" and config.trading.tw_day_trade_unlimited_margin_conversion),
    )
    risk_warnings = _risk_warnings(
        turnover=turnover,
        target_risk=target_risk,
        max_turnover_warning=max_turnover_warning,
        max_top_weight_warning=max_top_weight_warning,
        max_gross_warning=max_gross_warning if max_gross_warning is not None else 1.05,
        recent_performance=recent_performance,
    )
    score_drivers = _top_score_drivers(
        panel.symbols,
        raw_score_values,
        target_weights,
        current_prices,
        symbol_names=symbol_names,
        top_n=min(8, max(1, int(top_n))),
    )
    source_contract = inspect_live_feature_source(config.data)
    private_source = any(notice.get("code") == "factorized_private_raw_source"
                         for notice in source_contract.get("notices", ()))
    all_feature_drivers = [] if private_source else _feature_driver_summary(
        panel.feature_names,
        x_np.last_row() if isinstance(x_np, DenseOpeningWindow) else x_np[-1],
        target_weights,
        top_n=max(1, int(len(panel.feature_names))),
    )
    feature_drivers = all_feature_drivers[: min(8, max(1, int(top_n)))]
    confidence_proxy = None
    if score_values is not None:
        valid_scores = np.asarray(score_values, dtype=np.float64)[mask_np]
        if valid_scores.size:
            confidence_proxy = float(np.nanstd(valid_scores))
    _emit_progress(progress_callback, label=progress_name, step=14, total=progress_total, message="risk and explanations ready")
    format_risk_finished = time.perf_counter()

    weights_rows: list[dict[str, Any]] = []
    raw_score_ranks = _abs_rank(raw_score_values, panel.num_symbols)
    tw_session_no_print = tw_session_no_open_print_mask(price_snapshot,
        session_date=day_trade_decision_time[:10] if day_trade_live_session else None)
    if execution_mode == "tw_day_trade" and day_trade_live_session:
        last_trade_prices, last_trade_dates = _last_completed_trade_reference(panel, panel_idx)
    else:
        last_trade_prices = np.full(panel.num_symbols, np.nan)
        last_trade_dates = np.full(panel.num_symbols, np.datetime64("NaT"), dtype="datetime64[D]")
    opening_prices = (
        np.asarray(price_snapshot.open_prices, dtype=np.float64)
        if price_snapshot.open_prices is not None
        else np.full((panel.num_symbols,), np.nan, dtype=np.float64)
    )
    opening_price_available_count = int(
        np.count_nonzero(np.isfinite(opening_prices) & (opening_prices > 0.0))
    )
    session_open_signal = bool(
        execution_mode == "tw_day_trade"
        and day_trade_live_session
        and normalized_day_trade_observation == "session_open"
        and opening_price_available_count > 0
    )
    latest_quote_signal = bool(
        execution_mode == "tw_day_trade"
        and day_trade_live_session
        and normalized_day_trade_observation == "latest_quote"
        and np.count_nonzero(day_trade_observed_model_price) > 0
    )
    price_return = np.divide(
        current_prices,
        drift_base_prices,
        out=np.ones_like(current_prices, dtype=np.float64),
        where=np.isfinite(current_prices) & np.isfinite(drift_base_prices) & (drift_base_prices > 0.0),
    ) - 1.0
    # Reuse only within THIS inference, never across source generations. These
    # views serialize missing values; they do not provide substitute prices.
    base_price_column = _finite_float_column(drift_base_prices)
    panel_price_column = _finite_float_column(panel_prices)
    current_price_column = _finite_float_column(current_prices)
    opening_price_column = _finite_float_column(opening_prices)
    price_return_column = _finite_float_column(price_return)
    score_column = _finite_float_column(score_values) if score_values is not None else None
    raw_score_column = _finite_float_column(raw_score_values) if raw_score_values is not None else None
    last_trade_column = _finite_float_column(last_trade_prices)
    short_capacity_column = _finite_float_column(overnight_short_capacity_shares_np)
    for idx, symbol in enumerate(panel.symbols):
        delta_weight = float(target_weights[idx] - current_weights[idx])
        action = classify_rebalance_action(float(current_weights[idx]), float(target_weights[idx]), delta_weight=delta_weight)
        current_weight = float(current_weights[idx])
        raw_price_return = price_return_column[idx]
        stock_return, portfolio_contribution = _position_returns_for_finite_price(
            current_weight, raw_price_return,
        )
        weights_rows.append(
            {
                "date": resolved_asof,
                "panel_date": panel_date_str,
                "symbol": str(symbol),
                "name": str(symbol_names.get(str(symbol), "")),
                "action": action,
                "score": score_column[idx] if score_column is not None else None,
                "raw_score": (
                    raw_score_column[idx]
                    if raw_score_column is not None
                    else None
                ),
                "abs_raw_score_rank": int(raw_score_ranks[idx]),
                "model_weight": float(model_weights[idx]),
                "opening_price_wait_reason": (
                    "awaiting_first_trade_print" if tw_session_no_print[idx]
                    else "opening_price_unavailable"
                ) if execution_mode == "tw_day_trade" and day_trade_live_session
                and model_weights[idx] != 0.0 and not day_trade_observed_model_price[idx] else None,
                "current_weight": current_weight,
                "target_weight": float(target_weights[idx]),
                "delta_weight": delta_weight,
                "abs_delta_weight": abs(delta_weight),
                "base_price": base_price_column[idx],
                "panel_price": panel_price_column[idx],
                "current_price": current_price_column[idx],
                "open_price": opening_price_column[idx],
                "model_input_price_basis": (
                    ("counterfactual_official_daily_open_no_intraday_clock" if counterfactual_open
                     else normalized_day_trade_observation) if day_trade_observed_model_price[idx]
                    else "last_real_trade_provisional_source_unknown" if day_trade_provisional_reference_mask[idx]
                    else "last_real_trade_carried_no_first_print" if tw_session_no_print[idx]
                    and last_trade_column[idx] is not None
                    and normalized_day_trade_observation == "session_open"
                    else "last_trade_reference_unavailable" if tw_session_no_print[idx]
                    and normalized_day_trade_observation == "session_open" else "unresolved_source"
                ) if execution_mode == "tw_day_trade" and day_trade_live_session else None,
                "model_input_price": (
                    (opening_price_column[idx] if normalized_day_trade_observation == "session_open" else current_price_column[idx])
                    if day_trade_observed_model_price[idx] else last_trade_column[idx]
                    if (tw_session_no_print[idx] or day_trade_provisional_reference_mask[idx])
                    and normalized_day_trade_observation == "session_open" else None
                ) if execution_mode == "tw_day_trade" and day_trade_live_session else None,
                "model_input_price_is_carry": bool(
                    (tw_session_no_print[idx] or day_trade_provisional_reference_mask[idx])
                    and not day_trade_observed_model_price[idx] and last_trade_column[idx] is not None
                    and normalized_day_trade_observation == "session_open"
                ) if execution_mode == "tw_day_trade" and day_trade_live_session else None,
                "model_input_price_source_date": (
                    str(last_trade_dates[idx]) if normalized_day_trade_observation == "session_open"
                    and (tw_session_no_print[idx] or day_trade_provisional_reference_mask[idx])
                    and not day_trade_observed_model_price[idx] and last_trade_column[idx] is not None
                    else day_trade_decision_time[:10] if day_trade_observed_model_price[idx] else None
                ) if execution_mode == "tw_day_trade" and day_trade_live_session else None,
                "model_input_price_is_provisional": bool(day_trade_provisional_reference_mask[idx])
                if execution_mode == "tw_day_trade" and day_trade_live_session else None,
                "price_return": raw_price_return,
                "stock_return": stock_return,
                "portfolio_contribution": portfolio_contribution,
                "tradable": bool(mask_np[idx]),
                "can_buy": bool(can_buy_np[idx]),
                "can_sell": bool(can_sell_np[idx]),
                "overnight_can_short_open": bool(
                    overnight_can_short_open_np[idx]
                ),
                "overnight_short_capacity_shares": (
                    short_capacity_column[idx]
                    if short_capacity_column[idx] is not None
                    and short_capacity_column[idx] >= 0.0
                    else None
                ),
                "alive": bool(panel.alive_mask[panel_idx, idx]),
                "position_status": _position_status(
                    tradable=bool(mask_np[idx]),
                    current_weight=current_weight,
                    target_weight=float(target_weights[idx]),
                    model_weight=float(model_weights[idx]),
                ),
            }
        )
    format_weights_finished = time.perf_counter()
    top_positions = _top_position_rows_from_weights(weights_rows, top_n)
    weight_meta_by_symbol = {str(row.get("symbol") or ""): row for row in weights_rows}
    for row in rebalance_rows:
        meta = weight_meta_by_symbol.get(str(row.get("symbol") or ""))
        if not meta:
            continue
        row["score"] = meta.get("score")
        row["raw_score"] = meta.get("raw_score", meta.get("score"))
        row["abs_raw_score_rank"] = meta.get("abs_raw_score_rank")
        row["model_weight"] = meta.get("model_weight")
        row["open_price"] = meta.get("open_price")
        row["tradable"] = meta.get("tradable")
        row["can_buy"] = meta.get("can_buy")
        row["can_sell"] = meta.get("can_sell")
        row["position_status"] = meta.get("position_status")

    decision_rows = _build_decision_rows(
        symbols=panel.symbols,
        symbol_names=symbol_names,
        asof_date=resolved_asof,
        panel_date=panel_date_str,
        model_weights=model_weights,
        current_weights=current_weights,
        target_weights=target_weights,
        scores=score_values,
        raw_scores=raw_score_values,
        current_prices=current_prices,
        base_prices=drift_base_prices,
        price_returns=price_return,
        tradable_mask=mask_np,
        can_buy_mask=can_buy_np,
        can_sell_mask=can_sell_np,
        aux=aux,
        weight_rows_by_symbol=weight_meta_by_symbol,
    )
    for row in decision_rows:
        meta = weight_meta_by_symbol.get(str(row.get("symbol") or ""))
        if meta:
            row["open_price"] = meta.get("open_price")
    actionable_decisions = [row for row in decision_rows if str(row.get("action") or "") != "HOLD"]
    decision_action_counts = _action_counts(decision_rows)
    _emit_progress(progress_callback, label=progress_name, step=15, total=progress_total, message="rows formatted")
    format_decisions_finished = time.perf_counter()

    resolved_signal_id = signal_id or _make_signal_id(market_id, resolved_asof)
    price_timestamp = _daily_price_timestamp(
        price_snapshot=price_snapshot,
        resolved_asof=resolved_asof,
        panel_display_date=panel_display_date,
        daily_bar_time=daily_bar_time,
        source_timezone=source_timezone,
        intraday_frequency=intraday_frequency,
    )
    weights_timestamp = _decision_weights_timestamp(
        panel_data_date=panel_date_str,
        resolved_asof=resolved_asof,
        uses_realtime_daily_prices=uses_realtime_daily_prices,
    )
    signal_ready = time.perf_counter()
    signal_ready_at_text = datetime.now(display_tz).isoformat(timespec="microseconds")
    # These are sequential, nested wall-time spans within the existing
    # post-inference total. They include callbacks and scheduling stalls and
    # are not GPU-kernel time or independent additive end-to-end stages.
    format_steps = {
        "score_extract_and_progress": round((format_scores_finished - inference_finished) * 1000.0, 3),
        "risk_and_explanations": round((format_risk_finished - format_scores_finished) * 1000.0, 3),
        "weight_rows": round((format_weights_finished - format_risk_finished) * 1000.0, 3),
        "decision_rows_and_progress": round((format_decisions_finished - format_weights_finished) * 1000.0, 3),
        "price_and_signal_clock": round((signal_ready - format_decisions_finished) * 1000.0, 3),
    }
    price_receipt_timing = (
        _opening_price_receipt_timing(
            price_snapshot=price_snapshot,
            observed_mask=(
                active_mask & day_trade_observed_model_price
                if normalized_day_trade_observation == "session_open"
                else day_trade_quote_observed_mask
            ),
            required_count=day_trade_required_quote_count,
            session_date=panel_date_str,
            display_timezone=display_timezone_name,
            quote_requested_at=quote_requested_at_text,
            quote_received_at=quote_received_at_text,
            signal_ready_at=signal_ready_at_text,
            no_print_mask=active_mask & day_trade_no_print_reference_mask if normalized_day_trade_observation == "session_open" else None,
        )
        if execution_mode == "tw_day_trade"
        and day_trade_live_session
        and not str(price_snapshot.source).startswith("panel")
        else None
    )
    summary: dict[str, Any] = {
        "signal_id": resolved_signal_id,
        "generated_at": generated_at_text,
        "signal_started_at": signal_started_at_text,
        "signal_ready_at": signal_ready_at_text,
        "asof_date": resolved_asof,
        "market": market_id,
        "market_label": market_name,
        "panel_date": panel_display_date,
        "panel_data_date": panel_date_str,
        "feature_cutoff_date": (
            _daily_bar_timestamp(day_trade_feature_cutoff, daily_bar_time)
            if day_trade_feature_cutoff
            else None
        ),
        "live_session_open_feature_applied": session_open_signal,
        "live_session_open_reference_applied": bool(
            execution_mode == "tw_day_trade" and day_trade_live_session
            and reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY
            and day_trade_active_open_count + day_trade_active_no_print_count
            + day_trade_provisional_reference_count == day_trade_active_symbol_count
            and day_trade_active_symbol_count > 0),
        "live_session_latest_quote_feature_applied": latest_quote_signal,
        "day_trade_model_observation": normalized_day_trade_observation,
        "day_trade_opening_reference_policy": reference_policy,
        "day_trade_opening_reference_policy_fingerprint": hashlib.sha256(reference_policy.encode()).hexdigest(),
        "day_trade_open_gap_contract": (
            "fp32_panel_prices_previous_close_zero_if_missing_log2_sanitizer_v2"
            if execution_mode == "tw_day_trade" else None
        ),
        "day_trade_policy_mask_contract": "exact_session_eligibility_before_forward_v1" if execution_mode == "tw_day_trade" else None,
        "day_trade_policy_eligibility": day_trade_policy_proof,
        "day_trade_historical_execution": (
            {
                "entry_remainder_policy": config.trading.tw_day_trade_entry_remainder_policy,
                "terminal_unlimited_capacity": config.trading.tw_day_trade_terminal_liquidation_unlimited_capacity,
                "residual_margin_conversion": config.trading.tw_day_trade_unlimited_margin_conversion,
                "minute_volume_participation": config.trading.max_volume_participation,
                "daily_proxy_allowed": config.data.day_trade_minute_execution_allow_daily_proxy,
                "live_fill_evidence": "owned_by_runtime_backend_not_this_historical_contract",
            } if execution_mode == "tw_day_trade" else None
        ),
        "weights_date": weights_timestamp,
        "trading_frequency": trading_frequency,
        "execution_mode": execution_mode,
        "execution_preview_only": execution_preview_only,
        "execution_constraints_complete": execution_constraints_complete,
        "execution_constraints_notice": execution_constraints_notice,
        "previous_period_label": "上個訊號到現在" if intraday_frequency else "上個交易日到現在",
        "previous_weights_policy": (
            "execution_engine_owns_actual_inventory_signal_is_target_only"
            if execution_mode == "tw_day_trade"
            else (
                "live_signal_before_asof"
                if previous_weights_path
                and Path(previous_weights_path).name.startswith(
                    "live_signal_weights"
                )
                else "daily_weights_previous_trading_day"
            )
        ),
        "data_timezone": source_timezone,
        "display_timezone": display_timezone_name,
        "display_timezone_label": display_timezone_label(display_timezone_name),
        "fold_id": int(resolved_fold_id),
        "checkpoint_path": str(checkpoint),
        "checkpoint_mtime": datetime.fromtimestamp(checkpoint.stat().st_mtime, tz=display_tz).isoformat(timespec="seconds"),
        "checkpoint_fingerprint": short_file_fingerprint(checkpoint),
        "config_path": str(config_path),
        "config_fingerprint": short_file_fingerprint(Path(config_path)),
        "completed_panel_source_fingerprint": completed_source_fingerprint,
        "previous_weights_date": previous_weights_display_date,
        "previous_weights_data_date": previous_weights_data_date,
        "previous_weights_path": previous_weights_path,
        "drift_base_date": drift_base_display_date,
        "drift_base_data_date": drift_base_date,
        "price_source": price_snapshot.source,
        "price_timestamp": price_timestamp,
        "price_data_date": price_timestamp,
        "price_request_started_at": quote_requested_at_text,
        "price_response_received_at": quote_received_at_text,
        "price_available_count": int(price_snapshot.available_count),
        "price_requested_count": int(
            price_snapshot.requested_count or panel.num_symbols
        ),
        "price_receipt_timing": price_receipt_timing,
        "opening_price_available_count": opening_price_available_count,
        "opening_price_active_count": day_trade_active_open_count,
        "opening_price_required_count": day_trade_required_quote_count if normalized_day_trade_observation == "session_open" else 0,
        "opening_price_active_symbol_count": day_trade_active_symbol_count,
        "opening_price_active_coverage": day_trade_open_coverage,
        "opening_quote_active_count": day_trade_active_quote_count,
        "opening_quote_required_count": day_trade_required_quote_count,
        "opening_quote_active_coverage": day_trade_quote_coverage,
        "opening_coverage_gate_basis": ("observed_or_known_prior_trade_model_only" if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY
            else "same_session_open_or_observed_no_print" if normalized_day_trade_observation == "session_open" else "same_session_latest_quote"),
        "opening_acquisition_contract_version": (6 if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY
            else 5 if quote_request.get("tw_trading_universe") is not None else 4),
        "official_trading_universe": quote_request.get("tw_trading_universe"),
        "opening_coverage_denominator_contract": "official_current_trading_symbols_in_model_v1" if quote_request.get("tw_trading_universe") is not None else "panel_alive_mask_v1",
        "opening_no_print_active_count": day_trade_active_no_print_count,
        "opening_no_print_observed_count": day_trade_no_print_observed_count,
        "opening_no_print_reference_unavailable_count": day_trade_no_print_observed_count - day_trade_active_no_print_count,
        "opening_input_resolved_count": day_trade_active_open_count + day_trade_active_no_print_count + day_trade_provisional_reference_count,
        "opening_provisional_reference_active_count": day_trade_provisional_reference_count,
        "opening_input_required_count": day_trade_required_quote_count,
        "opening_absent_print_feature_policy": (
            "known_prior_trade_model_only_unknown_is_provisional_not_no_print"
            if reference_policy == OPENING_PROVISIONAL_REFERENCE_POLICY
            else "carry_last_real_trade_model_only_unknown_keeps_missing_sentinel"),
        "opening_no_print_model_price_policy": OPENING_LAST_TRADE_REFERENCE_CONTRACT,
        "opening_no_print_model_price_reference_field": "model_input_price",
        "opening_model_inputs_ready": True if execution_mode == "tw_day_trade" and day_trade_live_session else None,
        "opening_source_complete": day_trade_active_open_count == day_trade_active_symbol_count if execution_mode == "tw_day_trade" and day_trade_live_session else None,
        "opening_all_symbols_complete": day_trade_active_open_count == day_trade_active_symbol_count,
        "opening_missing_symbols": [
            panel.symbols[int(idx)] for idx in np.flatnonzero(
                np.asarray(quote_request["request_mask"], dtype=bool) & ~day_trade_observed_model_price
            )
        ] if execution_mode == "tw_day_trade" else [],
        "model_observation_active_count": int(
            np.count_nonzero(day_trade_observed_model_price)
        ),
        "live_latency": {
            "schema_version": 2,
            "input_cache_observation": input_cache_observation or None,
            "prefetch_input_cache_observation": (
                getattr(_prefetched_quote, "input_cache_observation", None) if quote_prefetched else None),
            "panel_cache_hit": bool(panel_cache_hit),
            "panel_cache_tier": str(panel_cache_tier),
            "checkpoint_cache_hit": bool(checkpoint_cache_hit),
            "model_cache_hit": bool(model_cache_hit),
            "completed_forward_cache": completed_forward_cache,
            "factorized_exact_forward_cache": (
                {"contract": factorized_reuse["contract"], "hit": reused_forward}
                if factorized_reuse and factorized_reuse["input_kind"] == "factorized" else None),
            "dense_exact_forward_cache": (
                {"contract": factorized_reuse["contract"], "hit": reused_forward}
                if factorized_reuse and factorized_reuse["input_kind"] == "dense" else None),
            "alignment_cache_hit": bool(alignment_cache_hit),
            "checkpoint_contract_cache_hit": bool(checkpoint_contract_cache_hit),
            "checkpoint_contract_build_ms": round(checkpoint_contract_build_ms, 3),
            "checkpoint_contract_validate_ms": round(checkpoint_contract_validate_ms, 3),
            "quote_prefetched_outside_model_lock": quote_prefetched,
            "quote_preparation_queue_ms": getattr(_prefetched_quote, "preparation_queue_ms", None) if quote_prefetched else None,
            "cache_only_quote_refresh_ms": partial_latency.get("cache_only_quote_refresh_ms"),
            "pre_quote_prepare_ms": round(
                float((quote_started - signal_started) * 1000.0), 3
            ),
            "quote_fetch_ms": round(float(quote_latency_ms), 3),
            **prepare_clock_summary,
            "post_quote_prepare_steps_ms": local_prepare_steps,
            "pre_quote_local_prepare_steps_ms": pre_quote_local_prepare_steps,
            "model_inference_ms": round(float(inference_latency_ms), 3),
            "cuda_forward_stages": partial_latency.get("cuda_forward_stages"),
            "factorized_input_transport": partial_latency.get("factorized_input_transport"),
            "dense_input_transport": partial_latency.get("dense_input_transport"),
            "post_inference_format_ms": round(
                float((signal_ready - inference_finished) * 1000.0), 3
            ),
            "post_inference_format_steps_ms": format_steps,
            "post_inference_format_steps_contract": "sequential_nested_wall_time_v1",
            "compute_before_publish_ms": round(
                float((signal_ready - signal_started) * 1000.0), 3
            ),
            "quote_transport": (
                dict(price_snapshot.transport_timing)
                if isinstance(price_snapshot.transport_timing, dict)
                else None
            ),
        },
        "signal_price_contract": {
            "schema_version": 1,
            "model_observation": (
                "session_open"
                if session_open_signal
                else "intraday_latest_quote"
                if latest_quote_signal
                else "completed_panel"
            ),
            "history_effective_price": (
                "session_open" if session_open_signal else "current_price"
            ),
            "intraday_prices_allowed_in_portfolio_history": False,
            "opening_execution_eligible": session_open_signal,
        },
        "symbol_count": int(panel.num_symbols),
        "valid_price_count": int(drift.valid_price_count),
        "portfolio_simple_return": None if execution_preview_only else float(drift.simple_return),
        "portfolio_log_return": None if execution_preview_only else float(drift.log_return),
        "benchmark_simple_return": float(benchmark_simple),
        "turnover": turnover,
        "estimated_trade_cost": estimated_trade_cost,
        "current_gross": float(current_risk["gross"]),
        "target_gross": float(target_risk["gross"]),
        "current_risk": current_risk,
        "target_risk": target_risk,
        "risk_warnings": risk_warnings,
        "score_contract": {
            "schema_version": 2,
            "raw_score": raw_score_source or "unavailable",
            "raw_score_scope": (
                "all_checkpoint_symbols_unmasked"
                if include_unconstrained_raw_scores and raw_score_values is not None
                else "trade_attention_mask"
                if raw_score_values is not None
                else "unavailable"
            ),
            "raw_score_filters_applied": False,
            "score": published_score_field or "unavailable",
        },
        "market_notice": str(market_notice) if market_notice else None,
        "recent_performance": recent_performance,
        "model_explanation": {
            "source": (
                "score logits, trading constraints and target weights; private raw feature proxies withheld"
                if private_source else
                "score logits, trading constraints, target weights, and weighted latest-feature proxy"
            ),
            "confidence_proxy_score_std": confidence_proxy,
            "top_score_drivers": score_drivers,
            "top_feature_drivers": feature_drivers,
            "all_feature_drivers": all_feature_drivers,
            "feature_proxy_publication_allowed": not private_source,
            "decision_rows": int(len(decision_rows)),
            "actionable_decision_rows": int(len(actionable_decisions)),
            "action_counts": decision_action_counts,
            "aux_fields": (
                completed_forward_cache["output_projection"]["source_aux_fields"]
                if completed_forward_cache is not None else
                source_aux_fields
            ),
        },
        "top_positions": top_positions,
        "rebalance": rebalance_rows[: max(0, int(top_n))],
        "decision_explanations": actionable_decisions[: max(0, int(top_n))],
    }
    summary["live_latency"].update({key: partial_latency[key] for key in (
        "gpu_output_materialized_at", "aux_cpu_materialization_ms", "cpu_projection_queue_ms") if key in partial_latency})
    if source_contract.get("required"):
        summary["source_publication_contract"] = {
            "contract": "model_derived_paper_signals_only_v1",
            "raw_source_publication": False,
            "feature_proxy_publication_allowed": not private_source,
            "research_only": True,
            "historical_point_in_time_proven": False,
            "logical_feature_count": len(panel.feature_names),
        }
    if counterfactual_open:
        summary.update({
            "counterfactual_signal_regeneration": True,
            "simulation_only": True,
            "production_order_possible": False,
            "replay_effective_signal_at": resolved_asof,
            "counterfactual_official_open_session": _counterfactual_official_open_session,
            "counterfactual_open_clock_known": False,
            "counterfactual_historical_revision_history_proven": False,
            "price_timestamp": None,
            "price_data_date": _counterfactual_official_open_session,
            "opening_live_source_coverage_proven": False,
            "opening_source_complete": None,
            "opening_all_symbols_complete": None,
            "opening_price_coverage_scope": "retrospective_daily_open_not_decision_time",
            "counterfactual_lookahead_warning": (
                "The official daily open was retrieved after the session; its first-print "
                "time and availability at the hypothetical decision are not established."
            ),
        })
    from stockagent.live.opening_signal_revision import opening_input_fingerprint, revision_fields
    from stockagent.live.market_config import SIGNAL_UPDATE_ONCE, SIGNAL_UPDATE_PROGRESSIVE
    if day_trade_signal_update_policy != SIGNAL_UPDATE_ONCE:
        if (day_trade_signal_update_policy != SIGNAL_UPDATE_PROGRESSIVE
                or execution_mode != "tw_day_trade" or not day_trade_live_session
                or normalized_day_trade_observation != "session_open"
                or reference_policy != OPENING_PROVISIONAL_REFERENCE_POLICY):
            raise ValueError("progressive rebalance requires current-session provisional opening inputs")
        summary.update(revision_fields(policy=day_trade_signal_update_policy,
            signal_id=resolved_signal_id,
            input_fingerprint=opening_input_fingerprint(_live_quote_request_key(quote_request),
                price_snapshot, session_date=day_trade_decision_time[:10]),
            previous=_previous_opening_signal))
        sealed = (factorized_reuse or {}).get("opening_pair_input")
        if (sealed is not None and 0 <= sealed["column"] < len(panel.feature_names)
                and panel.feature_names[sealed["column"]] == DAY_TRADE_OPEN_GAP_FEATURE):
            summary["opening_feature_pair_input"] = sealed
    elif _previous_opening_signal is not None:
        raise ValueError("frozen opening signals cannot consume a revision parent")
    if write:
        if live_output_dir is not None:
            output_root = Path(live_output_dir)
        elif market_id:
            output_root = resolved_output_dir / "live_signals" / market_id
        else:
            output_root = resolved_output_dir / "live_signals"
        output_path = _signal_output_dir(output_root, resolved_asof, resolved_signal_id)
        summary["output_dir"] = str(output_path)
        summary["summary_path"] = str(output_path / "summary.json")
        summary["weights_path"] = str(output_path / "target_weights.parquet")
        summary["execution_weights_path"] = str(
            output_path / "execution_weights.json"
        )
        summary["rebalance_path"] = str(output_path / "rebalance.parquet")
        summary["decision_explanation_path"] = str(output_path / "decision_explanations.parquet")
        summary["positions_markdown_path"] = str(output_path / "target_positions.md")
        summary["rebalance_markdown_path"] = str(output_path / "rebalance.md")
        summary["decision_explanation_markdown_path"] = str(output_path / "decision_explanations.md")
        summary["decision_report_path"] = str(output_path / "decision_report.md")
        summary["model_explanation_path"] = str(output_path / "model_explanation.json")
        summary["discord_message_path"] = str(output_path / "discord_message.md")
    message = format_signal_message(summary, max_rows=top_n)
    _emit_progress(progress_callback, label=progress_name, step=16, total=progress_total, message="discord message ready")
    result = LiveSignalResult(
        summary=summary,
        weights_rows=weights_rows,
        rebalance_rows=rebalance_rows,
        decision_rows=decision_rows,
        message=message,
        output_dir=None,
    )
    if futures_preview is not None:
        result.summary["futures_preview"] = futures_preview
    if preopen_quote_priority:
        from stockagent.live.opening_price_priority import build_priority_rows
        result._opening_priority_rows = build_priority_rows(panel, panel_idx, weights_rows,
            _last_completed_trade_reference(panel, panel_idx)[1])
        result.summary["preopen_quote_priority_contract"] = "last_known_trade_panel_preview_not_signal_v1"
        result.summary["preopen_session_rule_preparation"] = preopen_session_rule_preparation
        result.summary["preopen_priority_config_dependencies"] = [
            {"path": str(path.absolute()), "identity": list(signature[1:])}
            for path, signature in priority_config_sources.items()]
    if write:
        result_path = Path(summary["output_dir"])
        result_path.mkdir(parents=True, exist_ok=True)
        result.output_dir = str(result_path)
        result.summary["output_dir"] = result.output_dir
        execution_fields = (
            "symbol",
            "name",
            "action",
            "score",
            "raw_score",
            "model_weight",
            "opening_price_wait_reason",
            "target_weight",
            "tradable",
            "can_buy",
            "can_sell",
            "open_price",
            "current_price",
        )
        weight_projection_started = time.perf_counter()
        execution_rows = [{key: row.get(key) for key in execution_fields} for row in result.weights_rows]
        weight_write = {"row_projection_ms": round((time.perf_counter() - weight_projection_started) * 1000, 3)}
        _atomic_write_compact_json(
            result_path / "execution_weights.json",
            {
                "schema_version": 1,
                "market": market_id,
                "signal_id": resolved_signal_id,
                "rows": execution_rows,
            },
            timings=weight_write,
        )
        del execution_rows
        published_at = datetime.now(display_tz).isoformat(timespec="microseconds")
        result.summary["artifact_published_at"] = published_at
        result.summary["live_latency"]["artifact_publish_ms"] = round(
            float((time.perf_counter() - signal_ready) * 1000.0), 3
        )
        result.summary["live_latency"]["input_to_publish_ms"] = round(
            float((time.perf_counter() - signal_started) * 1000.0), 3
        )
        summary_path = result_path / "summary.json"
        write_spans = {"contract": "signal_fsync_and_head_nested_wall_time_v1", "weights": weight_write}
        result.summary["live_latency"]["artifact_write_spans"] = write_spans
        summary_write = {}
        _atomic_write_json(summary_path, result.summary, timings=summary_write)
        write_spans["summary"] = summary_write
        pointer_payload = {
            "schema_version": 2,
            "market": market_id,
            "signal_id": resolved_signal_id,
            "signal_started_at": signal_started_at_text,
            "signal_ready_at": signal_ready_at_text,
            "artifact_published_at": published_at,
            "artifact_complete": False,
            "summary_path": str(summary_path),
            "weights_path": str(result_path / "target_weights.parquet"),
            "execution_weights_path": str(
                result_path / "execution_weights.json"
            ),
        }
        publication_path = None
        if publish_latest:
            head_write = {}
            publication_path = _publish_signal_pointer(output_root, result.summary, pointer_payload, timings=head_write)
            write_spans["head"] = head_write
            pointer_kind = 'reference' if publication_path.name == 'latest_reference.json' else 'execution'
            result.summary[f"{pointer_kind}_pointer_written_at"] = datetime.now(display_tz).isoformat(timespec="microseconds")
            result.summary["live_latency"][f"input_to_{pointer_kind}_pointer_ms"] = round(
                (time.perf_counter() - signal_started) * 1000.0, 3
            )
        # The pointer is already durable. Attribute scores as a best-effort
        # side effect; even admission failures must not retry that publication.
        if publication_path is not None:
            telemetry["signal_summary"] = result.summary
            telemetry["signal_stage"] = "post_publication"
        score_summary = result.summary
        def hand_off_publication(phase, reference_commit=None):
            # The version belongs to the already-published head. A flat signal,
            # missing score head, disabled/full/blocked capture, or late worker
            # must never cause that version to disappear from the UI.
            version_started = time.perf_counter()
            try:
                from .tw_signal_versions import index_committed_signal
                repo = Path(__file__).resolve().parents[2]
                if phase == "opening":
                    retained = write_spans["head"].get("opening_version_retained", False)
                    state = {"same_commit_retained": retained}
                    if not retained:  # Cross-filesystem/unsupported filesystem fallback, never fabricate a publication.
                        state["indexed"] = index_committed_signal(repo,score_summary,
                            result_path / "summary.json",phase,pointer_payload)
                else:
                    state = {"indexed":index_committed_signal(repo,score_summary,
                        result_path / "summary.json",phase, reference_commit)}
                score_summary["live_latency"]["version_index"] = {**state, "phase": phase,
                    "post_head_ms": round((time.perf_counter() - version_started) * 1000., 3)}
            except Exception as exc:
                import logging
                logging.getLogger(__name__).exception("version index failed after commit: market=%s phase=%s",
                                                       market_id, phase)
                score_summary["live_latency"]["version_index"] = {
                    "indexed": False, "phase": phase, "error_type": type(exc).__name__}

        def hand_off_score(phase, reference_commit=None):
            hand_off_publication(phase, reference_commit)
            if score_runtime is None:
                return
            score_capture_started = time.perf_counter()
            try:
                from .score_attribution_capture import schedule_score_capture
                score_capture_admitted = schedule_score_capture(
                    repo=Path(__file__).resolve().parents[2], artifact_dir=result_path.absolute(),
                    summary=score_summary, score_field=published_score_field, window=x_np, mask=mask_np,
                    symbols=panel.symbols, features=panel.feature_names,
                    dates=panel.dates[panel_idx-int(config.training.lookback)+1:panel_idx+1],
                    code=source_code_for_score, config_path=Path(config_path).absolute(),
                    config=config, checkpoint=checkpoint, checkpoint_key=checkpoint_cache_key,
                    published_head=publication_path.name if publication_path is not None else None,
                    phase=phase, reference_commit=reference_commit, runtime=score_runtime)
                score_summary["live_latency"]["score_capture_enqueue"] = {
                    "admitted": score_capture_admitted, "phase": phase,
                    "post_pointer_wall_ms": round((time.perf_counter() - score_capture_started) * 1000., 3)}
            except Exception as exc:
                score_summary["live_latency"]["score_capture_enqueue"] = {
                    "admitted": False, "phase": phase, "error_type": type(exc).__name__}
        if (execution_mode == "tw_day_trade" and execution_preview_only and not any(score_summary.get(k) for k in
                ("counterfactual_signal_regeneration", "counterfactual_official_open_session", "simulation_replay"))):
            if day_trade_live_session and publication_path is not None and publication_path.name == "latest_signal.json":
                hand_off_score("opening")
            elif not publish_latest and (_prepared_preopen_reference or _capture_close_reference):
                phase = ("futures_preopen" if _futures_preopen_cut is not None else
                         "preopen" if _prepared_preopen_reference else "close")
                # If capture is off, do not retain the model, CPU tensor or
                # feature axes just to remember the compact publication.
                transfer = hand_off_score if score_runtime is not None else hand_off_publication
                result._reference_score_handoff = lambda pointer: transfer(phase, pointer)
        # The execution contract is now visible to the separate simulation
        # process. Rich Parquet/Markdown/Discord artifacts are completed after
        # that causal handoff and may not delay the order-simulation ledger.
        def complete_artifacts() -> None:
            completion_started = time.perf_counter()
            result.output_dir = _write_outputs_to_dir(result, result_path)
            live_weights_path = (
                None
                if execution_preview_only
                else write_live_weights_history(
                    checkpoint.parent,
                    result.summary,
                    result.weights_rows,
                )
            )
            if live_weights_path:
                result.summary["live_weights_path"] = live_weights_path
            completed_at = datetime.now(display_tz).isoformat(timespec="microseconds")
            result.summary["artifact_completed_at"] = completed_at
            result.summary["live_latency"]["rich_artifact_write_ms"] = round(
                (time.perf_counter() - completion_started) * 1000.0, 3
            )
            result.summary["live_latency"]["rich_artifact_complete_ms"] = round(
                float((time.perf_counter() - signal_ready) * 1000.0), 3
            )
            _atomic_write_json(summary_path, result.summary)
            if publish_latest:
                # Delayed reporting must never roll back a newer signal.
                _complete_latest_signal_pointer(
                    publication_path, pointer_payload,
                )

        result._complete_artifacts = complete_artifacts
        if not defer_rich_artifacts:
            finalize_live_signal_artifacts(result)
    _emit_progress(progress_callback, label=progress_name, step=17, total=progress_total, message="done")
    return result
