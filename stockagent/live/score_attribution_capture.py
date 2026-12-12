"""Post-publication capture of exact live-model inputs, not market data repair.

The signal publisher only puts immutable CPU references in a bounded queue.
One isolated thread serializes outside the opening window. A separate process
consumes committed receipts; neither the browser nor the trading loop runs it.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime, time
import hashlib
import logging
import os
from pathlib import Path
from queue import Empty, Full, Queue
import tempfile
import threading
import weakref
from zoneinfo import ZoneInfo

import numpy as np

from .public_dashboards import public_paper_signal_key
from .score_attribution_store import (
    CAPTURE_CONTRACT, INPUT_LIMIT, SCORE_FIELDS, attribution_root, digest_file, generation, read_object,
    reference_commit_path, revision_directory, write_private_json,
)


TAIPEI = ZoneInfo("Asia/Taipei")
LOG = logging.getLogger(__name__)
_QUEUE = Queue(maxsize=4096)
_START = threading.Lock()
_WRITER = None
_OBJECTS = OrderedDict()
_PIN_LOCK = threading.Lock()
_PINNED: dict[int, tuple[int, int]] = {}
_PINNED_BYTES = 0
_MAX_PINNED_BYTES = 6 * 1024**3
_PENDING = threading.BoundedSemaphore(_QUEUE.maxsize)
_MAX_RETRY_AGE = 24 * 60 * 60


def _code_fingerprint(rows) -> str:
    from stockagent.live.completed_inference_cache import identity_digest

    # A copied read-only release has new inode metadata, but identical source.
    return identity_digest([(str(row["path"]), str(row["sha256"])) for row in rows])


def _capture_window_closed(now: datetime) -> bool:
    local = now.astimezone(TAIPEI).time()
    return time(8, 20) <= local < time(9, 10)


@dataclass(frozen=True)
class _Capture:
    root: Path
    directory: Path
    result_path: Path
    identity: dict
    window: object
    mask: np.ndarray
    symbols: tuple[str, ...]
    features: tuple[str, ...]
    dates: tuple[str, ...]
    code: list
    config: object
    checkpoint: Path
    checkpoint_key: str


@dataclass(frozen=True)
class _FactorizedEvidence:
    """Only immutable reconstruction inputs, never a live GPU/cache owner."""
    base: np.ndarray
    shape: tuple
    rows: tuple
    manifest: dict
    source_root: Path
    row_offset: int
    symbol_indices: tuple
    overlay: tuple | None


def _snapshot_window(window):
    if not getattr(window, "_stockagent_factorized_live_window", False):
        return window
    view = window.features
    source = getattr(view, "source", view)
    if not getattr(source, "_live_prepared_packet_owner", False) or source.base.flags.writeable:
        raise ValueError("factorized live window has no verified immutable owner")
    rows = (view.rows[window.start:window.stop].tolist() if hasattr(view, "rows")
            else range(window.start, window.stop))
    return _FactorizedEvidence(source.base, tuple(window.shape), tuple(rows), source.manifest,
        source.root, int(source._row_offset), tuple(source.symbol_indices.tolist()), window.overlay)


def _pin_info(window):
    base = window if type(window) is np.ndarray else window.base
    if not isinstance(base, np.ndarray) or base.flags.writeable:
        raise ValueError("score capture cannot retain a mutable input")
    while isinstance(base.base, np.ndarray):
        base = base.base
    return id(base), base.nbytes


def _reserve_window(window):
    global _PINNED_BYTES
    owner, size = _pin_info(window)
    with _PIN_LOCK:
        slot = _PINNED.get(owner)
        if slot is None:
            if _PINNED_BYTES + size > _MAX_PINNED_BYTES:
                return False
            _PINNED_BYTES += size
        _PINNED[owner] = (size, 1 if slot is None else slot[1] + 1)
    return True


def _release_window(window):
    global _PINNED_BYTES
    owner, _ = _pin_info(window)
    with _PIN_LOCK:
        size, count = _PINNED[owner]
        if count == 1:
            del _PINNED[owner]
            _PINNED_BYTES -= size
        else:
            _PINNED[owner] = (size, count - 1)


def schedule_score_capture(*, repo: Path, artifact_dir: Path, summary: dict, score_field: str,
                           window, mask, symbols, features, dates, code,
                           config_path, config, checkpoint, checkpoint_key, runtime: dict,
                           published_head: str | None = None, phase: str = "opening",
                           reference_commit: dict | None = None) -> bool:
    """No hashes, model calls, Parquet decoding or disk writes on this path."""
    if score_field not in SCORE_FIELDS or not summary.get("signal_id") or not summary.get("market"):
        return False
    if os.getenv("STOCKAGENT_TW_SCORE_CAPTURE", "0") != "1":
        return False
    try:
        day = str(summary["asof_date"])[:10]
        key = public_paper_signal_key({"market": summary["market"], "session_date": day,
                                       "signal_id": summary["signal_id"]})
        root = attribution_root(repo)
        directory = revision_directory(root, summary["market"], day, key)
        archive = (str(artifact_dir / "summary.json")
                   if published_head == "latest_signal.json" else None)
        published_at = summary["artifact_published_at"]
        reference_session = day
        if phase != "opening":
            from .tw_day_trade_daily_references import validate_reference

            if (reference_commit is None or reference_commit["market"] != summary["market"]
                    or reference_commit["signal_id"] != summary["signal_id"]):
                raise ValueError("score capture requires a committed reference for the same artifact")
            path = Path(reference_commit["summary_path"])
            if (not path.is_absolute() or path.name != "summary.json"
                    or path.parent.name != summary["signal_id"]
                    or str(path.with_name("execution_weights.json")) != reference_commit["execution_weights_path"]):
                raise ValueError("score reference members disagree")
            # The canonical reference publisher already resolved the path.
            # A market root mounted through an alias is not another signal.
            artifact_dir = path.parent
            contract = validate_reference(reference_commit, summary, phase=phase)
            published_at = reference_commit["reference_evidence"]["published_at"]
            reference_session = contract.session_date
        elif reference_commit is not None:
            raise ValueError("a reference cannot serve as an opening publication")
        identity = {"contract": CAPTURE_CONTRACT, "market": summary["market"], "day": day, "phase": phase,
            "key": key, "signal_id": summary["signal_id"], "score_field": score_field,
            "published_at": published_at, "session_date": reference_session, "config_path": str(config_path),
            "runtime": runtime, "checkpoint_fingerprint": summary.get("checkpoint_fingerprint"),
            "published_opening_artifact": archive}
        if reference_commit is not None:
            identity["reference_commit"] = reference_commit
            if phase == "close":
                from .tw_signal_versions import CLOSE_LATEST, close_artifact_root, rolling_input_root
                if (path.parents[1].name in (day,str(summary["asof_date"])) and
                        close_artifact_root({**identity, "artifact_asof":path.parents[1].name,"summary_path": str(path)}) is not None):
                    identity["retention"] = CLOSE_LATEST
                    directory = revision_directory(rolling_input_root(root, summary["market"], day, key),
                                                   summary["market"], day, key)
        carrier = _snapshot_window(window)
        record = _Capture(root, directory, artifact_dir, identity, carrier, np.asarray(mask, dtype=bool).copy(),
            tuple(symbols), tuple(features), tuple(str(day)[:10] for day in dates), code, config,
            Path(checkpoint), checkpoint_key)
        if not _PENDING.acquire(blocking=False):
            raise Full
        try:
            if not _reserve_window(carrier):
                raise Full
            try:
                _QUEUE.put_nowait(record)
            except Full:
                _release_window(carrier)
                raise
        except BaseException:
            _PENDING.release()
            raise
    except (Full, ValueError, KeyError, TypeError):
        LOG.warning("score input capture not admitted; original signal was already published")
        return False
    _start_writer()
    return True


def _start_writer():
    global _WRITER
    with _START:
        if _WRITER is None or not _WRITER.is_alive():
            _WRITER = threading.Thread(target=_writer, name="score-input-capture", daemon=True)
            _WRITER.start()


def _retryable_capture_failure(error):
    from errno import EAGAIN, EDQUOT, EINTR, ENOSPC, EROFS, ESTALE, ETIMEDOUT

    return (isinstance(error, _VaultGrowthDenied) or isinstance(error, OSError)
            and error.errno in {EAGAIN, EDQUOT, EINTR, ENOSPC, EROFS, ESTALE, ETIMEDOUT})


def _writer(*, clock=None, wall=None, sleep=None):
    from heapq import heappop, heappush
    from itertools import count
    from time import monotonic, sleep as real_sleep

    clock = clock or monotonic
    wall = wall or (lambda: datetime.now(TAIPEI))
    sleep = sleep or real_sleep
    retries = []
    serial = count()
    while True:
        if _capture_window_closed(wall()):
            sleep(15.)
            continue
        now = clock()
        if retries and retries[0][0] <= now:
            _, _, expires, attempts, record = heappop(retries)
        else:
            try:
                record = _QUEUE.get(timeout=min(15., retries[0][0] - now) if retries else 15.)
            except Empty:
                continue
            expires, attempts = clock() + _MAX_RETRY_AGE, 0
        if _capture_window_closed(wall()):
            heappush(retries, (clock(), next(serial), expires, attempts, record))
            continue
        retained = False
        try:
            persist_capture(record)
        except Exception as error:
            # Keep ownership of the SAME immutable bytes, not a fresh snapshot.
            # A denied revision never blocks other queued, writable versions.
            now = clock()
            if _retryable_capture_failure(error) and now < expires:
                sequence = next(serial)
                due = now + min(300., 5. * 2 ** min(attempts, 6)) + (sequence % 31) / 31
                heappush(retries, (min(expires, due), sequence, expires, attempts + 1, record))
                retained = True
                if attempts == 0:
                    LOG.warning("score input capture retry queued day=%s market=%s key=%s: %s",
                                record.identity["day"], record.identity["market"], record.identity["key"], type(error).__name__)
            else:
                LOG.exception("score input capture failed for day=%s market=%s key=%s",
                              record.identity["day"], record.identity["market"], record.identity["key"])
        if not retained:
            _release_window(record.window)
            _QUEUE.task_done()
            _PENDING.release()
        del record


def drain_score_captures(timeout_seconds: float) -> bool:
    """Normal isolated producer exit only. Never use on the publication path."""
    # Queue.join has no deadline; this condition also covers the item already
    # dequeued but not yet durable.
    with _QUEUE.all_tasks_done:
        return _QUEUE.all_tasks_done.wait_for(lambda: not _QUEUE.unfinished_tasks, timeout_seconds)


def _array_digest(array: np.ndarray) -> str:
    digest = hashlib.sha256()
    digest.update(repr((array.dtype.str, array.shape)).encode("ascii"))
    digest.update(memoryview(array).cast("B"))
    return digest.hexdigest()


def _admit_vault_growth(root: Path, growth: int) -> dict:
    # This immutable input vault isn't a provider download. Use the physical
    # capacity owner directly, only on a background content-addressed miss.
    from stockagent.data_sync.cache_capacity import acquisition_dispatch_status
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    try:
        return acquisition_dispatch_status(root, maximum_growth_bytes=growth)
    except CapacityDeferred as error:
        raise _VaultGrowthDenied(error.details) from error
    except (OSError, ValueError, RuntimeError) as error:
        # A damaged policy / unavailable probe is not a changed model input.
        raise _VaultGrowthDenied({"reason": "capacity_probe_failed"}) from error


class _VaultGrowthDenied(OSError):
    def __init__(self, admission: dict):
        reason = admission.get("reason") or admission.get("state")
        # Diagnostics are private and bounded; don't persist an arbitrary
        # provider message, host identity or physical path in a receipt.
        self.reason = reason if reason in (
            "not_enrolled", "filesystem_reserve", "physical_backing_reserve", "capacity_probe_failed",
            "physical_backing_headroom_unconfirmed", "provider_workspace_unavailable",
            "redirected_acquisition_workspace",
        ) else "capacity_deferred"
        super().__init__(self.reason)


def _archive_base(root: Path, array: np.ndarray, *, admit) -> dict:
    if (type(array) is not np.ndarray or array.ndim != 3 or array.dtype != np.float32
            or not array.flags.c_contiguous or array.flags.writeable):
        raise ValueError("live input must have a private immutable Float32 base")
    cache_key = str(root), id(array)
    cached = _OBJECTS.get(cache_key)
    if cached and cached[0]() is array:
        try:
            if generation(cached[1]) == cached[2]:
                _OBJECTS.move_to_end(cache_key)
                return cached[3]
        except FileNotFoundError:
            pass
    key = _array_digest(array)
    folder = root / "input_bases"
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = folder / (key + ".npy")
    if not path.is_file():
        admission = admit(root, array.nbytes + 64 * 1024**2)
        if admission.get("state") != "admitted":
            raise _VaultGrowthDenied(admission)
        fd, name = tempfile.mkstemp(dir=folder, prefix=".prepare-")
        temporary = Path(name)
        try:
            with os.fdopen(fd, "wb") as stream:
                np.save(stream, array, allow_pickle=False)
                stream.flush()
                os.fsync(stream.fileno())
            temporary.chmod(0o400)
            # Exact content key: a concurrent writer may win, never replace it.
            try:
                os.link(temporary, path, follow_symlinks=False)
            except FileExistsError:
                pass
            finally:
                dirfd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(dirfd)
                finally:
                    os.close(dirfd)
        finally:
            temporary.unlink(missing_ok=True)
    witness = generation(path)
    if path.is_symlink() or path.stat().st_mode & 0o222:
        raise ValueError("redirected or writable attribution input")
    mapped = np.load(path, allow_pickle=False, mmap_mode="r")
    if (mapped.shape != array.shape or mapped.dtype != array.dtype or _array_digest(mapped) != key
            or generation(path) != witness):
        raise ValueError("attribution input content mismatch")
    proof = {"sha256": key, "shape": list(array.shape), "bytes": int(array.nbytes)}
    _OBJECTS[cache_key] = (weakref.ref(array), path, witness, proof)
    while len(_OBJECTS) > 64:
        _OBJECTS.popitem(last=False)
    return proof


def _window_receipt(record: _Capture, *, admit) -> tuple[dict, list[str]]:
    window = record.window
    shared = []
    if isinstance(window, _FactorizedEvidence):
        base = _archive_base(record.root, window.base, admit=admit)
        manifest = window.manifest
        common = len(manifest["common_channels"])
        shared = list(record.features[-common:]) if common else []
        # Factorized members are already a canonical cold source. Store only
        # compact BASE plus ordered member proofs, not a multi-GiB dense copy.
        from .completed_inference_cache import identity_digest
        factor = {"manifest": manifest, "root": str(window.source_root),
                  "date_offset": window.row_offset, "base": base}
        source_key = identity_digest(factor)
        source_path = record.root / "factorized" / (source_key + ".json")
        if not source_path.is_file():
            source_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            write_private_json(source_path, factor)
        if source_path.is_symlink() or generation(source_path)[2] > INPUT_LIMIT:
            raise ValueError("invalid factorized archive source")
        overlay = window.overlay
        result = {"kind": "factorized_members", "factorized": source_key, "rows": list(window.rows),
                  "symbol_indices": list(window.symbol_indices)}
    else:
        base = window if type(window) is np.ndarray else window.base
        result = {"kind": "dense", "base": _archive_base(record.root, base, admit=admit)}
        overlay = None if type(window) is np.ndarray else (window.column, window.values)
    if overlay is not None:
        column, values = overlay
        if (values.shape != (len(record.symbols),) or values.dtype != np.float32
                or not np.isfinite(values).all() or values.flags.writeable):
            raise ValueError("opening overlay is not immutable or axis-aligned")
        result["overlay"] = {"column": int(column), "values": values.tolist()}
    return result, shared


def persist_capture(record: _Capture, *, admit=None) -> None:
    if record.identity.get("retention") is not None:
        from .tw_signal_versions import CLOSE_LATEST, close_input_use, rolling_input_root, rolling_object_owner
        identity = record.identity
        if identity["retention"] != CLOSE_LATEST or identity["phase"] != "close":
            raise ValueError("invalid retention on an original score capture")
        scope = rolling_input_root(record.root, identity["market"], identity["day"], identity["key"])
        if record.directory != revision_directory(scope, identity["market"], identity["day"], identity["key"]):
            raise ValueError("rolling identity differs from capture directory")
        with close_input_use(record.root, identity["market"], identity["day"], identity["key"]) as current:
            if not current:
                return  # Superseded while queued; never resurrect its artifacts.
            if scope.resolve() != scope:
                raise ValueError("redirected rolling capture root")
            scope.mkdir(mode=0o700, parents=True, exist_ok=True)
            owner = scope / ".owner.json"
            proof = rolling_object_owner(identity)
            if owner.exists():
                if read_object(owner, 8192) != proof:
                    raise ValueError("rolling source proof differs")
            elif any(scope.iterdir()):
                raise ValueError("unowned existing rolling capture")
            else:
                write_private_json(owner, proof)
            return _persist_capture(replace(record, root=scope), admit=admit)
    return _persist_capture(record, admit=admit)


def _persist_capture(record: _Capture, *, admit) -> None:
    record.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    header = record.directory / "capture.json"
    if header.exists() and read_object(header, 8192).get("status") == "captured":
        return
    receipt = record.identity.copy()
    stage = "load_dependencies"
    try:
        if "reference_commit" in receipt and "retention" not in receipt:
            # Preserve the accepted link even if saving its model input fails.
            # This proof contains no input features or pricing values.
            stage = "archive_publication"
            proof_path = reference_commit_path(record.root, receipt["market"], receipt["session_date"],
                                               receipt["phase"], receipt["key"])
            proof_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            if not proof_path.exists():
                write_private_json(proof_path, receipt["reference_commit"])
            elif read_object(proof_path, 64 * 1024) != receipt["reference_commit"]:
                raise ValueError("reference publication evidence changed")
        from .completed_inference_cache import configuration_identity, file_identity, identity_digest
        from .signal_engine import _checkpoint_cache_key

        stage = "validate_original"
        if (len(set(record.symbols)) != len(record.symbols) or len(set(record.features)) != len(record.features)
                or tuple(record.window.shape) != (len(record.dates), len(record.symbols), len(record.features))
                or record.mask.shape != (len(record.symbols),)):
            raise ValueError("unverified ordered model axes")
        if _checkpoint_cache_key(record.checkpoint) != record.checkpoint_key:
            raise ValueError("original checkpoint changed before input capture")
        weights = record.result_path / "execution_weights.json"
        before = generation(weights)
        weights_sha = digest_file(weights)
        if generation(weights) != before:
            raise ValueError("published scores changed before input capture")
        checkpoint = file_identity(record.checkpoint)
        stage = "archive_window"
        transform, shared = _window_receipt(record, admit=_admit_vault_growth if admit is None else admit)
        stage = "bind_original"
        if _checkpoint_cache_key(record.checkpoint) != record.checkpoint_key:
            raise ValueError("checkpoint changed during input capture")
        if generation(weights) != before:
            raise ValueError("published scores changed during input capture")
        receipt.update(status="captured", window=transform, window_dates=list(record.dates),
            symbols=list(record.symbols), features=list(record.features), shared_features=shared,
            mask=record.mask.tolist(), code_sha256=_code_fingerprint(record.code),
            resolved_config_sha256=configuration_identity(record.config),
            checkpoint=checkpoint, execution_weights_path=str(weights), execution_weights_sha256=weights_sha)
        binding = identity_digest(receipt)
        receipt["receipt_id"] = binding
        stage = "commit_input"
        write_private_json(record.directory / "input.json", receipt)
        stage = "commit_receipt"
        write_private_json(header, {"contract": CAPTURE_CONTRACT, "status": "captured",
            "day": receipt["day"], "market": receipt["market"], "key": receipt["key"],
            **{k: receipt[k] for k in ("phase", "session_date") if k in receipt},
            "receipt_id": binding, "score_field": receipt["score_field"],
            "published_opening_artifact": receipt["published_opening_artifact"]})
    except Exception as error:
        changed = isinstance(error, (ValueError, KeyError, TypeError)) and stage in {
            "validate_original", "archive_window", "bind_original"}
        reason = (error.reason if isinstance(error, _VaultGrowthDenied) else
                  "dependency_unavailable" if isinstance(error, ImportError) else
                  "invalid_original" if changed else "capture_failed")
        try:
            write_private_json(header, {"contract": CAPTURE_CONTRACT,
                **{k: receipt[k] for k in ("day", "market", "key", "score_field", "phase", "session_date") if k in receipt},
                "status": "original_changed" if changed else "waiting_original_files",
                "failure_stage": stage, "failure_reason": reason, "error_type": type(error).__name__})
        except Exception:
            LOG.exception("could not record score capture failure day=%s market=%s key=%s stage=%s",
                          receipt["day"], receipt["market"], receipt["key"], stage)
        raise
