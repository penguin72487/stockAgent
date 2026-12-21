#!/usr/bin/env python3
"""Inspect FinLab's catalog and acquire resumable, local-only history.

Provider-advertised dates and account entitlement are *not* interchangeable.
Outputs preserve the provider's index labels and remain unapproved for PIT training.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from functools import lru_cache
import hashlib
import gc
import json
import math
import os
from pathlib import Path
import re
import signal
import sys
import tempfile
import time
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
# systemd invokes this file by absolute path in a fresh interpreter. Its import
# path starts at scripts/, not the repository; cwd and an interactive shell's
# PYTHONPATH must not be prerequisites for canonical shared modules.
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.finlab_wide_volume_units import volume_unit_contract  # noqa: E402
from scripts.check_acquisition_capacity import check_dispatch  # noqa: E402
from scripts.finlab_arrow_history import (  # noqa: E402
    STREAMING_KEYS, FinlabResourceDeferred, capture_empty_evidence, prepare_arrow,
)
from stockagent.data.finlab_acquisition_contract import (  # noqa: E402
    ATTEMPT_RETRY_SECONDS as ATTEMPT_RETRY_SECONDS,
    AUTOMATICALLY_DEFERRED_REASONS,
    QUOTA_POLICY_VERSION,
    attempt_retry_at,
    incremental_quota_exempt,
    next_source_check,
    proven_source_empty,
    queue_stage,
    queue_priority,
    quota_cycle_start,
    safe_stem,
    source_check_due,
    process_owner,
    last_acquisition_success,
    utc_time,
)
from stockagent.data.finlab_plan_access import FreePlanScopeLimited  # noqa: E402


DEFAULT_CATALOG = ROOT / "configs/finlab_history_candidates.json"
DEFAULT_OUTPUT = ROOT / "data_finlab"
TAIPEI = ZoneInfo("Asia/Taipei")
PERIOD_LABEL = re.compile(r"^\d{4}-(?:M\d{2}|Q[1-4])$")
AUTOMATICALLY_DEFERRED_KEYS = frozenset(AUTOMATICALLY_DEFERRED_REASONS)
# A current close is necessary market data, not optional overlap validation.
# Actual cross-provider comparisons retain their independent admission gate.
SECONDARY_VALIDATION_REFRESH_KEYS = frozenset()
NON_NUMERIC_DEFERRED_KEYS = frozenset({
    "after_market_fixed_price:資料來源", "after_market_fixed_price:市場別",
})
_PLAN_READS = ContextVar("finlab_plan_reads", default=None)


class DatasetFetchTimeout(BaseException):
    """A collector deadline, not an HTTP failure swallowed by SDK retries."""


@contextmanager
def dataset_deadline(seconds: int):
    """Bound each key in a reusable Unix worker; preserve outer watchdogs."""
    if not seconds:
        yield
        return
    old_handler = signal.getsignal(signal.SIGALRM)
    old_timer = signal.getitimer(signal.ITIMER_REAL)
    if old_timer != (0.0, 0.0):
        raise RuntimeError("FinLab dataset deadline cannot replace an existing timer")

    def expired(signum, frame):
        raise DatasetFetchTimeout()

    signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old_handler)


def release_sdk_frames() -> bool:
    """Drop only process-local frame references, never FileStorage.clear().

    FileStorage.clear() deletes the on-disk source cache. Its in-memory _cache
    and the SDK finalized-frame cache are ordinary dictionaries: emptying
    those dictionaries preserves file generations, expiry/publication metadata
    and all canonical source objects/receipts. An incompatible storage falls
    back to process isolation instead of accumulating wide frames.
    """
    from finlab import data

    context = getattr(data, "_default_context", None)
    storage = getattr(context, "_storage", None)
    cache = getattr(storage, "_cache", None)
    finalized = getattr(context, "_finalized_cache", None)
    if type(storage).__name__ != "FileStorage" or not isinstance(cache, dict) or not isinstance(finalized, dict):
        return False
    cache.clear()
    finalized.clear()
    loaded = getattr(context, "_loaded_datasets", None)
    if isinstance(loaded, set):
        loaded.clear()
    gc.collect()
    return True


def sync_provider_catalog(output_root: Path, *, now: datetime, curated: dict | None = None) -> list[str]:
    """Reuse only fresh discovery; membership never proves account entitlement."""
    from stockagent.data.finlab_quota_policy import catalog_current, load_policy

    try:
        discovery = json.loads((output_root / "catalog/discovery.json").read_text())
    except (OSError, ValueError):
        discovery = {}
    if catalog_current(discovery, now=now, policy=load_policy()):
        return list(dict.fromkeys(discovery["keys"]))
    available = provider_catalog()
    if not available or not all(isinstance(key, str) and key for key in available):
        raise ValueError("FinLab SDK discovery contains no verified catalog keys")
    # Every fresh SDK lookup has the same receipt contract, including lookups from
    # the sync path. Reading an existing catalog must never advance its clock.
    record_provider_catalog(output_root, available, curated or {}, now=datetime.now(UTC))
    return available


@contextmanager
def local_plan_reads():
    """One ephemeral snapshot per selection; never persist freshness decisions."""
    if _PLAN_READS.get() is not None:
        yield
        return
    token = _PLAN_READS.set({})
    try:
        yield
    finally:
        _PLAN_READS.reset(token)


def read_key_state(key: str, output_root: Path, kind: str = "receipts") -> dict:
    path = output_root / kind / f"{safe_stem(key)}.json"
    cache = _PLAN_READS.get()
    if cache is not None and path in cache:
        return cache[path]
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        value = value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        value = {}
    if cache is not None:
        cache[path] = value
    return value


def verified_source_empty(key: str, output_root: Path, attempt: dict) -> bool:
    """An error label alone must never release lower-priority quota admission."""
    if not proven_source_empty(key, attempt):
        return False
    cache = _PLAN_READS.get()
    binding = ("source_empty", output_root, key)
    if cache is not None and binding in cache:
        return cache[binding]
    from stockagent.data.finlab_acquisition_contract import read_verified_empty_evidence
    valid = read_verified_empty_evidence(key, output_root, attempt) is not None
    if cache is not None:
        cache[binding] = valid
    return valid


class EmptyProviderFrame(ValueError):
    """The SDK returned a frame, but no non-null market observation exists."""

    def __init__(self, *, rows: int, fields: int, evidence: dict | None = None):
        super().__init__("provider returned no non-null rows")
        self.rows = rows
        self.fields = fields
        self.evidence = evidence or {}


def load_catalog(path: Path = DEFAULT_CATALOG) -> dict:
    payload = json.loads(path.read_text(encoding="utf-8"))
    keys = [item["key"] for item in payload["datasets"]]
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate FinLab candidate key")
    return payload


@lru_cache(maxsize=8)
def _local_integrity_cache(root: str) -> dict:
    from downloader.parquet_integrity import read_verification_cache
    return read_verification_cache(Path(root) / 'local_integrity_cache.json')


def persist_local_integrity_cache(output_root: Path) -> bool:
    from downloader.parquet_integrity import write_verification_cache
    root = output_root.resolve()
    return write_verification_cache(root / 'local_integrity_cache.json',
                                    _local_integrity_cache(str(root)))


def has_local_download(key: str, output_root: Path) -> bool:
    from downloader.parquet_integrity import parquet_receipt_error

    cache = _PLAN_READS.get()
    binding = ("verified_download", output_root, key)
    if cache is not None and binding in cache:
        return cache[binding]
    receipt = read_key_state(key, output_root)
    relative = Path(str(receipt.get("parquet_path") or ""))
    verified = (
        not relative.is_absolute() and ".." not in relative.parts and relative.parts[:1] == ("datasets",)
        and receipt.get("dataset") == key
        and receipt.get("status") == "downloaded_unverified_for_pit"
        and type(receipt.get("rows_with_values")) is int and receipt["rows_with_values"] > 0
        and parquet_receipt_error(output_root, receipt,
                                  verification_cache=_local_integrity_cache(str(output_root.resolve()))) is None
    )
    if cache is not None:
        cache[binding] = verified
    return verified


def unavailable_attempt(key: str, output_root: Path) -> bool:
    path = output_root / "attempts" / f"{safe_stem(key)}.json"
    if not path.is_file():
        return False
    attempt = read_key_state(key, output_root, "attempts")
    return attempt.get("dataset") == key and attempt.get("status") == "vip_only"


def vip_retry_due(key: str, output_root: Path, *, now: datetime) -> bool:
    try:
        attempt = read_key_state(key, output_root, "attempts")
        attempted = datetime.fromisoformat(attempt["attempted_at_utc"])
        if attempted.tzinfo and attempted.astimezone(UTC) < quota_cycle_start(now):
            return True
        due = attempt_retry_at(attempt)
        return due is None or now >= due
    except (OSError, ValueError, KeyError, TypeError):
        return True


def recent_attempt(key: str, output_root: Path, *, now: datetime,
                   downloaded: bool = False) -> bool:
    """Skip only the key's measured failure window, not every error for 7 days."""
    path = output_root / "attempts" / f"{safe_stem(key)}.json"
    if not path.is_file():
        return False
    try:
        attempt = read_key_state(key, output_root, "attempts")
        if attempt.get("dataset") != key:
            return False
        attempted = datetime.fromisoformat(attempt["attempted_at_utc"])
        if attempted.tzinfo and attempted.astimezone(UTC) < quota_cycle_start(now):
            return False
        if downloaded:
            receipt = read_key_state(key, output_root)
            checked = last_acquisition_success(receipt)
            if checked and attempted.tzinfo and checked >= attempted:
                return False
        due = attempt_retry_at(attempt, downloaded=downloaded)
        return due is not None and now < due
    except (OSError, ValueError, KeyError, TypeError):
        return False


def refresh_due(key: str, output_root: Path, *, now: datetime, days: int) -> bool:
    if not has_local_download(key, output_root):
        return False
    return source_check_due(read_key_state(key, output_root), now=now, days=days)


def last_source_check(key: str, output_root: Path) -> datetime:
    """Order due catalog refreshes by evidence age, not catalog spelling.

    A malformed or absent check timestamp must be retried first.  The value is
    only a scheduling key; ``refresh_due`` still owns the freshness decision.
    """
    try:
        receipt = read_key_state(key, output_root)
        checked = datetime.fromisoformat(
            receipt.get("source_checked_at_utc") or receipt["fetched_at_utc"]
        )
        return checked.astimezone(UTC) if checked.tzinfo else datetime.min.replace(tzinfo=UTC)
    except (OSError, ValueError, KeyError, TypeError):
        return datetime.min.replace(tzinfo=UTC)


def quota_room_mb() -> tuple[float, float] | None:
    """FinLab's own daily quota, not a guessed request-per-second limit."""
    from finlab.auth import get_data_status

    try:
        status = get_data_status() or {}
    except Exception:
        return None
    try:
        import math
        used, limit = float(status["quota"]), float(status["limit_size"])
        if not math.isfinite(used) or not math.isfinite(limit) or used < 0 or limit <= 0:
            return None
        return max(0.0, limit - used), limit
    except (KeyError, TypeError, ValueError):
        return None


def classify_provider_error(exc: Exception) -> str:
    if isinstance(exc, DatasetFetchTimeout):
        return "timed_out"
    """Persist only a bounded category; exception text may contain secrets."""
    if isinstance(exc, EmptyProviderFrame):
        if exc.evidence.get("raw_non_null_values", 0) > 0:
            return "normalization_error"
        return "provider_empty"
    if isinstance(exc, FinlabResourceDeferred):
        return "resource_deferred"
    if isinstance(exc, FreePlanScopeLimited):
        return "free_plan_scope_limited"
    message = str(exc).lower()
    if "only for vip" in message or (
        "vip" in message and "please" in message and "to vip" in message
    ):
        return "vip_only"
    if "quota" in message or "limit exceeded" in message:
        return "quota_exhausted"
    if "login" in message or "unauthorized" in message or "session expired" in message:
        return "authentication_failed"
    return "provider_error"


def credential_available() -> bool:
    from dotenv import load_dotenv
    from finlab.auth import get_session

    load_dotenv(ROOT / ".env", override=False)
    legacy = bool(os.environ.get("FINLAB_API_TOKEN"))
    # The SDK validates/decrypts a machine-bound browser session or reads all
    # three headless env vars. File existence alone is not proof of login.
    session = get_session()
    return legacy or bool(
        session
        and session.get("refresh_token")
        and session.get("session_id")
        and session.get("api_key")
    )


def provider_catalog() -> list[str]:
    from finlab import data

    return sorted(set(str(value) for value in data.search().tolist()))


def _atomic_json(path: Path, payload: dict) -> None:
    from downloader.artifact_io import atomic_write_text

    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
                      durable=True, mode=0o600)


def record_provider_catalog(output_root: Path, available: list[str], curated: dict, *, now: datetime) -> list[str]:
    """Record the actual SDK discovery with its clock; it is not entitlement evidence."""
    missing = sorted(set(curated) - set(available))
    _atomic_json(output_root / "catalog" / "discovery.json", {
        "observed_at_utc": now.isoformat(), "provider_catalog_count": len(available),
        "keys": available, "curated_missing_from_sdk_catalog": missing,
        "entitlement": "not_checked", "history_coverage": "not_checked",
    })
    return missing


def serialize_provider_frame(frame):
    """Keep exact source labels; do not convert monthly/quarterly periods to dates."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from scripts.finlab_columnar import (
        PROCESSING_CONTRACT_VERSION, PROCESSING_ENGINE, canonical_arrow, sdk_index_metadata,
    )

    if not hasattr(frame, "index") or not hasattr(frame, "columns"):
        raise TypeError("FinLab response was not a DataFrame")
    labels = [str(name) for name in frame.columns]
    if len(set(labels)) != len(labels):
        raise ValueError("duplicate FinLab source field labels")
    values = canonical_arrow(frame)
    index_metadata = sdk_index_metadata(frame)
    index_columns = index_metadata["columns"]
    if set(index_columns) & set(labels):
        raise ValueError("source field conflicts with reserved source_index column")
    arrays = index_metadata["arrays"]
    columns = values.columns
    observed_per_column = {label: len(column) - column.null_count
                           for label, column in zip(labels, columns, strict=True)}
    valid = None
    observed = values.num_rows
    if max(observed_per_column.values(), default=-1) != observed:
        valid = pa.repeat(False, observed)
        for name, column in zip(labels, columns, strict=True):
            if observed_per_column[name]:
                valid = pc.or_(valid, pc.is_valid(column))
        observed = int(pc.sum(valid).as_py() or 0)
    output = pa.Table.from_arrays(arrays + columns, names=index_columns + labels)
    integers = index_metadata.get("integer_labels")
    if integers is not None:
        bounds = pc.min_max(integers if valid is None else pc.filter(integers, valid)).as_py()
        low, high = bounds["min"], bounds["max"]
    else:
        index = index_metadata["labels"]
        if valid is not None:
            index = (value for value, present in zip(index, valid.to_pylist(), strict=True) if present)
        # Compare the original index labels, including dates and tuples.
        comparable = [value for value in index
                      if value is not None and type(value).__name__ not in {"NAType", "NaTType"}
                      and not (isinstance(value, float) and math.isnan(value))]
        low, high = (min(comparable), max(comparable)) if comparable else (None, None)
    first, last = (str(low) if low is not None else None, str(high) if high is not None else None)
    sample = arrays[0][0].as_py() if values.num_rows else ""
    semantics = (
        "period_label_not_publication_date" if PERIOD_LABEL.fullmatch(sample)
        else "source_timestamp_not_verified_publication_date"
        if index_metadata["timestamp_index"]
        else "provider_index_unverified"
    )
    event_bounds = _event_bounds(values["date"]) if "date" in labels else {}
    return output, {
        "rows": values.num_rows,
        "rows_with_values": observed,
        "field_columns": len(labels),
        "non_null_values": sum(observed_per_column.values()),
        "all_null_source_columns": [str(name) for name, count in observed_per_column.items() if count == 0],
        "column_axis_semantics": "source_instruments_or_dimensions_not_independent_model_features",
        "source_index_columns": index_columns,
        "source_index_dtype": index_metadata["dtype"],
        "first_non_null_source_index": first,
        "last_non_null_source_index": last,
        "index_semantics": semantics,
        "processing_contract_version": PROCESSING_CONTRACT_VERSION,
        "processing_engine": PROCESSING_ENGINE,
        **event_bounds,
    }


def _event_bounds(values) -> dict:
    """A long-table event date is distinct from its row index and key_date."""
    import polars as pl
    import pyarrow as pa
    import pyarrow.compute as pc

    parsed = pl.from_arrow(values) if isinstance(values, (pa.Array, pa.ChunkedArray)) else pl.Series("date", values)
    if parsed.dtype == pl.Date:
        parsed = parsed.cast(pl.Datetime("ns"))
    elif parsed.dtype.is_numeric():
        parsed = parsed.cast(pl.Datetime("ns"), strict=False)
    elif not isinstance(parsed.dtype, pl.Datetime):
        parsed = parsed.cast(pl.String)
        try:
            parsed = parsed.str.to_datetime(strict=False, time_unit="ns") if len(parsed) else parsed.cast(pl.Datetime("ns"))
        except pl.exceptions.ComputeError:
            # No valid values from which to infer a format is an unknown event
            # range, not a reason to refetch the full provider table forever.
            parsed = parsed.str.to_datetime("%Y-%m-%d", strict=False, time_unit="ns")
    observed = parsed.drop_nulls()
    if not len(observed):
        return {
            "event_time_column": "date", "event_date_rows": 0,
            "first_event_at": None, "last_event_at": None,
        }
    bounds = pc.min_max(observed.to_arrow())
    return {
        "event_time_column": "date",
        "event_date_rows": len(observed),
        "first_event_at": bounds["min"].as_py().isoformat(),
        "last_event_at": bounds["max"].as_py().isoformat(),
    }


def audit_local(output_root: Path, *, volume_only: bool = False) -> tuple[int, int]:
    """Recheck stored bytes and repair date bounds without another API request."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    passed = failed = 0
    root = output_root.resolve()
    for receipt_path in sorted((root / "receipts").glob("*.json")):
        try:
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            unit_contract = volume_unit_contract(str(receipt.get("dataset") or ""))
            if volume_only and unit_contract is None and "volume_units" not in receipt:
                continue
            relative = Path(receipt["parquet_path"])
            data_path = (root / relative).resolve()
            if relative.is_absolute() or not data_path.is_relative_to(root):
                raise ValueError("receipt path escapes FinLab root")
            digest = hashlib.sha256()
            with data_path.open("rb") as handle:
                for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                    digest.update(chunk)
            if digest.hexdigest() != receipt.get("sha256"):
                raise ValueError("stored Parquet SHA-256 mismatch")
            if receipt.get("raw_path"):
                raw_relative = Path(receipt["raw_path"])
                raw_path = (root / raw_relative).resolve()
                if raw_relative.is_absolute() or not raw_path.is_relative_to(root):
                    raise ValueError("raw receipt path escapes FinLab root")
                with raw_path.open("rb") as handle:
                    raw_digest = hashlib.file_digest(handle, "sha256").hexdigest()
                if raw_digest != receipt.get("raw_sha256"):
                    raise ValueError("stored raw Arrow SHA-256 mismatch")
            from stockagent.data.partitioned_parquet import ParquetSource
            parquet = ParquetSource(data_path)
            if parquet.metadata.num_rows != receipt.get("rows"):
                raise ValueError("stored Parquet row count mismatch")
            fields = parquet.schema_arrow.names
            if "date" in fields:
                bounds = {"event_time_column": "date", "event_date_rows": 0,
                          "first_event_at": None, "last_event_at": None}
                for batch in parquet.iter_batches(batch_size=65536, columns=["date"], use_threads=False):
                    part = _event_bounds(batch.column(0))
                    bounds["event_date_rows"] += part["event_date_rows"]
                    for name, reduce in [("first_event_at", min), ("last_event_at", max)]:
                        if part[name] is not None:
                            bounds[name] = part[name] if bounds[name] is None else reduce(bounds[name], part[name])
                receipt.update(bounds)
            if "source_index" in fields and receipt.get("rows_with_values") == receipt.get("rows"):
                low = high = None
                for batch in parquet.iter_batches(batch_size=65536, columns=["source_index"], use_threads=False):
                    indexes = batch.column(0)
                    if str(receipt.get("source_index_dtype")) in {"int32", "int64", "uint32", "uint64"}:
                        indexes = pc.cast(indexes, pa.int64() if str(receipt.get("source_index_dtype")).startswith("int") else pa.uint64())
                    if len(indexes):
                        bounds = pc.min_max(indexes).as_py()
                        if bounds["min"] is not None:
                            low = bounds["min"] if low is None else min(low, bounds["min"])
                            high = bounds["max"] if high is None else max(high, bounds["max"])
                receipt["first_non_null_source_index"] = str(low) if low is not None else None
                receipt["last_non_null_source_index"] = str(high) if high is not None else None
            receipt["schema_version"] = max(2, int(receipt.get("schema_version") or 0))
            if unit_contract is not None:
                receipt["volume_units"] = unit_contract
            else:
                receipt.pop("volume_units", None)
            receipt["storage_audited_at_utc"] = datetime.now(UTC).isoformat()
            _atomic_json(receipt_path, receipt)
            passed += 1
            print(f"{receipt.get('dataset')}: verified {receipt.get('rows')} rows; event {receipt.get('first_event_at')}..{receipt.get('last_event_at')}")
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            failed += 1
            print(f"{receipt_path.name}: local audit failed ({type(exc).__name__})", file=sys.stderr)
    return passed, failed


def _publish_incremental_receipt(key, output_root, previous, stats, storage, started, *, refresh):
    checked_at = stats.get('source_checked_at_utc', datetime.now(UTC).isoformat())
    receipt = {'schema_version':3, 'dataset':key, 'status':'downloaded_unverified_for_pit',
        'fetched_at_utc':checked_at, 'source_checked_at_utc':checked_at,
        'acquisition_completed_at_utc':datetime.now(UTC).isoformat(),
        'source_check_mode':stats.get('source_check_mode','upstream_forced' if refresh else 'sdk_cache_allowed'),
        'last_check_result':'unchanged' if storage['new_payload_bytes'] == 0 else 'downloaded',
        'last_fetch_elapsed_seconds':round(time.monotonic()-started,3),
        'account_entitlement':'response_observed_only_not_inferred_from_catalog',
        'publication_time_status':'not_verified', 'redistribution':'local_only_not_published',
        **stats, **storage}
    if previous.get('dataset') == key:
        losses = {name:previous[name]-stats[name] for name in ('field_columns','non_null_values')
                  if type(previous.get(name)) is int and type(stats.get(name)) is int
                  and previous[name] > stats[name]}
        if losses:
            receipt['history_scope_regression'] = {'contract':'finlab_native_history_scope_observation_v1',
                'losses':losses, 'prior_source_sha256':previous.get('sha256'),
                'omitted_field_count_lower_bound':losses.get('field_columns',0),
                'non_null_value_decrease':losses.get('non_null_values',0),
                'source_corruption_proven':False,
                'next_action':'preserve_both_source_generations; do_not_fill_missing_values'}
    unit_contract = volume_unit_contract(key)
    if unit_contract is not None:
        receipt['volume_units'] = unit_contract
    _atomic_json(output_root/'receipts'/f'{safe_stem(key)}.json', receipt)
    return receipt


def fetch_one(key: str, output_root: Path, *, refresh: bool = False,
              incremental: bool = False) -> dict:
    from downloader.parquet_integrity import parquet_receipt_error
    from stockagent.data.finlab_plan_access import account_plan, capped_history_regression, catalog_access, free_scope_hold

    started = time.monotonic()
    stem = safe_stem(key)
    receipt_path = output_root / "receipts" / f"{stem}.json"
    previous = read_key_state(key, output_root)
    has_retained = previous.get("dataset") == key and bool(previous.get("sha256"))
    if has_retained and previous.get("storage_contract_version") == 3:
        from scripts.finlab_columnar import restore_receipted_manifest
        if restore_receipted_manifest(output_root, key, previous):
            if (memo := _PLAN_READS.get()) is not None:
                memo.pop(("verified_download", output_root, key), None)
            if not refresh and not incremental:
                return previous
    def narrowed_sdk_scope(data):
        if getattr(data, "get_role", lambda: None)() != "free":
            return False
        access = catalog_access(output_root).get(key)
        return (has_retained or access is not None) and free_scope_hold(access, has_retained_value=has_retained)

    if account_plan(output_root, datetime.now(UTC)) == "free" and free_scope_hold(
            catalog_access(output_root).get(key), has_retained_value=has_retained):
        raise FreePlanScopeLimited()
    datasets_root = output_root / "datasets"
    datasets_root.mkdir(parents=True, exist_ok=True)
    temp = None
    try:
        if key in STREAMING_KEYS:
            with tempfile.NamedTemporaryFile(dir=datasets_root, prefix=".finlab-", suffix=".parquet.tmp", delete=False) as handle:
                temp = Path(handle.name)
            reusable_previous = previous if has_local_download(key, output_root) else None
            stats = prepare_arrow(key, output_root, stem, temp, refresh=refresh,
                                  previous=reusable_previous, incremental=True)
            if stats.pop("reuse_verified_normalized_object", False):
                previous.update(stats)
                previous["last_check_result"] = "unchanged"
                previous["last_fetch_elapsed_seconds"] = round(time.monotonic()-started, 3)
                previous["acquisition_completed_at_utc"] = datetime.now(UTC).isoformat()
                _atomic_json(receipt_path, previous)
                return previous
            storage = stats.pop('incremental_storage', None)
            if storage is not None:
                if not stats['rows_with_values']:
                    raise EmptyProviderFrame(rows=stats['rows'], fields=stats['field_columns'])
                return _publish_incremental_receipt(key, output_root, previous, stats, storage,
                                                     started, refresh=refresh)
        else:
            from finlab import data

            evidence = {}
            if incremental:
                from scripts.finlab_incremental_refresh import checked_get
                frame, evidence = checked_get(key, sdk=data)
                if narrowed_sdk_scope(data):
                    raise FreePlanScopeLimited()
                # SDK proof binds the source revision; local integrity binds
                # our normalized immutable Parquet. Only their conjunction
                # permits skipping conversion/hashing, never a cache-only read.
                if (evidence.get("provider_content_hash")
                        and evidence.get("provider_content_hash") == previous.get("provider_content_hash")
                        and previous.get("provider_hash_basis") == "sdk_validated_publication_v1"
                        and previous.get("incremental_adapter_version") == evidence.get("incremental_adapter_version")
                        and previous.get("finlab_sdk_version") == evidence.get("finlab_sdk_version")
                        and previous.get("normalization_contract_version") == evidence.get("normalization_contract_version")
                        and previous.get("volume_units") == volume_unit_contract(key)
                        and has_local_download(key, output_root)):
                    previous.update(evidence)
                    previous["last_check_result"] = "unchanged"
                    previous["last_fetch_elapsed_seconds"] = round(time.monotonic() - started, 3)
                    previous["acquisition_completed_at_utc"] = datetime.now(UTC).isoformat()
                    _atomic_json(receipt_path, previous)
                    return previous
            else:
                frame = data.get(key, force_download=refresh, progress="silent")
            # The SDK sees an entitlement change before the next minute quota
            # sample can observe it. Guard the original head even in that race.
            if not incremental and narrowed_sdk_scope(data):
                raise FreePlanScopeLimited()
            table, stats = serialize_provider_frame(frame)
            stats.update(evidence)
            if has_retained and capped_history_regression(catalog_access(output_root).get(key), previous, stats):
                raise FreePlanScopeLimited()
            if not stats["rows_with_values"]:
                evidence = capture_empty_evidence(key, output_root, stem)
                raise EmptyProviderFrame(rows=stats["rows"], fields=stats["field_columns"], evidence=evidence)
            from scripts.finlab_columnar import (
                source_attrs, store_incremental_history,
            )
            storage = store_incremental_history(key, output_root, table, previous, attrs=source_attrs(frame))
            return _publish_incremental_receipt(key, output_root, previous, stats, storage,
                                                 started, refresh=refresh)
        if not stats["rows_with_values"]:
            raise EmptyProviderFrame(rows=stats["rows"], fields=stats["field_columns"])
        digest = hashlib.sha256()
        with temp.open("rb") as handle:
            for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                digest.update(chunk)
        content_hash = digest.hexdigest()
        validation = parquet_receipt_error(datasets_root, {
            "parquet_path": temp.name, "rows": stats["rows"],
            "parquet_size_bytes": temp.stat().st_size, "sha256": content_hash,
        }, verify_hash=False)
        if validation:
            raise ValueError(f"FinLab staged parquet failed validation: {validation}")
        checked_at = stats.get("source_checked_at_utc", datetime.now(UTC).isoformat())
        check_mode = stats.get("source_check_mode", "upstream_forced" if refresh else "sdk_cache_allowed")
        if key.startswith(('financial_statement:','financial_statement_revised:','fundamental_features:','monthly_revenue:')) and previous.get('dataset')==key:
            # A fresh, valid response can omit previously observed securities
            # or cells. Preserve both immutable versions and expose the loss;
            # do not call it corruption or silently claim history complete.
            old_fields,new_fields=previous.get('field_columns'),stats.get('field_columns')
            old_values,new_values=previous.get('non_null_values'),stats.get('non_null_values')
            field_loss=(old_fields-new_fields) if type(old_fields) is int and type(new_fields) is int else 0
            value_loss=(old_values-new_values) if type(old_values) is int and type(new_values) is int else 0
            if field_loss>0 or value_loss>0:
                stats['history_scope_regression']={'contract':'finlab_native_history_scope_observation_v1',
                    'prior_source_sha256':previous.get('sha256'),'prior_parquet_path':previous.get('parquet_path'),
                    'omitted_field_count_lower_bound':max(0,field_loss),'non_null_count_decline':max(0,value_loss),
                    'source_corruption_proven':False,'all_history_complete':False,
                    'next_action':'verify_native_missing_only_history_union; preserve_latest_finite_and_both_raw_versions'}
        if receipt_path.is_file():
            if previous.get("dataset") == key and previous.get("sha256") == content_hash:
                old_relative = Path(str(previous.get("parquet_path") or ""))
                if (not old_relative.is_absolute() and ".." not in old_relative.parts
                        and old_relative.parts[:1] == ("datasets",)
                        and (output_root / old_relative).is_file()):
                    existing = hashlib.sha256()
                    with (output_root / old_relative).open("rb") as handle:
                        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                            existing.update(chunk)
                    if existing.hexdigest() == content_hash:
                        previous["source_checked_at_utc"] = checked_at
                        previous["source_check_mode"] = check_mode
                        previous["last_check_result"] = "unchanged"
                        previous["last_fetch_elapsed_seconds"] = round(time.monotonic() - started, 3)
                        previous["parquet_size_bytes"] = (output_root / old_relative).stat().st_size
                        previous.update(stats)
                        previous["acquisition_completed_at_utc"] = datetime.now(UTC).isoformat()
                        unit_contract = volume_unit_contract(key)
                        if unit_contract is not None:
                            previous["volume_units"] = unit_contract
                        _atomic_json(receipt_path, previous)
                        return previous
        # Content-addressed versions make a changed provider response additive.
        # The receipt pointer switches only after the new file is complete.
        data_path = datasets_root / f"{stem}-{content_hash[:24]}.parquet"
        if data_path.exists():
            existing = hashlib.sha256()
            with data_path.open("rb") as handle:
                for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                    existing.update(chunk)
            if existing.hexdigest() != content_hash:
                from downloader.artifact_io import atomic_write_bytes
                from downloader.finmind_parent_recovery import repair_content_addressed_collision

                if receipt_path.is_file():
                    old_receipt = receipt_path.read_bytes()
                    proof = output_root / "receipt_history" / stem / f"{hashlib.sha256(old_receipt).hexdigest()}.json"
                    atomic_write_bytes(proof, old_receipt, durable=True)
                repair_content_addressed_collision(temp, data_path, output_root,
                                                   finlab_digest=content_hash)
        else:
            from stockagent.data.finlab_storage import install_history_payload
            install_history_payload(temp, data_path, content_hash)
        if previous.get("dataset") == key and previous.get("sha256") != content_hash:
            old_relative = Path(str(previous.get("parquet_path") or ""))
            if (not old_relative.is_absolute() and ".." not in old_relative.parts
                    and old_relative.parts[:1] == ("datasets",)
                    and (output_root / old_relative).is_file()):
                old_hash = hashlib.sha256()
                with (output_root / old_relative).open("rb") as handle:
                    for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
                        old_hash.update(chunk)
                if old_hash.hexdigest() == previous.get("sha256"):
                    archive = output_root / "versions" / stem / f"{old_hash.hexdigest()}.json"
                    if not archive.is_file():
                        _atomic_json(archive, previous)
        receipt = {
            "schema_version": 3,
            "storage_contract_version": 2,
            "dataset": key,
            "status": "downloaded_unverified_for_pit",
            "fetched_at_utc": checked_at,
            "source_checked_at_utc": checked_at,
            "acquisition_completed_at_utc": datetime.now(UTC).isoformat(),
            "source_check_mode": check_mode,
            "last_check_result": "downloaded",
            "last_fetch_elapsed_seconds": round(time.monotonic() - started, 3),
            "parquet_size_bytes": data_path.stat().st_size,
            "parquet_path": str(data_path.relative_to(output_root)),
            "sha256": content_hash,
            "account_entitlement": "response_observed_only_not_inferred_from_catalog",
            "publication_time_status": "not_verified",
            "redistribution": "local_only_not_published",
            **stats,
        }
        unit_contract = volume_unit_contract(key)
        if unit_contract is not None:
            receipt["volume_units"] = unit_contract
        _atomic_json(receipt_path, receipt)
        return receipt
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def _windowed_dataset(key: str) -> bool:
    from stockagent.data.finlab_plan_access import is_windowed_key

    return is_windowed_key(key)


# Twelve external history fields repeatedly returned matrices with no usable rows.
# Delay an automatic recheck only. Keep the gap visible, never authorize a release,
# and let a specific request follow the ordinary retry policy.
_EMPTY_HISTORY_FIELDS = frozenset(
    f"{market}_{field}" for market in ("hk", "jp", "kr", "uk")
    for field in ("balance_sheet:other_assets", "income_statement:calendar_year",
                  "ratios:dividend_yield_percentage")
)


def _empty_history_reset(key, root, now):
    if key not in _EMPTY_HISTORY_FIELDS:
        return None
    attempt = read_key_state(key, root, "attempts")
    if (attempt.get("dataset") != key or attempt.get("status") != "provider_empty"
            or type(attempt.get("failure_streak")) is not int or attempt["failure_streak"] < 2
            or any(type(attempt.get(k)) is not int or attempt[k] <= 0
                   for k in ("provider_rows", "provider_fields"))
            or (root / "receipts" / f"{safe_stem(key)}.json").exists()):
        return None
    try:
        when = datetime.fromisoformat(attempt["attempted_at_utc"])
    except (KeyError, TypeError, ValueError):
        return None
    start = quota_cycle_start(now)
    if when.tzinfo and start <= when <= now:
        return start + timedelta(days=1)
    return None


def _sync_work_plan(
    available: list[str], curated: dict[str, dict], output_root: Path,
    *, now: datetime, refresh_days: int, retry_unavailable: bool,
) -> dict:
    with local_plan_reads():
        return _build_sync_work_plan(available, curated, output_root, now=now,
                                    refresh_days=refresh_days, retry_unavailable=retry_unavailable)


def _build_sync_work_plan(available, curated, output_root, *, now, refresh_days,
                          retry_unavailable):
    """Separate acquisition debt from actionable work and optional validation.

    A cooldown or resource defer is not completion.  Neither can release the
    account to repeated overlap queries or its lowest-priority Tick consumer.
    """
    available_set = set(available)
    from stockagent.data.finlab_gap_priority import pending_gap_requests
    from stockagent.data.finlab_plan_access import account_plan, catalog_access, free_scope_hold

    free_mode = account_plan(output_root, now) == "free"
    access = catalog_access(output_root) if free_mode else {}
    gap_requests = pending_gap_requests(output_root, now=now, available=available_set)
    curated_keys = [key for key in curated if key in available_set]
    extra_keys = [key for key in available if key not in curated]
    eligible_curated: list[str] = []
    validation_refresh: list[str] = []
    missing_extra: list[str] = []
    refresh_extra: list[str] = []
    required_outstanding: list[str] = []
    held_for_plan: list[str] = []
    empty_resets = {}
    downloaded_by_key = {}
    for key in [*curated_keys, *extra_keys]:
        if key not in available_set or _windowed_dataset(key):
            continue
        downloaded = has_local_download(key, output_root)
        downloaded_by_key[key] = downloaded
        if free_mode and free_scope_hold(access.get(key), has_retained_value=downloaded):
            held_for_plan.append(key)
            continue
        due = (key in gap_requests or not downloaded
               or source_check_due(read_key_state(key, output_root), now=now, days=refresh_days))
        secondary = downloaded and key in SECONDARY_VALIDATION_REFRESH_KEYS
        if due and not secondary and key not in NON_NUMERIC_DEFERRED_KEYS:
            required_outstanding.append(key)
        if key in AUTOMATICALLY_DEFERRED_KEYS or not due:
            continue
        if not downloaded and key not in gap_requests and key not in curated and not retry_unavailable:
            next_probe = _empty_history_reset(key, output_root, now)
            if next_probe is not None:
                empty_resets[key] = next_probe.isoformat()
                continue
        if (not downloaded and unavailable_attempt(key, output_root)
                and not retry_unavailable and not vip_retry_due(key, output_root, now=now)):
            continue
        if recent_attempt(key, output_root, now=now, downloaded=downloaded) and not (
            retry_unavailable and unavailable_attempt(key, output_root)
        ):
            continue
        if secondary:
            validation_refresh.append(key)
        elif key in curated:
            eligible_curated.append(key)
        elif key not in curated and not downloaded:
            missing_extra.append(key)
        elif key not in curated:
            refresh_extra.append(key)
    # A quota-limited daily run may check only a fraction of the catalog.  If
    # extras stay in alphabetical order, the same prefix is checked after each
    # 08:00 reset while later keys can starve indefinitely.  Preserve curated
    # and missing-key priority, then visit the stalest downloaded extras first.
    refresh_extra.sort(key=lambda key: (last_source_check(key, output_root), key))
    primary = [*eligible_curated, *missing_extra, *refresh_extra]
    # Source-label metadata must not spend the whole-table budget before
    # missing numeric financial fields, but it is no longer permanently stuck.
    def priority(key):
        downloaded = downloaded_by_key[key]
        stage = queue_stage(key, downloaded=downloaded,
                            metadata=key in NON_NUMERIC_DEFERRED_KEYS,
                            source_empty=verified_source_empty(key, output_root, read_key_state(key, output_root, "attempts")))
        checked = last_source_check(key, output_root)
        return (queue_priority(stage, checked=checked, now=now), checked, key)
    # Stable sorting retains curated/missing insertion order where evidence
    # ages tie; older due receipts still outrank repeatedly checked prefixes.
    def stable_priority(key):
        stage_priority, age, _ = priority(key)
        # Explicit finite rechecks outrank the normal backlog, but only after
        # ordinary cooldown/entitlement admission above. Never erase attempts.
        # Market-price priority stays first; research rechecks precede normal
        # history/updates but must not starve opening preparation.
        return (0.5, gap_requests[key]["priority"], age) if key in gap_requests else (stage_priority, 0, age)
    primary.sort(key=stable_priority)
    return {"primary": primary, "validation": validation_refresh,
            "required_outstanding": required_outstanding,
            "required_blocked": sorted(set(required_outstanding) - set(primary)),
            "empty_history_resets": empty_resets,
            "local_downloads": downloaded_by_key,
            "free_plan_scope_held": held_for_plan,
            "gap_priority_pending": sorted(gap_requests)}


def sync_selection(
    available: list[str], curated: dict[str, dict], output_root: Path,
    *, now: datetime, refresh_days: int, retry_unavailable: bool,
) -> list[str]:
    plan = _sync_work_plan(available, curated, output_root, now=now,
                          refresh_days=refresh_days, retry_unavailable=retry_unavailable)
    if plan["required_outstanding"] or not plan["validation"]:
        return plan["primary"]
    from downloader.acquisition_policy import evaluate_secondary_admission

    admission = evaluate_secondary_admission(now=now, caller_provider="finlab",
                                             local_core_complete=True)
    return [*plan["primary"], *(plan["validation"] if admission["allowed"] else [])]


def general_work_status(
    discovery: dict, curated: dict[str, dict], output_root: Path,
    *, now: datetime, refresh_days: int,
) -> dict:
    with local_plan_reads():
        return _general_work_status(discovery, curated, output_root, now=now, refresh_days=refresh_days)


def _general_work_status(discovery, curated, output_root, *, now, refresh_days):
    """Read-only gate for lower-priority Tick work; no provider API calls.

    ``idle`` means no required catalog acquisition/recheck debt. It is not
    historical row completeness or a point-in-time audit.
    """
    if not isinstance(discovery, dict) or refresh_days < 1:
        return {"state": "discovery_unverified", "actionable_pending": None,
                "basis": "Validated catalog and refresh policy are required before Tick work."}
    observed = discovery.get("observed_at_utc")
    keys = discovery.get("keys")
    try:
        checked = datetime.fromisoformat(str(observed).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        checked = None
    if (checked is None or checked.tzinfo is None
            or not timedelta(0) <= now - checked.astimezone(UTC) <= timedelta(hours=4)
            or not isinstance(keys, list) or not keys
            or any(not isinstance(key, str) or not key for key in keys)):
        return {"state": "discovery_unverified", "actionable_pending": None,
                "basis": "Recent validated local FinLab discovery is required before Tick work."}
    available = list(dict.fromkeys(keys))
    plan = _sync_work_plan(available, curated, output_root, now=now,
                           refresh_days=refresh_days, retry_unavailable=False)
    pending = plan["primary"]
    general_keys = [key for key in available if not _windowed_dataset(key)]
    missing_general = {key for key in general_keys
                       if not plan["local_downloads"].get(key)}
    empty_proofs = {key for key in plan["required_outstanding"]
                    if verified_source_empty(key, output_root, read_key_state(key, output_root, "attempts"))}
    supplemental_allowed = not (set(plan["required_outstanding"]) - empty_proofs) and not (
        set(pending) - empty_proofs)
    next_reset = quota_cycle_start(now) + timedelta(days=1)
    future_reserve_bytes = 0
    unknown_reserve_keys = 0
    for key in general_keys:
        receipt = read_key_state(key, output_root)
        due = next_source_check(receipt, days=refresh_days)
        if plan["local_downloads"].get(key) and due and now < due < next_reset:
            estimate = receipt.get("last_full_source_bytes")
            if isinstance(estimate, int) and not isinstance(estimate, bool) and estimate > 0:
                future_reserve_bytes += estimate
            else:
                unknown_reserve_keys += 1
    return {
        "priority_queue_contract": "finlab_general_priority_counts_v1",
        "priority_updates_pending": sum(key.split(':', 1)[0] == 'price'
            and plan['local_downloads'].get(key, False) and key not in empty_proofs for key in pending),
        "registered_general_priority_pending": len(set(pending) & set(plan['gap_priority_pending'])),
        "state": ("general_work_pending" if pending else
                  "general_work_blocked" if plan["required_outstanding"] else
                  "general_work_idle"),
        "actionable_pending": len(pending),
        "required_complete": not plan["required_outstanding"],
        "required_pending": len(plan["required_outstanding"]),
        "required_blocked": len(plan["required_blocked"]),
        "required_blocked_keys": plan["required_blocked"],
        "free_plan_scope_held": len(plan["free_plan_scope_held"]),
        "secondary_validation_pending": len(plan["validation"]),
        "supplemental_allowed": supplemental_allowed,
        # A resource/source retry that cannot execute now must not starve
        # minute backfill. Keep its evidence and future check reserve; Tick
        # retains the stricter existing general-debt admission.
        "minute_residual_allowed": not (set(pending) - empty_proofs),
        "unresolved_source_empty_keys": sorted(empty_proofs),
        "scheduled_reserve_mb": max(50.0, future_reserve_bytes / 1024**2 + 50.0,
                                    500.0 if unknown_reserve_keys else 0.0),
        "scheduled_reserve_unknown_keys": unknown_reserve_keys,
        "catalog_keys": len(available),
        "deferred_keys": sum(key in AUTOMATICALLY_DEFERRED_KEYS or _windowed_dataset(key)
                             for key in available),
        "missing_receipts": len(missing_general) + sum(not has_local_download(key, output_root)
                                                       for key in available if _windowed_dataset(key)),
        "general_catalog_keys": len(general_keys),
        "general_missing_receipts": len(missing_general),
        "general_missing_not_actionable_now": len(missing_general - set(pending)),
        "discovery_at_utc": checked.astimezone(UTC).isoformat(),
        "basis": "Required whole-table acquisition/recheck debt includes cooldown and resource-blocked numeric fields; windowed examples and deferred non-numeric metadata are separately reported, never historical or PIT completeness.",
    }


def record_core_acquisition_status(available: list[str], curated: dict[str, dict],
                                   output_root: Path, *, now: datetime,
                                   refresh_days: int) -> dict:
    """Small account-local proof for optional API work; no second registry."""
    keys = sorted(set(available))
    status = general_work_status({"keys": keys, "observed_at_utc": now.isoformat()},
                                curated, output_root, now=now, refresh_days=refresh_days)
    receipt = {**status, "checked_at_utc": now.isoformat(),
               "status": "ready" if status.get("required_complete") else "blocked",
               "catalog_sha256": hashlib.sha256(json.dumps(keys, ensure_ascii=False).encode()).hexdigest(),
               "catalog_keys": len(keys), "refresh_days": refresh_days,
               "non_numeric_exclusions": sorted(set(keys) & NON_NUMERIC_DEFERRED_KEYS),
               "windowed_examples_excluded": [key for key in keys if _windowed_dataset(key)],
               "provenance": "FinLab catalog membership plus local canonical receipts and attempt/defer policy"}
    _atomic_json(output_root / "core_acquisition_status.json", receipt)
    persist_local_integrity_cache(output_root)
    return receipt


_ARROW_FAILURE_FRAME_MODULES = frozenset({
    "__main__", "download_finlab_history", "scripts.download_finlab_history",
    "scripts.finlab_incremental_refresh", "scripts.finlab_columnar",
    "finlab.data.get", "finlab.data.feather_io", "finlab.data.recent_merge",
    "finlab.data.storage", "finlab.data.storage_backend",
})


def _arrow_failure_origin(exc: Exception) -> list[dict]:
    """Retain only allowlisted code locations, never provider text or paths.

    Arrow errors can occur in the SDK download, its delta merge, or our own
    normalization. Distinguishing those stages on the next permitted retry is
    necessary before choosing a recovery; a forced full download also consumes
    provider quota. Arbitrary frames, values, paths and messages are omitted.
    """
    if type(exc).__name__ != "ArrowNotImplementedError":
        return []
    frames = []
    tb = exc.__traceback__
    while tb is not None:
        code = tb.tb_frame.f_code
        module = tb.tb_frame.f_globals.get("__name__")
        if (module in _ARROW_FAILURE_FRAME_MODULES
                and (module != "__main__" or Path(code.co_filename).resolve() == Path(__file__).resolve())
                and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,79}", code.co_name)
                and 0 < tb.tb_lineno < 1_000_000):
            frames.append({"module": module, "function": code.co_name, "line": tb.tb_lineno})
        tb = tb.tb_next
    return frames[-12:]


def record_attempt(key: str, output_root: Path, exc: Exception,
                   *, elapsed_seconds: float | None = None) -> str:
    # FinLab errors may include account-scoped URLs or credentials.
    reason = classify_provider_error(exc)
    streak = _next_failure_streak(key, output_root, reason)
    origin = _arrow_failure_origin(exc)
    _atomic_json(output_root / "attempts" / f"{safe_stem(key)}.json", {
        "dataset": key,
        "attempted_at_utc": datetime.now(UTC).isoformat(),
        "status": reason,
        "failure_streak": streak,
        "provider_rows": exc.rows if isinstance(exc, EmptyProviderFrame) else None,
        "provider_fields": exc.fields if isinstance(exc, EmptyProviderFrame) else None,
        "exception_class": type(exc).__name__,
        "message_retained": False,
        "last_attempt_elapsed_seconds": round(elapsed_seconds, 3) if elapsed_seconds is not None else None,
        **({"arrow_origin_frames": origin} if origin else {}),
        **(exc.evidence if isinstance(exc, EmptyProviderFrame) else {}),
    })
    return reason


def _next_failure_streak(key: str, output_root: Path, status: str) -> int:
    """Count consecutive same-key failures only since the last success."""
    try:
        previous = json.loads((output_root / "attempts" / f"{safe_stem(key)}.json").read_text())
        if previous.get("dataset") != key or previous.get("status") != status:
            return 1
        attempted = datetime.fromisoformat(previous["attempted_at_utc"])
        if attempted.tzinfo is None:
            return 1
        receipt_path = output_root / "receipts" / f"{safe_stem(key)}.json"
        if receipt_path.is_file():
            receipt = json.loads(receipt_path.read_text())
            checked = last_acquisition_success(receipt)
            if checked and checked >= attempted:
                return 1
        return min(11, max(1, int(previous.get("failure_streak") or 1)) + 1)
    except (OSError, ValueError, KeyError, TypeError):
        return 1


def record_timed_out_sync(
    output_root: Path, *, attempt_id: str, timeout_seconds: int,
) -> dict:
    """Close only the exact in-flight key killed by the bounded SDK wrapper."""
    if not attempt_id or timeout_seconds <= 0:
        raise ValueError("a positive timeout and exact attempt id are required")
    summary_path = output_root / "runs" / "latest.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if (
        isinstance(summary, dict)
        and summary.get("attempt_id") == attempt_id
        and summary.get("state") != "running"
        and not summary.get("active_key")
    ):
        # A SIGTERM-aware SDK may have completed its own terminal receipt
        # before GNU timeout returned 124. Do not overwrite that evidence.
        return summary
    if (
        not isinstance(summary, dict)
        or summary.get("state") != "running"
        or summary.get("attempt_id") != attempt_id
        or not isinstance(summary.get("active_key"), str)
        or not summary["active_key"]
    ):
        raise ValueError("no matching in-flight FinLab dataset to mark timed out")
    key = summary["active_key"]
    started_at = summary.get("active_started_at_utc")
    if not isinstance(started_at, str):
        raise ValueError("in-flight FinLab start time is missing")
    started = datetime.fromisoformat(started_at)
    if started.tzinfo is None:
        raise ValueError("in-flight FinLab start time lacks timezone")
    now = datetime.now(UTC)
    elapsed = max(0.0, (now - started.astimezone(UTC)).total_seconds())
    _atomic_json(output_root / "attempts" / f"{safe_stem(key)}.json", {
        "dataset": key,
        "attempted_at_utc": now.isoformat(),
        "status": "timed_out",
        "failure_streak": _next_failure_streak(key, output_root, "timed_out"),
        "exception_class": "ExternalSdkTimeout",
        "message_retained": False,
        "last_attempt_elapsed_seconds": round(elapsed, 3),
        "timeout_seconds": timeout_seconds,
        "attempt_id": attempt_id,
    })
    summary["state"] = "partial"
    summary["provider_errors"] = int(summary.get("provider_errors") or 0) + 1
    summary["timed_out"] = int(summary.get("timed_out") or 0) + 1
    summary["last_timeout_key"] = key
    summary["last_timeout_seconds"] = timeout_seconds
    summary["finished_at_utc"] = now.isoformat()
    summary["pending_after_estimate"] = max(
        0, int(summary.get("pending_before") or 0) - int(summary.get("attempted") or 0)
    )
    summary.pop("active_key", None)
    summary.pop("active_started_at_utc", None)
    _atomic_json(summary_path, summary)
    return summary


def sync_catalog(
    available: list[str], curated: dict[str, dict], output_root: Path,
    *, limit: int, refresh_days: int, min_quota_remaining_mb: float,
    retry_unavailable: bool, attempt_id: str | None = None,
    key_timeout_seconds: int = 0, maximum_consecutive_timeouts: int = 2,
    priority_datasets: frozenset[str] | None = None,
    resume_after_futures_turn: bool = False,
    allow_stock_minute_handoff: bool = False,
) -> dict:
    if type(key_timeout_seconds) is not int or not 0 <= key_timeout_seconds <= 3600:
        raise ValueError("invalid FinLab key timeout")
    if type(maximum_consecutive_timeouts) is not int or maximum_consecutive_timeouts < 1:
        raise ValueError("invalid FinLab consecutive timeout limit")
    if not credential_available():
        raise RuntimeError("no usable FinLab session")
    from stockagent.data.finlab_gap_priority import pending_gap_requests
    from stockagent.data.finlab_plan_access import account_plan, general_selection_scope

    now = datetime.now(UTC)
    base = set(available)
    with local_plan_reads():
        selection_scope, external_requests, extension_access = general_selection_scope(output_root, available, now)
        record_core_acquisition_status(available, curated, output_root, now=now,
                                       refresh_days=refresh_days)
        pending = sync_selection(
            selection_scope, curated, output_root, now=now,
            refresh_days=refresh_days, retry_unavailable=retry_unavailable,
        )
    paid_extensions = {key for key, access in extension_access.items() if key not in base and access.auth == "vip"}
    free_extensions = {key for key, access in extension_access.items() if key not in base and access.auth == "free"}
    if len(selection_scope) > len(available):
        # Taiwan's regular due work keeps its existing slot. The extension
        # uses the same SDK and quota and never expands the Taiwan release gate.
        pending.sort(key=lambda key: (key not in base, key in free_extensions))
    if priority_datasets is not None:
        # This mode is only for explicit, unexpired requests already admitted
        # by the canonical priority registry. The full catalogue is still used
        # for the global status above and below; do not label a subset complete.
        active_priority = pending_gap_requests(output_root, now=now, available=selection_scope)
        pending = [key for key in pending if key in priority_datasets and key in active_priority]
    summary = {
        "started_at_utc": now.isoformat(), "catalog_keys": len(available),
        "pending_before": len(pending), "attempted": 0, "downloaded": 0,
        "unchanged": 0, "vip_only": 0, "provider_errors": 0, "timed_out": 0,
        "state": "running", "quota_remaining_mb": None,
        "quota_limit_mb": None, "quota_reserve_mb": min_quota_remaining_mb,
        "quota_policy_version": QUOTA_POLICY_VERSION,
        "incremental_quota_policy": "provider_enforced_no_local_reserve",
        "incremental_quota_exempt_attempted": 0, "quota_managed_deferred": 0,
        "attempt_id": attempt_id,
        "owner": process_owner(),
        "processing_engine": "bounded_general_sdk_batch_v1", "key_limit": limit,
        "key_timeout_seconds": key_timeout_seconds, "sdk_frame_releases": 0,
        "consecutive_timeouts": 0,
        "selection_scope": "explicit_active_priority" if priority_datasets is not None else "catalog",
        "external_registered": len(external_requests),
        "external_selected": len(selection_scope) - len(available),
        "external_pending": sum(key not in base for key in pending),
        "external_paid_pending": sum(key in paid_extensions for key in pending),
        "external_free_pending": sum(key in free_extensions for key in pending),
        "external_attempted": 0,
        "account_plan_kind": account_plan(output_root, now),
    }
    quota_deferred_state = None
    quota_recheck_not_before = 0.0
    last_priority_capacity_check = time.monotonic()
    priority_registry_identity = object()
    intraday_priority_recheck_at = 0.0
    from stockagent.data.finlab_quota_policy import load_policy
    catalog_period = timedelta(minutes=load_policy().catalog_refresh_minutes)
    try:
        discovered_at = datetime.fromisoformat(json.loads((output_root/"catalog/discovery.json").read_bytes())["observed_at_utc"])
        check_catalog_at = time.monotonic() + max(0.0, (discovered_at+catalog_period-datetime.now(UTC)).total_seconds())
    except (OSError, KeyError, ValueError, TypeError):
        check_catalog_at = math.inf
    try:
        for key in pending:
            # Limit actual attempts, not scanned keys: a quota-blocked history
            # prefix must not starve SDK refreshes later in the same plan.
            if summary["attempted"] >= limit:
                break
            if time.monotonic() >= check_catalog_at:
                try:
                    current_keys = sync_provider_catalog(output_root,now=datetime.now(UTC),curated=curated)
                except Exception as exc:
                    summary["catalog_refresh_error"] = type(exc).__name__
                    check_catalog_at = time.monotonic()+60
                else:
                    check_catalog_at = time.monotonic()+catalog_period.total_seconds()
                    if set(current_keys) != base:
                        summary["catalog_changed_replan"] = True
                        break
            if key in external_requests and datetime.now(UTC) >= utc_time(external_requests[key]["expires_at_utc"]):
                continue
            if priority_datasets is None and summary["account_plan_kind"] != "free":
                # Registering an urgent model request does not take the SDK
                # lock. Observe its atomic plan and sealed proof at each safe
                # key boundary, then release the account instead of starting
                # another history call or local research pass.
                def identity(path: Path):
                    try:
                        stat = path.stat()
                        return (stat.st_ino, stat.st_mtime_ns, stat.st_size)
                    except FileNotFoundError:
                        return None
                current = (identity(output_root / "gap_priority_requests.json"),
                           identity(output_root / "priority_queries"))
                if current != priority_registry_identity:
                    priority_registry_identity = current
                    from stockagent.data.finlab_gap_priority import pending_daytrade_priority
                    if pending_daytrade_priority(output_root, now=datetime.now(UTC), available=available):
                        summary["state"] = "priority_handoff"
                        break
                if not resume_after_futures_turn and time.monotonic() >= intraday_priority_recheck_at:
                    # The parent can offer one intraday turn at a key boundary
                    # under its original account lease, then resume history.
                    intraday_priority_recheck_at = time.monotonic() + 60
                    from stockagent.data.finlab_gap_priority import finite_intraday_may_precede_history
                    from scripts.check_finlab_refresh_due import actionable_futures_priority, stock_minute_handoff_due
                    boundary = datetime.now(UTC)
                    handoff_contract = None
                    if actionable_futures_priority(output_root.parent, now=boundary,
                            finlab_root=output_root, before_general_history=True) is True:
                        handoff_contract = 'registered_futures_before_general_history_v1'
                    elif allow_stock_minute_handoff and stock_minute_handoff_due(output_root, now=boundary):
                        handoff_contract = 'registered_stock_minutes_before_general_history_v1'
                    if handoff_contract:
                        try:
                            discovery = json.loads((output_root/'catalog/discovery.json').read_bytes())
                        except (OSError, ValueError):
                            discovery = {}
                        # Keep the original catalog observation clock. Merely
                        # reconsidering a queue does not refresh its source.
                        if (not isinstance(discovery, dict)
                                or discovery.get('keys') != available):
                            discovery = {}
                        admission = general_work_status(
                            discovery, curated, output_root,
                            now=boundary, refresh_days=refresh_days)
                        if finite_intraday_may_precede_history(admission):
                            summary.update(state='priority_handoff', handoff_contract=handoff_contract,
                                ordinary_history_remains_due=True)
                            break
            if priority_datasets is not None:
                # The account-scoped pass can run for hours. Recheck the
                # actual guest and backing volume between keys so competing
                # writers cannot silently consume the control reserve.
                if time.monotonic() - last_priority_capacity_check >= 60:
                    last_priority_capacity_check = time.monotonic()
                    if check_dispatch(output_root, report_admitted=False, priority=True):
                        summary["state"] = "capacity_deferred"
                        break
                expiry = utc_time(active_priority[key].get("expires_at_utc"))
                if expiry is None or datetime.now(UTC) >= expiry:
                    continue
            if (key_timeout_seconds and priority_datasets is None
                    and quota_cycle_start(datetime.now(UTC)) != quota_cycle_start(now)):
                # Re-enter the same owner's reset check, even for long SDK groups.
                summary["account_reset_replan"] = True
                summary["state"] = "partial"
                break
            exempt = incremental_quota_exempt(key, downloaded=has_local_download(key, output_root))
            if not exempt:
                if time.monotonic() < quota_recheck_not_before:
                    summary["quota_managed_deferred"] += 1
                    continue
                room = quota_room_mb()
                if room is None:
                    quota_deferred_state = "quota_unknown"
                    quota_recheck_not_before = time.monotonic() + 15
                    summary["quota_managed_deferred"] += 1
                    continue
                remaining, total = room
                summary["quota_remaining_mb"] = round(remaining, 2)
                summary["quota_limit_mb"] = round(total, 2)
                if remaining <= min_quota_remaining_mb:
                    quota_deferred_state = quota_deferred_state or "quota_margin_reached"
                    quota_recheck_not_before = time.monotonic() + 15
                    summary["quota_managed_deferred"] += 1
                    continue
                quota_deferred_state = None
            # An exempt refresh still goes through the authenticated SDK. Its
            # authoritative quota/auth errors below stop this account sweep.
            summary["attempted"] += 1
            summary["external_attempted"] += int(key not in base)
            summary["incremental_quota_exempt_attempted"] += int(exempt)
            summary["active_key"] = key
            summary["active_started_at_utc"] = datetime.now(UTC).isoformat()
            _atomic_json(output_root / "runs" / "latest.json", summary)
            attempt_started = time.monotonic()
            try:
                # A successful SDK cache read is not evidence that the provider
                # was checked for current revisions. Sync must query upstream.
                with dataset_deadline(key_timeout_seconds):
                    receipt = fetch_one(key, output_root, refresh=True, incremental=True)
                result = receipt.get("last_check_result", "downloaded")
                summary[result] += 1
                summary["consecutive_timeouts"] = 0
                print(f"[finlab] {key}: {result}; rows={receipt['rows_with_values']}", flush=True)
            except (Exception, DatasetFetchTimeout) as exc:
                reason = record_attempt(
                    key, output_root, exc,
                    elapsed_seconds=time.monotonic() - attempt_started,
                )
                if reason == "vip_only":
                    summary["vip_only"] += 1
                else:
                    summary["provider_errors"] += 1
                summary["timed_out"] += int(reason == "timed_out")
                summary["consecutive_timeouts"] = (summary["consecutive_timeouts"] + 1
                                                   if reason == "timed_out" else 0)
                print(f"[finlab] {key}: {reason}; provider message withheld", file=sys.stderr, flush=True)
                if reason in {"quota_exhausted", "authentication_failed"}:
                    summary["state"] = reason
                    break
            finally:
                reusable = release_sdk_frames()
                if reusable:
                    summary["sdk_frame_releases"] += 1
            if (not reusable and limit > 1
                    or summary["consecutive_timeouts"] >= maximum_consecutive_timeouts):
                break  # An incompatible adapter gets one key, never a growing frame cache.
        if summary["state"] == "running":
            scanned = summary["attempted"] + summary["quota_managed_deferred"]
            summary["state"] = ("partial" if len(pending) > scanned else
                                quota_deferred_state or "pass_complete")
    finally:
        summary["finished_at_utc"] = datetime.now(UTC).isoformat()
        summary.pop("active_key", None)
        summary.pop("active_started_at_utc", None)
        summary["pending_after_estimate"] = max(0, len(pending) - summary["attempted"])
        with local_plan_reads():
            core = record_core_acquisition_status(available, curated, output_root,
                                                   now=datetime.now(UTC), refresh_days=refresh_days)
            downloaded = sum(has_local_download(key, output_root) for key in available)
            vip_only = sum(
                unavailable_attempt(key, output_root) and not has_local_download(key, output_root)
                for key in available
            )
        summary["downloaded_total"] = downloaded
        summary["known_vip_only_total"] = vip_only
        summary["not_downloaded_total"] = len(available) - downloaded
        summary["required_complete"] = core["required_complete"]
        summary["required_pending"] = core["required_pending"]
        summary["required_blocked"] = core["required_blocked"]
        # Pure SDK refresh/idle sweeps do not need an extra account-status
        # request. The canonical minute worker still measures official usage.
        if (summary["attempted"] > summary["incremental_quota_exempt_attempted"]
                or summary["quota_managed_deferred"]):
            room = quota_room_mb()
            if room is not None:
                summary["quota_remaining_mb"] = round(room[0], 2)
                summary["quota_limit_mb"] = round(room[1], 2)
        _atomic_json(output_root / "runs" / "latest.json", summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("catalog", "discover", "fetch", "audit-local", "audit-volume-units", "sync", "record-timeout", "pending"))
    parser.add_argument("--dataset", action="append", default=[], help="Exact FinLab key; repeatable")
    parser.add_argument("--priority-only", action="store_true",
                        help="Sync only exact, still-active priority requests; preserve active priority scope")
    parser.add_argument("--resume-after-futures-turn", action="store_true",
                        help="Run the ordinary catalog batch after the shared owner has offered a finite intraday turn")
    parser.add_argument("--allow-stock-minute-handoff", action="store_true",
                        help="Allow the current account owner to hand off registered stock-minute work")
    parser.add_argument("--all-candidates", action="store_true", help="Fetch all curated candidates")
    parser.add_argument("--missing-candidates", action="store_true", help="Fetch curated candidates without a local data/receipt pair, excluding known VIP-only keys")
    parser.add_argument("--retry-unavailable", action="store_true", help="Retry known VIP-only keys after an entitlement change")
    parser.add_argument("--limit", type=int, default=0, help="Limit selected fetches for a trial")
    parser.add_argument("--refresh", action="store_true", help="Bypass FinLab's SDK cache")
    parser.add_argument("--refresh-days", type=int, default=30, help="Minimum days between source checks for downloaded datasets in sync mode")
    parser.add_argument("--min-quota-remaining-mb", type=float, default=50.0,
                        help="Reserve for history/whole-table work; verified SDK incremental checks are exempt")
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--attempt-id", default=None)
    parser.add_argument("--timeout-seconds", type=int, default=0)
    parser.add_argument("--key-timeout-seconds", type=int, default=0,
                        help="Per-dataset watchdog when reusing a bounded SDK process")
    parser.add_argument("--maximum-consecutive-timeouts", type=int, default=2)
    args = parser.parse_args(argv)
    if args.priority_only and (args.action != "sync" or not args.dataset):
        parser.error("--priority-only requires sync and at least one exact --dataset")
    if (args.resume_after_futures_turn or args.allow_stock_minute_handoff) and (
            args.action != "sync" or args.priority_only):
        parser.error("intraday handoff options require ordinary catalog sync")
    catalog = load_catalog()
    candidates = {item["key"]: item for item in catalog["datasets"]}
    if args.action == "catalog":
        for item in catalog["datasets"]:
            print(f"{item['key']}\t{item['advertised_start'] or '?'}\t{item['group']}")
        print(
            f"curated={len(candidates)}; "
            f"free_plan_faq_claimed_end={catalog['free_plan_faq_claimed_end']}; "
            f"free_plan_observed_common_end={catalog['free_plan_observed_common_end']}"
        )
        return 0
    if args.action in {"audit-local", "audit-volume-units"}:
        passed, failed = audit_local(args.output_root, volume_only=args.action == "audit-volume-units")
        print(f"local_verified={passed}; local_failed={failed}")
        return 1 if failed else 0
    if args.action == "record-timeout":
        try:
            summary = record_timed_out_sync(
                args.output_root,
                attempt_id=args.attempt_id or "",
                timeout_seconds=args.timeout_seconds,
            )
        except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
            print(f"FinLab timeout recovery failed: {type(exc).__name__}", file=sys.stderr)
            return 2
        print("finlab_sync_timeout=" + json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
        return 0
    if args.action == "pending":
        try:
            discovery = json.loads((args.output_root / "catalog/discovery.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            discovery = {}
        status = general_work_status(
            discovery, candidates, args.output_root,
            now=datetime.now(UTC), refresh_days=args.refresh_days,
        )
        print(json.dumps(status, ensure_ascii=False, sort_keys=True), flush=True)
        return 0 if status["state"] != "discovery_unverified" else 2
    if args.resume_after_futures_turn or args.allow_stock_minute_handoff:
        from scripts.finlab_working_storage import inherited_owner
        if not inherited_owner(args.output_root):
            parser.error("intraday handoff options require the existing account lock")
    # The frozen Bash owner may have been running for hours. Each new bounded
    # Python group rechecks actual backing capacity before catalog/SDK calls.
    # A global refusal is not a per-dataset failure or retry attempt.
    capacity_exit = check_dispatch(args.output_root, report_admitted=False, priority=args.priority_only)
    if capacity_exit:
        return capacity_exit
    available = (sync_provider_catalog(args.output_root, now=datetime.now(UTC), curated=candidates)
                 if args.action == "sync" else provider_catalog())
    if args.action == "discover":
        missing = record_provider_catalog(args.output_root, available, candidates, now=datetime.now(UTC))
        print(f"provider_catalog_count={len(available)}; curated_missing={len(missing)}")
        return 0 if not missing else 2
    if args.action == "sync":
        if args.limit < 0 or args.refresh_days < 1 or args.min_quota_remaining_mb < 0:
            parser.error("sync limit/quota must be nonnegative and refresh-days must be positive")
        if args.priority_only:
            from stockagent.data.finlab_plan_access import catalog_access

            unknown = sorted(set(args.dataset) - set(available) - set(catalog_access(args.output_root)))
            if unknown:
                print(f"Unknown SDK dataset keys: {unknown}", file=sys.stderr)
                return 2
        try:
            summary = sync_catalog(
                available, candidates, args.output_root, limit=args.limit or 8,
                refresh_days=args.refresh_days,
                min_quota_remaining_mb=args.min_quota_remaining_mb,
                retry_unavailable=args.retry_unavailable,
                attempt_id=args.attempt_id,
                key_timeout_seconds=args.key_timeout_seconds,
                maximum_consecutive_timeouts=args.maximum_consecutive_timeouts,
                priority_datasets=frozenset(args.dataset) if args.priority_only else None,
                resume_after_futures_turn=args.resume_after_futures_turn,
                allow_stock_minute_handoff=args.allow_stock_minute_handoff,
            )
        except RuntimeError as exc:
            print(f"FinLab sync unavailable: {type(exc).__name__}", file=sys.stderr)
            return 2
        print("finlab_sync=" + json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
        if not args.priority_only and summary['state'] not in {'authentication_failed','quota_unknown','priority_handoff'}:
            from scripts.finlab_working_storage import inherited_owner,migrate_local
            if inherited_owner(args.output_root):
                migration=migrate_local(args.output_root)
                print('finlab_local_incremental=' + json.dumps({
                    'migrated':len(migration['migrated']),'issues':len(migration['issues']),
                    'provider_calls':0},sort_keys=True),flush=True)
        # An individual dataset error is durable in attempts/ and should not
        # starve later keys. Authentication/quota uncertainty still stops the
        # account-wide sweep; a provider-specific failure does not.
        return 1 if summary["state"] in {"authentication_failed", "quota_unknown"} else 0
    keys = list(args.dataset)
    if args.all_candidates:
        keys.extend(candidates)
    if args.missing_candidates:
        keys.extend(
            key for key in candidates
            if not has_local_download(key, args.output_root)
            and (args.retry_unavailable or not unavailable_attempt(key, args.output_root))
        )
    keys = list(dict.fromkeys(keys))
    if not keys:
        if args.missing_candidates:
            downloaded = sum(has_local_download(key, args.output_root) for key in candidates)
            vip_only = sum(unavailable_attempt(key, args.output_root) for key in candidates)
            print(f"no eligible missing candidates; downloaded={downloaded}; vip_only={vip_only}")
            return 0
        parser.error("fetch requires --dataset KEY, --all-candidates or --missing-candidates")
    if args.limit < 0:
        parser.error("--limit must be nonnegative")
    unknown = sorted(set(keys) - set(available))
    if unknown:
        print(f"Unknown SDK dataset keys: {unknown}", file=sys.stderr)
        return 2
    if not credential_available():
        print("No usable FinLab session found. In this WSL environment run: run_fintech_python -m finlab login; then complete the one-time browser URL. Headless env credentials are optional.", file=sys.stderr)
        return 2
    if args.limit:
        keys = keys[:args.limit]
    failed = 0
    for offset, key in enumerate(keys, start=1):
        attempt_started = time.monotonic()
        try:
            receipt = fetch_one(key, args.output_root, refresh=args.refresh)
            print(f"[{offset}/{len(keys)}] {key}: {receipt['rows_with_values']} non-null rows, {receipt['first_non_null_source_index']}..{receipt['last_non_null_source_index']}", flush=True)
        except Exception as exc:
            # Authentication and API exceptions can embed private URLs/tokens.
            failed += 1
            reason = record_attempt(
                key, args.output_root, exc,
                elapsed_seconds=time.monotonic() - attempt_started,
            )
            print(f"[{offset}/{len(keys)}] {key}: {reason}; error text withheld to avoid credential leakage", file=sys.stderr, flush=True)
            if reason in {"quota_exhausted", "authentication_failed"} or type(exc).__name__.lower() in {"loginerror", "permissionerror", "ratelimiterror"}:
                break
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
