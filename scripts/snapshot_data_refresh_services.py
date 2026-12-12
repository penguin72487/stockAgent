#!/usr/bin/env python3
"""Publish a sanitized systemd snapshot for the hardened public dashboard."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import fcntl
import hashlib
import json
import os
import sqlite3
from pathlib import Path
import sys
import time
import uuid


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_SHARED_IMPORT_STARTED = time.perf_counter()

from stockagent import private_json  # noqa: E402
from stockagent.live.data_monitor_dashboard import (  # noqa: E402
    _refresh_service_states,
    build_data_monitor_feature_inventory,
    build_data_monitor_public_status,
    feature_source_metadata_sha256,
    project_data_monitor_summary,
)
from stockagent.live.dashboard_updates import metadata_signature  # noqa: E402
from stockagent.live.data_monitor_inventory import (  # noqa: E402
    InventorySnapshot,
    SourceRevisionChanged,
    build_feature_inventory,
    build_record_inventory,
    require_coherent_feature_source,
)
from stockagent.live.data_monitor_feature_shards import FeatureProjectionUnavailable  # noqa: E402
from stockagent.live.data_monitor_feature_receipt import (  # noqa: E402
    FEATURE_SOURCE_PAGES_MAX_BYTES,
    feature_observation_binding as _feature_observation_binding,
    feature_preview_checksum as _feature_preview_checksum,
    feature_revision_binding as _feature_revision_binding,
    feature_reuse_checksum as _feature_reuse_checksum,
    feature_reuse_receipt_path as _feature_reuse_receipt_path,
    feature_source_pages_path as _feature_source_pages_path,
    feature_source_signature as _feature_source_signature,
)
from stockagent.live.data_monitor_feature_pages import (  # noqa: E402
    feature_page_projections,
    valid_feature_page_preview,
    valid_feature_source_pages,
)
from stockagent.live.shioaji_api_dashboard import build_shioaji_public_status  # noqa: E402
from stockagent.live.tick_inventory import build_tick_inventory  # noqa: E402
from stockagent.live.bar_inventory import build_bar_inventory  # noqa: E402

_SHARED_IMPORT_OBSERVATION = {
    "schema_version": 1,
    "wall_ms": round((time.perf_counter() - _SHARED_IMPORT_STARTED) * 1_000, 3),
    "scope": "shared_module_imports_only_excludes_interpreter_and_stdlib_startup",
    "worker_modules_loaded_at_import_completion": {
        name: name in sys.modules for name in (
            "scripts.download_finlab_history",
            "downloader.download_finmind_complement",
            "downloader.download_finmind_sponsor",
        )
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/live/data_monitor/refresh_services.json"),
    )
    parser.add_argument(
        "--public-status-output",
        type=Path,
        default=Path("artifacts/live/data_monitor/public_status.json"),
    )
    parser.add_argument(
        "--feature-inventory-output",
        type=Path,
        default=Path("artifacts/live/data_monitor/feature_inventory.json"),
    )
    parser.add_argument("--tick-audit-seconds", type=float, default=2.,
                        help="Bound cold Tick metadata audit per snapshot (0 < seconds <= 30).")
    parser.add_argument("--tick-audit-only", action="store_true",
                        help="Advance only the shared Tick metadata cache; the normal snapshot owner publishes it.")
    parser.add_argument("--bar-audit-seconds", type=float, default=2.,
                        help="Bound incremental observation-date projection work (0 < seconds <= 30).")
    parser.add_argument("--bar-audit-only", action="store_true",
                        help="Advance only minute/day metadata; normal snapshot publication remains the owner.")
    return parser.parse_args()


def _atomic_json(
    path: Path, payload: dict[str, object], *, compact: bool = False,
    strict_json: bool = False, sort_keys: bool = True,
    max_bytes: int | None = None, private_compact: bool = False,
) -> None:
    if private_compact and (not compact or strict_json or not sort_keys or max_bytes is not None):
        raise ValueError("private compact encoding requires the legacy compact cache contract")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        if private_compact:
            temporary.write_bytes(private_json.compact_sorted_bytes(payload) + b"\n")
        else:
            encoded = (
                json.dumps(
                    payload, ensure_ascii=False, indent=None if compact else 2,
                    separators=(",", ":") if compact else None,
                    sort_keys=sort_keys, allow_nan=not strict_json,
                ) + "\n"
            )
            if max_bytes is not None and len(encoded.encode("utf-8")) > max_bytes:
                raise ValueError("atomic JSON exceeds bounded projection size")
            temporary.write_text(encoded, encoding="utf-8")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _write_public_summary_snapshot(
    status_path: Path, payload: dict[str, object],
) -> Path:
    """Bind the small first-paint payload to exactly one full status generation."""

    signature = metadata_signature(status_path.stat())
    digest = hashlib.sha256()
    with status_path.open("rb") as stream:
        if metadata_signature(os.fstat(stream.fileno())) != signature:
            raise ValueError("data-monitor status changed before summary read")
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
        if metadata_signature(os.fstat(stream.fileno())) != signature:
            raise ValueError("data-monitor status changed during summary read")
    if metadata_signature(status_path.stat()) != signature:
        raise ValueError("data-monitor status changed after summary read")
    output = status_path.with_name("public_summary.json")
    _atomic_json(
        output,
        {
            "schema_version": 1,
            "read_only": True,
            "production_control_possible": False,
            "source_signature": list(signature),
            "source_sha256": digest.hexdigest(),
            "projection": project_data_monitor_summary(payload),
        },
        compact=True,
        strict_json=True,
    )
    return output


def _stable_feature_digest(path: Path, expected: list[int]) -> str | None:
    try:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            if _feature_source_signature(os.fstat(stream.fileno())) != expected:
                return None
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
            if _feature_source_signature(os.fstat(stream.fileno())) != expected:
                return None
        if _feature_source_signature(path.stat()) != expected:
            return None
        return digest.hexdigest()
    except OSError:
        return None


def _write_feature_reuse_receipt(
    path: Path, fields: int, *, validated_contract: bool = False,
    feature_revision: str | None = None,
    source_metadata_sha256: str | None = None,
    source_observation_root: str | None = None,
    source_verified_at_utc: str | None = None,
    preview: dict[str, object] | None = None,
    source_pages: dict[str, list[dict[str, object]]] | None = None,
) -> None:
    """Publish a compact proof only after the complete snapshot is stable."""
    try:
        if not validated_contract:
            def reject_nonfinite(value: str) -> None:
                raise ValueError(f"non-finite feature JSON: {value}")

            payload = json.loads(path.read_bytes(), parse_constant=reject_nonfinite)
            if (
                not isinstance(payload, dict)
                or payload.get("schema_version") != 1
                or payload.get("read_only") is not True
                or payload.get("production_control_possible") is not False
                or not isinstance(payload.get("rows"), list)
                or len(payload["rows"]) != fields
            ):
                return
        signature = _feature_source_signature(path.stat())
        digest = _stable_feature_digest(path, signature)
        if digest is not None:
            revision_binding = _feature_revision_binding(
                signature, digest, fields, feature_revision,
                source_metadata_sha256,
            )
            receipt: dict[str, object] = {
                "schema_version": 3,
                "read_only": True,
                "production_control_possible": False,
                "source_signature": signature,
                "source_sha256": digest,
                "fields": fields,
                "receipt_sha256": _feature_reuse_checksum(signature, digest, fields),
                "feature_revision": feature_revision if revision_binding else None,
                "feature_revision_sha256": revision_binding,
                "source_metadata_sha256": source_metadata_sha256,
            }
            observation_binding = _feature_observation_binding(
                signature, digest, fields, source_observation_root,
            )
            if observation_binding is not None:
                receipt["source_observation_root"] = source_observation_root
                receipt["source_observation_sha256"] = observation_binding
                if source_verified_at_utc is not None:
                    receipt["source_verified_at_utc"] = source_verified_at_utc
            if preview is not None and valid_feature_page_preview(preview, fields=fields):
                receipt["first_page_preview"] = preview
                receipt["first_page_preview_sha256"] = _feature_preview_checksum(
                    digest, preview,
                )
                if source_pages is not None and valid_feature_source_pages(
                    source_pages, fields=fields,
                ):
                    try:
                        pages_path = _feature_source_pages_path(path)
                        _atomic_json(
                            pages_path,
                            {
                                "schema_version": 1,
                                "read_only": True,
                                "production_control_possible": False,
                                "source_signature": signature,
                                "source_sha256": digest,
                                "fields": fields,
                                "pages": source_pages,
                            },
                            compact=True, strict_json=True, sort_keys=False,
                            max_bytes=FEATURE_SOURCE_PAGES_MAX_BYTES,
                        )
                        pages_signature = _feature_source_signature(pages_path.stat())
                        pages_digest = _stable_feature_digest(pages_path, pages_signature)
                        if pages_digest is not None:
                            receipt["source_pages_sha256"] = pages_digest
                    except (OSError, ValueError, UnicodeError, TypeError) as exc:
                        print(json.dumps({
                            "event": "feature_source_pages_projection_failed",
                            "error_type": type(exc).__name__,
                        }), flush=True)
            _atomic_json(_feature_reuse_receipt_path(path), receipt, compact=True)
    except (OSError, ValueError, UnicodeError, TypeError):
        # This is an optional acceleration receipt. The next run will validate
        # and parse the full source rather than weaken the publication gate.
        pass


def _current_feature_snapshot(
    path: Path, *, feature_revision: str | None = None,
    source_metadata_sha256: str | None = None,
    source_observation_root: str | None = None,
    allow_stale_dependencies: bool = False,
) -> int | None:
    """Validate field count; retained generations require an intact prior proof."""

    dependencies = (
        REPO_ROOT / "artifacts/live/data_monitor/record_inventory_cache.json",
        REPO_ROOT / "stockagent/live/data_monitor_inventory.py",
        REPO_ROOT / "stockagent/live/data_monitor_record_store.py",
        REPO_ROOT / "stockagent/live/data_monitor_dashboard.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_receipt.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_pages.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_shards.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_math.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_projection.py",
        REPO_ROOT / "configs/data_sync/packed_datasets.json",
        REPO_ROOT / "data_tw_public/dataset_manifest.json",
        Path(__file__),
    )

    def dependencies_current(snapshot_mtime: int, *, revision_bound: bool) -> bool:
        if allow_stale_dependencies:
            return True
        if not revision_bound:
            from stockagent.live.data_monitor_record_store import cache_file
            cache = dependencies[0]
            if cache.exists() and cache_file(cache).stat().st_mtime_ns > snapshot_mtime:
                return False
        return not any(
            dependency.stat().st_mtime_ns > snapshot_mtime
            for dependency in (dependencies[1:] if revision_bound else dependencies)
            if dependency.exists()
        )

    try:
        signature = _feature_source_signature(path.stat())
        snapshot_mtime = signature[3]
        receipt = json.loads(_feature_reuse_receipt_path(path).read_bytes())
        if source_observation_root is not None:
            observation_binding = _feature_observation_binding(
                signature, receipt.get("source_sha256"), receipt.get("fields"), source_observation_root,
            ) if isinstance(receipt, dict) else None
            if (
                not isinstance(receipt, dict)
                or observation_binding is None
                or receipt.get("source_observation_root") != source_observation_root
                or receipt.get("source_observation_sha256") != observation_binding
            ):
                return None
        revision_bound = (
            isinstance(receipt, dict)
            and isinstance(feature_revision, str)
            and len(feature_revision) == 32
            and receipt.get("feature_revision") == feature_revision
            and (
                source_metadata_sha256 is None
                or receipt.get("source_metadata_sha256") == source_metadata_sha256
            )
            and receipt.get("feature_revision_sha256") == _feature_revision_binding(
                signature, receipt.get("source_sha256"), receipt.get("fields"),
                feature_revision, source_metadata_sha256,
            )
        )
        requires_binding = (
            source_metadata_sha256 is not None
            or (
                isinstance(receipt, dict)
                and isinstance(feature_revision, str)
                and receipt.get("feature_revision") is not None
            )
        )
        if requires_binding and not revision_bound:
            return None
        if not dependencies_current(snapshot_mtime, revision_bound=revision_bound):
            return None
        if (
            isinstance(receipt, dict)
            and receipt.get("schema_version") == 3
            and receipt.get("read_only") is True
            and receipt.get("production_control_possible") is False
            and receipt.get("source_signature") == signature
            and isinstance(receipt.get("fields"), int)
            and not isinstance(receipt["fields"], bool)
            and 0 <= receipt["fields"] <= 10_000_000
            and isinstance(receipt.get("source_sha256"), str)
            and len(receipt["source_sha256"]) == 64
            and receipt.get("receipt_sha256") == _feature_reuse_checksum(
                signature, receipt["source_sha256"], receipt["fields"]
            )
            and _stable_feature_digest(path, signature) == receipt["source_sha256"]
            and dependencies_current(snapshot_mtime, revision_bound=revision_bound)
        ):
            return receipt["fields"]
    except (OSError, ValueError, UnicodeError, TypeError):
        pass
    if allow_stale_dependencies:
        # Deferral may retain a previously validated generation, but must not
        # manufacture a new receipt or update its original generation time.
        return None
    if source_metadata_sha256 is not None or source_observation_root is not None:
        # A full JSON parse proves the file contract, not that its labels were
        # projected from today's public metadata and observed source identities.
        # Rebuild on missing/damaged binding; parsing cannot prove provenance.
        return None
    try:
        signature = _feature_source_signature(path.stat())
        with path.open("rb") as stream:
            if _feature_source_signature(os.fstat(stream.fileno())) != signature:
                return None
            encoded = stream.read()
            if _feature_source_signature(os.fstat(stream.fileno())) != signature:
                return None
        if _feature_source_signature(path.stat()) != signature:
            return None
        if not dependencies_current(signature[3], revision_bound=False):
            return None
        def reject_nonfinite(value: str) -> None:
            raise ValueError(f"non-finite feature JSON: {value}")

        payload = json.loads(encoded, parse_constant=reject_nonfinite)
        if (
            isinstance(payload, dict)
            and payload.get("schema_version") == 1
            and payload.get("read_only") is True
            and payload.get("production_control_possible") is False
            and isinstance(payload.get("rows"), list)
        ):
            fields = len(payload["rows"])
            _write_feature_reuse_receipt(
                path, fields, validated_contract=True,
                feature_revision=feature_revision,
            )
            return fields
    except (OSError, ValueError, UnicodeError):
        pass
    return None


def _publish_feature_inventory_snapshot(
    root: Path, output: Path, *, snapshot: InventorySnapshot,
    public_status: dict[str, object], feature_revision: str | None,
    source_metadata_sha256: str, prefer_shards: bool = True,
    expected_source_observation_root: str | None = None,
    factored: bool = False,
) -> dict[str, object]:
    """Canonical incremental publisher; legacy full export is explicit only."""
    stages: dict[str, float] = {}
    inventory_timing: dict[str, float] = {}
    projection_cache: dict[str, object] = {"state": "full_build"}
    source_verified_at_utc = (
        snapshot.verified_features.verified_at_utc if snapshot.verified_features is not None else None
    )
    result = None
    if prefer_shards:
        from stockagent.live.data_monitor_feature_shards import publish_feature_shards

        started = time.perf_counter()
        try:
            result = publish_feature_shards(
                root, output, snapshot=snapshot, monitor_status=public_status,
                expected_source_observation_root=expected_source_observation_root,
                factored=factored,
            )
            projection_cache = {
                "state": "published", "schema_version": 2 if factored else 1,
                "reused_datasets": result.reused_datasets,
                "rebuilt_datasets": result.rebuilt_datasets,
                "object_recovery": "object_recovery_total" in result.timing_ms,
                "reuse_observation": result.reuse_observation,
            }
            inventory_timing.update(result.timing_ms)
        except SourceRevisionChanged:
            raise
        except (OSError, ValueError, TypeError, UnicodeError, sqlite3.Error) as exc:
            raise FeatureProjectionUnavailable(
                f'incremental projection needs repair: {type(exc).__name__}: {exc}') from exc
        stages["shard_attempt"] = round((time.perf_counter() - started) * 1_000, 3)
    if result is not None:
        fields = result.fields
        source_root = result.source_observation_root
        preview, source_pages = result.preview, result.source_pages
        snapshot.payload = None
        snapshot.selected = None
        snapshot.verified_features = None
        snapshot.previous_payload = None
        snapshot.changed_paths = None
    else:
        started = time.perf_counter()
        raw = build_feature_inventory(root, snapshot=snapshot, timing_ms=inventory_timing)
        require_coherent_feature_source(raw, expected_source_observation_root)
        if source_verified_at_utc is None:
            source_verified_at_utc = datetime.now(UTC).isoformat()
        source_root = raw.get("source_observation_root")
        snapshot.payload = None
        snapshot.selected = None
        snapshot.verified_features = None
        stages["footer_projection"] = round((time.perf_counter() - started) * 1_000, 3)
        started = time.perf_counter()
        public = build_data_monitor_feature_inventory(root, monitor_status=public_status, inventory=raw)
        del raw
        stages["public_projection"] = round((time.perf_counter() - started) * 1_000, 3)
        if (
            public.get("schema_version") != 1 or public.get("read_only") is not True
            or public.get("production_control_possible") is not False
            or not isinstance(public.get("rows"), list)
        ):
            raise ValueError("data-monitor feature projection violates public contract")
        started = time.perf_counter()
        preview, source_pages = feature_page_projections(public)
        stages["preview"] = round((time.perf_counter() - started) * 1_000, 3)
        started = time.perf_counter()
        _atomic_json(output, public, compact=True, strict_json=True, sort_keys=False)
        fields = len(public["rows"])
        stages["atomic_write"] = round((time.perf_counter() - started) * 1_000, 3)
        del public
    started = time.perf_counter()
    _write_feature_reuse_receipt(
        output, fields, validated_contract=True, feature_revision=feature_revision,
        source_metadata_sha256=source_metadata_sha256, source_observation_root=source_root,
        source_verified_at_utc=source_verified_at_utc,
        preview=preview, source_pages=source_pages,
    )
    stages["receipt"] = round((time.perf_counter() - started) * 1_000, 3)
    return {"fields": fields, "source_observation_root": source_root,
            "source_verified_at_utc": source_verified_at_utc, "stages_ms": stages,
            "inventory_timing_ms": inventory_timing, "projection_cache": projection_cache}


def publish_feature_inventory_snapshot(
    root: Path, output: Path, *, snapshot: InventorySnapshot,
    public_status: dict[str, object], feature_revision: str | None,
    source_metadata_sha256: str, prefer_shards: bool = True,
    expected_source_observation_root: str | None = None,
    factored: bool = False,
) -> dict[str, object]:
    """Serialize source+receipt publication, not HTTP visitors or providers.

    Another local publisher must not replace JSON between our rename and
    receipt digest/binding. Both cache and full fallback share this one lock.
    Kernel lock ownership ends on process death; no stale PID lock survives.
    """
    output.parent.mkdir(parents=True, exist_ok=True)
    lock_path = output.with_name(f".{output.name}.publication.lock")
    descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "a+b") as handle:
        source_stat = os.fstat(handle.fileno())
        import stat
        if (
            not stat.S_ISREG(source_stat.st_mode) or source_stat.st_uid != os.geteuid()
            or source_stat.st_mode & 0o022 or source_stat.st_nlink != 1
        ):
            raise ValueError("untrusted feature publication lock")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            return _publish_feature_inventory_snapshot(
                root, output, snapshot=snapshot, public_status=public_status,
                feature_revision=feature_revision, source_metadata_sha256=source_metadata_sha256,
                prefer_shards=prefer_shards,
                expected_source_observation_root=expected_source_observation_root,
                factored=factored,
            )
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _catalog_snapshot(public_status_output, *, name, builder, observed, audit_seconds, timing_sink=None, **kwargs):
    cache_path = public_status_output.with_name(name + "_inventory_cache.json")
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(cache_path.with_suffix(".lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "a+b") as handle:
        # Both maintenance and normal publication use the same cache owner.
        # Serialize the read/build/write transaction so neither loses progress.
        lock_started = time.perf_counter()
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        locked_at = time.perf_counter()
        if timing_sink is not None:
            timing_sink["lock_wait"] = round((locked_at - lock_started) * 1000, 3)
        sql_cache = name == "bar" and os.environ.get("STOCKAGENT_BAR_CACHE_FORMAT") == "sqlite_v1"
        if name == "bar" and not sql_cache and cache_path.exists():
            from stockagent.live.incremental_kv_cache import FORMAT
            with cache_path.open("rb") as stream:
                sql_cache = FORMAT.encode() in stream.read(160)
        if sql_cache:
            from stockagent.live.incremental_kv_cache import IncrementalCache
            with IncrementalCache(cache_path, ("sources", "dates", "date_groups", "date_chunks")) as cache:
                previous = cache.read()
                cache_read_at = time.perf_counter()
                queue_acks=[]
                inventory, current = builder(REPO_ROOT, previous=previous, now=observed,
                                             audit_seconds=audit_seconds,queue_acks=queue_acks, **kwargs)
                built_at = time.perf_counter()
                cache.publish(current)
                published_at = time.perf_counter()
                if queue_acks:
                    from stockagent.live.source_event_index import SourceFrame
                    endpoint=os.environ.get('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET')
                    results={}
                    for ack in queue_acks:
                        try:
                            results[ack['owner']]=SourceFrame.request(REPO_ROOT,endpoint,{'op':'finmind_ack',**ack})['ack']
                        except (OSError,ValueError,KeyError) as error:results[ack['owner']]={'state':'retained','reason':str(error)}
                    inventory['collection']['finmind_queue_ack']=results
                if timing_sink is not None:
                    timing_sink.update(
                        cache_read=round((cache_read_at - locked_at) * 1000, 3),
                        build=round((built_at - cache_read_at) * 1000, 3),
                        compare_and_publish=round((published_at - built_at) * 1000, 3),
                        queue_ack=round((time.perf_counter() - published_at) * 1000, 3),
                    )
                return inventory
        try:
            previous = private_json.loads(cache_path.read_bytes())
            if not isinstance(previous, dict):
                previous = {}
        except (OSError, ValueError):
            previous = {}
        cache_read_at = time.perf_counter()
        inventory, current = builder(REPO_ROOT, previous=previous, now=observed,
                                     audit_seconds=audit_seconds, **kwargs)
        built_at = time.perf_counter()
        if current != previous:
            _atomic_json(cache_path, current, compact=True, private_compact=name == "bar")
        if timing_sink is not None:
            timing_sink.update(cache_read=round((cache_read_at - locked_at) * 1000, 3),
                               build=round((built_at - cache_read_at) * 1000, 3),
                               compare_and_publish=round((time.perf_counter() - built_at) * 1000, 3))
        return inventory


def _tick_inventory_snapshot(public_status_output, *, observed, audit_seconds, timing_sink=None):
    return _catalog_snapshot(public_status_output, name="tick", builder=build_tick_inventory,
                             observed=observed, audit_seconds=audit_seconds, timing_sink=timing_sink)


def _overlap_inventory_reads(observed, *, retained, settings):
    """Only an explicitly enabled, bounded experiment may overlap real reads."""
    if retained or settings.get("STOCKAGENT_MONITOR_AUX_READS") != "overlap_v1":
        return False
    try:
        start = datetime.fromisoformat(settings["STOCKAGENT_MONITOR_AUX_FROM"])
        end = datetime.fromisoformat(settings["STOCKAGENT_MONITOR_AUX_UNTIL"])
        return start <= observed < end and 0 < (end - start).total_seconds() <= 3600
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _public_inventory_inputs(shioaji, tick, bar, *, overlap):
    """The authenticated bar frame stays on its owner; other readers own separate caches."""
    def timed(read):
        started = time.perf_counter()
        value = read()
        return value, round((time.perf_counter() - started) * 1000, 3)
    if not overlap:
        return timed(shioaji), timed(tick), timed(bar)
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="monitor-local-read") as pool:
        shioaji_result = pool.submit(timed, shioaji)
        tick_result = pool.submit(timed, tick)
        bar_result = timed(bar)
        return shioaji_result.result(), tick_result.result(), bar_result


def _bar_dates_committed(inventory):
    """Do not prune auxiliary source history needed by a rolled-back provider."""
    collection = inventory.get("collection", {}) if isinstance(inventory, dict) else {}
    if "finmind_events" not in collection:
        return True  # The legacy bar path does not consume these auxiliary scopes.
    providers = collection["finmind_events"]
    return all(providers.get(owner, {}).get("state") == "incremental"
               for owner in ("sponsor", "complement"))


def _rejected_observer_context(database):
    """Advisory state immediately after a failed read, never a fresh source proof."""
    from contextlib import closing
    try:
        with closing(sqlite3.connect(database.absolute().as_uri()+"?mode=ro",uri=True,timeout=.1)) as conn:
            row=conn.execute("SELECT body,sha256 FROM source_head WHERE id=1").fetchone()
        if not row or not isinstance(row[0],bytes) or len(row[0])>32*1024 or hashlib.sha256(row[0]).hexdigest()!=row[1]:
            return {"state":"unverified","fresh":False}
        value=private_json.loads(row[0])
        reason=value.get("reason")
        known={None,"enrolling","source opened during process qualification; retry barrier",
               "source changed during identity validation","observer stopped; kernel queue continuity lost",
               "source shared writable mapping requires a new canonical artifact identity"}
        return {"state":"head_observed_after_rejection","fresh":False,"seen_at_ns":time.time_ns(),
                "epoch":value["epoch"],"head_marked_valid":value.get("valid") is True,
                "reason":reason if reason in known else "other rejection"}
    except (OSError,sqlite3.Error,ValueError,TypeError,KeyError):
        return {"state":"unverified","fresh":False}


def _retain_registered_sources(current, previous, *, state):
    old_progress = previous.get("record_inventory_progress") or {}
    last_verified = old_progress.get("last_verified_snapshot_at_utc")
    if not last_verified and not str(old_progress.get("state") or "").startswith("retained_"):
        last_verified = previous.get("generated_at_utc")
    missing = 0
    if state == "retained_observer_unavailable" and last_verified:
        previous_ids = {row["id"] for row in previous.get("sources", []) if isinstance(row, dict) and row.get("id")}
        current_ids = {row["id"] for row in current.get("sources", []) if isinstance(row, dict) and row.get("id")}
        missing = len(previous_ids - current_ids)
        if missing:
            # A partial boot projection cannot retire registered rows. Keep
            # the coherent old generation and its clock until we can read the
            # authoritative registry again. Service clocks are published separately.
            current = {**previous, "bar_inventory": current.get("bar_inventory")}
    current["record_inventory_progress"] = {
        **(current.get("record_inventory_progress") or {}),
        "state": state,
        "last_verified_snapshot_at_utc": last_verified,
    }
    if missing:
        current["record_inventory_progress"]["registry_missing_from_attempt"] = missing
    return current


def _bar_publication_evidence(inventory, frame, *, retained_state=None):
    """An updated outer status timestamp never refreshes a retained census."""
    collection = (inventory or {}).get("collection", {})
    if retained_state is not None:
        state = retained_state
    elif not _bar_dates_committed(inventory) or collection.get("source_errors", 0):
        state = "partial_source"
    else:
        state = "verified" if frame is not None else "unfenced"
    return {
        "state": state,
        "fresh": state == "verified",
        "catalog_observed_at_utc": (inventory or {}).get("observed_at_utc"),
        "catalog_revision": (inventory or {}).get("revision"),
        "source_epoch": frame.head["epoch"] if frame is not None else None,
        "source_sequence": frame.head["sequence"] if frame is not None else None,
        "source_observed_at_ns": frame.head["observed_at_ns"] if frame is not None else None,
        "minute_source_counters": collection.get("finmind_events", {}),
        "date_column_reads": collection.get("date_column_reads"),
        "source_errors": collection.get("source_errors"),
    }


def _sample_refresh_owners(output: Path, observed: datetime) -> dict:
    # The background producer can wait longer than a browser request. A recent
    # original owner sample can bridge one slow minute without renewing its clock.
    services = _refresh_service_states(snapshot_path=output, now=observed, systemd_timeout=10.0)
    sources = {state.get("evidence_source") for state in services.values()}
    if "systemd_live" in sources:
        _atomic_json(output, {"schema_version": 1, "generated_at_utc": observed.isoformat(), "services": services})
    elif "systemd_snapshot" not in sources:
        return {}
    return services


def main() -> int:
    started = time.perf_counter()
    cpu_started = time.process_time()
    args = parse_args()
    output = args.output if args.output.is_absolute() else REPO_ROOT / args.output
    public_status_output = (
        args.public_status_output
        if args.public_status_output.is_absolute()
        else REPO_ROOT / args.public_status_output
    )
    feature_inventory_output = (
        args.feature_inventory_output
        if args.feature_inventory_output.is_absolute()
        else REPO_ROOT / args.feature_inventory_output
    )
    observed = datetime.now(UTC)
    if getattr(args, "tick_audit_only", False):
        inventory = _tick_inventory_snapshot(public_status_output, observed=observed,
                                              audit_seconds=args.tick_audit_seconds)
        print(json.dumps({"tick_audit": inventory["collection"], "revision": inventory["revision"],
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0 if inventory["collection"]["source_errors"] == 0 else 1
    if getattr(args, "bar_audit_only", False):
        # Maintenance only advances private date evidence. The canonical
        # publisher supplies fresh record counts; do not rebuild its 184 MB
        # inventory merely to discard this audit's public projection.
        record_inventory = {"datasets": {}}
        audit_snapshot = None
        socket_path = os.environ.get("STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET")
        if socket_path:
            from stockagent.live.source_event_index import SourceFrame
            audit_snapshot = InventorySnapshot(REPO_ROOT)
            audit_snapshot.source_frame = SourceFrame.live(REPO_ROOT, socket_path)
            audit_snapshot.selected = audit_snapshot.source_frame.selected
        inventory = _catalog_snapshot(public_status_output, name="bar", builder=build_bar_inventory,
            observed=observed, audit_seconds=args.bar_audit_seconds, record_inventory=record_inventory,
            inventory_snapshot=audit_snapshot, advance_date_groups=False)
        if audit_snapshot is not None:
            audit_snapshot.source_frame.close()
        print(json.dumps({"bar_audit": inventory["collection"], "revision": inventory["revision"],
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0 if inventory["collection"]["source_errors"] == 0 else 1
    services = _sample_refresh_owners(output, observed)
    if not services:
        print("[data-refresh-status] systemd properties unavailable", file=sys.stderr)
        return 1
    services_elapsed = time.perf_counter() - started
    inventory_snapshot = InventorySnapshot(REPO_ROOT)
    from stockagent.data.partitioned_parquet import ParquetSourceReferenceChanged
    from stockagent.live.source_event_index import SourceProofUnavailable
    retained = None
    retained_state = None
    retained_reason = None
    rejection_context = None
    try:
        record_inventory = build_record_inventory(
            REPO_ROOT, refresh=True, snapshot=inventory_snapshot, incremental_store=True,
            incremental_metadata=True, incremental_stats=True, incremental_schemas=True,
            incremental_headers=os.environ.get('STOCKAGENT_MONITOR_RECORD_EVENTS')=='1',
            capture_features=True, observer_deadline_seconds=20.0, max_footer_refresh_seconds=8.0,
        )
    except (SourceProofUnavailable, ParquetSourceReferenceChanged) as error:
        # A committed working head can advance while the broad inventory runs.
        # Keep its last verified counts and publish independent owner receipts.
        # The early return leaves the raced observer frame unacknowledged.
        retained_state = ("retained_source_head_advanced" if isinstance(error, ParquetSourceReferenceChanged)
                          else "retained_observer_unavailable")
        retained_reason = str(error)[:240]
        if retained_state=="retained_observer_unavailable":
            rejection_context=_rejected_observer_context(REPO_ROOT/"artifacts/live/data_monitor/source_events.sqlite3")
        if inventory_snapshot.source_frame is not None:
            inventory_snapshot.source_frame.close()
        inventory_snapshot = InventorySnapshot(REPO_ROOT)
        try:
            retained = private_json.loads(public_status_output.read_bytes())
        except (OSError, ValueError):
            retained = {}
        if not isinstance(retained, dict):
            retained = {}
        previous_inventory = retained.get("record_inventory_progress") or {}
        record_inventory = {
            "datasets": {
                row["id"].removeprefix("inventory:"): row["record_stats"]
                for row in retained.get("sources", [])
                if isinstance(row, dict) and row.get("id", "").startswith("inventory:")
                and isinstance(row.get("record_stats"), dict)
            },
            "cached_files": previous_inventory.get("cached_files", 0),
            "refreshed_files": 0,
        }
    inventory_elapsed = time.perf_counter() - started - services_elapsed
    public_status_timing_ms: dict[str, float] = {}
    shioaji_timing_ms: dict[str, float] = {}
    tick_timing_ms: dict[str, float] = {}
    bar_timing_ms: dict[str, float] = {}
    overlap = _overlap_inventory_reads(observed, retained=retained is not None, settings=os.environ)
    aux_started = time.perf_counter()
    (
        (shioaji_status, public_status_timing_ms["shioaji_build"]),
        (tick_inventory, public_status_timing_ms["tick_inventory"]),
        (bar_inventory, public_status_timing_ms["bar_inventory"]),
    ) = _public_inventory_inputs(
        lambda: build_shioaji_public_status(REPO_ROOT, now=observed, timing_ms=shioaji_timing_ms),
        lambda: retained.get("tick_inventory") if retained is not None else _tick_inventory_snapshot(
            public_status_output, observed=observed, audit_seconds=getattr(args, "tick_audit_seconds", 2.),
            timing_sink=tick_timing_ms),
        lambda: retained.get("bar_inventory") if retained is not None else _catalog_snapshot(
            public_status_output, name="bar", builder=build_bar_inventory, observed=datetime.now(UTC),
            audit_seconds=getattr(args, "bar_audit_seconds", 2.),record_inventory=record_inventory,
            inventory_snapshot=inventory_snapshot, timing_sink=bar_timing_ms), overlap=overlap,
    )
    public_status_timing_ms["independent_reads_wall"] = round((time.perf_counter() - aux_started) * 1000, 3)
    public_status_timing_ms.update({
        f"shioaji.{key}": value for key, value in shioaji_timing_ms.items()
    })
    public_status_timing_ms.update({f"tick.{key}": value for key, value in tick_timing_ms.items()})
    public_status_timing_ms.update({f"bar.{key}": value for key, value in bar_timing_ms.items()})
    bar_evidence = _bar_publication_evidence(bar_inventory, inventory_snapshot.source_frame,
                                             retained_state=retained_state)
    if isinstance(bar_inventory, dict):
        bar_inventory = {
            **bar_inventory, "collection": {
                **bar_inventory.get("collection", {}),
                "freshness": {name: bar_evidence[name] for name in
                              ("state", "fresh", "catalog_observed_at_utc",
                               "source_sequence", "source_observed_at_ns")},
            },
        }
    from stockagent.live.taifex_snapshot_cache import prime as prime_taifex_snapshots
    prime_taifex_snapshots(REPO_ROOT)
    public_status = build_data_monitor_public_status(
        REPO_ROOT,
        # The file census can take minutes while provider receipts keep
        # advancing. Estimate acquisition from the projection clock.
        now=datetime.now(UTC),
        refresh_services=services,
        shioaji_status=shioaji_status,
        record_inventory=record_inventory,
        tick_inventory=tick_inventory,
        bar_inventory=bar_inventory,
        tej_catalog_snapshot=public_status_output.with_name("tej_catalog_snapshot.json"),
        finlab_receipts=inventory_snapshot.finlab_receipts,
        timing_ms=public_status_timing_ms,
    )
    if retained is not None:
        public_status = _retain_registered_sources(public_status, retained, state=retained_state)
    # This snapshot is rebuilt and read every 30 seconds.  Compact encoding
    # lowers both atomic-write traffic and the request-path read without
    # changing any public fields; the small service-state receipt remains
    # indented for operator inspection.
    _atomic_json(public_status_output, public_status, compact=True)
    # Stamp the actual owner return, not the later service-trend journal line.
    publication_clocks = {"contract":"data_monitor_atomic_publication_v1",
                          "public_status_replaced_ns":time.time_ns(),
                          "public_summary_replaced_ns":None,"source_ack_completed_ns":None}
    try:
        if (
            shioaji_status.get("read_only") is not True
            or shioaji_status.get("simulation_only") is not True
            or shioaji_status.get("production_order_possible") is not False
        ):
            raise ValueError("Shioaji status violates read-only public contract")
        _atomic_json(
            public_status_output.with_name("shioaji_status.json"),
            shioaji_status, compact=True, strict_json=True,
        )
    except (OSError, ValueError) as exc:
        # The gateway retains its bounded direct-read fallback if projection
        # publication fails. Do not turn this optional projection into a
        # false claim that the source acquisition itself failed.
        print(json.dumps({
            "event": "shioaji_status_projection_failed",
            "error": type(exc).__name__,
        }), flush=True)
    try:
        _write_public_summary_snapshot(public_status_output, public_status)
        publication_clocks["public_summary_replaced_ns"]=time.time_ns()
    except (OSError, ValueError) as exc:
        # The full status remains authoritative. The gateway falls back to it
        # if this optional latency projection is missing or mismatched.
        print(json.dumps({
            "event": "data_monitor_summary_projection_failed",
            "error": type(exc).__name__,
        }), flush=True)
    public_elapsed = time.perf_counter() - started - services_elapsed
    if retained is not None:
        print(json.dumps({"event": "provider_progress_refreshed_inventory_retained",
                          "public_aux_read_policy":"retained_inventory_serial",
                          "publication_clocks":publication_clocks,
                          "inventory_state": retained_state,
                          "registry_missing_from_attempt": public_status["record_inventory_progress"].get(
                              "registry_missing_from_attempt", 0),
                          "source_barrier_diagnostic":rejection_context,
                          "reason": retained_reason,
                          "observed_at_utc": observed.isoformat(),
                          "bar_publication": bar_evidence,
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0
    feature_revision = record_inventory.get("feature_revision")
    source_metadata_sha256 = feature_source_metadata_sha256(
        public_status, record_inventory["datasets"],
    )
    feature_stage_started = time.perf_counter()
    inventory_source_root = record_inventory.get("source_observation_root")
    factored_features = os.environ.get('STOCKAGENT_FEATURE_PUBLICATION_FORMAT') == 'sqlite_v2'
    feature_count = _current_feature_snapshot(
        feature_inventory_output, feature_revision=feature_revision,
        source_metadata_sha256=source_metadata_sha256,
        source_observation_root=inventory_source_root,
    ) if (
        isinstance(inventory_source_root, str)
        and record_inventory.get("source_observation_matches_cache") is True
    ) else None
    feature_stages_ms = {
        "reuse_check": round((time.perf_counter() - feature_stage_started) * 1_000, 3),
    }
    if feature_count is not None and factored_features:
        from stockagent.live.data_monitor_feature_projection import load_feature_projection
        try:
            index = load_feature_projection(feature_inventory_output)
            if index is None:
                feature_count = None  # Explicit one-time format adoption.
            else:
                with index._view():
                    pass
        except (OSError, ValueError, sqlite3.Error):
            feature_count = None
    feature_reused = feature_count is not None
    feature_verified_during_record = inventory_snapshot.verified_features is not None
    feature_verified_at_utc = None
    feature_source_root = inventory_source_root if feature_reused else None
    feature_inventory_timing_ms: dict[str, float] = {}
    feature_projection_cache: dict[str, object] = {"state": "whole_snapshot_reused"}
    if feature_count is None:
        try:
            if (
                not isinstance(inventory_source_root, str)
                or record_inventory.get("source_observation_matches_cache") is not True
            ):
                raise SourceRevisionChanged("record inventory contains unrefreshed source identities")
            publication = publish_feature_inventory_snapshot(
                REPO_ROOT, feature_inventory_output, snapshot=inventory_snapshot,
                public_status=public_status, feature_revision=feature_revision,
                source_metadata_sha256=source_metadata_sha256,
                expected_source_observation_root=inventory_source_root,
                factored=factored_features,
            )
        except (SourceRevisionChanged, FeatureProjectionUnavailable) as exc:
            # Keep the last independently validated projection. The next
            # supervised cycle refreshes changed footers; HTTP readers retain
            # that projection's actual generation time rather than a new stamp.
            feature_count = _current_feature_snapshot(
                feature_inventory_output, allow_stale_dependencies=True,
            )
            feature_projection_cache = {
                "state": "deferred_projection_repair" if isinstance(exc, FeatureProjectionUnavailable) else "deferred_source_revision",
                "reason": str(exc),
            }
        else:
            feature_count = publication["fields"]
            feature_source_root = publication["source_observation_root"]
            feature_verified_at_utc = publication["source_verified_at_utc"]
            feature_stages_ms.update(publication["stages_ms"])
            feature_inventory_timing_ms.update(publication["inventory_timing_ms"])
            feature_projection_cache = publication["projection_cache"]
    feature_elapsed = time.perf_counter() - started - services_elapsed - public_elapsed
    source_ack_started = time.perf_counter()
    source_event_consumers = None
    if inventory_snapshot.source_frame is not None:
        dates_committed = _bar_dates_committed(bar_inventory)
        names = ['dates'] if dates_committed else []
        if record_inventory.get('source_observation_matches_cache') is True:
            names.append('record')
        if feature_projection_cache.get('reuse_observation', {}).get('source_events_consumed') is True:
            names.append('features')
        try:
            from stockagent.live.source_event_consumers import acknowledge
            source_event_consumers = (acknowledge(inventory_snapshot.source_frame, names)
                                      if names else {'state': 'retained', 'consumers': []})
            if not dates_committed:
                source_event_consumers["dates_ack_deferred"] = "provider_projection_not_committed"
        except (OSError, ValueError, sqlite3.Error) as error:
            source_event_consumers = {'state': 'retained', 'reason': str(error)}
    source_ack_elapsed = time.perf_counter() - source_ack_started
    if isinstance(source_event_consumers,dict) and source_event_consumers.get("state")=="acknowledged":
        publication_clocks["source_ack_completed_ns"]=time.time_ns()
    # Reuse this supervised, every-30-second worker instead of installing one
    # more polling daemon. The tracker checks its durable due time before doing
    # any systemd query, and measurement failure cannot invalidate data status.
    sample_lines = []
    try:
        from scripts.track_service_runtime_trends import (
            runtime_sample_journal_lines, sample_service_runtime,
        )

        sample = sample_service_runtime(
            REPO_ROOT / "artifacts/live/data_monitor/all_service_runtime_baseline.json"
        )
        if sample is not None:
            sample_lines = runtime_sample_journal_lines(sample)
    except Exception as exc:
        print(
            json.dumps({
                "event": "all_service_runtime_sample_failed",
                "error_type": type(exc).__name__,
            }),
            flush=True,
        )
    trend_elapsed = time.perf_counter() - started - services_elapsed - public_elapsed - feature_elapsed - source_ack_elapsed
    total_elapsed = time.perf_counter() - started
    # Journal persistence/rotation owns retention; no new unbounded log store.
    # These stages are disjoint. public_s below retains its older inclusive
    # meaning for existing operators, while this receipt supports comparisons.
    print(json.dumps({
        "event": "data_monitor_timing", "schema_version": 1,
        "publication_clocks":publication_clocks,
        "observed_at_utc": observed.isoformat(),
        "bar_publication": bar_evidence,
        "source_observer_transport": getattr(inventory_snapshot.source_frame, "transport_metrics", None),
        "dependency_import_observation": _SHARED_IMPORT_OBSERVATION,
        "total_ms": round(total_elapsed * 1_000, 3),
        "cpu_ms": round((time.process_time() - cpu_started) * 1_000, 3),
        "cpu_clock": "process_time_excludes_subprocesses",
        "stages_ms": {
            "services": round(services_elapsed * 1_000, 3),
            "inventory": round(inventory_elapsed * 1_000, 3),
            "public_projection": round((public_elapsed - inventory_elapsed) * 1_000, 3),
            "feature_projection": round(feature_elapsed * 1_000, 3),
            "source_event_ack": round(source_ack_elapsed * 1_000, 3),
            "service_trend": round(trend_elapsed * 1_000, 3),
        },
        "inventory_stages_ms": record_inventory.get("timing_ms", {}),
        "inventory_cache_encoding": record_inventory.get("cache_encoding_observation"),
        "inventory_cache_payload_reused": record_inventory.get("cache_payload_reused"),
        "inventory_mapping_validation_types": record_inventory.get("mapping_validation_types"),
        "inventory_source_observation_root": record_inventory.get("source_observation_root"),
        "inventory_feature_revision": record_inventory.get("feature_revision"),
        "inventory_fast_index_hit": bool(record_inventory.get("fast_index_hit")),
        "inventory_preflight": record_inventory.get("preflight_observation"),
        "public_projection_stages_ms": public_status_timing_ms,
        "public_aux_read_policy":"overlap_v1" if overlap else "serial",
        "finlab_receipt_projection": ({"qualified_entries":len(inventory_snapshot.finlab_receipts.entries),
            "reused":inventory_snapshot.finlab_receipts.hits,"source_reads_required":inventory_snapshot.finlab_receipts.misses}
            if inventory_snapshot.finlab_receipts is not None else None),
        "feature_inventory_stages_ms": feature_inventory_timing_ms,
        "feature_stages_ms": feature_stages_ms,
        "feature_reused": feature_reused,
        "feature_projection_cache": feature_projection_cache,
        "source_event_consumers": source_event_consumers,
        "feature_source_observation": {
            "schema_version": 1,
            "matches_record": isinstance(inventory_source_root, str)
                and feature_source_root == inventory_source_root,
            "inventory_matches_cache": record_inventory.get("source_observation_matches_cache") is True,
            "verified_during_record": feature_verified_during_record,
            "verified_at_utc": feature_verified_at_utc,
        },
        "sources": len(public_status.get("sources") or ()),
        "features": feature_count,
        "cached_files": record_inventory["cached_files"],
        "refreshed_files": record_inventory["refreshed_files"],
        "changed_dataset_ids": record_inventory.get("changed_dataset_ids"),
        "identity_rechecked_files": record_inventory["identity_rechecked_files"],
        "identity_unbound_files": record_inventory["identity_unbound_files"],
    }, separators=(",", ":")), flush=True)
    print(
        f"[data-refresh-status] services={len(services)} output={output} "
        f"public_status={public_status_output} "
        f"sources={len(public_status.get('sources') or ())}",
        f"features={feature_count}",
        f"elapsed_s={total_elapsed:.3f} services_s={services_elapsed:.3f} "
        f"public_s={public_elapsed:.3f} "
        f"inventory_s={inventory_elapsed:.3f} "
        f"feature_s={feature_elapsed:.3f} trend_s={trend_elapsed:.3f}",
        flush=True,
    )
    for line in sample_lines:
        print(line, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
