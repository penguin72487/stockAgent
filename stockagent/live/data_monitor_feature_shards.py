"""Replaceable owner projections with transactional incremental field math.

Fresh canonical source observations bind reuse; cache adjacency and identical
path membership are not mathematical requirements. Public v1 export remains
available while readers migrate to factored publication.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import stat
import time
from typing import Any, Mapping
from uuid import uuid4

from downloader.artifact_io import atomic_write_bytes, durable_replace
from stockagent import private_json
from stockagent.live import data_monitor_dashboard as dashboard
from stockagent.live import data_monitor_inventory as inventory
from stockagent.live.data_monitor_feature_math import FeatureMathStore, MATH_ABI
from stockagent.live.dashboard_updates import metadata_signature
from stockagent.live.data_monitor_feature_pages import (
    FEATURE_PREVIEW_LIMIT, FEATURE_SOURCE_PAGE_MAX_ROWS,
    feature_page_projections, valid_feature_page_preview, valid_feature_source_pages,
)


SHARD_VERSION = 1
MAX_CACHE_BYTES = 256 * 1024 * 1024
MAX_MANIFEST_BYTES = 2 * 1024 * 1024
OBJECT_NAME = re.compile(r"^[0-9a-f]{64}\.(?:rows|preview)$")
MARKER = b'{"format":"data-monitor-projection-shards-v1","source_data":false}\n'

try:
    import msgspec as _native
except ImportError:
    _native = None

if _native is not None:
    class _CountRow(_native.Struct, gc=False):
        dataset_id: str
        field: str
        non_null_known_files: int
        verified_partial_non_null: int | None

    _count_decoder = _native.json.Decoder(type=list[_CountRow])


def _count_rows(body):
    """Read only scalar math inputs from a fully SHA-checked prior object."""
    if _native is not None:
        try:
            values = _count_decoder.decode(b'[' + body + b']')
            return ((row.dataset_id, row.field, row.non_null_known_files,
                     row.verified_partial_non_null) for row in values)
        except (ValueError, TypeError, OverflowError):
            pass  # Legacy/unbounded integers retain the general Python decoder.
    values = private_json.loads(b'[' + body + b']')
    return ((row.get('dataset_id'), row.get('field'), row.get('non_null_known_files'),
             row.get('verified_partial_non_null')) for row in values)


def _feature_count_delta(store, dataset, snapshot, previous, old):
    before = snapshot.previous_payload
    if (not isinstance(old, dict) or not isinstance(before, inventory._RUNTIME_MAPPING_TYPES)
            or before.get('source_observation_matches_cache') is not True
            or previous.get('source_observation_root') != before.get('source_observation_root')
            or previous.get('verified_summary', {}).get('source_observation_matches_cache') is not True
            or snapshot.changed_paths is None or snapshot.verified_features is None):
        return None
    paths = snapshot.selected.get(dataset.dataset_id) if snapshot.selected is not None else None
    if paths is None:
        return None
    # Object integrity and the original cache/ABI/source binding precede reuse.
    # Final types, bounds, row totals and every public row remain fresh.
    try:
        return inventory.feature_non_null_delta(dataset, paths, snapshot, _count_rows(store.read_object(old)))
    except (KeyError, TypeError, ValueError):
        return None


class ProjectionObjectError(ValueError):
    """A known cache object needs reconstruction, not source repair."""

    def __init__(self, message, *, dataset_id=None):
        super().__init__(message)
        self.dataset_id = dataset_id


class FeatureProjectionUnavailable(RuntimeError):
    """Keep the previous public generation; never silently compute everything."""


class _UnchangedScan:
    """Reuse witnessed footer facts after a new complete identity probe.

    Only the no-change quick-index generation and an exactly bound projection
    manifest qualify. Label changes, missing objects, changed membership,
    source mutation or generation drift retain the complete canonical reader.
    """
    def __init__(self, selected, items, summary):
        self.selected, self.items, self.raw_summary = selected, items, summary
        self.finished = False

    def __iter__(self):
        for owner, paths in self.selected.items():
            old = self.items[owner]
            bounds = old.get('bounds') or [old.get('first'),old.get('last'),old.get('bounds_state','unavailable')]
            yield inventory.FeatureDataset(owner, len(paths), old['valid_files'],
                old['source_observation_root'], {}, {}, dict(zip(('first','last','bounds_state'),bounds)))
        self.finished = True

    def summary(self, *, datasets_with_schema):
        if not self.finished:
            raise ValueError('cannot publish an incomplete feature inventory scan')
        return {**self.raw_summary, 'datasets_with_schema': datasets_with_schema}


def _unchanged_scan(root, snapshot, previous, source_rows, timing_ms):
    proof = snapshot.unchanged_selection
    selected = snapshot.selected
    if (type(proof) is not dict or selected is None or snapshot.changed_dataset_ids != frozenset()
            or snapshot.previous_cache_signature != snapshot.cache_signature
            or previous.get('cache_signature') != snapshot.cache_signature
            or previous.get('feature_revision') != proof.get('feature_revision')
            or previous.get('source_observation_root') != proof.get('source_observation_root')):
        return None
    items, summary = previous.get('datasets'), previous.get('verified_summary')
    if (type(items) is not dict or items.keys() != selected.keys() or type(summary) is not dict
            or summary.get('source_observation_matches_cache') is not True
            or summary.get('source_observation_root') != proof.get('source_observation_root')):
        return None
    for owner, paths in selected.items():
        old = items[owner]
        if (type(old) is not dict or old.get('dataset_id') != owner
                or old.get('metadata') != list(dashboard._feature_source_metadata(source_rows, owner))
                or type(old.get('fields')) is not int or not 0 <= old['fields'] <= 10_000_000
                or type(old.get('valid_files')) is not int or not 0 <= old['valid_files'] <= len(paths)
                or old.get('files_total') != len(paths)
                or type(old.get('facts_root')) is not str or len(old['facts_root']) != 64
                or not isinstance(old.get('source_observation_root'), str)
                or len(old['source_observation_root']) != 32):
            return None
    if (summary.get('files_total') != sum(map(len, selected.values()))
            or summary.get('files_with_schema') != sum(item['valid_files'] for item in items.values())
            or summary.get('datasets_total') != sum(bool(paths) for paths in selected.values())):
        return None
    cache_path = root/'artifacts/live/data_monitor/record_inventory_cache.json'
    if inventory._cache_signature(cache_path) != snapshot.cache_signature:
        return None
    started = time.perf_counter()
    # This fresh full probe includes partition member identities. The earlier
    # record probe is not a freshness exemption at feature publication time.
    if (snapshot.source_frame is not None
            and inventory.source_frame_binding(snapshot.source_frame) == proof.get('source_event_frame')):
        fingerprint = proof.get('fingerprint')
    else:
        with inventory._partition_snapshot_scope():
            fingerprint = inventory._selection_fingerprint(selected)
    timing_ms['verify_file_signatures'] = (time.perf_counter()-started)*1_000
    if (fingerprint is None or fingerprint != proof.get('fingerprint')
            or inventory._cache_signature(cache_path) != snapshot.cache_signature):
        return None
    timing_ms['unchanged_generation_proof'] = 1.0
    return _UnchangedScan(selected, items, summary)


def _encode(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      sort_keys=False, allow_nan=False).encode("utf-8")


def projection_abi() -> str:
    digest = hashlib.sha256()
    digest.update(MATH_ABI.encode())
    for function in (inventory.FeatureDataset._render_rows,
                     dashboard.build_data_monitor_feature_inventory, _encode):
        digest.update(inspect.getsource(function).encode())
    return digest.hexdigest()


def _private_stat(path: Path) -> os.stat_result:
    value = path.lstat()
    if not stat.S_ISREG(value.st_mode) or value.st_uid != os.geteuid() or value.st_mode & 0o022:
        raise ValueError("untrusted projection cache file")
    return value


def _read_private(path: Path, *, max_bytes: int) -> bytes:
    before = _private_stat(path)
    if before.st_size > max_bytes:
        raise ValueError("projection cache file exceeds bound")
    with path.open("rb") as stream:
        if metadata_signature(os.fstat(stream.fileno())) != metadata_signature(before):
            raise ValueError("projection cache file moved")
        body = stream.read(max_bytes + 1)
        if metadata_signature(os.fstat(stream.fileno())) != metadata_signature(before):
            raise ValueError("projection cache file changed")
    if metadata_signature(_private_stat(path)) != metadata_signature(before) or len(body) > max_bytes:
        raise ValueError("projection cache file moved")
    return body


def _valid_signature(value: Any) -> bool:
    return isinstance(value, list) and len(value) == 5 and all(type(v) is int for v in value)


@dataclass(frozen=True)
class ShardedFeaturePublication:
    fields: int
    source_observation_root: str
    preview: Mapping[str, Any]
    source_pages: Mapping[str, Any]
    rebuilt_datasets: int
    reused_datasets: int
    timing_ms: Mapping[str, float]
    reuse_observation: Mapping[str, Any]


class ProjectionStore:
    """Two manifests and bounded content objects, scoped to one output file."""

    def __init__(self, output: Path, *, max_bytes: int = MAX_CACHE_BYTES) -> None:
        self.output = Path(output)
        self.root = self.output.with_name(f".{self.output.name}.projection-cache")
        self.objects = self.root / "objects"
        self.max_bytes = max_bytes
        self._used_bytes: int | None = None

    @contextmanager
    def locked(self):
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        for path in (self.root, self.objects):
            path.mkdir(exist_ok=True, mode=0o700)
            value = path.lstat()
            if not stat.S_ISDIR(value.st_mode) or value.st_uid != os.geteuid() or value.st_mode & 0o022:
                raise ValueError("untrusted projection cache directory")
        marker = self.root / "FORMAT"
        if marker.exists():
            if _read_private(marker, max_bytes=1024) != MARKER:
                raise ValueError("unknown projection cache")
        else:
            if any(self.objects.iterdir()):
                raise ValueError("unmarked projection objects")
            atomic_write_bytes(marker, MARKER, durable=True)
        lock = self.root / "writer.lock"
        if lock.exists():
            _private_stat(lock)
        with lock.open("a+b") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def manifest(self, name: str = "current.json") -> Mapping[str, Any] | None:
        try:
            payload = json.loads(_read_private(self.root / name, max_bytes=MAX_MANIFEST_BYTES))
            checksum = payload.pop("sha256")
            if (
                payload.get("schema_version") != SHARD_VERSION
                or payload.get("source_data") is not False
                or payload.get("output") != str(self.output.resolve())
                or not isinstance(payload.get("datasets"), dict)
                or len(payload["datasets"]) > 10_000
                or checksum != hashlib.sha256(_encode(payload)).hexdigest()
            ):
                raise ValueError('invalid projection manifest')
            return payload
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            if name == 'current.json':
                return self.manifest('recovery.json') or self.manifest('previous.json')
            return None

    def prune(self) -> None:
        """Evict only this marked cache's orphaned, regular digest objects.

        No recursion, source paths, receipts, unknown names or shared inodes.
        Readers/writers of these private objects all hold the same writer lock.
        """
        retained: set[str] = set()
        for name in ("current.json", "previous.json", "recovery.json"):
            manifest = self.manifest(name)
            if manifest is None:
                if (self.root / name).exists():
                    return  # damaged metadata is not a deletion inventory
                continue
            for item in manifest["datasets"].values():
                if not isinstance(item, dict):
                    return
                for key, suffix in (("sha256", "rows"), ("preview_sha256", "preview")):
                    value = item.get(key)
                    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
                        return
                    retained.add(f"{value}.{suffix}")
        for path in self.objects.iterdir():
            if not OBJECT_NAME.fullmatch(path.name) or path.name in retained:
                continue
            try:
                before = _private_stat(path)
                if before.st_nlink != 1:
                    continue
                body = _read_private(path, max_bytes=self.max_bytes)
                if hashlib.sha256(body).hexdigest() != path.name.split(".", 1)[0]:
                    continue
                if metadata_signature(_private_stat(path)) == metadata_signature(before):
                    path.unlink()
            except (OSError, ValueError):
                continue

    def put(self, body: bytes, *, suffix: str) -> tuple[str, int]:
        if suffix not in {"rows", "preview"}:
            raise ValueError("unknown projection object type")
        digest = hashlib.sha256(body).hexdigest()
        path = self.objects / f"{digest}.{suffix}"
        old_size = 0
        if path.exists():
            old_size = _private_stat(path).st_size
            if _read_private(path, max_bytes=self.max_bytes) == body:
                return digest, len(body)
        if self._used_bytes is None:
            self._used_bytes = sum(path.lstat().st_size for path in self.objects.iterdir())
        if self._used_bytes - old_size + len(body) > self.max_bytes:
            raise ValueError("projection cache capacity exhausted")
        atomic_write_bytes(path, body, durable=True)
        self._used_bytes += len(body) - old_size
        return digest, len(body)

    def read_object(self, item: Mapping[str, Any], *, preview: bool = False) -> bytes:
        key = "preview_sha256" if preview else "sha256"
        size_key = "preview_bytes" if preview else "bytes"
        digest = item.get(key)
        size = item.get(size_key)
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid projection object digest")
        if type(size) is not int or not 0 <= size <= self.max_bytes:
            raise ValueError("invalid projection object size")
        try:
            body = _read_private(self.objects / f"{digest}.{'preview' if preview else 'rows'}", max_bytes=size)
        except (OSError, ValueError) as exc:
            raise ProjectionObjectError("projection object unavailable", dataset_id=item.get('dataset_id')) from exc
        if len(body) != size or hashlib.sha256(body).hexdigest() != digest:
            raise ProjectionObjectError("corrupt projection object", dataset_id=item.get('dataset_id'))
        return body

    def publish(self, header: Mapping[str, Any], ordered: list[Mapping[str, Any]]) -> None:
        temporary = self.output.with_name(f".{self.output.name}.shards.{uuid4().hex}.tmp")
        self.output.parent.mkdir(parents=True, exist_ok=True)
        try:
            with temporary.open("xb") as stream:
                stream.write(_encode(header)[:-1] + b',"rows":[')
                first = True
                for item in ordered:
                    if not item["fields"]:
                        continue
                    body = self.read_object(item)
                    if not first:
                        stream.write(b",")
                    stream.write(body)
                    first = False
                stream.write(b"]}\n")
            durable_replace(temporary, self.output)
        finally:
            temporary.unlink(missing_ok=True)

    def commit(self, payload: dict[str, Any]) -> None:
        previous = self.manifest()
        if previous is not None:
            previous["sha256"] = hashlib.sha256(_encode(previous)).hexdigest()
            atomic_write_bytes(self.root / "previous.json", _encode(previous), durable=True)
        payload["sha256"] = hashlib.sha256(_encode(payload)).hexdigest()
        body = _encode(payload)
        if len(body) > MAX_MANIFEST_BYTES:
            raise ValueError("projection manifest exceeds bound")
        atomic_write_bytes(self.root / "current.json", body, durable=True)
        # Independent atomic copy protects one torn/deleted metadata file.
        # Older valid copies remain safe because reuse compares fresh roots.
        atomic_write_bytes(self.root / "recovery.json", body, durable=True)


def _publish_feature_shards(
    repo_root: Path, output: Path, *, snapshot: inventory.InventorySnapshot,
    monitor_status: Mapping[str, Any], max_cache_bytes: int = MAX_CACHE_BYTES,
    repair_owners: frozenset[str] = frozenset(),
    expected_source_observation_root: str | None = None,
) -> ShardedFeaturePublication:
    """Verify sources, update owner deltas and atomically publish the result."""
    started = time.perf_counter()
    store = ProjectionStore(output, max_bytes=max_cache_bytes)
    timing_ms: dict[str, float] = {}
    with store.locked(), FeatureMathStore(store.root / 'math.sqlite3') as math:
        abi = projection_abi()
        previous = store.manifest()
        reuse_observation = {
            "manifest_valid": previous is not None,
            "abi_matches": bool(previous and previous.get("abi") == abi),
            "previous_signature_valid": _valid_signature(snapshot.previous_cache_signature),
            "previous_signature_matches": bool(previous and previous.get("cache_signature") == snapshot.previous_cache_signature),
            "delta_known": snapshot.changed_dataset_ids is not None,
            "same_owner_roots": 0,
            "same_owner_metadata": 0,
            "count_delta_datasets": 0,
            "math": {},
        }
        reusable = bool(
            previous and previous.get("abi") == abi
        )
        store.prune()
        source_rows = dashboard._feature_source_rows(monitor_status)
        scan = (_unchanged_scan(repo_root, snapshot, previous, source_rows, timing_ms)
                if reusable and not repair_owners else None)
        if scan is None:
            scan = inventory.FeatureInventoryScan(repo_root, snapshot=snapshot, timing_ms=timing_ms)
        category_order = {name: index for index, name in enumerate(dashboard._MARKET_CATEGORY_LABELS)}
        items: dict[str, dict[str, Any]] = {}
        rebuilt = reused = 0
        for dataset in scan:
            owner = dataset.dataset_id
            metadata = list(dashboard._feature_source_metadata(source_rows, owner))
            prior_owner = previous["datasets"].get(owner) if previous else None
            if isinstance(prior_owner, dict):
                reuse_observation["same_owner_roots"] += prior_owner.get("source_observation_root") == dataset.source_observation_root
                reuse_observation["same_owner_metadata"] += prior_owner.get("metadata") == metadata
            old = previous["datasets"].get(owner) if reusable else None
            proof_started=time.perf_counter()
            prepared = None if isinstance(scan,_UnchangedScan) else math.prepare(dataset)
            timing_ms['feature_input_proofs']=timing_ms.get('feature_input_proofs',0.)+(time.perf_counter()-proof_started)*1000
            facts_root = old['facts_root'] if prepared is None else prepared.facts_root
            bounds = [dataset.dataset_info.get('first'),dataset.dataset_info.get('last'),
                      dataset.dataset_info.get('bounds_state','unavailable')]
            if (
                isinstance(old, dict) and old.get("dataset_id") == owner
                and owner not in repair_owners
                and old.get("source_observation_root") == dataset.source_observation_root
                and old.get("metadata") == metadata
                and old.get("valid_files") == dataset.valid_files
                and old.get("files_total") == dataset.files_total
                and old.get('facts_root') == facts_root and old.get('bounds') == bounds
                and type(old.get("fields")) is int and 0 <= old["fields"] <= 10_000_000
            ):
                items[owner] = old
                reused += 1
                continue
            math_started = time.perf_counter()
            raw_rows, math_evidence = math.rows(dataset,prepared=prepared)
            math_evidence.pop('deleted_fields', None)
            timing_ms['incremental_field_math'] = timing_ms.get('incremental_field_math', 0.) + (time.perf_counter()-math_started)*1000
            reuse_observation['math'][owner] = math_evidence
            reuse_observation["count_delta_datasets"] += math_evidence['state'] == 'incremental'
            raw = {"rows": raw_rows, "datasets_with_schema": bool(raw_rows),
                   "datasets_total": 1, "files_with_schema": dataset.valid_files,
                   "files_total": dataset.files_total, "state": "partial", "basis": ""}
            public = dashboard.build_data_monitor_feature_inventory(
                repo_root, monitor_status=monitor_status, inventory=raw,
            )
            # Use the canonical public validator even on first cache creation.
            feature_page_projections(public)
            # One encoder invocation retains identical JSON member bytes and
            # order without creating an encoder and UTF-8 buffer per field.
            body = _encode(public["rows"])[1:-1]
            digest, size = store.put(body, suffix="rows")
            preview_digest, preview_size = store.put(_encode(public["rows"][:FEATURE_PREVIEW_LIMIT]), suffix="preview")
            items[owner] = {
                "dataset_id": owner, "metadata": metadata, "fields": len(raw_rows),
                "valid_files": dataset.valid_files, "files_total": dataset.files_total,
                "source_observation_root": dataset.source_observation_root,
                'facts_root':facts_root,'bounds':bounds,
                "sha256": digest, "bytes": size,
                "preview_sha256": preview_digest, "preview_bytes": preview_size,
            }
            rebuilt += 1
        ordered = sorted(items.values(), key=lambda item: (
            category_order.get(item["metadata"][2], 99),
            str(item["metadata"][1]), str(item["metadata"][0]), item["dataset_id"],
        ))
        fields = sum(item["fields"] for item in ordered)
        raw_summary = scan.summary(datasets_with_schema=sum(bool(item["fields"]) for item in ordered))
        inventory.require_coherent_feature_source(raw_summary, expected_source_observation_root)
        reuse_observation['retired_owners'] = math.retire(items)
        public = dashboard.build_data_monitor_feature_inventory(
            repo_root, monitor_status=monitor_status, inventory={"rows": [], **raw_summary},
        )
        del public["rows"]
        public["summary"]["fields"] = fields
        preview_rows = []
        categories: dict[str, str] = {}
        sources: dict[str, str] = {}
        pages: dict[str, Any] = {}
        for item in ordered:
            if not item["fields"]:
                continue
            title, provider, category, label = item["metadata"]
            categories.setdefault(category, label)
            sources[item["dataset_id"]] = f"{title} · {provider}"
            if len(preview_rows) < FEATURE_PREVIEW_LIMIT:
                preview_rows.extend(json.loads(store.read_object(item, preview=True))[:FEATURE_PREVIEW_LIMIT - len(preview_rows)])
            if item["fields"] <= FEATURE_SOURCE_PAGE_MAX_ROWS:
                pages[item["dataset_id"]] = json.loads(b"[" + store.read_object(item) + b"]")
        preview = {
            "schema_version": 1, "read_only": True, "production_control_possible": False,
            "generated_at_utc": public["generated_at_utc"], "summary": public["summary"],
            "filters": {"categories": [{"id": k, "label": v} for k, v in categories.items()],
                        "sources": [{"id": k, "label": v} for k, v in sources.items()]},
            "rows": preview_rows,
        }
        if not valid_feature_page_preview(preview, fields=fields) or not valid_feature_source_pages(pages, fields=fields):
            raise ValueError("invalid sharded page projections")
        published = time.perf_counter()
        store.publish(public, ordered)
        timing_ms["atomic_publication"] = (time.perf_counter() - published) * 1_000
        store.commit({
            "schema_version": SHARD_VERSION, "source_data": False,
            "output": str(output.resolve()), "abi": abi,
            "cache_signature": snapshot.cache_signature, "datasets": items,
            "source_observation_root": raw_summary['source_observation_root'],
            "feature_revision": (snapshot.unchanged_selection or {}).get('feature_revision')
                if snapshot.payload is None else snapshot.payload.get('feature_revision'),
            "verified_summary": raw_summary,
        })
        timing_ms["total"] = (time.perf_counter() - started) * 1_000
        return ShardedFeaturePublication(fields, raw_summary["source_observation_root"], preview, pages,
                                         rebuilt, reused, {k: round(v, 3) for k, v in timing_ms.items()},
                                         reuse_observation)


def publish_feature_shards(
    repo_root: Path, output: Path, *, snapshot: inventory.InventorySnapshot,
    monitor_status: Mapping[str, Any], max_cache_bytes: int = MAX_CACHE_BYTES,
    expected_source_observation_root: str | None = None,
    factored: bool = False,
) -> ShardedFeaturePublication:
    """Repair only owners named by damaged objects; never rebuild all owners."""
    started = time.perf_counter()
    if factored:
        return _publish_factored_features(repo_root, output, snapshot=snapshot,
            monitor_status=monitor_status, expected_source_observation_root=expected_source_observation_root)
    repair_owners = set()
    while True:
        try:
            result = _publish_feature_shards(repo_root, output, snapshot=snapshot,
                monitor_status=monitor_status, max_cache_bytes=max_cache_bytes,
                repair_owners=frozenset(repair_owners),
                expected_source_observation_root=expected_source_observation_root)
            if repair_owners:
                result.timing_ms['object_recovery_total'] = round((time.perf_counter()-started)*1000, 3)
                result.reuse_observation['repaired_owners'] = sorted(repair_owners)
            return result
        except ProjectionObjectError as error:
            if not error.dataset_id or error.dataset_id in repair_owners:
                raise
            repair_owners.add(error.dataset_id)


def _publish_factored_features(repo_root, output, *, snapshot, monitor_status,
                               expected_source_observation_root):
    from stockagent.live.data_monitor_feature_projection import FeatureProjectionStore, FactoredFeatureIndex
    started = time.perf_counter()
    store = ProjectionStore(output)
    timing = {}
    evidence = {'math': {}, 'count_delta_datasets': 0, 'format': 'factored_v2'}
    with store.locked(), FeatureMathStore(store.root/'math.sqlite3') as math, FeatureProjectionStore(output) as public:
        previous = public.current()
        proof = (previous or {}).get('proof', {})
        prior_owners = (previous or {}).get('owners', {})
        source_rows = dashboard._feature_source_rows(monitor_status)
        legacy_proof = {**proof, 'datasets':prior_owners}
        scan = (_unchanged_scan(repo_root, snapshot, legacy_proof, source_rows, timing)
                if previous and proof.get('math_abi') == MATH_ABI else None)
        if scan is None:
            scan = inventory.FeatureInventoryScan(repo_root, snapshot=snapshot, timing_ms=timing)
        evidence['source_events_consumed'] = (snapshot.source_frame is not None
            and snapshot.verified_features is not None and not isinstance(scan, _UnchangedScan))
        owners, updates, repair_owners = {}, {}, set()
        rebuilt = reused = 0
        for dataset in scan:
            owner = dataset.dataset_id
            old = prior_owners.get(owner)
            metadata = list(dashboard._feature_source_metadata(source_rows, owner))
            if isinstance(scan, _UnchangedScan):
                owners[owner] = old
                reused += 1
                continue
            item = dict(dataset_id=owner, files_total=dataset.files_total, valid_files=dataset.valid_files,
                source_observation_root=dataset.source_observation_root, metadata=metadata,
                first=dataset.dataset_info.get('first'), last=dataset.dataset_info.get('last'),
                bounds_state=dataset.dataset_info.get('bounds_state', 'unavailable'))
            proof_started=time.perf_counter()
            if snapshot.source_frame is not None and snapshot.verified_features is not None:
                rows,audit = math.rows_event(dataset,snapshot,
                    changed_only=old is not None and old.get('facts_root') is not None,
                    publication_root=old.get('facts_root') if old is not None else None)
                item['facts_root'] = audit['facts_root']
                timing['feature_input_proofs']=timing.get('feature_input_proofs',0.)+(time.perf_counter()-proof_started)*1000
                if (old is not None and old.get('facts_root') == audit['facts_root']
                        and not audit['pending_fields'] and not audit['projection_recovery']
                        and proof.get('math_abi') == MATH_ABI):
                    item['fields'] = old['fields']
                    owners[owner] = item
                    reused += 1
                    continue
            else:
                prepared = math.prepare(dataset)
                timing['feature_input_proofs']=timing.get('feature_input_proofs',0.)+(time.perf_counter()-proof_started)*1000
                item['facts_root'] = prepared.facts_root
                if (old is not None and old.get('facts_root') == prepared.facts_root
                        and proof.get('math_abi') == MATH_ABI):
                    item['fields'] = old['fields']
                    owners[owner] = item
                    reused += 1
                    continue
                math_started = time.perf_counter()
                rows,audit = math.rows(dataset,prepared=prepared,
                    changed_only=old is not None and old.get('facts_root') is not None,
                    publication_root=old.get('facts_root') if old is not None else None)
                timing['incremental_field_math'] = timing.get('incremental_field_math', 0.) + (time.perf_counter()-math_started)*1000
            deleted = audit.pop('deleted_fields')
            if old is not None and (audit['state'] != 'incremental' or audit['projection_recovery'] or old.get('facts_root') is None):
                repair_owners.add(owner)
            item['fields'] = audit['fields_total']
            owners[owner], updates[owner] = item, (rows, deleted)
            evidence['math'][owner] = audit
            evidence['count_delta_datasets'] += audit['state'] == 'incremental'
            rebuilt += 1
        fields = sum(item['fields'] for item in owners.values())
        summary = scan.summary(datasets_with_schema=sum(bool(item['fields']) for item in owners.values()))
        inventory.require_coherent_feature_source(summary, expected_source_observation_root)
        evidence['retired_owners'] = math.retire(owners)
        header = dashboard.build_data_monitor_feature_inventory(repo_root, monitor_status=monitor_status,
                                                               inventory={'rows':[], **summary})
        del header['rows']
        header['summary']['fields'] = fields
        published = time.perf_counter()
        revision = ((snapshot.unchanged_selection or {}).get('feature_revision') if snapshot.payload is None
                    else snapshot.payload.get('feature_revision'))
        receipt = public.publish(header, owners, updates, abi=projection_abi(), activate=False,
            replace_owners=repair_owners, proof=dict(
            math_abi=MATH_ABI,cache_signature=snapshot.cache_signature,feature_revision=revision,
            source_observation_root=summary['source_observation_root'],verified_summary=summary))
        math.acknowledge({owner:item['facts_root'] for owner,item in owners.items()})
        if evidence['source_events_consumed'] and snapshot.record_frame is not None:
            snapshot.record_frame.events.acknowledge(snapshot.record_frame.events.head['sequence'])
        evidence['publication'] = receipt
        # The same database serves every source page. Retain just the small
        # preview for old gateway fast paths; no complete source-page JSON.
        page = FactoredFeatureIndex(output, receipt['descriptor'], (0,0,0,0,0)).page(offset=0, limit=FEATURE_PREVIEW_LIMIT)
        preview = dict(schema_version=1,read_only=True,production_control_possible=False,
            generated_at_utc=header.get('generated_at_utc'),summary=header['summary'],
            filters={k:list(v) for k,v in page['filters'].items()},rows=page['rows'])
        if not valid_feature_page_preview(preview, fields=fields):
            raise ValueError('invalid factored feature preview')
        public.activate(receipt)
        timing['atomic_publication']=(time.perf_counter()-published)*1000
        timing['total'] = (time.perf_counter()-started)*1000
        return ShardedFeaturePublication(fields, summary['source_observation_root'], preview, {},
                                         rebuilt, reused, timing, evidence)
