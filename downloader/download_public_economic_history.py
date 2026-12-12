"""Resumable numeric Census/BEA and Taiwan MOI archives on canonical primitives.

Default invocation is a zero-network plan. Independent providers may run in
parallel; each has a shared host limiter, a request budget, a writer lock and
durable per-dataset receipts. Historical completion applies only to the declared
query, never all data offered by a provider or historical point-in-time safety.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import UTC, datetime, time, timedelta
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
from stockagent.data import parquet_io as pq

from downloader.artifact_io import atomic_write_bytes, atomic_write_json, sha256_file
from stockagent.data.working_parquet import source_name, write_working_parquet
from downloader.common import load_env_file
from downloader.dataset_lock import exclusive_dataset_lock
from downloader.operation_timing import OperationTiming
from downloader.download_keyed_public_catalogs import (
    CatalogError, RequestBudget, SafeCatalogTransport, _redact_value,
)
from downloader.public_economic_sources import (
    EconomicJob, core_jobs, current_moi_job, moi_season_jobs, parse_economic_json, parse_moi_zip, request_url,
)
from stockagent.data_sync.workspace_source_handoff import guard_locked_path, guard_path

ROOT = Path(__file__).resolve().parents[1]
CONTRACT_VERSION = 2
MOI_CONTRACT_VERSION = 4
TAIPEI = ZoneInfo("Asia/Taipei")
PROVIDERS = ("census", "bea", "moi")
KEY_NAMES = ("CENSUS_API_KEY", "BEA_API_KEY")
AUTH_FAILURES = frozenset({"credential_rejected", "credential_activation_required", "http_401", "http_403"})


def file_signature(path: Path) -> list[int]:
    stat = path.stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def now() -> datetime:
    return datetime.now(UTC)


def read_json(path: Path) -> dict:
    try:
        value = json.loads(path.read_text())
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def receipt_path(root: Path, job: EconomicJob) -> Path:
    return root / "receipts" / job.provider / f"{job.dataset}.json"


def job_fingerprint(job: EconomicJob) -> str:
    contract = asdict(job)
    if job.provider == "frankfurter":
        contract["params"].pop("to", None)  # moving watermark, not source identity
    return hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).hexdigest()


def verified_receipt(root: Path, job: EconomicJob, *, version: int | None = None) -> dict:
    receipt = read_json(receipt_path(root, job))
    current_version = MOI_CONTRACT_VERSION if job.provider == "moi" else CONTRACT_VERSION
    if (receipt.get("contract_version") != (version if version is not None else current_version)
            or receipt.get("query_fingerprint") != job_fingerprint(job)
            or receipt.get("status") != "acquired" or not receipt.get("files")):
        return {}
    try:
        resolved_root = root.resolve()
        for item in receipt["files"]:
            rel = Path(item["path"])
            path = root / rel
            if (rel.is_absolute() or ".." in rel.parts or not path.resolve().is_relative_to(resolved_root)
                    or not path.is_file() or path.stat().st_size != item["bytes"]):
                return {}
            # Immutable version files were hashed at publication. A changed
            # inode/ctime/mtime/size requires a new hash; unchanged files need
            # only stat checks, not an hourly scan of every historical byte.
            signature = file_signature(path)
            if signature != item.get("verified_file_signature"):
                if sha256_file(path) != item["sha256"] or file_signature(path) != signature:
                    return {}
            if item.get('kind') == 'parquet':
                from stockagent.data.partitioned_parquet import ParquetSource
                with ParquetSource(path) as source:
                    if source.rows != item.get('rows',source.rows):
                        return {}
        # Invocation-local reuse only. A changed root invalidates the entire
        # check; every member still resolves and validates independently.
        if root.resolve() != resolved_root:
            return {}
    except (OSError, KeyError, TypeError, ValueError):
        return {}
    return receipt


def is_due(receipt: dict, stamp: datetime, seconds: int) -> bool:
    try:
        observed = datetime.fromisoformat(receipt["observed_at_utc"])
        return observed.tzinfo is None or stamp < observed or stamp >= observed + timedelta(seconds=seconds)
    except (ValueError, KeyError, TypeError):
        return True


def _next_job_check(job: EconomicJob, checked: datetime, *, unchanged: bool = False) -> datetime:
    if (job.provider, job.dataset) != ("moi", "current"):
        return checked + timedelta(seconds=job.ttl_seconds)
    local = checked.astimezone(TAIPEI)
    if unchanged and local.day in (1, 11, 21) and local.hour < 23:
        return (local + timedelta(hours=1)).astimezone(UTC)
    upcoming = local.date() + timedelta(days=1)
    while upcoming.day not in (1, 11, 21):
        upcoming += timedelta(days=1)
    return datetime.combine(upcoming, time.min, TAIPEI).astimezone(UTC)


def _job_due(job: EconomicJob, receipt: dict, stamp: datetime) -> bool:
    if job.provider == "moi":
        try:
            checked = datetime.fromisoformat(receipt["checked_at_utc"])
            next_check = datetime.fromisoformat(receipt["next_check_at_utc"])
            return stamp < checked or stamp >= next_check
        except (KeyError, TypeError, ValueError):
            return True
    if job.provider == "frankfurter" and receipt.get("status") == "acquired":
        # The freshly read provider catalog advertises the current watermark.
        # Fixed histories and weekends need no overlapping payload request.
        return receipt.get("last_observation") != job.params["to"] or is_due(
            {"observed_at_utc": receipt.get("last_full_history_check_at_utc")}, stamp, 90 * 86400
        )
    return is_due(receipt, stamp, job.ttl_seconds)


def correction_start(receipt: dict) -> str | None:
    """Two observation-year revision overlap, full historical recheck quarterly."""
    if not receipt or is_due({"observed_at_utc": receipt.get("last_full_history_check_at_utc")}, now(), 90 * 86400):
        return None
    latest = receipt.get("last_observation")
    try:
        return f"{int(str(latest)[:4]) - 2}-01-01"
    except (ValueError, TypeError):
        return None


def merge_revision(old: pa.Table, fresh: pa.Table, date_column: str, since: str, *,
                   provider_carries_predecessor: bool = False) -> pa.Table:
    # Replace the queried period, not only equal keys. Removed/revised rows must
    # not survive forever. Empty or malformed responses never reach this path.
    if date_column not in old.column_names or date_column not in fresh.column_names:
        raise CatalogError("invalid_payload_schema")
    if provider_carries_predecessor:
        # Frankfurter may prepend the last published fixing in force on the
        # requested start date. Preserve the original pre-window observations.
        fresh = fresh.filter(pc.greater_equal(fresh[date_column], since))
        if not fresh.num_rows:
            raise CatalogError("empty_or_invalid_records")
    elif any(str(value)[:4] < since[:4] for value in fresh[date_column].to_pylist()):
        raise CatalogError("invalid_payload_schema")
    retained = old.filter(pc.less(pc.utf8_slice_codeunits(old[date_column], 0, 4), since[:4]))
    return pa.concat_tables([retained, fresh], promote_options="default")


def _file_entry(root: Path, path: Path, **extra) -> dict:
    path = path.resolve()
    signature = file_signature(path)
    digest = sha256_file(path)
    if signature != file_signature(path):
        raise CatalogError("source_changed_during_validation")
    return {"path": str(path.relative_to(root.resolve())), "bytes": path.stat().st_size,
            "sha256": digest, "verified_file_signature": signature, **extra}


def migrate_local_receipts(root: Path, provider: str, lock, *, limit=128, seconds=15) -> dict:
    """Rebind only current receipts under their ORIGINAL provider lock.

    Historical normalized snapshots and original receipts remain byte exact.
    Observation/release/retry clocks never advance during this local operation.
    """
    import time
    from stockagent.data.partitioned_parquet import ParquetSource, is_partition_manifest, resolve_source
    from stockagent.data.working_parquet import store_stream,SourceWorkingCapacityDeferred
    if provider not in PROVIDERS:
        raise ValueError('unknown economic migration provider')
    guard_locked_path(root,lock,lock_name=f'.{provider}.lock')
    if not any(line.startswith('lock:') and {'FLOCK','WRITE'}.issubset(line.split())
               for line in Path(f'/proc/self/fdinfo/{lock.fileno()}').read_text().splitlines()):
        raise ValueError('economic migration requires its held exclusive provider lock')
    started = time.monotonic()
    result = {'provider_calls':0,'source_files_removed':0,'migrated':[],'issues':[]}
    state_path = root/'working_migration'/f'{provider}.json'
    cursor = read_json(state_path).get('cursor','')
    paths = sorted((root/'receipts'/provider).glob('*.json'))
    from bisect import bisect_right
    offset = bisect_right([p.name for p in paths],cursor)
    for receipt in paths[offset:]+paths[:offset]:
        if len(result['migrated']) >= limit or time.monotonic()-started >= seconds:
            break
        previous_cursor,cursor = cursor,receipt.name
        try:
            before = receipt.read_bytes()
            record = json.loads(before)
        except (OSError,ValueError) as error:
            result['issues'].append({'dataset':receipt.stem,'error_type':type(error).__name__})
            continue
        if record.get('status') != 'acquired' or record.get('provider') != provider:
            continue
        replacements = []
        try:
            for entry in record.get('files',[]):
                if entry.get('kind') not in {'parquet','quarantine'}:
                    replacements.append(entry)
                    continue
                path = root/entry['path']
                if not path.resolve().is_relative_to(root.resolve()):
                    raise ValueError('economic source escapes selected root')
                if is_partition_manifest(path):
                    replacements.append(entry if resolve_source(path) == path else
                        _file_entry(root,resolve_source(path),kind=entry['kind'],rows=ParquetSource(path).rows))
                    continue
                source = ParquetSource(path)
                if path.stat().st_size != entry['bytes'] or sha256_file(path) != entry['sha256']:
                    raise ValueError('economic original differs from current receipt')
                target = root/'normalized'/provider/receipt.stem/path.name
                def unchanged():
                    guard_locked_path(root,lock,lock_name=f'.{provider}.lock')
                    source.verify()
                    if receipt.read_bytes() != before:
                        raise ValueError('economic receipt advanced during local migration')
                size = sum(m.row_group(i).total_byte_size for m in source.member_footers
                           for i in range(m.num_row_groups))
                saved = store_stream(target,source.iter_batches(batch_size=65536,use_threads=False),
                    source.schema,rows=source.rows,maximum_growth_bytes=3*size+64*1024**2,
                    source_identity={'provider':'public_economic','upstream_provider':provider,
                        'dataset':receipt.stem,'migration_original_sha256':entry['sha256']},
                    before_commit=unchanged)
                replacements.append(_file_entry(root,Path(saved['source_path']),
                    kind=entry['kind'],rows=source.rows))
            if replacements != record.get('files'):
                if receipt.read_bytes() != before:
                    raise ValueError('economic receipt advanced before publication')
                digest = hashlib.sha256(before).hexdigest()
                archive = root/'receipt_history'/provider/receipt.stem/f'storage_{digest}.json'
                if not archive.exists():
                    atomic_write_bytes(archive,before,durable=True)
                record['files'] = replacements
                record['storage_migration'] = {'contract':'local_working_migration_v1',
                    'previous_receipt_sha256':digest,'provider_calls':0}
                atomic_write_json(receipt,record,durable=True)
                result['migrated'].append(receipt.stem)
        except SourceWorkingCapacityDeferred as error:
            result['deferred'] = error.admission
            cursor = previous_cursor
            break
        except (OSError,ValueError,TypeError,KeyError) as error:
            result['issues'].append({'dataset':receipt.stem,'error_type':type(error).__name__})
    if paths:
        atomic_write_json(state_path,{**result,'cursor':cursor,'observed_at_utc':now().isoformat(),
            'scope':'bounded local conversion; not history completeness'},durable=True)
    return result


def acquire(job: EconomicJob, root: Path, credentials: dict[str, str], budget: RequestBudget,
            *, max_bytes: int, min_free_bytes: int, transport_factory=SafeCatalogTransport,
            recheck_credentials: bool = False) -> dict:
    timing = OperationTiming()
    row = _acquire(job, root, credentials, budget, max_bytes=max_bytes, min_free_bytes=min_free_bytes,
                   transport_factory=transport_factory, recheck_credentials=recheck_credentials, timing=timing)
    # A cached result receives this call's verification clock, never a previous
    # download's timing. Status publication below retains receipt-write time.
    return {**row, "operation_timing": timing.snapshot("acquire_return_including_receipt_publication")}


def _acquire(job: EconomicJob, root: Path, credentials: dict[str, str], budget: RequestBudget,
             *, max_bytes: int, min_free_bytes: int, transport_factory,
             recheck_credentials: bool, timing: OperationTiming) -> dict:
    stamp = now()
    previous = timing.call("existing_receipt_verification", verified_receipt, root, job)
    row = {"provider": job.provider, "dataset": job.dataset, "status": "pending",
           "rows": previous.get("rows", 0), "history_complete": False,
           "checked_at_utc": stamp.isoformat()}
    if job.credential and not credentials.get(job.credential):
        return {**row, "status": "credential_missing"}
    if previous and not _job_due(job, previous, stamp):
        return {**previous, "status": "current_cached"}
    attempt_path = root / "attempts" / job.provider / f"{job.dataset}.json"
    attempt = read_json(attempt_path)
    try:
        if (datetime.fromisoformat(attempt.get("retry_at_utc", "")) > stamp
                and not (recheck_credentials and attempt.get("status") in AUTH_FAILURES)):
            return {**row, "status": attempt["status"], "retry_at_utc": attempt["retry_at_utc"]}
    except (ValueError, TypeError):
        pass
    before = budget.used
    client = None
    try:
        if shutil.disk_usage(root).free < min_free_bytes + max_bytes * 4:
            raise CatalogError("disk_reserve_reached")
        client = transport_factory(job.transport_spec(), budget, maximum_bytes=max_bytes,
                                   secrets=tuple(credentials.values()))
        since = correction_start(previous) if job.provider in {"census", "bea", "frankfurter"} else None
        body = None
        legacy = read_json(receipt_path(root, job))
        raw_receipt_path = root / "raw_receipts" / job.provider / f"{job.dataset}.json"
        candidates = [legacy]
        if job.provider == "moi":
            candidates.append(read_json(raw_receipt_path))
        observed = None
        upgraded_moi = {}
        for candidate in candidates:
            parser_upgrade = (
                job.provider == "moi" and candidate.get("status") == "acquired"
                and candidate.get("contract_version") == MOI_CONTRACT_VERSION - 1
            )
            if (candidate.get("query_fingerprint") == job_fingerprint(job) and not candidate.get("incremental_since")
                    and (parser_upgrade or not _job_due(job, candidate, stamp)
                         or (candidate.get("status") == "raw_acquired_unvalidated"
                             and not is_due(candidate, stamp, job.ttl_seconds)))):
                # Parser upgrades and failed normalizations reuse verified raw
                # input. A raw-only receipt is never acquisition completion.
                for item in candidate.get("files", []):
                    path = root / item.get("path", "")
                    if (item.get("kind") == "raw" and path.resolve().is_relative_to(root.resolve())
                            and path.is_file() and timing.call("verify_cached_raw", sha256_file, path) == item.get("sha256")):
                        body = timing.call("read_cached_raw", path.read_bytes)
                        observed = candidate["observed_at_utc"]
                        if parser_upgrade:
                            upgraded_moi = timing.call(
                                "verify_legacy_normalized_files", verified_receipt,
                                root, job, version=MOI_CONTRACT_VERSION - 1,
                            )
                        break
            if body is not None:
                break
        if body is None:
            # Includes canonical limiter, budget claims, retries and response
            # body reads; it is not a pure network or server-latency clock.
            body = timing.call("transport_fetch_inclusive", client.fetch,
                               request_url(job, credentials.get(job.credential or "", ""), since=since),
                               {"User-Agent": "stockAgent-economic-research/1.0", "Accept": "application/json,application/zip"})
        observed = observed or now().isoformat()
        if job.provider == "moi":
            # Preserve this bounded, credential-free public archive before
            # parsing. Local failures must not consume another network quota.
            digest = timing.call("hash_raw_archive", lambda: hashlib.sha256(body).hexdigest())
            if previous and any(item.get("kind") == "raw" and item.get("sha256") == digest
                                for item in previous["files"]):
                checked = now()
                receipt = {**previous, "checked_at_utc": checked.isoformat(),
                           "next_check_at_utc": _next_job_check(job, checked, unchanged=True).isoformat(),
                           "unchanged_source_payload": True, "requests_this_run": budget.used - before}
                timing.call("publish_unchanged_receipt_head", atomic_write_json, receipt_path(root, job), receipt)
                return {**receipt, "status": "current_cached"}
            raw_path = root / "objects" / job.provider / f"{digest}.zip"
            if not raw_path.exists():
                timing.call("publish_raw_archive", atomic_write_bytes, raw_path, body)
            elif timing.call("verify_existing_raw_archive", sha256_file, raw_path) != digest:
                raise CatalogError("existing_object_hash_mismatch")
            timing.call("publish_raw_recovery_receipt", atomic_write_json, raw_receipt_path, {"status": "raw_acquired_unvalidated", "provider": job.provider,
                              "dataset": job.dataset, "query_fingerprint": job_fingerprint(job),
                              "observed_at_utc": observed, "history_complete": False,
                              "files": [timing.call("verify_recoverable_raw_archive", _file_entry, root, raw_path, kind="raw")]})
            tables, metadata = timing.call(
                "parse_moi_zip", parse_moi_zip, body,
                observed_date=datetime.fromisoformat(observed).astimezone(TAIPEI).date(),
            )
            encoded, suffix = body, "zip"
        else:
            table, metadata = timing.call("parse_economic_json", parse_economic_json, job, body)
            # BEA's request echo contains UserID. Retain only sanitized JSON.
            with timing.measure("sanitize_source_json"):
                clean = _redact_value(json.loads(body, parse_float=str), tuple(credentials.values()))
                encoded, suffix = json.dumps(clean, ensure_ascii=False, sort_keys=True).encode(), "json"
            if since and previous:
                old_files = [f for f in previous["files"] if f.get("kind") == "parquet"]
                if len(old_files) != 1:
                    raise CatalogError("invalid_payload_schema")
                from stockagent.data.parquet_io import read_table
                old_table = timing.call("read_revision_base", read_table, root / old_files[0]["path"])
                table = timing.call("merge_revision", merge_revision, old_table, table, metadata["date_column"], since,
                                    provider_carries_predecessor=job.provider == "frankfurter")
                values = table[metadata["date_column"]].to_pylist()
                metadata.update(first_observation=min(values), last_observation=max(values))
            tables = {"observations": table}
        digest = timing.call("hash_encoded_raw", lambda: hashlib.sha256(encoded).hexdigest())
        raw_path = root / "objects" / job.provider / f"{digest}.{suffix}"
        if not raw_path.exists():
            timing.call("publish_raw", atomic_write_bytes, raw_path, encoded)
        elif timing.call("verify_existing_raw", sha256_file, raw_path) != digest:
            raise CatalogError("existing_object_hash_mismatch")
        files = [timing.call("verify_published_raw", _file_entry, root, raw_path, kind="raw")]
        # Versioned outputs: publish a receipt only after every member succeeds.
        # Old good data remains reachable if a new response/parse is interrupted.
        generation = now().isoformat().replace(":", "").replace("+", "_")
        # The updated parser only changes tables with an observation clock.
        # Reuse verified immutable details of these same exact ZIP bytes.
        reusable = {source_name(root / item["path"]): item
                    for item in upgraded_moi.get("files", []) if item["kind"] == "parquet"}
        reused_files = 0
        for name, table in tables.items():
            path = root / "normalized" / job.provider / job.dataset / f"{name}.parquet"
            retained = reusable.get(path.name)
            if retained and "observation_date" not in table.column_names and retained.get("rows") == table.num_rows:
                files.append(retained)
                reused_files += 1
                continue
            table = table.replace_schema_metadata({b"source": job.provider.encode(),
                     b"dataset": job.dataset.encode(), b"observed_at_utc": observed.encode(),
                     b"historical_point_in_time": b"false", b"raw_sha256": digest.encode()})
            path = timing.call("publish_parquet", write_working_parquet, path, table)
            files.append(timing.call("verify_published_parquet", _file_entry, root, path,
                                     kind="quarantine" if name == "rejected_rows" else "parquet", rows=table.num_rows))
        receipt = {**row, **metadata, "status": "acquired", "contract_version": MOI_CONTRACT_VERSION if job.provider == "moi" else CONTRACT_VERSION,
                   "query_fingerprint": job_fingerprint(job), "source": job.endpoint,
                   "query": job.params, "incremental_since": since, "observed_at_utc": observed,
                   "last_full_history_check_at_utc": previous.get("last_full_history_check_at_utc") if since else observed,
                   "normalized_at_utc": now().isoformat(),
                   "next_check_at_utc": _next_job_check(job, datetime.fromisoformat(observed)).isoformat(),
                   "files": files, "rows": metadata.get("observation_rows", sum(t.num_rows for t in tables.values())),
                   "requests_this_run": budget.used - before, "history_complete": False,
                   "requested_scope_acquired": True, "historical_point_in_time": False,
                   "publication_time_status": "unknown; source period is not publication time"}
        if upgraded_moi:
            receipt["reused_verified_normalized_files"] = reused_files
        receipt["operation_timing"] = timing.snapshot("payloads_verified_before_receipt_publication")
        timing.call("publish_receipt_history", atomic_write_json,
                    root / "receipt_history" / job.provider / job.dataset / f"{generation}.json", receipt)
        timing.call("publish_receipt_head", atomic_write_json, receipt_path(root, job), receipt)
        return receipt
    except Exception as exc:
        reason = str(exc) if isinstance(exc, CatalogError) else "local_processing_failed"
        delay = max(60, getattr(client, "retry_after_seconds", 0))
        if reason in AUTH_FAILURES:
            delay = max(delay, 3600)
        elif reason not in {"provider_throttled", "http_429", "provider_cooldown"}:
            delay = max(delay, 300)
        row.update(status=reason, requests_this_run=budget.used - before,
                   error_type=type(exc).__name__,
                   retry_at_utc=(now() + timedelta(seconds=delay)).isoformat(),
                   previous_good_receipt=bool(previous))
        if reason != "request_budget_exhausted":
            row["operation_timing"] = timing.snapshot("failure_before_attempt_publication")
            timing.call("publish_failed_attempt", atomic_write_json, attempt_path, row)
        return row


def run_provider(provider: str, root: Path, credentials: dict[str, str], *, max_requests: int,
                 max_bytes: int, min_free_bytes: int, recheck_credentials: bool = False) -> dict:
    if provider not in PROVIDERS:
        raise ValueError('unknown economic provider')
    guard_path(root)
    root.mkdir(parents=True, exist_ok=True)
    budget = RequestBudget(max_requests)
    with (root / f".{provider}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"provider": provider, "state": "worker_active"}
        # An old descriptor must not write through a newly exchanged alias.
        guard_locked_path(root, lock, lock_name=f'.{provider}.lock')
        jobs = [j for j in core_jobs() if j.provider == provider]
        if provider == "moi":
            catalog_path = root / "catalog" / "moi_seasons.json"
            catalog = read_json(catalog_path)
            if is_due(catalog, now(), 86400):
                discovery = EconomicJob("moi", "season_catalog", "https://plvr.land.moi.gov.tw/DownloadSeason_ajax_list", {})
                try:
                    client = SafeCatalogTransport(discovery.transport_spec(), budget, maximum_bytes=max_bytes, secrets=())
                    body = client.fetch(discovery.endpoint, {})
                    jobs = moi_season_jobs(body)
                    catalog = {"observed_at_utc": now().isoformat(), "jobs": [asdict(j) for j in jobs]}
                    atomic_write_json(catalog_path, catalog)
                except Exception:
                    if not catalog.get("jobs"):
                        return {"provider": provider, "state": "catalog_unavailable", "requests": budget.used}
            jobs = [EconomicJob(**item) for item in catalog["jobs"]]
            # Current release is separate from historical quarterly batches.
            jobs.insert(0, current_moi_job())
        rows = []
        started = now().isoformat()
        for job in jobs:
            row = acquire(job, root, credentials, budget, max_bytes=max_bytes, min_free_bytes=min_free_bytes,
                          recheck_credentials=recheck_credentials)
            # The per-dataset receipt owns its member inventory. Progress only
            # needs work and timing, especially across the large MOI archives.
            rows.append({key: value for key, value in row.items() if key != "files"})
            atomic_write_json(root / "status" / f"{provider}.json",
                              {"provider": provider, "state": "running", "updated_at_utc": now().isoformat(),
                               "started_at_utc": started,
                               "planned_datasets": len(jobs), "processed": len(rows), "requests": budget.used, "datasets": rows})
            # One credential/quota failure is provider-wide. Other independent
            # providers continue in their own worker instead of sleeping here.
            if row["status"] in AUTH_FAILURES | {"http_429", "provider_throttled"}:
                rows += [{"provider": provider, "dataset": j.dataset, "status": "provider_deferred"} for j in jobs[len(rows):]]
                break
        acquired = sum(r["status"] in {"acquired", "current_cached"} for r in rows)
        result = {"provider": provider, "state": "requested_scope_current" if acquired == len(jobs) else "partial",
                  "started_at_utc": started,
                  "updated_at_utc": now().isoformat(), "planned_datasets": len(jobs), "acquired_datasets": acquired,
                  "requests": budget.used, "max_requests": max_requests, "datasets": rows,
                  "history_complete": False, "historical_point_in_time": False}
        atomic_write_json(root / "status" / f"{provider}.json", result)
        result['local_storage_migration'] = migrate_local_receipts(root,provider,lock)
        return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--providers", nargs="+", choices=PROVIDERS, default=list(PROVIDERS))
    parser.add_argument("--output-root", type=Path, default=ROOT / "data_public_economic")
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--recheck-credentials", action="store_true",
                        help="After key activation/replacement, recheck auth failures now; never bypass quota/429 cooldowns")
    parser.add_argument("--max-requests", type=int, default=24, help="per independent provider, including retries")
    parser.add_argument("--max-response-mb", type=float, default=64)
    parser.add_argument("--min-free-gb", type=float, default=20)
    args = parser.parse_args(argv)
    if not 0 <= args.max_requests <= 100 or not math.isfinite(args.max_response_mb) or not 0 < args.max_response_mb <= 64 or not math.isfinite(args.min_free_gb) or args.min_free_gb < 0:
        parser.error("invalid request or storage budget")
    if not args.execute:
        print(json.dumps({"mode": "plan", "requests": 0, "jobs": [asdict(j) for j in core_jobs() if j.provider in args.providers],
                          "moi": "discover published seasons and current ZIP", "max_response_bytes": int(args.max_response_mb * 1024**2)}, ensure_ascii=False))
        return 0
    load_env_file(args.env_file, allowed_names=KEY_NAMES)
    credentials = {key: os.environ.get(key, "").strip() for key in KEY_NAMES}
    with ThreadPoolExecutor(max_workers=len(set(args.providers))) as pool:
        results = list(pool.map(lambda provider: run_provider(provider, args.output_root, credentials,
                           max_requests=args.max_requests, max_bytes=int(min(args.max_response_mb, 16 if provider == "bea" else 64) * 1024**2),
                           min_free_bytes=int(args.min_free_gb * 1024**3),
                           recheck_credentials=args.recheck_credentials), dict.fromkeys(args.providers)))
    # Summary is assembled from all provider files, including providers not
    # selected in a targeted repair run. It is not a global completeness claim.
    guard_path(args.output_root)
    with exclusive_dataset_lock(args.output_root / '.download.lock', provider='public_economic_summary'):
        guard_path(args.output_root)
        summary = {"schema_version": CONTRACT_VERSION, "updated_at_utc": now().isoformat(),
                   "history_complete": False, "providers": [read_json(args.output_root / "status" / f"{p}.json") for p in PROVIDERS]}
        atomic_write_json(args.output_root / "download_summary.json", summary)
    print(json.dumps({"providers": [{k: r.get(k) for k in ["provider", "state", "requests", "planned_datasets", "acquired_datasets"]} for r in results]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
