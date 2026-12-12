"""Bounded ordered-row publication using the existing ParquetSource ABI.

Tables/IPC/Parquet batches share one copy-on-write writer. Old observations
are neither sorted nor filled. A failed stream never advances the head, and
all historical generations and source files remain recoverable.
"""
from __future__ import annotations

import base64
import fcntl
import io
import json
import os
import re
from pathlib import Path
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data.partitioned_parquet import (
    MAX_MANIFEST_BYTES, MAX_MEMBERS, ROW_PARTS_CONTRACT, ParquetSource,
    _digest, manifest_path,
)
from stockagent.data.tw_public_incremental import table_content_sha256
from stockagent.data_sync.desync_snapshots import _fsync_directory
from stockagent.data_sync.factorized_projection_reuse import seal_new_file
from stockagent.data_sync.source_seals import commit_batch, hash_sealed_member


def row_blocks(batches, schema, rows):
    """Reblock independently of upstream batch sizes; preserve literal order."""
    pending, count = [], 0
    for batch in batches:
        table = pa.Table.from_batches([batch]) if isinstance(batch, pa.RecordBatch) else batch
        if not isinstance(table, pa.Table) or not table.schema.remove_metadata().equals(schema.remove_metadata()):
            raise ValueError("incremental stream schema changed")
        offset = 0
        while offset < table.num_rows:
            take = min(rows - count, table.num_rows - offset)
            pending.append(table.slice(offset, take).replace_schema_metadata(None))
            count += take
            offset += take
            if count == rows:
                yield pa.concat_tables(pending)
                pending, count = [], 0
    if pending:
        yield pa.concat_tables(pending)


def write_ordered_stream(batches, schema: pa.Schema, path: str | Path, *,
                         partition_rows: int, source_identity: dict, write_budget,
                         compression="zstd", before_commit=None,
                         unchanged_prefix_members: int = 0, prefix_manifest_sha256=None,
                         keep_existing_grain: bool = False):
    """Consume one complete canonical stream, write only changed row parts.

    Admission and the bounded write budget belong to the original collector;
    this helper cannot waive a physical backing reserve. Its working memory
    is one input batch, one output part and that part's independent readback.
    """
    if (type(partition_rows) is not int or not 1 <= partition_rows <= 1024**2
            or not isinstance(source_identity, dict) or not source_identity
            or compression not in {"zstd", "snappy", None} or write_budget is None):
        raise ValueError("explicit stream layout, identity and admitted write budget required")
    path = manifest_path(path).absolute()
    legacy = path.with_name(path.name.removesuffix(".manifest.json"))
    if legacy.exists() or path.parent.resolve() != path.parent:
        raise ValueError("stream publication requires a separate non-redirected output root")
    namespace = path.parent / (path.name + ".parts")
    path.parent.mkdir(parents=True, exist_ok=True)
    namespace.mkdir(exist_ok=True)
    if namespace.resolve() != namespace:
        raise ValueError("redirected stream namespace")
    implementation = sha256_file(Path(__file__))
    stats = {"contract": ROW_PARTS_CONTRACT, "written_partitions": 0, "reused_partitions": 0,
             "written_rows": 0, "reused_rows": 0, "written_payload_bytes": 0,
             "old_generations_removed": 0, "manifest_changed": True}
    sealed_members = []
    with (namespace / "writer.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous = ParquetSource(path) if path.is_file() else None
        if keep_existing_grain and previous is not None and previous.manifest["contract"] == ROW_PARTS_CONTRACT:
            partition_rows = previous.manifest["partition_rows"]
        if previous is not None and (
            previous.manifest["contract"] != ROW_PARTS_CONTRACT
            or previous.manifest["partition_rows"] != partition_rows
            or not previous.schema.remove_metadata().equals(schema.remove_metadata())):
            raise ValueError("stream schema/layout changed; use a new typed lineage")
        old = {p["key"]: p for p in previous.manifest["members"]} if previous else {}
        by_values = {p["values_sha256"]: p for p in old.values()}
        # A crashed conversion may have sealed parts without committing its
        # head. Reuse them only after typed readback; never repeatedly write
        # the same prefix on every retry. Writable/partial files cannot qualify.
        recoverable = {}
        for candidate in namespace.glob('p_*.parquet'):
            match = re.fullmatch(r'p_([0-9a-f]{64})_[0-9a-f]{32}\.parquet', candidate.name)
            if match and not candidate.is_symlink() and not candidate.stat().st_mode & 0o222:
                recoverable.setdefault(match[1], []).append(candidate)
        if (type(unchanged_prefix_members) is not int or unchanged_prefix_members < 0
                or unchanged_prefix_members > len(old)
                or (unchanged_prefix_members and (previous is None
                    or prefix_manifest_sha256 != previous.manifest['manifest_sha256']))):
            raise ValueError('certified append prefix differs from current source generation')
        proofs = list(previous.manifest['members'][:unchanged_prefix_members]) if unchanged_prefix_members else []
        if any(p['rows'] != partition_rows for p in proofs):
            raise ValueError('append prefix cannot retain an incomplete boundary member')
        total = sum(p['rows'] for p in proofs)
        stats.update(reused_partitions=len(proofs), reused_rows=total)
        for part in row_blocks(batches, schema, partition_rows):
            if len(proofs) >= MAX_MEMBERS:
                raise ValueError("stream manifest member bound; last-good retained")
            key, values = f"{total:020d}", table_content_sha256(part)
            prior = old.get(key)
            if prior is None or prior["values_sha256"] != values:
                prior = by_values.get(values)
            if prior is None:
                for candidate in recoverable.get(values, ()):
                    signature = candidate.stat()
                    try:
                        with pq.ParquetFile(candidate, memory_map=True) as parquet:
                            restored = parquet.read(use_threads=False)
                        if (not restored.schema.equals(part.schema)
                                or table_content_sha256(restored) != values):
                            continue
                        # A resumed writer already verifies these complete
                        # bytes. Record that same read when the orphan is a
                        # sealed, owned part and becomes a committed member.
                        seal = (hash_sealed_member(candidate) if signature.st_nlink == 1
                                and signature.st_uid == os.geteuid() else None)
                        digest = seal.sha256 if seal is not None else sha256_file(candidate)
                        after = candidate.stat()
                        if (signature.st_ino, signature.st_size, signature.st_mtime_ns, signature.st_ctime_ns) != (
                                after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                            raise ValueError('uncommitted source member changed during recovery')
                        prior = {'key':key, 'row_start':total, 'rows':part.num_rows,
                                 'values_sha256':values, 'path':str(candidate.relative_to(path.parent)),
                                 'sha256':digest, 'bytes':after.st_size}
                        if seal is not None:
                            sealed_members.append(seal)
                        by_values[values] = prior
                        break
                    except (OSError, pa.ArrowException):
                        continue
            if prior is not None and prior["rows"] == part.num_rows:
                proof = {**prior, "key": key, "row_start": total}
                stats["reused_partitions"] += 1
                stats["reused_rows"] += part.num_rows
            else:
                target = namespace / f"p_{values}_{uuid.uuid4().hex}.parquet"
                raw = write_budget.open(target)
                try:
                    with io.BufferedWriter(raw, buffer_size=1024**2) as stream:
                        created = target.lstat()
                        pq.write_table(part, stream, compression=compression, row_group_size=partition_rows)
                except Exception:
                    # Only the exclusive file from this still-unpublished
                    # write is disposable. Sealed parts remain resumable.
                    if getattr(write_budget, "deferred", None) is not None:
                        current = target.lstat()
                        if (os.path.samestat(created, current) and current.st_nlink == 1
                                and current.st_mode & 0o222):
                            target.unlink()
                    raise
                with pq.ParquetFile(target, memory_map=True) as parquet:
                    restored = parquet.read(use_threads=False)
                if not restored.schema.equals(part.schema) or table_content_sha256(restored) != values:
                    raise ValueError("stream typed readback differs; last-good retained")
                seal_new_file(target)
                sealed = hash_sealed_member(target)
                sealed_members.append(sealed)
                proof = {"key": key, "row_start": total, "rows": part.num_rows,
                         "values_sha256": values, "path": str(target.relative_to(path.parent)),
                         "sha256": sealed.sha256, "bytes": sealed.identity[2]}
                stats["written_partitions"] += 1
                stats["written_rows"] += part.num_rows
                stats["written_payload_bytes"] += proof["bytes"]
                by_values[values] = proof
            proofs.append(proof)
            total += part.num_rows
        manifest = {"contract": ROW_PARTS_CONTRACT, "period": "rows", "date_column": None,
                    "schema": base64.b64encode(schema.serialize().to_pybytes()).decode(),
                    "partition_rows": partition_rows, "rows": total, "members": proofs,
                    "source_identity": source_identity, "writer_implementation_sha256": implementation}
        manifest["manifest_sha256"] = _digest(manifest)
        if len(json.dumps(manifest).encode()) > MAX_MANIFEST_BYTES:
            raise ValueError("stream manifest byte bound; last-good retained")
        if previous is not None:
            previous.verify()
        if before_commit is not None:
            before_commit()
        if sha256_file(Path(__file__)) != implementation:
            raise ValueError("stream implementation changed during publication")
        archived = namespace / f"generation_{manifest['manifest_sha256']}.json"
        if previous is not None and manifest == previous.manifest:
            if (not archived.is_file() or archived.is_symlink()
                    or archived.stat().st_mode & 0o222 or json.loads(archived.read_bytes()) != manifest):
                raise ValueError("stream immutable generation changed")
            stats["manifest_changed"] = False
        else:
            write_budget.charge_json(manifest)
            if archived.exists():
                if archived.is_symlink() or archived.stat().st_mode & 0o222 or json.loads(archived.read_bytes()) != manifest:
                    raise ValueError("stream generation collision")
            else:
                atomic_write_json(archived, manifest)
                seal_new_file(archived)
            _fsync_directory(namespace)
            temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
            try:
                with io.BufferedWriter(write_budget.open(temporary), buffer_size=1024**2) as stream:
                    stream.write(archived.read_bytes())
                seal_new_file(temporary)
                os.replace(temporary, path)
                _fsync_directory(path.parent)
            finally:
                temporary.unlink(missing_ok=True)
        stats.update(manifest=str(path), immutable_manifest=str(archived), rows=total,
                     current_payload_bytes=sum(p["bytes"] for p in proofs))
        commit_batch(archived, sealed_members)
        return stats
