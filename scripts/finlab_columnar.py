"""FinLab SDK boundary and shared Arrow/Polars storage primitives.

The upstream SDK owns its dataframe implementation. Convert once on entry;
our validation, aggregation and persistence never convert back to it. Source
metadata travels separately because Polars deliberately has no ``attrs``.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
import re

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from stockagent.data.finlab_acquisition_contract import INCREMENTAL_HISTORY_CONTRACT

PROCESSING_CONTRACT_VERSION = 1
PROCESSING_ENGINE = "polars_arrow_v1"
HISTORY_PARQUET_STORAGE_CONTRACT = "finlab_observed_wide_history_byte_planes_v1"


def restore_receipted_manifest(root, key, receipt):
    """Restore a damaged generation from its independently verified, byte-identical writer head."""
    import fcntl
    import hashlib
    import os
    from downloader.artifact_io import atomic_write_bytes, sha256_file
    from stockagent.data.finlab_acquisition_contract import safe_stem
    from stockagent.data.partitioned_parquet import MAX_MANIFEST_BYTES, ParquetSource
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash

    root = Path(root).resolve()
    rel = Path(str(receipt.get("parquet_path") or ""))
    schema_hash, digest = receipt.get("storage_schema_sha256"), receipt.get("sha256")
    if (receipt.get("dataset") != key or receipt.get("storage_contract_version") != 3
            or any(not isinstance(v, str) or not re.fullmatch("[a-f0-9]{64}", v) for v in (schema_hash, digest))):
        return False
    head = root / "datasets" / f"{safe_stem(key)}-{schema_hash[:24]}.parquet.manifest.json"
    archive = root / rel
    if (rel.is_absolute() or archive.parent != head.with_name(head.name + ".parts")
            or not re.fullmatch(r"generation_[a-f0-9]{64}\.json", rel.name)
            or archive.parent.resolve() != archive.parent or archive.is_symlink() or head.is_symlink()
            or not head.is_file() or not archive.parent.is_dir()):
        return False
    # A healthy generation needs only its small manifest check here. The regular
    # dataset reader and writer retain their full member validation.
    try:
        current = payload_info(archive)
        if (current["size"] == receipt.get("parquet_size_bytes") and current["size"] <= MAX_MANIFEST_BYTES
                and not current["mode"] & 0o222 and stable_payload_hash(archive, current) == digest):
            return False
    except FileNotFoundError:
        pass
    with (archive.parent / "writer.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            source = ParquetSource(head, verify_cache=False)
        except (ValueError, OSError, KeyError, pa.ArrowException):
            return False
        with source:
            if (source.byte_sha256 != digest or source.rows != receipt.get("rows")
                    or source.manifest["source_identity"].get("dataset") != key
                    or rel.name != f"generation_{source.manifest['manifest_sha256']}.json"
                    or source.before["size"] != receipt.get("parquet_size_bytes")):
                return False
            before = payload_info(archive) if archive.exists() else None
            if before and (before["size"] > MAX_MANIFEST_BYTES or before["uid"] != os.geteuid()):
                return False
            original = archive.read_bytes() if before else None
            if before and hashlib.sha256(original).hexdigest() == digest and not before["mode"] & 0o222:
                return False
            body = head.read_bytes()
            if hashlib.sha256(body).hexdigest() != digest:
                return False
            damaged_hash = hashlib.sha256(original).hexdigest() if before else "missing"
            evidence = root / "corrupt_parquet_evidence" / f"{digest}.{damaged_hash}"
            if evidence.resolve() != evidence:
                raise ValueError("FinLab manifest recovery evidence directory is redirected")
            evidence.mkdir(parents=True, exist_ok=True, mode=0o700)
            if original is not None:
                copy = evidence / "original.manifest.json"
                if not copy.exists():
                    atomic_write_bytes(copy, original, durable=True, mode=0o400)
                if copy.is_symlink() or sha256_file(copy) != damaged_hash:
                    raise ValueError("FinLab damaged manifest evidence failed readback")
            proof = {"dataset": key, "path": str(rel), "from": head.name,
                     "damaged_sha256": damaged_hash, "expected_sha256": digest}
            atomic_write_bytes(evidence / "recovery.json", json.dumps(proof).encode(), durable=True, mode=0o600)
            source.verify()
            if archive.is_symlink() or (payload_info(archive) if archive.exists() else None) != before:
                raise ValueError("FinLab manifest changed during local recovery")
            atomic_write_bytes(archive, body, durable=True, mode=0o444)
            if sha256_file(archive) != digest:
                raise OSError("FinLab restored manifest failed readback")
            return True


def _incremental_receipt_fields(key, root, previous, schema_hash, delta, attrs):
    import hashlib
    from downloader.artifact_io import atomic_write_json, sha256_file
    from stockagent.data.finlab_acquisition_contract import safe_stem
    source = Path(delta['immutable_manifest'])
    if previous.get('dataset') == key and previous.get('parquet_path'):
        payload = json.dumps(previous, ensure_ascii=False, sort_keys=True, default=str).encode()
        archive = root/'versions'/safe_stem(key)/(str(previous.get('sha256') or hashlib.sha256(payload).hexdigest())+'.json')
        if not archive.exists():
            atomic_write_json(archive, previous)
    return {'storage_contract_version':3, 'storage_format':delta['contract'],
        'parquet_path':str(source.relative_to(root.absolute())), 'sha256':sha256_file(source),
        'parquet_size_bytes':source.stat().st_size, 'source_attrs':attrs or {},
        'storage_schema_sha256':schema_hash, 'logical_payload_bytes':delta['current_payload_bytes'],
        'new_payload_bytes':delta['written_payload_bytes'], 'reused_rows':delta['reused_rows'],
        'written_rows':delta['written_rows']}


def store_incremental_conversion(key, root, source_path, previous, *, converter):
    """Run a bounded converter directly into immutable row parts, without a full temporary file."""
    import hashlib
    import shutil
    from stockagent.data.finlab_acquisition_contract import safe_stem
    from stockagent.data.ordered_parquet_sink import OrderedParquetSink
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.data_sync.cache_capacity import GenerationWriteBudget, acquisition_dispatch_status
    root, source_path = Path(root).absolute(), Path(source_path).absolute()
    source_before = source_path.stat()
    growth = max(1024**3, 8*source_before.st_size,
                 3*int(previous.get('logical_payload_bytes') or previous.get('parquet_size_bytes') or 0)) + 64*1024**2
    if shutil.disk_usage(root).free < 25*1024**3 + growth:
        raise OSError('finlab_source_write_headroom')
    if root == Path(__file__).resolve().parents[1]/'data_finlab':
        from stockagent.data.working_parquet import admit_source_growth
        capacity = admit_source_growth(root,growth)
        if capacity.get('state') != 'admitted':
            raise OSError('finlab_incremental_conversion_capacity_deferred')

    def unchanged():
        after = source_path.stat()
        if (source_before.st_dev, source_before.st_ino, source_before.st_size,
            source_before.st_mtime_ns, source_before.st_ctime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError('FinLab raw source changed during incremental conversion')

    writers, schema_hashes = [], []
    with GenerationWriteBudget(growth) as budget:
        def factory(schema):
            if writers:
                raise ValueError('FinLab converter must publish one ordered source stream')
            schema = schema.remove_metadata()
            schema_hash = hashlib.sha256(schema.serialize().to_pybytes()).hexdigest()
            pointer = root/'datasets'/f'{safe_stem(key)}-{schema_hash[:24]}.parquet.manifest.json'
            old = ParquetSource(pointer) if pointer.is_file() else None
            estimated_row_bytes = sum(8 if pa.types.is_floating(field.type) or pa.types.is_integer(field.type)
                                      else 32 for field in schema)
            target_rows = max(512, min(65536, 4*1024**2 // max(1, estimated_row_bytes)))
            from stockagent.data.partitioned_parquet import MAX_MEMBERS
            minimum_rows = max(1, (int(previous.get('rows') or 0) + MAX_MEMBERS - 1) // MAX_MEMBERS)
            required_grain = 1 << (minimum_rows-1).bit_length()
            grain = max(required_grain, old.manifest['partition_rows'] if old else 1 << (target_rows.bit_length()-1))
            if grain > 1024**2:
                raise ValueError('FinLab source exceeds bounded manifest layout')
            if old is not None and grain != old.manifest['partition_rows']:
                pointer = pointer.with_name(pointer.name.replace('.parquet.manifest.json', f'-r{grain}.parquet.manifest.json'))
            sink = OrderedParquetSink(pointer, schema, partition_rows=grain,
                source_identity={'contract':INCREMENTAL_HISTORY_CONTRACT, 'dataset':key},
                write_budget=budget, before_commit=unchanged)
            writers.append(sink)
            schema_hashes.append(schema_hash)
            return sink
        stats = converter(factory)
    if len(writers) != 1 or writers[0].result is None:
        raise ValueError('FinLab converter did not finish its source stream')
    unchanged()
    storage = _incremental_receipt_fields(key, root, previous, schema_hashes[0], writers[0].result, {})
    return {**stats, 'incremental_storage':storage}


def store_incremental_history(key: str, root: Path, table: pa.Table, previous: dict,
                              *, attrs: dict | None = None) -> dict:
    """Retain source row order/nulls, write only changed immutable row parts.

    SDK attributes describe a source response and belong to its receipt. They
    must not invalidate every unchanged data part when a check clock changes.
    Schema changes get their own typed lineage, preserving the older one.
    """
    import hashlib
    from downloader.artifact_io import atomic_write_json, sha256_file
    from stockagent.data.finlab_acquisition_contract import safe_stem
    from stockagent.data.partitioned_parquet import ParquetSource, write_partitioned_table
    from stockagent.data_sync.cache_capacity import GenerationWriteBudget
    import shutil
    table = canonical_arrow(table).replace_schema_metadata(None)
    schema_hash = hashlib.sha256(table.schema.serialize().to_pybytes()).hexdigest()
    pointer = root/'datasets'/f'{safe_stem(key)}-{schema_hash[:24]}.parquet.manifest.json'
    old = ParquetSource(pointer) if pointer.is_file() else None
    if old is not None:
        chunk_rows = old.manifest['partition_rows']
    elif key == 'price:成交股數':
        chunk_rows = 512
    else:
        # Thin event tables must not create thousands of tiny Parquets;
        # preserve the chosen power-of-two grain for this schema's lifetime.
        target = max(512,min(65536,int(4*1024**2/max(1,table.nbytes/max(1,table.num_rows)))))
        chunk_rows = 1 << (target.bit_length()-1)
    growth = 3*table.nbytes + 64*1024**2
    if shutil.disk_usage(root).free < 25*1024**3 + growth:
        raise OSError('finlab_source_write_headroom')
    # The original collector performs acquisition admission. This is source
    # storage, so it uses its bounded budget rather than a panel-cache quota.
    with GenerationWriteBudget(growth) as budget:
        delta = write_partitioned_table(table, pointer, period='rows', date_column=None,
            partition_rows=chunk_rows, previous_source=old, write_budget=budget,
            parquet_options={'compression':'zstd'},
            source_identity={'contract':INCREMENTAL_HISTORY_CONTRACT,'dataset':key})
    return _incremental_receipt_fields(key, root, previous, schema_hash, delta, attrs)


def history_period_slices(table: pa.Table, period: str) -> list[tuple[str, int, int]]:
    """Partition literal daily source labels without replacing or sorting them.

    The date prefix chooses storage only. The complete original index string,
    including subsecond/timezone text, remains in the returned table slices.
    Non-date, null or descending labels require their original storage path.
    """
    if period not in {"year", "month"}:
        raise ValueError("FinLab history period must be year or month")
    if "source_index" not in table.schema.names or table.schema.field("source_index").type != pa.string():
        raise ValueError("FinLab period storage requires literal string source_index labels")
    labels = table["source_index"]
    if labels.null_count:
        raise ValueError("FinLab period storage cannot fill null source labels")
    keys, previous = [], ""
    for label in labels.to_pylist():
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:[ T].+)?", label):
            raise ValueError("FinLab source label is not an ISO calendar label")
        datetime.fromisoformat(label)  # Validate only; never store this conversion.
        day = label[:10]
        if day < previous:
            raise ValueError("FinLab period storage cannot sort source observations")
        previous = day
        keys.append(label[:4 if period == "year" else 7])
    runs = pc.run_end_encode(pa.array(keys, type=pa.string()))
    begin, result = 0, []
    for key, end in zip(runs.values.to_pylist(), runs.run_ends.to_pylist(), strict=True):
        result.append((key, begin, end - begin))
        begin = end
    return result


def history_parquet_options(key: str, table: pa.Table) -> dict:
    """Apply only the full-table append layout qualified on this source grain.

    The observed volume grain has a string index and Float64 source columns.
    Its 4096-row/plain/byte-plane encoding qualified through complete cold
    reconstruction and three readers. Other prices, types and smaller groups
    must not inherit that result. Existing immutable files remain unchanged.
    """
    if (key == 'price:成交股數' and table.num_rows >= 4096 and table.num_columns >= 256
            and table.schema.field(0).name == 'source_index'
            and table.schema.field(0).type == pa.string()
            and all(field.type == pa.float64() for field in list(table.schema)[1:])):
        return {'row_group_size': 4096, 'use_dictionary': False, 'use_byte_stream_split': True}
    return {}


def source_attrs(frame) -> dict:
    attrs = getattr(frame, "attrs", None)
    return dict(attrs) if isinstance(attrs, dict) else {}


def to_polars(frame) -> pl.DataFrame:
    if isinstance(frame, pl.DataFrame):
        return frame
    if isinstance(frame, (pa.Table, pa.RecordBatch)):
        return pl.from_arrow(frame, rechunk=False)
    # This is the only third-party dataframe conversion boundary. No local
    # SDK mutation, dataframe copy or dataframe processing is performed here.
    if not hasattr(frame, "columns") or not hasattr(frame, "index"):
        raise TypeError("FinLab response was not a DataFrame or Arrow table")
    return pl.from_arrow(sdk_to_arrow(frame), rechunk=False)


def sdk_to_arrow(frame) -> pa.Table:
    """Zero-copy numeric buffers where the SDK's dtypes permit it."""
    labels = [str(name) for name in frame.columns]
    if len(set(labels)) != len(labels):
        raise ValueError("duplicate FinLab source field labels")
    return pa.Table.from_pandas(frame, preserve_index=False, nthreads=1)


def sdk_index_metadata(frame) -> dict:
    """Carry source labels, not a temporary dataframe of copied index values."""
    index = frame.index
    columns = ["source_index" if index.nlevels == 1 else f"source_index_{n}"
               for n in range(index.nlevels)]
    dtype = str(index.dtype)
    if index.nlevels == 1 and getattr(index.dtype, "kind", None) in {"i", "u"}:
        integers = pa.array(index, from_pandas=True)
        if not integers.null_count:
            return {"arrays": [pc.cast(integers, pa.string())], "columns": columns,
                    "integer_labels": integers, "dtype": dtype, "timestamp_index": False}
    return {"arrays": [pa.array([str(value) for value in index.get_level_values(n)], type=pa.string())
                       for n in range(index.nlevels)],
            "columns": columns, "labels": index, "dtype": dtype,
            "timestamp_index": getattr(index.dtype, "kind", None) == "M"}


def canonical_arrow(frame) -> pa.Table:
    table = (frame if isinstance(frame, pa.Table) else frame.to_arrow()
             if isinstance(frame, pl.DataFrame) else pa.Table.from_batches([frame])
             if isinstance(frame, pa.RecordBatch) else sdk_to_arrow(frame))
    fields = []
    for field in table.schema:
        dtype = field.type
        if pa.types.is_large_string(dtype):
            field = field.with_type(pa.string())
        elif pa.types.is_timestamp(dtype) and dtype.unit == "s":
            # Parquet reads seconds-precision timestamps back as milliseconds.
            # Promote exactly before hashing the schema and proving roundtrip.
            field = field.with_type(pa.timestamp("ms", tz=dtype.tz))
        fields.append(field)
    schema = pa.schema(fields, metadata=table.schema.metadata)
    return table.cast(schema, safe=True) if schema != table.schema else table


def write_parquet(frame, path: Path, *, attrs: dict | None = None,
                  row_group_size: int | None = None, use_dictionary: bool = True,
                  use_byte_stream_split: bool = False) -> None:
    if row_group_size is not None and (type(row_group_size) is not int
                                       or not 1 <= row_group_size <= 1024 * 1024):
        raise ValueError("FinLab Parquet row group size must be an integer in 1..1048576")
    if type(use_dictionary) is not bool or type(use_byte_stream_split) is not bool:
        raise ValueError("FinLab Parquet value encoding policies must be boolean")
    table = canonical_arrow(frame)
    metadata = dict(table.schema.metadata or {})
    metadata[b"finlab_processing_contract_version"] = str(PROCESSING_CONTRACT_VERSION).encode()
    if attrs:
        # Preserve the SDK's evidence just as the previous source objects did.
        metadata[b"PANDAS_ATTRS"] = json.dumps(attrs, ensure_ascii=False).encode()
    pq.write_table(table.replace_schema_metadata(metadata), path, compression="zstd",
                   row_group_size=row_group_size, use_dictionary=use_dictionary,
                   use_byte_stream_split=([f.name for f in table.schema if pa.types.is_floating(f.type)]
                                          if use_byte_stream_split else False))


def date_column(frame: pl.DataFrame, name: str = "trade_date") -> pl.Series:
    values = frame[name]
    if values.dtype == pl.Date:
        return values
    if isinstance(values.dtype, pl.Datetime):
        return values.dt.date()
    return values.cast(pl.String).str.to_date("%Y-%m-%d", strict=False)


def timestamp_bounds(frame: pl.DataFrame) -> tuple[str | None, str | None]:
    """Arrow scalars retain nanoseconds which Python datetime would truncate."""
    if frame.is_empty():
        return None, None
    bounds = pc.min_max(frame["timestamp"].to_arrow())
    return str(bounds["min"].as_py()), str(bounds["max"].as_py())
