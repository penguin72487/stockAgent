"""Explicit Parquet reader adapter for physical files and source manifests.

This module does not monkeypatch Arrow. Unenrolled paths/file-like objects
retain Arrow's exact reader/writer implementation. A logical source uses its
verified member inventory and never relies on directory globs.
"""
from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as _pq

from stockagent.data.partitioned_parquet import ParquetSource, is_partition_manifest, resolve_source
from stockagent.data.working_parquet import resolve_working_source


def _resolve(path):
    if not isinstance(path, (str, Path)):
        return path, False
    source = resolve_source(resolve_working_source(path))
    return source, is_partition_manifest(source)


def read_table(source, *, columns=None, filters=None, memory_map=False, **kwargs):
    path, logical = _resolve(source)
    if not logical:
        return _pq.read_table(path, columns=columns, filters=filters, memory_map=memory_map, **kwargs)
    unsupported = set(kwargs) - {'use_threads', 'pre_buffer', 'buffer_size', 'partitioning'}
    if unsupported:
        raise ValueError(f'unsupported logical Parquet reader options: {sorted(unsupported)}')
    with ParquetSource(path) as snapshot:
        return snapshot.table(columns=columns, filters=filters)


def read_schema(where, **kwargs):
    path, logical = _resolve(where)
    if not logical:
        return _pq.read_schema(path, **kwargs)
    with ParquetSource(path) as snapshot:
        return snapshot.schema


def read_metadata(where, **kwargs):
    path, logical = _resolve(where)
    if not logical:
        return _pq.read_metadata(path, **kwargs)
    with ParquetSource(path) as snapshot:
        return snapshot.metadata


class _LogicalParquetFile:
    def __init__(self, path):
        self.source = ParquetSource(path)
        self.schema_arrow = self.source.schema
        self.metadata = self.source.metadata
        self.schema = self.metadata.schema
        self.num_row_groups = self.metadata.num_row_groups

    def read(self, columns=None, use_threads=True, **kwargs):
        if kwargs:
            raise ValueError('unsupported logical Parquet file read options')
        return self.source.read(columns=columns, use_threads=use_threads)

    def iter_batches(self, batch_size=65536, columns=None, use_threads=True, row_groups=None):
        if row_groups is None:
            yield from self.source.iter_batches(batch_size=batch_size, columns=columns, use_threads=use_threads)
        else:
            for index in row_groups:
                yield from self.read_row_group(index, columns=columns, use_threads=use_threads).to_batches(max_chunksize=batch_size)

    def read_row_group(self, i, columns=None, use_threads=True):
        if type(i) is not int or not 0 <= i < self.num_row_groups:
            raise IndexError('logical Parquet row group index out of bounds')
        self.source.verify()
        for path, footer in zip(self.source.members, self.source.member_footers, strict=True):
            if i < footer.num_row_groups:
                with _pq.ParquetFile(path, metadata=footer) as parquet:
                    table = parquet.read_row_group(i, columns=columns, use_threads=use_threads)
                self.source.verify()
                return table.replace_schema_metadata(self.schema_arrow.metadata)
            i -= footer.num_row_groups
        raise IndexError('logical Parquet row group index out of bounds')

    def read_row_groups(self, row_groups, columns=None, use_threads=True):
        tables = [self.read_row_group(i, columns=columns, use_threads=use_threads) for i in row_groups]
        if tables:
            return pa.concat_tables(tables)
        schema = self.schema_arrow if columns is None else pa.schema(
            [self.schema_arrow.field(name) for name in columns], metadata=self.schema_arrow.metadata)
        return pa.Table.from_batches([], schema=schema)

    def close(self, force=False):
        self.source.verify()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        if exc_type is None:
            self.source.verify()


def ParquetFile(source, *args, **kwargs):
    path, logical = _resolve(source)
    if not logical:
        return _pq.ParquetFile(path, *args, **kwargs)
    if args or set(kwargs) - {'memory_map', 'pre_buffer', 'buffer_size'}:
        raise ValueError('unsupported logical ParquetFile constructor options')
    return _LogicalParquetFile(path)


def __getattr__(name):
    return getattr(_pq, name)
