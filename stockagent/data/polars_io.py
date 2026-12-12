"""Polars reads with explicit immutable provider-source references.

Physical Parquet keeps Polars' native path. Manifest reads use the public IO
source API with bounded Arrow batches, column projection and a full source
fence. Predicates stay in Polars, so cross-batch expressions keep their exact
semantics. This module does not modify the global Polars namespace.
"""
from __future__ import annotations

import glob
from pathlib import Path

import polars as pl
import pyarrow as pa

from stockagent.data.partitioned_parquet import ParquetSource, is_partition_manifest, resolve_source
from stockagent.data.working_parquet import DIRECTORY


def _from_source_arrow(value):
    """Retain Parquet's exact field names, including a provider's empty name.

    Polars' Arrow importer invents column_N for an empty name using its
    batch position. That alias is neither a Parquet field nor stable under
    projection, and can collide with a genuinely named column_N. An Arrow
    rename shares the arrays; only the transient names change on this path.
    """
    names = value.schema.names
    if "" not in names:
        return pl.from_arrow(value)
    frame = pl.from_arrow(value.rename_columns([str(i) for i in range(len(names))]))
    frame.columns = names
    return frame


def _sources(source):
    if not isinstance(source, (str, Path, list, tuple)):
        return None
    values = list(source) if isinstance(source, (list, tuple)) else [source]
    paths, logical = [], False
    for value in values:
        if not isinstance(value, (str, Path)) or '://' in str(value):
            return None
        text = str(value)
        if glob.has_magic(text):
            names = set(glob.glob(text, recursive=True))
            names.update(name.removesuffix('.source.json')
                         for name in glob.glob(text+'.source.json', recursive=True))
            names.update(name.removesuffix('.manifest.json')
                         for name in glob.glob(text+'.manifest.json', recursive=True))
            names = sorted(name for name in names if DIRECTORY not in Path(name).parts
                           and not any(p.endswith('.manifest.json.parts') for p in Path(name).parts))
        else:
            names = [text]
        for name in names:
            path = resolve_source(name)
            logical |= is_partition_manifest(path)
            paths.append(path)
    return (list(dict.fromkeys(paths)), logical)


def read_parquet(source, *, columns=None, n_rows=None, **kwargs):
    sources = _sources(source)
    if sources is None or not sources[1]:
        return pl.read_parquet(source, columns=columns, n_rows=n_rows, **kwargs)
    supported = {'parallel', 'rechunk', 'low_memory', 'use_statistics', 'memory_map', 'glob',
                 'hive_partitioning', 'use_pyarrow'}
    if set(kwargs) - supported or kwargs.get('hive_partitioning'):
        raise ValueError('unsupported logical Polars read options')
    frames, remaining = [], n_rows
    for path in sources[0]:
        with ParquetSource(path) as snapshot:
            selected = ([snapshot.schema.names[index] for index in columns]
                        if columns and isinstance(columns[0], int) else columns)
            if remaining is None:
                frames.append(_from_source_arrow(snapshot.read(columns=selected)))
            else:
                for batch in snapshot.iter_batches(batch_size=65536, columns=selected):
                    count = min(remaining, batch.num_rows)
                    frames.append(_from_source_arrow(batch.slice(0, count)))
                    remaining -= count
                    if remaining <= 0:
                        break
            if remaining == 0:
                break
    if not frames:
        with ParquetSource(sources[0][0]) as snapshot:
            schema = snapshot.schema if columns is None else pa.schema([snapshot.schema.field(n) for n in columns])
            return _from_source_arrow(pa.Table.from_batches([], schema=schema))
    return pl.concat(frames)


def read_parquet_schema(source):
    sources = _sources(source)
    if sources is None or not sources[1]:
        return pl.read_parquet_schema(source)
    with ParquetSource(sources[0][0]) as snapshot:
        return _from_source_arrow(pa.Table.from_batches([], schema=snapshot.schema)).schema


def scan_parquet(source, **kwargs):
    sources = _sources(source)
    if sources is None or not sources[1]:
        return pl.scan_parquet(source, **kwargs)
    supported = {'parallel', 'rechunk', 'low_memory', 'use_statistics', 'cache', 'glob',
                 'hive_partitioning', 'n_rows'}
    if set(kwargs) - supported or kwargs.get('hive_partitioning'):
        raise ValueError('unsupported logical Polars scan options')
    from polars.io.plugins import register_io_source
    snapshots = [ParquetSource(path) for path in sources[0]]
    schema = _from_source_arrow(pa.Table.from_batches([], schema=snapshots[0].schema)).schema
    if any(not snapshot.schema.remove_metadata().equals(snapshots[0].schema.remove_metadata())
           for snapshot in snapshots[1:]):
        raise ValueError('logical Polars scan has incompatible source schemas')

    def batches(with_columns, predicate, n_rows, batch_size):
        if predicate is not None:
            raise ValueError('predicate crossed the logical source safety boundary')
        remaining = kwargs.get('n_rows') if n_rows is None else n_rows
        for snapshot in snapshots:
            snapshot.verify()
            try:
                for batch in snapshot.iter_batches(batch_size=batch_size or 65536,
                                                   columns=with_columns, use_threads=False):
                    frame = _from_source_arrow(batch)
                    if remaining is not None:
                        frame = frame.head(remaining)
                        remaining -= frame.height
                    yield frame
                    if remaining == 0:
                        return
            finally:
                snapshot.verify()

    lazy = register_io_source(batches, schema=schema, validate_schema=True, is_pure=True)
    # Keep global/rolling predicates outside the IO callback. Projection and
    # slice pushdown remain enabled; no full-history eager materialization.
    return lazy.map_batches(lambda frame: frame, predicate_pushdown=False, streamable=True)


def __getattr__(name):
    return getattr(pl,name)
