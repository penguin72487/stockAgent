from __future__ import annotations

from pathlib import Path
from datetime import date
import pytest

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from stockagent.data.columnar_lake import (
    SourceFileContract,
    compact_parquet_files,
    source_signature,
    read_daily_projection,
)


@pytest.mark.parametrize('engine',['arrow','polars','duckdb'])
def test_daily_projection_keeps_exact_source_values_and_string_identity(tmp_path,engine):
    source=tmp_path/'real-shape.parquet'
    table=pa.table({'date':[date(2026,10,1),date(2026,10,2),date(2026,10,2)],
                    'symbol':['0050','0050','2330'],'close':[123.456789,None,float('nan')]})
    pq.write_table(table,source)
    actual=read_daily_projection(source,columns=['symbol','close'],symbols=['0050'],
                                 start_date=date(2026,10,2),end_date=date(2026,10,2),engine=engine,duckdb_threads=1)
    assert actual.to_pylist()==[{'symbol':'0050','close':None}]
    quoted=read_daily_projection(source,columns=['symbol','close'],symbols=["0050' OR true --"],
                                 start_date=date(2026,10,1),engine=engine,duckdb_threads=1)
    assert quoted.num_rows==0
    finite=read_daily_projection(source,columns=['symbol','close'],symbols=['0050'],
                                 start_date=date(2026,10,1),end_date=date(2026,10,1),engine=engine,duckdb_threads=1)
    assert finite['close'][0].as_py()==123.456789


@pytest.mark.parametrize('engine',['arrow','polars','duckdb'])
def test_daily_projection_reads_current_working_generation_in_all_engines(tmp_path,engine):
    from stockagent.data.working_parquet import store_table
    source = tmp_path/'current.parquet'
    original = pa.table({'date':[date(2026,10,1)],'symbol':['0050'],'close':[1.]})
    pq.write_table(original,source)
    latest = pa.table({'date':[date(2026,10,1),date(2026,10,2)],
                      'symbol':['0050','0050'],'close':[2.,None]})
    store_table(source,latest,source_identity={'provider':'test'},partition_rows=1)
    actual = read_daily_projection(source,columns=['symbol','close'],symbols=['0050'],
        start_date=date(2026,10,1),engine=engine,duckdb_threads=1)
    assert actual.to_pylist() == [{'symbol':'0050','close':2.},{'symbol':'0050','close':None}]


def test_daily_projection_does_not_reinterpret_timestamp_or_numeric_symbol(tmp_path):
    source=tmp_path/'wrong-grain.parquet'
    pq.write_table(pa.table({'date':['2026-10-01'],'symbol':['0050']}),source)
    with pytest.raises(ValueError,match='reinterpret'):
        read_daily_projection(source,columns=['symbol'],symbols=['0050'],start_date=date(2026,10,1))
    with pytest.raises(ValueError,match='strings'):
        read_daily_projection(source,columns=['symbol'],symbols=[50],start_date=date(2026,10,1))


def test_native_compaction_proofs_bind_members_and_the_logical_head(tmp_path):
    from stockagent.data.columnar_lake import observe_source_metadata, verify_source_metadata_proofs
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.data.working_parquet import store_table
    source = tmp_path/'native.parquet'
    first = pa.table({'value':[1., None, -2.]})
    store_table(source,first,source_identity={'provider':'test'},partition_rows=2)
    proof = observe_source_metadata(source)
    verify_source_metadata_proofs([source],[proof])
    assert proof.payload_bytes == sum(p.stat().st_size for p in ParquetSource(source).members)
    receipt = compact_parquet_files([source],tmp_path/'compacted.parquet',threads=1,
                                   source_metadata_proofs=[proof])
    assert receipt.source_rows == 3 and receipt.source_bytes == proof.payload_bytes
    store_table(source,pa.table({'value':[1., None, -2., 4.]}),source_identity={'provider':'test'})
    with pytest.raises(RuntimeError,match='invalid source metadata proof'):
        verify_source_metadata_proofs([source],[proof])
    # Advancing the reference in the last publication callback must also
    # reject the candidate, including compactions without cached metadata.
    def advance():
        store_table(source,pa.table({'value':[9.]}),source_identity={'provider':'test'})
    target = tmp_path/'must-not-publish.parquet'
    with pytest.raises((RuntimeError,ValueError),match='changed'):
        compact_parquet_files([source],target,threads=1,before_publish=advance)
    assert not target.exists()


def test_daily_duckdb_relation_keeps_float_bits_uint64_nulls_and_bound_predicates(tmp_path):
    import numpy as np
    import pyarrow.compute as pc
    import warnings
    bits=np.array([0,0x8000000000000000,1,0x7ff8000000000001,0x3ff0000000000000],dtype=np.uint64)
    source=tmp_path/'exact-values.parquet'
    table=pa.table({'date':[date(2026,10,1)]*len(bits),'symbol':['0050']*len(bits),
        'close':pa.array(bits.view(np.float64),mask=np.array([False,False,False,False,True])),
        'quantity':pa.array([2**64-1,0,2,3,4],type=pa.uint64())})
    pq.write_table(table,source)
    with duckdb.connect() as reference:
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore',message='Arrow output on a DB-API result.*')
            expected=reference.execute('SELECT symbol,close,quantity FROM read_parquet(?) '
                'WHERE "date">=? AND symbol IN (?)',[str(source),date(2026,10,1),'0050']).to_arrow_table()
    actual=read_daily_projection(source,columns=['symbol','close','quantity'],symbols=['0050'],
        start_date=date(2026,10,1),engine='duckdb')
    assert actual.schema==expected.schema
    assert actual['quantity'].to_pylist()==expected['quantity'].to_pylist()
    assert pc.is_null(actual['close']).to_pylist()==pc.is_null(expected['close']).to_pylist()
    assert (pc.drop_null(actual['close']).combine_chunks().view(pa.uint64()).to_pylist()
            ==pc.drop_null(expected['close']).combine_chunks().view(pa.uint64()).to_pylist())


def test_source_signature_is_order_independent_and_contract_sensitive() -> None:
    first = SourceFileContract("a", "/a", 2, 100, 10)
    second = SourceFileContract("b", "/b", 3, 200, 20)
    assert source_signature([first, second]) == source_signature([second, first])
    changed = SourceFileContract("b", "/b", 4, 200, 20)
    assert source_signature([first, second]) != source_signature([first, changed])


def test_compact_parquet_files_unions_schema_and_validates_three_engines(
    tmp_path: Path,
) -> None:
    first = tmp_path / "first.parquet"
    second = tmp_path / "second.parquet"
    output = tmp_path / "compact" / "segment.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"date": "2024-01-01", "close": 1.0},
                {"date": "2024-01-02", "close": 2.0},
            ]
        ),
        first,
        compression="snappy",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [{"date": "2024-01-03", "close": 3.0, "volume": 100}]
        ),
        second,
        compression="snappy",
    )

    receipt = compact_parquet_files(
        [first, second],
        output,
        expected_rows=3,
        threads=1,
        memory_limit="512MB",
        row_group_size_rows=2,
    )

    assert receipt.source_files == 2
    assert receipt.source_rows == receipt.output_rows == 3
    assert receipt.pyarrow_rows == receipt.polars_rows == receipt.duckdb_rows == 3
    assert receipt.compression == "zstd"
    assert receipt.compression_level == 3
    assert receipt.date_column == "date"
    assert receipt.min_date == "2024-01-01"
    assert receipt.max_date == "2024-01-03"
    assert output.is_file()
    assert not list(output.parent.glob(".*.tmp"))
    assert "volume" in pq.ParquetFile(output).schema_arrow.names
    assert pl.read_parquet(output).height == 3
    with duckdb.connect(":memory:") as connection:
        assert (
            connection.execute(
                "SELECT COUNT(*) FROM read_parquet(?)", [str(output)]
            ).fetchone()[0]
            == 3
        )
