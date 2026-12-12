import pyarrow as pa
import pytest

from stockagent.data.ordered_parquet_stream import write_ordered_stream
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data_sync.cache_capacity import GenerationWriteBudget


def publish(table, path, *, batch_size, before_commit=None):
    with GenerationWriteBudget(32 * 1024**2) as budget:
        return write_ordered_stream(table.to_batches(max_chunksize=batch_size), table.schema,
            path, partition_rows=3, source_identity={"dataset": "test", "contract": "raw_v1"},
            write_budget=budget, before_commit=before_commit)


def test_stream_reblocking_reuses_unchanged_rows_and_retains_old_generation(tmp_path):
    old = pa.table({"date": ["raw", None, "duplicate", "duplicate", "last"],
                    "value": [-3.0, -0.0, None, 1.25, 9.0]})
    head = tmp_path / "facts.parquet.manifest.json"
    first = publish(old, head, batch_size=2)
    with ParquetSource(first["immutable_manifest"]) as source:
        assert source.read().equals(old)
    inode = head.stat().st_ino
    noop = publish(old, head, batch_size=4)
    assert noop["written_payload_bytes"] == 0
    assert noop["manifest_changed"] is False
    assert head.stat().st_ino == inode
    new = pa.concat_tables([old, pa.table({"date": ["new", "new2"], "value": [-1.0, 7.0]})])
    update = publish(new, head, batch_size=1)
    assert update["reused_rows"] == 3
    with ParquetSource(head) as source:
        assert source.read().equals(new)
    with ParquetSource(first["immutable_manifest"]) as source:
        assert source.read().equals(old)


def test_failed_or_changed_source_stream_keeps_the_accepted_head(tmp_path):
    table = pa.table({"value": list(range(9))})
    head = tmp_path / "facts.parquet.manifest.json"
    first = publish(table, head, batch_size=3)
    expected = head.read_bytes()

    def broken():
        yield table.slice(0, 3)
        raise OSError("interrupted producer")

    with GenerationWriteBudget(32 * 1024**2) as budget, pytest.raises(OSError):
        write_ordered_stream(broken(), table.schema, head, partition_rows=3,
            source_identity={"dataset": "test"}, write_budget=budget)
    assert head.read_bytes() == expected

    def changed():
        raise ValueError("source changed before commit")

    with pytest.raises(ValueError, match="source changed"):
        publish(pa.table({"value": list(range(10))}), head, batch_size=2, before_commit=changed)
    assert head.read_bytes() == expected


def test_stream_rejects_a_missing_historical_part_even_for_tail_only_change(tmp_path):
    table = pa.table({"value": list(range(9))})
    head = tmp_path / "facts.parquet.manifest.json"
    publish(table, head, batch_size=9)
    with ParquetSource(head) as source:
        member = source.members[0]
    member.unlink()
    with pytest.raises(FileNotFoundError):
        publish(pa.table({"value": list(range(10))}), head, batch_size=2)


def test_capacity_failure_leaves_no_new_partial_payload_or_changed_head(tmp_path):
    from stockagent.data_sync.cache_capacity import CapacityDeferred
    head = tmp_path / "facts.parquet.manifest.json"
    original = pa.table({"value":[1,2]})
    publish(original,head,batch_size=2)
    namespace=head.with_name(head.name+".parts")
    before=set(namespace.iterdir())
    receipt=head.read_bytes()
    changed=pa.table({"value":[3,4]})
    with pytest.raises(CapacityDeferred):
        with GenerationWriteBudget(100000) as budget:
            write_ordered_stream(changed.to_batches(),changed.schema,head,partition_rows=3,
                source_identity={"dataset":"test","contract":"raw_v1"},write_budget=budget)
    assert head.read_bytes()==receipt
    assert set(namespace.iterdir())==before
