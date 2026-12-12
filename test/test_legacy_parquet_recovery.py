import hashlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.data.legacy_parquet_recovery import legacy_snapshot
from stockagent.data.partitioned_parquet import read_table,ParquetSource
from stockagent.data.working_parquet import migrate_existing_tables,reference_path


@pytest.mark.parametrize('trailer',[b'1',b'R1',b'\x00\xff'])
def test_small_trailer_recovery_preserves_every_value_metadata_and_original_byte(tmp_path,trailer):
    path=tmp_path/'source.parquet'
    table=pa.table({'raw':[-2.0,None,-0.0,3.5],'date':['2014-01-02']*4}).replace_schema_metadata(
        {b'observed_at_utc':b'2020-01-02T00:00:00Z'})
    pq.write_table(table,path)
    valid=path.read_bytes();path.write_bytes(valid+trailer);damaged=path.read_bytes()
    result=migrate_existing_tables([path],source_identity={'provider':'test'})
    assert len(result['migrated'])==1 and not result['issues']
    assert path.read_bytes()==damaged
    assert read_table(path).equals(table,check_metadata=True)
    with ParquetSource(path) as current:
        identity=current.manifest['source_identity']
        assert identity['migration_original_sha256']==hashlib.sha256(damaged).hexdigest()
        proof=identity['legacy_framing_recovery']
        assert proof['complete_prefix_bytes']==len(valid) and proof['retained_trailing_byte_hex']==trailer.hex()
        assert proof['original_modified'] is False
    assert result['provider_calls']==result['data_files_removed']==0


@pytest.mark.parametrize('trailer',[b'123',b'additional table',b'PAR1'])
def test_recovery_refuses_unknown_or_long_trailers_without_publishing(tmp_path,trailer):
    path=tmp_path/'source.parquet';pq.write_table(pa.table({'raw':[None,-1]}),path)
    path.write_bytes(path.read_bytes()+trailer);before=path.read_bytes()
    result=migrate_existing_tables([path],source_identity={'provider':'test'})
    assert not result['migrated'] and result['issues']
    assert path.read_bytes()==before and not reference_path(path).exists()


def test_source_replacement_during_recovered_read_fails_the_generation_fence(tmp_path):
    path=tmp_path/'source.parquet';pq.write_table(pa.table({'raw':[-1,None]}),path)
    path.write_bytes(path.read_bytes()+b'1')
    with pytest.raises(OSError,match='changed during'):
        with legacy_snapshot(path) as snapshot:
            replacement=tmp_path/'replacement.parquet'
            pq.write_table(pa.table({'raw':[9,None]}),replacement)
            replacement.replace(path)
            list(snapshot.iter_batches(batch_size=8,use_threads=False))
