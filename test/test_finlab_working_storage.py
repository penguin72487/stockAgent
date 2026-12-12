from datetime import UTC,datetime
import json

import pyarrow as pa

from downloader.artifact_io import atomic_write_parquet,sha256_file
from scripts.finlab_working_storage import migrate_local,inherited_owner
from stockagent.data.partitioned_parquet import read_table
from stockagent.data.finlab_acquisition_contract import safe_stem


def test_local_migration_never_redownloads_redates_or_deletes(tmp_path):
    root=tmp_path;key='monthly_revenue:當月營收'
    original=pa.table({'source_index':['2014-M01','2014-M02'],'2330':[-1.,None]})
    data=root/'datasets/old.parquet';atomic_write_parquet(data,original)
    receipt=root/'receipts'/(safe_stem(key)+'.json');receipt.parent.mkdir()
    old={'dataset':key,'status':'downloaded_unverified_for_pit','rows':2,
         'parquet_path':'datasets/old.parquet','sha256':sha256_file(data),'parquet_size_bytes':data.stat().st_size,
         'source_checked_at_utc':'2026-10-01T00:00:00+00:00','publication_time_status':'not_verified'}
    receipt.write_text(json.dumps(old));original_bytes=data.read_bytes()
    result=migrate_local(root)
    assert result['provider_calls']==result['data_files_removed']==0
    assert len(result['migrated'])==1 and not result['issues']
    updated=json.loads(receipt.read_bytes())
    assert updated['source_checked_at_utc']==old['source_checked_at_utc']
    assert updated['original_source_parquet']['sha256']==old['sha256']
    assert read_table(root/updated['parquet_path']).equals(original)
    assert data.read_bytes()==original_bytes
    assert migrate_local(root)['migrated']==[]
    assert inherited_owner(root,123456) is False
