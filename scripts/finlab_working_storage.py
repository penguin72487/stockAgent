"""Local FinLab receipt migration under the existing sync owner's kernel lock.

No SDK/API calls, re-dating, raw deletion or cold-storage admission. Every
changed head preserves its original receipt and source. Legacy large tables
use the same bounded source stream as the live converter.
"""
from __future__ import annotations

from datetime import UTC, datetime
import fcntl
import json
import os
from pathlib import Path
import time


def inherited_owner(root: Path, fd: int = 9) -> bool:
    try:
        info, expected = os.fstat(fd), (root/'.sync.lock').stat()
        if (info.st_dev,info.st_ino) != (expected.st_dev,expected.st_ino):
            return False
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        return True
    except (OSError,ValueError):
        return False


def migrate_local(root: Path, *, limit=32, seconds=30, maximum_file_bytes=256*1024**2) -> dict:
    from downloader.artifact_io import atomic_write_json
    from scripts.finlab_columnar import store_incremental_conversion
    from stockagent.data.finlab_acquisition_contract import read_receipt_bound_source
    from stockagent.data.partitioned_parquet import ParquetSource,is_partition_manifest
    root=root.resolve();started=time.monotonic();changed=[];issues=[];deferred=[]
    for path in sorted((root/'receipts').glob('*.json')):
        if len(changed)>=limit or time.monotonic()-started>=seconds:
            break
        phase = 'read_receipt'
        try:
            body=path.read_bytes();previous=json.loads(body)
            key=previous['dataset']
            relative=previous.get('parquet_path')
            if not relative or is_partition_manifest(relative):
                continue
            logical=Path(relative)
            if logical.is_absolute() or '..' in logical.parts or logical.parts[:1]!=('datasets',):
                raise ValueError('legacy source path escapes FinLab datasets')
            phase = 'verify_original'
            source,receipt=read_receipt_bound_source(root,key,path)
            with ParquetSource(source) as snapshot:
                if snapshot.rows!=receipt.get('rows'):
                    raise ValueError('legacy row count differs')
                attrs=json.loads((snapshot.schema.metadata or {}).get(b'PANDAS_ATTRS',b'{}'))

                def convert(factory):
                    import pyarrow as pa
                    with factory(snapshot.schema) as writer:
                        for batch in snapshot.iter_batches(batch_size=65536, use_threads=False):
                            writer.write_table(pa.Table.from_batches([batch]))
                    return {}

                phase = 'stream_conversion'
                storage=store_incremental_conversion(key,root,source,receipt,converter=convert)['incremental_storage']
                storage['source_attrs']=attrs
                rows=snapshot.rows
            phase = 'publish_receipt'
            if path.read_bytes()!=body:
                raise ValueError('FinLab receipt changed during migration')
            updated={**receipt,**storage,'local_storage_migrated_at_utc':datetime.now(UTC).isoformat(),
                'original_source_parquet':{'path':relative,'sha256':receipt['sha256'],
                                           'bytes':receipt['parquet_size_bytes']}}
            atomic_write_json(path,updated)
            changed.append({'key':key,'rows':rows,'new_payload_bytes':storage['new_payload_bytes'],
                            'provider_calls':0})
        except (OSError,ValueError,KeyError,TypeError) as error:
            # Local errors only: no response bodies, tokens or remote URLs.
            issues.append({'receipt':path.name,'phase':phase,'error_type':type(error).__name__,
                           'reason':str(error)[:500]})
    remaining = []
    for path in sorted((root/'receipts').glob('*.json')):
        try:
            receipt = json.loads(path.read_bytes())
            source = receipt.get('parquet_path')
            if source and not is_partition_manifest(source):
                remaining.append(path.name)
        except (OSError, ValueError, TypeError):
            remaining.append(path.name)
    result={'contract':'finlab_local_incremental_working_migration_v1',
        'observed_at_utc':datetime.now(UTC).isoformat(),'provider_calls':0,'data_files_removed':0,
        'migrated':changed,'issues':issues,'deferred':deferred,
        'remaining_receipts':remaining,'all_sources_migrated':not remaining and not issues}
    atomic_write_json(root/'local_storage_migration.json',result)
    return result
