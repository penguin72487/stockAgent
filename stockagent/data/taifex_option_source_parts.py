"""Incremental, source-only option rows; no inferred expiry or execution clock.

The immutable raw CSV/ZIP is the original. This bounded read view retains
duplicate records, source member/ordinal, nulls and the selected raw columns of
the common all-product reader. A source correction creates changed parts only.
"""
from __future__ import annotations

from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import shutil

import pyarrow as pa
import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from stockagent.data.tw_option_product_daily import iter_option_product_daily_batches
from stockagent.data.tw_public_incremental import table_content_sha256

CONTRACT = 'taifex_option_source_ordered_parts_v1'


def _verified(root, record):
    """Every reused part remains bound to bytes, rows and the exact source."""
    for part in record['parts']:
        relative = Path(part['path'])
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError('option source part escapes its root')
        path = root/relative
        if sha256_file(path) != part['sha256'] or pq.ParquetFile(path).metadata.num_rows != part['rows']:
            raise ValueError('option source part checksum/rows differ')
    return record


def materialize(root: Path, sources: list[dict]) -> dict:
    """Extend the existing acquisition owner; reuse accepted unchanged sources."""
    root = root.absolute()
    root.mkdir(parents=True,exist_ok=True)
    accepted=[]
    for source in sources:
        path, source_sha = Path(source['path']), source['sha256']
        identity = hashlib.sha256(str(path.absolute()).encode()).hexdigest()
        receipt = root/'sources'/identity/(source_sha+'.json')
        if receipt.is_file():
            record=json.loads(receipt.read_bytes())
            if record.get('contract') != CONTRACT or record.get('source_sha256') != source_sha:
                raise ValueError('option source-view identity differs')
            accepted.append(_verified(root,record))
            continue
        parts=[];rows=0
        for frame in iter_option_product_daily_batches(path,expected_sha256=source_sha):
            # The source digest is a virtual lineage column of this receipt;
            # keeping it out of physical rows permits unchanged prefix reuse.
            table=frame.drop('source_sha256').to_arrow().replace_schema_metadata(None)
            for begin in range(0,table.num_rows,65536):
                part=table.slice(begin,65536)
                value_sha=table_content_sha256(part)
                target=root/'parts'/value_sha[:2]/(value_sha+'.parquet')
                if not target.exists():
                    if shutil.disk_usage(root).free < 25*1024**3+3*part.nbytes:
                        raise OSError('option_source_view_headroom')
                    atomic_write_parquet(target,part,compression='zstd',durable=True)
                actual=pq.ParquetFile(target).read(use_threads=False)
                if table_content_sha256(actual) != value_sha:
                    raise ValueError('option source typed roundtrip differs')
                parts.append({'path':str(target.relative_to(root)),'sha256':sha256_file(target),
                              'rows':part.num_rows,'values_sha256':value_sha,'bytes':target.stat().st_size})
                rows+=part.num_rows
        # Exhausting the shared iterator verifies the original source again.
        record={'contract':CONTRACT,'source_path':str(path.absolute()),'source_sha256':source_sha,
            'rows':rows,'parts':parts,'training_ready':False,
            'expiry_inferred':False,'source_observation_completeness_verified':False}
        atomic_write_json(receipt,record)
        accepted.append(record)
    result={'contract':CONTRACT,'state':'verified_source_view','sources':accepted,
        'rows':sum(x['rows'] for x in accepted),'training_ready':False,'expiry_inferred':False,
        'source_observation_completeness_verified':False,'observed_at_utc':datetime.now(UTC).isoformat()}
    atomic_write_json(root/'current.json',result)
    return result


def iter_tables(root: Path, receipt: dict):
    if receipt.get('contract') != CONTRACT:
        raise ValueError('unknown option source-view contract')
    _verified(root,receipt)
    for part in receipt['parts']:
        table=pq.ParquetFile(root/part['path']).read(use_threads=False)
        yield table.append_column('source_sha256',pa.array([receipt['source_sha256']]*len(table)))
