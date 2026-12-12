from pathlib import Path

import pytest
import pyarrow as pa

from downloader.artifact_io import sha256_file
from stockagent.data import taifex_option_source_parts as parts


def source(path: Path, value='2'):
    path.write_bytes((
        '交易日期,契約,到期月份(週別),履約價,買賣權,開盤價,收盤價,結算價,成交量,交易時段\n'
        f'2004/01/27,TXO,200401,6000,買權,1,{value},2,8,一般\n'
        f'2004/01/27,TXO,200401,6000,買權,1,{value},2,8,一般\n'
    ).encode('cp950'))
    return {'path':str(path),'sha256':sha256_file(path)}


def test_original_rows_survive_expiry_conflict_and_incremental_reuse(tmp_path):
    raw=tmp_path/'2004.csv';root=tmp_path/'parts'
    first=parts.materialize(root,[source(raw)])
    assert first['rows']==2
    assert first['training_ready'] is False and first['expiry_inferred'] is False
    rows=pa.concat_tables(list(parts.iter_tables(root,first['sources'][0]))).to_pylist()
    assert rows[0]['series']=='200401' and rows[0]['date'].isoformat()=='2004-01-27'
    assert [r['source_record_ordinal'] for r in rows]==[1,2]
    payload=root/first['sources'][0]['parts'][0]['path'];original=payload.read_bytes()
    repeated=parts.materialize(root,[source(raw)])
    assert repeated['sources']==first['sources']
    changed=parts.materialize(root,[source(raw,'3')])
    assert payload.read_bytes()==original
    assert changed['sources'][0]['parts']!=first['sources'][0]['parts']
    payload.write_bytes(b'broken')
    with pytest.raises(ValueError,match='checksum'):
        parts.materialize(root,[source(raw)])
