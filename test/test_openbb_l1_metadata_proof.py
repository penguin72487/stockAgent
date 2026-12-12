import hashlib
import json
import sqlite3

import pytest

from scripts import openbb_l1_metadata_proof as proof


@pytest.mark.parametrize('physical_checked',[False,True])
@pytest.mark.parametrize('change',['capability','legacy_contract'])
def test_physical_capability_change_invalidates_only_physical_proofs(monkeypatch,physical_checked,change):
    c=sqlite3.connect(':memory:')
    row=dict(segment_id='segment',endpoint='e',output_path='segment.parquet',
             output_rows=2,output_bytes=100,schema_fingerprint='a'*64)
    signature=(1,2,100,4,5)
    first=proof.MetadataProofCache(c,contract='test',now_ns=100)
    first.record(row,signature,physical_checked=physical_checked,
                 physical_identity='b'*64 if physical_checked else None)
    first.finish([])
    warm=proof.MetadataProofCache(c,contract='test',now_ns=101)
    assert warm.reuse(row,signature,physical_required=physical_checked) is not None
    if change=='capability':
        capability=proof.physical_schema_capability()
        monkeypatch.setattr(proof,'physical_schema_capability',lambda:[*capability,'new_review'])
    else:
        body=c.execute(f'SELECT body FROM {proof.TABLE}').fetchone()[0]
        value=json.loads(body);value[0]=first.contract
        body=json.dumps(value,separators=(',',':')).encode()
        c.execute(f'UPDATE {proof.TABLE} SET body=?,sha256=?',(body,hashlib.sha256(body).hexdigest()));c.commit()
    current=proof.MetadataProofCache(c,contract='test',now_ns=102)
    assert (current.reuse(row,signature,physical_required=physical_checked) is None)==physical_checked
    c.close()
