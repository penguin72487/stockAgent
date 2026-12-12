"""Reindex only acknowledged originals, without changing any financial facts."""
from copy import deepcopy
import json
import pytest

from scripts import reconcile_tw_signal_publications as repair
from test_tw_day_trade_published_signals import source  # noqa: F401


@pytest.mark.parametrize('damage',[None,'identity','unconsumed','late_pointer','naive','reference','nonfinite'])
def test_opening_index_reconstruction_requires_original_artifact_ack(source,tmp_path,damage):
    add,_=source
    root,directory,pointer=add()
    path=directory/'summary.json'
    summary=json.loads(path.read_bytes())
    summary.update(signal_started_at='2026-10-28T09:00:00+08:00',
        artifact_published_at='2026-10-28T09:00:02+08:00',
        execution_pointer_written_at='2026-10-28T09:00:03+08:00',
        artifact_completed_at='2026-10-28T09:00:04+08:00')
    mode={'market':'m','signal_id':pointer['signal_id'],'session_date':'2026-10-28',
        'signal_source_path':str(path),'signal_at':'2026-10-28T09:00:04+08:00',
        'processed_signal_ids':[pointer['signal_id']]}
    if damage=='identity':summary['market']='foreign'
    if damage=='unconsumed':mode['processed_signal_ids']=[]
    if damage=='late_pointer':summary['execution_pointer_written_at']='2026-10-28T09:00:05+08:00'
    if damage=='naive':summary['signal_ready_at']='2026-10-28T09:00:01'
    if damage=='reference':summary['price_source']='panel_close'
    if damage=='nonfinite':
        weights=directory/'execution_weights.json'
        data=json.loads(weights.read_bytes());data['rows'][0]['target_weight']=float('nan')
        weights.write_text(json.dumps(data))
    path.write_text(json.dumps(summary))
    before=deepcopy(mode);original=path.read_bytes()
    if damage:
        with pytest.raises(ValueError):repair.opening_pointer(mode,root,tmp_path)
    else:
        result,proofs,count=repair.opening_pointer(mode,root,tmp_path)
        assert result['signal_id']==pointer['signal_id']
        assert result['artifact_published_at']==summary['artifact_published_at']
        assert len(proofs)==2 and count==3
    assert mode==before and path.read_bytes()==original
