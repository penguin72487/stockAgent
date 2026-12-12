import json

import pytest

from scripts import migrate_source_working_storage as maintenance


@pytest.mark.parametrize('recovers',[True,False])
def test_finite_maintenance_waits_without_holding_provider_locks_or_spending_turns(tmp_path,monkeypatch,recovers):
    from scripts import check_outside_tw_opening_resource_window as gate
    monkeypatch.setattr(gate,'evaluate',lambda *_a,**_k:{'allowed':True})
    monkeypatch.setattr(maintenance,'REPO',tmp_path)
    ticks = [0.]
    calls = []
    def convert(root,**_kwargs):
        calls.append(root.name)
        ready = recovers and ticks[0]>=1
        return {'root':root.name,'state':'bounded_conversion_observed' if ready else 'capacity_deferred',
                'migrated':int(ready),'provider_calls':0,'source_files_removed':0}
    monkeypatch.setattr(maintenance,'convert',convert)
    monkeypatch.setattr(maintenance.time,'monotonic',lambda:ticks[0])
    monkeypatch.setattr(maintenance.time,'sleep',lambda seconds:ticks.__setitem__(0,ticks[0]+seconds))
    output = tmp_path/'maintenance.json'
    code = maintenance.main(['--apply','--roots','data_coinmetrics_community','--workers','1',
        '--rounds','1','--seconds','1','--capacity-wait-seconds','1','--max-wait-seconds','2',
        '--output',str(output)])
    result = json.loads(output.read_bytes())
    assert result['provider_calls'] == result['source_files_removed'] == 0
    if recovers:
        assert code == 0 and len(calls) == 2 and result['turns_completed'] == 1
        assert result['capacity_wait_seconds'] == 1 and result['roots'][0]['migrated'] == 1
    else:
        assert code == 75 and result['wait_budget_exhausted']
        assert result['turns_completed'] == 0 and result['capacity_wait_seconds'] == 2
