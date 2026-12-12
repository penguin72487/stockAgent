"""Public channel reads keep original sessions, clocks and source fences."""
from datetime import datetime
import json
from pathlib import Path

from stockagent.live import tw_day_trade_published_signals as published
from test_tw_day_trade_published_signals import source  # noqa: F401


def both(source,day='2026-10-28',computed='2026-10-31'):
    add,_=source
    root,_,original=add(session=day)
    _,directory,pointer=add(session=computed,price_source='panel_close')
    path=directory/'summary.json'
    summary=json.loads(path.read_bytes())
    summary.update(execution_preview_only=True,price_data_date=day+' 13:30:00')
    path.write_text(json.dumps(summary))
    (root/'latest_reference.json').write_text(json.dumps(pointer))
    (root/'latest_signal.json').write_text(json.dumps(original))
    return root,directory,pointer


def test_weekend_close_calculation_coexists_with_original_session_signal(tmp_path,source,monkeypatch):
    both(source)
    monkeypatch.setattr(published,'dashboard_session_clock',lambda _:{'display_session_date':'2026-10-28'})
    now=datetime(2026,10,31,15,tzinfo=published._TAIPEI)
    result=published.build_published_signal_snapshot(repo_root=tmp_path,observed_at=now)
    assert result['modes'][0]['status']=='published' and len(result['rows'])==2
    ref=result['completed_reference']
    assert len(ref['rows'])==2 and ref['modes'][0]['price_data_date']=='2026-10-28'
    assert ref['modes'][0]['signal_ready_at'].startswith('2026-10-31')
    assert ref['modes'][0]['opening_execution_eligible'] is False
    assert ref['modes'][0]['public_signal_key']!=result['modes'][0]['public_signal_key']
    assert result['preopen_reference']=={'modes':[],'rows':[]}


def test_reference_corruption_cannot_hide_good_opening_and_warm_cache_rechecks_members(tmp_path,source,monkeypatch):
    root,directory,_=both(source)
    monkeypatch.setattr(published,'dashboard_session_clock',lambda _:{'display_session_date':'2026-10-28'})
    now=datetime(2026,10,31,15,tzinfo=published._TAIPEI)
    assert published.build_published_signal_snapshot(repo_root=tmp_path,observed_at=now)['completed_reference']['rows']
    weights=directory/'execution_weights.json'
    data=json.loads(weights.read_bytes());data['rows'][0]['target_weight']=float('nan')
    weights.write_text(json.dumps(data))
    result=published.build_published_signal_snapshot(repo_root=tmp_path,observed_at=now)
    assert len(result['rows'])==2 and result['completed_reference']['rows']==[]
    pointer=json.loads((root/'latest_signal.json').read_bytes())
    path=Path(pointer['summary_path'])
    summary=json.loads(path.read_bytes());summary['market']='other';path.write_text(json.dumps(summary))
    assert published.build_published_signal_snapshot(repo_root=tmp_path,observed_at=now)['rows']==[]
