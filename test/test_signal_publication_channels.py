"""Paper target != completed-close reference; preserve both real clocks."""
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import json
import threading
from types import SimpleNamespace

import pytest

from stockagent.live.signal_artifacts import signal_publication_pointer


def opening():
    return {'execution_mode':'tw_day_trade','day_trade_model_observation':'session_open',
        'live_session_open_feature_applied':True,'execution_preview_only':True,
        'price_source':'shared_opening_snapshot',
        'signal_price_contract':{'model_observation':'session_open','opening_execution_eligible':True}}


@pytest.mark.parametrize('change', [{},{'execution_preview_only':False},{'execution_mode':'naive'},
    {'execution_mode':'tw_overnight'},{'live_session_open_feature_applied':False},
    {'signal_price_contract':{}},{'price_source':'panel_close'},
    {'counterfactual_signal_regeneration':True},{'simulation_replay':True}])
def test_publication_channel_uses_real_opening_contract_not_preview_flag(change):
    summary={**opening(),**change}
    expected='latest_reference.json' if any(key in change for key in (
        'live_session_open_feature_applied','signal_price_contract','price_source',
        'counterfactual_signal_regeneration','simulation_replay')) else 'latest_signal.json'
    before=deepcopy(summary)
    assert signal_publication_pointer(summary)==expected
    assert summary==before


def test_producer_keeps_opening_reference_and_delayed_completion_independent(tmp_path):
    from stockagent.live import signal_engine as engine
    first={'signal_id':'open','artifact_complete':False}
    ref={'signal_id':'close','artifact_complete':False}
    live=engine._publish_signal_pointer(tmp_path,opening(),first)
    original=live.read_bytes()
    reference=engine._publish_signal_pointer(tmp_path,{**opening(),'price_source':'panel_close'},ref)
    assert reference.name=='latest_reference.json' and live.read_bytes()==original
    assert engine._complete_latest_signal_pointer(reference,ref)
    assert live.read_bytes()==original
    newer={'signal_id':'open-2','artifact_complete':False}
    engine._publish_signal_pointer(tmp_path,opening(),newer)
    assert not engine._complete_latest_signal_pointer(live,first)
    assert json.loads(live.read_bytes())['signal_id']=='open-2'


def test_opening_revision_checks_exact_parent_inside_lease(tmp_path):
    from stockagent.live import signal_engine as engine
    from stockagent.live.signal_artifacts import OpeningSignalParentChanged

    summary = {**opening(), "opening_signal_revision": {"parent_signal_id": "one"}}
    candidate = {"market": "a", "signal_id": "two"}
    with pytest.raises(OpeningSignalParentChanged):
        engine._publish_signal_pointer(tmp_path, summary, candidate)
    head = engine._publish_signal_pointer(tmp_path, opening(), {"market": "a", "signal_id": "one"})
    engine._publish_signal_pointer(tmp_path, summary, candidate)
    written = head.read_bytes()
    with pytest.raises(OpeningSignalParentChanged):
        engine._publish_signal_pointer(tmp_path, summary, {"market": "a", "signal_id": "stale"})
    assert head.read_bytes() == written


def test_slow_durable_head_is_per_root_not_global(tmp_path, monkeypatch):
    from stockagent.live import signal_engine as engine
    from stockagent.live.signal_artifacts import OpeningSignalParentChanged

    initial = {"market": "a", "signal_id": "one"}
    first = tmp_path / "first"
    other = tmp_path / "other"
    head = engine._publish_signal_pointer(first, opening(), initial)
    base = engine._atomic_write_json
    writing, released = threading.Event(), threading.Event()
    def slow_first(path, data, **kwargs):
        if path == head and data["signal_id"] == "two":
            writing.set()
            assert released.wait(5)
        base(path, data, **kwargs)
    monkeypatch.setattr(engine, "_atomic_write_json", slow_first)
    revision = {**opening(), "opening_signal_revision": {"parent_signal_id": "one"}}
    with ThreadPoolExecutor(max_workers=3) as pool:
        pending = pool.submit(engine._publish_signal_pointer, first, revision, {**initial, "signal_id": "two"})
        assert writing.wait(3)
        try:
            separate = pool.submit(engine._publish_signal_pointer, other, opening(), {"market": "b", "signal_id": "x"})
            assert json.loads(separate.result(timeout=2).read_bytes())["signal_id"] == "x"
            stale = pool.submit(engine._publish_signal_pointer, first, revision, {**initial, "signal_id": "three"})
        finally:
            released.set()
        pending.result(timeout=2)
        with pytest.raises(OpeningSignalParentChanged, match="admitted parent"):
            stale.result(timeout=2)
    assert json.loads(head.read_bytes())["signal_id"] == "two"


def test_file_sync_failure_leaves_old_head_and_removes_only_owned_temporary(tmp_path, monkeypatch):
    from stockagent.live import signal_engine as engine

    head = engine._publish_signal_pointer(tmp_path, opening(), {"market": "a", "signal_id": "one"})
    previous = head.read_bytes()
    writes = {}
    engine._atomic_write_compact_json(tmp_path / "weights.json", {"rows": []}, timings=writes)
    assert writes["encoded_bytes"] == (tmp_path / "weights.json").stat().st_size
    assert all(writes[key] >= 0 for key in ("file_sync_ms", "directory_sync_ms", "encode_ms"))
    def fail_sync(_fd):
        raise OSError("durability fault")
    monkeypatch.setattr(engine.os, "fsync", fail_sync)
    with pytest.raises(OSError, match="durability fault"):
        engine._publish_signal_pointer(tmp_path, opening(), {"market": "a", "signal_id": "two"})
    assert head.read_bytes() == previous
    assert not list(tmp_path.glob("*.tmp"))


def test_discord_latest_calculation_reads_reference_without_redirecting_executor(tmp_path,monkeypatch):
    from services.discord_bot import bot
    root=tmp_path/'signals';root.mkdir()
    for name,identity,stamp in (('latest_signal.json','open','2026-10-28T09:00:02+08:00'),
                               ('latest_reference.json','ref','2026-10-28T14:00:02+08:00')):
        directory=root/identity;directory.mkdir()
        path=directory/'summary.json';path.write_text(json.dumps({'market':'m','signal_id':identity}))
        (root/name).write_text(json.dumps({'schema_version':2,'market':'m','signal_id':identity,
            'artifact_published_at':stamp,'artifact_complete':True,'summary_path':str(path)}))
    cfg=SimpleNamespace(market='m',live_output_dir=str(root),model_auto_deploy=False,
        model_scoped_live_output=False,day_trade_simulation_enabled=True)
    bot._LATEST_SIGNAL_CACHE.clear()
    original=(root/'latest_signal.json').read_bytes()
    assert bot._latest_market_signal(cfg)[1]['signal_id']=='ref'
    assert (root/'latest_signal.json').read_bytes()==original
