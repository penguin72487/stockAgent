"""CPU-only tests of the frozen Discord scheduler, using synthetic states."""
import asyncio
import fcntl
import json
from datetime import datetime
from types import SimpleNamespace
from pathlib import Path

import pytest
from services.discord_bot import bot as app
from stockagent.live import opening_signal_revision as revision
from stockagent.live.market_config import SIGNAL_UPDATE_PROGRESSIVE

class Clock(datetime):
    @classmethod
    def now(cls,tz=None):
        return datetime.fromisoformat("2026-12-21T10:00:00+08:00").astimezone(tz)

@pytest.fixture()
def cohort(tmp_path,monkeypatch):
    stats=dict(fetch=0,source=0,probes=0,logs=0)
    configs={name:SimpleNamespace(market=name,timezone="Asia/Taipei",day_trade_simulation_enabled=True,
        live_output_dir=str(tmp_path/name),day_trade_signal_update_policy=SIGNAL_UPDATE_PROGRESSIVE,
        signal_kwargs=lambda **kw:kw)for name in "abcdefgh"}
    for name in configs:(tmp_path/name).mkdir()
    for key in ("_opening_revision_jobs","_opening_revision_waits","_opening_revision_seen","_opening_revision_retry"):
        monkeypatch.setattr(app.bot,key,{})
    monkeypatch.setattr(app,"datetime",Clock)
    monkeypatch.setattr(app,"_scheduled_markets",lambda:list(configs))
    monkeypatch.setattr(app,"_resolve_market",lambda k:configs[k])
    monkeypatch.setattr(app,"_opening_revision_initial_work_pending",lambda:False)
    monkeypatch.setattr(app,"_scheduled_market_session_day",lambda *_:(True,"open"))
    monkeypatch.setattr(app,"_day_trade_state_dir",lambda:tmp_path)
    monkeypatch.setattr(app,"_latest_market_signal",lambda *_:None)
    monkeypatch.setattr(app,"_effective_market_config",lambda cfg:cfg)
    monkeypatch.setattr(app,"load_service_sync",lambda *_:None)
    monkeypatch.setattr(app,"generate_live_signal",lambda *_,**kw:pytest.fail("no model"))
    monkeypatch.setattr(app,"_enqueue_scheduled_results",lambda *_:pytest.fail("no dispatch"))
    probe=app._opening_writer_active
    def counted(path):
        stats['probes']+=1
        return probe(path)
    monkeypatch.setattr(app,"_opening_writer_active",counted)
    def log(*a,**kw):stats["logs"]+=1
    monkeypatch.setattr(app,"_log_exception",log)
    def source(*a,**kw):
        stats["source"]+=1
        return stats.get("generation",1)
    monkeypatch.setattr(revision,"opening_source_revision",source)
    return configs,stats

async def settle():
    await asyncio.gather(*app.bot._opening_revision_jobs.values(),return_exceptions=True)
    app._drain_opening_revision_jobs(Clock.now())

def test_eight_waiters_do_not_retry_until_shared_writer_unlocks(cohort,tmp_path,monkeypatch):
    configs,stats=cohort
    lock=tmp_path/"refresh.lock"
    async def fetch(fn,cfg):
        stats["fetch"]+=1
        if app._opening_writer_active(lock):
            raise app.TWPublicSourceUpdatePending(tmp_path,lock)
    monkeypatch.setattr(app.asyncio,"to_thread",fetch)
    async def exercise():
        with lock.open('a+')as h:
            fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
            await app.progressive_opening_signal.coro()
            await settle()
            assert len(app.bot._opening_revision_waits)==8
            first_probes=stats['probes']
            for gen in range(100):
                stats["generation"]=gen
                await app.progressive_opening_signal.coro()
            assert not app.bot._opening_revision_jobs and not app.bot._opening_revision_seen
            assert stats['fetch']==8 and stats['source']==1 and stats['probes']==first_probes+100
        await app.progressive_opening_signal.coro()
        await settle()
        assert stats['fetch']==16 and stats['logs']==0 and not app.bot._opening_revision_waits
        assert {x[-1]for x in app.bot._opening_revision_seen.values()}=={99}
    asyncio.run(exercise())

@pytest.mark.parametrize('reason',["different_root","unknown","different_session","different_cfg","free"])
def test_only_positive_writer_observations_defer_matching_request(cohort,tmp_path,monkeypatch,reason):
    configs,stats=cohort
    lock=tmp_path/"busy"
    async def done(*a):stats['fetch']+=1
    monkeypatch.setattr(app.asyncio,"to_thread",done)
    async def exercise():
        with lock.open("a+")as handle:
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            for name,cfg in configs.items():
                target=lock
                day="2026-12-21"
                orig=repr(cfg)
                if name=="a":
                    if reason=="different_root":target=tmp_path/"other"
                    elif reason=="unknown":target=tmp_path/"gone"
                    elif reason=="different_session":day="2026-12-18"
                    elif reason=="different_cfg":orig="prior"
                    else:
                        target=tmp_path/"free"
                        target.touch()
                app.bot._opening_revision_waits[name]=((day,orig),"source_writer",target,None)
            await app.progressive_opening_signal.coro()
            assert set(app.bot._opening_revision_jobs)=={"a"}
            await settle()
            assert stats["fetch"]==1
    asyncio.run(exercise())

def old_head(tmp_path):
    pointer=tmp_path/"a"/"latest_signal.json"
    pointer.write_text(json.dumps({"schema_version":2,"market":"a","signal_id":"prior",
        "artifact_published_at":"2026-11-27T13:12:13.123+08:00"}))
    return pointer

def test_prior_execution_wait_rearms_on_same_source_replaced_head(cohort,tmp_path,monkeypatch):
    import os
    configs,stats=cohort
    for name in list(configs)[1:]:del configs[name]
    p=old_head(tmp_path)
    monkeypatch.setattr(app,"mode_from_service_sync",lambda *_:dict(session_date="2026-11-27",signal_id="prior"))
    def prefetched(**kw):
        stats['fetch']+=1
        return object()
    monkeypatch.setattr(app,"prefetch_live_signal_prices",prefetched)
    async def exercise():
        await app.progressive_opening_signal.coro()
        await settle()
        assert app.bot._opening_revision_waits['a'][1]=='prior_execution_head'
        for _ in range(100):await app.progressive_opening_signal.coro()
        assert not app.bot._opening_revision_jobs and stats['fetch']==0 and stats['source']==1
        new=p.with_suffix('.new')
        new.write_text(p.read_text().replace('prior','today'))
        os.utime(new,ns=(p.stat().st_atime_ns,p.stat().st_mtime_ns))
        os.replace(new,p)
        await app.progressive_opening_signal.coro()
        await settle()
        assert not app.bot._opening_revision_waits
        assert stats["fetch"]==1 and stats["source"]==2 and stats["logs"]==0
    asyncio.run(exercise())

@pytest.mark.parametrize("change",["missing","foreign","bad","schema","auto","id","newer","naive","no_commit","wrong_date","over","replaced","nonstring"])
def test_unconfirmed_old_head_never_used_for_deferral(cohort,tmp_path,monkeypatch,change):
    cfg=cohort[0]['a']
    p=old_head(tmp_path)
    row=json.loads(p.read_bytes())
    m=dict(session_date="2026-11-27",signal_id="prior")
    if change=="schema":row.update(schema_version=1)
    elif change=="foreign":row.update(market="b")
    elif change=="id":row.update(signal_id="other")
    elif change=="newer":row.update(artifact_published_at="2026-12-21T09:00:01+08:00")
    elif change=="naive":row.update(artifact_published_at="2026-11-27T09:12:11")
    elif change=="auto":cfg.model_auto_deploy=True
    elif change=="over":row.update(dummy='.'*65536)
    elif change=="no_commit":m=None
    elif change=="wrong_date":m.update(session_date="2026-11-28")
    elif change=="nonstring":m.update(session_date=123)
    elif change=="replaced":
        seq=iter([(1,2,100,40,50),(1,3,100,40,50)])
        monkeypatch.setattr(app,"_opening_parent_generation",lambda *_:next(seq))
    if change=="missing":p.unlink()
    else:p.write_text('{' if change=="bad" else json.dumps(row))
    assert app._stale_opening_parent(cfg,"2026-12-21",m) is None

def test_unchanged_inflight_marks_no_new_generation(cohort,monkeypatch):
    configs,stats=cohort
    async def wait(*a):
        stats['fetch']+=1
        await release.wait()
    monkeypatch.setattr(app.asyncio,"to_thread",wait)
    async def exercise():
        await app.progressive_opening_signal.coro()
        for _ in range(50):
            stats['generation']=2
            await app.progressive_opening_signal.coro()
        assert stats['source']==1
        release.set()
        await settle()
        await app.progressive_opening_signal.coro()
        await settle()
        assert stats['source']==2 and stats['fetch']==16
    release=asyncio.Event()
    asyncio.run(exercise())
