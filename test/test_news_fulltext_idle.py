"""Offline proofs for the serving and diagnostics entry points."""
from base64 import b64encode
from contextlib import closing
from copy import deepcopy
import json
import math
import sqlite3
import time
import zlib

import pytest

from downloader.news_fulltext import _IdleFrontiers, run_cycle
from downloader.news_fulltext_policy import PolicyRegistry
from downloader.news_fulltext_queue import NewsQueue
from downloader.news_fulltext_status import heartbeat_calibration, read_heartbeat_calibration
from test_news_fulltext import config, http_fixture, article_html, FakeResponse
from test_news_capacity import controller_fixture, observe


@pytest.fixture()
def q(tmp_path, config):
    with closing(NewsQueue(tmp_path, PolicyRegistry(config, base=tmp_path))) as queue:
        hints = _IdleFrontiers(queue.db)
        assert hints.enabled and hints.idle(queue, 'publisher')
        yield queue, hints


@pytest.mark.parametrize('status', ['pending','retry','retry_cooldown'])
def test_boundary_and_writer(q, monkeypatch, status):
    queue, hints = q
    clock = 2000.
    deadline = math.nextafter(clock, math.inf)
    monkeypatch.setattr(time, 'time', lambda: clock)
    queue.add_articles([{'url':'https://publisher.test/a'}])
    assert not hints.idle(queue, 'publisher')
    with queue.db:
        queue.db.execute('UPDATE articles SET due=?,state=?',(deadline,status))
    assert hints.idle(queue, 'publisher')
    clock = deadline
    assert not hints.idle(queue, 'publisher')
    with queue.db:
        queue.db.execute("UPDATE articles SET state='complete'")
    assert hints.idle(queue, 'publisher')
    with closing(sqlite3.connect(queue.root/'queue.sqlite3')) as peer:
        peer.execute('UPDATE articles SET state=?,due=0', (status,))
        peer.commit()
    assert not hints.idle(queue, 'publisher')
    assert queue.claim('publisher',300)
    assert hints.idle(queue, 'publisher')


def test_discovery_supersession_rollback_and_source_move(q):
    queue, hints = q
    db=queue.db
    with db:
        db.execute("INSERT INTO discovery(url,kind,provider,due) VALUES ('https://publisher.test/a','index','publisher',0)")
    assert not hints.idle(queue,'publisher') and hints.idle(queue,'peer')
    db.execute("SAVEPOINT nested")
    db.execute("UPDATE discovery SET superseded_by_windows_json='[]'")
    assert not hints.idle(queue,'publisher')  # transaction never suppresses work
    db.execute('ROLLBACK TO nested')
    db.execute('RELEASE nested')
    assert not hints.idle(queue,'publisher')
    with db:
        db.execute("UPDATE discovery SET provider='peer'")
    assert hints.idle(queue,'publisher') and not hints.idle(queue,'peer')
    with db:
        db.execute("UPDATE discovery SET superseded_by_windows_json='[]'")
    assert hints.idle(queue,'peer')
    with db:
        db.execute("UPDATE discovery SET superseded_by_windows_json=NULL")
    assert not hints.idle(queue,'peer')
    with db:
        db.execute("DELETE FROM discovery")
    assert hints.idle(queue,'peer')


@pytest.mark.parametrize('sql', [
    'DROP TRIGGER news_idle_v1_articles_INSERT', 'CREATE TEMP TABLE articles(id)',
    'CREATE TEMP VIEW discovery AS SELECT * FROM main.discovery',
    'CREATE TABLE unknown_ddl (x)'])
def test_schema_fallback(q, sql):
    queue, hints = q
    queue.db.execute(sql)
    assert not hints.idle(queue, 'publisher') and not hints.enabled


def test_noninterference_and_rollback(q):
    queue,hints=q
    db=queue.db
    with db:
        db.execute('CREATE TEMP TABLE scratch(k)')
        db.execute('INSERT INTO scratch VALUES(1)')
    assert hints.idle(queue,'publisher')
    before=db.total_changes
    seen=[]
    db.set_trace_callback(seen.append)
    for _ in range(12):
        assert hints.idle(queue,'publisher')
    db.set_trace_callback(None)
    assert all(s.startswith('PRAGMA ') for s in seen) and db.total_changes==before
    db.execute('SAVEPOINT x')
    db.execute("INSERT INTO discovery(url,kind,provider,due) VALUES ('https://publisher.test/a','index','publisher',0)")
    assert not hints.idle(queue,'publisher')
    db.execute('ROLLBACK TO x')
    db.execute('RELEASE x')
    assert hints.idle(queue,'publisher')


def test_dispatch_continues_on_next_real_body(config,tmp_path,monkeypatch):
    # Isolated tmpfs has no Windows backing-device sampler.
    monkeypatch.setattr('downloader.news_fulltext.refresh_disk_admission',lambda *a:False)
    url='https://publisher.test/news/new'
    http, session = http_fixture(config,tmp_path,{
        'https://publisher.test/robots.txt':FakeResponse(b'User-agent: *\nAllow: /'),
        url:FakeResponse(article_html())})
    with closing(http), closing(NewsQueue(tmp_path, http.registry)) as queue:
        def cycle():
            return run_cycle(queue, http, config, max_articles=1, max_discovery_requests=0,
                             continuous_budgets=True, max_run_seconds=2)
        first=cycle()
        assert not session.calls and first['cycle']['article_attempts_started']==0
        assert queue._idle_frontiers.enabled
        assert first['performance']['providers']['publisher']['counts'].get('frontier_idle_dispatch_skips',0)>0, (
            first['activity'], first['performance']['providers']['publisher'],queue._idle_frontiers.deadlines)
        queue.add_articles([{'url':url}])
        second=cycle()
        assert second['cycle']['article_attempts_started']==1
        assert second['articles_with_stored_body']==1


def test_wire_history_generation(config,tmp_path,monkeypatch):
    http,controller,clock=controller_fixture(config,tmp_path)
    with closing(http):
        for _ in range(8):
            observe(http,controller,clock)
        counts=[]
        original=zlib.compress
        def measure(*a,**k):
            counts.append(1)
            return original(*a,**k)
        monkeypatch.setattr(zlib,'compress',measure)
        for _ in range(6):
            wire=http.heartbeat_capacity_snapshot()['calibration']['providers']['publisher']
            assert 'history_zlib_base64_v1' in wire
            assert read_heartbeat_calibration(wire)==http.capacity_snapshot()['calibration']['providers']['publisher']
            wire['last_window']['healthy']=None
        assert len(counts)==1
        observe(http,controller,clock)
        wire=http.heartbeat_capacity_snapshot()['calibration']['providers']['publisher']
        assert len(counts)==2
        assert read_heartbeat_calibration(wire)==http.capacity_snapshot()['calibration']['providers']['publisher']
        assert controller.snapshot()['providers']['publisher']['history']==json.loads(controller.path.read_bytes())['providers']['publisher']['history']


def test_compact_private_reader():
    state={'history':[{'body':-0.,'count':2**92,'label':'資料\n☃','pending':False}]*128,'best':None}
    original=deepcopy(state)
    encoded=heartbeat_calibration('p',state,{})
    decoded=read_heartbeat_calibration(json.loads(json.dumps(encoded)))
    assert decoded==dict(state,history=state['history'][-64:]) and original==state
    assert math.copysign(1,decoded['history'][0]['body'])==-1
    assert read_heartbeat_calibration(state) is state
    assert read_heartbeat_calibration(None) is None
    for row in (dict(encoded,history=[]),{'history_zlib_base64_v1':'%%%'},
                {'history_zlib_base64_v1':encoded['history_zlib_base64_v1'][:-4]}):
        with pytest.raises(ValueError,match='invalid_news_capacity_history'):
            read_heartbeat_calibration(row)


@pytest.mark.parametrize('raw', [b'{}', b'[]', b'[true]', json.dumps([{}]*65).encode(), b' '*((16<<20)+1)])
def test_malformed_history(raw):
    payload=b64encode(zlib.compress(raw)).decode()
    with pytest.raises(ValueError, match='invalid_news_capacity_history'):
        read_heartbeat_calibration({'history_zlib_base64_v1':payload})
