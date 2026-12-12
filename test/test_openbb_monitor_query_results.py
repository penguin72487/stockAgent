from datetime import datetime, timedelta, timezone
import json
import sqlite3

import pytest

from scripts import openbb_l1_source_journal as journal
from scripts.openbb_monitor_aggregate_proof import MonitorQueryResults


NOW = datetime(2026, 11, 18, 4, 14, tzinfo=timezone.utc)
QUERY = '''SELECT status, count(*) AS count,
           sum(status IN ('success','empty') AND updated_at >= ?) AS recent_tasks
           FROM tasks GROUP BY status'''
SAMPLES = 'SELECT scope_key, error FROM tasks WHERE error IS NOT NULL ORDER BY task_id'


@pytest.fixture
def source(tmp_path):
    path = tmp_path / 'tasks.sqlite3'
    with sqlite3.connect(path) as writer:
        writer.executescript('''PRAGMA journal_mode=WAL;
            CREATE TABLE tasks(task_id TEXT PRIMARY KEY, active INTEGER, status TEXT,
                endpoint TEXT, output_path TEXT, rows INTEGER, updated_at TEXT, plan_token TEXT,
                category TEXT, selected_provider TEXT, attempts INTEGER, error TEXT,
                providers_json TEXT, provider_outcomes_json TEXT, retry_not_before TEXT,
                execution_started_at TEXT, scope_key TEXT);
            INSERT INTO tasks(task_id,active,status,rows,updated_at,plan_token,scope_key,error)
            VALUES('a',1,'success',2,'2026-11-18T03:00:00+00:00','p','scope','first');''')
        journal._install_journal(writer, count_plan_changes=True)
    return path


def read(source, *, now=NOW, reuse=True, identity=None, race=None, proof=None, legacy_path=None):
    proof = source.with_suffix('.receipt') if proof is None else proof
    info = source.stat()
    db = sqlite3.connect(source)
    db.row_factory = sqlite3.Row
    trace = []
    try:
        db.execute('BEGIN')
        results = MonitorQueryResults(db, proof, now,
            database_identity=(info.st_dev, info.st_ino) if identity is None else identity,
            reuse=reuse, legacy_path=legacy_path)
        db.set_trace_callback(trace.append)
        if race:
            with sqlite3.connect(source) as writer:
                writer.execute(race)
        values = [results.fetchall(QUERY, ((now - timedelta(minutes=15)).isoformat(),), timeless_scope=['p']),
                  results.fetchall(SAMPLES, ())]
        results.publish()
        return [[dict(row) for row in rows] for rows in values], trace
    finally:
        db.close()


def test_monitor_caches_outside_source_and_uses_matching_legacy_proof_once(source, tmp_path, monkeypatch):
    from scripts import openbb_monitor_aggregate_proof as aggregate
    monkeypatch.setattr(aggregate, 'SERVICE_CACHE', tmp_path/'services/cache')
    legacy = source.with_suffix('.receipt')
    old, _ = read(source)
    signature = (legacy.stat().st_ino,legacy.stat().st_mtime_ns,legacy.read_bytes())
    cache = aggregate.query_cache_path(source)
    assert cache.parent == tmp_path/'services/cache'
    assert cache != aggregate.query_cache_path(tmp_path/'other'/source.name)
    assert read(source,proof=cache,legacy_path=legacy) == (old,[])
    assert cache.is_file()
    with sqlite3.connect(source) as db:
        db.execute("UPDATE tasks SET error='changed'")
    rows, trace = read(source,proof=cache,legacy_path=legacy)
    assert len(trace) == 2 and rows[1][0]['error'] == 'changed'
    assert (legacy.stat().st_ino,legacy.stat().st_mtime_ns,legacy.read_bytes()) == signature


def test_quiet_task_snapshot_avoids_both_sql_reads_and_tracks_same_snapshot(source):
    before, trace = read(source)
    mtime = source.with_suffix('.receipt').stat().st_mtime_ns
    assert len(trace) == 2
    reused, trace = read(source, now=NOW + timedelta(hours=1),
                         race="UPDATE tasks SET error='second'")
    assert reused == before and trace == []
    assert source.with_suffix('.receipt').stat().st_mtime_ns == mtime
    changed, trace = read(source)
    assert changed[1][0]['error'] == 'second' and len(trace) == 2
    assert read(source, reuse=False) == (changed, trace)


@pytest.mark.parametrize('column', journal.MONITOR_COLUMNS)
def test_monitor_fields_advance_journal_once_in_isolation_and_with_status(source, column):
    assert len(read(source)[1]) == 2
    with sqlite3.connect(source) as writer:
        before = journal._latest_seq(writer)
        writer.execute(f'UPDATE tasks SET {column}=?', ('field-change',))
        assert journal._latest_seq(writer) == before + 1
        writer.execute(f"UPDATE tasks SET {column}=?,status='running'", ('ordinary-update',))
        assert journal._latest_seq(writer) == before + 2
    assert len(read(source)[1]) == 2


def test_time_sensitive_or_untrusted_data_uses_original_queries(source):
    with sqlite3.connect(source) as writer:
        writer.execute('UPDATE tasks SET updated_at=?', (NOW.isoformat(),))
    queried, _ = read(source)
    assert queried[0][0]['recent_tasks'] == 1
    later, trace = read(source, now=NOW + timedelta(minutes=16))
    assert len(trace) == 1 and later[0][0]['recent_tasks'] == 0
    assert read(source, now=NOW + timedelta(minutes=17))[1] == []
    assert len(read(source, identity=(0, 0))[1]) == 2
    assert len(read(source, now=NOW - timedelta(hours=1))[1]) == 2
    source.with_suffix('.receipt').write_text(json.dumps({'body': 2, 'sha256': 'wrong'}))
    assert len(read(source, now=NOW + timedelta(hours=1))[1]) == 2
    assert read(source, now=NOW + timedelta(hours=1))[1] == []
    with sqlite3.connect(source) as writer:
        writer.execute(f'DROP TRIGGER {journal.MONITOR_TRIGGER}')
    assert len(read(source, now=NOW + timedelta(hours=1))[1]) == 2
