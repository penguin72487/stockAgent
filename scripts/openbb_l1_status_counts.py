"""Exact L1 membership counts using seeks or opt-in transactional aggregates.

The recursive query still counts every member. It only removes the per-row
GROUP BY machinery, not an integrity check or a source observation. Unknown
schemas, collations, indexes and filtered calls retain the canonical query.
Enrolled canonical writers may maintain exact totals in SQLite triggers; readers
reuse them only with verified hooks and a compatible bootstrap schema cookie.
"""
from __future__ import annotations

import sqlite3
import json
import hashlib
import os
import time
from typing import MutableMapping, Sequence

from scripts import openbb_l1_source_journal as source_journal


TASK_COUNT_KEY = 'l1_task_endpoint_counts_v1'
TASK_COUNT_POLICY = 'openbb_l1_unchanged_task_journal_counts_v1'
TASK_COUNT_MAX_AGE_NS = 24 * 60 * 60 * 1_000_000_000


def _task_count_marker(connection):
    """Bind all count inputs without treating unrelated DB writes as changes."""
    if connection.execute("SELECT 1 FROM sqlite_temp_schema WHERE name IN "
                          "('tasks','archive_meta','l1_source_task_changes') LIMIT 1").fetchone():
        raise ValueError('temporary count source')
    expected = {**source_journal._TRIGGERS,
                source_journal.PLAN_COUNT_TRIGGER: source_journal.PLAN_COUNT_SQL}
    actual = {row[0]: source_journal._canonical_sql(row[1]) for row in connection.execute(
        "SELECT name,sql FROM main.sqlite_schema WHERE type='trigger' AND name IN ("
        + ','.join('?' for _ in expected) + ')', tuple(expected))}
    if actual != {name: source_journal._canonical_sql(sql) for name, sql in expected.items()}:
        raise ValueError('count mutation hooks unavailable')
    table = connection.execute("SELECT sql FROM main.sqlite_schema WHERE name=? AND type='table'",
                               (source_journal.JOURNAL_TABLE,)).fetchone()
    ddl = f'CREATE TABLE {source_journal.JOURNAL_TABLE} (seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL)'
    if table is None or source_journal._canonical_sql(table[0]) != ddl:
        raise ValueError('count mutation journal unavailable')
    database = next(row[2] for row in connection.execute('PRAGMA database_list') if row[1] == 'main')
    metadata = os.stat(database)
    return [metadata.st_dev, metadata.st_ino,
            int(connection.execute('PRAGMA main.schema_version').fetchone()[0]),
            source_journal._latest_seq(connection)]


def task_endpoint_counts(connection, sql, parameters, *, enabled=False, audit=None, now_ns=None,incremental=False):
    """Reuse one exact full result only while no relevant task has changed.

    The original SQL is the bootstrap and every mutation/expiry fallback. No
    extra task index, per-task shadow table or ordinary completion write is
    added. Archive-meta/segment writes do not invalidate an unchanged tasks
    proof; plan-only changes feed the original journal through its optional hook.
    """
    if enabled and incremental:
        from scripts.openbb_l1_task_counts import incremental_task_counts
        return incremental_task_counts(connection,sql,parameters,audit=audit)
    audit = {} if audit is None else audit
    audit.update(policy=TASK_COUNT_POLICY, state='canonical_full_query', proofs_written=0)
    marker = None
    now_ns = time.time_ns() if now_ns is None else now_ns
    contract = hashlib.sha256(json.dumps([sql, list(parameters)], separators=(',', ':')).encode()).hexdigest()
    if enabled and not connection.in_transaction:
        try:
            marker = _task_count_marker(connection)
            row = connection.execute('SELECT value FROM main.archive_meta WHERE key=?', (TASK_COUNT_KEY,)).fetchone()
            envelope = json.loads(row[0]) if row else None
            if isinstance(envelope, dict) and set(envelope) == {'body', 'sha256'}:
                body = envelope['body']
                if type(body) is str and hashlib.sha256(body.encode()).hexdigest() == envelope['sha256']:
                    proof = json.loads(body)
                    if (isinstance(proof, dict) and proof.get('policy') == TASK_COUNT_POLICY
                            and proof.get('contract') == contract and proof.get('marker') == marker
                            and type(proof.get('at_ns')) is int and 0 <= now_ns-proof['at_ns'] < TASK_COUNT_MAX_AGE_NS
                            and type(proof.get('rows')) is list
                            and all(type(r) is list and len(r) == 3 and type(r[0]) is str
                                    and type(r[1]) is int and r[1] >= 0
                                    and (r[2] is None or type(r[2]) is int) for r in proof['rows'])
                            and len({r[0] for r in proof['rows']}) == len(proof['rows'])
                            and _task_count_marker(connection) == marker):
                        audit.update(state='unchanged_journal_reused', cutoff_seq=marker[-1])
                        return [tuple(r) for r in proof['rows']]
        except (OSError, ValueError, TypeError, KeyError, sqlite3.Error) as error:
            marker = None
            audit['fallback_reason'] = type(error).__name__
    rows = [tuple(row) for row in connection.execute(sql, parameters)]
    if marker is not None:
        timeout = int(connection.execute('PRAGMA busy_timeout').fetchone()[0])
        try:
            # This optional write owns its short transaction only. A source
            # writer between the query and checkpoint prevents reuse rather
            # than certifying a mixed result or committing caller work.
            connection.execute('PRAGMA busy_timeout=0')
            with connection:
                connection.execute('BEGIN IMMEDIATE')
                if _task_count_marker(connection) == marker:
                    body = json.dumps(dict(policy=TASK_COUNT_POLICY, contract=contract,
                                           marker=marker, at_ns=now_ns, rows=rows),
                                      separators=(',', ':'), allow_nan=False)
                    envelope = json.dumps(dict(body=body, sha256=hashlib.sha256(body.encode()).hexdigest()),
                                          separators=(',', ':'))
                    columns = {row[1] for row in connection.execute('PRAGMA main.table_info(archive_meta)')}
                    if 'updated_at' in columns:
                        connection.execute('INSERT INTO main.archive_meta(key,value,updated_at) VALUES(?,?,CURRENT_TIMESTAMP) '
                            'ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at',
                            (TASK_COUNT_KEY, envelope))
                    else:
                        connection.execute('INSERT INTO main.archive_meta(key,value) VALUES(?,?) '
                            'ON CONFLICT(key) DO UPDATE SET value=excluded.value', (TASK_COUNT_KEY, envelope))
                    audit.update(proofs_written=1, cutoff_seq=marker[-1])
        except (OSError, ValueError, TypeError, sqlite3.Error) as error:
            audit['checkpoint_error'] = type(error).__name__
        finally:
            connection.execute(f'PRAGMA busy_timeout={timeout}')
    return rows


MEMBER_TABLE = "l1_compaction_members"
ENDPOINT_INDEX = "idx_l1_members_endpoint"
POLICY = "openbb_l1_endpoint_seek_counts_v1"
INCREMENTAL_POLICY = 'openbb_l1_transactional_member_counts_v1'
COUNT_TABLE = 'l1_member_endpoint_counts_v1'
CHECKPOINT = 'l1_member_endpoint_counts_checkpoint_v1'
_COUNT_DDL = f'CREATE TABLE IF NOT EXISTS {COUNT_TABLE} (endpoint TEXT PRIMARY KEY, members INTEGER NOT NULL CHECK(members>=0))'
_TRIGGERS = {
    # SQLite REPLACE can silently delete a conflicting row without firing its
    # delete hook when recursive_triggers is off. The canonical member writer
    # inserts new unique task IDs; reject replacement rather than miscount it.
    'l1_member_count_unique_insert_v1': f'''CREATE TRIGGER IF NOT EXISTS l1_member_count_unique_insert_v1
        BEFORE INSERT ON {MEMBER_TABLE} WHEN EXISTS(SELECT 1 FROM {MEMBER_TABLE} WHERE task_id=NEW.task_id)
        BEGIN SELECT RAISE(ABORT,'L1 member replacement requires explicit delete'); END''',
    'l1_member_count_unique_update_v1': f'''CREATE TRIGGER IF NOT EXISTS l1_member_count_unique_update_v1
        BEFORE UPDATE OF task_id ON {MEMBER_TABLE} WHEN NEW.task_id IS NOT OLD.task_id
        AND EXISTS(SELECT 1 FROM {MEMBER_TABLE} WHERE task_id=NEW.task_id)
        BEGIN SELECT RAISE(ABORT,'L1 member replacement requires explicit delete'); END''',
    'l1_member_count_insert_v1': f'''CREATE TRIGGER IF NOT EXISTS l1_member_count_insert_v1
        AFTER INSERT ON {MEMBER_TABLE} BEGIN
        INSERT INTO {COUNT_TABLE}(endpoint,members) VALUES(NEW.endpoint,1)
        ON CONFLICT(endpoint) DO UPDATE SET members=members+1; END''',
    'l1_member_count_delete_v1': f'''CREATE TRIGGER IF NOT EXISTS l1_member_count_delete_v1
        AFTER DELETE ON {MEMBER_TABLE} BEGIN
        UPDATE {COUNT_TABLE} SET members=members-1 WHERE endpoint=OLD.endpoint;
        DELETE FROM {COUNT_TABLE} WHERE endpoint=OLD.endpoint AND members=0; END''',
    'l1_member_count_update_v1': f'''CREATE TRIGGER IF NOT EXISTS l1_member_count_update_v1
        AFTER UPDATE OF endpoint ON {MEMBER_TABLE} WHEN OLD.endpoint IS NOT NEW.endpoint BEGIN
        UPDATE {COUNT_TABLE} SET members=members-1 WHERE endpoint=OLD.endpoint;
        DELETE FROM {COUNT_TABLE} WHERE endpoint=OLD.endpoint AND members=0;
        INSERT INTO {COUNT_TABLE}(endpoint,members) VALUES(NEW.endpoint,1)
        ON CONFLICT(endpoint) DO UPDATE SET members=members+1; END''',
}


def _normalize(sql):
    return ' '.join(sql.replace('IF NOT EXISTS ', '').split())


def _count_schema_valid(connection):
    expected = {COUNT_TABLE: _COUNT_DDL, **_TRIGGERS}
    rows = connection.execute('SELECT name,sql FROM sqlite_schema WHERE name IN ('
                              + ','.join('?' for _ in expected) + ')', tuple(expected))
    actual = {str(row[0]): _normalize(str(row[1])) for row in rows}
    return actual == {name: _normalize(ddl) for name, ddl in expected.items()}


def install_member_count_proof(connection):
    """Install before journal watermarks; populate only after all DDL is done."""
    # Preserve the historical early-rejection boundary: an unsupported source
    # schema must not enter a context that could roll back the caller's work.
    if not _canonical_seek_schema(connection):
        raise RuntimeError('Incremental member counts require the canonical endpoint schema')
    with connection:
        # sqlite3's connection context does not begin a transaction for DDL.
        # One explicit writer transaction makes the complete hook installation
        # atomic and avoids an individual durable commit for every new hook.
        if not connection.in_transaction:
            connection.execute('BEGIN IMMEDIATE')
        if not _canonical_seek_schema(connection):
            raise RuntimeError('Incremental member counts require the canonical endpoint schema')
        cookie = int(connection.execute('PRAGMA schema_version').fetchone()[0])
        before = dict(connection.execute('SELECT name,sql FROM sqlite_schema'))
        connection.execute(_COUNT_DDL)
        for ddl in _TRIGGERS.values():
            connection.execute(ddl)
        if not _count_schema_valid(connection):
            raise RuntimeError('OpenBB member count proof schema changed')
        after = dict(connection.execute('SELECT name,sql FROM sqlite_schema'))
        allowed = {COUNT_TABLE, f'sqlite_autoindex_{COUNT_TABLE}_1', *_TRIGGERS}
        if (all(after.get(name) == ddl for name,ddl in before.items())
                and after.keys()-before.keys() <= allowed):
            from scripts.openbb_l1_unassigned_index import _rebind_schema_checkpoints
            _rebind_schema_checkpoints(connection,cookie,
                int(connection.execute('PRAGMA schema_version').fetchone()[0]))


def _count_proof_valid(connection):
    if not _count_schema_valid(connection):
        return False
    row = connection.execute('SELECT value FROM archive_meta WHERE key=?', (CHECKPOINT,)).fetchone()
    try:
        proof = json.loads(row[0]) if row else None
    except (TypeError, ValueError):
        return False
    return proof == dict(policy=INCREMENTAL_POLICY,
                         schema_version=int(connection.execute('PRAGMA schema_version').fetchone()[0]))


def baseline_member_count_proof(connection):
    """Bootstrap exact totals and trigger coverage in one writer transaction."""
    with connection:
        # BEGIN IMMEDIATE also covers a missing/invalid proof: no writer can
        # insert between the snapshot baseline and its committed watermark.
        if not connection.in_transaction:
            connection.execute('BEGIN IMMEDIATE')
        if _count_proof_valid(connection):
            return False
        if not _count_schema_valid(connection):
            raise RuntimeError('OpenBB member count hooks changed before bootstrap')
        connection.execute(f'DELETE FROM {COUNT_TABLE}')
        connection.execute(f'INSERT INTO {COUNT_TABLE} SELECT endpoint,COUNT(*) FROM {MEMBER_TABLE} GROUP BY endpoint')
        proof = json.dumps(dict(policy=INCREMENTAL_POLICY,
                                schema_version=int(connection.execute('PRAGMA schema_version').fetchone()[0])))
        columns = {str(row[1]) for row in connection.execute('PRAGMA table_info(archive_meta)')}
        if 'updated_at' in columns:
            connection.execute('INSERT INTO archive_meta(key,value,updated_at) VALUES(?,?,CURRENT_TIMESTAMP) '
                               'ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at',
                               (CHECKPOINT, proof))
        else:
            connection.execute('INSERT INTO archive_meta(key,value) VALUES(?,?) '
                               'ON CONFLICT(key) DO UPDATE SET value=excluded.value', (CHECKPOINT, proof))
        return True
SEEK_SQL = f"""
    WITH RECURSIVE endpoints(endpoint) AS (
        SELECT (SELECT MIN(endpoint) FROM {MEMBER_TABLE})
        UNION ALL
        SELECT (SELECT MIN(endpoint) FROM {MEMBER_TABLE}
                WHERE endpoint > e.endpoint)
        FROM endpoints AS e WHERE e.endpoint IS NOT NULL
    )
    SELECT e.endpoint,
           (SELECT COUNT(*) FROM {MEMBER_TABLE} AS m
            WHERE m.endpoint=e.endpoint) AS source_files
    FROM endpoints AS e WHERE e.endpoint IS NOT NULL
    ORDER BY e.endpoint
"""


def _canonical_seek_schema(connection: sqlite3.Connection) -> bool:
    """Only opt in to the maintained non-NULL TEXT/BINARY endpoint index."""
    schema = connection.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (MEMBER_TABLE,)
    ).fetchone()
    if schema is None or not schema[0] or "COLLATE" in str(schema[0]).upper():
        return False
    columns = connection.execute(f"PRAGMA table_info({MEMBER_TABLE})").fetchall()
    if not any(str(row[1]) == "endpoint" and str(row[2]).upper() == "TEXT"
               and row[3] == 1 for row in columns):
        return False
    indexes = connection.execute(f"PRAGMA index_list({MEMBER_TABLE})").fetchall()
    if not any(str(row[1]) == ENDPOINT_INDEX and row[4] == 0 for row in indexes):
        return False
    keys = [row for row in connection.execute(f"PRAGMA index_xinfo({ENDPOINT_INDEX})")
            if row[5] == 1]
    return len(keys) == 1 and str(keys[0][2]) == "endpoint" and keys[0][4] == "BINARY"


def member_endpoint_counts(
    connection: sqlite3.Connection,
    filter_clause: str,
    filter_parameters: Sequence[object],
    *,
    audit: MutableMapping[str, object] | None = None,
    incremental: bool = False,
) -> dict[str, int]:
    """One-statement snapshot, exact counts, with the original fallback."""
    if incremental and not filter_clause and not filter_parameters:
        # Hold validation and the small aggregate read in one SQLite snapshot.
        connection.execute('SAVEPOINT l1_member_count_read')
        try:
            if _count_proof_valid(connection):
                result = {str(row[0]): int(row[1]) for row in connection.execute(
                    f'SELECT endpoint,members FROM {COUNT_TABLE} ORDER BY endpoint')}
                if audit is not None:
                    audit.update(policy=INCREMENTAL_POLICY, path='transactional_counts',
                                 endpoints=len(result), members=sum(result.values()))
                return result
        finally:
            connection.execute('RELEASE l1_member_count_read')
    use_seeks = not filter_clause and not filter_parameters and _canonical_seek_schema(connection)
    sql = SEEK_SQL if use_seeks else (
        f"SELECT m.endpoint, COUNT(*) AS source_files FROM {MEMBER_TABLE} AS m "
        f"WHERE 1=1{filter_clause} GROUP BY m.endpoint"
    )
    rows = connection.execute(sql, () if use_seeks else filter_parameters)
    result = {str(row[0]): int(row[1]) for row in rows}
    if audit is not None:
        audit.update(policy=POLICY, path="endpoint_index_seeks" if use_seeks else "canonical_group_by",
                     endpoints=len(result), members=sum(result.values()))
    return result
