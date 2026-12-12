from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sqlite3

import pytest

from scripts.openbb_l1_source_journal import (
    _install_journal,
    finish_source_audit,
    journal_task_ids,
    prepare_source_audit,
)


NOW = datetime(2026, 9, 26, tzinfo=timezone.utc)


def test_continuous_mode_uses_all_changed_tasks_without_age_or_count_fallback(tmp_path):
    path=tmp_path/'manifest.sqlite3';connection=_database(path)
    _baseline(connection,path)
    connection.executemany('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?)',
        [(str(i),1,'success','e',f'{i}.parquet',1,'t',0) for i in range(102)])
    connection.commit()
    plan=prepare_source_audit(connection,path,contract_fingerprint='contract-v1',
        now=NOW+timedelta(days=365),max_task_ids=1,incremental_only=True)
    assert plan.mode=='incremental' and len(plan.task_ids)==102
    assert plan.last_full_at_utc==NOW.isoformat()
    finish_source_audit(connection,path,plan,now=NOW+timedelta(days=365))
    assert journal_task_ids(connection)==()
    connection.close()


@pytest.mark.parametrize('fault',['baseline','schema','contract','gap'])
def test_continuous_mode_reports_repair_without_selecting_full_compute(tmp_path,fault):
    path=tmp_path/'manifest.sqlite3';connection=_database(path)
    if fault!='baseline': _baseline(connection,path)
    if fault=='schema': connection.execute('CREATE TABLE untrusted(x)')
    if fault=='gap':
        connection.execute("INSERT INTO tasks VALUES('a',1,'success','e','a',1,'t',0)")
        connection.execute('DELETE FROM l1_source_task_changes')
    connection.commit()
    plan=prepare_source_audit(connection,path,contract_fingerprint='changed' if fault=='contract' else 'contract-v1',
                              now=NOW,incremental_only=True)
    assert plan.mode=='repair_required'
    with pytest.raises(RuntimeError): finish_source_audit(connection,path,plan,now=NOW)
    connection.close()


def _database(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path)
    connection.executescript(
        """
        CREATE TABLE tasks (
            task_id TEXT PRIMARY KEY,
            active INTEGER NOT NULL,
            status TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            output_path TEXT NOT NULL,
            rows INTEGER NOT NULL,
            updated_at TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE archive_meta (
            key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL
        );
        """
    )
    connection.commit()
    return connection


def _baseline(connection: sqlite3.Connection, path: Path) -> None:
    plan = prepare_source_audit(
        connection, path, contract_fingerprint="contract-v1", now=NOW
    )
    assert plan.mode == "full"
    finish_source_audit(connection, path, plan, now=NOW)


@pytest.mark.parametrize('unrelated_schema_change', [False, True])
def test_plan_only_hook_upgrade_keeps_exact_prior_cutoff_without_waiving_other_ddl(tmp_path, unrelated_schema_change):
    path=tmp_path/'manifest.sqlite3';connection=_database(path)
    connection.execute('ALTER TABLE tasks ADD COLUMN plan_token TEXT');connection.commit()
    _baseline(connection,path)
    connection.execute("INSERT INTO tasks(task_id,active,status,endpoint,output_path,rows,updated_at) VALUES('a',1,'success','e','a.parquet',2,'t')")
    connection.commit()
    if unrelated_schema_change:
        connection.execute('CREATE TABLE unrelated(x)');connection.commit()
    plan=prepare_source_audit(connection,path,contract_fingerprint='contract-v1',now=NOW,count_plan_changes=True)
    assert plan.mode==('full' if unrelated_schema_change else 'incremental')
    if not unrelated_schema_change:
        assert plan.task_ids==('a',) and plan.last_full_at_utc==NOW.isoformat()
    connection.close()


def test_journal_hook_install_is_atomic_and_rolls_back_late_failure(tmp_path):
    connection = _database(tmp_path / 'manifest.sqlite3')
    before = connection.execute('SELECT name,sql FROM sqlite_schema ORDER BY name').fetchall()
    def deny_last_hook(action, name, *args):
        return (sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_CREATE_TRIGGER
                and name == 'l1_source_task_update' else sqlite3.SQLITE_OK)
    connection.set_authorizer(deny_last_hook)
    with pytest.raises(sqlite3.DatabaseError, match='authorized'):
        _install_journal(connection)
    connection.set_authorizer(None)
    assert not connection.in_transaction
    assert connection.execute('SELECT name,sql FROM sqlite_schema ORDER BY name').fetchall() == before
    statements = []
    connection.set_trace_callback(statements.append)
    _install_journal(connection)
    assert statements[0] == 'BEGIN IMMEDIATE' and statements[-1] == 'COMMIT'
    assert sum(sql == 'COMMIT' for sql in statements) == 1


def test_journal_captures_contract_changes_and_preserves_later_cutoff(
    tmp_path: Path,
) -> None:
    path = tmp_path / "manifest.sqlite3"
    connection = _database(path)
    try:
        _baseline(connection, path)
        connection.execute(
            "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?)",
            ("a", 1, "success", "e", "a.parquet", 10, "t1", 0),
        )
        connection.execute(
            "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?)",
            ("b", 1, "success", "e", "b.parquet", 10, "t1", 0),
        )
        connection.commit()
        connection.execute("UPDATE tasks SET attempts=1 WHERE task_id='a'")
        connection.commit()
        assert journal_task_ids(connection) == ("a", "b")

        first = prepare_source_audit(
            connection, path, contract_fingerprint="contract-v1", now=NOW
        )
        assert first.mode == "incremental"
        assert set(first.task_ids) == {"a", "b"}
        connection.execute("UPDATE tasks SET rows=11 WHERE task_id='b'")
        connection.commit()
        finish_source_audit(connection, path, first, now=NOW)
        assert journal_task_ids(connection) == ("b",)

        second = prepare_source_audit(
            connection, path, contract_fingerprint="contract-v1", now=NOW
        )
        assert second.task_ids == ("b",)
        finish_source_audit(connection, path, second, now=NOW)
        assert journal_task_ids(connection) == ()

        connection.execute("UPDATE tasks SET task_id='c' WHERE task_id='a'")
        connection.commit()
        assert journal_task_ids(connection) == ("a", "c")
        connection.execute("DELETE FROM tasks WHERE task_id='b'")
        connection.commit()
        assert journal_task_ids(connection) == ("a", "c", "b")
    finally:
        connection.close()


def test_journal_full_fallbacks_and_rolled_back_writes(tmp_path: Path) -> None:
    path = tmp_path / "manifest.sqlite3"
    connection = _database(path)
    try:
        _baseline(connection, path)
        connection.execute("BEGIN")
        connection.execute(
            "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?)",
            ("rolled", 1, "success", "e", "x", 1, "t1", 0),
        )
        connection.rollback()
        assert journal_task_ids(connection) == ()
        connection.execute(
            "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?)",
            ("kept", 1, "success", "e", "x", 1, "t1", 0),
        )
        connection.commit()
        too_many = prepare_source_audit(
            connection, path, contract_fingerprint="contract-v1",
            now=NOW, max_task_ids=1,
        )
        assert too_many.mode == "incremental"
        assert prepare_source_audit(
            connection, path, contract_fingerprint="contract-v2", now=NOW,
        ).reason == "source_contract_changed"
        assert prepare_source_audit(
            connection, path, contract_fingerprint="contract-v1",
            now=NOW + timedelta(hours=25),
        ).reason == "full_audit_due"
        connection.execute("CREATE TABLE unrelated(x INTEGER)")
        connection.commit()
        assert prepare_source_audit(
            connection, path, contract_fingerprint="contract-v1", now=NOW,
        ).reason == "schema_changed"
    finally:
        connection.close()


def test_journal_rejects_wrong_trigger_definition(tmp_path: Path) -> None:
    path = tmp_path / "manifest.sqlite3"
    connection = _database(path)
    try:
        _baseline(connection, path)
        connection.execute("DROP TRIGGER l1_source_task_update")
        connection.execute(
            "CREATE TRIGGER l1_source_task_update AFTER UPDATE ON tasks "
            "BEGIN SELECT 1; END"
        )
        connection.commit()
        with pytest.raises(RuntimeError, match="trigger changed"):
            prepare_source_audit(
                connection, path, contract_fingerprint="contract-v1", now=NOW,
            )
    finally:
        connection.close()


def test_journal_deleted_unread_changes_force_full_audit(tmp_path: Path) -> None:
    path = tmp_path / "manifest.sqlite3"
    connection = _database(path)
    try:
        _baseline(connection, path)
        for task_id in ("a", "b"):
            connection.execute(
                "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?)",
                (task_id, 1, "success", "e", f"{task_id}.parquet", 1, "t1", 0),
            )
        connection.execute(
            "DELETE FROM l1_source_task_changes WHERE task_id='a'"
        )
        connection.commit()
        plan = prepare_source_audit(
            connection, path, contract_fingerprint="contract-v1", now=NOW
        )
        assert (plan.mode, plan.reason) == ("full", "journal_gap")
    finally:
        connection.close()


def test_journal_naive_full_timestamp_forces_full_audit(tmp_path: Path) -> None:
    path = tmp_path / "manifest.sqlite3"
    connection = _database(path)
    try:
        _baseline(connection, path)
        row = connection.execute(
            "SELECT value FROM archive_meta WHERE key='l1_source_audit_checkpoint_v1'"
        ).fetchone()
        checkpoint = json.loads(str(row[0]))
        checkpoint["last_full_at_utc"] = "2026-09-26T00:00:00"
        connection.execute(
            "UPDATE archive_meta SET value=? "
            "WHERE key='l1_source_audit_checkpoint_v1'",
            (json.dumps(checkpoint),),
        )
        connection.commit()
        plan = prepare_source_audit(
            connection, path, contract_fingerprint="contract-v1", now=NOW
        )
        assert (plan.mode, plan.reason) == ("full", "full_audit_due")
    finally:
        connection.close()


def test_preexisting_writer_connection_observes_installed_triggers(
    tmp_path: Path,
) -> None:
    path = tmp_path / "manifest.sqlite3"
    owner = _database(path)
    writer = sqlite3.connect(path)
    try:
        writer.execute("SELECT COUNT(*) FROM tasks").fetchone()
        _baseline(owner, path)
        writer.execute(
            "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?)",
            ("a", 1, "success", "e", "a.parquet", 1, "t1", 0),
        )
        writer.commit()
        assert journal_task_ids(owner) == ("a",)
        writer.execute("UPDATE tasks SET updated_at='t2' WHERE task_id='a'")
        writer.commit()
        assert journal_task_ids(owner) == ("a", "a")
    finally:
        writer.close()
        owner.close()
