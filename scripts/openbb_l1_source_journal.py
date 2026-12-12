"""Fail-closed task mutation journal for bounded OpenBB L1 source audits.

Install capture before the explicit initial source baseline. The production
continuous reader has no age/count expiry and returns ``repair_required`` on
coverage gaps. Legacy/offline callers can still request a full baseline. No
file mtime proves that the mutable task table stayed unchanged.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sqlite3


JOURNAL_TABLE = "l1_source_task_changes"
CHECKPOINT_KEY = "l1_source_audit_checkpoint_v1"
MAX_INCREMENTAL_TASK_IDS = 100_000
FULL_AUDIT_INTERVAL = timedelta(hours=24)
TRACKED_TASK_COLUMNS = frozenset({
    "task_id", "active", "status", "endpoint", "output_path", "rows", "updated_at",
})

_TRIGGERS = {
    "l1_source_task_insert": f"""
        CREATE TRIGGER IF NOT EXISTS l1_source_task_insert
        AFTER INSERT ON tasks BEGIN
            INSERT INTO {JOURNAL_TABLE}(task_id) VALUES(NEW.task_id);
        END
    """,
    "l1_source_task_delete": f"""
        CREATE TRIGGER IF NOT EXISTS l1_source_task_delete
        AFTER DELETE ON tasks BEGIN
            INSERT INTO {JOURNAL_TABLE}(task_id) VALUES(OLD.task_id);
        END
    """,
    "l1_source_task_update": f"""
        CREATE TRIGGER IF NOT EXISTS l1_source_task_update
        AFTER UPDATE ON tasks
        WHEN OLD.task_id IS NOT NEW.task_id
          OR OLD.active IS NOT NEW.active
          OR OLD.status IS NOT NEW.status
          OR OLD.endpoint IS NOT NEW.endpoint
          OR OLD.output_path IS NOT NEW.output_path
          OR OLD.rows IS NOT NEW.rows
          OR OLD.updated_at IS NOT NEW.updated_at
        BEGIN
            INSERT INTO {JOURNAL_TABLE}(task_id) VALUES(OLD.task_id);
            INSERT INTO {JOURNAL_TABLE}(task_id)
                SELECT NEW.task_id WHERE NEW.task_id IS NOT OLD.task_id;
        END
    """,
}

# Count reuse also depends on plan membership. This hook feeds the existing
# journal only for plan-only changes that its original update hook cannot see.
# Ordinary completions retain exactly their original journal/write workload.
PLAN_COUNT_TRIGGER = 'l1_source_task_plan_count_v1'
PLAN_COUNT_SQL = f'''CREATE TRIGGER IF NOT EXISTS {PLAN_COUNT_TRIGGER}
    AFTER UPDATE OF plan_token ON tasks
    WHEN OLD.plan_token IS NOT NEW.plan_token
      AND {' AND '.join('OLD.'+name+' IS NEW.'+name for name in sorted(TRACKED_TASK_COLUMNS))}
    BEGIN INSERT INTO {JOURNAL_TABLE}(task_id) VALUES(NEW.task_id); END'''

# The full monitor also depends on these fields when a task's ordinary audit
# identity did not change. Cover that case without appending another row for
# normal task completions, which already advance the existing journal.
MONITOR_COLUMNS = (
    'category', 'selected_provider', 'scope_key', 'attempts', 'error', 'providers_json',
    'provider_outcomes_json', 'retry_not_before', 'execution_started_at',
)
MONITOR_TRIGGER = 'l1_source_task_monitor_v1'
MONITOR_SQL = f'''CREATE TRIGGER IF NOT EXISTS {MONITOR_TRIGGER}
    AFTER UPDATE OF {','.join(MONITOR_COLUMNS)} ON tasks
    WHEN {' AND '.join('OLD.'+name+' IS NEW.'+name for name in sorted(TRACKED_TASK_COLUMNS | {'plan_token'}))}
      AND ({' OR '.join('OLD.'+name+' IS NOT NEW.'+name for name in MONITOR_COLUMNS)})
    BEGIN INSERT INTO {JOURNAL_TABLE}(task_id) VALUES(NEW.task_id); END'''


@dataclass(frozen=True, slots=True)
class SourceAuditPlan:
    mode: str
    reason: str
    task_ids: tuple[str, ...]
    cutoff_seq: int
    schema_version: int
    database_device: int
    database_inode: int
    contract_fingerprint: str
    last_full_at_utc: str | None


def _canonical_sql(value: str) -> str:
    return re.sub(r"\s+", " ", value.strip()).replace("IF NOT EXISTS ", "")


def _schema_version(connection: sqlite3.Connection) -> int:
    return int(connection.execute("PRAGMA schema_version").fetchone()[0])


def _latest_seq(connection: sqlite3.Connection) -> int:
    row = connection.execute(
        "SELECT seq FROM sqlite_sequence WHERE name=?", (JOURNAL_TABLE,)
    ).fetchone()
    return int(row[0]) if row is not None else 0


def _database_identity(path: Path) -> tuple[int, int]:
    stat = path.stat()
    return int(stat.st_dev), int(stat.st_ino)


def _install_journal(connection: sqlite3.Connection, *, count_plan_changes: bool = False) -> None:
    """Install all capture hooks atomically; reject name-colliding SQL."""

    update_columns = set(re.findall(
        r"OLD\.([a-z_]+) IS NOT NEW\.\1", _TRIGGERS["l1_source_task_update"]
    ))
    if update_columns != TRACKED_TASK_COLUMNS:
        raise RuntimeError("OpenBB L1 source journal tracked-column contract changed")
    with connection:
        # A connection context alone does not start a DDL transaction. Capture
        # coverage must appear atomically, with one durable commit on install.
        if not connection.in_transaction:
            connection.execute("BEGIN IMMEDIATE")
        old_schema = _schema_version(connection)
        hooks = {**_TRIGGERS, **({PLAN_COUNT_TRIGGER: PLAN_COUNT_SQL} if count_plan_changes else {})}
        if count_plan_changes and set(MONITOR_COLUMNS) <= {
                row[1] for row in connection.execute('PRAGMA main.table_info(tasks)')}:
            hooks[MONITOR_TRIGGER] = MONITOR_SQL
        existing = {row[0]: _canonical_sql(row[1]) for row in connection.execute(
            "SELECT name,sql FROM sqlite_schema WHERE type='trigger' AND name IN ("
            + ','.join('?' for _ in hooks) + ')', tuple(hooks))} if count_plan_changes else {}
        additions = hooks.keys() - existing.keys()
        adding_only_compatible_hooks = (bool(additions) and count_plan_changes
            and additions <= {PLAN_COUNT_TRIGGER, MONITOR_TRIGGER}
            and all(existing[name] == _canonical_sql(hooks[name]) for name in existing))
        schema_before = (dict(connection.execute('SELECT name,sql FROM sqlite_schema'))
                         if adding_only_compatible_hooks else {})
        connection.execute(
            f"CREATE TABLE IF NOT EXISTS {JOURNAL_TABLE} "
            "(seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL)"
        )
        table = connection.execute(
            "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",
            (JOURNAL_TABLE,),
        ).fetchone()
        expected_table = (
            f"CREATE TABLE {JOURNAL_TABLE} "
            "(seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL)"
        )
        if table is None or _canonical_sql(str(table[0])) != expected_table:
            raise RuntimeError("OpenBB L1 source journal table schema changed")
        for name, ddl in hooks.items():
            connection.execute(ddl)
            row = connection.execute(
                "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name=?",
                (name,),
            ).fetchone()
            if row is None or _canonical_sql(str(row[0])) != _canonical_sql(ddl):
                raise RuntimeError(f"OpenBB L1 source journal trigger changed: {name}")
        # Exact additional capture hooks preserve existing checkpoints' source
        # scope. Keep cutoffs and independent full-audit clocks untouched.
        if adding_only_compatible_hooks and _schema_version(connection) == old_schema + len(additions):
            schema_after = dict(connection.execute('SELECT name,sql FROM sqlite_schema'))
            if schema_before != {key:value for key,value in schema_after.items() if key not in additions}:
                raise RuntimeError('OpenBB journal hook migration changed unrelated schema')
            from scripts.openbb_l1_unassigned_index import _rebind_schema_checkpoints
            _rebind_schema_checkpoints(connection, old_schema, _schema_version(connection))


def _checkpoint(connection: sqlite3.Connection) -> dict[str, object] | None:
    row = connection.execute(
        "SELECT value FROM archive_meta WHERE key=?", (CHECKPOINT_KEY,)
    ).fetchone()
    if row is None:
        return None
    try:
        value = json.loads(str(row[0]))
    except (ValueError, TypeError):
        return None
    return value if isinstance(value, dict) else None


def checkpoint_database_replaced(connection: sqlite3.Connection, database_path: Path) -> bool:
    """Check the existing audit's source identity before preparing other indexes."""
    checkpoint = _checkpoint(connection)
    if checkpoint is None:
        return False
    actual = _database_identity(database_path)
    return (checkpoint.get('database_device'), checkpoint.get('database_inode')) != actual


def prepare_source_audit(
    connection: sqlite3.Connection,
    database_path: Path,
    *,
    contract_fingerprint: str,
    now: datetime | None = None,
    force_full: bool = False,
    max_task_ids: int = MAX_INCREMENTAL_TASK_IDS,
    count_plan_changes: bool = False,
    incremental_only: bool = False,
) -> SourceAuditPlan:
    """Plan an exact journal audit; continuous mode never selects full fallback.

    A verified continuous journal has no age or changed-task-count expiry.
    Missing coverage is explicit repair work, not an automatic global query.
    The legacy/offline caller can still request an initial full baseline.
    """

    if max_task_ids < 1:
        raise ValueError("max_task_ids must be positive")
    if not contract_fingerprint:
        raise ValueError("contract_fingerprint must not be empty")
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    _install_journal(connection, count_plan_changes=count_plan_changes)
    schema_version = _schema_version(connection)
    device, inode = _database_identity(database_path)
    cutoff = _latest_seq(connection)
    checkpoint = _checkpoint(connection)
    reason = "force_full" if force_full else "checkpoint_missing"
    last_full: str | None = None
    if not force_full and checkpoint is not None:
        last_full = str(checkpoint.get("last_full_at_utc") or "") or None
        if checkpoint.get("schema_version") != schema_version:
            reason = "schema_changed"
        elif checkpoint.get("database_device") != device or checkpoint.get(
            "database_inode"
        ) != inode:
            reason = "database_replaced"
        elif checkpoint.get("contract_fingerprint") != contract_fingerprint:
            reason = "source_contract_changed"
        elif type(checkpoint.get("cutoff_seq")) is not int or int(
            checkpoint["cutoff_seq"]
        ) > cutoff:
            reason = "journal_regressed"
        else:
            try:
                last_full_at = datetime.fromisoformat(last_full or "")
                if last_full_at.tzinfo is None:
                    raise ValueError("full-audit timestamp has no time zone")
                age = now - last_full_at.astimezone(timezone.utc)
            except (ValueError, TypeError):
                age = FULL_AUDIT_INTERVAL
            if not incremental_only and (age < timedelta(0) or age >= FULL_AUDIT_INTERVAL):
                reason = "full_audit_due"
            else:
                prior_seq = int(checkpoint["cutoff_seq"])
                # A removed journal row must never make a mutated source look
                # unchanged. AUTOINCREMENT can legitimately have gaps, so an
                # unexplained gap is a conservative full-audit fallback.
                journal_rows = int(connection.execute(
                    f"SELECT COUNT(*) FROM {JOURNAL_TABLE} WHERE seq>? AND seq<=?",
                    (prior_seq, cutoff),
                ).fetchone()[0])
                if journal_rows != cutoff - prior_seq:
                    return SourceAuditPlan(
                        "repair_required" if incremental_only else "full", "journal_gap", (), cutoff, schema_version,
                        device, inode, contract_fingerprint, last_full,
                    )
                changed = tuple(
                    str(row[0])
                    for row in connection.execute(
                        f"SELECT DISTINCT task_id FROM {JOURNAL_TABLE} "
                        "WHERE seq>? AND seq<=?" + ("" if incremental_only else " LIMIT ?"),
                        (prior_seq, cutoff) if incremental_only else (prior_seq, cutoff, max_task_ids + 1),
                    )
                )
                if not incremental_only and len(changed) > max_task_ids:
                    reason = "change_budget_exceeded"
                else:
                    return SourceAuditPlan(
                        "incremental", "journal_verified", changed, cutoff,
                        schema_version, device, inode, contract_fingerprint,
                        last_full,
                    )
    return SourceAuditPlan(
        "repair_required" if incremental_only and not force_full else "full", reason, (), cutoff, schema_version, device, inode,
        contract_fingerprint, last_full,
    )


def finish_source_audit(
    connection: sqlite3.Connection,
    database_path: Path,
    plan: SourceAuditPlan,
    *,
    now: datetime | None = None,
) -> None:
    """Advance only through the audited cutoff; later task writes stay queued."""

    if plan.mode not in {'full', 'incremental'}:
        raise RuntimeError('cannot certify an incomplete source audit')
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if _schema_version(connection) != plan.schema_version or _database_identity(
        database_path
    ) != (plan.database_device, plan.database_inode):
        raise RuntimeError("OpenBB L1 source schema or database changed during audit")
    if _latest_seq(connection) < plan.cutoff_seq:
        raise RuntimeError("OpenBB L1 source journal regressed during audit")
    last_full = (
        now.astimezone(timezone.utc).isoformat()
        if plan.mode == "full" else plan.last_full_at_utc
    )
    if not last_full:
        raise RuntimeError("incremental audit has no full baseline")
    checkpoint = {
        "schema_version": plan.schema_version,
        "database_device": plan.database_device,
        "database_inode": plan.database_inode,
        "contract_fingerprint": plan.contract_fingerprint,
        "cutoff_seq": plan.cutoff_seq,
        "last_full_at_utc": last_full,
    }
    with connection:
        connection.execute(
            "INSERT INTO archive_meta(key,value,updated_at) VALUES (?,?,?) "
            "ON CONFLICT(key) DO UPDATE SET "
            "value=excluded.value,updated_at=excluded.updated_at",
            (
                CHECKPOINT_KEY, json.dumps(checkpoint, sort_keys=True),
                now.astimezone(timezone.utc).isoformat(),
            ),
        )
        prune_source_journal(connection,cutoff=plan.cutoff_seq)


def prune_source_journal(connection,*,cutoff=None):
    """Retire only changes confirmed by every enrolled journal consumer."""
    if cutoff is None:
        checkpoint=_checkpoint(connection)
        if checkpoint is None or type(checkpoint.get('cutoff_seq')) is not int:return 0
        cutoff=checkpoint['cutoff_seq']
    row=connection.execute('SELECT value FROM main.archive_meta WHERE key=?',('l1_task_counts_cursor_v2',)).fetchone()
    if row is not None:
        try:
            value=json.loads(row[0])
            database=next(r[2] for r in connection.execute('PRAGMA database_list') if r[1]=='main')
            if (value['policy']!='openbb-task-contributions-v2' or type(value['cutoff_seq']) is not int
                    or value['cutoff_seq']<0 or value['database_identity']!=list(_database_identity(Path(database)))):
                return 0
            cutoff=min(cutoff,value['cutoff_seq'])
        except (ValueError,TypeError,KeyError,OSError):return 0
    return connection.execute(f'DELETE FROM {JOURNAL_TABLE} WHERE seq<=?',(cutoff,)).rowcount


def journal_task_ids(connection: sqlite3.Connection) -> tuple[str, ...]:
    """Small diagnostic for tests and benchmark receipts."""

    return tuple(
        str(row[0]) for row in connection.execute(
            f"SELECT task_id FROM {JOURNAL_TABLE} ORDER BY seq"
        )
    )
