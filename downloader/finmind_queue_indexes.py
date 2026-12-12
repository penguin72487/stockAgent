"""Physical queue indexes; no cached counters, task transitions or API policy.

The exact heartbeat GROUP BY needs every aggregate column. A dataset/state-only
index forces a table lookup for each historical key. Keep that narrower index
for dispatch and add this covering projection for status reads. SQLite maintains
it in the same transaction as the task; no TTL or separate summary owner exists.
"""
from __future__ import annotations

import sqlite3

STATUS_INDEX = "idx_finmind_status_covering"
STATUS_COLUMNS = (
    "dataset", "state", "rows", "bytes", "first_data_date",
    "last_data_date", "last_attempt_at_utc",
)
MONITOR_COUNTS_INDEX = "idx_finmind_monitor_dates_typed"
MONITOR_COUNTS_COLUMNS = ("dataset", "typeof(rows)", "first_data_date", "last_data_date", "rows")
MONITOR_COUNTS_PREDICATE = "state='complete' AND rows>0"
RELEASE_RESERVE_INDEX = "idx_finmind_release_reserve_covering"
RELEASE_RESERVE_COLUMNS = ("priority", "state", "next_attempt_at_utc", "dataset", "kind",
                           "data_id", "error_code", "rows")
RELEASE_RESERVE_PREDICATE = "priority=0 AND kind!='derived'"
US_PUBLICATION_INDEX = "idx_finmind_us_unfinalized"
US_PUBLICATION_COLUMNS = ("dataset", "data_id", "partition", "last_attempt_at_utc")
US_PUBLICATION_PREDICATE = ("state='complete' AND rows>0 AND "
                            "julianday(last_attempt_at_utc)<julianday(partition)+2")
PERIODIC_INDEX = "idx_finmind_periodic_covering"
PERIODIC_COLUMNS = ("kind", "partition", "state", "dataset", "data_id", "last_attempt_at_utc",
                    "next_attempt_at_utc", "priority")
PERIODIC_PREDICATE = "kind IN ('snapshot','year')"
ETA_WORK_INDEX = "idx_finmind_eta_work_covering"
ETA_WORK_COLUMNS = ("dataset", "kind", "priority", "state", "next_attempt_at_utc")
ETA_RECENT_INDEX = "idx_finmind_eta_recent_covering"
ETA_RECENT_COLUMNS = ("last_attempt_at_utc", "state", "kind", "rows", "bytes")
ETA_RECENT_PREDICATE = "last_attempt_at_utc IS NOT NULL"
DEADLINE_INDEX = "idx_finmind_complement_queue"
DEADLINE_COLUMNS = ("priority", "next_attempt_at_utc", "state")
PRIORITY_ZERO_INDEX = "idx_finmind_priority_zero_order_v1"
INTEGRITY_ORDER = "CASE WHEN error_code LIKE 'local_integrity:%' THEN 0 ELSE 1 END"
STATE_ORDER = "CASE WHEN state='failed' THEN 0 WHEN state='pending' THEN 1 ELSE 2 END"
PRIORITY_ZERO_PREDICATE = "priority=0 AND state IN ('pending','failed','complete','observed_empty')"
PRIORITY_ZERO_COLUMNS = ("dataset", INTEGRITY_ORDER, STATE_ORDER,
                         "COALESCE(next_attempt_at_utc,'')", "data_id", "partition DESC",
                         "kind", "state", "priority", "error_code", "next_attempt_at_utc")
BACKGROUND_INDEX = "idx_finmind_background_order_v1"
BACKGROUND_PREDICATE = "priority>0 AND state IN ('pending','failed')"
BACKGROUND_COLUMNS = ("priority", *PRIORITY_ZERO_COLUMNS[:8], "error_code", "next_attempt_at_utc")


def ensure_priority_zero_dispatch_index(connection: sqlite3.Connection) -> None:
    """Original owner only; cover the exact release ordering, then optimize_queue."""
    connection.execute(f"CREATE INDEX IF NOT EXISTS {PRIORITY_ZERO_INDEX} "
                       f"ON tasks({','.join(PRIORITY_ZERO_COLUMNS)}) WHERE {PRIORITY_ZERO_PREDICATE}")
    connection.execute(f"CREATE INDEX IF NOT EXISTS {BACKGROUND_INDEX} "
                       f"ON tasks({','.join(BACKGROUND_COLUMNS)}) WHERE {BACKGROUND_PREDICATE}")


def priority_zero_candidate(connection, now, datasets, last_dataset, *, retry_filter,
                            retry_args, derived_guard, derived_args):
    """Seek ordered release cohorts instead of sorting the whole pending head.

    The six finite error/state lanes are the original CASE order. Within a
    lane the deadline, ID and descending partition order matches its index.
    Deadline bounds skip future rows; failed/accepted NULL clocks stay ineligible.
    All current retry and parent checks are still SQL predicates. A legacy or
    differently defined index uses the original selector, with no reader DDL.
    """
    if not datasets or not _eta_index(connection, PRIORITY_ZERO_INDEX, PRIORITY_ZERO_COLUMNS,
                      PRIORITY_ZERO_PREDICATE):
        return None
    # Unknown historical priority values must retain the original ordering.
    if connection.execute("SELECT 1 FROM tasks WHERE priority<0 AND "
                          "state IN ('pending','failed','complete','observed_empty') AND "
                          "((state='pending' AND next_attempt_at_utc IS NULL) OR "
                          "next_attempt_at_utc<=?) LIMIT 1", (now,)).fetchone():
        return None
    table_sql = connection.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='tasks'").fetchone()
    if not table_sql or 'WITHOUTROWID' in ''.join(table_sql[0].upper().split()):
        return None  # The canonical queue has rowids; unknown legacy schemas keep their original query.
    ordered = [key for key in datasets if key > last_dataset] + [key for key in datasets if key <= last_dataset]
    lane = (f"SELECT rowid FROM tasks INDEXED BY {PRIORITY_ZERO_INDEX} "
             f"WHERE {PRIORITY_ZERO_PREDICATE} AND dataset=release_datasets.dataset AND ({INTEGRITY_ORDER})={{integrity}} "
             f"AND ({STATE_ORDER})={{state}} AND COALESCE(next_attempt_at_utc,'')<=? "
             "AND (state='pending' OR next_attempt_at_utc IS NOT NULL) "
             + " AND (state IN ('complete','observed_empty') OR (1=1 " + retry_filter + ")) "
             "AND (" + derived_guard + ") "
             "ORDER BY COALESCE(next_attempt_at_utc,''),data_id,partition DESC LIMIT 1")
    lanes = [lane.format(integrity=integrity, state=state) for integrity in (0, 1) for state in (0, 1, 2)]
    # Evaluate all finite seeks in SQLite, rather than crossing Python/SQLite
    # hundreds of times per request. Each scalar subquery takes one ordered
    # index winner; only the small dataset catalog is sorted at the end.
    query = ("WITH release_datasets(dataset,ordinal) AS (VALUES "
             + ','.join(f'(?,{ordinal})' for ordinal in range(len(ordered)))
             + "), winners AS MATERIALIZED (SELECT ordinal,COALESCE("
             + ','.join('(' + item + ')' for item in lanes)
             + ") AS task_row FROM release_datasets) "
             "SELECT tasks.dataset,data_id,partition,kind,priority,state FROM winners "
             "JOIN tasks ON tasks.rowid=winners.task_row ORDER BY ordinal LIMIT 1")
    return connection.execute(query, (*ordered, *((now, *retry_args, *derived_args) * len(lanes)))).fetchone()


def background_candidate(connection, now, datasets, *, has_cursor, retry_filter,
                         retry_args, derived_guard, derived_args):
    """One indexed winner per dataset and priority, with the original tie-breaks."""
    if not datasets or not _eta_index(connection, BACKGROUND_INDEX, BACKGROUND_COLUMNS, BACKGROUND_PREDICATE):
        return None
    table = connection.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='tasks'").fetchone()
    if not table or 'WITHOUTROWID' in ''.join(table[0].upper().split()):
        return None
    tasks = f"tasks INDEXED BY {BACKGROUND_INDEX}"
    select_priority = f"SELECT min(priority) FROM {tasks} WHERE {BACKGROUND_PREDICATE}"
    lane = (f"SELECT rowid FROM {tasks} WHERE {BACKGROUND_PREDICATE} AND priority=:priority "
            f"AND dataset=eligible_datasets.dataset AND ({INTEGRITY_ORDER})={{integrity}} "
            f"AND ({STATE_ORDER})={{state}} AND COALESCE(next_attempt_at_utc,'')<=:now "
            "AND (state='pending' OR next_attempt_at_utc IS NOT NULL) " + retry_filter +
            " AND (" + derived_guard + ") "
            "ORDER BY COALESCE(next_attempt_at_utc,''),data_id,partition DESC LIMIT 1")
    # All repeated lanes share the same bound retry and parent parameters.
    args = {'now': now, **{f'd{i}': key for i, key in enumerate(datasets)}}
    for ordinal, value in enumerate((*retry_args, *derived_args)):
        key = f'a{ordinal}'
        lane = lane.replace('?', ':' + key, 1)
        args[key] = value
    assert '?' not in lane
    lanes = [lane.format(integrity=integrity, state=state) for integrity in (0, 1) for state in (0, 1)]
    query = ("WITH eligible_datasets(dataset) AS (VALUES "
             + ','.join(f'(:d{i})' for i in range(len(datasets)))
             + "), winners AS MATERIALIZED (SELECT COALESCE("
             + ','.join('(' + item + ')' for item in lanes)
             + ") AS task_row FROM eligible_datasets) "
             "SELECT dataset,data_id,partition,kind,priority,state FROM winners "
             "JOIN tasks ON tasks.rowid=winners.task_row "
             f"ORDER BY {INTEGRITY_ORDER},{STATE_ORDER},dataset<=:last_dataset,dataset LIMIT 1")
    priority = connection.execute(select_priority).fetchone()[0]
    while priority is not None:
        last = (connection.execute('SELECT last_dataset FROM dispatch_cursor WHERE priority=?', (priority,)).fetchone()
                if has_cursor else None)
        row = connection.execute(query, {**args, 'priority': priority, 'last_dataset': last[0] if last else ''}).fetchone()
        if row is not None:
            return row
        priority = connection.execute(select_priority + ' AND priority>?', (priority,)).fetchone()[0]
    return None


def ensure_eta_read_indexes(connection: sqlite3.Connection) -> None:
    """Owner-maintained projections for the minute-sampled exact ETA.

    Inventory still reads every registered task, but only these narrow keys.
    Recent outcomes seek by observation time instead of scanning all history.
    No counters, task changes, triggers or additional refresh owner are needed.
    Run the owner's bounded optimize_queue after setup, as for status indexes.
    """
    connection.execute(f"CREATE INDEX IF NOT EXISTS {ETA_WORK_INDEX} "
                       f"ON tasks({','.join(ETA_WORK_COLUMNS)})")
    connection.execute(f"CREATE INDEX IF NOT EXISTS {ETA_RECENT_INDEX} "
                       f"ON tasks({','.join(ETA_RECENT_COLUMNS)}) WHERE {ETA_RECENT_PREDICATE}")


def _eta_index(connection: sqlite3.Connection, name: str, columns: tuple[str, ...],
               predicate: str = "") -> str:
    row = connection.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (name,)).fetchone()
    expected = f"CREATE INDEX {name} ON tasks({','.join(columns)})"
    if predicate:
        expected += f" WHERE {predicate}"
    return (f" INDEXED BY {name}"
            if row and isinstance(row[0], str) and ''.join(row[0].split()) == ''.join(expected.split()) else "")


def eta_work_index(connection: sqlite3.Connection) -> str:
    """Read-only, exact-schema hint; older owners keep their original query."""
    return _eta_index(connection, ETA_WORK_INDEX, ETA_WORK_COLUMNS)


def eta_recent_index(connection: sqlite3.Connection) -> str:
    return _eta_index(connection, ETA_RECENT_INDEX, ETA_RECENT_COLUMNS, ETA_RECENT_PREDICATE)


def deadline_index(connection: sqlite3.Connection) -> str:
    """The original priority/time projection, shared by both queue owners."""
    return _eta_index(connection, DEADLINE_INDEX, DEADLINE_COLUMNS)


def priority_zero_due(connection: sqlite3.Connection, now: str, scope: str,
                      scope_args: tuple) -> bool:
    """Seek the two disjoint release cohorts, including on large retired queues."""
    select = (f"SELECT 1 FROM tasks{deadline_index(connection)} WHERE priority=0 AND ")
    return connection.execute(
        select + "next_attempt_at_utc IS NULL AND state='pending'" + scope + " LIMIT 1",
        scope_args,
    ).fetchone() is not None or connection.execute(
        select + "next_attempt_at_utc IS NOT NULL AND next_attempt_at_utc<=? "
        "AND state IN ('pending','complete','observed_empty','failed')" + scope + " LIMIT 1",
        (now, *scope_args),
    ).fetchone() is not None


def ensure_monitor_counts_index(connection: sqlite3.Connection) -> None:
    """Queue-owner projection for exact nonempty count/date monitor queries.

    A typed prefix makes the same-snapshot legacy-number guard a small seek.
    Only positive integer cohorts may change traversal order: floating sums
    retain the original status projection and its accumulation order.
    """
    connection.execute(f"CREATE INDEX IF NOT EXISTS {MONITOR_COUNTS_INDEX} "
                       f"ON tasks({','.join(MONITOR_COUNTS_COLUMNS)}) WHERE {MONITOR_COUNTS_PREDICATE}")


def monitor_counts_index(connection: sqlite3.Connection) -> str:
    return _eta_index(connection, MONITOR_COUNTS_INDEX, MONITOR_COUNTS_COLUMNS, MONITOR_COUNTS_PREDICATE)


def monitor_counts_sql(connection: sqlite3.Connection, query: str, parameters: tuple) -> str:
    """Choose a physical projection inside the caller's existing transaction.

    Counts remain exact SQL aggregates; no derived counters or task edits.
    This accepts only the bar owner's dataset cohort aggregate. Unknown query
    shapes and older owners retain their original SQL. All positive integers
    can be added in any order without changing SUM or overflow behavior.
    """
    if (query.count("FROM tasks WHERE dataset IN (") != 1
            or not query.endswith("AND state='complete' AND rows>0 GROUP BY dataset")):
        return query
    hint = monitor_counts_index(connection)
    if not hint:
        return query
    legacy_hint = _eta_index(connection, STATUS_INDEX, STATUS_COLUMNS)
    # The owner installs both indexes. Without its original projection there
    # is no proven legacy accumulation order to fall back to.
    if not legacy_hint:
        return query
    non_integer = connection.execute(
        f"SELECT 1 FROM tasks{hint} WHERE dataset IN ("
        + ",".join("?" for _ in parameters)
        + ") AND state='complete' AND rows>0 "
        "AND typeof(rows) IN ('null','real','text','blob') LIMIT 1", parameters,
    ).fetchone()
    if non_integer:
        return query.replace("FROM tasks WHERE", f"FROM tasks{legacy_hint} WHERE", 1)
    return query.replace("FROM tasks WHERE", f"FROM tasks{hint} WHERE", 1).replace(
        "GROUP BY dataset", "AND typeof(rows)='integer' GROUP BY dataset", 1)


def ensure_release_reserve_index(connection: sqlite3.Connection) -> None:
    """Original owner only: the small release-hour cohort, not all history."""
    connection.execute(f"CREATE INDEX IF NOT EXISTS {RELEASE_RESERVE_INDEX} "
                       f"ON tasks({','.join(RELEASE_RESERVE_COLUMNS)}) WHERE {RELEASE_RESERVE_PREDICATE}")


def ensure_us_publication_index(connection: sqlite3.Connection) -> None:
    """Keep early observations searchable without scanning finalized history."""
    connection.execute(f"CREATE INDEX IF NOT EXISTS {US_PUBLICATION_INDEX} "
                       f"ON tasks({','.join(US_PUBLICATION_COLUMNS)}) WHERE {US_PUBLICATION_PREDICATE}")


def ensure_periodic_index(connection: sqlite3.Connection) -> None:
    """Periodic policy reconciliation must not traverse all minute history."""
    connection.execute(f"CREATE INDEX IF NOT EXISTS {PERIODIC_INDEX} "
                       f"ON tasks({','.join(PERIODIC_COLUMNS)}) WHERE {PERIODIC_PREDICATE}")


def periodic_index(connection: sqlite3.Connection) -> str:
    row = connection.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
                             (PERIODIC_INDEX,)).fetchone()
    expected = (f"CREATE INDEX {PERIODIC_INDEX} "
                f"ON tasks({','.join(PERIODIC_COLUMNS)}) WHERE {PERIODIC_PREDICATE}")
    return (f" INDEXED BY {PERIODIC_INDEX}"
            if row and isinstance(row[0], str) and row[0].split() == expected.split() else "")


def us_publication_index(connection: sqlite3.Connection) -> str:
    row = connection.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
                             (US_PUBLICATION_INDEX,)).fetchone()
    expected = (f"CREATE INDEX {US_PUBLICATION_INDEX} "
                f"ON tasks({','.join(US_PUBLICATION_COLUMNS)}) WHERE {US_PUBLICATION_PREDICATE}")
    return (f" INDEXED BY {US_PUBLICATION_INDEX}"
            if row and isinstance(row[0], str) and row[0].split() == expected.split() else "")


def release_reserve_index(connection: sqlite3.Connection) -> str:
    """Pin only an exactly recognized physical projection; legacy readers work."""
    row = connection.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
                             (RELEASE_RESERVE_INDEX,)).fetchone()
    expected = (f"CREATE INDEX {RELEASE_RESERVE_INDEX} "
                f"ON tasks({','.join(RELEASE_RESERVE_COLUMNS)}) WHERE {RELEASE_RESERVE_PREDICATE}")
    if not row or not isinstance(row[0], str) or row[0].split() != expected.split():
        return ""
    return f" INDEXED BY {RELEASE_RESERVE_INDEX}"


def ensure_status_index(connection: sqlite3.Connection) -> None:
    """Owner setup only; run its existing bounded optimize_queue afterwards.

    Creating an index without refreshing planner statistics is not a supported
    deployment: other task joins share this table. Do not remove the narrower
    existing indexes or maintain statistics from a read-only telemetry reader.
    """
    connection.execute(
        f"CREATE INDEX IF NOT EXISTS {STATUS_INDEX} "
        f"ON tasks({','.join(STATUS_COLUMNS)})"
    )
    ensure_monitor_counts_index(connection)


def dispatch_indexes(connection: sqlite3.Connection) -> tuple[str, str, str]:
    """Keep the new status projection out of outstanding/due admission scans.

    Fresh/legacy queues may not have useful statistics yet. Preserve the
    selector's existing bounded index contract independently of the heartbeat
    projection. Read-only older schemas retain their original automatic plan;
    this function neither creates an index nor changes a task/cursor.
    """
    names = (STATUS_INDEX, "idx_finmind_outstanding_dispatch",
             "idx_finmind_complement_queue", "idx_finmind_due_refresh")
    found = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND name IN (?,?,?,?)", names
    )}
    if STATUS_INDEX not in found:
        return "", "", ""
    return tuple(f" INDEXED BY {name}" if name in found else "" for name in names[1:])
