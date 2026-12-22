"""Acquire every documented FinMind Free dataset not owned by the four base jobs.

The FinLab catalog is a field catalog, not a proof of equivalent provider rows or
historical coverage.  Keep these FinMind responses separate and research-only.
One SQLite queue and the same host-global FinMind limiter make a large universe
resumable without loading hundreds of thousands of task receipts into memory.
"""

from __future__ import annotations

import argparse
from contextlib import closing
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
import fcntl
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import re
import signal
import shutil
import sqlite3
import sys
import threading
import time
import zipfile
import zlib
from downloader.finmind_runtime import idle_heartbeat, wait_for_next_cycle, retryable_queue_error, optimize_queue
from downloader.finmind_queue_indexes import (dispatch_indexes, ensure_status_index, ensure_release_reserve_index,
                                             ensure_us_publication_index, ensure_periodic_index,
                                             ensure_eta_read_indexes, periodic_index, PERIODIC_PREDICATE,
                                             ensure_priority_zero_dispatch_index, priority_zero_candidate,
                                             priority_zero_due, background_candidate, deadline_index)
from downloader.finmind_status_aggregates import StatusConnection, task_status_aggregates
from downloader.finmind_status_aggregates import (
    _generation as _status_file_generation, prepare_status_reader, accept_status_reader,
)
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from typing import Any, Callable

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests
from urllib3.exceptions import ReadTimeoutError
from stockagent.data_sync.acquisition_capacity_sampler import (
    AcquisitionCapacitySampler, capacity_retry_delay_seconds,
    capacity_probe_pending as _capacity_probe_pending,
)

from downloader.artifact_io import (atomic_write_bytes, atomic_write_json, atomic_write_parquet,
                                    durable_replace, table_from_records)
from downloader.finmind_parent_recovery import repair_content_addressed_collision
from downloader.common import SharedRateLimiter, load_env_file
from downloader.download_finmind_free import API_URL, TAIPEI, ProviderError, _record_request_start
from downloader.finmind_account import backfill_budget, pacing_interval, rate_limiter, verified_account, refresh_dispatch_account, reconcile_queue_entitlement
from downloader.finmind_errors import SourceError
from downloader.finmind_batching import RangeBatch
from downloader.finmind_scheduling import (
    PRODUCT_HISTORY_STARTS, incremental_reservation, next_release_check, _read_metadata,
    PERIODIC_RELEASE_CLOCKS, periodic_release_boundary,
)
from downloader.finmind_volume_units import annotate_stock_share_units
from downloader.finmind_history_refresh import (
    DAILY_EQUITY, INCREMENTAL_HISTORY, canonical_us_id, migrate_us_aliases, read_baseline,
    request_plan, merge_response, adjusted_history_changed,
)
from downloader.finmind_updates import received_rows, retain_observation, record_success, set_next_check, record_failure
from downloader import finmind_supplemental as supplemental
from downloader import finmind_news as news
from downloader import finmind_retry_cohorts as retry_cohorts
from downloader import finmind_retry_policy as retry_policy
from downloader import finmind_storage_objects as storage_objects
from downloader import finmind_object_pipeline as object_pipeline
from downloader import finmind_json_pipeline as json_pipeline
from downloader.finmind_history_order import (HISTORY_STAGES, first_unfinished_dataset, has_unseeded_frontier,
                                             metadata as history_order_metadata)
from downloader.finmind_catalog import (
    ALL_DATASETS as ALL_DATASETS,
    BULK_GLOBAL_HISTORY,
    CURRENCIES,
    DERIVATIVE_HISTORY,
    DERIVATIVE_SNAPSHOTS,
    FIXED_ID_HISTORY,
    GLOBAL_EQUITY_HISTORY,
    GLOBAL_HISTORY,
    GLOBAL_RELEASE_HOUR_TAIPEI,
    GLOBAL_START_YEAR,
    INSTITUTIONAL_NAMES,
    LIVE_SNAPSHOT_ENDPOINTS,
    LONG_INSTITUTIONAL,
    PER_ID_REQUIRED,
    SNAPSHOTS,
    TW_SYMBOL_HISTORY,
    WIDE_INSTITUTIONAL,
)


SOURCE_CATALOG = "https://github.com/FinMind/FinMind-MCP/blob/master/knowledge/datasets.md"
MIN_FREE_BYTES = 25 * 1024**3
BULK_MAX_RESPONSE_BYTES = 64 * 1024 * 1024
BULK_MAX_RESPONSE_ROWS = 1_000_000
STATUS_INTERVAL_SECONDS = 20
GOLD_TIMESTAMP_CONTRACT_VERSION = 1
DISPATCH_CONTRACT_VERSION = 28  # Resume truncated option histories from their verified windows.
# One shared-quota probe plus hash-verified local replay establishes the upper
# bound at inclusive midnight, not at the end of that calendar day.
GOLD_RANGE_PROOF = "artifacts/data_quality/finmind_gold_range_20260927T030804094218Z.json"


@dataclass(frozen=True)
class Task:
    dataset: str
    data_id: str
    partition: str
    kind: str
    priority: int
    state: str


def _publication_error(exception):
    """Same allowlisted diagnostics for serial/parallel validation failures."""
    if isinstance(exception, SourceError):
        return exception
    if isinstance(exception, CapacityDeferred):
        return SourceError('source_write_headroom', retry_after=60)
    validation_codes = {
        'news_invalid_timestamp', 'news_response_outside_day', 'news_identity_type_mismatch', 'news_invalid_link',
        'history_response_outside_range', 'history_wrong_data_id', 'history_duplicate_date',
        'unexpected_empty_after_nonempty', 'supplemental_partition_before_identity_history_floor',
        'supplemental_invalid_date', 'supplemental_response_outside_range',
        'supplemental_missing_market_identity', 'supplemental_wrong_data_id',
    }
    code = str(exception) if isinstance(exception, ValueError) and str(exception) in validation_codes else 'storage_or_schema_error'
    error = SourceError(code, retry_after=900)
    if code == 'storage_or_schema_error':
        # Retain the failure stage, never exception text, request arguments,
        # frame locals, credentials or source body. Repeated retries of an
        # opaque umbrella error supplied no evidence for repairing its cause.
        frames, trace = [], exception.__traceback__
        while trace is not None:
            frame = trace.tb_frame.f_code
            frames.append({'file': Path(frame.co_filename).name,
                           'function': frame.co_name, 'line': trace.tb_lineno})
            trace = trace.tb_next
        error.local_diagnostic = {'exception_type': type(exception).__name__, 'frames': frames[-12:]}
        if isinstance(exception, OSError) and type(exception.errno) is int:
            error.local_diagnostic['errno'] = exception.errno
    return error


def _now() -> datetime:
    return datetime.now(UTC)


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat()


def _db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    origin = _status_file_generation(path)
    connection = sqlite3.connect(path, timeout=10, factory=StatusConnection)
    try:
        if origin is not None and origin == _status_file_generation(path):
            connection._status_origin = origin
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA busy_timeout=10000")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                dataset TEXT NOT NULL, data_id TEXT NOT NULL, partition TEXT NOT NULL,
                kind TEXT NOT NULL, priority INTEGER NOT NULL, state TEXT NOT NULL,
                next_attempt_at_utc TEXT, last_attempt_at_utc TEXT,
                rows INTEGER NOT NULL DEFAULT 0, bytes INTEGER NOT NULL DEFAULT 0,
                first_data_date TEXT, last_data_date TEXT, receipt_path TEXT,
                error_code TEXT,
                PRIMARY KEY (dataset, data_id, partition)
            )
        """)
        connection.execute(
            "CREATE INDEX IF NOT EXISTS idx_finmind_complement_queue "
            "ON tasks(priority, next_attempt_at_utc, state)"
        )
        # Sponsor shares this initializer and rotates equally ranked datasets.
        connection.execute(
            "CREATE INDEX IF NOT EXISTS idx_finmind_priority_dataset_partition "
            "ON tasks(priority, dataset, partition DESC)"
        )
        connection.execute("CREATE INDEX IF NOT EXISTS idx_finmind_dataset_state ON tasks(dataset,state)")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_finmind_outstanding_dispatch "
                           "ON tasks(state,dataset,next_attempt_at_utc,priority) "
                           "WHERE state IN ('pending','failed')")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_finmind_due_refresh "
                           "ON tasks(next_attempt_at_utc,priority,dataset) "
                           "WHERE state IN ('complete','observed_empty') AND next_attempt_at_utc IS NOT NULL")
        # Heartbeats retain exact aggregates, not a TTL or completion counter.
        # Bounded planner maintenance below is essential: an unanalyzed wide
        # index can otherwise hurt the independent frontier/dispatch joins.
        ensure_status_index(connection)
        ensure_release_reserve_index(connection)
        ensure_us_publication_index(connection)
        ensure_periodic_index(connection)
        ensure_eta_read_indexes(connection)
        ensure_priority_zero_dispatch_index(connection)
        connection.execute("CREATE INDEX IF NOT EXISTS idx_finmind_denied_dataset ON tasks(dataset) "
                           "WHERE state='not_entitled' AND kind!='year'")
        retry_cohorts.ensure_schema(connection)
        retry_policy.migrate(connection, path.parent, _now())
        retry_cohorts.reconcile(connection, _now())
        from downloader.finmind_monitor_contributions import install_journal
        install_journal(connection)
        # Reusing this connection every normal batch also maintains evolving
        # cardinalities. Missing statistics previously defeated deadline seeks.
        optimize_queue(connection)
    except BaseException:
        # The caller's closing() context has not been entered yet. Release even
        # interrupted/BUSY initialization; the existing retry path owns recovery.
        connection.close()
        raise
    return connection


def _add_tasks(connection: sqlite3.Connection, rows: list[tuple[str, str, str, str, int]]) -> None:
    if not rows:
        return
    connection.executemany(
        "INSERT OR IGNORE INTO tasks(dataset,data_id,partition,kind,priority,state) "
        "VALUES (?,?,?,?,?,'pending')", rows,
    )
    connection.commit()


def _snapshot_receipt(root: Path, dataset: str) -> dict[str, Any]:
    path = root / "receipts" / dataset / "all" / "latest.json"
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _snapshot_ids(root: Path, dataset: str, column: str) -> list[str]:
    receipt = _snapshot_receipt(root, dataset)
    relative = receipt.get("parquet_path")
    if receipt.get("status") != "complete" or not isinstance(relative, str):
        return []
    path = (root / relative).resolve()
    if not path.is_relative_to(root.resolve()) or not path.is_file():
        return []
    if path.stat().st_size != receipt.get("parquet_size_bytes"):
        return []
    from downloader.parquet_integrity import parquet_receipt_error
    if parquet_receipt_error(root, receipt):
        return []
    try:
        from stockagent.data.partitioned_parquet import read_table
        table = read_table(path, columns=[column, "type"] if dataset == "TaiwanFutOptDailyInfo" else [column])
    except (OSError, ValueError, KeyError, pa.ArrowException):
        return []
    rows = table.to_pylist()
    return sorted({str(row[column]).strip() for row in rows if row.get(column)})


def _derivative_ids(root: Path, kind: str) -> list[str]:
    receipt = _snapshot_receipt(root, "TaiwanFutOptDailyInfo")
    relative = receipt.get("parquet_path")
    if receipt.get("status") != "complete" or not isinstance(relative, str):
        return []
    path = (root / relative).resolve()
    if not path.is_relative_to(root.resolve()) or not path.is_file():
        return []
    try:
        if (path.stat().st_size != receipt.get("parquet_size_bytes")
                or _sha256(path) != receipt.get("sha256")):
            return []
        from stockagent.data.partitioned_parquet import read_table
        rows = read_table(path, columns=["code", "type"]).to_pylist()
    except (OSError, ValueError, KeyError, pa.ArrowException):
        return []
    return sorted({str(row["code"]).strip() for row in rows
                   if row.get("code") and row.get("type") == kind})


def _official_delisted_ids(root: Path) -> set[str]:
    """Retain former stocks missing from FinMind's current security snapshot."""
    public_root = root.parents[1] / "data_tw_public"
    symbols: set[str] = set()
    for venue in ("twse", "tpex"):
        path = public_root / f"{venue}_delisted_company.parquet"
        if not path.is_file():
            continue
        try:
            from stockagent.data.partitioned_parquet import read_table
            values = read_table(path, columns=["symbol"]).column("symbol").to_pylist()
        except (OSError, ValueError, KeyError, pa.ArrowException):
            continue
        symbols.update(str(value).strip() for value in values
                       if value and re.fullmatch(r"[1-9][0-9]{3}|9[0-9]{5}", str(value).strip()))
    return symbols


def _snapshot_derivative_products(root: Path) -> dict[str, list[str]]:
    from downloader.parquet_integrity import parquet_receipt_error
    receipt = _snapshot_receipt(root, 'TaiwanFutOptTickInfo')
    if not receipt or parquet_receipt_error(root, receipt):
        return {}
    groups = {dataset: set() for dataset in DERIVATIVE_SNAPSHOTS}
    from stockagent.data.partitioned_parquet import read_table
    for row in read_table(root / receipt['parquet_path'], columns=['code','callput']).to_pylist():
        code, callput = str(row.get('code','')), str(row.get('callput',''))
        if not re.fullmatch(r'[A-Z0-9]{3}', code[:3]) or len(code) < 5:
            continue
        dataset = 'taiwan_options_snapshot' if '權' in callput else 'taiwan_futures_snapshot' if callput == '-' else None
        if dataset:
            groups[dataset].add(code[:3])
    return {dataset: sorted(ids) for dataset, ids in groups.items()}


def _add_missing_identifiers(connection: sqlite3.Connection, dataset: str,
                             identifiers: list[str], *, priority: int) -> None:
    if not identifiers:
        return
    present = {row[0] for row in connection.execute(
        "SELECT data_id FROM tasks WHERE dataset=?", (dataset,)
    )}
    _add_tasks(connection, [(dataset, identifier, "history", "id_history", priority)
                            for identifier in identifiers if identifier not in present])


def _reconcile_periodic_publication(connection: sqlite3.Connection, now: datetime) -> int:
    """Move legacy successful weekend renewals, keeping fetch/receipt evidence.

    Backfills, empty identities and failed/corrected tasks remain executable on
    their existing clocks. A weekday already overdue stays due: skipping a
    publishing weekend must not suppress an unperformed weekday catch-up.
    """
    connection.execute('CREATE TABLE IF NOT EXISTS finmind_periodic_clock_migrations ('
                       'id INTEGER PRIMARY KEY,version INTEGER NOT NULL,dataset TEXT NOT NULL,'
                       'data_id TEXT NOT NULL,partition TEXT NOT NULL,prior_deadline TEXT NOT NULL,'
                       'new_deadline TEXT NOT NULL,changed_at_utc TEXT NOT NULL)')
    changed = 0
    for dataset in PERIODIC_RELEASE_CLOCKS:
        rows = connection.execute(
            "SELECT data_id,partition,next_attempt_at_utc,last_attempt_at_utc FROM tasks "
            "WHERE dataset=? AND kind='id_history' AND priority=0 AND state='complete' "
            'AND rows>0 AND next_attempt_at_utc IS NOT NULL', (dataset,)).fetchall()
        for identifier, partition, prior, attempted in rows:
            try:
                due, observed = datetime.fromisoformat(prior), datetime.fromisoformat(attempted)
                if due.tzinfo is None or observed.tzinfo is None or observed > now or due < observed:
                    continue
            except (TypeError, ValueError):
                continue
            revised = periodic_release_boundary(dataset, due)
            if revised == due:
                continue
            connection.execute('INSERT INTO finmind_periodic_clock_migrations '
                               '(version,dataset,data_id,partition,prior_deadline,new_deadline,changed_at_utc) '
                               'VALUES (1,?,?,?,?,?,?)',
                               (dataset, identifier, partition, prior, _iso(revised), _iso(now)))
            connection.execute('UPDATE tasks SET next_attempt_at_utc=? '
                               'WHERE dataset=? AND data_id=? AND partition=?',
                               (_iso(revised), dataset, identifier, partition))
            changed += 1
    return changed


def _repair_taiex_query_dates(connection: sqlite3.Connection, root: Path, now: datetime) -> int:
    """Requeue proven wrong-date empties once; preserve observations and receipts.

    The old generic floor clamped every pre-2019 TAIEX request to the 2019-01-01
    holiday. Never treat those empty responses as a search of the intended day.
    A valid old response, an exhausted task or another stock is not reopened.
    """
    connection.execute('CREATE TABLE IF NOT EXISTS finmind_taiex_query_date_repairs ('
                       'partition TEXT PRIMARY KEY,prior_task_json TEXT NOT NULL,'
                       'receipt_sha256 TEXT NOT NULL,changed_at_utc TEXT NOT NULL)')
    connection.execute('CREATE TABLE IF NOT EXISTS finmind_source_query_repair_checks ('
                       'name TEXT PRIMARY KEY,metadata_json TEXT NOT NULL)')
    name = 'taiex_identity_history_floor_v6'
    if connection.execute('SELECT 1 FROM finmind_source_query_repair_checks WHERE name=?', (name,)).fetchone():
        return 0
    cursor = connection.execute("SELECT * FROM tasks WHERE dataset='TaiwanStockKBar' AND data_id='TAIEX' "
                                "AND partition<'2019-01-01' AND state='observed_empty' AND rows=0")
    columns = [item[0] for item in cursor.description]
    repaired = checked = 0
    for values in cursor.fetchall():
        task = dict(zip(columns, values))
        checked += 1
        relative = task.get('receipt_path')
        if not isinstance(relative, str) or not relative:
            continue
        path = root / relative
        if Path(relative).is_absolute() or '..' in Path(relative).parts or path.is_symlink() \
                or not path.resolve().is_relative_to(root.resolve()):
            continue
        try:
            with path.open('rb') as stream:
                body = stream.read(64 * 1024 + 1)
            if len(body) > 64 * 1024:
                continue
            receipt = json.loads(body)
        except (OSError, ValueError):
            continue
        if not isinstance(receipt, dict) or not isinstance(receipt.get('request'), dict):
            continue
        request = receipt['request']
        if (receipt.get('dataset') != 'TaiwanStockKBar' or receipt.get('data_id') != 'TAIEX'
                or receipt.get('partition') != task['partition'] or receipt.get('rows') != 0
                or receipt.get('status') != 'observed_empty' or request.get('endpoint') != 'data'
                or request.get('request_start_date') != '2019-01-01'
                or request.get('request_end_date') != task['partition']):
            continue
        connection.execute('INSERT OR IGNORE INTO finmind_taiex_query_date_repairs VALUES (?,?,?,?)',
                           (task['partition'], json.dumps(task, sort_keys=True), hashlib.sha256(body).hexdigest(), now.isoformat()))
        connection.execute("UPDATE tasks SET state='pending',next_attempt_at_utc=NULL,"
                           "error_code='taiex_history_query_date_repair' "
                           "WHERE dataset='TaiwanStockKBar' AND data_id='TAIEX' AND partition=?", (task['partition'],))
        repaired += 1
    connection.execute('INSERT INTO finmind_source_query_repair_checks VALUES (?,?)',
                       (name, json.dumps({'contract_version': 6, 'checked': checked, 'requeued': repaired,
                                         'observed_at_utc': now.isoformat(), 'raw_receipts_modified': 0})))
    return repaired


def _reconcile_current_supplemental_history(connection: sqlite3.Connection, today: date) -> None:
    """Separate recent renewable history from immutable historical rechecks.

    A compact source's completed full history can still publish new values.
    Continuous minute backfill must not starve it just because its original
    history priority was 2. Older series remain eligible maintenance, not
    proven inactive or complete; failed and terminal keys are not rewritten.
    """
    cutoff = (today - timedelta(days=14)).isoformat()
    for dataset, source in supplemental.SOURCES.items():
        if source.grain != 'history' or source.priority == 0:
            continue
        connection.execute(
            "UPDATE tasks SET priority=CASE WHEN last_data_date>=? THEN 0 ELSE ? END "
            "WHERE dataset=? AND kind='id_history' AND state='complete' "
            "AND priority!=CASE WHEN last_data_date>=? THEN 0 ELSE ? END",
            (cutoff, source.priority, dataset, cutoff, source.priority))


def _periodic_refresh_tasks(connection: sqlite3.Connection, year: int) -> list:
    return connection.execute(
        "SELECT dataset,data_id,partition,kind,state,last_attempt_at_utc,next_attempt_at_utc "
        f"FROM tasks{periodic_index(connection)} WHERE {PERIODIC_PREDICATE} "
        "AND state IN ('complete','observed_empty') "
        "AND (kind='snapshot' OR (kind='year' AND partition=?))", (str(year),),
    ).fetchall()


def _populate(connection: sqlite3.Connection, root: Path, *, today: date) -> None:
    _recover_bulk_year_claims(connection)
    json_pipeline.recover_claims(connection)
    _repair_taiex_query_dates(connection, root, _now())
    jobs: list[tuple[str, str, str, str, int]] = []
    jobs.extend((dataset, "", "latest", "snapshot", 0) for dataset in SNAPSHOTS if dataset not in DERIVATIVE_SNAPSHOTS)
    # Empty-ID bulk snapshots are rejected by these endpoints despite an old
    # documentation comment. The verified live master gives product prefixes.
    for dataset, ids in _snapshot_derivative_products(root).items():
        jobs.extend((dataset, identifier, 'latest', 'snapshot', 0) for identifier in ids)
    connection.execute("UPDATE tasks SET state='deprecated_query_shape',next_attempt_at_utc=NULL "
                       "WHERE dataset IN ('taiwan_futures_snapshot','taiwan_options_snapshot') AND data_id='' "
                       "AND state IN ('invalid_request','pending','observed_empty')")
    for dataset, first_year in GLOBAL_START_YEAR.items():
        jobs.extend((dataset, "", str(year), "year",
                     0 if year == today.year else 1 if year >= 2014 else 3)
                    for year in range(first_year, today.year + 1))
    for dataset, identifiers in FIXED_ID_HISTORY.items():
        jobs.extend((dataset, identifier, "history", "id_history", 1)
                    for identifier in identifiers)
    _add_tasks(connection, jobs)
    connection.execute(
        "UPDATE tasks SET state='pending', next_attempt_at_utc=NULL "
        "WHERE dataset='TaiwanStockParValueChange' AND state='outside_documented_range'"
    )
    # Migrate the old date-only requests without deleting their audit rows.
    # They were denied because their query shape needs a paid entitlement.
    for dataset in PER_ID_REQUIRED:
        connection.execute(
            "UPDATE tasks SET state='deprecated_query_shape', next_attempt_at_utc=NULL "
            "WHERE dataset=? AND kind='year' AND state!='deprecated_query_shape'",
            (dataset,),
        )
    for dataset, first_year in GLOBAL_START_YEAR.items():
        connection.execute(
            "UPDATE tasks SET state='outside_documented_range', next_attempt_at_utc=NULL "
            "WHERE dataset=? AND kind='year' AND CAST(partition AS INTEGER)<? "
            "AND state='pending'",
            (dataset, first_year),
        )
    # Queue priorities are policy, not immutable receipts: adjust earlier
    # deployments that seeded every historical year with the same priority.
    connection.execute(
        f"UPDATE tasks{periodic_index(connection)} SET priority=CASE WHEN partition=? THEN 0 "
        "WHEN CAST(partition AS INTEGER)>=2014 THEN 1 ELSE 3 END "
        f"WHERE {PERIODIC_PREDICATE} AND kind='year' AND priority!=CASE WHEN partition=? THEN 0 "
        "WHEN CAST(partition AS INTEGER)>=2014 THEN 1 ELSE 3 END",
        (str(today.year), str(today.year)),
    )
    _migrate_gold_timestamp_boundary(connection, root, _now())
    _reconcile_periodic_publication(connection, _now())
    connection.commit()
    for dataset, data_id, partition, kind, task_state, last_attempt, next_attempt in _periodic_refresh_tasks(connection, today.year):
        if not last_attempt:
            continue
        try:
            refreshed_at = datetime.fromisoformat(last_attempt)
        except ValueError:
            continue
        earlier = _next_refresh(Task(dataset, data_id, partition, kind, 0, task_state),
                                refreshed_at, empty=task_state == "observed_empty")
        if next_attempt is None or earlier < next_attempt:
            connection.execute(
                "UPDATE tasks SET next_attempt_at_utc=? WHERE dataset=? AND data_id=? AND partition=?",
                (earlier, dataset, data_id, partition),
            )
    connection.commit()
    stocks = sorted(set(_snapshot_ids(root, "TaiwanStockInfo", "stock_id")) |
                    _official_delisted_ids(root))
    if stocks:
        for dataset in TW_SYMBOL_HISTORY:
            _add_missing_identifiers(connection, dataset, stocks, priority=2)
        _add_missing_identifiers(connection, "TaiwanStockCapitalReductionReferencePrice",
                                 stocks, priority=2)
        _add_missing_identifiers(connection, WIDE_INSTITUTIONAL, stocks, priority=3)
    connection.execute(
        "UPDATE tasks SET kind='derived' WHERE dataset=? AND kind='id_history'",
        (WIDE_INSTITUTIONAL,),
    )
    for dataset in DERIVATIVE_HISTORY:
        kind = "TaiwanOptionDaily" if "Option" in dataset else "TaiwanFuturesDaily"
        identifiers = _derivative_ids(root, kind)
        _add_missing_identifiers(connection, dataset, identifiers, priority=3)
    for dataset, kind in (("TaiwanFuturesDealerTradingVolumeDaily", "TaiwanFuturesDaily"),
                          ("TaiwanOptionDealerTradingVolumeDaily", "TaiwanOptionDaily")):
        _add_missing_identifiers(connection, dataset, _derivative_ids(root, kind), priority=3)
    _add_missing_identifiers(connection, "TaiwanExchangeRate", list(CURRENCIES), priority=1)
    for dataset, source in GLOBAL_EQUITY_HISTORY.items():
        identifiers = _snapshot_ids(root, source, "stock_id")
        if dataset == "USStockPrice":
            identifiers = sorted({canonical_us_id(value) for value in identifiers})
        _add_missing_identifiers(connection, dataset, identifiers, priority=4)
    migrate_us_aliases(connection)
    # Recover interrupted parent publication without creating another API lane.
    connection.execute("INSERT OR IGNORE INTO tasks(dataset,data_id,partition,kind,priority,state) "
                       "SELECT 'TaiwanStockTradingDailyReportSecIdAgg',data_id,partition,'derived',7,'pending' "
                       "FROM tasks WHERE dataset='TaiwanStockTradingDailyReport' AND state='complete'")
    from stockagent.live.market_status import tw_stock_day_decision
    from functools import lru_cache

    @lru_cache(maxsize=128)
    def day_decision(day: date):
        return tw_stock_day_decision(day, parquet_root=root.parents[1] / 'data_tw_public', observed=_now())

    news.seed(connection, today)
    # Reuse Sponsor's canonical receipt/byte-verified cash-session loader.
    # Do not apply this calendar to futures/option timestamp-date partitions.
    from downloader.download_finmind_sponsor import _official_session_calendar
    from downloader.finmind_us_calendar import published_calendar
    supplemental.seed(connection, {
        "stocks": stocks,
        "futures": _derivative_ids(root, "TaiwanFuturesDaily"),
        "options": _derivative_ids(root, "TaiwanOptionDaily"),
        "bonds": _snapshot_ids(root.parent / "sponsor", "TaiwanStockConvertibleBondInfo", "cb_id"),
        "brokers": _snapshot_ids(root, "TaiwanSecuritiesTraderInfo", "securities_trader_id"),
        "us": sorted({canonical_us_id(value) for value in _snapshot_ids(root, "USStockInfo", "stock_id")}),
    }, _now(), day_decision=day_decision, official_sessions=_official_session_calendar(),
       additional_calendars=published_calendar(_now()), include_status=False)
    _reconcile_current_supplemental_history(connection, today)
    # A completed history is a renewable observation, not a one-off archive.
    # Migrate the former 30-day delay, preserving the last actual fetch clock.
    for dataset, identifier, partition, state, attempted, due, priority, latest in connection.execute(
        "SELECT dataset,data_id,partition,state,last_attempt_at_utc,next_attempt_at_utc,priority,last_data_date FROM tasks "
        "WHERE dataset IN (?,?,?,?) AND state IN ('complete','observed_empty')",
        tuple(sorted(DAILY_EQUITY)),
    ).fetchall():
        if not attempted:
            continue
        task = Task(dataset, identifier, partition, "id_history", 0, state)
        earlier = _next_refresh(task, datetime.fromisoformat(attempted), empty=state == "observed_empty", latest_date=latest)
        next_due = min(earlier, due) if due else earlier
        next_priority = 0 if state == 'complete' and latest and latest >= (today - timedelta(days=14)).isoformat() else 4
        if priority == next_priority and due == next_due:
            continue
        connection.execute(
            "UPDATE tasks SET priority=?,next_attempt_at_utc=? WHERE dataset=? AND data_id=? AND partition=?",
            (next_priority, next_due,
             dataset, identifier, partition),
        )
    # Invalid requests and account denials must not be retried automatically:
    # FinMind documents that repeated 4xx responses can block the entire IP.
    for (dataset,) in connection.execute(
        "SELECT DISTINCT dataset FROM tasks WHERE state='not_entitled' AND kind!='year'"
    ).fetchall():
        connection.execute(
            "UPDATE tasks SET state='not_entitled', error_code='not_entitled', "
            "next_attempt_at_utc=NULL WHERE dataset=? AND state='pending'",
            (dataset,),
        )
    connection.commit()


def _next_task(connection: sqlite3.Connection, now: datetime,
               *, delegated: frozenset[str] = frozenset(),
               incremental_only: bool = False,
               background_only: bool = False,
               datasets: tuple[str, ...] | None = None,
               advance_cursor: bool = False,
               required_keys: tuple[tuple[str, str, str], ...] | None = None,
               source_verification_priority: bool = False,
               finite_query_priority: bool = False) -> Task | None:
    from downloader import finmind_product_query_verification as product_verification
    retry_filter, retry_args = retry_cohorts.admission_clause(connection, now)
    if required_keys is not None:
        # Bounded accounting repairs use this same owner, storage and quota
        # lane. Completed/empty, inflight, blocked and cooling keys are not
        # reset or replaced, and there is no fallback to unrelated history.
        for dataset, data_id, partition in required_keys:
            if ((dataset in delegated and not product_verification.permits(connection, (dataset, data_id, partition)))
                    or (datasets is not None and dataset not in datasets)):
                continue
            row = connection.execute(
                'SELECT dataset,data_id,partition,kind,priority,state FROM tasks '
                'WHERE dataset=? AND data_id=? AND partition=? '
                "AND state IN ('pending','failed') "
                'AND (next_attempt_at_utc IS NULL OR next_attempt_at_utc<=?)' + retry_filter,
                (dataset, data_id, partition, _iso(now), *retry_args)).fetchone()
            if row and (not incremental_only or row[4] == 0 or row[3] == 'derived') \
                    and (not background_only or row[4] > 0):
                return Task(*row)
        return None
    if not incremental_only and datasets is None:
        from downloader.provider_priority import finmind_candidate
        requested = finmind_candidate(connection, now, delegated=delegated,
                                      retry_filter=retry_filter, retry_args=retry_args,
                                      background_only=background_only,
                                      preempt_foreign_history=finite_query_priority)
        if requested is not None:
            return Task(*requested)
        if source_verification_priority and (background_only or not product_verification.release_due(
                connection, now, delegated, retry_filter, retry_args, yield_foreign_history=True)):
            verified = product_verification.next_task(connection, now, retry_filter, retry_args)
            if verified is not None:
                return Task(*verified)
    # A finite, operator-requested backfill shares this worker and its quota.
    # Never bypass the caller's incremental-only reserve or terminal failures.
    if not incremental_only and datasets is None and connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='finmind_priority_tasks'").fetchone():
        excluded_due = (' AND dataset NOT IN (' + ','.join('?' for _ in delegated) + ')'
                        if delegated else '')
        if background_only or not priority_zero_due(connection, _iso(now), excluded_due + retry_filter,
                                                     (*sorted(delegated), *retry_args)):
            # A registered source-quality comparison requests a different
            # query shape; a healthy whole-market owner cannot complete it.
            # It remains finite and below due refreshes and the same quota.
            verified = product_verification.next_task(connection, now, retry_filter, retry_args)
            if verified is not None:
                return Task(*verified)
            excluded_priority = (' AND t.dataset NOT IN (' + ','.join('?' for _ in delegated) + ')'
                                 if delegated else '')
            row = connection.execute(
                # Completed finite overrides can be much larger than today's
                # outstanding set. Seek their dataset prefixes through the PK,
                # then visit only outstanding tasks in those datasets. This is
                # equivalent to the join, including multiple dataset scopes;
                # it does not cache state or weaken release/repair admission.
                'WITH RECURSIVE override_datasets(dataset) AS ('
                'SELECT MIN(dataset) FROM finmind_priority_tasks UNION ALL '
                'SELECT (SELECT MIN(dataset) FROM finmind_priority_tasks '
                'WHERE dataset>override_datasets.dataset) FROM override_datasets '
                'WHERE dataset IS NOT NULL) '
                "SELECT t.dataset,t.data_id,t.partition,t.kind,t.priority,t.state "
                # Driving from the small outstanding set avoids visiting all
                # completed operator overrides on every subsequent API call.
                "FROM tasks t CROSS JOIN finmind_priority_tasks p "
                "ON t.dataset=p.dataset AND t.data_id=p.data_id AND t.partition=p.partition "
                "WHERE t.dataset IN (SELECT dataset FROM override_datasets WHERE dataset IS NOT NULL) "
                "AND t.state IN ('pending','failed') AND "
                "(t.next_attempt_at_utc IS NULL OR t.next_attempt_at_utc<=?) "
                + excluded_priority + retry_filter.replace('tasks.', 't.') + " ORDER BY p.partition DESC,p.data_id LIMIT 1",
                (_iso(now), *sorted(delegated), *retry_args)).fetchone()
            if row:
                return Task(*row)
    excluded = " AND dataset NOT IN (" + ",".join("?" for _ in delegated) + ")" if delegated else ""
    selected = tuple(datasets) if datasets is not None else ()
    if datasets is not None:
        if not selected:
            return None
        excluded += " AND dataset IN (" + ",".join("?" for _ in selected) + ")"
    if incremental_only:
        excluded += " AND (tasks.priority=0 OR kind='derived')"
    if background_only:
        excluded += ' AND tasks.priority>0'
    first_history = None
    if not incremental_only:
        first_history = first_unfinished_dataset(connection, now, delegated=delegated, datasets=datasets,
                                                 admissible_only=True)
        if first_history:
            # Keep primary refresh/core work and local derivations independent.
            # Do not let a later ready history leap past an earlier lazy cursor
            # merely because its working set was drained. A cooling source
            # may yield capacity, without clearing its unfinished work.
            first_rank = next((index for index, stage in enumerate(HISTORY_STAGES)
                               if stage.dataset == first_history), -1)
            # Earlier completed stages may renew on their existing due clocks;
            # their maintenance is included in the cumulative ETA capacity.
            others = tuple(stage.dataset for stage in HISTORY_STAGES[first_rank + 1:])
            if others:
                excluded += " AND (tasks.priority=0 OR dataset NOT IN (" + ','.join('?' for _ in others) + '))'
        else:
            others = ()
    else:
        others = ()
    # Seek executable datasets before UNION / sorting. Outer NOT IN filtering
    # used to visit every later-stage pending candidate on each dispatch.
    # Priority-zero renewals of later history still preempt background work.
    # Walk the primary-key prefix rather than scanning all queue rows for
    # DISTINCT dataset. Include every existing queue dataset, not just today's
    # registry constants, so this optimization changes no selector semantics.
    keys = selected if datasets is not None else tuple(row[0] for row in connection.execute(
        'WITH RECURSIVE dataset_keys(dataset) AS ('
        'SELECT MIN(dataset) FROM tasks UNION ALL '
        'SELECT (SELECT MIN(dataset) FROM tasks WHERE dataset>dataset_keys.dataset) '
        'FROM dataset_keys WHERE dataset IS NOT NULL) '
        'SELECT dataset FROM dataset_keys WHERE dataset IS NOT NULL'))
    allowed = tuple(sorted(set(keys) - set(delegated)))
    if not allowed:
        return None
    early_scope = ' AND dataset IN (' + ','.join('?' for _ in allowed) + ')'
    scope_args = list(allowed)
    if others:
        early_scope += ' AND (priority=0 OR dataset NOT IN (' + ','.join('?' for _ in others) + '))'
        scope_args.extend(others)
    early_scope += retry_filter
    if incremental_only:
        early_scope += " AND (priority=0 OR kind='derived')"
    if background_only:
        early_scope += ' AND priority>0'
    early_args = (*scope_args, *retry_args)
    # Round-robin remains for primary lanes. The explicit history-stage guard
    # admits just one of the nine datasets, so fairness cannot reorder them.
    # Status previews never advance this cursor or create a table.
    if advance_cursor:
        connection.execute('CREATE TABLE IF NOT EXISTS dispatch_cursor '
                           '(priority INTEGER PRIMARY KEY,last_dataset TEXT NOT NULL)')
    has_cursor = connection.execute("SELECT 1 FROM sqlite_master WHERE name='dispatch_cursor'").fetchone()
    cursor = ("SELECT priority,last_dataset FROM dispatch_cursor" if has_cursor else
              "SELECT -1 AS priority,'' AS last_dataset WHERE 0")
    derived_guard = ("kind!='derived' OR "
        "(dataset='TaiwanStockTradingDailyReportSecIdAgg' AND EXISTS (SELECT 1 FROM tasks AS source "
        "WHERE source.dataset='TaiwanStockTradingDailyReport' AND source.data_id=tasks.data_id "
        "AND source.partition=tasks.partition AND source.state='complete')) OR (dataset=? AND EXISTS (SELECT 1 FROM tasks AS source "
        "WHERE source.dataset=? AND source.data_id=tasks.data_id "
        "AND source.partition='history' AND source.state='complete'))")
    if not background_only:
        last = connection.execute('SELECT last_dataset FROM dispatch_cursor WHERE priority=0').fetchone() if has_cursor else None
        urgent = priority_zero_candidate(connection, _iso(now), allowed, last[0] if last else '',
            retry_filter=retry_filter, retry_args=retry_args, derived_guard=derived_guard,
            derived_args=(WIDE_INSTITUTIONAL, LONG_INSTITUTIONAL))
        if urgent is not None:
            if advance_cursor:
                connection.execute('INSERT OR REPLACE INTO dispatch_cursor VALUES (?,?)', (0, urgent[0]))
                connection.commit()
            return Task(*urgent)
    if not incremental_only and (background_only or (
            not connection.execute(f'SELECT 1 FROM tasks{deadline_index(connection)} WHERE priority<0 LIMIT 1').fetchone()
            and not priority_zero_due(connection, _iso(now),
                                      ' AND dataset IN (' + ','.join('?' for _ in allowed) + ')', allowed))):
        # A positive outstanding task beats every positive finished recheck.
        # If an unfamiliar queue still has an eligible nonpositive key, keep
        # the full legacy selector and its ordering.
        history_datasets = tuple(key for key in allowed if key not in others)
        row = background_candidate(connection, _iso(now), history_datasets, has_cursor=has_cursor,
                                   retry_filter=retry_filter, retry_args=retry_args, derived_guard=derived_guard,
                                   derived_args=(WIDE_INSTITUTIONAL, LONG_INSTITUTIONAL))
        if row is not None:
            if advance_cursor:
                connection.execute('INSERT OR REPLACE INTO dispatch_cursor VALUES (?,?)', (row[4], row[0]))
                connection.commit()
            return Task(*row)
    pending_index, zero_due_index, due_index = dispatch_indexes(connection)
    query = (
        "WITH eligible AS ("
        "SELECT * FROM tasks{pending_index} WHERE state IN ('pending','failed') AND "
        "((state='pending' AND next_attempt_at_utc IS NULL) OR next_attempt_at_utc<=?) " + early_scope + ' ' +
        "UNION ALL SELECT * FROM tasks{accepted_index} WHERE state IN ('complete','observed_empty') "
        "AND next_attempt_at_utc IS NOT NULL AND next_attempt_at_utc<=? {accepted_scope}), "
        "cursors AS (" + cursor + ") "
        "SELECT tasks.dataset,data_id,partition,kind,tasks.priority,state FROM eligible tasks "
        "LEFT JOIN cursors c ON c.priority=tasks.priority WHERE 1=1 "
        + excluded + " AND (" + derived_guard + ") "
        # A due recheck of accepted historical data is maintenance, not a new
        # missing partition. It cannot beat acquisition merely because its
        # original source priority was numerically lower. Current renewals and
        # correction jobs (pending/failed) retain their actual priority.
        "ORDER BY CASE WHEN tasks.priority>0 AND state IN ('complete','observed_empty') THEN 1 ELSE 0 END, "
        "tasks.priority, CASE WHEN tasks.priority=0 AND dataset>COALESCE(c.last_dataset,'') "
        "THEN 0 WHEN tasks.priority=0 THEN 1 ELSE 0 END, "
        "CASE WHEN tasks.priority=0 THEN dataset ELSE '' END, "
        "CASE WHEN error_code LIKE 'local_integrity:%' THEN 0 ELSE 1 END, "
        # Within the same lane, an eligible repair must not wait behind an
        # unbounded stream of never-queried dates. Keep release priorities,
        # dataset rotation and existing retry cooldowns ahead of this choice.
        "CASE WHEN state='failed' THEN 0 WHEN state='pending' THEN 1 ELSE 2 END, "
        # Fairness within a background lane, never across priorities. Repairs
        # still precede ordinary history; tick cannot jump ahead of minute work.
        "CASE WHEN dataset>COALESCE(c.last_dataset,'') THEN 0 ELSE 1 END, dataset, "
        "COALESCE(next_attempt_at_utc,''), data_id, partition DESC LIMIT 1")
    args = (_iso(now), *early_args, _iso(now), *sorted(delegated), *selected, *others,
            WIDE_INSTITUTIONAL, LONG_INSTITUTIONAL)
    # Required/repair work and priority-zero renewals strictly precede old
    # maintenance in the existing CASE order. Seek that dominant set first;
    # do not sort thousands of accepted histories on every minute-bar call.
    row = connection.execute(query.format(accepted_scope='AND priority=0', pending_index=pending_index,
                                         accepted_index=zero_due_index), args).fetchone()
    if row is None:
        if first_history and has_unseeded_frontier(connection, first_history, now):
            return None  # The owner refills; a preview never mutates the cursor.
        row = connection.execute(query.format(accepted_scope='', pending_index=pending_index,
                                             accepted_index=due_index), args).fetchone()
    if row and advance_cursor:
        connection.execute('INSERT OR REPLACE INTO dispatch_cursor VALUES (?,?)', (row[4], row[0]))
        connection.commit()
    return Task(*row) if row else None


def _refill_current_history(connection, root, now, *, delegated=frozenset(), datasets=None):
    dataset = first_unfinished_dataset(connection, now, delegated=delegated, datasets=datasets,
                                      admissible_only=True)
    if not dataset or not has_unseeded_frontier(connection, dataset, now):
        return 0
    from stockagent.live.market_status import tw_stock_day_decision
    def day_decision(day):
        return tw_stock_day_decision(day, parquet_root=root.parents[1] / 'data_tw_public', observed=now)
    return supplemental.refill_history(connection, dataset, now, day_decision=day_decision)


def _sponsor_delegated(root: Path, now: datetime) -> frozenset[str]:
    """Pause redundant per-ID FinMind calls only while Sponsor is healthy.

    An unavailable/stale/blocked Sponsor worker returns ownership to Free.
    No task or receipt is deleted or marked complete by this routing decision.
    """
    from downloader.finmind_scheduling import active_sponsor_aliases
    candidates = set(TW_SYMBOL_HISTORY) | (set(DERIVATIVE_HISTORY) - set(PRODUCT_HISTORY_STARTS)) | {
        WIDE_INSTITUTIONAL, "TaiwanStockCapitalReductionReferencePrice",
        "TaiwanFuturesDealerTradingVolumeDaily", "TaiwanOptionDealerTradingVolumeDaily",
    }
    return active_sponsor_aliases(root.parent, now, candidates)


def _bulk_needed(connection: sqlite3.Connection, task: Task, today: date) -> bool:
    if task.kind != "year" or task.dataset not in BULK_GLOBAL_HISTORY or task.partition != str(today.year):
        return False
    return connection.execute(
        "SELECT 1 FROM tasks WHERE dataset=? AND kind='year' AND partition<? "
        "AND state='pending' LIMIT 1", (task.dataset, task.partition),
    ).fetchone() is not None


class _GlobalYearBatch(RangeBatch[Task]):
    """Reuse the shared request envelope for Complement's YYYY partitions."""

    def params(self) -> dict[str, str]:
        params = super().params()
        if self.dataset == "GoldPrice":
            params["end_date"] = (self.end_date + timedelta(days=1)).isoformat()
        return params

    def metadata(self) -> dict[str, Any]:
        metadata = {
            "complement_year_batch_contract_version": 1,
            "query_shape": "whole_market_inclusive_date_range",
            "request_start_date": self.start_date.isoformat(),
            "request_end_date": self.end_date.isoformat(),
            "request_end_inclusive": True, "request_count": 1,
            "request_id": self.request_id,
            "partition_count": len(self.tasks),
            "partitions": [task.partition for task in self.tasks],
            "documentation_url": SOURCE_CATALOG,
            "decoded_response_byte_limit": BULK_MAX_RESPONSE_BYTES,
            "observed_through": self.observed_through.isoformat(),
        }
        if self.dataset == "GoldPrice":
            metadata.update({
                "gold_timestamp_contract_version": GOLD_TIMESTAMP_CONTRACT_VERSION,
                "query_shape": "whole_market_naive_timestamp_range_client_half_open",
                "request_end_date": self.params()["end_date"],
                "request_end_inclusive": True,
                "request_end_semantics": "naive_midnight_not_inclusive_calendar_day",
                "covered_start_date": self.start_date.isoformat(),
                "covered_end_date": self.end_date.isoformat(),
                "covered_end_timestamp_exclusive": f"{self.params()['end_date']} 00:00:00",
                "current_day_is_partial": self.end_date == self.observed_through,
                "source_timezone": "not_declared_naive_provider_timestamp",
                "documentation_url": "https://finmind.github.io/tutor/Materials/",
                "range_boundary_proof": GOLD_RANGE_PROOF,
            })
        return metadata


def _gold_covered_rows(rows: list[dict[str, Any]], start: date, end: date,
                       ) -> tuple[list[dict[str, Any]], int]:
    """Keep the whole covered end day and discard only next midnight context."""
    if len(rows) > BULK_MAX_RESPONSE_ROWS:
        raise SourceError("bulk_response_row_limit", retry_after=60)
    lower = datetime.combine(start, datetime.min.time())
    upper = datetime.combine(end + timedelta(days=1), datetime.min.time())
    covered = []
    excluded = 0
    for row in rows:
        raw = row.get("date")
        try:
            if not isinstance(raw, str) or len(raw) < 10:
                raise ValueError("missing timestamp")
            stamp = datetime.fromisoformat(raw)
            if stamp.tzinfo is not None or stamp.date().isoformat() != raw[:10]:
                raise ValueError("unproven source timestamp clock")
        except (TypeError, ValueError):
            raise SourceError("invalid_bulk_date", retry_after=0)
        if not lower <= stamp <= upper or ("dataset" in row and row["dataset"] != "GoldPrice"):
            raise SourceError("invalid_bulk_range", retry_after=0)
        if stamp == upper:
            excluded += 1
        else:
            covered.append(row)
    return covered, excluded


def _migrate_gold_timestamp_boundary(connection: sqlite3.Connection, root: Path, now: datetime) -> int:
    """Recheck each unproven legacy year once, preserving exact old evidence."""
    connection.execute(
        "CREATE TABLE IF NOT EXISTS gold_timestamp_boundary_migration ("
        "version INTEGER NOT NULL,partition TEXT NOT NULL,observed_at_utc TEXT NOT NULL,"
        "prior_task_json TEXT NOT NULL,prior_receipt_sha256 TEXT,prior_receipt_json TEXT,"
        "PRIMARY KEY(version,partition))"
    )
    cursor = connection.execute(
        "SELECT * FROM tasks WHERE dataset='GoldPrice' AND data_id='' AND kind='year' "
        "AND state IN ('complete','observed_empty') AND NOT EXISTS ("
        "SELECT 1 FROM gold_timestamp_boundary_migration m "
        "WHERE m.version=? AND m.partition=tasks.partition)",
        (GOLD_TIMESTAMP_CONTRACT_VERSION,),
    )
    columns = [column[0] for column in cursor.description]
    selected = [dict(zip(columns, row)) for row in cursor.fetchall()]
    changed = 0
    for prior in selected:
        receipt_raw = None
        receipt = {}
        if prior.get("receipt_path"):
            path = (root / prior["receipt_path"]).resolve()
            if not path.is_relative_to(root.resolve()):
                raise SourceError("unsafe_gold_receipt_path", retry_after=0)
            try:
                receipt_raw = path.read_bytes()
                receipt = json.loads(receipt_raw)
            except (OSError, ValueError):
                # An absent/malformed old receipt is not proof of a safe upper
                # bound; retain its bytes when present and recheck that year.
                receipt = {}
        request = receipt.get("request", {}) if isinstance(receipt, dict) else {}
        if isinstance(request, dict) and request.get("gold_timestamp_contract_version") == GOLD_TIMESTAMP_CONTRACT_VERSION:
            continue
        connection.execute(
            "INSERT INTO gold_timestamp_boundary_migration VALUES (?,?,?,?,?,?)",
            (GOLD_TIMESTAMP_CONTRACT_VERSION, prior["partition"], _iso(now), json.dumps(prior, sort_keys=True),
             hashlib.sha256(receipt_raw).hexdigest() if receipt_raw is not None else None,
             receipt_raw.decode("utf-8") if receipt_raw is not None else None),
        )
        connection.execute(
            "UPDATE tasks SET state='pending',next_attempt_at_utc=?,error_code='timestamp_end_boundary_repair_due' "
            "WHERE dataset='GoldPrice' AND data_id='' AND partition=?",
            (_iso(now), prior["partition"]),
        )
        changed += 1
    return changed


def _bulk_year_schema(connection: sqlite3.Connection) -> None:
    connection.execute("CREATE TABLE IF NOT EXISTS complement_year_batch_policy ("
                       "dataset TEXT PRIMARY KEY,max_partitions INTEGER NOT NULL,"
                       "error_code TEXT NOT NULL,observed_at_utc TEXT NOT NULL)")
    connection.execute("CREATE TABLE IF NOT EXISTS complement_year_batch_claims ("
                       "dataset TEXT NOT NULL,partition TEXT NOT NULL,prior_state TEXT NOT NULL,"
                       "request_id TEXT NOT NULL,PRIMARY KEY(dataset,partition))")
    connection.execute("CREATE TABLE IF NOT EXISTS complement_year_batch_failures ("
                       "id INTEGER PRIMARY KEY AUTOINCREMENT,failed_at_utc TEXT NOT NULL,"
                       "dataset TEXT NOT NULL,error_code TEXT NOT NULL,"
                       "request_metadata_json TEXT NOT NULL,prior_tasks_json TEXT NOT NULL)")


def _recover_bulk_year_claims(connection: sqlite3.Connection) -> None:
    """A restarted single worker restores only its unfinished batch claims."""
    with connection:
        _bulk_year_schema(connection)
        connection.execute(
            "UPDATE tasks SET state=(SELECT prior_state FROM complement_year_batch_claims c "
            "WHERE c.dataset=tasks.dataset AND c.partition=tasks.partition) "
            "WHERE state='inflight' AND data_id='' AND EXISTS ("
            "SELECT 1 FROM complement_year_batch_claims c "
            "WHERE c.dataset=tasks.dataset AND c.partition=tasks.partition)"
        )
        connection.execute("DELETE FROM complement_year_batch_claims")


def _claim_bulk_years(connection: sqlite3.Connection, task: Task, now: datetime,
                      *, allow_history: bool) -> _GlobalYearBatch | None:
    """Claim one contiguous due interval without importing not-due years."""
    if task.dataset not in BULK_GLOBAL_HISTORY or task.kind != "year" or task.data_id:
        return None
    if not allow_history and task.priority != 0:
        return None
    today = now.astimezone(TAIPEI).date()
    connection.execute("SAVEPOINT complement_year_claim")
    try:
        _bulk_year_schema(connection)
        policy = connection.execute(
            "SELECT max_partitions FROM complement_year_batch_policy WHERE dataset=?", (task.dataset,),
        ).fetchone()
        limit = policy[0] if policy else today.year - GLOBAL_START_YEAR[task.dataset] + 1
        rows = connection.execute(
            "SELECT dataset,data_id,partition,kind,priority,state FROM tasks "
            "WHERE dataset=? AND data_id='' AND kind='year' AND priority>=0 AND priority<8 "
            "AND ((state='pending' AND next_attempt_at_utc IS NULL) OR "
            "(state IN ('pending','complete','observed_empty','failed') AND next_attempt_at_utc<=?))",
            (task.dataset, _iso(now)),
        ).fetchall()
        eligible = {int(row[2]): Task(*row) for row in rows
                    if re.fullmatch(r"\d{4}", row[2])
                    and (allow_history or row[4] == 0)
                    and GLOBAL_START_YEAR[task.dataset] <= int(row[2]) <= today.year}
        year = int(task.partition)
        if year not in eligible or (limit < 2 and task.dataset != "GoldPrice"):
            connection.execute("RELEASE SAVEPOINT complement_year_claim")
            return None
        low = high = year
        while low - 1 in eligible and high - low + 1 < limit:
            low -= 1
        while high + 1 in eligible and high - low + 1 < limit:
            high += 1
        if low == high and task.dataset != "GoldPrice":
            connection.execute("RELEASE SAVEPOINT complement_year_claim")
            return None
        batch = _GlobalYearBatch(task.dataset, "year", tuple(eligible[y] for y in range(low, high + 1)),
                                 date(low, 1, 1), min(date(high, 12, 31), today), today)
        for part in batch.tasks:
            connection.execute("INSERT INTO complement_year_batch_claims VALUES (?,?,?,?)",
                               (part.dataset, part.partition, part.state, batch.request_id))
            changed = connection.execute(
                "UPDATE tasks SET state='inflight' WHERE dataset=? AND data_id='' AND partition=? AND state=?",
                (part.dataset, part.partition, part.state),
            )
            if changed.rowcount != 1:
                raise SourceError("bulk_claim_changed", retry_after=60)
        connection.execute("RELEASE SAVEPOINT complement_year_claim")
        return batch
    except BaseException:
        connection.execute("ROLLBACK TO SAVEPOINT complement_year_claim")
        connection.execute("RELEASE SAVEPOINT complement_year_claim")
        raise


def _release_bulk_years(connection: sqlite3.Connection, batch: _GlobalYearBatch) -> None:
    with connection:
        for task in batch.tasks:
            connection.execute(
                "UPDATE tasks SET state=? WHERE dataset=? AND data_id='' AND partition=? AND state='inflight'",
                (task.state, task.dataset, task.partition),
            )
        connection.execute("DELETE FROM complement_year_batch_claims WHERE request_id=?", (batch.request_id,))


def _fail_bulk_years(connection: sqlite3.Connection, batch: _GlobalYearBatch,
                     error: SourceError, now: datetime) -> None:
    resource = error.code in {"response_size_limit", "bulk_response_row_limit", "ReadTimeout",
                              "ConnectTimeout", "Timeout", "http_502", "http_504"}
    invalid_contract = error.code in {"provider_bad_request", "invalid_rows", "invalid_bulk_date",
                                     "invalid_bulk_range", "invalid_bulk_schema", "incomplete_bulk_response"}
    with connection:
        prior = []
        for task in batch.tasks:
            cursor = connection.execute("SELECT * FROM tasks WHERE dataset=? AND data_id='' AND partition=?",
                                        (task.dataset, task.partition))
            row = cursor.fetchone()
            if row:
                item = dict(zip((column[0] for column in cursor.description), row))
                item["before_claim_state"] = task.state
                prior.append(item)
        connection.execute(
            "INSERT INTO complement_year_batch_failures "
            "(failed_at_utc,dataset,error_code,request_metadata_json,prior_tasks_json) VALUES (?,?,?,?,?)",
            (_iso(now), batch.dataset, error.code, json.dumps(batch.metadata(), sort_keys=True),
             json.dumps(prior, sort_keys=True)),
        )
        if resource or invalid_contract:
            limit = max(1, len(batch.tasks) // 2) if resource else 1
            connection.execute(
                "INSERT INTO complement_year_batch_policy VALUES (?,?,?,?) ON CONFLICT(dataset) DO UPDATE SET "
                "max_partitions=min(complement_year_batch_policy.max_partitions,excluded.max_partitions),"
                "error_code=excluded.error_code,observed_at_utc=excluded.observed_at_utc",
                (batch.dataset, limit, error.code, _iso(now)),
            )
            for task in batch.tasks:
                connection.execute(
                    "UPDATE tasks SET state=?,next_attempt_at_utc=?,error_code=?,last_attempt_at_utc=? "
                    "WHERE dataset=? AND data_id='' AND partition=? AND state='inflight'",
                    (task.state, _iso(now + timedelta(seconds=60 if resource else max(60, error.retry_after))), error.code,
                     _iso(now), task.dataset, task.partition),
                )
        else:
            for task in batch.tasks:
                if connection.execute(
                    "SELECT state FROM tasks WHERE dataset=? AND data_id='' AND partition=?",
                    (task.dataset, task.partition),
                ).fetchone() == ("inflight",):
                    _save_failure(connection, task, error, now)


def _request(session: requests.Session, limiter: SharedRateLimiter, root: Path,
             task: Task, token: str, *, today: date,
             full_history: bool = False) -> list[dict[str, Any]]:
    from downloader.finmind_pacing import for_task
    limiter = for_task(limiter, task)
    params: dict[str, str] = {"dataset": task.dataset}
    if task.dataset in LIVE_SNAPSHOT_ENDPOINTS and task.kind == 'snapshot':
        return _fetch_rows(session, limiter, root, task.dataset, token, {'data_id': task.data_id},
                           endpoint=f'https://api.finmindtrade.com/api/v4/{task.dataset}',
                           max_response_bytes=BULK_MAX_RESPONSE_BYTES)
    product_history = task.dataset in PRODUCT_HISTORY_STARTS
    if product_history and (task.kind != "id_history" or not task.data_id):
        raise SourceError("provider_bad_request", retry_after=0)
    if task.data_id:
        params["data_id"] = task.data_id
    if task.kind == "year":
        year = int(task.partition)
        params["start_date"] = (f"{GLOBAL_START_YEAR[task.dataset]}-01-01" if full_history
                                else f"{year}-01-01")
        if not full_history:
            params["end_date"] = min(date(year, 12, 31), today).isoformat()
        if task.dataset == "GoldPrice":
            covered_end = min(date(year, 12, 31), today)
            params["end_date"] = (covered_end + timedelta(days=1)).isoformat()
            rows = _fetch_rows(session, limiter, root, task.dataset, token, params,
                               max_response_bytes=BULK_MAX_RESPONSE_BYTES)
            return retain_observation(_gold_covered_rows(rows, date.fromisoformat(params["start_date"]), covered_end)[0], rows)
    elif task.kind == "id_history":
        params["start_date"] = {
            "TaiwanExchangeRate": "2006-01-01",
            "TaiwanFuturesDealerTradingVolumeDaily": "2021-04-01",
            "TaiwanOptionDealerTradingVolumeDaily": "2021-04-01",
            "TaiwanStockCapitalReductionReferencePrice": "2011-01-01",
        }.get(task.dataset, "1900-01-01")
        if product_history:
            params["start_date"] = PRODUCT_HISTORY_STARTS[task.dataset].isoformat()
            params["end_date"] = today.isoformat()
    if product_history:
        rows = _fetch_rows(session, limiter, root, task.dataset, token, params,
                           max_response_bytes=BULK_MAX_RESPONSE_BYTES)
        if len(rows) > BULK_MAX_RESPONSE_ROWS:
            raise SourceError("response_row_limit")
        for row in rows:
            stamp = row.get("date")
            try:
                observed = date.fromisoformat(stamp[:10]) if isinstance(stamp, str) else None
            except ValueError:
                observed = None
            if (observed is None or stamp[:10] != observed.isoformat()
                    or not PRODUCT_HISTORY_STARTS[task.dataset] <= observed <= today):
                raise SourceError("response_outside_partition", retry_after=3600)
            identifier_field = "option_id" if "Option" in task.dataset else "futures_id"
            if row.get(identifier_field) != task.data_id:
                raise SourceError("wrong_data_id", retry_after=3600)
        return rows
    if task.kind == "year" and task.dataset in BULK_GLOBAL_HISTORY and not full_history:
        return _fetch_rows(session, limiter, root, task.dataset, token, params,
                           max_response_bytes=BULK_MAX_RESPONSE_BYTES)
    return _fetch_rows(session, limiter, root, task.dataset, token, params,
                       max_response_bytes=BULK_MAX_RESPONSE_BYTES)


def _fetch_rows(session: requests.Session, limiter: SharedRateLimiter, root: Path,
                dataset: str, token: str, params: dict[str, str],
                *, endpoint: str = API_URL,
                max_response_bytes: int | None = None) -> list[dict[str, Any]]:
    """One authenticated request, optionally bounding the decoded HTTP body.

    The bound controls local buffering, not provider entitlement or query range.
    ``None`` preserves the ordinary, non-streaming request path.
    """
    if max_response_bytes is not None and (
        isinstance(max_response_bytes, bool)
        or not isinstance(max_response_bytes, int)
        or max_response_bytes <= 0
    ):
        raise ValueError("max_response_bytes must be a positive integer")
    limiter.wait()
    try:
        _record_request_start(root, dataset)
    except ProviderError as error:
        # Preserve the queue retry path for local accounting failures. Sponsor
        # uses this same request function; neither lane may bypass the ledger.
        raise SourceError(error.code, retry_after=int(error.retry_after)) from None
    started = datetime.now(UTC)
    monotonic_started = time.monotonic()
    try:
        response = session.get(endpoint, params=params, headers={"Authorization": f"Bearer {token}"},
                               timeout=(10, 90),
                               **({"stream": True} if max_response_bytes is not None else {}))
        try:
            return received_rows(_response_rows(response, limiter, max_response_bytes=max_response_bytes),
                                 started, monotonic_started=monotonic_started)
        finally:
            if max_response_bytes is not None:
                response.close()
    except requests.RequestException as exc:
        # Request exceptions can contain URLs or provider text. Keep only their
        # classification in persisted errors and tracebacks.
        code = type(exc).__name__
        if isinstance(exc, requests.ConnectionError):
            # requests.iter_content wraps urllib3 read timeouts in a generic
            # ConnectionError. Inspect exception types, never message text, so
            # genuine connection failures do not trigger range-size backoff.
            pending: list[BaseException] = [exc]
            seen: set[int] = set()
            while pending:
                nested = pending.pop()
                if id(nested) in seen:
                    continue
                seen.add(id(nested))
                if isinstance(nested, ReadTimeoutError):
                    code = "ReadTimeout"
                    break
                pending.extend(
                    value for value in (*nested.args, nested.__cause__, nested.__context__)
                    if isinstance(value, BaseException)
                )
        raise SourceError(code) from None


def _request_independent(session: requests.Session, limiter: SharedRateLimiter, root: Path,
                         task: Task, token: str, *, today: date,
                         history_options: dict | None = None) -> tuple[list[dict[str, Any]], dict]:
    """Shared serial/parallel path for requests with no overlapping baseline.

    Range coalescing and daily-history merge remain in their existing owner
    paths. This helper changes neither dates, identity, units nor validation.
    """
    from downloader.finmind_pacing import for_task
    limiter = for_task(limiter, task)
    if task.dataset in INCREMENTAL_HISTORY and task.kind == 'id_history':
        from downloader.finmind_history_refresh import fetch_history
        return fetch_history(session, limiter, root, task, token, now=_now(), today=today,
                             **(history_options or {}))
    metadata = None
    if task.dataset == news.DATASET:
        params, metadata = news.request_contract(task.partition)
        rows = _fetch_rows(session, limiter, root.parent, task.dataset, token, params,
                           max_response_bytes=BULK_MAX_RESPONSE_BYTES)
        metadata['validation'] = news.validate_response(task.partition, rows)
    elif task.dataset in supplemental.SOURCES:
        endpoint, params, metadata = supplemental.request_contract(task.dataset, task.data_id, task.partition, today)
        rows = _fetch_rows(session, limiter, root.parent, task.dataset, token, params,
                           endpoint=endpoint, max_response_bytes=BULK_MAX_RESPONSE_BYTES)
        supplemental.validate_response(task.dataset, task.data_id, task.partition, today, rows)
    else:
        rows = _request(session, limiter, root.parent, task, token, today=today)
        if task.dataset in PRODUCT_HISTORY_STARTS:
            metadata = {'query_shape': 'product_history_inclusive_date_range', 'data_id': task.data_id,
                        'request_start_date': PRODUCT_HISTORY_STARTS[task.dataset].isoformat(),
                        'request_end_date': today.isoformat(), 'request_end_inclusive': True,
                        'request_count': 1, 'source_date_semantics': 'expiry_date',
                        'historical_product_universe_verified_complete': False}
    if len(rows) > BULK_MAX_RESPONSE_ROWS:
        raise SourceError('response_row_limit')
    return rows, metadata or {}


def _response_json(response: requests.Response, max_response_bytes: int | None) -> Any:
    if max_response_bytes is None:
        return response.json()
    body = bytearray()
    # iter_content transparently decodes transfer/content encodings. A wire
    # Content-Length can describe compressed bytes and is not this RAM bound.
    for chunk in response.iter_content(chunk_size=min(64 * 1024, max_response_bytes + 1)):
        if len(body) + len(chunk) > max_response_bytes:
            raise SourceError("response_size_limit", retry_after=0)
        body.extend(chunk)
    return json.loads(body)


def _client_error(status: int, message: str, limiter: SharedRateLimiter) -> SourceError:
    """HTTP status and JSON status use the same evidence-based classification."""
    message = message.lower()
    if "ip banned" in message:
        limiter.defer(1800)
        return SourceError("ip_banned", retry_after=1800)
    if status == 401 or "tokenillegal" in message or "invalid token" in message:
        return SourceError("invalid_token", retry_after=0)
    if "level" in message and ("update" in message or "sponsor" in message):
        return SourceError("not_entitled", retry_after=0)
    if "too many" in message or "rate limit" in message:
        limiter.defer(3600)
        return SourceError("rate_limited", retry_after=3600)
    # An unclassified gateway/HTTP denial does not establish a plan
    # restriction. Keep the ordinary bounded, one-hour retry instead of
    # permanently holding this dataset and all of its future increments.
    return SourceError("http_403", retry_after=3600) if status == 403 else SourceError("provider_bad_request", retry_after=0)


def _response_rows(response: requests.Response, limiter: SharedRateLimiter,
                   *, max_response_bytes: int | None) -> list[dict[str, Any]]:
    if response.status_code in {402, 429}:
        try:
            retry = max(60, int(float(response.headers.get("Retry-After", "3600"))))
        except ValueError:
            retry = 3600
        limiter.defer(retry)
        raise SourceError("rate_limited", retry_after=retry)
    if response.status_code == 401:
        raise SourceError("invalid_token", retry_after=0)
    if response.status_code in {400, 403}:
        try:
            message = str(_response_json(response, max_response_bytes).get("msg", "")).lower()
        except (ValueError, AttributeError):
            message = ""
        raise _client_error(response.status_code, message, limiter)
    if 400 <= response.status_code < 500:
        raise SourceError("provider_bad_request", retry_after=0)
    if response.status_code != 200:
        raise SourceError(f"http_{response.status_code}", retry_after=3600)
    try:
        payload = _response_json(response, max_response_bytes)
    except ValueError:
        raise SourceError("invalid_json") from None
    if isinstance(payload, dict) and payload.get("status") in {402, 429}:
        limiter.defer(3600)
        raise SourceError("rate_limited", retry_after=3600)
    if isinstance(payload, dict) and payload.get("status") in {400, 401, 403, 404}:
        raise _client_error(payload['status'], str(payload.get("msg", "")), limiter)
    if not isinstance(payload, dict) or payload.get("status") != 200 or payload.get("msg") != "success":
        raise SourceError("provider_rejected", retry_after=3600)
    rows = payload.get("data")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise SourceError("invalid_rows")
    return rows


def _dates(rows: list[dict[str, Any]]) -> tuple[str | None, str | None]:
    if isinstance(rows, pa.Table):
        if 'date' not in rows.column_names or not rows.num_rows:
            return None, None
        values = pc.utf8_slice_codeunits(rows['date'], 0, 10)
        values = pc.filter(values, pc.match_substring_regex(values, r'^\d{4}-\d{2}-\d{2}$'))
        return pc.min(values).as_py(), pc.max(values).as_py()
    observed = [str(row["date"])[:10] for row in rows
                if isinstance(row.get("date"), str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(row["date"])[:10])]
    return (min(observed), max(observed)) if observed else (None, None)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _capture_schema_failure(root: Path, task: Task, rows, exception) -> SourceError:
    """Retain a private parsed-record witness instead of spending blind retries.

    This is the post-unit-normalization record list, not original HTTP bytes.
    Field types are safe diagnostics; field values stay in the private capture.
    """
    from collections import Counter
    types = {}
    for row in rows:
        for key, value in row.items():
            types.setdefault(key, Counter())[type(value).__name__] += 1
    body = json.dumps(rows, ensure_ascii=True, separators=(',', ':'), allow_nan=True).encode()
    digest = hashlib.sha256(body).hexdigest()
    error = SourceError('source_field_type_conflict', retry_after=900)
    error.local_diagnostic = {'contract': 'finmind_parsed_conversion_failure_v1',
        'exception_type': type(exception).__name__, 'field_types': types,
        'record_count': len(rows), 'decoded_bytes': len(body), 'decoded_sha256': digest,
        'original_http_bytes': False}
    if len(body) <= BULK_MAX_RESPONSE_BYTES:
        identifier = hashlib.sha256(task.data_id.encode()).hexdigest()[:12]
        path = root / 'schema_failures' / task.dataset / identifier / task.partition / (digest + '.json.zst')
        encoded = pa.compress(body, codec='zstd').to_pybytes()
        if not path.exists():
            atomic_write_bytes(path, encoded, durable=True, mode=0o600)
        elif hashlib.sha256(pa.decompress(path.read_bytes(), decompressed_size=len(body),
                                         codec='zstd').to_pybytes()).hexdigest() != digest:
            raise SourceError('schema_failure_capture_changed', retry_after=0)
        error.local_diagnostic.update(capture_path=str(path.relative_to(root)),
                                      capture_sha256=_sha256(path))
    return error


def _working_root(root: Path, task: Task) -> Path:
    """Keep the retained US-minute baseline read-only; new work belongs to E.

    The original placement explicitly excludes this historical subtree. Do
    not remount it writable, copy all its history, or retry provider requests
    against it. Queue receipts point to the new exact objects; old receipts
    remain readable at their original paths. This is a storage ABI beneath
    the same collector, queue, volume admission and publication owner.
    """
    if task.dataset != 'USStockPriceMinute':
        return root
    target = root / 'working_incremental_v1'
    # Compare the actual directory identities directly for this fixed
    # one-component child. Re-resolving every ancestor on every request
    # repeatedly walks the same tree. No identity result survives a call.
    import stat
    try:
        node = target.lstat()
    except FileNotFoundError:
        # Bootstrap only. Preserve canonical resolution of an absent target.
        if (target.is_symlink() or target.resolve().parent != root.resolve()
                or target.exists() and (not target.is_dir() or target.stat().st_dev != root.stat().st_dev)):
            raise SourceError('incremental_workspace_identity_mismatch', retry_after=0)
    else:
        parent = root.stat()
        if (not stat.S_ISDIR(node.st_mode) or node.st_dev != parent.st_dev
                or not os.path.samestat(parent, (target / '..').stat())
                or not os.path.samestat(node, target.lstat())):
            raise SourceError('incremental_workspace_identity_mismatch', retry_after=0)
    return target


def _task_receipt_path(root: Path, task: Task, *, writing=False) -> Path:
    relative = Path('receipts') / task.dataset / (
        hashlib.sha256(task.data_id.encode()).hexdigest()[:12] if task.data_id else 'all'
    ) / f'{task.partition}.json'
    current = _working_root(root, task) / relative
    # Once a new head exists, corruption must fail closed rather than falling
    # back to an older source observation. This also fences a broken symlink.
    return current if writing or current.exists() or current.is_symlink() else root / relative


# SQLite has one writer. Keep schema setup, observation and next-check
# updates mutually exclusive. Networking and Parquet publication stay parallel.
_observation_writer = threading.Lock()


class _BaselineMisses:
    """Batch exact negative probes against the immutable US receipt inventory.

    This is a read hint for one scheduled quantum, never a source of tasks.
    Unclaimed keys cannot open a ZIP or dispatch a request. A local receipt
    always wins. Positive hits and unresolved keys use the ordinary reader.
    """
    def __init__(self, root, names):
        self.root = root
        self.names = names
        self.lock = threading.Lock()
        self.proofs = None
        self.stats = dict(planned=len(names), lookups=0, negatives=0, reused=0, fallback=0)

    @classmethod
    def plan(cls, connection, root, first, stamp, count):
        from downloader import finmind_queue_indexes as q
        if (first.dataset != 'USStockPriceMinute' or first.kind != 'id_day'
                or first.priority <= 0 or first.state != 'pending' or count < 2):
            return None
        # The queue owner snapshots names only. Force the covering range
        # seek. A legacy queue without this index keeps scalar semantics.
        query = (f"SELECT data_id,partition FROM tasks INDEXED BY {q.BACKGROUND_INDEX} "
                 f"WHERE {q.BACKGROUND_PREDICATE} AND priority=? AND dataset=? "
                 f"AND ({q.INTEGRITY_ORDER})=1 AND ({q.STATE_ORDER})=1 "
                 "AND COALESCE(next_attempt_at_utc,'')<=? "
                 "ORDER BY COALESCE(next_attempt_at_utc,''),data_id,partition DESC LIMIT ?")
        def name(symbol, day):
            bucket = hashlib.sha256(symbol.encode()).hexdigest()[:12]
            return 'complement/receipts/USStockPriceMinute/' + bucket + '/' + day + '.json'
        try:
            rows = connection.execute(query, (first.priority, first.dataset, _iso(stamp), count))
            names = frozenset(name(symbol, day) for symbol, day in rows
                              if isinstance(symbol, str) and symbol and isinstance(day, str)
                              and len(day) == 10 and '/' not in day and '\x00' not in day)
        except (sqlite3.Error, ValueError, UnicodeError):
            return None
        return cls(root, names) if names else None

    def _probe(self, history, generation):
        from downloader.finmind_integrity import _index
        self.stats['lookups'] += 1
        # Same publication lease, mount, manifest and SQLite generation as
        # the integrity owner. Only exact, absent primary keys are retained.
        with _index(self.root) as (reader, db, _, _, fixed, document):
            if reader is not history or fixed.generation != generation:
                return None
            with history._decode_capacity.reserve(len(self.names) * 4096):
                found = reader._indexed_files(db, tuple(self.names), missing_ok=True)
                missing = self.names.difference(row['path'] for row in found)
            controls = tuple((p, history._signature(p)) for p in
                             (document, document.with_suffix('.sqlite')))
        return generation, controls, missing

    def select(self, history, generation, paths):
        keys = {p: 'complement/' + p.relative_to(self.root).as_posix() for p in paths}
        if self.names.isdisjoint(keys.values()):
            return ()
        with self.lock:
            if self.proofs is None:
                self.proofs = False
                try:
                    self.proofs = self._probe(history, generation) or False
                except (OSError, ValueError, RuntimeError, sqlite3.Error, history.SnapshotError,
                        KeyError, TypeError):
                    self.stats['fallback'] += 1
            if not self.proofs:
                return ()
            pin, controls, absent = self.proofs
            try:
                if (generation != pin or history._signature(history.reader_pin()) != pin or
                        any(history._signature(p) != sig for p, sig in controls)):
                    self.proofs = False
                    self.stats['fallback'] += 1
                    return ()
            except (OSError, history.SnapshotError):
                self.proofs = False
                self.stats['fallback'] += 1
                return ()
            selected = tuple(p for p, name in keys.items() if name in absent)
            self.stats['negatives'] = len(absent)
            self.stats['reused'] += len(selected)
            return selected


class _ClaimedReceipts:
    """Lazy, one-window cold read for already claimed US minute requests.

    Nothing here contacts the provider, acknowledges work or waits for a fetch.
    Only the first actual C/E miss opens the fixed D version. The batch cannot
    grow past the owner's current window. The reader admits the actual selected
    bytes against visible RAM before opening any pack.
    """
    def __init__(self, root, tasks, report=None):
        self.baseline = None
        self.root = root
        self.tasks = tuple(tasks)
        self.lock = threading.Lock()
        self.ticket = None
        self.generation = None
        self.values = {}
        self.report = report
        self.busy = False

    def _load(self, history, path):
        from stockagent.data_sync import provider_workspace
        from stockagent.data_sync.packed_snapshots import PackedPublicationBusy

        if (self.root.absolute() != provider_workspace.ROOT/'data_finmind/complement'
                or not os.path.lexists(history.reader_pin())):
            return
        self.generation = history._signature(history.reader_pin())
        paths = {path: None}
        for task in self.tasks:
            candidate = _task_receipt_path(self.root, task)
            if not os.path.lexists(candidate):
                paths[candidate] = None
        try:
            if self.baseline is not None:
                negatives = self.baseline.select(history, self.generation, paths)
                for missing in negatives:
                    self.values[missing] = None
                    del paths[missing]
                if not paths:
                    return
            data = history.retained_receipts(self.root, tuple(paths))
        except PackedPublicationBusy:
            # The reader has already waited for this publication once. All
            # peers must observe the same busy outcome, without another wait.
            self.busy = True
            if self.report:
                self.report(len(paths), 'busy')
            raise
        except (history.SnapshotError, OSError, ValueError, sqlite3.Error, zipfile.BadZipFile, zlib.error, EOFError, KeyError):
            # A bad sibling or RAM pressure must not discard another fetched
            # response. Isolate misses through the same authenticated reader.
            if self.report:
                self.report(len(paths), 'isolated' if len(paths) > 1 else 'failed')
            if len(paths) == 1:
                raise
            return
        self.values.update(zip(paths, data, strict=True))
        if self.report:
            self.report(len(paths), 'verified')
    def _run(self, path, result):
        """One loader. Complete the shared ticket even on shutdown or a bad pin."""
        try:
            from stockagent.data_sync import finmind_history_reader as history
            self._load(history, path)
        except BaseException as error:
            result.set_exception(error)
        else:
            result.set_result(None)
        finally:
            self.tasks = ()

    def _start(self, path, pool=None):
        from concurrent.futures import Future
        with self.lock:
            if self.ticket is not None:
                return self.ticket
            ticket = self.ticket = Future()
        # Full mount probes, index access and ZIP reads are outside the mutex.
        if pool is None:
            self._run(path, ticket)
        else:
            def check_submission(done):
                if done.cancelled() or done.exception() is not None:
                    if not ticket.done():
                        ticket.set_exception(OSError('FinMind receipt reader unavailable'))

            try:
                job = pool.submit(self._run, path, ticket)
            except RuntimeError:
                # A failed pool must not leave the original claims waiting.
                ticket.set_exception(OSError('FinMind receipt reader not dispatched'))
            else:
                job.add_done_callback(check_submission)
        return ticket

    @staticmethod
    def missing(root, task):
        try:
            path = _task_receipt_path(root, task)
        except (OSError, SourceError):
            return None  # Authoritative store handles this task's error.
        return None if os.path.lexists(path) else path

    def prepare(self, task, pool):
        """Only defer successful fetches missing their own C/E receipt."""
        if self.ticket is not None and self.ticket.done():
            return None
        path = self.missing(self.root, task)
        return self._start(path, pool) if path is not None else None

    def read(self, root, path, *, consume):
        from stockagent.data_sync import finmind_history_reader as history

        if root != self.root:
            raise history.SnapshotError('FinMind receipt window owner changed')
        self._start(path).result()
        if self.busy:
            raise history.SnapshotError('FinMind receipt publication owner remained busy')
        if self.generation is not None and history._signature(history.reader_pin()) != self.generation:
            raise history.SnapshotError('FinMind receipt window version changed')
        with self.lock:
            if path in self.values:
                return self.values.pop(path) if consume else self.values[path]
        value = history.retained_receipt(root, path)
        if self.generation is not None and history._signature(history.reader_pin()) != self.generation:
            raise history.SnapshotError('FinMind receipt window version changed')
        return value


def _prior_receipt_bytes(root: Path, task: Task, *, receipt_window=None, consume=False):
    path = _task_receipt_path(root, task)
    try:
        return path.read_bytes()
    except FileNotFoundError:
        if path.is_symlink():
            raise SourceError('receipt_history_corrupt', retry_after=0)
        if task.dataset == 'USStockPriceMinute':
            from stockagent.data_sync.finmind_history_reader import SnapshotError, retained_receipt
            if receipt_window is None:
                return retained_receipt(root, path)
            try:
                return receipt_window.read(root, path, consume=consume)
            except (SnapshotError, sqlite3.Error, zipfile.BadZipFile, zlib.error, EOFError, KeyError) as exc:
                # Fail this key through the owner's normal claim-release path.
                raise SourceError('receipt_history_unavailable') from exc
        return None


def _store(root: Path, task: Task, rows: list[dict[str, Any]], now: datetime, *,
           request_metadata: dict[str, Any] | None = None,
           receipt_window=None,
           correction: dict[str, Any] | None = None) -> dict[str, Any]:
    from downloader.finmind_option_stream import StreamedOptionRows
    if isinstance(rows, StreamedOptionRows):
        return _store_streamed_option(root, task, rows, now, request_metadata=request_metadata, correction=correction)
    if isinstance(rows, storage_objects.StorageObject):
        return _store_storage_object(root, task, rows, now, request_metadata=request_metadata, correction=correction)
    if isinstance(rows, pa.Table) and (task.kind != 'derived' or task.dataset != 'TaiwanStockTradingDailyReportSecIdAgg'):
        raise SourceError('unsupported_columnar_publication')
    store_started = time.monotonic()
    transport = getattr(rows, 'observation', None)
    # A current quote can legitimately disappear when its contract expires;
    # archive that prior capture but do not invent a continuing live quote.
    # Historical ranges and reference masters retain the stronger empty guard.
    live_capture = task.kind == 'snapshot' and task.dataset in LIVE_SNAPSHOT_ENDPOINTS
    if not rows and not live_capture and not (correction and correction.get('allow_empty')):
        prior = _prior_receipt_bytes(root, task, receipt_window=receipt_window)
        if prior is not None:
            previous = json.loads(prior)
            if int(previous.get('rows') or 0) > 0:
                raise SourceError('unexpected_empty_after_nonempty', retry_after=900)
    rows, volume_units = annotate_stock_share_units(task.dataset, rows)
    if task.kind == "year" and len(task.partition) == 4 and any(
        not isinstance(row.get("date"), str) or
        not re.match(rf"^{re.escape(task.partition)}-\d{{2}}-\d{{2}}", row["date"])
        for row in rows
    ):
        raise SourceError("invalid_year_rows")
    first, last = _dates(rows)
    if task.kind == "year" and len(task.partition) == 4 and rows:
        if first is None or last is None or first[:4] != task.partition or last[:4] != task.partition:
            raise SourceError("wrong_year")
    # Sponsor's all-market wide frame is derived from an all-market long
    # partition and legitimately has an empty data_id. Per-symbol derivations
    # must still match their one requested identifier exactly.
    if task.dataset not in supplemental.SOURCES and (task.kind == "id_history" or (task.kind == "derived" and task.data_id)):
        for field in ("stock_id", "futures_id", "option_id"):
            ids = {str(row[field]) for row in rows if row.get(field) is not None}
            if ids and ids != {task.data_id}:
                raise SourceError("wrong_data_id")
    receipt: dict[str, Any] = {
        "schema_version": 1, "dataset": task.dataset, "data_id": task.data_id,
        "partition": task.partition, "kind": task.kind,
        "status": "complete" if rows else "observed_empty", "rows": len(rows),
        "source_first_date": first, "source_last_date": last,
        "fetched_at_utc": _iso(now), "historical_point_in_time": False,
        "coverage_claim": ("derived_from_verified_broker_detail_not_independent_provider_response"
                           if task.dataset == 'TaiwanStockTradingDailyReportSecIdAgg' and task.kind == 'derived' else
                           "derived_from_observed_long_response_not_provider_completeness"
                           if task.kind == "derived" else
                           "observed_response_only_not_provider_completeness"),
        "volume_units": volume_units,
    }
    if task.kind == "derived":
        receipt["derived_from"] = ('TaiwanStockTradingDailyReport' if task.dataset == 'TaiwanStockTradingDailyReportSecIdAgg'
                                   else LONG_INSTITUTIONAL)
    if request_metadata is not None:
        receipt["request"] = request_metadata
    if correction:
        from downloader.finmind_corrections import correction_receipt_metadata

        if any(correction.get(key) != getattr(task, key) for key in ('dataset', 'data_id', 'partition')):
            raise SourceError('correction_identity_mismatch')
        authoritative_empty = not rows and correction.get('allow_empty') is True
        receipt.update(correction_receipt_metadata(correction, authoritative_empty=authoritative_empty))
        if authoritative_empty:
            receipt['status'] = 'complete'
            receipt['coverage_claim'] = 'official_correction_exact_day_authoritative_empty'
    if rows:
        id_hash = hashlib.sha256(task.data_id.encode()).hexdigest()[:12] if task.data_id else "all"
        folder = _working_root(root, task) / "parquet" / task.dataset / id_hash / task.partition
        folder.mkdir(parents=True, exist_ok=True)
        staged = folder / "latest.parquet"
        try:
            table = rows if isinstance(rows, pa.Table) else table_from_records(rows)
        except pa.ArrowException as error:
            raise _capture_schema_failure(root, task, rows, error) from None
        field_non_null = {name: table.num_rows - column.null_count
                          for name, column in zip(table.column_names, table.columns)}
        if not any(field_non_null.values()):
            raise SourceError("all_null_response", retry_after=3600)
        if (task.kind == 'id_history' or table.num_rows > 512
                or (folder/'history.parquet.manifest.json').is_file()):
            from stockagent.data.partitioned_parquet import ParquetSource, write_partitioned_table, MAX_MEMBERS
            from stockagent.data_sync.cache_capacity import GenerationWriteBudget
            # This is a source writer admitted by the existing acquisition
            # sampler, not a panel cache. Keep that owner and physical guard;
            # the shared serializer additionally bounds its own write growth.
            growth = 3 * table.nbytes + 64 * 1024**2
            if shutil.disk_usage(root).free < MIN_FREE_BYTES + growth:
                raise SourceError('source_write_headroom', retry_after=60)
            schema_sha = hashlib.sha256(table.schema.serialize().to_pybytes()).hexdigest()
            with GenerationWriteBudget(growth) as write_budget:
                pointer = folder / 'history.parquet.manifest.json'
                # The writer verifies and intentionally advances this pointer.
                # Its read-only context would reject that expected advancement;
                # construction owns no open Parquet readers.
                previous = ParquetSource(pointer) if pointer.is_file() else None
                if previous is not None and not previous.schema.equals(table.schema, check_metadata=True):
                    # A provider may add fields or change a formerly all-null
                    # type. Keep both typed generations; never discard the
                    # new column or coerce it into an old storage schema.
                    pointer = folder / f'history-schema-{schema_sha}.parquet.manifest.json'
                    previous = ParquetSource(pointer) if pointer.is_file() else None
                chunk_rows = (previous.manifest['partition_rows'] if previous is not None else
                              512 if task.kind == 'id_history' else 8192)
                minimum_rows = max(1,(table.num_rows+MAX_MEMBERS-1)//MAX_MEMBERS)
                required_grain = 1 << (minimum_rows-1).bit_length()
                if required_grain > chunk_rows:
                    chunk_rows = required_grain
                    pointer = folder/f'history-schema-{schema_sha}-r{chunk_rows}.parquet.manifest.json'
                    previous = ParquetSource(pointer) if pointer.is_file() else None
                delta = write_partitioned_table(table, pointer,
                    period='rows', date_column=None,
                    partition_rows=chunk_rows, write_budget=write_budget,
                    previous_source=previous,
                    # Retain Arrow list field names as well as values. Parquet
                    # otherwise rewrites `item` to `element`, which changes the
                    # typed IPC digest for snapshots with depth arrays.
                    parquet_options={'compression': 'zstd', 'use_compliant_nested_type': False},
                    source_identity={'contract': ('finmind_equity_working_rows_v3' if task.dataset in DAILY_EQUITY
                                                  else 'finmind_history_working_rows_v3'),
                                     'dataset': task.dataset, 'data_id': task.data_id, 'kind': task.kind})
            final = Path(delta['immutable_manifest'])
            receipt.update({'parquet_path': str(final.relative_to(root.absolute())),
                'parquet_size_bytes': final.stat().st_size, 'sha256': _sha256(final),
                'storage_contract_version': 3, 'storage_format': delta['contract'],
                'storage_schema_sha256': schema_sha,
                'logical_payload_bytes': delta['current_payload_bytes'],
                'new_payload_bytes': delta['written_payload_bytes'],
                'reused_rows': delta['reused_rows'], 'written_rows': delta['written_rows'],
                'field_non_null_counts': field_non_null,
                'all_null_fields': [name for name, count in field_non_null.items() if count == 0]})
            return _publish_receipt(root, task, rows, receipt, now, transport=transport,
                                    fingerprint_basis='typed_ordered_row_parts_v3', receipt_window=receipt_window)
        # The staging name is unacknowledged preparation. durable_replace
        # syncs the final bytes and directory before any receipt is published;
        # syncing this intermediate name as well repeats the same I/O fence.
        atomic_write_parquet(staged, table, compression="zstd", durable=False,
                             use_compliant_nested_type=False)
        digest = _sha256(staged)
        final = folder / f"{digest}.parquet"
        if final.exists():
            if _sha256(final) != digest:
                installed = repair_content_addressed_collision(staged, final, root)
                if not installed:
                    staged.unlink()
            else:
                staged.unlink()
        else:
            durable_replace(staged, final)
        receipt.update({"parquet_path": str(final.relative_to(root)),
                        "parquet_size_bytes": final.stat().st_size, "sha256": digest,
                        "storage_contract_version": 2,
                        "field_non_null_counts": field_non_null,
                        "all_null_fields": [name for name, count in field_non_null.items() if count == 0]})
    if (task.dataset == 'TaiwanStockTradingDailyReportSecIdAgg' and not task.data_id
            and request_metadata is not None and 'local_derivation_seconds' in request_metadata):
        request_metadata['local_derivation_seconds'] += time.monotonic() - store_started
    return _publish_receipt(root, task, rows, receipt, now, transport=transport, receipt_window=receipt_window)


def _publish_receipt(root: Path, task: Task, rows, receipt: dict, now: datetime, *,
                     transport=None, fingerprint=None, receipt_window=None,
                     fingerprint_basis='provider_parquet_bytes_v1_not_semantic_rows') -> dict:
    """One append-only receipt/update publication path for JSON and Parquet."""
    from stockagent.data_sync.source_seals import index_finmind_receipt

    receipt_path = _task_receipt_path(root, task, writing=True)
    archived_members = ()
    # Refreshing mutable provider values must not erase the old fetch-time /
    # source-hash proof. Raw Parquet was already content-addressed; preserve
    # the corresponding exact-byte receipt before advancing its current head.
    previous = _prior_receipt_bytes(root, task, receipt_window=receipt_window, consume=True)
    if previous is not None:
        previous_digest = hashlib.sha256(previous).hexdigest()
        working = _working_root(root, task)
        archived = working / "receipt_history" / receipt_path.relative_to(
            working / "receipts").with_suffix('') / f"{previous_digest}.json"
        if archived.exists():
            if archived.read_bytes() != previous:
                raise SourceError("receipt_history_corrupt", retry_after=0)
        else:
            atomic_write_bytes(archived, previous, durable=True)
        archived_members = ((archived, previous_digest),)
    from downloader.finmind_updates import monitored
    observation = None
    if monitored(task, now):
        with _observation_writer:
            observation = record_success(root, task, rows, receipt, now, transport=transport,
                                 **({'fingerprint': fingerprint,
                                     'fingerprint_basis': fingerprint_basis}
                                    if fingerprint else {}))
    if observation is not None:
        receipt['update_observation'] = observation
    if _working_root(root, task) != root:
        receipt['workspace_layout'] = 'finmind_retained_baseline_incremental_work_v1'
    atomic_write_json(receipt_path, receipt)
    index_finmind_receipt(root, receipt_path, receipt, archived=archived_members)
    receipt["receipt_path"] = str(receipt_path.relative_to(root))
    return receipt


def _store_streamed_option(root: Path, task: Task, value, now: datetime, *, request_metadata, correction=None) -> dict:
    """Install a validated option stream under the normal receipt owner."""
    from downloader.finmind_option_stream import eligible
    last_date = value.last_source_date or value.source_date
    if (not eligible(task) or not value.rows or not value.source_date <= last_date
            or (task.kind == 'id_day' and value.source_date != task.partition)
            or (task.kind == 'id_history' and value.last_source_date is None)):
        value.path.unlink(missing_ok=True)
        raise SourceError('option_stream_identity_mismatch')
    if correction and any(correction.get(key) != getattr(task, key) for key in ('dataset', 'data_id', 'partition')):
        value.path.unlink(missing_ok=True)
        raise SourceError('correction_identity_mismatch')
    identifier = hashlib.sha256(task.data_id.encode()).hexdigest()[:12]
    folder = root / 'parquet' / task.dataset / identifier / task.partition
    try:
        folder.mkdir(parents=True, exist_ok=True)
        final = folder / f'{value.sha256}.parquet'
        if final.exists():
            if _sha256(final) != value.sha256:
                repair_content_addressed_collision(value.path, final, root)
            else:
                value.path.unlink()
        else:
            durable_replace(value.path, final)
        receipt = {
            'schema_version': 1, 'dataset': task.dataset, 'data_id': task.data_id,
            'partition': task.partition, 'kind': task.kind, 'status': 'complete', 'rows': value.rows,
            'source_first_date': value.source_date, 'source_last_date': last_date,
            'fetched_at_utc': _iso(now), 'historical_point_in_time': False,
            'coverage_claim': 'observed_response_only_not_provider_completeness',
            'volume_units': annotate_stock_share_units(task.dataset, [])[1],
            'request': request_metadata, 'parquet_path': str(final.relative_to(root)),
            'parquet_size_bytes': final.stat().st_size, 'sha256': value.sha256,
            'storage_contract_version': 2,
            'field_non_null_counts': value.field_non_null_counts,
            'all_null_fields': [key for key, count in value.field_non_null_counts.items() if not count],
        }
        if correction:
            from downloader.finmind_corrections import correction_receipt_metadata
            receipt.update(correction_receipt_metadata(correction, authoritative_empty=False))
        return _publish_receipt(root, task, value, receipt, now, transport=value.observation,
                                fingerprint=value.row_fingerprint,
                                fingerprint_basis='canonical_row_multiset_v1')
    finally:
        value.path.unlink(missing_ok=True)


def _store_storage_object(root: Path, task: Task, value: storage_objects.StorageObject,
                          now: datetime, *, request_metadata: dict, correction=None) -> dict:
    """Install validated original bytes; no Python row materialization/reencode."""
    store_started = time.monotonic()
    if task.data_id or task.dataset not in storage_objects.OBJECT_FIRST:
        raise SourceError('object_store_identity_mismatch')
    folder = root / 'parquet' / task.dataset / 'all' / task.partition
    folder.mkdir(parents=True, exist_ok=True)
    final = folder / f'{value.sha256}.parquet'
    try:
        if final.exists():
            if _sha256(final) != value.sha256:
                repair_content_addressed_collision(value.path, final, root)
            else:
                value.path.unlink()
        else:
            durable_replace(value.path, final)
        mapped = task.dataset in {'TaiwanStockTradingDailyReport', 'TaiwanStockWarrantTradingDailyReport'}
        receipt = {
            'schema_version': 1, 'dataset': task.dataset, 'data_id': '', 'partition': task.partition,
            'kind': task.kind, 'status': 'complete', 'rows': value.rows,
            'source_first_date': task.partition, 'source_last_date': task.partition,
            'fetched_at_utc': _iso(now), 'historical_point_in_time': False,
            'coverage_claim': 'observed_whole_market_object_not_provider_history_completeness',
            'request': request_metadata, 'parquet_path': str(final.relative_to(root)),
            'parquet_size_bytes': final.stat().st_size, 'sha256': value.sha256,
            'storage_contract_version': 3, 'source_bytes_preserved': True,
            'field_non_null_counts': value.field_non_null_counts,
            'all_null_fields': [name for name, count in value.field_non_null_counts.items() if not count],
            'volume_units': {
                'stock_share_unit_status': ('provider_fields_already_shares' if mapped else
                                           'mixed_market_lots_or_shares_preserved' if task.dataset in storage_objects.CASH_OBJECTS
                                           else 'native_derivative_contracts_preserved_not_shares'),
                'source_volume_units': ({'buy': 'shares', 'sell': 'shares'} if mapped else
                                        {'volume': 'TWSE_TPEX_lots_emerging_shares'} if task.dataset in storage_objects.CASH_OBJECTS
                                        else {'volume': 'provider_contracts_not_matched_volume_normalized'}),
                'unit_source': storage_objects.DOCUMENTATION[task.dataset],
                **(annotate_stock_share_units(task.dataset, [])[1]
                   if task.dataset in storage_objects.CASH_OBJECTS else {}),
            },
        }
        if correction:
            from downloader.finmind_corrections import correction_receipt_metadata
            receipt.update(correction_receipt_metadata(correction, authoritative_empty=False))
        receipt['request']['transfer_and_validation_seconds'] += time.monotonic() - store_started
        return _publish_receipt(root, task, value, receipt, now, transport=value.observation,
                                fingerprint=value.sha256)
    finally:
        value.path.unlink(missing_ok=True)


def _derive_wide(root: Path, connection: sqlite3.Connection, task: Task) -> list[dict[str, Any]]:
    record = connection.execute(
        "SELECT receipt_path FROM tasks WHERE dataset=? AND data_id=? "
        "AND partition='history' AND state='complete'",
        (LONG_INSTITUTIONAL, task.data_id),
    ).fetchone()
    if not record or not record[0]:
        raise SourceError("missing_long_source", retry_after=900)
    receipt_path = (root / record[0]).resolve()
    if not receipt_path.is_relative_to(root.resolve()):
        raise SourceError("unsafe_long_receipt", retry_after=0)
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    relative = receipt.get("parquet_path")
    if not isinstance(relative, str):
        raise SourceError("missing_long_parquet", retry_after=900)
    source_path = (root / relative).resolve()
    if not source_path.is_relative_to(root.resolve()) or not source_path.is_file():
        raise SourceError("missing_long_parquet", retry_after=900)
    if _sha256(source_path) != receipt.get("sha256"):
        raise SourceError("corrupt_long_parquet", retry_after=900)
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    from downloader.parquet_integrity import parquet_receipt_error
    from stockagent.data.partitioned_parquet import read_table
    if parquet_receipt_error(root, receipt):
        raise SourceError('corrupt_long_parquet', retry_after=900)
    for row in read_table(source_path).to_pylist():
        name = row.get("name")
        stock_id = str(row.get("stock_id", ""))
        stamp = row.get("date")
        if name not in INSTITUTIONAL_NAMES or stock_id != task.data_id or not isinstance(stamp, str):
            raise SourceError("invalid_long_row", retry_after=0)
        key = (stamp, stock_id)
        wide = grouped.setdefault(key, {
            "date": stamp, "stock_id": stock_id,
            **{f"{category}_{side}": 0 for category in INSTITUTIONAL_NAMES for side in ("buy", "sell")},
        })
        for side in ("buy", "sell"):
            value = row.get(side)
            if not isinstance(value, (int, float)):
                raise SourceError("invalid_long_row", retry_after=0)
            wide[f"{name}_{side}"] += value
    return [grouped[key] for key in sorted(grouped)]


def _derive_broker_aggregate(root: Path, task: Task) -> tuple[list[dict] | pa.Table, dict]:
    from downloader.parquet_integrity import parquet_receipt_error

    started = time.monotonic()
    identifier = hashlib.sha256(task.data_id.encode()).hexdigest()[:12] if task.data_id else 'all'
    path = root / 'receipts' / 'TaiwanStockTradingDailyReport' / identifier / f'{task.partition}.json'
    parent = json.loads(path.read_bytes())
    if (parent.get('status') != 'complete' or parent.get('dataset') != 'TaiwanStockTradingDailyReport'
            or parent.get('data_id') != task.data_id or parent.get('partition') != task.partition
            or parquet_receipt_error(root, parent)):
        raise SourceError('invalid_broker_parent', retry_after=900)
    def parent_rows():
        from stockagent.data.partitioned_parquet import ParquetSource
        with ParquetSource(root / parent['parquet_path']) as source:
            for batch in source.iter_batches(batch_size=65536, use_threads=False):
                rows = batch.to_pylist()
                if task.data_id:
                    supplemental.validate_response('TaiwanStockTradingDailyReport', task.data_id, task.partition,
                                                   date.fromisoformat(task.partition), rows)
                elif parent.get('request', {}).get('endpoint') != 'storage_objects':
                    raise SourceError('unverified_market_broker_parent', retry_after=900)
                yield from rows
    rows = None
    if not task.data_id and parent.get('request', {}).get('endpoint') == 'storage_objects':
        from downloader.finmind_broker_aggregation import FIELDS, aggregate_brokers_table
        from stockagent.data.partitioned_parquet import read_table
        table = read_table(root / parent['parquet_path'], columns=list(FIELDS))
        rows = aggregate_brokers_table(table)
    columnar = rows is not None
    if rows is None:
        rows = supplemental.aggregate_brokers(parent_rows())
    return rows, {
        'supplemental_contract_version': supplemental.CONTRACT_VERSION,
        'query_shape': 'local_broker_aggregate_from_verified_raw', 'request_count': 0,
        'parent_sha256': parent['sha256'], 'parent_receipt': str(path.relative_to(root)),
        'local_derivation_seconds': time.monotonic() - started,
        'aggregation_engine': 'arrow_decimal128_table_exact_v2' if columnar else 'python_decimal_reference',
        'price_semantics': 'unrounded_quantity_weighted_average_not_independent_provider_response',
        'contract_probe': 'artifacts/data_quality/finmind_repair_2026-09-29/broker_aggregation_probe.json',
    }


def _preflight_bulk_year_schemas(dataset: str, grouped: dict[str, list[dict[str, Any]]]) -> None:
    """Validate every year's canonical Arrow input before advancing any head.

    ``from_pylist`` infers top-level fields from the first row and can silently
    drop keys added by later rows. Reject heterogeneous provider field sets
    across the whole response, including across year boundaries, rather than
    accepting a lossy annual partition. Do not retain a second full-response
    Arrow copy: validate and release one year's annotated table at a time.
    These documented range endpoints have flat scalar fields. Nested Arrow
    types are not that contract; an empty struct would also pass Arrow creation
    but fail later at Parquet serialization, after another year had advanced.
    """
    fields: frozenset[str] | None = None
    for rows in grouped.values():
        for row in rows:
            names = frozenset(row)
            if any(not isinstance(name, str) for name in names):
                raise SourceError("invalid_bulk_schema", retry_after=3600)
            if fields is None:
                fields = names
            elif names != fields:
                raise SourceError("invalid_bulk_schema", retry_after=3600)
    for rows in grouped.values():
        if not rows:
            continue
        try:
            annotated, _ = annotate_stock_share_units(dataset, rows)
            table = pa.Table.from_pylist(annotated)
        except (pa.ArrowException, TypeError, ValueError):
            raise SourceError("invalid_bulk_schema", retry_after=3600) from None
        nested = any(pa.types.is_nested(field.type) for field in table.schema)
        del table, annotated
        if nested:
            raise SourceError("invalid_bulk_schema", retry_after=3600)


def _store_bulk_years(connection: sqlite3.Connection, root: Path, task: Task,
                      rows: list[dict[str, Any]], now: datetime, today: date,
                      *, batch: _GlobalYearBatch | None = None) -> int:
    """Fan out one range response into existing per-year, auditable receipts."""
    transport_rows = rows
    if batch is not None and getattr(rows, 'observation', None):
        rows.observation['request_id'] = batch.request_id
    first_year = GLOBAL_START_YEAR[task.dataset]
    # Old explicit full-history callers retain their selected full interval;
    # the worker always supplies the exact due tasks claimed before its HTTP.
    selected = (batch.tasks if batch is not None else tuple(
        Task(task.dataset, "", str(year), "year", 0 if year == today.year else 1, "pending")
        for year in range(first_year, today.year + 1)
    ))
    start = batch.start_date if batch else date(first_year, 1, 1)
    end = batch.end_date if batch else today
    response_rows = len(rows)
    excluded_midnight = 0
    if task.dataset == "GoldPrice":
        rows, excluded_midnight = _gold_covered_rows(rows, start, end)
    if len(rows) > BULK_MAX_RESPONSE_ROWS:
        raise SourceError("bulk_response_row_limit", retry_after=60)
    grouped: dict[str, list[dict[str, Any]]] = {part.partition: [] for part in selected}
    for row in rows:
        stamp = row.get("date")
        try:
            if not isinstance(stamp, str) or len(stamp) < 10:
                raise ValueError("missing date")
            day = date.fromisoformat(stamp[:10])
            if day.isoformat() != stamp[:10]:
                raise ValueError("noncanonical date")
            if len(stamp) > 10:
                if stamp[10] not in {"T", " "}:
                    raise ValueError("invalid timestamp delimiter")
                datetime.fromisoformat(stamp)
        except (TypeError, ValueError):
            raise SourceError("invalid_bulk_date", retry_after=0)
        if (not start <= day <= end or str(day.year) not in grouped
                or ("dataset" in row and row["dataset"] != task.dataset)):
            raise SourceError("invalid_bulk_range", retry_after=0)
        grouped[str(day.year)].append(row)
    # A provider-side truncated response must not overwrite a nonempty year
    # with an empty receipt. Fall back to the original annual jobs instead.
    for (partition,) in connection.execute(
        "SELECT partition FROM tasks WHERE dataset=? AND kind='year' "
        "AND rows>0", (task.dataset,),
    ):
        if partition in grouped and not grouped[partition]:
            raise SourceError("incomplete_bulk_response", retry_after=3600)
    _preflight_bulk_year_schemas(task.dataset, grouped)
    metadata = batch.metadata() if batch is not None else None
    if metadata is not None:
        metadata.update({"response_rows": response_rows, "stored_rows": len(rows),
                         "response_partition_rows": {key: len(value) for key, value in grouped.items()}})
        if task.dataset == "GoldPrice":
            metadata["excluded_next_midnight_rows"] = excluded_midnight
    for year_task in selected:
        from downloader.finmind_corrections import correction_context

        context = correction_context(connection, year_task)
        receipt = _store(root, year_task, retain_observation(grouped[year_task.partition], transport_rows), now, request_metadata=metadata,
                         **({'correction': context} if context else {}))
        _save_result(connection, year_task, receipt, now)
    return len(rows)


def _next_refresh(task: Task, now: datetime, *, empty: bool, latest_date: str | None = None) -> str:
    if task.dataset == news.DATASET:
        return news.next_refresh(task.partition, now, empty=empty)
    if task.dataset in supplemental.SOURCES:
        spec = supplemental.SOURCES[task.dataset]
        if spec.grain == 'derived':
            return _iso(now + timedelta(days=3650))
        local = now.astimezone(TAIPEI)
        if task.dataset in supplemental.MARKET_HISTORY_DATASETS:
            # Provider publishes Mon-Sat at 18:00. One all-bond history request
            # catches late months and revisions, without 1,846 per-bond renewals.
            # An empty result is not accepted over last-good nonempty history.
            next_check = local.replace(hour=spec.release_hour, minute=0, second=0, microsecond=0)
            if next_check <= local:
                next_check += timedelta(days=1)
            while next_check.weekday() == 6:
                next_check += timedelta(days=1)
            return _iso(next_check)
        if task.kind == "id_day" or (task.kind == "id_month" and task.partition[:7] != local.strftime("%Y-%m")):
            if spec.publication_day_lag and date.fromisoformat(task.partition) > supplemental._eligible_anchor(spec, now):
                publication = datetime.combine(date.fromisoformat(task.partition) + timedelta(days=spec.publication_day_lag),
                                               datetime.min.time(), TAIPEI).replace(hour=spec.release_hour,
                                                                                   minute=spec.release_minute)
                return _iso(publication)
            # Immutable past requests remain checked-empty, not complete. A
            # reviewed correction notice may requeue either state immediately.
            return _iso(now + timedelta(days=90 if empty else 365))
        if empty:
            return _iso(now + timedelta(days=7))
        if task.dataset == 'TaiwanFuturesSpreadTrading':
            return _iso(now + timedelta(hours=3))
        next_check = local.replace(hour=spec.release_hour, minute=spec.release_minute, second=0, microsecond=0)
        if next_check <= local:
            next_check += timedelta(days=1)
        return _iso(next_check)
    if task.dataset in DAILY_EQUITY and task.kind == "id_history":
        if empty or (latest_date and latest_date[:10] < (now.astimezone(TAIPEI).date() - timedelta(days=14)).isoformat()):
            return _iso(now + timedelta(days=7))  # Unknown/inactive identity, not a success claim.
        local = now.astimezone(TAIPEI)
        next_check = local.replace(hour=8, minute=0, second=0, microsecond=0)
        if next_check <= local:
            next_check += timedelta(days=1)
        return _iso(next_check)
    if task.dataset in PRODUCT_HISTORY_STARTS and task.kind == "id_history" and not empty:
        return _iso(next_release_check(task.dataset, now))
    if task.kind == "snapshot":
        local = now.astimezone(TAIPEI)
        hour = 17 if task.dataset in {'taiwan_futures_snapshot', 'taiwan_options_snapshot'} else 14
        next_check = local.replace(hour=hour, minute=0, second=0, microsecond=0)
        if next_check <= local:
            next_check += timedelta(days=1)
        return _iso(next_check)
    if task.kind == "year" and task.partition == str(now.astimezone(TAIPEI).year) and task.dataset in GLOBAL_RELEASE_HOUR_TAIPEI:
        official = next_release_check(task.dataset, now)
        if official is not None:
            return _iso(official)
        local = now.astimezone(TAIPEI)
        next_check = local.replace(hour=GLOBAL_RELEASE_HOUR_TAIPEI[task.dataset],
                                   minute=10, second=0, microsecond=0)
        while next_check <= local or next_check.weekday() >= 5:
            next_check += timedelta(days=1)
        return _iso(next_check)
    if task.kind == "year" and task.partition == str(now.astimezone(TAIPEI).year):
        delay = timedelta(hours=4)
    elif task.kind == "derived":
        delay = timedelta(days=3650)  # Rebuilt when its long source changes.
    elif empty:
        delay = timedelta(days=90 if task.kind == "year" else 30)
    elif task.kind == "year":
        delay = timedelta(days=90)
    elif task.dataset in GLOBAL_EQUITY_HISTORY:
        delay = timedelta(days=30)
    else:
        delay = timedelta(days=14)
    return _iso(now + delay)


def _save_result(connection: sqlite3.Connection, task: Task, receipt: dict[str, Any], now: datetime,
                 *, commit: bool = True) -> None:
    request = receipt.get('request', {})
    if request.get('endpoint') == 'storage_objects' and receipt['rows'] > 0:
        connection.execute('INSERT INTO finmind_object_transfer_samples '
                           '(dataset,partition,seconds,bytes,rows,observed_at_utc) VALUES (?,?,?,?,?,?)',
                           (task.dataset, task.partition, request['transfer_and_validation_seconds'],
                            receipt.get('parquet_size_bytes', 0), receipt['rows'], now.isoformat()))
    if (task.dataset == 'TaiwanStockTradingDailyReportSecIdAgg' and not task.data_id
            and receipt['status'] == 'complete' and request.get('local_derivation_seconds', 0) > 0):
        connection.execute('INSERT INTO finmind_object_derivation_samples '
                           '(dataset,partition,seconds,observed_at_utc,engine) VALUES (?,?,?,?,?)',
                           ('TaiwanStockTradingDailyReport', task.partition,
                            request['local_derivation_seconds'], now.isoformat(),
                            request.get('aggregation_engine', 'python_decimal_reference')))
    next_at = _next_refresh(task, now, empty=receipt['status'] == 'observed_empty',
                            latest_date=receipt.get('source_last_date'))
    publication_watch = None
    if task.kind == 'id_day' and receipt['status'] == 'observed_empty':
        source = supplemental.SOURCES.get(task.dataset)
        if source is not None and source.universe == 'market' and not task.data_id:
            latest = connection.execute("SELECT MAX(partition) FROM tasks WHERE dataset=? AND data_id='' "
                "AND state='complete' AND rows>0", (task.dataset,)).fetchone()[0]
            publication_watch = supplemental.publication_recheck(task.dataset, task.data_id,
                task.partition, now, latest_nonempty=latest)
            if publication_watch is not None:
                next_at = publication_watch
    # Retained history after an empty incremental response is not evidence that
    # the failed full-history endpoint recovered.
    if receipt.get('request', {}).get('response_rows', receipt['rows']) > 0:
        retry_cohorts.record_recovery(connection, task, receipt['rows'], now)
    retry_policy.record_success(connection, task, now)
    connection.execute(
        "UPDATE tasks SET state=?, next_attempt_at_utc=?, last_attempt_at_utc=?, "
        "rows=?,bytes=?,first_data_date=?,last_data_date=?,receipt_path=?,error_code=NULL "
        "WHERE dataset=? AND data_id=? AND partition=?",
        (receipt["status"], next_at,
         _iso(now), receipt["rows"], receipt.get("logical_payload_bytes", receipt.get("parquet_size_bytes", 0)),
         receipt.get("source_first_date"), receipt.get("source_last_date"), receipt["receipt_path"],
         task.dataset, task.data_id, task.partition),
    )
    queue_path = connection.execute('PRAGMA database_list').fetchone()[2]
    if task.kind == 'id_day' and task.dataset in supplemental.SOURCES:
        # A finished day is now history; a not-yet-published market day keeps
        # the release lane. The receipt/rows and exact retry states stay intact.
        connection.execute('UPDATE tasks SET priority=? WHERE dataset=? AND data_id=? AND partition=?',
            (0 if publication_watch is not None else supplemental.SOURCES[task.dataset].priority,
             task.dataset, task.data_id, task.partition))
    if queue_path:
        with _observation_writer:
            set_next_check(Path(queue_path).parent, task, next_at)
    if task.dataset in {*PRODUCT_HISTORY_STARTS, *DAILY_EQUITY} and receipt["status"] == "complete" and receipt["rows"] > 0:
        connection.execute("UPDATE tasks SET priority=0 WHERE dataset=? AND data_id=? AND partition=?",
                           (task.dataset, task.data_id, task.partition))
    if task.dataset in DAILY_EQUITY and (receipt.get('source_last_date') or '') < (now.astimezone(TAIPEI).date() - timedelta(days=14)).isoformat():
        connection.execute('UPDATE tasks SET priority=4 WHERE dataset=? AND data_id=? AND partition=?',
                           (task.dataset, task.data_id, task.partition))
    if task.dataset == LONG_INSTITUTIONAL and receipt["status"] == "complete":
        connection.execute(
            "UPDATE tasks SET state='pending', next_attempt_at_utc=NULL "
            "WHERE dataset=? AND data_id=? AND partition='history' AND kind='derived'",
            (WIDE_INSTITUTIONAL, task.data_id),
        )
    if task.dataset == 'TaiwanStockTradingDailyReport' and receipt['status'] == 'complete':
        connection.execute("INSERT INTO tasks(dataset,data_id,partition,kind,priority,state) "
                           "VALUES ('TaiwanStockTradingDailyReportSecIdAgg',?,?,'derived',7,'pending') "
                           "ON CONFLICT(dataset,data_id,partition) DO UPDATE SET state='pending',next_attempt_at_utc=NULL",
                           (task.data_id, task.partition))
    if commit:
        connection.commit()


def _save_failure(connection: sqlite3.Connection, task: Task, error: SourceError, now: datetime,
                  *, commit: bool = True) -> None:
    diagnostic = getattr(error, 'local_diagnostic', None)
    if diagnostic is not None:
        connection.execute('CREATE TABLE IF NOT EXISTS finmind_failure_diagnostics ('
            'dataset TEXT,data_id TEXT,partition TEXT,observed_at_utc TEXT,diagnostic_json TEXT NOT NULL,'
            'PRIMARY KEY(dataset,data_id,partition,observed_at_utc))')
        connection.execute('INSERT OR IGNORE INTO finmind_failure_diagnostics VALUES (?,?,?,?,?)',
            (task.dataset, task.data_id, task.partition, _iso(now), json.dumps(diagnostic, sort_keys=True)))
    queue_path = connection.execute('PRAGMA database_list').fetchone()[2]
    if queue_path:
        with _observation_writer:
            record_failure(Path(queue_path).parent, task, error.code, now)
    if error.code == "not_entitled":
        # A dataset denial applies to its queued retries too. Preserve the old
        # failure evidence, rather than repeatedly sending already denied 4xx.
        connection.execute('CREATE TABLE IF NOT EXISTS finmind_entitlement_holds ('
                           'dataset TEXT,data_id TEXT,partition TEXT,prior_state TEXT,prior_error_code TEXT,'
                           'prior_next_attempt_at_utc TEXT,held_at_utc TEXT,'
                           'PRIMARY KEY(dataset,data_id,partition,held_at_utc))')
        connection.execute('INSERT OR IGNORE INTO finmind_entitlement_holds '
                           'SELECT dataset,data_id,partition,state,error_code,next_attempt_at_utc,? '
                           "FROM tasks WHERE dataset=? AND state IN ('pending','failed')",
                           (_iso(now), task.dataset))
        connection.execute(
            "UPDATE tasks SET state='not_entitled', error_code='not_entitled', "
            "next_attempt_at_utc=NULL WHERE dataset=? AND state IN ('pending','failed')",
            (task.dataset,),
        )
    permanent = error.code in {"not_entitled", "provider_bad_request",
                                "invalid_bulk_date", "invalid_bulk_range"}
    connection.execute(
        "UPDATE tasks SET state=?, error_code=?, last_attempt_at_utc=?, next_attempt_at_utc=? "
        "WHERE dataset=? AND data_id=? AND partition=?",
        ("not_entitled" if error.code == "not_entitled" else
         "invalid_request" if permanent else "failed", error.code,
         _iso(now), None if permanent else _iso(now + timedelta(seconds=error.retry_after)),
         task.dataset, task.data_id, task.partition),
    )
    retry_policy.record_failure(connection, task, error.code, now)
    retry_cohorts.record_failure(connection, task, error.code, now)
    if commit:
        connection.commit()


def _reopen_repaired_tasks(connection: sqlite3.Connection, now: datetime) -> int:
    """One owner migration for previously diagnosed transport and schema failures."""
    from downloader.finmind_product_query_verification import permits

    version = 2  # Migration 1 established the per-key retry histories.
    if connection.execute('SELECT 1 FROM finmind_retry_policy_migrations WHERE version=?', (version,)).fetchone():
        return 0
    tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    option_keys = ()
    if 'finmind_product_query_verifications' in tables:
        option_keys = [key for key in connection.execute(
            'SELECT t.dataset,t.data_id,t.partition FROM tasks t JOIN finmind_product_query_verifications v '
            'USING(dataset,data_id,partition) WHERE t.dataset=? AND t.partition=? AND t.kind=? AND t.state=? '
            "AND t.error_code IN ('response_size_limit','http_504')",
            ('TaiwanOptionDaily', 'history', 'id_history', retry_policy.EXHAUSTED)) if permits(connection, key)]
    changed = retry_policy.reopen_keys(connection, option_keys, now, repair='option_daily_bounded_stream_v1')
    if 'finmind_failure_diagnostics' in tables:
        key = ('taiwan_stock_tick_snapshot', '', 'latest')
        failure = connection.execute(
            'SELECT d.diagnostic_json,t.last_attempt_at_utc FROM tasks t JOIN finmind_failure_diagnostics d '
            'USING(dataset,data_id,partition) WHERE t.dataset=? AND t.data_id=? AND t.partition=? '
            "AND t.state=? AND t.error_code='storage_or_schema_error' AND t.last_attempt_at_utc=d.observed_at_utc",
            (*key, retry_policy.EXHAUSTED)).fetchone()
        if failure:
            diagnostic = json.loads(failure[0])
            frames = diagnostic.get('frames', [])
            # The retained Nov 24 Parquet members reproduce this exact error.
            if (failure[1].startswith('2026-11-24T') and diagnostic.get('exception_type') == 'ValueError'
                    and frames and frames[-1] == {'file': 'partitioned_parquet.py',
                                                 'function': 'write_partitioned_table', 'line': 724}):
                changed += retry_policy.reopen_keys(connection, (key,), now, repair='snapshot_nested_fields_v1')
    connection.execute('INSERT INTO finmind_retry_policy_migrations VALUES (?,?)', (version, _iso(now)))
    return changed


def _advance_timed_out_option_windows(connection, now):
    """Try the newly supported range path once without replaying a failed full request."""
    from downloader.finmind_product_query_verification import permits

    version = 3
    if connection.execute('SELECT 1 FROM finmind_retry_policy_migrations WHERE version=?', (version,)).fetchone():
        return
    for key in connection.execute(
            "SELECT dataset,data_id,partition FROM tasks WHERE dataset='TaiwanOptionDaily' "
            "AND kind='id_history' AND partition='history' AND state='failed' AND error_code='http_504'").fetchall():
        if permits(connection, key):
            connection.execute("UPDATE tasks SET next_attempt_at_utc=? WHERE dataset=? AND data_id=? AND partition=?",
                               (_iso(now), *key))
    connection.execute('INSERT INTO finmind_retry_policy_migrations VALUES (?,?)', (version, _iso(now)))


def _recover_truncated_option_history(connection, root, now):
    from downloader.finmind_option_history_ranges import split_truncated_window
    from downloader.finmind_product_query_verification import permits

    version = 4
    if connection.execute('SELECT 1 FROM finmind_retry_policy_migrations WHERE version=?', (version,)).fetchone():
        return 0
    ready = []
    deferred = False
    for dataset, product, partition, priority, failed_at in connection.execute(
            "SELECT dataset,data_id,partition,priority,last_attempt_at_utc FROM tasks WHERE dataset='TaiwanOptionDaily' "
            "AND kind='id_history' AND partition='history' AND state=? AND error_code='ChunkedEncodingError'",
            (retry_policy.EXHAUSTED,)):
        key = (dataset, product, partition)
        if not failed_at or not permits(connection, key):
            continue
        task = Task(*key, 'id_history', priority, retry_policy.EXHAUSTED)
        try:
            split = split_truncated_window(root, task, today=now.astimezone(TAIPEI).date(), failed_at=failed_at)
        except (OSError, ValueError, TypeError, KeyError) as error:
            deferred = True
            print(json.dumps({'event': 'finmind_option_window_repair_deferred', 'data_id': product,
                              'error_type': type(error).__name__}), flush=True)
            continue
        if split:
            ready.append(key)
    changed = retry_policy.reopen_keys(connection, ready, now, repair='option_daily_truncated_window_v1')
    if not deferred:
        connection.execute('INSERT INTO finmind_retry_policy_migrations VALUES (?,?)', (version, _iso(now)))
    return changed


def _status_summary(connection: sqlite3.Connection, root: Path, now: datetime,
                    delegated: frozenset[str]) -> dict[str, Any]:
    summary: dict[str, dict[str, Any]] = {
        dataset: {"target": 0, "complete": 0, "observed_empty": 0, "failed": 0, "retry_exhausted": 0,
                  "retained_rows": 0, "retained_bytes": 0,
                  "not_entitled": 0, "invalid_request": 0,
                  "rows": 0, "bytes": 0, "first_data_date": None,
                  "last_data_date": None, "last_attempt_at_utc": None}
        for dataset in ALL_DATASETS
    }
    for row in task_status_aggregates(connection, report_first_use=True):
        dataset, task_state, count, rows, size, first, last_date, attempted = row
        if task_state in {"deprecated_query_shape", "outside_documented_range", "identifier_alias", "non_session", "not_observation_date", "object_tier_paused"}:
            if task_state == 'deprecated_query_shape':
                summary[dataset]['retained_rows'] += rows or 0
                summary[dataset]['retained_bytes'] += size or 0
            continue
        item = summary[dataset]
        item["target"] += count
        if task_state in {"complete", "observed_empty", "failed", "not_entitled", "invalid_request", "retry_exhausted"}:
            item[task_state] += count
        if task_state in {'failed', 'retry_exhausted'}:
            item['retained_rows'] += rows or 0
            item['retained_bytes'] += size or 0
        if task_state == "complete":
            item["rows"] += rows or 0
            item["bytes"] += size or 0
            if first and (item["first_data_date"] is None or first < item["first_data_date"]):
                item["first_data_date"] = first
            if last_date and (item["last_data_date"] is None or last_date > item["last_data_date"]):
                item["last_data_date"] = last_date
        if attempted and (item["last_attempt_at_utc"] is None or attempted > item["last_attempt_at_utc"]):
            item["last_attempt_at_utc"] = attempted
    current_stock_ids = set(_snapshot_ids(root, "TaiwanStockInfo", "stock_id"))
    delisted_stock_ids = _official_delisted_ids(root)
    return {
        "source_status_observed_at_utc": _iso(now),
        "history_order": history_order_metadata(),
        "delegated_to_sponsor": sorted(delegated),
        "catalog_source": SOURCE_CATALOG, "scheduled_datasets": list(ALL_DATASETS),
        "news": "enabled_whole_market_calendar_day", "training": "raw_not_pit_validated",
        "series": summary,
        "historical_frontiers": supplemental.frontier_status(connection, now),
        "storage_objects": {'contract_version': storage_objects.CONTRACT_VERSION,
                            'enabled_datasets': sorted(storage_objects.active_datasets(connection)),
                            'api_calls_per_day': 1, 'transfer_calls_per_day': 1,
                            'quota_scope': 'shared_finmind_account_not_additional_owner'},
        "retry_cohorts": retry_cohorts.summary(connection),
        "retry_policy": retry_policy.summary(connection),
        "candidate_universe": {
            "finmind_current_master_stock_ids": len(current_stock_ids),
            "official_delisted_stock_ids": len(delisted_stock_ids),
            "additional_official_delisted_ids": len(delisted_stock_ids - current_stock_ids),
            "historical_universe_verified_complete": False,
        },
    }


def _status(connection: sqlite3.Connection, root: Path, *, state: str,
            active: Task | None = None, last: dict[str, Any] | None = None,
            delegated: frozenset[str] = frozenset()) -> dict[str, Any]:
    summary = _status_summary(connection, root, _now(), delegated)
    next_task = _next_task(connection, _now(), delegated=delegated)
    return _carried_status(root, state=state, scope='full_queue', active=active, last=last,
                           delegated=delegated, summary=summary, next_task=next_task)


def _capacity_pause(root: Path, admission: dict[str, Any]) -> dict[str, Any]:
    """Report a blocked dispatch without changing the last source observation."""
    previous = _read_metadata(root / 'status.json')
    result = {**previous, 'schema_version': 1, 'state': 'disk_guard',
              'observed_at_utc': _iso(_now()), 'active_task': None,
              'dispatch_contract_version': DISPATCH_CONTRACT_VERSION,
              'capacity_admission': admission,
              'source_status_observed_at_utc': previous.get(
                  'source_status_observed_at_utc', previous.get('observed_at_utc'))}
    atomic_write_json(root / 'status.json', result)
    return result


def _carried_status(root: Path, *, state: str, scope: str,
                    active: Task | None = None, last: dict[str, Any] | None = None,
                    delegated: frozenset[str] = frozenset(), summary: dict[str, Any] | None = None,
                    next_task: Task | None = None) -> dict[str, Any]:
    """Publish activity with the original clock on the last global summary."""
    previous = _read_metadata(root / 'status.json')
    source_stamp = previous.get('source_status_observed_at_utc', previous.get('observed_at_utc'))
    aggregate_state = 'carried_previous_snapshot' if source_stamp else 'unavailable'
    if summary:
        previous = {**previous, **summary}
        source_stamp = summary['source_status_observed_at_utc']
        aggregate_state = 'full_snapshot'
    if last is None and isinstance(previous.get('last_task'), dict):
        last = previous['last_task']
    result = {**previous, 'schema_version': 1, 'state': state, 'observed_at_utc': _iso(_now()),
              'dispatch_contract_version': DISPATCH_CONTRACT_VERSION,
              'source_status_observed_at_utc': source_stamp,
              'status_aggregate_state': aggregate_state,
              'status_scope': scope,
              'current_delegated_to_sponsor': sorted(delegated),
              'active_task': {'dataset': active.dataset, 'data_id': active.data_id,
                              'partition': active.partition} if active else None,
              'next_task': {'dataset': next_task.dataset, 'data_id': next_task.data_id,
                            'partition': next_task.partition} if next_task else None, 'last_task': last}
    result.pop('capacity_admission', None)
    atomic_write_json(root / 'status.json', result)
    return result


class _ScheduledStatus:
    """One read-only census at a time. Only the queue owner publishes status."""

    def __init__(self, root):
        self.root = root
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='finmind-status')
        self.stop = threading.Event()
        self.pending = None
        self.snapshot = None
        self.next_snapshot = 0.0
        from downloader.finmind_integrity import ColdOwner
        self.cold = ColdOwner(root)

    def _read(self, delegated, snapshot=None, stamp=None):
        if snapshot is not None:
            with closing(snapshot):
                snapshot.set_progress_handler(self.stop.is_set, 10000)
                return _status_summary(snapshot, self.root, stamp, delegated)
        path = (self.root / 'queue.sqlite3').resolve()
        with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=.5)) as conn:
            conn.set_progress_handler(self.stop.is_set, 10000)
            now = _now()
            conn.execute('BEGIN')  # All queue totals use the same committed SQLite snapshot.
            return _status_summary(conn, self.root, now, delegated)

    def report(self, connection, root, *, state, active=None, last=None, delegated=frozenset()):
        summary = None
        if self.pending is not None and self.pending.done():
            try:
                summary = self.pending.result()
                accept_status_reader(connection, self.snapshot)
            except (OSError, sqlite3.Error, ValueError, RuntimeError, pa.ArrowException) as error:
                print(json.dumps({'event': 'finmind_status_snapshot_deferred',
                                  'error_type': type(error).__name__}), flush=True)
            self.pending = None
            self.snapshot = None
        now = time.monotonic()
        if self.pending is None and now >= self.next_snapshot:
            stamp = _now()
            snapshot = prepare_status_reader(connection, self.root / 'queue.sqlite3')
            try:
                self.pending = self.pool.submit(self._read, delegated, snapshot, stamp)
            except BaseException:
                if snapshot is not None:
                    snapshot.close()
                raise
            if snapshot is not None:
                self.pending.add_done_callback(lambda future: snapshot.close() if future.cancelled() else None)
            self.snapshot = snapshot
            self.next_snapshot = now + 120
        next_task = (_next_task(connection, _now(), delegated=delegated)
                     if state == 'batch_complete' else None)
        return _carried_status(root, state=state, scope='background_dispatch', active=active, last=last,
                               delegated=delegated, summary=summary, next_task=next_task)

    def close(self):
        self.stop.set()
        self.pool.shutdown(wait=False, cancel_futures=True)
        self.cold.close()


def _finite_status(connection: sqlite3.Connection, root: Path, *, state: str,
                   active: Task | None = None, last: dict[str, Any] | None = None,
                   delegated: frozenset[str] = frozenset()) -> dict[str, Any]:
    """Report exact-key activity while preserving the old global summary clock."""
    del connection  # The finite source task is checked by the canonical owner.
    return _carried_status(root, state=state, scope='finite_exact_keys', active=active,
                           last=last, delegated=delegated)


def _background_transient_capacity(capacity: AcquisitionCapacitySampler,
                                   admission: dict[str, Any]) -> dict[str, Any] | None:
    """Wait only on a running unknown-capacity probe; never override a reserve."""
    if _capacity_probe_pending(admission):
        return capacity.wait_for_refresh(timeout_seconds=29)
    return None


def _pipeline_capacity_recheck(root: Path, capacity: AcquisitionCapacitySampler) -> dict[str, Any]:
    """Recheck both real-volume and local reserves after draining a pipeline.

    A bounded in-flight probe may finish while the pipeline drains. Its fresh
    result can resume the same cycle; an unconfirmed or genuinely low volume
    remains blocked and is returned with its actual admission reason.
    """
    if shutil.disk_usage(root).free < MIN_FREE_BYTES:
        return {'state': 'deferred', 'reason': 'filesystem_reserve', 'probe_inflight': False}
    admission = capacity.sample()
    if admission.get('state') not in {'admitted', 'not_enrolled'}:
        admission = _background_transient_capacity(capacity, admission) or admission
    if admission.get('state') in {'admitted', 'not_enrolled'} and shutil.disk_usage(root).free < MIN_FREE_BYTES:
        return {'state': 'deferred', 'reason': 'filesystem_reserve', 'probe_inflight': False}
    return admission


def _interrupt_on_sigterm(_signum: int, _frame: Any) -> None:
    """Let owner contexts drain and close their pools during service shutdown."""
    raise KeyboardInterrupt


def _validate_registered_finite_keys(connection: sqlite3.Connection, root: Path, request_id: str,
                                     keys: tuple[tuple[str, str, str], ...], now: datetime) -> None:
    """Require the exact native keys and a live, intact priority receipt."""
    from downloader.provider_priority import task_key
    if not re.fullmatch(r'[0-9a-f]{64}', request_id):
        raise ValueError('finite priority request id must be a SHA256')
    path = root / 'priority_queries' / (request_id + '.json')
    if path.is_symlink() or not path.is_file():
        raise ValueError('finite priority receipt is missing')
    raw = path.read_bytes()
    receipt = json.loads(raw)
    plan = receipt.get('plan', {})
    if (receipt.get('request_id') != request_id or plan.get('provider') != 'finmind'
            or hashlib.sha256(json.dumps(plan, sort_keys=True, ensure_ascii=False).encode()).hexdigest() != request_id):
        raise ValueError('finite priority receipt identity mismatch')
    expected = {task_key({'dataset': k[0], 'data_id': k[1], 'partition': k[2]}) for k in keys}
    registered = {task_key(item) for item in plan.get('items', [])}
    if not expected or not expected.issubset(registered) or path.read_bytes() != raw:
        raise ValueError('finite priority selection is outside the intact request')
    if not connection.execute("SELECT 1 FROM sqlite_master WHERE name='provider_query_intents'").fetchone():
        raise ValueError('finite priority intents are missing')
    placeholders = ','.join('?' for _ in expected)
    active = {row[0] for row in connection.execute(
        'SELECT task_key FROM provider_query_intents WHERE request_id=? AND created_at_utc<=? '
        f'AND expires_at_utc>? AND task_key IN ({placeholders})',
        (request_id, _iso(now), _iso(now), *sorted(expected)))}
    if active != expected:
        raise ValueError('finite priority keys are unregistered or expired')


def run_once(root: Path, *, max_requests: int = 0,
             datasets: tuple[str, ...] | None = None,
             required_keys: tuple[tuple[str, str, str], ...] | None = None,
             keep_prepared_on_priority_wait: bool = False,
             capacity_sampler: AcquisitionCapacitySampler | None = None,
             finite_option_priority: bool = False,
             finite_option_validate: Callable[[], None] | None = None,
             finite_priority_request_id: str | None = None,
             local_storage_turn: Callable[[sqlite3.Connection], bool | None] | None = None,
             scheduled_status: _ScheduledStatus | None = None) -> dict[str, Any]:
    cycle_started = time.monotonic()
    from downloader.finmind_pacing import for_task
    if finite_option_priority != (finite_option_validate is not None):
        raise ValueError('finite option priority requires a per-dispatch plan validator')
    if required_keys is not None:
        required_keys = tuple(dict.fromkeys(required_keys))
        if (not 0 < len(required_keys) <= 64
                or any(len(k) != 3 or k[0] not in ALL_DATASETS for k in required_keys)):
            raise ValueError('required_keys must select 1 to 64 registered finite task keys')
    if datasets is not None:
        datasets = tuple(dict.fromkeys(datasets))
        unknown = set(datasets) - set(ALL_DATASETS)
        if not datasets or unknown:
            raise ValueError(f"datasets must select existing Complement sources; unknown={sorted(unknown)}")
    if local_storage_turn is not None and (required_keys is not None or datasets is not None):
        raise ValueError('local storage turns belong to the ordinary background owner only')
    if finite_option_priority:
        from downloader.finmind_option_finite_priority import MAX_OPTION_KEYS
        if (datasets is not None or not required_keys or len(required_keys) > MAX_OPTION_KEYS
                or any(key[0] != 'TaiwanOptionDaily' for key in required_keys)
                or not 0 < max_requests <= len(required_keys)):
            raise ValueError('finite option priority requires bounded exact option-product keys')
    if finite_priority_request_id is not None and (
            finite_option_priority or datasets is not None or not required_keys
            or not 0 < max_requests <= len(required_keys)):
        raise ValueError('registered priority requires bounded exact keys and no capacity exception')
    report_status = (scheduled_status.report if scheduled_status is not None
                     else _finite_status if required_keys is not None else _status)
    root.mkdir(parents=True, exist_ok=True)
    if capacity_sampler is not None and capacity_sampler.root != root.absolute():
        raise ValueError('capacity sampler belongs to a different workspace')
    capacity = capacity_sampler if capacity_sampler is not None else AcquisitionCapacitySampler(root)
    admission = (capacity.initial_sample(timeout_seconds=29)
                 if finite_option_priority or finite_priority_request_id is not None else capacity.initial_sample())
    if admission.get('state') not in {'admitted', 'not_enrolled'}:
        return _capacity_pause(root, admission)
    credentials = {"FINMIND_TOKEN": os.environ.get("FINMIND_TOKEN", "")}
    load_env_file(Path(__file__).resolve().parents[1] / ".env", allowed_names=credentials, environment=credentials)
    token = credentials["FINMIND_TOKEN"].strip()
    if not token:
        return _carried_status(root, state="account_unverified", scope="missing_token")
    completed = 0
    last: dict[str, Any] | None = None
    pipeline_config = object_pipeline.settings()
    json_config = json_pipeline.settings(max_requests_per_cycle=max_requests)
    from downloader.finmind_scheduling import ReservationReads
    with ReservationReads(root.parent), closing(_db(root / "queue.sqlite3")) as connection, connection, requests.Session() as session, \
            json_pipeline.CycleCosts(connection, cycle_started) as cycle_costs, \
            json_pipeline.Sessions(traffic_root=root.parent) as json_sessions, \
            ThreadPoolExecutor(max_workers=json_config['download_workers'], thread_name_prefix='finmind-json-fetch') as json_downloads, \
            ThreadPoolExecutor(max_workers=pipeline_config['download_workers'], thread_name_prefix='finmind-object-fetch') as downloads, \
            ProcessPoolExecutor(max_workers=pipeline_config['derivation_workers'],
                mp_context=multiprocessing.get_context('spawn'), initializer=object_pipeline.initialize_cpu,
                initargs=(pipeline_config['arrow_threads'],)) as processors:
        if finite_priority_request_id is not None:
            _validate_registered_finite_keys(connection, root, finite_priority_request_id, required_keys, _now())
        try:
            account = verified_account(session, token, root.parent)
            limiter = rate_limiter(account)
        except (requests.RequestException, OSError, RuntimeError, ValueError):
            return _carried_status(root, state="account_unverified", scope="awaiting_official_account")
        from downloader.finmind_corrections import apply_worker_corrections, correction_context, reconcile_worker_corrections
        from downloader.finmind_option_stream import fetch_turn as fetch_option_turn, transport as option_transport

        if required_keys is None and account.get('observed_at_utc'):
            storage_objects.configure(connection, account, _now())
            reconcile_queue_entitlement(connection, account)
            repaired = _reopen_repaired_tasks(connection, _now())
            if repaired:
                print(json.dumps({'event': 'finmind_known_failures_reopened', 'keys': repaired}), flush=True)
            _advance_timed_out_option_windows(connection, _now())
            _recover_truncated_option_history(connection, root, _now())
        if required_keys is None:
            if keep_prepared_on_priority_wait:
                _carried_status(root, state='running', scope='background_prepare_queue')
            _populate(connection, root, today=_now().astimezone(TAIPEI).date())
        from downloader.finmind_integrity import audit_completed_batch
        from downloader.finmind_scheduling import protected_stock_opening

        if required_keys is None and not protected_stock_opening(_now()):
            audit_completed_batch(connection, root, getattr(scheduled_status, 'cold', None))
            reconcile_worker_corrections(connection, root, 'complement', _now(), max_receipts=8)
        correction_summary = apply_worker_corrections(connection, root, 'complement', _now())
        connection.commit()
        atomic_write_json(root / 'correction_status.json', {'observed_at_utc': _iso(_now()), **correction_summary})
        delegated = _sponsor_delegated(root, _now()) if account["tier"] in {"Sponsor", "SponsorPro"} else frozenset()
        admission = (capacity.initial_sample(timeout_seconds=29)
                     if finite_option_priority or finite_priority_request_id is not None else capacity.initial_sample())
        if (keep_prepared_on_priority_wait and required_keys is None
                and admission.get('state') not in {'admitted', 'not_enrolled'}):
            # Preparation has already populated the queue. Keep it open
            # across a transient in-flight physical probe and admit only the
            # actual fresh result, instead of redoing preparation next cycle.
            admission = _background_transient_capacity(capacity, admission) or admission
        if admission.get('state') not in {'admitted', 'not_enrolled'}:
            return _capacity_pause(root, admission)
        if keep_prepared_on_priority_wait and required_keys is None:
            # A full queue aggregate can outlive a physical-capacity sample.
            # Mark the old counters as carried and admit source work first.
            _carried_status(root, state='running', scope='background_pre_dispatch',
                            delegated=delegated)
        else:
            report_status(connection, root, state="running", delegated=delegated)
        last_status_at = time.monotonic()
        paused_priority_marker = None
        while not max_requests or completed < max_requests:
            now = _now()
            if finite_option_validate is not None:
                finite_option_validate()
            if finite_priority_request_id is not None:
                _validate_registered_finite_keys(connection, root, finite_priority_request_id, required_keys, now)
            previous_tier = account.get('tier')
            previous_quota = account.get('official_requests_per_hour')
            account = refresh_dispatch_account(account, token, root.parent, now)
            if account.get('official_requests_per_hour') != previous_quota:
                limiter.interval_seconds = pacing_interval(account)
            if required_keys is None and account.get('tier') != previous_tier:
                storage_objects.configure(connection, account, now)
                reconcile_queue_entitlement(connection, account)
                _populate(connection, root, today=now.astimezone(TAIPEI).date())
            delegated = _sponsor_delegated(root, now) if account["tier"] in {"Sponsor", "SponsorPro"} else frozenset()
            local = now.astimezone(TAIPEI)
            if shutil.disk_usage(root).free < MIN_FREE_BYTES:
                return report_status(connection, root, state="disk_guard", last=last, delegated=delegated)
            # A source request can take longer than the sample lifetime. For
            # bounded, explicitly requested work, await the new physical
            # probe in the same owner rather than tear down and reinitialize
            # its queue on a transient expired sample. Unknown or failed
            # capacity still returns disk_guard before any next dispatch.
            admission = (capacity.initial_sample(timeout_seconds=29)
                         if finite_option_priority or finite_priority_request_id is not None
                         else capacity.sample())
            if admission.get('state') not in {'admitted', 'not_enrolled'}:
                if keep_prepared_on_priority_wait and required_keys is None:
                    _carried_status(root, state='disk_guard', scope='background_capacity_wait',
                                    last=last, delegated=delegated)
                    refreshed = _background_transient_capacity(capacity, admission)
                    if refreshed is not None and refreshed.get('state') in {'admitted', 'not_enrolled'}:
                        # Re-run all calendar, reservation and capacity checks.
                        continue
                    if refreshed is not None:
                        admission = refreshed
                    if _capacity_probe_pending(admission):
                        # No source call is admitted. Keep the already seeded
                        # owner and pools while this *same* probe runs; starting
                        # a fresh cycle here repeats a long population scan and
                        # can expire every otherwise valid capacity sample.
                        continue
                else:
                    report_status(connection, root, state='disk_guard', last=last, delegated=delegated)
                return _capacity_pause(root, admission)
            if protected_stock_opening(now):
                return report_status(connection, root, state="protected_opening", last=last, delegated=delegated)
            reservation = incremental_reservation(root.parent, now)
            if required_keys is None and datasets is None:
                from downloader import finmind_product_query_verification as product_verification
                from downloader.provider_priority import finmind_reservation
                reservation = finmind_reservation(connection, reservation, now, delegated)
            elif finite_option_priority or finite_priority_request_id is not None:
                from downloader.finmind_product_query_verification import prioritize_source_checks
                # The per-dispatch validator above has already checked the
                # registered finite plan and these exact owner keys. Apply the
                # same dispatch-only yield as the normal priority lane: dated
                # releases, future reservations and quota remain protected.
                reservation = prioritize_source_checks(
                    connection, reservation, now, delegated, finite_query_ready=True)
                from downloader.finmind_product_query_verification import yield_explicitly_paused_owners
                from downloader.paused_provider_owners import explicitly_paused
                paused = explicitly_paused({'free', 'sponsor', 'complement'})
                reservation = yield_explicitly_paused_owners(reservation, now, paused)
                marker = (tuple(sorted(paused)), reservation.get('paused_owner_ready_yielded', 0),
                          reservation.get('reserve_requests'))
                if marker != paused_priority_marker:
                    print(json.dumps({'state': 'finite_priority_paused_owner_observation',
                                      'paused_owners': list(marker[0]), 'due_requests_yielded': marker[1],
                                      'reserved_requests': marker[2], 'owner_service_state_changed': False,
                                      'provider_calls_by_observation': 0}), flush=True)
                    paused_priority_marker = marker
            from downloader.finmind_pacing import work_conserving, live_priority_ready
            budget = backfill_budget(
                account, root.parent, fixed_incremental_requests=reservation['reserve_requests'],
                in_flight=0, now=now, prioritize_due=True, reservation_plan=reservation,
                priority_pacing_verified=work_conserving(limiter) and live_priority_ready(root.parent, now),
            )
            if budget.get('remaining', 1) <= 0:
                return report_status(connection, root, state='incremental_reserve', last=last, delegated=delegated)
            allow_requested = budget['allowed']
            if finite_option_priority and not allow_requested:
                from downloader.finmind_option_finite_priority import capacity_deferred_priority_allowed
                # Ordinary work is unable to pass its measured physical
                # preflight. Preserve its full quota reservation and task
                # state, but admit only the verified small finite request.
                allow_requested = capacity_deferred_priority_allowed(admission, budget, reservation)
            task = _next_task(connection, now, delegated=delegated,
                              incremental_only=not allow_requested, datasets=datasets, advance_cursor=True,
                              required_keys=required_keys,
                              source_verification_priority=reservation.get('source_verification_priority', False),
                              finite_query_priority=reservation.get('finite_query_priority', False))
            if (task is None and budget['allowed'] and required_keys is None
                    and _refill_current_history(connection, root, now, delegated=delegated, datasets=datasets)):
                task = _next_task(connection, now, delegated=delegated, datasets=datasets, advance_cursor=True)
            if task is None:
                if (keep_prepared_on_priority_wait and required_keys is None
                        and budget.get('priority_wait') and budget.get('schedule_verified')
                        and budget.get('remaining', 0) > budget.get('reserve', 0)):
                    # Another canonical lane owns the due release. Keep this
                    # drained owner's connection/status memo/pools alive while
                    # it yields, instead of repeating full seeding and receipt
                    # audits after every short cross-lane preemption. The same
                    # 1,200-call quantum and all next-dispatch checks remain.
                    connection.commit()
                    waiting = report_status(connection, root, state='incremental_reserve', last=last, delegated=delegated)
                    waiting_started = time.monotonic()
                    wait_for_next_cycle(root, waiting, 60, sources=supplemental.SOURCES.values(),
                        snapshot_hours=(0, 8, 14, 17),
                        wake_if=lambda: _next_task(connection, _now(), delegated=delegated,
                                                  incremental_only=True, datasets=datasets) is not None)
                    cycle_costs.exclude_elapsed(waiting_started)
                    last_status_at = time.monotonic()
                    continue
                first_history = (first_unfinished_dataset(connection, now, delegated=delegated, datasets=datasets)
                                 if required_keys is None else None)
                if first_history and connection.execute(
                        "SELECT 1 FROM tasks WHERE dataset=? AND state='failed' "
                        "AND next_attempt_at_utc>? LIMIT 1", (first_history, _iso(now))).fetchone():
                    return report_status(connection, root, state='waiting_history_retry', last=last, delegated=delegated)
                if budget['allowed'] and required_keys is None and datasets is None and any(
                    item.get('unseeded_partition_candidates', 0) for item in supplemental.frontier_status(connection, now).values()
                ):
                    # A holiday-only working set still has an older frontier.
                    # Seed the next bounded batch instead of sleeping an hour.
                    return report_status(connection, root, state='batch_complete', last=last, delegated=delegated)
                return report_status(connection, root,
                               state="current_queue" if budget["allowed"] else "incremental_reserve",
                               last=last, delegated=delegated)
            if (task.dataset=='USStockPriceMinute' and local_storage_turn is not None
                    and local_storage_turn(connection)):
                # Unrequested US minute history is below pending local source
                # conversion. No API claim/call has started. Re-select after
                # each bounded turn so newly requested/due work can preempt.
                continue
            if ((completed or not keep_prepared_on_priority_wait)
                    and time.monotonic() - last_status_at >= STATUS_INTERVAL_SECONDS):
                report_status(connection, root, state="running", active=task, last=last, delegated=delegated)
                last_status_at = time.monotonic()
            other_started = time.monotonic()
            dispatch_keys = required_keys
            if required_keys is None and datasets is None and product_verification.permits(
                    connection, (task.dataset, task.data_id, task.partition)):
                # The requested query is one exact source check. Parallel
                # history pools use their original reservation, so retain the
                # canonical serial handler rather than expanding the scope.
                dispatch_keys = ((task.dataset, task.data_id, task.partition),)
            parallel = object_pipeline.run_batch(
                connection, downloads, processors, root, task, account, budget, reservation, now, limiter, token,
                config=pipeline_config, max_calls=max_requests-completed if max_requests else pipeline_config['max_batch_requests'],
                delegated=delegated, datasets=datasets, required_keys=dispatch_keys,
                capacity_sampler=capacity,
                heartbeat=lambda active, result: report_status(connection, root, state='running', active=active,
                                                         last=result or last, delegated=delegated))
            if parallel is not None:
                completed += parallel['calls']
                last = parallel['last'] or last
                reconcile_worker_corrections(connection, root, 'complement', _now(), max_receipts=8)
                connection.commit()
                if parallel['state'] in {'disk_guard', 'protected_opening', 'rate_limited', 'invalid_token', 'ip_banned',
                                         'local_cpu_worker_interrupted'} | json_pipeline.LOCAL_PREFLIGHT_ERRORS:
                    cycle_costs.calibration_invalid = True
                    if parallel['state'] == 'disk_guard':
                        admission = _pipeline_capacity_recheck(root, capacity)
                        if admission.get('state') in {'admitted', 'not_enrolled'}:
                            continue  # Recheck the normal calendar, quota and queue before dispatch.
                        if keep_prepared_on_priority_wait and _capacity_probe_pending(admission):
                            continue
                        report_status(connection, root, state='disk_guard', last=last, delegated=delegated)
                        return _capacity_pause(root, admission)
                    return report_status(connection, root, state=parallel['state'], last=last, delegated=delegated)
                report_status(connection, root, state='running', last=last, delegated=delegated)
                last_status_at = time.monotonic()
                if parallel['state'] == 'incremental_reserve' and not parallel['calls']:
                    return report_status(connection, root, state='incremental_reserve', last=last, delegated=delegated)
                if local_storage_turn is not None and parallel['calls']:
                    local_storage_turn(connection)
                cycle_costs.exclude_elapsed(other_started)
                continue
            parallel_json = json_pipeline.run_batch(
                connection, json_downloads, json_sessions, root, task, account, budget, reservation, now, limiter, token,
                config=json_config, max_calls=max_requests-completed if max_requests else json_config['max_batch_requests'],
                delegated=delegated, datasets=datasets, required_keys=dispatch_keys,
                capacity_sampler=capacity,
                overlap_options=keep_prepared_on_priority_wait and required_keys is None and datasets is None,
                heartbeat=lambda active, result: report_status(connection, root, state='running', active=active,
                                                         last=result or last, delegated=delegated))
            if parallel_json is not None:
                if parallel_json['failed_tasks'] or parallel_json['accepted_requests'] != parallel_json['calls']:
                    cycle_costs.calibration_invalid = True
                completed += parallel_json['calls']
                last = parallel_json['last'] or last
                reconcile_worker_corrections(connection, root, 'complement', _now(), trigger_since=now)
                connection.commit()
                # run_batch stops issuing calls from a denied cohort and saves
                # its dataset-wide hold. Let the normal planner select another
                # entitled dataset, just as the sequential path does.
                if parallel_json['state'] in {'disk_guard', 'protected_opening', 'rate_limited', 'invalid_token', 'ip_banned'} | json_pipeline.LOCAL_PREFLIGHT_ERRORS:
                    if parallel_json['state'] == 'disk_guard':
                        cycle_costs.calibration_invalid = True
                        admission = _pipeline_capacity_recheck(root, capacity)
                        if admission.get('state') in {'admitted', 'not_enrolled'}:
                            continue  # Resume through the same owner and all normal admission checks.
                        if keep_prepared_on_priority_wait and _capacity_probe_pending(admission):
                            continue
                        report_status(connection, root, state='disk_guard', last=last, delegated=delegated)
                        return _capacity_pause(root, admission)
                    return report_status(connection, root, state=parallel_json['state'], last=last, delegated=delegated)
                if parallel_json['state'] == 'incremental_reserve' and not parallel_json['calls']:
                    return report_status(connection, root, state='incremental_reserve', last=last, delegated=delegated)
                if time.monotonic() - last_status_at >= STATUS_INTERVAL_SECONDS:
                    report_status(connection, root, state='running', last=last, delegated=delegated)
                    last_status_at = time.monotonic()
                if local_storage_turn is not None and parallel_json['calls']:
                    # run_batch has drained fetch/publication claims and the
                    # owner transaction is committed. Do not wait for all
                    # 9,600 requests in the outer preparation cycle to end.
                    local_storage_turn(connection)
                continue
            other_started = time.monotonic()
            bulk = None
            source_calls = int(task.kind != 'derived')
            from downloader.provider_priority import finmind_request_limiter
            from downloader.parquet_integrity import parquet_receipt_error
            request_limiter = finmind_request_limiter(connection, limiter, task, now)
            previous_master = (_snapshot_receipt(root, task.dataset)
                if task.kind == 'snapshot' and task.dataset not in LIVE_SNAPSHOT_ENDPOINTS else {})
            previous_master_valid = bool(previous_master and not parquet_receipt_error(root, previous_master))
            try:
                # Exact-key repair must not claim neighbouring year tasks or
                # expand its provider query into an unrelated history batch.
                bulk = (_claim_bulk_years(connection, task, now, allow_history=budget["allowed"])
                        if dispatch_keys is None else None)
                if bulk is not None:
                    from downloader.finmind_pacing import for_task
                    rows = _fetch_rows(session, for_task(request_limiter, task), root.parent, task.dataset, token, bulk.params(),
                                       max_response_bytes=BULK_MAX_RESPONSE_BYTES)
                    stored_rows = _store_bulk_years(connection, root, task, rows, _now(), local.date(), batch=bulk)
                    result_status = "complete" if stored_rows else "observed_empty"
                else:
                    history_metadata = None
                    if task.dataset == 'TaiwanStockTradingDailyReportSecIdAgg' and task.kind == 'derived':
                        rows, history_metadata = _derive_broker_aggregate(root, task)
                    elif task.dataset in storage_objects.active_datasets(connection) and not task.data_id:
                        rows, history_metadata = storage_objects.fetch(
                            session, request_limiter, root, task, token,
                            heartbeat=lambda: report_status(connection, root, state='running', active=task,
                                                      last=last, delegated=delegated))
                    else:
                        mode = option_transport(connection, root, task, mark_at=_now())
                        if mode:
                            rows, history_metadata, source_calls = fetch_option_turn(
                                session, request_limiter, root, task, token, today=local.date(),
                                mode=mode, capacity_sampler=capacity)
                            if rows is None:
                                completed += source_calls
                                last = {'dataset': task.dataset, 'data_id': task.data_id, 'partition': task.partition,
                                        'status': 'option_history_windows_in_progress', **history_metadata,
                                        'observed_at_utc': _iso(_now())}
                                report_status(connection, root, state='running', last=last, delegated=delegated)
                                continue
                        elif task.dataset in INCREMENTAL_HISTORY and task.kind == 'id_history':
                            context = correction_context(connection, task)
                            had_prior = bool(connection.execute('SELECT 1 FROM tasks WHERE dataset=? '
                                'AND data_id=? AND partition=? AND rows>0',
                                (task.dataset, task.data_id, task.partition)).fetchone())
                            rows, history_metadata = _request_independent(session, request_limiter, root, task, token,
                                today=local.date(), history_options={'correction': context,
                                    'force_full_history': retry_cohorts.full_probe_required(connection, task),
                                    'had_prior_rows': had_prior})
                            completed += history_metadata.get('request_count', 1) - 1
                        elif task.kind == 'derived':
                            rows = _derive_wide(root, connection, task)
                        else:
                            rows, history_metadata = _request_independent(session, request_limiter, root, task, token, today=local.date())
                    if not rows and ((task.kind == "year" and task.dataset in BULK_GLOBAL_HISTORY)
                                     or task.dataset in PRODUCT_HISTORY_STARTS):
                        previous = connection.execute(
                            "SELECT rows FROM tasks WHERE dataset=? AND data_id=? AND partition=?",
                            (task.dataset, task.data_id, task.partition),
                        ).fetchone()
                        if previous and previous[0] > 0:
                            raise SourceError("unexpected_empty_after_nonempty", retry_after=3600)
                    metadata = ({
                        "query_shape": "product_history_inclusive_date_range",
                        "data_id": task.data_id,
                        "request_start_date": PRODUCT_HISTORY_STARTS[task.dataset].isoformat(),
                        "request_end_date": local.date().isoformat(),
                        "request_end_inclusive": True, "request_count": 1,
                        "source_date_semantics": "expiry_date",
                        "historical_product_universe_verified_complete": False,
                    } if task.dataset in PRODUCT_HISTORY_STARTS else history_metadata)
                    if task.kind == "year" and task.dataset in BULK_GLOBAL_HISTORY:
                        _preflight_bulk_year_schemas(task.dataset, {task.partition: rows})
                    context = correction_context(connection, task)
                    receipt = _store(root, task, rows, _now(), request_metadata=metadata,
                                     **({'correction': context} if context else {}))
                    _save_result(connection, task, receipt, _now())
                    result_status = receipt["status"]
                    stored_rows = len(rows)
                last = {"dataset": task.dataset, "data_id": task.data_id,
                        "partition": "bulk_history" if bulk else task.partition,
                        "status": result_status, "rows": stored_rows,
                        "observed_at_utc": _iso(_now())}
                if bulk is not None:
                    last["request_batch"] = bulk.metadata()
                    last["request_batch"].update({"response_rows": len(rows), "stored_rows": stored_rows})
                if (task.kind == 'snapshot' and task.dataset in SNAPSHOTS
                        and task.dataset not in LIVE_SNAPSHOT_ENDPOINTS and rows and required_keys is None
                        and (not previous_master_valid or previous_master.get('sha256') != receipt.get('sha256'))):
                    _populate(connection, root, today=local.date())
                reconcile_worker_corrections(connection, root, 'complement', _now(), max_receipts=8)
                connection.commit()
            except SourceError as error:
                cycle_costs.calibration_invalid = True
                if bulk is not None:
                    _fail_bulk_years(connection, bulk, error, _now())
                else:
                    _save_failure(connection, task, error, _now())
                last = {"dataset": task.dataset, "data_id": task.data_id,
                        "partition": task.partition, "status": "failed", "error_code": error.code,
                        "observed_at_utc": _iso(_now())}
                if error.code in {"rate_limited", "invalid_token", "ip_banned"}:
                    return report_status(connection, root, state=error.code, last=last, delegated=delegated)
            except (OSError, ValueError, pa.ArrowException, CapacityDeferred) as exc:
                cycle_costs.calibration_invalid = True
                # Only allowlisted parser codes are persisted; arbitrary
                # exception text can contain credentials or source content.
                error = _publication_error(exc)
                if bulk is not None:
                    _fail_bulk_years(connection, bulk, error, _now())
                else:
                    _save_failure(connection, task, error, _now())
                last = {"dataset": task.dataset, "data_id": task.data_id,
                        "partition": task.partition, "status": "failed",
                        "error_code": error.code, "exception_type": type(exc).__name__,
                        "observed_at_utc": _iso(_now())}
            finally:
                if bulk is not None:
                    _release_bulk_years(connection, bulk)
                cycle_costs.exclude_elapsed(other_started)
            completed += source_calls
            if local_storage_turn is not None and task.kind!='derived' and completed and completed%256==0:
                connection.commit()
                local_storage_turn(connection)
            if time.monotonic() - last_status_at >= STATUS_INTERVAL_SECONDS:
                report_status(connection, root, state="running", last=last, delegated=delegated)
                last_status_at = time.monotonic()
        return report_status(connection, root, state="batch_complete", last=last, delegated=delegated)


def _retry_blocked(root: Path, datasets: tuple[str, ...] | None = None) -> int:
    """Explicit operator action after fixing credentials or request parameters."""
    if datasets is not None and (not datasets or any(dataset not in ALL_DATASETS for dataset in datasets)):
        raise ValueError("retry_blocked_requires_registered_datasets")
    with closing(_db(root / "queue.sqlite3")) as connection, connection:
        scope = " AND dataset IN (" + ",".join("?" for _ in datasets) + ")" if datasets is not None else ""
        cursor = connection.execute(
            "UPDATE tasks SET state='pending', next_attempt_at_utc=NULL, error_code=NULL "
            "WHERE state IN ('not_entitled','invalid_request') AND kind!='year'" + scope,
            datasets or (),
        )
        connection.commit()
        return cursor.rowcount


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data_finmind/complement"))
    parser.add_argument("--max-requests", type=int, default=None,
                        help="Cycle quantum; default from finmind_json_pipeline.json, 0 means unlimited")
    parser.add_argument("--dataset", action="append", choices=sorted(ALL_DATASETS),
                        help="Dispatch only this existing dataset; repeat to select more than one")
    parser.add_argument("--task-key", nargs=3, action="append",
                        metavar=("DATASET", "DATA_ID", "PARTITION"),
                        help="Dispatch only these existing finite keys under the worker lock; repeat up to 64 times")
    parser.add_argument('--option-finite-priority-verification', type=Path,
                        help='Pinned option product verification for finite priority capacity admission')
    parser.add_argument('--option-finite-priority-plan', type=Path,
                        help='Registered active FinMind priority plan for the same product checks')
    parser.add_argument('--finite-priority-request-id',
                        help='Registered priority request for these exact task keys; normal capacity rules apply')
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--retry-blocked", action="store_true",
                        help="after correcting token/parameters, explicitly requeue blocked per-ID tasks")
    parser.add_argument('--reopen-exhausted', action='store_true',
                        help='Explicitly reopen exhausted tasks in --dataset scopes, then exit without any API call')
    parser.add_argument('--refill-frontier-only', choices=sorted(supplemental.SOURCES),
                        help='Advance one existing canonical source frontier without dispatch or API calls')
    args = parser.parse_args(argv)
    if args.refill_frontier_only and (args.dataset or args.task_key or args.loop or args.retry_blocked
                                      or args.reopen_exhausted or args.max_requests is not None
                                      or args.option_finite_priority_verification or args.option_finite_priority_plan
                                      or args.finite_priority_request_id):
        parser.error('--refill-frontier-only cannot be combined with dispatch or retry options')
    if args.max_requests is None:
        args.max_requests = json_pipeline.settings()['max_requests_per_cycle']
    if args.max_requests < 0:
        parser.error("--max-requests must be nonnegative")
    if args.reopen_exhausted and (not args.dataset or args.loop or args.task_key or args.retry_blocked):
        parser.error('--reopen-exhausted requires --dataset and cannot combine with --loop/--task-key/--retry-blocked')
    required_keys = tuple(dict.fromkeys(tuple(key) for key in args.task_key)) if args.task_key else None
    if required_keys is not None:
        if len(required_keys) > 64 or any(key[0] not in ALL_DATASETS for key in required_keys):
            parser.error("--task-key requires 1 to 64 keys from registered datasets")
        if args.loop or args.retry_blocked or args.dataset:
            parser.error("--task-key is a finite run and cannot be combined with --loop, --retry-blocked or --dataset")
    finite_option_priority = bool(args.option_finite_priority_verification or args.option_finite_priority_plan)
    if finite_option_priority and (not args.option_finite_priority_verification or not args.option_finite_priority_plan
                                   or not required_keys or args.loop or args.retry_blocked or args.reopen_exhausted):
        parser.error('finite option capacity requires both plans and explicit finite task keys')
    if args.finite_priority_request_id is not None and (
            finite_option_priority or not required_keys or args.loop or args.retry_blocked or args.reopen_exhausted
            or not 0 < args.max_requests <= len(required_keys)):
        parser.error('registered finite priority requires bounded explicit task keys and normal capacity')
    root = args.root.resolve()
    # Only this dedicated CLI owns these pools. Object CPU workers retain
    # their separately configured pools; raw source semantics do not change.
    object_pipeline.initialize_cpu(1)
    if (args.reopen_exhausted or args.refill_frontier_only) and not (root / 'queue.sqlite3').is_file():
        parser.error('queue-only operations require an existing owner queue')
    root.mkdir(parents=True, exist_ok=True)
    with (root / "worker.lock").open("a+") as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("FinMind complement worker already running", file=sys.stderr)
            return 2
        old_term_handler = None
        scheduled_status = None
        try:
            if threading.current_thread() is threading.main_thread():
                old_term_handler = signal.signal(signal.SIGTERM, _interrupt_on_sigterm)
            if args.refill_frontier_only:
                with closing(_db(root / 'queue.sqlite3')) as connection, connection:
                    if not connection.execute(
                            "SELECT 1 FROM sqlite_master WHERE name='finmind_source_frontiers'").fetchone() or not connection.execute(
                            'SELECT 1 FROM finmind_source_frontiers WHERE dataset=? LIMIT 1',
                            (args.refill_frontier_only,)).fetchone():
                        raise ValueError('refill requires an existing canonical source frontier')
                    inserted = supplemental.refill_history(connection, args.refill_frontier_only, _now())
                print(json.dumps({'state': 'frontier_refilled', 'dataset': args.refill_frontier_only,
                                  'inserted_tasks': inserted, 'provider_calls': 0}, ensure_ascii=False), flush=True)
                return 0
            if args.reopen_exhausted:
                with closing(_db(root / 'queue.sqlite3')) as connection, connection:
                    changed = retry_policy.reopen(connection, tuple(args.dataset), _now())
                    retry_cohorts.reconcile(connection, _now())
                print(json.dumps({'reopened_exhausted_tasks': changed, 'provider_calls': 0}), flush=True)
                return 0
            if args.retry_blocked:
                print(json.dumps({"requeued_blocked_tasks": _retry_blocked(
                    root, tuple(args.dataset) if args.dataset is not None else None)}), flush=True)
            if finite_option_priority:
                from downloader.finmind_option_finite_priority import capacity_probe, validate_owner_request
                verification = args.option_finite_priority_verification.absolute()
                priority = args.option_finite_priority_plan.absolute()
                validate_owner_request(root, verification, priority, required_keys, args.max_requests)
                capacity = AcquisitionCapacitySampler(
                    root, probe=lambda path: capacity_probe(path, verification, priority, required_keys, args.max_requests))
                finite_option_validate = lambda: validate_owner_request(
                    root, verification, priority, required_keys, args.max_requests)
            else:
                capacity = AcquisitionCapacitySampler(root) if args.loop or args.finite_priority_request_id else None
                finite_option_validate = None
            if args.loop and required_keys is None and args.dataset is None:
                from stockagent.data_sync import workspace_identity_session
                workspace_identity_session.enable_stream()
                scheduled_status = _ScheduledStatus(root)

            def history_storage_turn(connection=None):
                from downloader.finmind_working_storage import background_turn
                from downloader.finmind_runtime import mark_running
                try:
                    mark_running(root)
                    migration = background_turn(root,handle.fileno(),connection=connection)
                except (OSError,ValueError,RuntimeError,sqlite3.Error,pa.ArrowException) as error:
                    # This optional local maintenance must not stop source
                    # acquisition. Preserve the exact old key for its retry.
                    print(json.dumps({'event':'local_storage_between_history_batches_deferred',
                        'provider_calls':0,'error_type':type(error).__name__}),flush=True)
                    return False
                finally:
                    mark_running(root)
                if migration['migrated'] or migration['issues']:
                    print(json.dumps({'event':'local_storage_between_history_batches',
                        'provider_calls':0,'migrated':len(migration['migrated']),
                        'issues':len(migration['issues']),
                        'remaining_candidates':migration['remaining_candidates'],
                        'yielded_to_priority':migration['yielded_to_priority']}),flush=True)
                return bool(not migration.get('deferred') and (migration.get('yielded_during_table') or migration['migrated'] or
                    migration['examined'] and migration['remaining_candidates']))

            while True:
                from downloader.finmind_runtime import mark_running
                mark_running(root)
                try:
                    result = run_once(root, max_requests=args.max_requests,
                                      datasets=tuple(args.dataset) if args.dataset is not None else None,
                                      required_keys=required_keys,
                                      **({'keep_prepared_on_priority_wait': True, 'capacity_sampler': capacity,
                                          **({'local_storage_turn':history_storage_turn, 'scheduled_status': scheduled_status}
                                             if required_keys is None and args.dataset is None else {})}
                                         if args.loop else {'capacity_sampler': capacity, 'finite_option_priority': True,
                                                            'finite_option_validate': finite_option_validate}
                                         if finite_option_priority else {'capacity_sampler': capacity,
                                            'finite_priority_request_id': args.finite_priority_request_id}
                                         if args.finite_priority_request_id else {}))
                except sqlite3.OperationalError as error:
                    if not args.loop or not retryable_queue_error(error):
                        raise
                    # The connection context rolls back; the next ordinary
                    # cycle recovers claims/receipts under the same owner lock.
                    # Do not replace acquisition status with invented success.
                    result = {'state': 'queue_busy', 'error_code': 'sqlite_busy'}
                print(json.dumps({"state": result["state"], "last_task": result.get("last_task")},
                                 ensure_ascii=False), flush=True)
                if not args.loop:
                    return 0
                if (result['state']=='batch_complete' and required_keys is None
                        and args.dataset is None):
                    # Continuous history must not starve local conversion.
                    # This is the same account owner, between drained batches;
                    # priority is checked before every small atomic table.
                    history_storage_turn()
                local_migration = None
                if result['state'] in {'current_queue','rate_limited','incremental_reserve','waiting_history_retry','disk_guard'}:
                    def local_migration(seconds):
                        from downloader.finmind_working_storage import migrate_local,capacity_wait_turn
                        try:
                            migration = (capacity_wait_turn(root,handle.fileno(),seconds=seconds)
                                if result['state']=='disk_guard' else
                                migrate_local(root,handle.fileno(),limit=256,seconds=seconds))
                        except (OSError,ValueError,RuntimeError,sqlite3.Error,pa.ArrowException) as error:
                            print(json.dumps({'event':'local_storage_idle_turn_deferred',
                                'provider_calls':0,'error_type':type(error).__name__}),flush=True)
                            return False
                        if migration['migrated'] or migration['issues']:
                            print(json.dumps({'event':'local_storage_migration','provider_calls':0,
                                'migrated':len(migration['migrated']),'issues':len(migration['issues']),
                                'remaining_candidates':migration['remaining_candidates']},sort_keys=True),flush=True)
                        return bool(migration['examined'] and not migration.get('deferred'))
                delay = (3600 if result["state"] == "current_queue"
                         else 60 if result["state"] == "disk_guard"
                         else 1800 if result["state"] == "ip_banned"
                         else 300 if result["state"] in {"account_unverified", "invalid_token"}
                         else 600 if result["state"] in {"rate_limited", "protected_opening", "not_entitled"}
                         else 60 if result["state"] in {"incremental_reserve", "waiting_history_retry"}
                         else 0 if result['state'] == 'batch_complete' and result.get('next_task') else 5)
                admission = result.get('capacity_admission') or {}
                if (result['state'] == 'disk_guard' and admission.get('probe_inflight') is True
                        and admission.get('reason') in {
                            'capacity_sample_pending', 'capacity_sample_expired',
                            'physical_backing_headroom_unconfirmed', 'capacity_probe_failed',
                        }):
                    # Wait on the *same* in-flight probe without reopening the
                    # queue or spending a provider request. A failed/low-space
                    # result remains deferred; no old sample grants admission.
                    refreshed = _background_transient_capacity(capacity, admission)
                    assert refreshed is not None
                    delay = (0 if refreshed.get('state') in {'admitted', 'not_enrolled'}
                             else capacity_retry_delay_seconds(refreshed))
                if scheduled_status is not None and delay >= 60:
                    workspace_identity_session.close()
                wait_for_next_cycle(root, result, delay,
                                    sources=supplemental.SOURCES.values(), snapshot_hours=(0, 8, 14, 17),
                                    idle_work=local_migration)
        except KeyboardInterrupt:
            return 130
        finally:
            if scheduled_status is not None:
                scheduled_status.close()
                workspace_identity_session.disable()
            if old_term_handler is not None:
                signal.signal(signal.SIGTERM, old_term_handler)
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


if __name__ == "__main__":
    raise SystemExit(main())
