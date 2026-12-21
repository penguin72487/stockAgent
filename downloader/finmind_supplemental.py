"""Sponsor per-ID sources, using the existing Complement queue and quota.

Large day/month histories have a compact persisted frontier. Only a bounded
working set is materialized; the frontier is NOT a completed coverage claim.
SponsorPro object storage is deliberately not used with a Sponsor credential.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
import hashlib
import json
import sqlite3
from typing import Any


CATALOG_URL = "https://finmind.github.io/llms-full.txt"
API_BASE = "https://api.finmindtrade.com/api/v4/"
CONTRACT_VERSION = 9  # Source query/receipt semantics; scheduling must not invalidate downloaded data.
RELEASE_SCHEDULING_VERSION = 11  # Apply the verified cash closure to bulk latest heads as well.
WORKING_SET = 128
MAX_FRONTIER_VISITS = WORKING_SET * 32
MARKET_HISTORY_DATASETS = frozenset({'TaiwanStockConvertibleBondMonthlyAnalysis'})
MARKET_HISTORY_PROOF = 'artifacts/data_quality/finmind_call_efficiency_2026-09-30/range_acceptance.json'
MARKET_DAY_DATASETS = frozenset({'TaiwanFuturesSpreadTick', 'TaiwanStockDayTradingBorrowingFeeRate'})
MARKET_DAY_PROOF = 'artifacts/data_quality/finmind_tick_efficiency_2026-10-03/market_tick_probe.json'
# These whole-market day endpoints use the same empty-identifier task shape.
OBJECT_FIRST = {
    'TaiwanStockKBar': date(2019, 1, 2),
    'TaiwanFuturesKBar': date(2011, 1, 3),
    'TaiwanStockTradingDailyReport': date(2021, 6, 30),
    'TaiwanStockWarrantTradingDailyReport': date(2023, 6, 21),
    'TaiwanStockPriceTick': date(2018, 12, 7),
    'TaiwanFuturesTick': date(2011, 1, 3),
    'TaiwanOptionTick': date(2011, 1, 3),
}


@dataclass(frozen=True)
class Source:
    universe: str
    first: date
    grain: str
    priority: int
    release_hour: int
    endpoint: str = "data"
    identity_field: str = "stock_id"
    release_minute: int = 0
    publication_day_lag: int = 0
    release_priority: int = 0


SOURCES = {
    "TaiwanFuturesSpreadTrading": Source("futures", date(2007, 10, 8), "history", 2, 17, identity_field="futures_id"),
    # Dated probes prove end_date is silently ignored, despite the catalog.
    # One day still covers every symbol. 18:00 is only our polling policy.
    "TaiwanStockDayTradingBorrowingFeeRate": Source("market", date(2015, 6, 1), "day", 2, 18),
    "TaiwanStockBrokerDailyConcentration": Source("stocks", date(2021, 6, 30), "history", 2, 21),
    # Optional data_id filters this table; omitting it returns every bond over
    # the full date range. Verified against the per-ID response and end date.
    "TaiwanStockConvertibleBondMonthlyAnalysis": Source("market", date(2026, 5, 1), "history", 0, 18, identity_field="cb_id"),
    "TaiwanAssetSwapFixedIncomeDaily": Source("bonds", date(2011, 5, 3), "history", 2, 0),
    "TaiwanAssetSwapOptionDaily": Source("bonds", date(2011, 5, 3), "history", 2, 0),
    "TaiwanStockTradingDailyReportSecIdAgg": Source("stocks", date(2021, 6, 30), "derived", 7, 21,
                                                                 "taiwan_stock_trading_daily_report_secid_agg"),
    "TaiwanStockKBar": Source("stocks", date(2019, 1, 1), "day", 8, 15, release_minute=50),
    "TaiwanFuturesKBar": Source("futures", date(2011, 1, 3), "day", 8, 16, identity_field="futures_id", release_minute=30),
    "TaiwanStockTradingDailyReport": Source("stocks", date(2021, 6, 30), "day", 8, 21,
                                                      "taiwan_stock_trading_daily_report"),
    # A broker request covers all warrants that day without requiring a current
    # warrant-only universe (which omits expired warrants). Preserve broker grain.
    "TaiwanStockWarrantTradingDailyReport": Source("brokers", date(2023, 6, 21), "day", 8, 23,
                                                             endpoint="taiwan_stock_warrant_trading_daily_report",
                                                             identity_field="securities_trader_id"),
    # Taipei midnight still falls inside the US core cash session. Request the
    # preceding US/UTC date at the existing 08:00 Taipei release, not at 00:00.
    "USStockPriceMinute": Source("us", date(2021, 4, 28), "day", 8, 8,
                                 publication_day_lag=1, release_priority=8),
    "TaiwanStockPriceTick": Source("stocks", date(2018, 12, 7), "day", 10, 15, release_minute=30),
    # Physical-date tick files include 15:00-24:00 trades, unlike daily
    # trading-day bars. The 06:00 release is therefore for the preceding date.
    "TaiwanFuturesTick": Source("futures", date(2011, 1, 3), "day", 10, 6, identity_field="futures_id",
                                publication_day_lag=1),
    "TaiwanOptionTick": Source("options", date(2011, 1, 3), "day", 10, 6, identity_field="option_id",
                               publication_day_lag=1),
    # Sponsor /data accepts all products for this sparse tick table (unlike
    # ordinary futures/option tick). Exact per-ID parity, including duplicates,
    # is checked in the linked live probe; never filter to today's master IDs.
    "TaiwanFuturesSpreadTick": Source("market", date(2026, 4, 27), "day", 10, 17, identity_field="futures_id"),
}


def history_floor(dataset: str, identifier: str) -> date:
    return date(2005, 1, 3) if dataset == 'TaiwanStockKBar' and identifier == 'TAIEX' else SOURCES[dataset].first


def _month_next(day: date) -> date:
    return date(day.year + (day.month == 12), day.month % 12 + 1, 1)


def _eligible_anchor(source: Source, now: datetime) -> date:
    from downloader.finmind_scheduling import TAIPEI
    local = now.astimezone(TAIPEI)
    eligible = local.date() - timedelta(days=source.publication_day_lag + int((local.hour, local.minute) <
                                                (source.release_hour, source.release_minute)))
    if source.release_hour == 0:
        eligible = local.date() - timedelta(days=1)
    return eligible.replace(day=1) if source.grain == 'month' else eligible


def covered_range(source: Source, partition: str, today: date, *, first_date: date | None = None) -> tuple[date, date]:
    floor = first_date if first_date is not None else source.first
    if source.grain == "history":
        return floor, today
    first = date.fromisoformat(partition)
    return (max(floor, first), min(today, _month_next(first) - timedelta(days=1))
            if source.grain == "month" else first)


def request_contract(dataset: str, identifier: str, partition: str, today: date) -> tuple[str, dict, dict]:
    source = SOURCES[dataset]
    if source.grain == 'derived':
        raise ValueError('broker_aggregate_is_derived_from_verified_daily_report_not_requested_per_pair')
    start, end = covered_range(source, partition, today, first_date=history_floor(dataset, identifier))
    if end < start:
        raise ValueError('supplemental_partition_before_identity_history_floor')
    if source.universe == 'market' and identifier:
        raise ValueError('market_history_requires_empty_identifier')
    params = ({} if source.universe == 'market' else
              {"securities_trader_id" if source.universe == 'brokers' else "data_id": identifier})
    if source.endpoint == "data":
        params["dataset"] = dataset
    params["date" if source.endpoint in {"taiwan_stock_trading_daily_report", "taiwan_stock_warrant_trading_daily_report"}
           else "start_date"] = start.isoformat()
    if source.grain != "day":
        params["end_date"] = end.isoformat()
    metadata = {
        "supplemental_contract_version": CONTRACT_VERSION, "documentation_url": CATALOG_URL,
        "endpoint": source.endpoint, "query_shape": f"per_{source.universe}_{source.grain}",
        "request_start_date": start.isoformat(), "request_end_date": end.isoformat(),
        "request_end_inclusive": True, "request_count": 1, "data_id": identifier,
        "universe_verified_complete": False, "historical_point_in_time": False,
        "volume_policy": "native_provider_units_preserved_not_assumed_shares",
    }
    if source.universe == 'market':
        metadata.update(query_shape='whole_market_day' if source.grain == 'day' else 'whole_market_inclusive_date_range',
                        query_contract_evidence=(
                            'artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/borrowing-fee-range-acceptance.json'
                            if dataset == 'TaiwanStockDayTradingBorrowingFeeRate' else
                            MARKET_DAY_PROOF if source.grain == 'day' else MARKET_HISTORY_PROOF),
                        identifier_filter=None, universe_basis='all_ids_returned_by_provider_not_master_filtered')
    return API_BASE + source.endpoint, params, metadata


def validate_response(dataset: str, identifier: str, partition: str, today: date, rows: list[dict]) -> None:
    source = SOURCES[dataset]
    start, end = covered_range(source, partition, today, first_date=history_floor(dataset, identifier))
    if end < start:
        raise ValueError('supplemental_partition_before_identity_history_floor')
    for row in rows:
        stamp = str(row.get("date", ""))
        try:
            day = date.fromisoformat(stamp[:10])
        except ValueError:
            raise ValueError("supplemental_invalid_date") from None
        if not start <= day <= end:
            raise ValueError("supplemental_response_outside_range")
        actual_id = row.get(source.identity_field)
        if source.universe == 'market':
            if identifier or not isinstance(actual_id, str) or not actual_id.strip():
                raise ValueError('supplemental_missing_market_identity')
        elif str(actual_id or "") != identifier:
            raise ValueError("supplemental_wrong_data_id")


def _migrate_market_history(connection: sqlite3.Connection, now: datetime) -> None:
    """Keep exact old queue evidence; a superseded shape is not downloaded.

    This runs inside the existing worker lock/transaction. A rollback restores
    every old task; no raw receipt/Parquet is overwritten or removed.
    """
    connection.execute('CREATE TABLE IF NOT EXISTS finmind_query_shape_migrations ('
                       'version INTEGER,dataset TEXT,data_id TEXT,partition TEXT,prior_task_json TEXT,'
                       'changed_at_utc TEXT,PRIMARY KEY(version,dataset,data_id,partition))')
    for dataset in (MARKET_HISTORY_DATASETS | MARKET_DAY_DATASETS) & SOURCES.keys():
        cursor = connection.execute("SELECT * FROM tasks WHERE dataset=? AND data_id!='' "
                                    "AND state!='deprecated_query_shape'", (dataset,))
        columns = [item[0] for item in cursor.description]
        for row in cursor.fetchall():
            prior = dict(zip(columns, row))
            connection.execute('INSERT OR IGNORE INTO finmind_query_shape_migrations VALUES (?,?,?,?,?,?)',
                (CONTRACT_VERSION, dataset, prior['data_id'], prior['partition'],
                 json.dumps(prior, sort_keys=True), now.isoformat()))
        connection.execute("UPDATE tasks SET state='deprecated_query_shape',next_attempt_at_utc=NULL "
                           "WHERE dataset=? AND data_id!='' AND state!='deprecated_query_shape'", (dataset,))
    dataset = 'TaiwanStockDayTradingBorrowingFeeRate'
    if dataset in SOURCES and SOURCES[dataset].grain == 'day':
        cursor = connection.execute("SELECT * FROM tasks WHERE dataset=? AND partition='history' "
                                    "AND state!='deprecated_query_shape'", (dataset,))
        names = [item[0] for item in cursor.description]
        previous = [dict(zip(names, row)) for row in cursor.fetchall()]
        for row in previous:
            connection.execute('INSERT OR IGNORE INTO finmind_query_shape_migrations VALUES (?,?,?,?,?,?)',
                (CONTRACT_VERSION, dataset, row['data_id'], row['partition'],
                 json.dumps(row, sort_keys=True), now.isoformat()))
        if previous:
            connection.execute("UPDATE tasks SET state='deprecated_query_shape',next_attempt_at_utc=NULL "
                               "WHERE dataset=? AND partition='history'", (dataset,))
            # Same identifiers, different query grain: the former history
            # fingerprint has no day frontier. Only this scope is re-seeded.
            connection.execute('DELETE FROM finmind_frontier_universes WHERE dataset=?', (dataset,))


def _early_empty_partitions(connection: sqlite3.Connection, dataset: str, anchor: str):
    """Seek the small date suffix per ID through the native queue primary key."""
    return connection.execute(
        "WITH RECURSIVE symbols(data_id) AS ("
        "SELECT min(data_id) FROM tasks WHERE dataset=? UNION ALL "
        "SELECT (SELECT min(data_id) FROM tasks WHERE dataset=? AND data_id>symbols.data_id) "
        "FROM symbols WHERE data_id IS NOT NULL) "
        "SELECT t.data_id,t.partition FROM symbols CROSS JOIN tasks t "
        "ON t.dataset=? AND t.data_id=symbols.data_id AND t.partition>? "
        "WHERE t.rows=0 AND t.state IN ('pending','failed','observed_empty')",
        (dataset, dataset, dataset, anchor))


def seed(connection: sqlite3.Connection, universes: dict[str, list[str]], now: datetime,
         *, day_decision=None, official_sessions=None, additional_calendars=None,
         include_status: bool = True) -> dict[str, dict]:
    """Bound queue growth; resume even when a process stops after a batch.

    Each identity has an older-history cursor and a newer-data cursor. The
    latter can catch up every intervening day after downtime, not just today.
    Cash-session exclusions are intentionally not guessed from weekdays here;
    historical/overnight instruments need their source-specific calendars.
    """
    connection.execute("CREATE TABLE IF NOT EXISTS finmind_source_frontiers ("
                       "dataset TEXT,data_id TEXT,older_than TEXT,newer_than TEXT,"
                       "PRIMARY KEY(dataset,data_id))")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_finmind_frontier_older "
                       "ON finmind_source_frontiers(dataset,older_than DESC,data_id)")
    connection.execute("CREATE INDEX IF NOT EXISTS idx_finmind_frontier_newer "
                       "ON finmind_source_frontiers(dataset,newer_than,data_id)")
    connection.execute("CREATE TABLE IF NOT EXISTS finmind_frontier_universes "
                       "(dataset TEXT PRIMARY KEY,fingerprint TEXT)")
    _migrate_market_history(connection, now)
    from downloader.finmind_history_calendar import reconcile_closures
    from downloader.finmind_storage_objects import effective_sources, limit_benchmark_frontier
    sources = effective_sources(connection, SOURCES)
    closures = reconcile_closures(connection, sources, official_sessions, now, day_decision=day_decision,
                                   additional_calendars=additional_calendars)
    connection.execute('CREATE TABLE IF NOT EXISTS finmind_latest_release_heads ('
        'dataset TEXT PRIMARY KEY,partition TEXT,universe_fingerprint TEXT,contract_version INTEGER)')
    # Previous code queued today's 06:00 tick file before that physical day
    # ended. Keep the existing empty receipt, but correct its next check rather
    # than silently cooling an unpublished file for 90 days.
    from downloader.finmind_scheduling import TAIPEI
    for dataset, source in sources.items():
        if not source.publication_day_lag:
            continue
        anchor = _eligible_anchor(source, now).isoformat()
        for identifier, partition in _early_empty_partitions(connection, dataset, anchor):
            publication = datetime.combine(date.fromisoformat(partition) + timedelta(days=source.publication_day_lag),
                                           datetime.min.time(), TAIPEI).replace(hour=source.release_hour,
                                                                               minute=source.release_minute)
            due = publication.astimezone(UTC).isoformat()
            connection.execute('UPDATE tasks SET next_attempt_at_utc=? WHERE dataset=? AND data_id=? AND partition=? '
                               'AND next_attempt_at_utc IS NOT ?', (due, dataset, identifier, partition, due))
        if source.universe == 'us':
            # Retain an early intraday observation, but do not seal the session
            # for 90 days. The old US anchor advanced at Taipei midnight while
            # the corresponding US cash session was still trading.
            for identifier, partition in unfinalized_us_observations(connection, dataset, source):
                publication = datetime.combine(date.fromisoformat(partition) + timedelta(days=1),
                                               datetime.min.time(), TAIPEI).replace(hour=source.release_hour,
                                                                                   minute=source.release_minute)
                connection.execute("UPDATE tasks SET state='pending',next_attempt_at_utc=?,"
                                   "error_code='unfinalized_us_session_recheck' "
                                   'WHERE dataset=? AND data_id=? AND partition=?',
                                   (publication.astimezone(UTC).isoformat(), dataset, identifier, partition))
    for dataset, source in sources.items():
        if source.grain == 'derived':
            continue
        ids = [''] if source.universe == 'market' else sorted(set(universes.get(source.universe, [])))
        if dataset == 'TaiwanStockKBar' and ids:
            ids = sorted(set(ids) | {'TAIEX'})
        if not ids:
            continue
        anchor = _eligible_anchor(source, now)
        floor = source.first.replace(day=1) if source.grain == "month" else source.first
        if anchor < floor:
            continue
        fingerprint = hashlib.sha256(json.dumps(ids).encode()).hexdigest()
        previous = connection.execute("SELECT fingerprint FROM finmind_frontier_universes WHERE dataset=?",
                                      (dataset,)).fetchone()
        if previous != (fingerprint,):
            if source.grain == "history":
                connection.executemany("INSERT OR IGNORE INTO tasks(dataset,data_id,partition,kind,priority,state) "
                                       "VALUES (?,?,'history','id_history',?,'pending')",
                                       [(dataset, identifier, source.priority) for identifier in ids])
            else:
                connection.executemany("INSERT OR IGNORE INTO finmind_source_frontiers VALUES (?,?,?,?)",
                                       [(dataset, identifier, anchor.isoformat(), anchor.isoformat()) for identifier in ids])
            connection.execute("INSERT OR REPLACE INTO finmind_frontier_universes VALUES (?,?)", (dataset, fingerprint))
        latest_released_day = closures.advance(dataset, anchor, direction=-1)
        if source.grain == 'day' and latest_released_day >= floor:
            marker = (latest_released_day.isoformat(),fingerprint,RELEASE_SCHEDULING_VERSION)
            head = connection.execute('SELECT partition,universe_fingerprint,contract_version '
                                     'FROM finmind_latest_release_heads WHERE dataset=?', (dataset,)).fetchone()
            if head != marker:
                if source.release_priority:
                    # Adopt the explicit US-last policy once per source head.
                    # Preserve running claims, receipts and retry clocks; an
                    # exact finite query still preempts through its own intent.
                    connection.execute('UPDATE tasks SET priority=? WHERE dataset=? '
                        "AND priority=0 AND state!='inflight'", (source.release_priority,dataset))
                # Retained frontiers can contain superseded symbol aliases.
                # Latest work follows this exact observed universe; historical
                # frontiers/receipts remain intact. A TEMP PK avoids an
                # unbounded SQL IN parameter list or a Python task product.
                connection.execute('CREATE TEMP TABLE IF NOT EXISTS finmind_latest_ids '
                                   '(data_id TEXT PRIMARY KEY)')
                connection.execute('DELETE FROM finmind_latest_ids')
                connection.executemany('INSERT INTO finmind_latest_ids VALUES (?)', ((identifier,) for identifier in ids))
                if head is not None and head[0] != marker[0]:
                    # A missed older release remains queued for continuity,
                    # while today's head owns the highest-priority lane.
                    connection.execute('UPDATE tasks SET priority=? WHERE dataset=? AND partition=? '
                        "AND priority=0 AND state IN ('pending','failed')",
                        (source.priority, dataset, head[0]))
                # At most ONE released date x the known, already registered
                # universe. Do not expand all historical ID/day pairs or move
                # either continuity cursor past an unqueried intervening day.
                state = _initial_partition_state(dataset, latest_released_day, source, day_decision)
                connection.execute('INSERT OR IGNORE INTO tasks '
                    '(dataset,data_id,partition,kind,priority,state) '
                    "SELECT dataset,data_id,?,'id_day',?,? FROM finmind_source_frontiers "
                    'WHERE dataset=? AND data_id IN (SELECT data_id FROM finmind_latest_ids)',
                    (latest_released_day.isoformat(),source.release_priority,state,dataset))
                if state == 'non_session':
                    connection.execute("UPDATE tasks SET state='non_session' WHERE dataset=? AND partition=? "
                                       "AND state='pending' AND receipt_path IS NULL "
                                       "AND data_id IN (SELECT data_id FROM finmind_latest_ids)",
                                       (dataset, latest_released_day.isoformat()))
                connection.execute('UPDATE tasks SET priority=? WHERE dataset=? AND partition=? '
                    "AND state IN ('pending','failed') AND data_id IN (SELECT data_id FROM finmind_latest_ids)",
                    (source.release_priority,dataset,latest_released_day.isoformat()))
                connection.execute('INSERT OR REPLACE INTO finmind_latest_release_heads VALUES (?,?,?,?)',
                                   (dataset, *marker))
        reconcile_empty_publication(connection, dataset, now, closures=closures)
        if dataset == 'TaiwanStockKBar' and source.endpoint == 'storage_objects':
            limit_benchmark_frontier(connection)
        if source.grain == "history":
            continue
        _refill_source(connection, dataset, source, anchor, closures, day_decision=day_decision)
    connection.commit()
    # The worker publishes the same complete frontier immediately afterwards.
    # Do not aggregate all identifiers/tasks twice when the caller discards it.
    # Independent audit callers keep the existing complete return by default.
    return frontier_status(connection, now) if include_status else {}


def publication_recheck(dataset: str, identifier: str, partition: str, now: datetime,
                        *, latest_nonempty: str | None, last_attempt: datetime | None = None) -> str | None:
    """An empty latest whole-market day is not proof publication has finished.

    Never multiply this watch by every stock ID. Older checked-empty days
    below a nonempty source watermark retain the existing history policy.
    Dates are provider observation dates, not assumed publication timestamps.
    """
    from downloader.finmind_scheduling import TAIPEI
    source = SOURCES.get(dataset)
    if identifier or source is None or source.grain != 'day' or source.universe != 'market':
        return None
    day = date.fromisoformat(partition)
    if latest_nonempty and partition < latest_nonempty:
        return None
    anchor = _eligible_anchor(source, now)
    if day > anchor:
        return datetime.combine(day + timedelta(days=source.publication_day_lag),
            datetime.min.time(), TAIPEI).replace(hour=source.release_hour,
                minute=source.release_minute).astimezone(UTC).isoformat()
    delay = timedelta(minutes=5) if day == anchor else timedelta(hours=1)
    return ((last_attempt or now).astimezone(UTC) + delay).isoformat()


def reconcile_empty_publication(connection, dataset, now, *, closures):
    """Shorten obsolete 90-day sleeps under the original writer transaction."""
    source = SOURCES.get(dataset)
    if source is None or source.grain != 'day' or source.universe != 'market':
        return
    latest = connection.execute("SELECT MAX(partition) FROM tasks WHERE dataset=? AND data_id='' "
                                "AND state='complete' AND rows>0", (dataset,)).fetchone()[0]
    candidates = connection.execute("SELECT * FROM tasks WHERE dataset=? AND data_id='' "
        "AND partition>=? AND partition<=? AND state='observed_empty' AND kind='id_day'",
        (dataset, latest or source.first.isoformat(), _eligible_anchor(source, now).isoformat()))
    columns = [item[0] for item in candidates.description]
    for row in candidates.fetchall():
        prior = dict(zip(columns, row))
        if closures.count(dataset, date.fromisoformat(prior['partition']), date.fromisoformat(prior['partition'])):
            continue
        try:
            attempted = datetime.fromisoformat(prior['last_attempt_at_utc'])
            if attempted.tzinfo is None or attempted > now:
                continue
        except (TypeError, ValueError):
            continue
        target = publication_recheck(dataset, '', prior['partition'], now,
                                     latest_nonempty=latest, last_attempt=attempted)
        previous_due = prior['next_attempt_at_utc']
        if target is None or prior['priority'] == 0 and previous_due is not None and previous_due <= target:
            continue
        connection.execute('CREATE TABLE IF NOT EXISTS finmind_publication_watch_migrations ('
            'prior_sha256 TEXT PRIMARY KEY,prior_task_json TEXT,changed_at_utc TEXT)')
        body = json.dumps(prior, sort_keys=True)
        connection.execute('INSERT OR IGNORE INTO finmind_publication_watch_migrations VALUES (?,?,?)',
                           (hashlib.sha256(body.encode()).hexdigest(), body, now.isoformat()))
        connection.execute("UPDATE tasks SET priority=0,next_attempt_at_utc=? "
            "WHERE dataset=? AND data_id='' AND partition=? AND state='observed_empty'",
            (min(previous_due, target) if previous_due else target, dataset, prior['partition']))


def unfinalized_us_observations(connection, dataset, source):
    from downloader.finmind_queue_indexes import US_PUBLICATION_PREDICATE, us_publication_index
    # The canonical publication threshold below is < partition + 2 days for
    # every valid Taipei clock (0..23:59). This redundant, wider predicate lets
    # SQLite use a tiny partial index while preserving the original expression
    # exactly, including its floating-point boundary and NULL behavior.
    bounded = 0 <= source.release_hour < 24 and 0 <= source.release_minute < 60
    index = us_publication_index(connection) if bounded else ''
    predicate = US_PUBLICATION_PREDICATE if bounded else "state='complete' AND rows>0"
    return connection.execute(f'SELECT data_id,partition FROM tasks{index} WHERE dataset=? AND {predicate} '
        'AND julianday(last_attempt_at_utc)<julianday(partition)+1+(?-8)/24.0+?/1440.0',
        (dataset, source.release_hour, source.release_minute)).fetchall()


def refill_history(connection: sqlite3.Connection, dataset: str, now: datetime, *, day_decision=None) -> int:
    """Refill an initialized canonical frontier without another master/API scan.

    The owner has already reconciled calendars, entitlement and universes in
    seed(). Reuse its persisted closure proofs and exact cursor advancement.
    New universes/proof revisions still go through seed() every owner cycle.
    """
    from downloader.finmind_history_calendar import load_closures
    from downloader.finmind_storage_objects import effective_sources
    if not connection.execute("SELECT 1 FROM sqlite_master WHERE name='finmind_source_frontiers'").fetchone():
        return 0
    source = effective_sources(connection, SOURCES).get(dataset)
    if source is None or source.grain not in {'day', 'month'}:
        return 0
    inserted = _refill_source(connection, dataset, source, _eligible_anchor(source, now),
                              load_closures(connection), day_decision=day_decision)
    connection.commit()
    return inserted


def _refill_source(connection, dataset, source, anchor, closures, *, day_decision=None):
    """Same bounded forward/older working set for initial seeding and refill."""
    from downloader.finmind_storage_objects import identity_clause, forward_identity_clause
    active = connection.execute("SELECT COUNT(*) FROM tasks WHERE dataset=? AND state IN ('pending','failed','inflight')",
                                (dataset,)).fetchone()[0]
    # Targeted repairs and the earlier query shape can leave more tasks than
    # the nominal materialized history window. They must not prevent a whole-
    # market object's forward cursor from admitting the next released day.
    # A separate, transaction-bound workset counts only forward tasks whose
    # attempt has not yet changed, without rewriting any original task.
    object_forward = source.endpoint == 'storage_objects'
    if object_forward:
        connection.execute('CREATE TABLE IF NOT EXISTS finmind_object_forward_workset ('
                           'dataset TEXT NOT NULL,data_id TEXT NOT NULL,partition TEXT NOT NULL,'
                           'last_attempt_at_utc TEXT,PRIMARY KEY(dataset,data_id,partition))')
        connection.execute(
            'DELETE FROM finmind_object_forward_workset WHERE dataset=? AND NOT EXISTS ('
            'SELECT 1 FROM tasks t WHERE t.dataset=finmind_object_forward_workset.dataset '
            'AND t.data_id=finmind_object_forward_workset.data_id '
            'AND t.partition=finmind_object_forward_workset.partition '
            "AND t.state IN ('pending','inflight') "
            'AND t.last_attempt_at_utc IS finmind_object_forward_workset.last_attempt_at_utc)',
            (dataset,))
        forward_active = connection.execute(
            'SELECT COUNT(*) FROM finmind_object_forward_workset WHERE dataset=?', (dataset,)).fetchone()[0]
    visits = inserted_total = 0
    identity_filter = identity_clause(dataset) if source.universe == 'market' else ''
    # Forward periods retain precedence and at most one additional working
    # set. Bound cursor visits as well as pending/in-flight tasks.
    for direction in (1, -1):
        room = (max(0, WORKING_SET - forward_active) if direction == 1 and object_forward else
                min(WORKING_SET, max(0, WORKING_SET * 2 - active)) if direction == 1 else
                max(0, WORKING_SET - active))
        while room and visits < MAX_FRONTIER_VISITS:
            column = 'newer_than' if direction == 1 else 'older_than'
            condition = 'newer_than<?' if direction == 1 else 'older_than IS NOT NULL'
            args = (dataset, anchor.isoformat(), min(room, MAX_FRONTIER_VISITS - visits)) if direction == 1 else (
                dataset, min(room, MAX_FRONTIER_VISITS - visits))
            ordering = 'newer_than,data_id' if direction == 1 else 'older_than DESC,data_id'
            candidates = connection.execute(
                f'SELECT data_id,{column} FROM finmind_source_frontiers '
                f"WHERE dataset=?{forward_identity_clause(dataset) if direction == 1 and source.endpoint == 'storage_objects' else identity_filter} "
                f'AND {condition} ORDER BY {ordering} LIMIT ?', args).fetchall()
            if not candidates:
                break
            for identifier, raw in candidates:
                day = date.fromisoformat(raw)
                if direction == 1:
                    day = _month_next(day) if source.grain == 'month' else day + timedelta(days=1)
                if source.grain == 'day':
                    day = closures.advance(dataset, day, direction=direction)
                item_floor = (source.first.replace(day=1) if source.grain == 'month' else
                              source.first if source.universe == 'market' and identifier != 'TAIEX' else
                              history_floor(dataset, identifier))
                if item_floor <= day <= anchor:
                    inserted = int(_insert(connection, dataset, identifier, day, source, day_decision=day_decision))
                    active += inserted
                    inserted_total += inserted
                    if direction == 1 and object_forward:
                        claimed = connection.execute(
                            'INSERT OR IGNORE INTO finmind_object_forward_workset '
                            'SELECT dataset,data_id,partition,last_attempt_at_utc FROM tasks '
                            "WHERE dataset=? AND data_id=? AND partition=? AND state IN ('pending','inflight')",
                            (dataset, identifier, day.isoformat())).rowcount
                        room -= claimed
                    else:
                        room -= inserted
                if direction == 1:
                    cursor = min(day, anchor).isoformat()
                else:
                    prior = day - timedelta(days=1)
                    if source.grain == 'month':
                        prior = prior.replace(day=1)
                    cursor = prior.isoformat() if prior >= item_floor else None
                connection.execute(f'UPDATE finmind_source_frontiers SET {column}=? WHERE dataset=? AND data_id=?',
                                   (cursor, dataset, identifier))
                visits += 1
    return inserted_total


def _initial_partition_state(dataset, day, source, day_decision):
    from downloader.finmind_storage_objects import CASH_OBJECTS
    cash = (source.universe in {'stocks', 'brokers'} or
            (source.endpoint == 'storage_objects' and dataset in CASH_OBJECTS))
    if source.grain == 'day' and cash and day_decision:
        decision = day_decision(day)
        if decision.status == 'closed' and ('receipt-verified' in decision.reason or 'official TWSE' in decision.reason):
            return 'non_session'
    return 'pending'


def _insert(connection: sqlite3.Connection, dataset: str, identifier: str, day: date, source: Source,
            *, day_decision=None) -> bool:
    state = _initial_partition_state(dataset, day, source, day_decision)
    inserted = connection.execute("INSERT OR IGNORE INTO tasks(dataset,data_id,partition,kind,priority,state) "
                                  "VALUES (?,?,?,?,?,?)",
                                  (dataset, identifier, day.isoformat(), f"id_{source.grain}", source.priority, state)).rowcount
    return bool(inserted)


def _partition_counts(connection, statement, params):
    # The scheduled WAL reader can prove known-empty ranges and return
    # counts in disjoint identifier batches. Ordinary readers use one query.
    grouped = getattr(connection, 'partition_counts', None)
    if grouped is not None:
        return grouped(statement, params)
    return connection.execute(statement + ' GROUP BY t.partition', params)


def frontier_status(connection: sqlite3.Connection, now: datetime | None = None) -> dict[str, dict[str, Any]]:
    if not connection.execute("SELECT 1 FROM sqlite_master WHERE name='finmind_source_frontiers'").fetchone():
        return {}
    from downloader.finmind_history_calendar import load_closures
    closures = load_closures(connection)
    result = {}
    from downloader.finmind_storage_objects import effective_sources, identity_clause, forward_identity_clause
    sources = effective_sources(connection, SOURCES)
    market_sources = tuple(name for name, source in sources.items() if source.universe == 'market')
    active_clause = ("WHERE data_id='' OR (dataset='TaiwanStockKBar' AND data_id='TAIEX') OR dataset NOT IN (" + ','.join('?' for _ in market_sources) + ')'
                     if market_sources else '')
    for dataset, count, older, newest in connection.execute(
        f"SELECT dataset,COUNT(*),COUNT(older_than),MIN(newer_than) FROM finmind_source_frontiers {active_clause} GROUP BY dataset",
        market_sources,
    ):
        spec = sources.get(dataset)
        if spec is None:
            continue
        identity_filter = identity_clause(dataset) if spec.universe == 'market' else ''
        task_identity_clause = identity_clause(dataset, prefix='f.') if spec.universe == 'market' else ''
        forward_filter = forward_identity_clause(dataset) if spec.endpoint == 'storage_objects' else identity_filter
        task_forward_filter = forward_identity_clause(dataset, prefix='f.') if spec.endpoint == 'storage_objects' else task_identity_clause
        if spec.grain == "month":
            expression = "(CAST(substr(older_than,1,4) AS INTEGER)-?)*12+CAST(substr(older_than,6,2) AS INTEGER)-?+1"
            args = (spec.first.year, spec.first.month, dataset)
        else:
            expression = "CAST(julianday(older_than)-julianday(?) AS INTEGER)+1"
            args = (spec.first.isoformat(), dataset)
        remaining = connection.execute(
            f"SELECT COALESCE(SUM({expression}),0) FROM finmind_source_frontiers "
            f"WHERE dataset=?{identity_filter} AND older_than IS NOT NULL", args,
        ).fetchone()[0]
        if dataset == 'TaiwanStockKBar':
            benchmark = connection.execute("SELECT older_than FROM finmind_source_frontiers WHERE dataset=? AND data_id='TAIEX'",
                                           (dataset,)).fetchone()
            if benchmark and benchmark[0]:
                remaining += (spec.first - history_floor(dataset, 'TAIEX')).days
        forward = 0
        if now is not None:
            anchor = _eligible_anchor(spec, now)
            # A bounded working set cannot seed all new ID/day pairs at once.
            # Count only unseeded forward periods; seeded tasks are in the queue
            # already. These remain calendar candidates, not observed records.
            if spec.grain == 'month':
                forward_expression = '(? - CAST(substr(newer_than,1,4) AS INTEGER))*12+? - CAST(substr(newer_than,6,2) AS INTEGER)'
                forward_args = (anchor.year, anchor.month, dataset, anchor.isoformat())
            else:
                forward_expression = 'CAST(julianday(?) - julianday(newer_than) AS INTEGER)'
                forward_args = (anchor.isoformat(), dataset, anchor.isoformat())
            forward = connection.execute(
                f'SELECT COALESCE(SUM({forward_expression}),0) FROM finmind_source_frontiers '
                f'WHERE dataset=?{forward_filter} AND newer_than<?', forward_args).fetchone()[0]
        raw_remaining, raw_forward = remaining, forward
        excluded_history = excluded_forward = 0
        if spec.grain == 'day' and dataset in closures.datasets:
            for identifier, backward_cursor, forward_cursor in connection.execute(
                f'SELECT data_id,older_than,newer_than FROM finmind_source_frontiers WHERE dataset=?{identity_filter}', (dataset,)):
                if backward_cursor:
                    item_floor = (spec.first if spec.universe == 'market' and identifier != 'TAIEX'
                                  else history_floor(dataset, identifier))
                    excluded_history += closures.count(dataset, item_floor, date.fromisoformat(backward_cursor))
                if now is not None and not (spec.endpoint == 'storage_objects' and identifier == 'TAIEX'):
                    excluded_forward += closures.count(dataset, date.fromisoformat(forward_cursor) + timedelta(days=1), anchor)
            remaining -= excluded_history
            forward -= excluded_forward
        materialized_history = materialized_forward = 0
        if spec.grain == 'day' and connection.execute("SELECT 1 FROM sqlite_master WHERE name='tasks'").fetchone():
            # Targeted/legacy downloads can precede the lazy cursor. They are
            # queue work already, not another unseeded request. Group by date
            # to apply the same compact closure set without an ID x day grid.
            for partition, queued in _partition_counts(connection,
                "SELECT t.partition,COUNT(*) FROM finmind_source_frontiers f CROSS JOIN tasks t "
                'ON f.dataset=t.dataset AND f.data_id=t.data_id '
                # Both bounds must depend on the outer frontier row. Using
                # t.data_id here prevents SQLite from seeking the lower date
                # bound of the existing (dataset,data_id,partition) index.
                "WHERE f.dataset=? AND f.older_than IS NOT NULL "
                "AND t.partition BETWEEN CASE WHEN f.dataset='TaiwanStockKBar' "
                f"AND f.data_id='TAIEX' THEN '2005-01-03' ELSE ? END AND f.older_than{task_identity_clause}",
                (dataset, spec.first.isoformat())):
                day = date.fromisoformat(partition)
                if not closures.count(dataset, day, day):
                    materialized_history += queued
            if now is not None:
                for partition, queued in _partition_counts(connection,
                    'SELECT t.partition,COUNT(*) FROM finmind_source_frontiers f CROSS JOIN tasks t '
                    'ON f.dataset=t.dataset AND f.data_id=t.data_id '
                    f'WHERE f.dataset=?{task_forward_filter} AND t.partition>f.newer_than AND t.partition<=?',
                    (dataset, anchor.isoformat())):
                    day = date.fromisoformat(partition)
                    if not closures.count(dataset, day, day):
                        materialized_forward += queued
            remaining -= materialized_history
            forward -= materialized_forward
        if remaining < 0 or forward < 0:
            raise ValueError('inconsistent_history_frontier_counts')
        result[dataset] = {"known_identifiers": count, "identifiers_with_unseeded_history": older,
                           "unseeded_partition_candidates": remaining + forward,
                           "unseeded_history_candidates": remaining, "unseeded_forward_candidates": forward,
                           "raw_unseeded_calendar_candidates": raw_remaining + raw_forward,
                           "excluded_calendar_candidates": excluded_history + excluded_forward,
                           "already_materialized_candidates": materialized_history + materialized_forward,
                           "frontier_estimate_contract_version": 4,
                           "estimate_as_of_utc": now.isoformat() if now is not None else None,
                           "estimate_basis": "known_ids_times_dates_minus_scoped_cash_closures_and_existing_tasks_not_verified_lifetimes",
                           "calendar_receipt_sha256": closures.scope(dataset).receipt_sha256 if dataset in closures.datasets else None,
                           "calendar_verified_at_utc": closures.scope(dataset).observed_at_utc if dataset in closures.datasets else None,
                           "calendar_basis": closures.scope(dataset).basis if dataset in closures.datasets else None,
                           "forward_cursor_min": newest, "materialized_working_set_limit": WORKING_SET * 2,
                           "materialized_history_limit": WORKING_SET, "materialized_forward_batch_limit": WORKING_SET,
                           "materialized_working_set_limit_semantics": "scheduler_target_not_limit_on_targeted_or_legacy_tasks",
                           "object_forward_workset_contract": "unattempted_object_forward_tasks_v1" if spec.endpoint == 'storage_objects' else None,
                           "query_shape": "whole_market_storage_object_day" if spec.endpoint == 'storage_objects' else None,
                           "coverage_complete": False, "catalog_contract_version": CONTRACT_VERSION}
        if spec.endpoint == 'storage_objects' and now is not None:
            from downloader.finmind_storage_objects import remaining_candidates
            result[dataset]['object_unseeded_candidates'] = remaining_candidates(connection, dataset, now)
    return result


def aggregate_brokers(rows: list[dict]) -> list[dict]:
    """Sum native share quantities and compute price-volume weighted prices.

    FinMind's aggregate endpoint requires BOTH stock and broker IDs (omitted
    in llms-full.txt). The same information is in one stock/day detail response.
    Retain unrounded arithmetic as an explicit local derivation, never relabel
    it as a second provider response. A live 2330/1020 probe verifies the sums
    and the provider's two-decimal displayed average.
    """
    grouped: dict[tuple[str, str, str], dict] = {}
    for row in rows:
        key = tuple(str(row[name]) for name in ('date', 'stock_id', 'securities_trader_id'))
        item = grouped.setdefault(key, {**dict(zip(('date', 'stock_id', 'securities_trader_id'), key)),
                                       'securities_trader': row['securities_trader'],
                                       **{name: Decimal(0) for name in ('buy', 'sell', 'buy_amount', 'sell_amount')}})
        price = Decimal(str(row['price']))
        for side in ('buy', 'sell'):
            quantity = Decimal(str(row[side]))
            if not quantity.is_finite() or quantity < 0 or not price.is_finite() or price < 0:
                raise ValueError('invalid_broker_quantity_or_price')
            item[side] += quantity
            item[side + '_amount'] += quantity * price
    result = []
    for key in sorted(grouped):
        item = grouped[key]
        output = {name: item[name] for name in ('date', 'stock_id', 'securities_trader_id', 'securities_trader')}
        for side in ('buy', 'sell'):
            output[side + '_volume'] = int(item[side]) if item[side] == item[side].to_integral_value() else float(item[side])
            output[side + '_price'] = float(item[side + '_amount'] / item[side]) if item[side] else 0.0
        result.append(output)
    return result
