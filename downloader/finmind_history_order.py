"""One explicit history sequence for dispatch, ETA and the read-only dashboard.

Ranks are secondary to due refreshes and existing finite operator repairs.
They never change a source's query shape, acquisition priority or receipts.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import sqlite3


CONTRACT_VERSION = 2  # Phase priority is not a barrier while a source is cooling.


@dataclass(frozen=True)
class HistoryStage:
    key: str
    dataset: str
    label: str
    family: str


HISTORY_STAGES = (
    HistoryStage('tw_stock_minute', 'TaiwanStockKBar', '台股分鐘 K', 'detail'),
    HistoryStage('tw_futures_minute', 'TaiwanFuturesKBar', '期貨分鐘 K', 'detail'),
    HistoryStage('tw_stock_brokers', 'TaiwanStockTradingDailyReport', '台股分點明細', 'detail'),
    HistoryStage('tw_warrant_brokers', 'TaiwanStockWarrantTradingDailyReport', '權證分點明細', 'detail'),
    HistoryStage('tw_stock_tick', 'TaiwanStockPriceTick', '台股 tick', 'tick'),
    HistoryStage('tw_futures_tick', 'TaiwanFuturesTick', '期貨 tick', 'tick'),
    HistoryStage('tw_option_tick', 'TaiwanOptionTick', '選擇權 tick', 'tick'),
    HistoryStage('tw_futures_spread_tick', 'TaiwanFuturesSpreadTick', '期貨價差 tick', 'tick'),
    HistoryStage('us_stock_minute', 'USStockPriceMinute', '美股分鐘 K', 'detail'),
)
BY_DATASET = {stage.dataset: stage for stage in HISTORY_STAGES}
# Mandatory local children belong to their parent's phase, not to an earlier
# network stage. This is grouping only; it never creates an additional call.
LOCAL_DERIVED_STAGES = {
    'TaiwanStockTradingDailyReportSecIdAgg': BY_DATASET['TaiwanStockTradingDailyReport'],
}
STAGES = (('priority', '到期追新／指定有限優先回補'),
          ('core', '主要歷史／日資料／財報／總經／新聞'),
          *((stage.key, stage.label) for stage in HISTORY_STAGES),
          ('validation', '剩餘跨來源校驗'))


def metadata() -> dict:
    return {'contract_version': CONTRACT_VERSION, 'mode': 'ordered_history_stages',
            'preemptions': ['due_incremental', 'finite_operator_repair'],
            'stages': [{'key': stage.key, 'dataset': stage.dataset, 'label': stage.label, 'rank': rank}
                       for rank, stage in enumerate(HISTORY_STAGES, 1)]}


def has_unseeded_frontier(connection: sqlite3.Connection, dataset: str, now: datetime, *, sources=None) -> bool:
    """A bounded seek into the retained cursor, not an estimated row count."""
    from downloader.finmind_supplemental import SOURCES, _eligible_anchor
    from downloader.finmind_storage_objects import effective_sources, identity_clause, forward_identity_clause
    if not connection.execute("SELECT 1 FROM sqlite_master WHERE name='finmind_source_frontiers'").fetchone():
        return False
    sources = sources if sources is not None else effective_sources(connection, SOURCES)
    source = sources.get(dataset)
    if source is None or source.grain in {'derived', 'history'}:
        return False
    identity = identity_clause(dataset) if source.universe == 'market' else ''
    if connection.execute('SELECT 1 FROM finmind_source_frontiers WHERE dataset=?'
                          + identity + ' AND older_than IS NOT NULL LIMIT 1', (dataset,)).fetchone():
        return True
    forward = forward_identity_clause(dataset) if source.endpoint == 'storage_objects' else identity
    return bool(connection.execute('SELECT 1 FROM finmind_source_frontiers WHERE dataset=?'
                                   + forward + ' AND newer_than<? LIMIT 1',
                                   (dataset, _eligible_anchor(source, now).isoformat())).fetchone())


def first_unfinished_dataset(connection: sqlite3.Connection, now: datetime, *,
                             delegated=frozenset(), datasets=None,
                             admissible_only=False) -> str | None:
    """Bounded seeks, not an ID x day expansion or a full frontier count.

    A drained window is not a finished history. Dispatch may explicitly seek
    admissible work: cooling failures keep their debt and exact retry clocks,
    while independent later stages can use otherwise idle account capacity.
    This read-only guard never advances a cursor or marks data complete.
    """
    from downloader.finmind_supplemental import SOURCES, WORKING_SET
    from downloader.finmind_storage_objects import effective_sources
    sources = effective_sources(connection, SOURCES)

    # New core day/month tables also own lazy history. A drained 128-item
    # window must be refilled before a many-million-request detail stage.
    # A full cooling window yields its unused slots rather than blocking the
    # account until a retry clock; due/finite queries still preempt normally.
    for dataset, source in sorted(sources.items(), key=lambda item: (item[1].priority, item[0])):
        if (dataset in BY_DATASET or dataset in delegated
                or datasets is not None and dataset not in datasets
                or source.grain in {'history', 'derived'}):
            continue
        if (has_unseeded_frontier(connection, dataset, now, sources=sources)
                and (not admissible_only or not connection.execute("SELECT 1 FROM tasks WHERE dataset=? "
                    "AND state IN ('pending','failed','inflight') LIMIT 1 OFFSET ?",
                    (dataset, WORKING_SET - 1)).fetchone())):
            return dataset

    for stage in HISTORY_STAGES:
        dataset = stage.dataset
        if dataset in delegated or (datasets is not None and dataset not in datasets):
            continue
        ready = (connection.execute("SELECT 1 FROM tasks WHERE dataset=? AND state IN ('pending','failed') "
                                    "AND ((state='pending' AND next_attempt_at_utc IS NULL) OR next_attempt_at_utc<=?) LIMIT 1",
                                    (dataset, now.astimezone(UTC).isoformat())).fetchone() if admissible_only else
                 connection.execute("SELECT 1 FROM tasks WHERE dataset=? "
                                    "AND state IN ('pending','failed','inflight') LIMIT 1", (dataset,)).fetchone())
        if ready:
            return dataset
        if has_unseeded_frontier(connection, dataset, now, sources=sources):
            if admissible_only and connection.execute("SELECT 1 FROM tasks WHERE dataset=? "
                    "AND state IN ('pending','failed','inflight') LIMIT 1 OFFSET ?",
                    (dataset, WORKING_SET - 1)).fetchone():
                continue
            return dataset
    return None
