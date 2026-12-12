"""Price-free invalidation hints for published targets and durable paper work.

Hints are not signal, fill, source-completeness or execution evidence. Consumers
still read their ordinary independently fenced/sanitized DTOs. No provider calls.
"""
from __future__ import annotations

from functools import lru_cache
import hashlib
from datetime import datetime
import json
from pathlib import Path
import threading
from typing import Any, Callable
from zoneinfo import ZoneInfo

from stockagent.live.dashboard_updates import metadata_file_signature
from stockagent.live.market_config import load_market_configs, resolved_live_output_dir
from stockagent.live.tw_day_trade_daily_references import REFERENCE_HEADS
from stockagent.live.tw_day_trade_service_sync import (
    SERVICE_SYNC_DURABLE_ACK_FILENAME, load_service_sync,
)

CONTRACT = "tw_signal_and_execution_notification_v1"
_PUBLICATION_CATALOG_LOCK = threading.Lock()


def _catalog_generation(directory: Path) -> tuple:
    return tuple((str(path), metadata_file_signature(path))
        for path in sorted((*directory.glob('*.yaml'), *directory.glob('*.yml'))))


@lru_cache(maxsize=16)
def _publication_paths(repo: str, catalog: tuple) -> tuple[tuple[Path, ...], tuple[str, ...]]:
    root = Path(repo)
    directory = root/'services/discord_bot/markets'
    configs = load_market_configs(directory)
    from stockagent.live.tw_intraday_research_preview import registered_markets
    roster = registered_markets(configs)
    result = []
    for market in roster:
        output = resolved_live_output_dir(configs[market])
        output_directory = output if output.is_absolute() else root/output
        result.extend(output_directory/name for name in (
            'latest_signal.json', 'latest_reference.json', *REFERENCE_HEADS.values(),
        ))
    if _catalog_generation(directory) != catalog:
        raise OSError('publication catalog changed during notification preparation')
    return tuple(result), roster


def notification_sources(repo_root: Path, *, observed_at: datetime | None = None
                         ) -> tuple[tuple[Path, ...], tuple, tuple]:
    root = Path(repo_root).resolve()
    directory = root/'services/discord_bot/markets'
    catalog = _catalog_generation(directory)
    # Several public endpoints share one catalog. lru_cache alone permits
    # simultaneous cache misses to all parse the same YAML at cold start.
    # Only the catalog construction is serialized, not receipt or pointer IO.
    with _PUBLICATION_CATALOG_LOCK:
        pointers, roster = _publication_paths(str(root),catalog)
    from stockagent.live.tw_intraday_research_preview import TZ, store
    research_day = (observed_at or datetime.now(TZ)).astimezone(TZ).date().isoformat()
    pointers = (*pointers, *(store(root)/research_day/(market+".json") for market in roster))
    observed = tuple(metadata_file_signature(path) for path in pointers)
    if _catalog_generation(directory) != catalog:
        raise OSError('publication catalog changed before notification')
    state_root = root/'artifacts/live/tw_day_trade_simulation'
    paths = (directory, *(Path(name) for name,_ in catalog), *pointers,
        state_root/'service_sync.json', state_root/SERVICE_SYNC_DURABLE_ACK_FILENAME)
    # The internal paths never leave this observer. Rewrites and atomic swaps,
    # not just file size/mtime or a TTL, invalidate the published snapshot key.
    return paths, catalog, observed


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()


def _publication_revision(repo_root: Path, observed: datetime) -> tuple[str | None, str, tuple[Path, ...]]:
    from stockagent.live.tw_day_trade_dashboard import dashboard_session_clock

    paths, catalog, pointers = notification_sources(repo_root, observed_at=observed)
    session = dashboard_session_clock(observed).get('display_session_date')
    return session, _digest([session, catalog, pointers]), paths


def published_signal_revision(repo_root: Path, *, observed_at: datetime | None = None) -> str:
    """Invalidate the published target DTO without reading paper journals or ACKs."""
    return _publication_revision(repo_root, observed_at or datetime.now(ZoneInfo('Asia/Taipei')))[1]


def committed_execution_revision(receipt: Any) -> str | None:
    """Same opaque commit identity for a notice and its authoritative DTO."""
    if (isinstance(receipt, dict) and isinstance(receipt.get('durability_ack'), dict)
            and receipt.get('simulation_only') is True and receipt.get('production_order_possible') is False
            and isinstance(receipt.get('engine_run_id'), str)
            and isinstance(receipt.get('journal_generations'), dict)):
        from stockagent.live.tw_day_trade_service_sync import scoped_paper_journal_generations

        # Quotes, marks and ordinary heartbeats do not wake execution consumers.
        return _digest([receipt['engine_run_id'], scoped_paper_journal_generations(
            receipt['journal_generations'], ('signals.jsonl','orders.jsonl','fills.jsonl','events.jsonl'))])
    return None


def committed_valuation_revision(receipt: Any) -> str | None:
    """Wake valuation readers on an acknowledged mark, not a heartbeat/fill."""
    if (not isinstance(receipt, dict) or not isinstance(receipt.get('durability_ack'), dict)
            or receipt.get('simulation_only') is not True or receipt.get('production_order_possible') is not False
            or not isinstance(receipt.get('engine_run_id'), str) or not receipt['engine_run_id']
            or not isinstance(receipt.get('enabled_markets'), list)
            or any(not isinstance(market, str) for market in receipt['enabled_markets'])
            or type(receipt.get('state_revision')) is not int or receipt['state_revision'] <= 0
            or not isinstance(receipt.get('journal_generations'), dict)
            or 'marks.jsonl' not in receipt['journal_generations']):
        return None
    from stockagent.live.tw_day_trade_service_sync import scoped_paper_journal_generations

    return _digest([receipt['engine_run_id'], sorted(receipt['enabled_markets']), scoped_paper_journal_generations(
        receipt['journal_generations'], ('marks.jsonl', 'benchmark_marks.jsonl'))])


def build_notification(repo_root: Path, *, history_revision: Callable[[str, list[str]], str | None] | None = None
                       ) -> tuple[dict[str, Any], tuple[Path, ...]]:
    root = Path(repo_root).resolve()
    session, signal_revision, paths = _publication_revision(root, datetime.now(ZoneInfo('Asia/Taipei')))
    receipt = load_service_sync(root/'artifacts/live/tw_day_trade_simulation')
    execution = committed_execution_revision(receipt)
    valuation = committed_valuation_revision(receipt)
    engine_generation = (hashlib.sha256(('public_paper_engine_v1:' + receipt['engine_run_id']).encode()).hexdigest()[:32]
                         if valuation is not None else None)
    return {'contract':CONTRACT,'simulation_only':True,'production_order_possible':False,
        'session_date':session,'signal_revision':signal_revision,
        'execution_revision':execution,'execution_available':execution is not None,
        'valuation_revision': valuation, 'valuation_engine_generation': engine_generation,
        'valuation_state_revision': receipt['state_revision'] if valuation is not None else None,
        'history_revision': (history_revision(engine_generation, sorted(receipt['enabled_markets']))
                             if history_revision is not None and valuation is not None else None),
        'evidence':'invalidation_hint_only_read_and_validate_the_authoritative_payload'},paths
