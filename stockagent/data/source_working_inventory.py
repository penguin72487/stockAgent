"""Executable inventory of native source storage and mutable working heads.

Provider responses partitioned by request/day/month remain original immutable
objects. Mutable multi-period views use working references. This registry is
used by the existing collector locks and the local audit; it is not another
downloader, publisher, retention policy or completion receipt.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path

from stockagent.data.partitioned_parquet import discover_sources,is_partition_manifest

REPO = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class SourceWorkingSpec:
    writer: str
    immutable_grain: str
    mutable_patterns: tuple[str,...] = ('*.parquet',)
    local_owner_migration: str = 'shared_collector_lock'


SOURCES = {
    'data_binance':SourceWorkingSpec('downloader/download_binance_perp_15m.py','archive_month_and_retained_base_hot_tail',('*.parquet','*/*.parquet','*/_hot_tail/*.parquet')),
    'data_binance_archive':SourceWorkingSpec('downloader/download_binance_public_archive.py','symbol_month',()),
    'data_bybit':SourceWorkingSpec('downloader/download_bybit_perp_daily.py','retained_base_and_hot_tail',('*.parquet','*/*.parquet','*/_hot_tail/*.parquet')),
    'data_okx':SourceWorkingSpec('downloader/download_okx_perp_daily.py','retained_base_and_hot_tail',('*.parquet','*/*.parquet','*/_hot_tail/*.parquet')),
    'data_coinmetrics_community':SourceWorkingSpec('downloader/download_coinmetrics_community.py','raw_response',('*.parquet','*/*.parquet')),
    'data_crypto_etf':SourceWorkingSpec('downloader/download_crypto_etf_history.py','SEC_filing_accession',('*.parquet','*/*.parquet')),
    'data_crypto_historical_public':SourceWorkingSpec('downloader/download_crypto_historical_public.py','raw_response',('*.parquet','*/*.parquet')),
    'data_crypto_reference':SourceWorkingSpec('downloader/download_crypto_keyed_context.py','observation_capture',()),
    'data_dune_crypto':SourceWorkingSpec('downloader/download_dune_crypto_history.py','query_hash_execution_window',()),
    'data_fred_crypto_macro':SourceWorkingSpec('downloader/download_fred_crypto_macro_vintages.py','series_realtime_window'),
    'data_cftc_legacy':SourceWorkingSpec('scripts/download_cftc_legacy_pre2000.py','report_year',()),
    'data_free_public':SourceWorkingSpec('downloader/download_free_public_context.py','observation_capture'),
    'data_keyed_public_catalogs':SourceWorkingSpec('downloader/download_keyed_public_catalogs.py','catalog_response',()),
    'data_forex_frankfurter':SourceWorkingSpec('downloader/download_forex_frankfurter.py','official_series_response'),
    'data_openBB':SourceWorkingSpec('downloader/download_openbb_archive.py','request_hash_L1_append_segment',()),
    'data_public_economic':SourceWorkingSpec('downloader/download_public_economic_history.py','raw_response',('normalized/**/*.parquet',),'economic_provider_receipts'),
    'data_yahoo':SourceWorkingSpec('downloader/download_yahoo_ohlcv.py','source_response',('*/*.parquet',),'yahoo_asset_owner'),
    'data_parquet':SourceWorkingSpec('downloader/download_yahoo_ohlcv.py','source_response',('*.parquet','*/*.parquet'),'yahoo_asset_owner'),
    'data_peperstone':SourceWorkingSpec('downloader/download_yahoo_ohlcv.py','source_response',('*.parquet','*/*.parquet'),'yahoo_asset_owner'),
    'data_finlab':SourceWorkingSpec('scripts/download_finlab_history.py','intraday_symbol_day',('datasets/*.parquet',),'finlab_sync_receipts'),
    'data_finmind':SourceWorkingSpec('downloader/download_finmind_complement.py','day_query_file_content_hash',(),'finmind_worker_receipts'),
    'data_tej':SourceWorkingSpec('downloader/download_tej_history.py','task_query_page_export_hash',()),
    'data_news':SourceWorkingSpec('scripts/build_news_dataset.py','COW_dataset_membership',()),
    'data_news_fulltext':SourceWorkingSpec('downloader/news_fulltext_queue.py','article_version_body_hash',()),
    'data_tw_microstructure':SourceWorkingSpec('downloader/stream_shioaji_tw_microstructure.py','capture_day_append_part',()),
    'data_tw_minute':SourceWorkingSpec('downloader/download_shioaji_tw_minute_kbars.py','symbol_day_query_chunk',()),
    'data_tw_shioaji_history':SourceWorkingSpec('downloader/download_shioaji_historical_market_data.py','contract_query_chunk',('inventory/*.parquet',),'shioaji_history_owner'),
    'data_tw_public':SourceWorkingSpec('downloader/download_tw_public_data.py','raw_request_XBRL_quarter',
        ('*.parquet','features/*.parquet','state/partials/*.parquet'),'TW_dataset_owner'),
    'data_taifex_public_history':SourceWorkingSpec('scripts/download_taifex_public_history.py','raw_request_and_parser_hash',
        ('normalized/*.parquet','rules/normalized/*.parquet')),
    'data_tw_index_futures':SourceWorkingSpec('scripts/download_tw_index_futures_day_session.py','raw_year_daily_archive',('*.parquet',),'taifex_futures_owner'),
    'data_tw_index_options_daily':SourceWorkingSpec('scripts/download_taifex_option_daily_history.py','raw_year_projection_hash',(),'taifex_auxiliary_owner'),
    'data_tw_index_derivatives_ticks':SourceWorkingSpec('scripts/download_taifex_recent_index_derivatives_ticks.py','capture_day_query_chunk',()),
    'data_tw_futures':SourceWorkingSpec('scripts/build_taifex_futures_portfolio_daily.py','fixed_v4_baseline_and_v5_COW',('taifex_portfolio_daily_v5/*.parquet','final_settlement_v1/*.parquet'),'taifex_futures_owner'),
}


def validate_registry():
    registered = set(json.loads((REPO/'configs/columnar_storage.json').read_bytes())['source_versioning']['roots'])
    if set(SOURCES) != registered:
        raise ValueError('source storage registry differs from enrolled roots')
    missing = [spec.writer for spec in SOURCES.values() if not (REPO/spec.writer).is_file()]
    if missing:
        raise ValueError('source storage owner missing: '+', '.join(missing))


def working_sources(root, patterns):
    paths = []
    for pattern in patterns:
        paths.extend(discover_sources(root,pattern))
    return list(dict.fromkeys(paths))


def inspect_finmind_receipts(root,*,include_legacy_receipts=False):
    """Explicit one-off current id_history census, using only the original DB.

    Not part of minute polling: the historic queue may require a table scan.
    Free/Sponsor immutable day/query objects are a different source grain.
    """
    import sqlite3
    from contextlib import closing
    from stockagent.data.partitioned_parquet import is_partition_manifest
    base = Path(root)/'complement'
    rows = []
    issues = []
    native = legacy = legacy_bytes = legacy_rows = 0
    legacy_receipts = []
    query = ("SELECT receipt_path FROM tasks WHERE kind='id_history' "
             "AND state IN ('complete','partial') AND receipt_path IS NOT NULL")
    with closing(sqlite3.connect((base/'queue.sqlite3').resolve().as_uri()+'?mode=ro',
                                uri=True,timeout=.2)) as connection:
        plan = [row[3] for row in connection.execute('EXPLAIN QUERY PLAN '+query)]
        rows = [row[0] for row in connection.execute(query)]
    for relative in rows:
        try:
            path = base/relative
            if not path.resolve().is_relative_to(base.resolve()):
                raise ValueError('FinMind receipt escaped owner root')
            before = path.stat()
            receipt = json.loads(path.read_bytes())
            source = base/receipt['parquet_path']
            if not source.resolve().is_relative_to(base.resolve()) or not source.is_file():
                raise ValueError('FinMind current payload unavailable')
            if is_partition_manifest(source):
                native += 1
            else:
                legacy += 1
                legacy_bytes += source.stat().st_size
                legacy_rows += int(receipt.get('rows',0))
                if include_legacy_receipts:
                    legacy_receipts.append({'receipt':relative,'bytes':source.stat().st_size})
            after = path.stat()
            if (before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns) != (
                    after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):
                issues.append({'receipt':relative,'error_type':'observation_changed'})
        except (OSError,ValueError,KeyError,TypeError) as error:
            issues.append({'receipt':relative,'error_type':type(error).__name__})
    result = {'scope':'Complement accepted current id_history receipts; immutable Free/Sponsor periods excluded',
        'receipt_candidates':len(rows),'mutable_heads':native+legacy,'incremental_heads':native,
        'legacy_mutable_head_count':legacy,'issues':issues,'queue_plan':plan,
        'legacy_mutable_bytes':legacy_bytes,'legacy_mutable_rows':legacy_rows,
        'provider_calls':0,'queue_task_mutations':0}
    if include_legacy_receipts:
        result['legacy_receipts'] = legacy_receipts
    return result


def inspect_root(root, *, verify=False):
    from stockagent.service_layout import canonical_service_path
    from stockagent.data.partitioned_parquet import ParquetSource
    root = Path(root)
    name = canonical_service_path(root).name
    spec = SOURCES[name]
    result = {'root':name,'writer':spec.writer,'immutable_grain':spec.immutable_grain,
        'migration_owner':spec.local_owner_migration,'mutable_heads':0,'incremental_heads':0,
        'legacy_mutable_heads':[],'legacy_mutable_bytes':0,'member_graphs_verified':0,'issues':[],
        'scope':'current_working_head_storage_not_source_history_or_NAS_completeness'}
    if not root.is_dir():
        return {**result,'state':'workspace_unavailable'}
    try:
        if name == 'data_finlab':
            paths = []
            for receipt in (root/'receipts').glob('*.json'):
                item = json.loads(receipt.read_bytes())
                if item.get('parquet_path'):
                    paths.append(root/item['parquet_path'])
        elif name == 'data_public_economic':
            paths = []
            for receipt in (root/'receipts').glob('*/*.json'):
                item = json.loads(receipt.read_bytes())
                if item.get('status') == 'acquired':
                    paths.extend(root/entry['path'] for entry in item.get('files',[])
                                 if entry.get('kind') == 'parquet')
        else:
            paths = working_sources(root,spec.mutable_patterns)
        for path in paths:
            result['mutable_heads'] += 1
            if is_partition_manifest(path):
                result['incremental_heads'] += 1
                if verify:
                    with ParquetSource(path,verify_cache=False):
                        pass
                    result['member_graphs_verified'] += 1
            else:
                result['legacy_mutable_heads'].append(path.relative_to(root).as_posix())
                result['legacy_mutable_bytes'] += path.stat().st_size
    except (OSError,ValueError,KeyError,TypeError) as error:
        result['issues'].append({'error_type':type(error).__name__})
    result['state'] = ('needs_repair' if result['issues'] else 'local_migration_pending'
        if result['legacy_mutable_heads'] else 'incremental_heads_observed'
        if result['mutable_heads'] else 'no_matching_mutable_heads_observed'
        if spec.mutable_patterns else 'immutable_period_owner')
    if name == 'data_finmind':
        result['state'] = 'receipt_owner_census_required'
        current = root/'complement'/'local_storage_migration.json'
        if current.is_file():
            summary = json.loads(current.read_bytes())
            result['complement_migration'] = {key:summary.get(key) for key in (
                'observed_at_utc','cursor','remaining_candidates','retryable_migration_issues',
                'waiting_for_longer_idle','yielded_to_priority')}
    from datetime import UTC,datetime
    result['observed_at_utc'] = datetime.now(UTC).isoformat()
    return result


def migrate_after_collector(scope, provider, *, limit=128, seconds=15):
    """Called after acquisition while the ORIGINAL exclusive lock is held."""
    from stockagent.service_layout import canonical_service_path
    from stockagent.data.working_parquet import migrate_existing_tables
    scope = Path(scope).absolute()
    canonical = canonical_service_path(scope)
    if not canonical.is_relative_to(REPO):
        return None
    relative = canonical.relative_to(REPO)
    if not relative.parts or relative.parts[0] not in SOURCES:
        return None
    spec = SOURCES[relative.parts[0]]
    if spec.local_owner_migration != 'shared_collector_lock':
        return None
    # A lock for a nested directory cannot admit sibling tables.
    patterns = spec.mutable_patterns if len(relative.parts)==1 else ('*.parquet',)
    callback = None
    if provider == 'frankfurter':
        def callback(path,original_sha):
            from downloader.artifact_io import atomic_write_bytes,atomic_write_json
            from downloader.download_forex_frankfurter import _head_source_binding,HEAD_COVERAGE_VERSION
            import hashlib
            proof = path.with_suffix('.head.json')
            if not proof.is_file():
                return
            before = proof.read_bytes()
            record = json.loads(before)
            if record.get('source_sha256') != original_sha:
                return
            archive = proof.parent/'.head_versions'/proof.stem/(hashlib.sha256(before).hexdigest()+'.json')
            if not archive.is_file():
                atomic_write_bytes(archive,before,durable=True)
            record.pop('source_sha256',None)
            record.update(_head_source_binding(path),head_coverage_version=HEAD_COVERAGE_VERSION)
            atomic_write_json(proof,record,durable=True)
    from stockagent.data.working_parquet import logical_path
    from downloader.artifact_io import atomic_write_json
    from datetime import UTC,datetime
    from bisect import bisect_right
    def key(path):
        logical = logical_path(path)
        return (logical.parent.resolve()/logical.name).relative_to(scope.resolve()).as_posix()
    paths = sorted(working_sources(scope,patterns),key=key)
    keys = [key(path) for path in paths]
    progress = scope/'.working_storage_migration.json'
    try:
        cursor = json.loads(progress.read_bytes()).get('cursor','')
    except (OSError,ValueError):
        cursor = ''
    offset = bisect_right(keys,cursor)
    paths = paths[offset:]+paths[:offset]
    keys = keys[offset:]+keys[:offset]
    result = migrate_existing_tables(paths,
        source_identity={'provider':provider,'contract':'local_working_migration_v1'},
        limit=limit,seconds=seconds,after_migrate=callback)
    if result['examined'] or result.get('deferred'):
        atomic_write_json(progress,{**result,'cursor':keys[result['examined']-1] if result['examined'] else cursor,
            'observed_at_utc':datetime.now(UTC).isoformat(),
            'scope':'bounded local conversion; not source history completeness'},durable=True)
    return result
