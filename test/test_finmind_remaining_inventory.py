"""Inventory resolves the owning row, never the latest observer as all history."""
from datetime import UTC, datetime
import sqlite3

from scripts import audit_finmind_remaining as audit


def test_unseeded_native_catalog_row_is_unknown_work_not_finished(monkeypatch, tmp_path):
    name = 'TaiwanStockDayTradingBorrowingFeeRate'
    monkeypatch.setattr(audit, 'registry', lambda: {name: {'primary_owner': 'complement',
        'query_shape': 'whole_market_history', 'configured_first_date': '2015-06-01'}})
    monkeypatch.setattr(audit, 'build_finmind_public_status', lambda *a, **kw: {
        'datasets': [{'id': name, 'state': 'complete', 'rows': 0}], 'acquisition': {}, 'quota': {}})
    monkeypatch.setattr(audit, 'build_finmind_workload', lambda *a: {
        'datasets': [{'dataset': name, 'current_plan_requests': 0, 'candidate_requests': 0}],
        'summary': {'current_plan_requests': 0}})
    queue = tmp_path / 'data_finmind/complement/queue.sqlite3'
    queue.parent.mkdir(parents=True)
    with sqlite3.connect(queue) as conn:
        conn.execute('CREATE TABLE tasks(dataset TEXT PRIMARY KEY)')
    before = queue.read_bytes()
    result = audit.inventory(tmp_path, datetime(2026, 11, 11, tzinfo=UTC))['datasets'][0]
    assert result['state'] == 'awaiting_owner_seeding'
    assert result['remaining_api_calls'] is None and result['call_estimate_state'] == 'unknown'
    assert result['native_owner_has_tasks'] is False
    assert queue.read_bytes() == before


def test_inventory_deduplicates_catalog_and_selects_canonical_owner(monkeypatch, tmp_path):
    sponsor = 'TaiwanStockPrice'
    complement = 'TaiwanFuturesKBar'
    contracts = {name: {'primary_owner': owner, 'query_shape': 'shape', 'configured_first_date': '2011-01-03'}
                 for name, owner in ((sponsor, 'sponsor'), (complement, 'complement'))}
    monkeypatch.setattr(audit, 'registry', lambda: contracts)
    rows = [
        {'id': sponsor, 'state': 'delegated', 'rows': 0},
        {'id': sponsor, 'state': 'observed', 'rows': 7},
        {'id': sponsor + ':all_market', 'state': 'complete', 'rows': 10000, 'first_data_date': '1994-10-01',
         'target_partitions': 100, 'update_monitor': {'release': {'hour': 17, 'minute': 30}}},
        {'id': complement + ':all_market', 'state': 'not_implemented', 'rows': 0},
        {'id': complement, 'state': 'backfilling', 'rows': 123, 'materialized_partitions': 120,
         'target_partitions': 1000000},
    ]
    monkeypatch.setattr(audit, 'build_finmind_public_status', lambda *args, **kwargs: {
        'datasets': rows, 'acquisition': {}, 'quota': {}})
    monkeypatch.setattr(audit, 'build_finmind_workload', lambda *args: {
        'datasets': [], 'summary': {'current_plan_requests': 0}})
    result = audit.inventory(tmp_path, datetime(2026, 10, 2, tzinfo=UTC))
    items = {row['dataset']: row for row in result['datasets']}
    assert result['catalog_rows'] == 5 and result['unique_datasets'] == 2
    assert items[sponsor]['rows'] == 10000 and items[sponsor]['first_observed_date'] == '1994-10-01'
    assert items[sponsor]['materialized_tasks'] == 100
    assert items[sponsor]['release_minute_taipei'] == 30
    assert items[complement]['rows'] == 123 and items[complement]['materialized_tasks'] == 120
    assert result['provider_calls'] == 0 and result['queue_writes'] == 0


def test_markdown_inventory_lists_exhausted_history_without_pending_calls(tmp_path, monkeypatch):
    import downloader.artifact_io as artifact_io
    monkeypatch.setattr(artifact_io, '_sync_parent', lambda *_: (_ for _ in ()).throw(
        AssertionError('reconstructible inventory report must not flush source/storage journals')))
    row = {'dataset': 'UKStockPrice', 'configured_first_date': '1900-01-01',
           'first_observed_date': '2014-11-04', 'last_observed_date': '2026-09-29',
           'rows': 311539, 'pending_queued_tasks': 0, 'unseeded_candidates': 0,
           'planned_requests': 0, 'blocked_tasks': 0, 'inflight_tasks': 0,
           'retry_exhausted_tasks': 133}
    audit.write_report(tmp_path, {'observed_at_utc': '2026-10-26T18:00:00+00:00',
        'datasets': [row], 'unique_datasets': 1, 'catalog_rows': 1,
        'acquisition': {'completion_estimate': {'stages': []}}})
    markdown = (tmp_path / 'inventory.md').read_text()
    assert '| UKStockPrice |' in markdown and '| 重試耗盡 |' in markdown
    assert '| 311539 | 0 | 0 | 0 | 133 |' in markdown
    assert 'UKStockPrice' in (tmp_path / 'incomplete_for_ranking.csv').read_text()
