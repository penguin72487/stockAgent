"""Bounded, cached query-shape evidence using the canonical shared limiter.

Diagnostic responses stay private. The report contains hashes/counts only;
running the same probe again reuses its response instead of spending quota.
No production task/receipt is changed by this tool.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path

import requests

from downloader.artifact_io import atomic_write_bytes, atomic_write_json
from downloader.common import load_env_file
from downloader.download_finmind_complement import _fetch_rows, SourceError
from downloader.finmind_account import backfill_budget, rate_limiter, verified_account
from downloader.finmind_scheduling import fixed_incremental_demand
from downloader.finmind_pacing import live_priority_ready


PROBES = {
    'borrow_fee_first_day': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                    'start_date': '2015-06-01'}),
    'borrow_fee_next_day': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                   'start_date': '2015-06-02'}),
    'borrow_fee_two_days': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                   'start_date': '2015-06-01', 'end_date': '2015-06-02'}),
    'borrow_fee_recent_day': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                     'start_date': '2026-11-10'}),
    'borrow_fee_recent_range': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                       'start_date': '2026-11-09', 'end_date': '2026-11-10'}),
    'borrow_fee_full_closed_day': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                          'start_date': '2015-06-01', 'end_date': '2026-11-10'}),
    'borrow_fee_first_year': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                     'start_date': '2015-06-01', 'end_date': '2016-06-01'}),
    'borrow_fee_first_five_years': ('data', {'dataset': 'TaiwanStockDayTradingBorrowingFeeRate',
                                           'start_date': '2015-06-01', 'end_date': '2020-06-01'}),
    'us_minute_current_one': ('data', {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL',
                                      'start_date': '2026-11-04'}),
    'us_minute_current_next': ('data', {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL',
                                       'start_date': '2026-11-05'}),
    'us_minute_current_range': ('data', {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL',
                                        'start_date': '2026-11-04', 'end_date': '2026-11-05'}),
    'futures_live_all': ('taiwan_futures_snapshot', {'data_id': ''}),
    'options_live_all': ('taiwan_options_snapshot', {'data_id': ''}),
    'us_minute_datalist': ('datalist', {'dataset': 'USStockPriceMinute'}),
    # End-date support is dataset-specific. Compare the range with both
    # independently retrieved days; a successful HTTP response is not proof.
    'us_minute_one': ('data', {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL',
                              'start_date': '2024-06-03'}),
    'us_minute_next': ('data', {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL',
                               'start_date': '2024-06-04'}),
    'us_minute_range': ('data', {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL',
                                'start_date': '2024-06-03', 'end_date': '2024-06-04'}),
    'us_minute_market': ('data', {'dataset': 'USStockPriceMinute',
                                 'start_date': '2024-06-03'}),
    # The November quality report publishes a no-data_id query with both
    # date bounds. Verify account behavior before changing the production grain.
    'us_minute_quality_report_market_day': ('data', {'dataset': 'USStockPriceMinute',
        'start_date': '2026-11-13', 'end_date': '2026-11-13'}),
    'us_minute_quality_report_symbol_range': ('data', {'dataset': 'USStockPriceMinute', 'data_id': 'AAPL',
        'start_date': '2026-11-12', 'end_date': '2026-11-13'}),
    'bond_month_boundary': ('data', {'dataset': 'TaiwanStockConvertibleBondMonthlyAnalysis',
                                    'start_date': '2026-05-01', 'end_date': '2026-07-01'}),
    'spread_all_range': ('data', {'dataset': 'TaiwanFuturesSpreadTrading',
                                 'start_date': '2026-09-23', 'end_date': '2026-09-24'}),
    'bond_month_all': ('data', {'dataset': 'TaiwanStockConvertibleBondMonthlyAnalysis',
                               'start_date': '2026-05-01', 'end_date': '2026-09-01'}),
    'bond_month_one': ('data', {'dataset': 'TaiwanStockConvertibleBondMonthlyAnalysis', 'data_id': '13166',
                               'start_date': '2026-05-01', 'end_date': '2026-09-01'}),
    'swap_fixed_all': ('data', {'dataset': 'TaiwanAssetSwapFixedIncomeDaily', 'start_date': '2026-09-23'}),
    'swap_option_all': ('data', {'dataset': 'TaiwanAssetSwapOptionDaily', 'start_date': '2026-09-23'}),
    'broker_all_stocks': ('taiwan_stock_trading_daily_report',
                          {'securities_trader_id': '1020', 'date': '2026-09-24'}),
    'stock_all_brokers': ('taiwan_stock_trading_daily_report',
                          {'data_id': '2330', 'date': '2026-09-24'}),
}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--probe', choices=PROBES, action='append', required=True)
    parser.add_argument('--root', type=Path, default=Path('data_finmind'))
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    load_env_file(Path('.env'), allowed_names=('FINMIND_TOKEN',))
    token = os.environ.get('FINMIND_TOKEN', '').strip()
    report = {'observed_at_utc': datetime.now(UTC).isoformat(), 'queue_writes': 0, 'probes': []}
    cache = args.root / 'diagnostics' / 'call_efficiency'
    with requests.Session() as session:
        account = verified_account(session, token, args.root)
        limiter = rate_limiter(account)
        for name in args.probe:
            endpoint, params = PROBES[name]
            key = hashlib.sha256(json.dumps([endpoint, params], sort_keys=True).encode()).hexdigest()
            result_path = cache / (key + '.json')
            if result_path.exists():
                item = json.loads(result_path.read_bytes())
                item = {**item, 'reused_cached_probe': True}
            else:
                now = datetime.now(UTC)
                budget = backfill_budget(account, args.root,
                    fixed_incremental_requests=fixed_incremental_demand(args.root, now), now=now,
                    priority_pacing_verified=live_priority_ready(args.root, now))
                if not budget['allowed']:
                    report['halted'] = budget['basis']
                    break
                from stockagent.data_sync.cache_capacity import acquisition_dispatch_status
                capacity = acquisition_dispatch_status(args.root.absolute())
                if capacity.get('state') not in {'admitted', 'not_enrolled'}:
                    report['halted'] = capacity.get('reason', 'capacity_unconfirmed')
                    break
                item = {'name': name, 'endpoint': endpoint, 'params': params,
                        'observed_at_utc': now.isoformat(), 'reused_cached_probe': False}
                try:
                    rows = _fetch_rows(session, limiter, args.root, params.get('dataset', endpoint), token, params,
                                       endpoint='https://api.finmindtrade.com/api/v4/' + endpoint,
                                       max_response_bytes=64 * 1024**2)
                    payload = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
                    digest = hashlib.sha256(payload).hexdigest()
                    payload_path = cache / (digest + '.rows.json')
                    atomic_write_bytes(payload_path, payload, durable=True, mode=0o600)
                    days = Counter(str(row.get('date', ''))[:10] for row in rows)
                    item.update(state='nonempty' if rows else 'observed_empty', rows=len(rows),
                                dates=dict(sorted(days.items())), columns=sorted({k for row in rows for k in row}),
                                payload_path=str(payload_path.relative_to(args.root)), payload_sha256=digest,
                                known_ids={field: len({r[field] for r in rows if field in r})
                                           for field in ('stock_id', 'cb_id', 'securities_trader_id')})
                except SourceError as error:
                    item.update(state='request_error', error_code=error.code)
                atomic_write_json(result_path, item)
            report['probes'].append(item)
            atomic_write_json(args.output, report)
            print({key: item[key] for key in ('name', 'state', 'rows', 'error_code', 'reused_cached_probe') if key in item}, flush=True)
            if item.get('error_code') in {'invalid_token', 'ip_banned', 'rate_limited'}:
                break
    atomic_write_json(args.output, report)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
