#!/usr/bin/env python3
"""Reconcile a bounded futures quarantine against the current FinMind originals."""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from hashlib import sha256
import json
from pathlib import Path
import sys
import time

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data.polars_io import read_parquet
from stockagent.data.tw_futures_finmind_ticks import (
    normalize_bulk_stock_ticks, pin_bulk_tick_inventory, read_bulk_stock_tick_day,
)

CONTRACT = 'tw_futures_residual_finmind_native_audit_v1'
KEYS = ('date', 'physical_contract')
TICK = 'TaiwanFuturesTick'
MINUTE = 'TaiwanFuturesKBar'


def read_native(root: Path, dataset: str, day: date, product: str = '') -> tuple[pl.DataFrame | None, dict]:
    """Read the existing owner's exact, content-addressed response."""
    scope = sha256(product.encode()).hexdigest()[:12] if product else 'all'
    receipt = root / 'receipts' / dataset / scope / f'{day}.json'
    if not receipt.is_file():
        return None, {'status': 'no_retained_receipt'}
    raw = receipt.read_bytes()
    row = json.loads(raw)
    if (row.get('dataset'), row.get('data_id'), row.get('partition')) != (dataset, product, str(day)):
        raise ValueError(f'native receipt identity differs for {dataset}, {product}, {day}')
    entry = {"receipt": str(receipt), "receipt_sha256": sha256(raw).hexdigest(),
             "status": row['status'], "fetched_at_utc": row.get('fetched_at_utc')}
    frame = None
    if row['status'] == 'complete':
        payload = (root / row['parquet_path']).resolve()
        if not payload.is_relative_to(root) or sha256_file(payload) != row['sha256']:
            raise ValueError('native futures payload differs from receipt')
        frame = read_parquet(payload)
        if (frame.height != row['rows'] or frame.filter(pl.col('date').is_null()
                | (pl.col('date').cast(pl.String).str.slice(0, 10) != str(day))).height
                or (product and set(frame['futures_id']) != {product})):
            raise ValueError('native futures payload contains unexpected rows, products or dates')
        entry.update(payload=str(payload), payload_sha256=row['sha256'], rows=frame.height)
    elif row['status'] != 'observed_empty' or row.get('rows') != 0:
        raise ValueError(f'expected a native complete or observed-empty receipt for {receipt}')
    if receipt.read_bytes() != raw:
        raise ValueError('native futures receipt changed during readback')
    return frame, entry


def minute_keys(frame: pl.DataFrame | None, product: str) -> pl.DataFrame | None:
    if frame is None:
        return None
    columns = ('contract_date', 'minute', 'open', 'high', 'low', 'close', 'volume')
    return frame.filter(pl.col('futures_id') == product).select(*columns).sort(*columns)


def audit_day(root: Path, item: dict, facts: pl.DataFrame) -> dict:
    day = date.fromisoformat(item['date'])
    _, whole, _ = read_bulk_stock_tick_day(item, facts, asset_scope='all_twd')
    minute, minute_pin = read_native(root, MINUTE, day)
    checked = []
    for (product,), expected in facts.group_by('product'):
        direct, direct_pin = read_native(root, TICK, day, product)
        direct_minute, direct_minute_pin = read_native(root, MINUTE, day, product)
        market_bars, product_bars = minute_keys(minute, product), minute_keys(direct_minute, product)
        if product_bars is None:
            minute_comparison = direct_minute_pin['status']
        else:
            minute_comparison = ('same_minute_rows' if market_bars is not None and market_bars.equals(product_bars)
                                 else 'different_minute_rows_review_required')
        counts = whole.join(expected.select(*KEYS), on=KEYS, how='semi')
        candidate = counts.select(*KEYS, 'contract', 'tick_volume', 'verified', 'outright_volume')
        if market_bars is not None:
            bar_stats = market_bars.group_by('contract_date').agg(
                pl.col('minute').max().alias('market_minute_last_clock'),
                pl.col('volume').sum().alias('market_minute_reported_volume'))
            candidate = candidate.join(bar_stats, left_on='contract', right_on='contract_date',
                                       how='left', validate='m:1')
        if direct is not None:
            _, comparison, _ = normalize_bulk_stock_ticks(direct, day=day, expected=expected,
                source_sha256=direct_pin['payload_sha256'], asset_scope='all_twd', price_representation='native_decimal')
            independent = comparison.select(*KEYS, pl.col('tick_volume').alias('direct_tick_volume'),
                                            pl.col('verified').alias('direct_tick_verified'))
            candidate = candidate.join(independent, on=KEYS, how='left', validate='1:1')
        else:
            candidate = candidate.with_columns(pl.lit(None, pl.Int64).alias('direct_tick_volume'),
                                                pl.lit(False).alias('direct_tick_verified'))
        checked.append({'product': product, 'native_product_tick': direct_pin, 'native_product_minute': direct_minute_pin,
                        'minute_comparison': minute_comparison, 'keys': candidate.drop('date').to_dicts()})
    return {'date': str(day), 'native_market_tick': item, 'native_market_minute': minute_pin, 'products': checked}


def audit(root: Path, scope: Path, scope_sha256: str, official: Path, official_sha256: str,
          cutoff: date) -> dict:
    started = time.monotonic()
    root = root.resolve(strict=True)
    pins = {scope: scope_sha256, official: official_sha256}
    if any(sha256_file(path) != digest for path, digest in pins.items()):
        raise ValueError('bounded futures audit input changed')
    residual = read_parquet(scope)
    facts = read_parquet(official).join(residual.select(*KEYS), on=KEYS, how='semi')
    if (not residual.height or residual['date'].max() > cutoff or residual.select(*KEYS).is_duplicated().any()
            or not facts.select(*KEYS).sort(*KEYS).equals(residual.select(*KEYS).sort(*KEYS))):
        raise ValueError('official facts and residual must identify exactly the same dated physical contracts')
    groups = {key[0]: group for key, group in facts.partition_by('date', as_dict=True).items()}
    members = pin_bulk_tick_inventory(root, list(groups))
    with ThreadPoolExecutor(max_workers=6) as workers:
        days = list(workers.map(lambda item: audit_day(root, item, groups[date.fromisoformat(item['date'])]), members))
    products = [row for day in days for row in day['products']]
    rows = [key for row in products for key in row['keys']]
    if len(rows) != residual.height or any(sha256_file(path) != digest for path, digest in pins.items()):
        raise ValueError('bounded futures evidence changed or has a different row count')
    return {'contract': CONTRACT, 'observed_at_utc': datetime.now(UTC).isoformat(),
            'last_completed_session': str(cutoff), 'scope_sha256': scope_sha256, 'official_sha256': official_sha256,
            'contract_days': residual.height, 'dates': len(days), 'product_days': len(products),
            'native_product_tick_statuses': dict(Counter(row['native_product_tick']['status'] for row in products)),
            'product_minute_comparison': dict(Counter(row['minute_comparison'] for row in products)),
            'whole_tick_volume_short_contract_days': sum(row['tick_volume'] < row['outright_volume'] for row in rows),
            'reconciled_contract_days': sum(row['verified'] or row['direct_tick_verified'] for row in rows),
            'provider_calls': 0, 'training_admitted': False, 'wall_seconds': time.monotonic() - started,
            'days': days}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('root', 'scope', 'official', 'output'):
        parser.add_argument(f'--{name}', type=Path, required=True)
    for name in ('scope-sha256', 'official-sha256'):
        parser.add_argument(f'--{name}', required=True)
    parser.add_argument('--cutoff', type=date.fromisoformat, required=True)
    args = parser.parse_args()
    if args.output.exists() or args.output.is_symlink():
        parser.error('use a new readback path')
    result = audit(args.root, args.scope, args.scope_sha256, args.official, args.official_sha256, args.cutoff)
    atomic_write_json(args.output, result)
    print(json.dumps({key: value for key, value in result.items() if key != 'days'}, ensure_ascii=False))


if __name__ == '__main__':
    main()
