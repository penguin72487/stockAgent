#!/usr/bin/env python3
"""Read back finite FinLab futures minutes against the official daily source.

This reuses the native receipt/schema validators. Session volume equality is
not a complete-tape, PIT or fill proof; a left-labelled minute becomes closed
only at its right boundary and must not supply its close at the left boundary.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, date, datetime, time, timedelta
import json
import math
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

import polars as pl

from downloader.artifact_io import atomic_write_json, sha256_file
from downloader.provider_priority import _finlab_futures_partition, inspect
from stockagent.data.finlab_futures_sdk import read_native_futures_minutes
from stockagent.data.partitioned_parquet import ParquetSource


TAIPEI = ZoneInfo('Asia/Taipei')
SESSION = {'regular': '一般', 'after_hours': '盤後'}


def compare_session(frame: pl.DataFrame, official: list[dict]) -> dict:
    if not official:
        return {'state': 'official_session_not_observed', 'minute_rows': frame.height}
    if len(official) != 1:
        raise ValueError('ambiguous official date/product/month/session')
    expected = official[0]
    volume = int(frame['volume'].sum())
    output = {'minute_rows': frame.height, 'minute_volume_contracts': volume,
              'official_volume_contracts': expected['volume'],
              'official_spread_order_volume': expected['spread_order_volume'],
              'official_source_file': expected['source_file'],
              'official_source_sha256': expected['source_sha256'],
              'state': 'daily_volume_equal' if volume == expected['volume'] else 'daily_volume_differs'}
    if frame.height:
        ordered = frame.sort('timestamp')
        values = {'open': ordered['open'][0], 'close': ordered['close'][-1],
                  'high': ordered['high'].max(), 'low': ordered['low'].min()}
        output['ohlc'] = {key: {'minute_aggregate': value, 'official': expected[key],
            'equal_within_1e_minus_9': (math.isclose(value, expected[key], rel_tol=0, abs_tol=1e-9)
                                       if expected[key] is not None else None)}
                          for key, value in values.items()}
    return output


def clock_candidates(frame: pl.DataFrame, day: date) -> dict:
    regular = frame.filter((pl.col('session') == 'regular') & (pl.col('volume') > 0)).sort('timestamp')
    result = {}
    for label, clock in (('0845', time(8, 45)), ('0900', time(9))):
        cutoff = datetime.combine(day, clock, TAIPEI)
        known = regular.filter(pl.col('timestamp') + timedelta(minutes=1) <= cutoff)
        result[label] = {'closed_positive_minutes': known.height,
            'session_first_open_from_closed_bar': known['open'][0] if known.height else None,
            'first_open_minute_label': known['timestamp'][0].isoformat() if known.height else None}
    return result


def audit_partition(root: Path, key: str, day: date, official: dict, *, regular_fact=None,
                    after_hours_fact=None) -> dict:
    frame, receipt = read_native_futures_minutes(root, key, day)
    path, payload = Path(receipt['receipt_path']), Path(receipt['data_path'])
    product, month = key.split(':', 1)[1].split('_', 1)
    sessions = {}
    for name, official_name in SESSION.items():
        observed = frame.filter(pl.col('session') == name)
        expected = official.get((day, product, month, official_name), [])
        if observed.height or expected:
            sessions[name] = compare_session(observed, expected)
    for name, fact in (('regular', regular_fact), ('after_hours', after_hours_fact)):
        if fact is None or name not in sessions:
            continue
        observed_volume = int(frame.filter(pl.col('session') == name)['volume'].sum())
        expected_volume = fact['outright_volume']
        sessions[name]['outright_reconciliation'] = {
            'official_total_volume': fact['official_volume'],
            'spread_leg_volume': fact['spread_leg_volume'],
            'block_volume': fact['block_volume'],
            'official_outright_volume': expected_volume,
            'minute_volume_contracts': observed_volume,
            'state': ('unknown_official_outright_volume' if expected_volume is None else
                      'outright_volume_equal' if observed_volume == expected_volume else 'outright_volume_differs')}
    clocks = clock_candidates(frame, day)
    if sha256_file(path) != receipt['receipt_sha256'] or sha256_file(payload) != receipt['sha256']:
        raise ValueError('native source changed during readback')
    return {'dataset': key, 'date': day.isoformat(), 'product': product, 'contract': month,
            'status': 'native_source_verified', 'rows': frame.height, 'sessions': sessions,
            'clock_candidates': clocks, 'source_checked_at_utc': receipt['source_checked_at_utc'],
            'receipt_path': str(path), 'receipt_sha256': sha256_file(path),
            'parquet_path': str(payload), 'parquet_sha256': receipt['sha256']}


def official_sessions(path: Path, selected: list[tuple[str, date]]) -> dict:
    """Read only the requested contract identities from the pinned daily source."""
    identity = ('date', 'product', 'contract')
    keys = pl.DataFrame([(day, *key.split(':', 1)[1].split('_', 1)) for key, day in selected],
                        schema={'date': pl.Date, 'product': pl.String, 'contract': pl.String}, orient='row')
    dates = keys['date'].unique().implode()
    with ParquetSource(path) as snapshot:
        rows = (snapshot.scan().filter(pl.col('date').is_in(dates))
                .select(*identity, 'session', 'volume', 'spread_order_volume', 'open',
                        'high', 'low', 'close', 'source_file', 'source_sha256')
                .join(keys.lazy(), on=identity, how='semi')
                .collect(engine='streaming'))
    result = {}
    for row in rows.iter_rows(named=True):
        key = (row['date'], row['product'], row['contract'], row['session'])
        result.setdefault(key, []).append(row)
    return result


def audit(root: Path, manifest_path: Path, requests: list[str], *,
          regular_evidence_dir: Path | None = None, block_manifest: Path | None = None,
          include_after_hours: bool = False) -> dict:
    root = root.resolve()
    observed = datetime.now(UTC)
    if not requests or len(requests) != len(set(requests)):
        raise ValueError('distinct finite request IDs required')
    if (regular_evidence_dir is None) != (block_manifest is None):
        raise ValueError('regular reconciliation requires both an output directory and original block evidence')
    if include_after_hours and regular_evidence_dir is None:
        raise ValueError('after-hours reconciliation requires explicit source evidence')
    items, snapshots = {}, []
    for request_id in requests:
        native = inspect(root, request_id, now=observed)
        if native['provider'] != 'finlab':
            raise ValueError('not a FinLab priority request')
        snapshots.append({'request_id': request_id, 'states': dict(Counter(x['state'] for x in native['items']))})
        for item in native['items']:
            dataset, partition = json.loads(item['key'])
            key = _finlab_futures_partition({'dataset': dataset, 'partition': partition})
            # A later snapshot may find a just-completed duplicate request.
            if key not in items or item['state'] == 'downloaded_unverified_for_pit':
                items[key] = item
    source_bytes = manifest_path.read_bytes()
    source = json.loads(source_bytes)['all_futures_daily']
    daily_path = Path(source['path'])
    if sha256_file(daily_path) != source['sha256']:
        raise ValueError('official source differs from manifest')
    selected = sorted(key for key, item in items.items() if item['state'] == 'downloaded_unverified_for_pit')
    if not selected:
        raise ValueError('no native minute receipts to audit')
    regular_facts, regular_proof, night_facts, night_proof = {}, None, {}, None
    if regular_evidence_dir is not None:
        from stockagent.data.tw_stock_futures_repair import official_day_evidence, apply_block_evidence
        from scripts.check_acquisition_capacity import priority_dispatch_status
        destination = regular_evidence_dir.resolve()
        workspace = Path(__file__).resolve().parents[1]
        if (not destination.is_relative_to(workspace / 'data_tw_index_futures')
                or destination.exists() or regular_evidence_dir.is_symlink()):
            raise ValueError('choose a new data_tw_index_futures evidence directory')
        ancestor = destination.parent
        while not ancestor.exists():
            ancestor = ancestor.parent
        capacity = priority_dispatch_status(ancestor)
        if capacity.get('state') not in {'admitted', 'not_enrolled'}:
            raise ValueError('regular evidence capacity not admitted')
        keys = pl.DataFrame([{'date': day, 'physical_contract': key.split(':', 1)[1].replace('_', ':')}
                             for key, day in selected])
        facts = official_day_evidence(manifest_path, keys, destination,
                                      allow_unreported_volume=True).with_columns(
            pl.col('physical_contract').str.split_exact(':', 1).struct.field('field_0').alias('product'),
            pl.col('physical_contract').str.split_exact(':', 1).struct.field('field_1').alias('contract'))
        block_sha = sha256_file(block_manifest)
        facts, _ = apply_block_evidence(facts, block_manifest)
        if sha256_file(block_manifest) != block_sha:
            raise ValueError('block source manifest changed during readback')
        regular_facts = {(row['date'], row['product'], row['contract']): row for row in facts.to_dicts()}
        proof_path = destination / 'official_evidence_manifest.json'
        regular_proof = {'official_evidence_manifest': str(proof_path),
            'official_evidence_manifest_sha256': sha256_file(proof_path),
            'block_manifest': str(block_manifest), 'block_manifest_sha256': block_sha,
            'compiler_sha256': sha256_file(workspace / 'stockagent/data/tw_stock_futures_repair.py'),
            'capacity': capacity, 'scope': 'regular_session_only_complete_spread_legs_and_dated_block_inventory'}
        if include_after_hours:
            night_dir = destination / 'after_hours'
            night = official_day_evidence(manifest_path, keys, night_dir,
                allow_unreported_volume=True, market_session='盤後').with_columns(
                pl.col('physical_contract').str.split_exact(':', 1).struct.field('field_0').alias('product'),
                pl.col('physical_contract').str.split_exact(':', 1).struct.field('field_1').alias('contract'))
            night, _ = apply_block_evidence(night, block_manifest, market_session='盤後')
            if sha256_file(block_manifest) != block_sha:
                raise ValueError('block source manifest changed during after-hours readback')
            night_facts = {(row['date'], row['product'], row['contract']): row for row in night.to_dicts()}
            night_path = night_dir / 'official_evidence_manifest.json'
            night_proof = {**regular_proof, 'official_evidence_manifest': str(night_path),
                'official_evidence_manifest_sha256': sha256_file(night_path),
                'scope': 'after_hours_only_complete_spread_legs_and_dated_block_inventory'}
    official = official_sessions(daily_path, selected)
    results = []
    for key, day in selected:
        try:
            product, month = key.split(':', 1)[1].split('_', 1)
            fact = regular_facts.get((day, product, month))
            results.append(audit_partition(root, key, day, official, regular_fact=fact,
                                           after_hours_fact=night_facts.get((day, product, month))))
        except (OSError, ValueError, KeyError, TypeError, pl.exceptions.PolarsError) as error:
            results.append({'dataset': key, 'date': day.isoformat(), 'status': 'source_readback_failed',
                            'error': str(error)[:300]})
    if manifest_path.read_bytes() != source_bytes or sha256_file(daily_path) != source['sha256']:
        raise ValueError('official source changed during audit')
    verified = [row for row in results if row['status'] == 'native_source_verified']
    return {'contract': ('finlab_futures_minutes_official_session_readback_v2' if include_after_hours
                         else 'finlab_futures_minutes_official_session_readback_v1'),
        'selection_started_at_utc': observed.isoformat(), 'completed_at_utc': datetime.now(UTC).isoformat(),
        'requests': snapshots, 'unique_requested_partitions': len(items), 'selected_receipts': len(selected),
        'verified_receipts': len(verified), 'failed_receipts': len(results) - len(verified),
        'verified_rows': sum(row['rows'] for row in verified),
        'session_states': dict(Counter(session['state'] for row in verified for session in row['sessions'].values())),
        'regular_outright_states': dict(Counter(row['sessions']['regular']['outright_reconciliation']['state']
            for row in verified if 'outright_reconciliation' in row['sessions'].get('regular', {}))),
        'regular_reconciliation_proof': regular_proof,
        'after_hours_outright_states': dict(Counter(row['sessions']['after_hours']['outright_reconciliation']['state']
            for row in verified if 'outright_reconciliation' in row['sessions'].get('after_hours', {}))),
        'after_hours_reconciliation_proof': night_proof,
        'closed_bar_reference_candidates': {clock: sum(row['clock_candidates'][clock]['closed_positive_minutes'] > 0
                                                       for row in verified) for clock in ('0845', '0900')},
        'official_manifest': str(manifest_path), 'official_manifest_sha256': sha256_file(manifest_path),
        'official_daily_sha256': source['sha256'], 'audit_sha256': sha256_file(Path(__file__)),
        'results': results, 'provider_calls': 0, 'training_admitted': False,
        'limitations': ['Volume equality alone does not prove complete or identical ticks.',
            'Official total/spread/block scopes differ; only an explicit canonical spread/block proof reconciles regular volume.',
            'Each session needs its own explicit spread/block evidence; no cross-session price or volume substitution.',
            'A minute uses its right boundary for closed-bar observation; historical publication latency remains unverified.',
            'Missing prior opening/carry references remain unknown; no synthetic price or executable fill is injected.']}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path('data_finlab'))
    parser.add_argument('--official-manifest', type=Path, default=Path('data_tw_index_futures/manifest.json'))
    parser.add_argument('--request-id', action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--regular-evidence-dir', type=Path)
    parser.add_argument('--block-manifest', type=Path)
    parser.add_argument('--include-after-hours', action='store_true')
    args = parser.parse_args()
    if args.output.exists() or args.output.is_symlink():
        raise FileExistsError('preserve earlier readbacks')
    result = audit(args.root, args.official_manifest, args.request_id,
                   regular_evidence_dir=args.regular_evidence_dir, block_manifest=args.block_manifest,
                   include_after_hours=args.include_after_hours)
    atomic_write_json(args.output, result)
    print(json.dumps({k: v for k, v in result.items() if k not in {'results', 'requests', 'limitations'}}))


if __name__ == '__main__':
    main()
