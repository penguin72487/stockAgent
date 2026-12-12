#!/usr/bin/env python3
"""Reconcile FinLab minute receipts with an exact quarantined clock scope."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
import json
import math
from pathlib import Path
import sys
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import polars as pl

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from stockagent.data.tw_futures_decision_clock import decision_clock_contract, observed_window_entries
from stockagent.data.tw_stock_futures_history import MINUTE_SCHEMA, _load_official_recovery


def gap_keys(scope: dict) -> dict:
    """Preserve the destination's physical instance, including its generation."""
    residual = scope['uncovered_contract_day_keys']
    matched = scope['intersections']
    if (scope.get('contract') != 'derivatives_v22_clock_gap_crosscheck_v1'
            or scope.get('identity') != 'trade_date_and_corporate_generation_physical_instance'
            or len(matched) != scope.get('intersecting_count')
            or len(residual) + len(matched) != scope.get('gap_count')):
        raise ValueError('expected an exact source-bound futures quarantine readback')
    result, seen = {}, set()
    for day, instance, _ in matched:
        physical, separator, lifecycle = instance.partition('@')
        product, delivery = physical.split(':', 1)
        key = date.fromisoformat(day), product, delivery
        if key in seen or not separator or not lifecycle:
            raise ValueError('inconsistent or ambiguous dated futures identity')
        seen.add(key)
    for day, instance, asset_class, product, delivery in residual:
        day = date.fromisoformat(day)
        physical, separator, lifecycle = instance.partition('@')
        key = day, product, delivery
        if (key in seen or not separator
                or not lifecycle or physical != f'{product}:{delivery}'):
            raise ValueError('inconsistent or ambiguous dated futures identity')
        result[key] = instance, asset_class
        seen.add(key)
    return result


def verified_windows(minutes: pl.DataFrame) -> pl.DataFrame:
    """Use the canonical clock reducer and check closed-minute arithmetic."""
    observations = minutes.select('date', 'physical_contract', 'minute', 'vwap', 'volume').rows()
    results = []
    for clock in ('08:45', '09:00'):
        for window in (1, 300):
            policy = decision_clock_contract(clock, asset_scope='all_twd',
                                             window_minutes=window, quarantine_unknown=True)
            reduced = observed_window_entries(minutes, policy)
            totals = defaultdict(list)
            for day, instance, minute, vwap, volume in observations:
                if policy['window_start_minute'] < minute <= policy['window_end_minute']:
                    totals[day, instance].append((vwap, volume))
            if len(totals) != reduced.height:
                raise ValueError('positive-window cardinality differs from the source minutes')
            for row in reduced.iter_rows(named=True):
                trades = totals[row['date'], row['physical_contract']]
                volume = math.fsum(size for _, size in trades)
                quote = math.fsum(price * size for price, size in trades) / volume
                if row['entry_volume'] != volume or not math.isclose(row['entry_quote'], quote, rel_tol=1e-12):
                    raise ValueError('execution-window volume or VWAP differs from independent arithmetic')
            results.append(reduced.with_columns(pl.lit(clock).alias('decision_time'),
                                                pl.lit(window).alias('window_minutes')))
    return pl.concat(results).sort('date', 'physical_contract', 'decision_time', 'window_minutes')


def build(*, root: Path, audit: Path, audit_sha256: str, quarantine: Path,
          quarantine_sha256: str, candidates: Path, output: Path) -> dict:
    if any(path.exists() or path.is_symlink() for path in (candidates, output)):
        raise FileExistsError('use new candidate and report paths')
    pins = {audit: audit_sha256, quarantine: quarantine_sha256}

    def check_pins() -> None:
        if any(sha256_file(path) != digest for path, digest in pins.items()):
            raise ValueError('a pinned clock candidate input changed')

    check_pins()
    native = json.loads(audit.read_bytes())
    scope = json.loads(quarantine.read_bytes())
    if (native.get('contract') not in {'finlab_futures_minutes_official_session_readback_v1',
                                      'finlab_futures_minutes_official_session_readback_v2'}
            or native.get('training_admitted') is not False
            or native.get('selected_receipts') != len(native['results'])):
        raise ValueError('expected a finite native FinLab session readback')
    identities = gap_keys(scope)
    proof = native['regular_reconciliation_proof']
    official = Path(proof['official_evidence_manifest'])
    block = Path(proof['block_manifest'])
    pins.update({official: proof['official_evidence_manifest_sha256'], block: proof['block_manifest_sha256']})
    check_pins()
    evidence = json.loads(official.read_bytes())
    pins[official.with_name('official_evidence.parquet')] = evidence['sha256']
    check_pins()
    recovery, _, _, _ = _load_official_recovery(SimpleNamespace(official_evidence_dir=official.parent,
                                                               block_evidence_manifest=block,
                                                               finlab_minutes_root=root))
    rows, pieces, visited = [], [], set()
    empty = pl.DataFrame(schema=MINUTE_SCHEMA)
    for source in native['results']:
        product, delivery = source['dataset'].split(':', 1)[1].split('_', 1)
        day = date.fromisoformat(source['date'])
        key = day, product, delivery
        if key not in identities or key in visited:
            raise ValueError('receipt is outside or duplicated in the exact quarantined scope')
        visited.add(key)
        instance, asset_class = identities[key]
        row = {'date': str(day), 'physical_instance': instance, 'asset_class': asset_class,
               'state': source['status']}
        if source['status'] == 'native_source_verified':
            bars, certificate = recovery.recover({'date': day, 'physical_contract': f'{product}:{delivery}',
                'asset_class': asset_class}, empty, {'status': 'missing_receipt'})
            row.update(state=certificate['status'], detail=certificate.get('detail'), bars=bars.height)
            if certificate['status'] == 'minute_verified':
                if (certificate['receipt_sha256'] != source['receipt_sha256']
                        or certificate['source_file_sha256'] != source['parquet_sha256']):
                    raise ValueError('native minute bytes differ from the initial readback')
                row['native_receipt_sha256'] = certificate['receipt_sha256']
                pieces.append(bars.with_columns(pl.lit(instance).alias('physical_contract')))
        rows.append(row)
    windows = verified_windows(pl.concat(pieces) if pieces else empty)
    check_pins()
    atomic_write_parquet(candidates, windows)
    receipt = {'contract': 'finlab_clock_candidates_for_exact_quarantine_v1',
        'observed_at_utc': datetime.now(UTC).isoformat(), 'inputs_sha256': {str(p): h for p, h in pins.items()},
        'implementation_sha256': sha256_file(Path(__file__)), 'quarantined_contract_days': scope['gap_count'],
        'previously_matched_contract_days': scope['intersecting_count'],
        'selected_native_receipts': len(rows), 'state_counts': dict(Counter(r['state'] for r in rows)),
        'verified_candidate_counterparts_including_previous': scope['intersecting_count'] + len(pieces),
        'still_without_verified_minute_candidate': len(identities) - len(pieces),
        'positive_window_counts': {f'{clock}/{window}m': count for clock, window, count in
                                    windows.group_by('decision_time', 'window_minutes').len().sort(
                                        'decision_time', 'window_minutes').iter_rows()},
        'candidate_rows': windows.height, 'candidates': {'path': str(candidates), 'sha256': sha256_file(candidates)},
        'results': rows, 'official_second_opening_reference_verified': False,
        'execution_or_training_admitted': False, 'provider_calls': 0}
    atomic_write_json(output, receipt)
    return receipt


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path('data_finlab'))
    for name in ('audit', 'quarantine', 'candidates', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    for name in ('audit-sha256', 'quarantine-sha256'):
        parser.add_argument('--' + name, required=True)
    result = build(**vars(parser.parse_args()))
    print(json.dumps({k: v for k, v in result.items() if k not in ('results', 'inputs_sha256')}))


if __name__ == '__main__':
    main()
