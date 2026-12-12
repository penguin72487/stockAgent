#!/usr/bin/env python3
"""Recheck previously audited missing option keys against current native receipts.

This reads the original, hash-pinned gap inventories and the canonical current
whole-market objects. It makes no provider calls and does not rewrite either
generation. A new receipt is not assumed to have repaired its old gaps.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import UTC, date, datetime
import hashlib
import json
from pathlib import Path

import polars as pl

from downloader.artifact_io import atomic_write_json, sha256_file
from scripts.audit_taifex_option_contract_presence import KEYS, audit_day
from scripts.audit_taifex_option_daily_tick_coverage import receipt_status
from scripts.run_finmind_option_conflict_wait import corrected_contract_readbacks


CONTRACT = 'finmind_option_prior_gap_current_receipt_readback_v1'


def refresh_day(day: str, previous: dict, expected: pl.DataFrame, root: Path,
                prior_result: dict | None = None) -> dict:
    source = receipt_status(date.fromisoformat(day), root, verify_payload_sha=True)
    row = {'date': day, 'finmind_status': source['status'],
           'finmind_receipt_path': source.get('receipt_path', ''),
           'finmind_receipt_sha256': source.get('receipt_sha256', ''),
           'finmind_parquet_path': source.get('parquet_path', ''),
           'finmind_parquet_sha256': source.get('parquet_sha256', '')}
    count = expected.select(KEYS).unique().height
    if (prior_result is not None and source['status'] == 'complete_payload_sha_verified'
            and prior_result.get('source_status') == 'contract_key_readback_verified'
            and prior_result.get('finmind_receipt_sha256') == source['receipt_sha256']
            and prior_result.get('finmind_parquet_sha256') == source['parquet_sha256']
            and prior_result.get('previous_receipt_sha256') == previous['receipt']
            and prior_result.get('previous_missing_keys') == count):
        return {**prior_result, **row, 'verification_path': 'reused_verified_identical_generation'}
    checked, missing = audit_day(row, root, expected)
    verified = checked['source_status'] == 'contract_key_readback_verified'
    return {**row, **checked, 'previous_receipt_sha256': previous['receipt'],
            'receipt_generation_changed': (source['receipt_sha256'] != previous['receipt']
                                           if source.get('receipt_sha256') else None),
            'previous_missing_keys': count,
            'now_present_keys': count - checked['missing_contracts'] if verified else None,
            'still_missing_keys': checked['missing_contracts'] if verified else None,
            'missing_key_evidence': missing if verified else None,
            'verification_path': 'fresh_comparison' if verified else 'unverified'}


def audit(root: Path, previous_paths: list[Path], workers: int = 4, *,
          reuse_readback: Path | None = None, reuse_readback_sha256: str | None = None) -> dict:
    if not 1 <= workers <= 16:
        raise ValueError('workers must be in 1..16')
    root = root.resolve()
    previous, pins = corrected_contract_readbacks(root, previous_paths)
    reusable = {}
    if (reuse_readback is None) != (reuse_readback_sha256 is None):
        raise ValueError('reuse requires a readback path and an independent SHA-256 pin')
    if reuse_readback is not None:
        reuse_readback = reuse_readback.resolve(strict=True)
        body = reuse_readback.read_bytes()
        if hashlib.sha256(body).hexdigest() != reuse_readback_sha256:
            raise ValueError('prior current-generation audit has changed')
        saved = json.loads(body)
        if (saved.get('contract') != CONTRACT or saved.get('finmind_root') != str(root)
                or saved.get('input_sha256') != pins):
            raise ValueError('prior current-generation audit uses different original inputs')
        reusable = {row['date']: row for row in saved['results']}
        if len(reusable) != len(saved['results']):
            raise ValueError('prior current-generation audit contains duplicate dates')
    expected = {}
    for path in previous_paths:
        summary = json.loads(path.read_bytes())
        source = Path(summary['missing_inventory'])
        if pins.get(str(source.resolve())) != summary['missing_inventory_sha256']:
            raise ValueError('missing inventory is not part of the verified source proof')
        with source.open(newline='', encoding='utf-8') as handle:
            for row in csv.DictReader(handle):
                expected.setdefault(row['date'], []).append(row)
    selected = sorted(day for day, old in previous.items() if old['verified'] and old['keys'])
    if not selected:
        raise ValueError('no verified prior gaps to recheck')
    frames = {}
    for day in selected:
        frame = pl.DataFrame(expected[day]).select(
            *[pl.col(key).cast(pl.Float32) if key == 'strike' else pl.col(key) for key in KEYS],
            pl.col('session'))
        if set(frame.select(KEYS).unique().iter_rows()) != previous[day]['keys']:
            raise ValueError('gap inventory keys differ from validated prior audit')
        frames[day] = frame
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = []
        for result in pool.map(lambda day: refresh_day(day, previous[day], frames[day], root, reusable.get(day)), selected):
            results.append(result)
            if len(results) % 50 == 0:
                print(json.dumps({'readback_days': len(results), 'total_days': len(selected)}), flush=True)
    if any(sha256_file(Path(path)) != digest for path, digest in pins.items()):
        raise ValueError('original gap evidence changed during current readback')
    if reuse_readback is not None and sha256_file(reuse_readback) != reuse_readback_sha256:
        raise ValueError('prior current-generation audit changed during current readback')
    verified = [row for row in results if row['now_present_keys'] is not None]
    return {'contract': CONTRACT,
            'observed_at_utc': datetime.now(UTC).isoformat(), 'finmind_root': str(root),
            'input_sha256': pins, 'audit_sha256': sha256_file(Path(__file__)),
            'days': len(results), 'verified_days': len(verified),
            'source_states': dict(Counter(row['source_status'] for row in results)),
            'verification_paths': dict(Counter(row['verification_path'] for row in results)),
            'reused_audit': {'path': str(reuse_readback), 'sha256': reuse_readback_sha256}
                            if reuse_readback is not None else None,
            'prior_missing_keys': sum(row['previous_missing_keys'] for row in results),
            'verified_scope_keys': sum(row['previous_missing_keys'] for row in verified),
            'now_present_keys': sum(row['now_present_keys'] for row in verified),
            'still_missing_keys': sum(row['still_missing_keys'] for row in verified),
            'unverified_scope_keys': sum(row['previous_missing_keys'] for row in results
                                         if row['now_present_keys'] is None),
            'results': results, 'provider_calls': 0, 'training_ready': False,
            'limitations': ['Only prior verified gaps are rechecked, not the full contract universe.',
                           'Comparison retains the prior float32 strike precision and natural-day grain.',
                           'Key presence does not prove positive trade, session, opening, PIT or execution.',
                           'Unknown/empty/invalid current sources are unverified, never zero remaining gaps.']}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path('data_finmind/complement'))
    parser.add_argument('--previous-readback', type=Path, action='append', required=True)
    parser.add_argument('--workers', type=int, default=4)
    parser.add_argument('--reuse-readback', type=Path)
    parser.add_argument('--reuse-readback-sha256')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists() or args.output.is_symlink():
        raise FileExistsError('preserve prior readbacks; choose a new output')
    result = audit(args.root, args.previous_readback, args.workers, reuse_readback=args.reuse_readback,
                   reuse_readback_sha256=args.reuse_readback_sha256)
    atomic_write_json(args.output, result)
    print(json.dumps({k: v for k, v in result.items()
                      if k not in {'results', 'input_sha256', 'limitations'}}, ensure_ascii=False))


if __name__ == '__main__':
    main()
