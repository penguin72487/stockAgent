#!/usr/bin/env python3
"""Prepare the v5 holiday-source exclusion scope without running a backtest or training."""
from __future__ import annotations

import argparse
import csv
from datetime import UTC, date, datetime
import json
import math
from pathlib import Path
import sqlite3
import sys
import tempfile

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from scripts.build_tw_derivative_v5_account_review import pinned
from scripts.download_taifex_rule_history import read_verified_raw
from scripts.tw_futures_early_holiday_evidence import early_holiday_closures
from stockagent.data.tw_futures_account_attachment import (
    _reject_missing_holiday_account_dates,
    _reject_unreviewed_early_holiday_calendars,
)
from stockagent.data.tw_futures_account_calendar import build_futures_account_calendar
from stockagent.data.tw_futures_holiday_account_dates import load_holiday_account_dates
from stockagent.data.tw_index_futures import iter_taifex_daily_csv_streams, parse_taifex_daily_price
from stockagent.data.walkforward import build_expanding_year_folds


# Public holiday valuation clauses reviewed for the prior regular-session
# settlement of an exempt TX contract. 2013–2017 notices give the accounting
# dates but do not state this price rule. The hashes pin the exact language.
TX_PUBLIC_HOLIDAY_RULES = {
    2018: '4df998af7ce3307fc292bd7e10f57980bf1e5ca63107059b8f4b8a94a9480617',
    2019: '868ffceae6b9e37d8cb5a7edcb15fa2d095bd131c42cd7225491aaa9b0b7fffc',
    2020: '9308f0156db1d13afa861dc31490a835c3466ba3309710594ec4f783cdc23699',
    2021: '257228416a73f8dd268c6f811f2b6757f1faaaeac3f69bd829422968762c3e80',
    2022: 'afddc93c31fdea90966d84390fc0d5d5ac883de3c8f9e9430c5c6aa16dbb652f',
    2023: '26ee7c84cf52d4c35f52ff2248f5c1bf0d08af7597063bea41a45ffe59e9df4c',
    2024: 'c62454b7a89fdf28afef79af964251af67b7ce7a2ae2e3d32057e0baef4f3f1f',
    2025: '7c10ec4194b7289bb133f9ec7ab7b7e0f33e5d4e999feb73031d71d0fe792d80',
    2026: '66823944add2c0f8112a015c5c16fa8f16fb123a66539e786f61db0c71732056',
}
TX_EXEMPTION_NOTICES = {
    '10603002751': '9a02a83b6001e1e2d297f750f0aafac7dcbeaeca1b46184c88a97317bf423b0e',
    '11003004281': '2b6905894088484844f408a87c01c9c74d8639cae83751a524a7ae7acdc9fe72',
    '11103006421': '5913a34f1e091d65847146428bee422ffab4a05e43da5023aca9a873d5b82233',
    '1120302239': 'cef4e406dbaf2038ceb4dd120b91737942ab248fc09fd0b91b7f349f3b209f7a',
    '1130302280': 'a2a9151c0ea9e33050a2574296c9b210b20e70fdfd3cfb879e228761aaaf6835',
    '11403005631': '8ec82ecbb8163f7967bf590564a7e49994ca8f6ebc79a91b9a559ab446057dbe',
}


def tx_exemption_notices(rules_root: Path) -> list[dict]:
    """Bind the original exemption and dated continuation tables in the public archive."""
    source = []
    with sqlite3.connect(f'file:{rules_root}/state/queue.sqlite3?mode=ro', uri=True) as conn:
        conn.row_factory = sqlite3.Row
        for number, content_digest in TX_EXEMPTION_NOTICES.items():
            matches = conn.execute("""SELECT d.*, a.published_date FROM documents d
                JOIN announcements a ON a.url=d.url WHERE d.url LIKE ? AND d.content_sha256=?
                AND a.title LIKE '%豁免%沖銷%' AND d.state='complete'""", (f'%{number}%.pdf', content_digest)).fetchall()
            if len(matches) != 1 or not read_verified_raw(rules_root, matches[0]).startswith(b'%PDF-'):
                raise ValueError(f'missing reviewed TAIFEX exemption original {number}')
            row = matches[0]
            source.append({'notice_number': number, 'published_date': row['published_date'],
                'url': row['url'], 'path': str(rules_root / row['raw_path']),
                'sha256': row['raw_sha256'], 'content_sha256': row['content_sha256']})
    return source


def read_tx_settlement(archive: Path, day: date, contract: str) -> dict:
    wanted_day = (day.isoformat(), f'{day.year}-{day.month}-{day.day}')
    matches = []
    for stream, member, _ in iter_taifex_daily_csv_streams(archive):
        for ordinal, row in enumerate(csv.DictReader(stream), 1):
            if (row.get('契約') or '').strip() != 'TX' or (row.get('到期月份(週別)') or '').strip() != contract:
                continue
            if (row.get('交易日期') or '').strip().replace('/', '-') not in wanted_day:
                continue
            if (row.get('交易時段') or '一般').strip() != '一般':
                continue
            price = parse_taifex_daily_price(row.get('結算價'))
            matches.append({'price': price, 'archive_member': member, 'source_record_ordinal': ordinal})
    if len(matches) != 1 or not math.isfinite(matches[0]['price']) or matches[0]['price'] <= 0:
        raise ValueError(f'expected one positive exact TX daily settlement for {day}/{contract}')
    return matches[0]


def market_segments(calendar: pl.DataFrame, closures: list[tuple[date, date, tuple[date, ...]]]) -> tuple[pl.DataFrame, list[dict]]:
    """Preserve all decision dates and prohibit carry across an excluded account gap."""
    market_days = calendar.filter(~pl.col('accounting_only_date'))['date'].to_list()
    boundaries = {day: index for index, day in enumerate(market_days)}
    cuts = [0]
    for last, reopening, account_days in closures:
        before, after = boundaries[last], boundaries[reopening]
        if after != before + 1 or not all(last < day < reopening for day in account_days):
            raise ValueError('holiday gap violates the exact exchange calendar')
        cuts.append(after)
    cuts.append(len(market_days))
    if sorted(set(cuts)) != cuts:
        raise ValueError('overlapping, empty or unordered holiday-gap segments')

    records, segments = [], []
    all_days = np.asarray(calendar['date'].to_list(), dtype='datetime64[D]')
    account_only = np.asarray(calendar['accounting_only_date'].to_list(), dtype=bool)
    for index, (start, stop) in enumerate(zip(cuts[:-1], cuts[1:], strict=True), 1):
        days = market_days[start:stop]
        dates = np.asarray(days, dtype='datetime64[D]')
        rebuilt = build_futures_account_calendar(dates, all_days, account_only)
        _reject_unreviewed_early_holiday_calendars(dates)
        _reject_missing_holiday_account_dates(calendar, dates)
        if np.any(rebuilt.account_only_mask) or not np.array_equal(rebuilt.dates, dates):
            raise ValueError('excluded account-day nodes leaked into a continuous market segment')
        segments.append({'segment': index, 'first_session': str(days[0]),
                         'last_session': str(days[-1]), 'sessions': len(days)})
        records.extend({'date': day, 'segment': index, 'new_account_required': offset == 0}
                       for offset, day in enumerate(days))
    return pl.DataFrame(records), segments


def build(*, evidence: Path, data_output: Path, report: Path) -> dict:
    if data_output.exists() or report.exists():
        raise FileExistsError('preserve earlier scope generations')
    data = ROOT / 'data_tw_index_futures'
    rules_root = ROOT / 'data_taifex_public_history/rules'
    review_path = evidence / 'v5-account-review-20261122-v1.json'
    source_limits = evidence / 'v5-tej-recovery-and-source-limits-20261122-v2.json'
    market_path = evidence / 'v5-tx-full-period-market-event-join-20261122-v1.json'
    terminal_path = evidence / 'holiday-32-official-terminal-source-readback-20261122-v1.json'
    market_manifest = json.loads(market_path.read_bytes())
    review = json.loads(review_path.read_bytes())
    terminal = json.loads(terminal_path.read_bytes())
    market_input = pinned(market_manifest['market_event_inputs'])
    calendar_path = pinned(review['outputs']['account_calendar'])
    worklist_path = pinned(review['outputs']['holiday_valuation_worklist'])
    daily_manifest = data / 'manifest.json'
    daily_receipts = {str(Path(row['path']).resolve()): row
                      for row in json.loads(daily_manifest.read_bytes())['receipts']}
    pins = {path: sha256_file(path) for path in (review_path, market_path, market_input, calendar_path,
                                                worklist_path, source_limits, terminal_path, daily_manifest,
                                                Path(__file__).resolve())}
    exemption = tx_exemption_notices(rules_root)
    pins.update({Path(item['path']): item['sha256'] for item in exemption})

    calendar = pl.read_parquet(calendar_path).sort('date')
    worklist = pl.read_parquet(worklist_path)
    tx_days = {row['date']: row for row in pl.read_parquet(market_input).iter_rows(named=True)}
    if len(tx_days) != market_manifest['market_sessions']:
        raise ValueError('market-day identities changed')
    holiday_source = load_holiday_account_dates(
        data / 'preparation_sources/universe765_repair_20261027_v1/holiday_account_dates_v1', workspace=ROOT)
    periods = json.loads(holiday_source.manifest_path.read_bytes())['periods']
    holiday_hashes = {date.fromisoformat(item['last_session']): item['content_sha256'] for item in periods}
    calendar_bounds, early_pins = early_holiday_closures(rules_root)
    early = json.loads(source_limits.read_bytes())['source_limits_and_affected_periods']['2011_2012_spring_festival']
    target_dates = [date.fromisoformat(value) for value in early['inner_candidate_account_dates']]
    closure_bounds = list(holiday_source.periods)
    for last, reopening in ([date.fromisoformat(v) for v in interval] for interval in early['market_intervals']):
        if calendar_bounds[reopening] != last:
            raise ValueError('historic market closure endpoints changed')
        closure_bounds.append((last, reopening, tuple(day for day in target_dates if last < day < reopening)))
    closure_bounds.sort()
    all_targets = [day for _, _, dates in closure_bounds for day in dates]
    if set(map(str, all_targets)) != set(terminal['target_dates']):
        raise ValueError('the terminal-source audit does not cover the exact holiday request')
    pins[holiday_source.manifest_path] = holiday_source.fingerprint
    pins.update(dict(holiday_source.pinned_files))
    pins.update({Path(ref['path']): ref['sha256'] for ref in early_pins})

    entries = {}
    market_days, segments = market_segments(calendar, closure_bounds)
    for tag in ('0845', '0900'):
        path = pinned(review['outputs'][f'eligible_prior_listing_{tag}'])
        pins[path] = sha256_file(path)
        frame = pl.read_parquet(path, columns=['date', 'physical_contract'])
        if frame.is_empty() or frame.is_duplicated().any():
            raise ValueError(f'dated entry candidate axis ambiguous at {tag}')
        entries[tag] = frame.join(market_days, on='date', how='left', validate='m:1')
        if entries[tag]['segment'].null_count():
            raise ValueError(f'entry candidate outside exchange calendar at {tag}')
    expected_market_dates = set(market_days['date'].to_list())
    if expected_market_dates != set(tx_days):
        raise ValueError('segmented market dates differ from the source-bound TX tape')

    work_counts = dict(worklist.group_by('date').len().iter_rows())
    tx_rows = worklist.filter(pl.col('product') == 'TX')
    if tx_rows.select('date', 'contract').is_duplicated().any():
        raise ValueError('dated TX worklist has an ambiguous physical contract')
    tx_scope = {(row['date'], row['contract']): row['physical_contract'] for row in tx_rows.to_dicts()}
    terminal_rows = {date.fromisoformat(item['settlement_date']) for item in terminal['normalized_date_matches']}
    records = []
    for before, after, accounts in closure_bounds:
        tx = tx_days[before]
        month = tx['end_contract']
        if tx_days[after]['contract'] != month:
            raise ValueError(f'TX held month changes without a sourced transaction during {before}–{after}')
        year = before.year
        new_archive = data / ('raw/ranges/2026-02-01_2026-02-28_all.csv' if year == 2026 else f'raw/annual/{year}_fut.zip')
        archive_receipt = daily_receipts[str(new_archive)]
        archive = pinned(archive_receipt)
        pins[archive] = archive_receipt['sha256']
        daily = read_tx_settlement(archive, before, month)
        if tx['held_close_settlement_mark'] != daily['price']:
            raise ValueError(f'prior official daily settlement differs from the same held TX month: {before}')
        rule = TX_PUBLIC_HOLIDAY_RULES.get(year)
        if rule is not None and holiday_hashes.get(before) != rule:
            raise ValueError(f'exchange holiday-price rule differs for {before}')
        category = max((notice for notice in exemption if notice['published_date'] < str(before)),
                       key=lambda notice: notice['published_date'], default=None)
        if rule is not None and category is None:
            raise ValueError(f'missing preholiday TX exemption evidence for {before}')
        for day in accounts:
            physical = tx_scope.get((day, month))
            if rule is not None and physical is None:
                raise ValueError(f'public rule has no matching dated TX physical identity: {day}')
            records.append({'account_date': day, 'last_market_date': before, 'next_market_date': after,
                'exchange_processing_day_documented': before in holiday_hashes,
                'tx_held_month': month, 'tx_physical_contract': physical,
                'prior_tx_official_daily_settlement': daily['price'],
                'public_tx_holiday_valuation': daily['price'] if rule is not None else None,
                'holiday_rule_sha256': rule,
                'tx_exemption_notice_sha256': category['content_sha256'] if rule is not None else None,
                'daily_source_path': str(archive),
                'daily_source_sha256': archive_receipt['sha256'], 'daily_source_member': daily['archive_member'],
                'daily_source_row': daily['source_record_ordinal'],
                'potential_nonterminal_futures_keys': work_counts.get(day),
                'official_terminal_date_row_present': day in terminal_rows,
                'excluded_from_continuous_account': True})

    source_rows = pl.DataFrame(records).sort('account_date')
    if source_rows['account_date'].is_duplicated().any() or source_rows.height != len(all_targets):
        raise ValueError('holiday scope is incomplete or ambiguous')
    folds = build_expanding_year_folds(np.asarray(market_days['date'].to_list(), dtype='datetime64[D]'), min_train_years=1)
    segment_ids = np.asarray(market_days['segment'].to_list())
    if any(sha256_file(path) != digest for path, digest in pins.items()):
        raise ValueError('holiday sources changed during preparation')
    data_output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=data_output.parent) as staging:
        temporary = Path(staging) / 'scope'
        temporary.mkdir()
        tables = {'excluded_account_days': source_rows, 'market_decision_segments': market_days}
        outputs = {}
        for name, frame in tables.items():
            path = temporary / f'{name}.parquet'
            atomic_write_parquet(path, frame, durable=True)
            outputs[name] = {'path': str(data_output / path.name), 'sha256': sha256_file(path), 'rows': frame.height}
        result = {'contract': 'tw_futures_existing_source_holiday_research_scope_v1',
            'observed_at_utc': datetime.now(UTC).isoformat(), 'study_dates': [str(market_days['date'][0]), str(market_days['date'][-1])],
            'decision_sessions': market_days.height, 'continuous_account_exclusion_days': source_rows.height,
            'documented_processing_days': int(source_rows['exchange_processing_day_documented'].sum()),
            'tx_public_rule_valuation_days': source_rows['public_tx_holiday_valuation'].drop_nulls().len(),
            'original_account_days_admitted': 0, 'entry_rows_by_clock': {tag: frame.height for tag, frame in entries.items()},
            'segments': segments, 'folds': [{'id': f.fold_id, 'train_segments': sorted(set(segment_ids[f.train_indices].tolist())),
                'validation_segments': sorted(set(segment_ids[f.val_indices].tolist())),
                'test_segments': sorted(set(segment_ids[f.test_indices].tolist()))} for f in folds],
            'tx_exemption_notice_sources': exemption, 'outputs': outputs,
            'input_sha256': {str(path): digest for path, digest in sorted(pins.items())},
            'owning_execution_policy': 'separate_account_required_across_excluded_holidays',
            'historical_broker_receipts_inferred': False, 'continuous_benchmark_replay_admitted': False,
            'training_ready': False, 'training_started': False}
        atomic_write_json(temporary / 'manifest.json', result, durable=True)
        temporary.rename(data_output)
    atomic_write_json(report, result, durable=True)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('evidence', 'data-output', 'report'):
        parser.add_argument('--' + name, type=Path, required=True)
    args = parser.parse_args()
    result = build(**{key: value.resolve() for key, value in vars(args).items()})
    print(json.dumps({key: result[key] for key in ('decision_sessions', 'continuous_account_exclusion_days',
        'documented_processing_days', 'tx_public_rule_valuation_days', 'original_account_days_admitted',
        'entry_rows_by_clock', 'training_ready')}, ensure_ascii=False))


if __name__ == '__main__':
    main()
