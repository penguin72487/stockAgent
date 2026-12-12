#!/usr/bin/env python3
"""Prepare dated v5 research entry and holiday requirements without running training."""
from __future__ import annotations

import argparse
from datetime import UTC, date, datetime
import json
from pathlib import Path
import sys
import tempfile

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from stockagent.data.polars_io import read_parquet, scan_parquet
from stockagent.data.tw_futures_account_attachment import _reject_missing_holiday_account_dates
from stockagent.data.tw_futures_holiday_account_dates import (
    load_holiday_account_dates, supplement_holiday_account_calendar,
)

CONTRACT = 'tw_derivative_v5_account_review_v1'
KEYS = ('date', 'physical_contract')


def pinned(record: dict) -> Path:
    path = Path(record['path'])
    if not path.is_file() or sha256_file(path) != record['sha256']:
        raise ValueError(f'reviewed source changed: {path}')
    return path


def filter_entries(entries: pl.DataFrame, listing: pl.DataFrame, financial: pl.DataFrame) -> pl.DataFrame:
    """Prior dated observations support selection on a subsequent decision date."""
    relevant = financial.select(*KEYS, 'first_observed_date')
    joined = entries.join(relevant, on=KEYS, how='left', validate='1:1', maintain_order='left').join(
        listing.select('physical_contract', pl.col('first_observed_date').alias('_listing_date')),
        on='physical_contract', how='left', validate='m:1', maintain_order='left')
    if joined.filter(pl.col('_listing_date').is_null() | pl.col('first_observed_date').is_null()
            | (pl.col('_listing_date') != pl.col('first_observed_date'))
            | (pl.col('date') < pl.col('_listing_date'))).height:
        raise ValueError('entry identity or lifetime start has no corroborated listing observation')
    # A future fill within a day provides no earlier public contract identity.
    # The I5F scheduled clocks are kept in the evidence, separately from this
    # common rule. They are not needed by any positive first-day entry here.
    return joined.filter(pl.col('date') > pl.col('_listing_date')).select(entries.columns)


def future_family() -> pl.Expr:
    return (pl.when(pl.col('asset_class').is_in(['commodity_future', 'interest_rate_future']))
            .then(pl.lit('other_twd_futures')).otherwise(pl.col('asset_class')).alias('family'))


def family_coverage(financial: pl.DataFrame, rules: pl.DataFrame, kept: dict[str, pl.DataFrame]) -> dict:
    axis = financial.filter(~pl.col('accounting_only_date')).select(*KEYS, 'product', 'asset_class',
        'cash_settlement', 'can_hold_overnight', 'official_row_observed').with_columns(future_family())
    active = axis.join(rules.select(*KEYS, 'margin_kind', 'initial', 'maintenance', 'settlement_initial',
        'settlement_maintenance', 'inventory_origin_unresolved'), on=KEYS, how='left', validate='1:1')
    positive_margin = pl.col('margin_kind').is_not_null() & pl.all_horizontal(
        [pl.col(name).is_finite() & (pl.col(name) > 0) for name in
         ('initial', 'maintenance', 'settlement_initial', 'settlement_maintenance')])
    summary = active.group_by('family').agg(
        pl.col('product').n_unique().alias('products'), pl.len().alias('dated_rows'),
        positive_margin.fill_null(False).sum().alias('rows_with_positive_open_and_settlement_margin'),
        pl.col('cash_settlement').fill_null(False).sum().alias('actual_cash_settlement_rows'),
        pl.col('inventory_origin_unresolved').fill_null(True).sum().alias('rows_with_unresolved_inventory_origin'))
    result = {item['family']: item for item in summary.sort('family').to_dicts()}
    for clock, rows in kept.items():
        by_family = rows.join(axis.select(*KEYS, 'family'), on=KEYS, how='left', validate='1:1')
        if by_family['family'].null_count():
            raise ValueError('entry window has no dated financial family')
        values = dict(by_family.group_by('family').len().iter_rows())
        for family, item in result.items():
            item[f'{clock}_entry_windows_with_prior_listing_observation'] = values.get(family, 0)
    return result


def holiday_calendar(financial: pl.DataFrame, holiday_source: Path,
                     decisions: pl.Series) -> tuple[pl.DataFrame, pl.DataFrame, dict]:
    first, last = decisions.min(), decisions.max()
    source = load_holiday_account_dates(holiday_source, workspace=ROOT)
    base = financial.group_by('date').agg(pl.col('accounting_only_date').unique().alias('_types'),
        pl.col('accounting_event_source_sha256s').explode().drop_nulls().unique().sort())
    if base.filter(pl.col('_types').list.len() != 1).height:
        raise ValueError('financial source has ambiguous account calendar dates')
    base = base.with_columns(pl.col('_types').list.first().alias('accounting_only_date')).drop('_types')
    calendar = supplement_holiday_account_calendar(base, source)
    dates = np.array(decisions.to_list(), dtype='datetime64[D]')
    _reject_missing_holiday_account_dates(calendar, dates)
    if set(calendar.filter(~pl.col('accounting_only_date'))['date']) != set(decisions):
        raise ValueError('holiday composition changed the decision dates')
    confirmed = calendar.filter(pl.col('holiday_account_notice_sha256').is_not_null())
    count = confirmed.join(base.select('date'), on='date', how='anti').height
    all_lives = financial.select('physical_contract', 'product', 'contract', 'asset_class',
        'first_observed_date', 'calendar_end').unique()
    lives = all_lives.filter(pl.col('calendar_end') >= confirmed['date'].min(),
                             pl.col('first_observed_date') <= confirmed['date'].max())
    if lives['physical_contract'].is_duplicated().any():
        raise ValueError('holiday worklist has an ambiguous physical lifetime')
    expiry_cash = financial.filter(pl.col('accounting_only_date') & pl.col('cash_settlement')).select(*KEYS)
    work = (confirmed.select('date', 'holiday_account_notice_sha256').join_where(lives,
        pl.col('date') >= pl.col('first_observed_date'), pl.col('date') <= pl.col('calendar_end'))
        .join(expiry_cash, on=KEYS, how='anti').drop('first_observed_date', 'calendar_end')
        .with_columns(future_family(), pl.lit('needs_exact_holiday_valuation_source').alias('state')).sort(*KEYS))
    if work.select(*KEYS).is_duplicated().any() or calendar['date'].min() != first or calendar['date'].max() != last:
        raise ValueError('holiday worklist scope changed during calendar preparation')
    return calendar, work, {'verified_notice_dates': confirmed.height,
                            'newly_materialized_account_only_dates': count,
                            'potential_nonterminal_valuation_keys_to_review': work.height,
                            'valuation_keys_by_family': dict(work.group_by('family').len().iter_rows()),
                            'lifetime_metadata_conflicts_outside_documented_date_range': all_lives.filter(
                                pl.col('physical_contract').is_duplicated())['physical_contract'].n_unique(),
                            'known_2011_2012_market_boundaries': [
                                ['2011-01-28', '2011-02-08'], ['2012-01-18', '2012-01-30']],
                            'early_holiday_process_or_valuation_admitted': False}


def build(*, catalog: Path, financial_root: Path, listing_report: Path, holiday_source: Path,
          output: Path, report: Path) -> dict:
    if output.exists() or output.is_symlink() or report.exists() or report.is_symlink():
        raise FileExistsError('use new research output paths')
    started = datetime.now(UTC)
    scope = json.loads(catalog.read_bytes())
    if scope['contract'] != 'tw_derivative_research_scopes_v5':
        raise ValueError('expected the approved v5 research catalog')
    clock_review_path = pinned(scope['futures_contract_day_scope'])
    clocks = json.loads(clock_review_path.read_bytes())['eligible_observed_candidates']
    listing_proof = json.loads(listing_report.read_bytes())
    if listing_proof['study_unresolved_listing_instances'] != 0:
        raise ValueError('listing existence corroboration is incomplete')
    listing_path = pinned(listing_proof['bound_listing_evidence'])
    listing = read_parquet(listing_path)
    daily_path, daily_manifest = (financial_root/'daily'/name for name in ('continuous_daily.parquet', 'manifest.json'))
    rules_path = financial_root/'rules/rules.parquet'
    pair = json.loads(pinned(clocks['0845']['parent_manifest']).read_bytes())
    if (sha256_file(daily_path) != pair['source_daily_sha256'] or sha256_file(rules_path) != pair['source_rules_sha256']
            or json.loads(daily_manifest.read_bytes())['outputs']['continuous_daily']['sha256'] != pair['source_daily_sha256']):
        raise ValueError('financial source is not the parent of the active v5 clocks')
    start, end = (date.fromisoformat(clocks['0845'][key]) for key in ('first_date', 'last_date'))
    financial = scan_parquet(daily_path).filter(pl.col('date').is_between(start, end)).select(
        *KEYS, 'product', 'contract', 'first_observed_date', 'calendar_end', 'asset_class', 'cash_settlement',
        'accounting_event_source_sha256s', 'accounting_only_date', 'official_row_observed', 'can_hold_overnight').collect()
    rules = scan_parquet(rules_path).filter(pl.col('date').is_between(start, end)).select(
        *KEYS, 'margin_kind', 'initial', 'maintenance', 'settlement_initial', 'settlement_maintenance',
        'inventory_origin_unresolved').collect()
    kept, removed, decisions = {}, {}, None
    for clock, item in clocks.items():
        entries = read_parquet(pinned(item))
        rows = filter_entries(entries, listing, financial)
        days = rows['date'].unique().sort()
        if days.len() != item['decision_dates'] or (decisions is not None and not days.equals(decisions)):
            raise ValueError('listing filter removed a decision date')
        kept[clock], removed[clock], decisions = rows, entries.height-rows.height, days
    stats = family_coverage(financial, rules, kept)
    calendar, work, holiday = holiday_calendar(financial, holiday_source, decisions)
    output = output.absolute()
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.v5-account-review-', dir=output.parent) as temporary:
        stage = Path(temporary)/'review'
        stage.mkdir()
        summary = {}
        objects = {'account_calendar': calendar, 'holiday_valuation_worklist': work,
                   **{f'eligible_prior_listing_{clock}': rows for clock, rows in kept.items()}}
        for name, frame in objects.items():
            path = stage/f'{name}.parquet'
            atomic_write_parquet(path, frame)
            summary[name] = {'path': str(output/path.name), 'sha256': sha256_file(path), 'rows': frame.height}
        stage.rename(output)
    result = {'contract': CONTRACT, 'observed_at_utc': datetime.now(UTC).isoformat(),
              'elapsed_wall_seconds': (datetime.now(UTC)-started).total_seconds(),
              'v5_catalog_sha256': sha256_file(catalog), 'listing_evidence_report_sha256': sha256_file(listing_report),
              'financial_daily_sha256': pair['source_daily_sha256'], 'financial_rules_sha256': pair['source_rules_sha256'],
              'listing': {'study_corroborated_physical_lives': listing_proof['study_physical_instances'],
                          'i5f_original_scheduled_clocks': listing_proof['study_official_i5f_scheduled_clocks'],
                          'excluded_same_date_candidate_rows': removed, 'historical_notice_clocks_complete': False,
                          'candidate_admission_uses_prior_observation_only': True},
              'holiday': holiday, 'futures_families': stats, 'decision_dates': len(decisions),
              'first_decision_date': str(start), 'last_decision_date': str(end), 'outputs': summary,
              'full_period_joint_account_admitted': False, 'training_started': False}
    atomic_write_json(report, result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('catalog', 'financial-root', 'listing-report', 'holiday-source', 'output', 'report'):
        parser.add_argument(f'--{name}', type=Path, required=True)
    print(json.dumps(build(**vars(parser.parse_args())), ensure_ascii=False))


if __name__ == '__main__':
    main()
