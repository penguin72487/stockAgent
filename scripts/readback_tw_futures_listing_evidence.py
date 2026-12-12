#!/usr/bin/env python3
"""Read back listing annotations without widening a dated physical universe.

This exhausts the independently audited native-source pins through the common
loader. It reports unresolved instances; it never grants execution, financial,
point-in-time feature or training admission.
"""
from __future__ import annotations

import argparse
from datetime import UTC, date, datetime
import json
from pathlib import Path

import polars as pl

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from stockagent.data.tw_futures_listing_evidence import (
    ACCEPTED_CORROBORATIONS, load_listing_evidence, bind_listing_evidence,
)


def readback(audit: Path, review: Path, lives_path: Path, *, workspace: Path,
             start: date, end: date, rows_output: Path,
             official_day_review: Path | None = None,
             official_i5f_schedule: Path | None = None) -> dict:
    if start > end:
        raise ValueError('listing readback requires an ordered study interval')
    workspace = workspace.resolve()
    source = load_listing_evidence(audit, workspace=workspace, adjustment_review=review,
        official_day_review=official_day_review, official_i5f_schedule=official_i5f_schedule)
    before = sha256_file(lives_path)
    lives = pl.read_parquet(lives_path)
    if not {'physical_instance', 'first_observed_date', 'calendar_end'} <= set(lives.columns):
        raise ValueError('canonical physical lifetime calendar required')
    if lives.select('physical_instance', 'first_observed_date').is_duplicated().any():
        raise ValueError('duplicate physical lifetime identity')
    selected = lives.filter((pl.col('first_observed_date') <= end) & (pl.col('calendar_end') >= start))
    if selected.is_empty():
        raise ValueError('no physical lifetimes intersect the requested study')
    compared = ACCEPTED_CORROBORATIONS
    state = source.rows.select(pl.col('physical_contract').alias('physical_instance'),
        'first_observed_date', 'listing_admission_state')
    check = selected.select('physical_instance', 'first_observed_date').join(state,
        on=['physical_instance', 'first_observed_date'], how='left', validate='1:1').with_columns(
            pl.col('listing_admission_state').fill_null('not_covered_by_selected_source'))
    accepted = check.filter(pl.col('listing_admission_state').is_in(compared))
    rejected = check.filter(~pl.col('listing_admission_state').is_in(compared))
    proven = selected.join(accepted.select('physical_instance', 'first_observed_date'),
        on=['physical_instance', 'first_observed_date'], how='inner', validate='1:1')
    bound = bind_listing_evidence(proven, source)
    if (not bound.select(proven.columns).equals(proven)
            or bound.height + rejected.height != selected.height):
        raise ValueError('listing annotations changed the original lifetime calendar')
    if rejected.height:
        # Confirm that the same loader actually rejects the unresolved subset;
        # a report flag is not a substitute for the preparation gate.
        unresolved = selected.join(rejected.select('physical_instance', 'first_observed_date'),
            on=['physical_instance', 'first_observed_date'], how='inner', validate='1:1')
        try:
            bind_listing_evidence(unresolved, source)
        except ValueError:
            pass
        else:
            raise ValueError('unresolved selected listing facts were silently admitted')
    else:
        full=bind_listing_evidence(lives,source,required_start=start,required_end=end)
        if (not full.select(lives.columns).equals(lives)
                or full['listing_required_in_selected_scope'].sum()!=selected.height):
            raise ValueError('dated listing admission changed or omitted physical lives')
    source.verify()
    if sha256_file(lives_path) != before:
        raise ValueError('physical lifetime source changed during readback')
    rows_output = rows_output.resolve()
    if not rows_output.is_relative_to(workspace / 'data_tw_index_futures/preparation_sources'):
        raise ValueError('bound source rows belong in data_tw_index_futures/preparation_sources')
    if rows_output.exists():
        raise FileExistsError('preserve completed listing readbacks; select a new output')
    atomic_write_parquet(rows_output, source.rows)
    schedule_count = (bound['official_scheduled_listing_at'].drop_nulls().len()
                      if official_i5f_schedule else 0)
    return dict(contract=('official_adjustment_listing_bound_readback_v3' if official_i5f_schedule
                          else 'official_adjustment_listing_bound_readback_v2'),
        observed_at_utc=datetime.now(UTC).isoformat(),
        study_start=str(start), study_end=str(end), study_physical_instances=selected.height,
        study_listing_fact_instances_verified=accepted.height,
        study_unresolved_listing_instances=rejected.height,
        study_unresolved=rejected.to_dicts(),
        total_physical_instances=source.rows.height,
        all_source_state_counts=source.rows.group_by('listing_admission_state').len().to_dicts(),
        exact_conflicts_resolved=source.rows.filter(
            pl.col('listing_admission_state')=='official_adjustment_on_first_observation'
        ).filter(pl.col('listing_evidence_state')=='listed_after_first_observation_conflict').height,
        official_adjustment_instances=source.rows.filter(
            pl.col('listing_admission_state')=='official_adjustment_on_first_observation').height,
        source_contracts=list(source.contracts),
        scope_acceptance='retrospective_first_observation_corroboration_only',
        study_official_i5f_scheduled_clocks=schedule_count,
        pre_decision_listing_clocks_admitted=False,
        source_fingerprint=source.fingerprint, source_pin_count=len(source.pinned_files),
        inputs_sha256={str(p):sha256_file(p) for p in (audit, review, lives_path, Path(__file__),
            *(p for p in (official_day_review, official_i5f_schedule) if p is not None))},
        bound_listing_evidence=dict(path=str(rows_output.relative_to(workspace)),sha256=sha256_file(rows_output)),
        original_vendor_facts_preserved=True, observed_calendar_preserved=True,
        membership_widened=False, executable_clock_verified=False,
        historical_point_in_time_features_verified=False, financial_or_training_auto_adopted=False)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--audit',type=Path,required=True)
    p.add_argument('--adjustment-review',type=Path,required=True)
    p.add_argument('--official-day-review',type=Path)
    p.add_argument('--official-i5f-listing-schedule',type=Path)
    p.add_argument('--physical-lifetimes',type=Path,required=True)
    p.add_argument('--rows-output',type=Path,required=True)
    p.add_argument('--report',type=Path,required=True)
    p.add_argument('--start',type=date.fromisoformat,required=True)
    p.add_argument('--end',type=date.fromisoformat,required=True)
    a=p.parse_args()
    if a.report.exists() or not a.report.resolve().is_relative_to(Path.cwd()/'artifacts/markets'):
        p.error('use a new formal report path below artifacts/markets')
    result=readback(a.audit,a.adjustment_review,a.physical_lifetimes,workspace=Path.cwd(),
        start=a.start,end=a.end,rows_output=a.rows_output,official_day_review=a.official_day_review,
        official_i5f_schedule=a.official_i5f_listing_schedule)
    atomic_write_json(a.report,json.loads(json.dumps(result,default=str)))
    print(json.dumps({k:v for k,v in result.items() if k!='study_unresolved'},default=str))


if __name__=='__main__':
    main()
