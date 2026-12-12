#!/usr/bin/env python3
"""Publish exact unresolved option exclusions and a filtered research universe."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from hashlib import sha256
import json
from pathlib import Path
import sys

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from scripts.audit_taifex_option_contract_presence import audit_day, official_year
from stockagent.data.tw_option_research_scope import (
    CONTRACT, KEYS, KEY_SCHEMA, contract_day_keys, exclude_option_contract_days, load_option_research_scope,
)


def read_pinned_json(path: Path, digest: str) -> dict:
    raw = path.read_bytes()
    if path.is_symlink() or sha256(raw).hexdigest() != digest:
        raise ValueError('option source proof differs from its supplied pin')
    return json.loads(raw)


def unresolved_keys(audit: dict) -> pl.DataFrame:
    """Extract the exact reviewed misses, including their original session label."""
    rows = audit['results']
    if (audit.get('contract') != 'finmind_option_prior_gap_current_receipt_readback_v1'
            or len(rows) != audit['days'] or audit['verified_days'] != len(rows)
            or audit['unverified_scope_keys'] or len({r['date'] for r in rows}) != len(rows)):
        raise ValueError('the current option gap audit has incomplete or ambiguous days')
    facts = []
    for row in rows:
        missing = row['missing_key_evidence']
        if (row['source_status'] != 'contract_key_readback_verified'
                or len(missing) != row['still_missing_keys']
                or any(k['date'] != row['date'] or k['session'] not in {'day', 'unreported'} for k in missing)):
            raise ValueError('the option gap proof disagrees with its day or session')
        facts.extend({**key, 'date': date.fromisoformat(key['date'])} for key in missing)
    exclusions = pl.DataFrame(facts, schema={**KEY_SCHEMA, 'session': pl.String}, strict=True).sort(*KEYS)
    if exclusions.height != audit['still_missing_keys'] or contract_day_keys(exclusions).is_duplicated().any():
        raise ValueError('the option gap proof disagrees with its exact key count')
    return exclusions


def original_sources(audit: dict, coverages: list[Path]) -> dict[int, list[dict]]:
    """Resolve the exact official daily originals used in the comparison."""
    sources: dict[int, list[dict]] = {}
    for path in coverages:
        path = path.resolve(strict=True)
        doc = read_pinned_json(path, audit['input_sha256'][str(path)])
        if doc['contract'] == 'taifex_option_ordinary_open_contract_vs_finmind_v2':
            origin = read_pinned_json(Path(doc['coverage_summary']), doc['coverage_summary_sha256'])
            for member in origin['annual_sources']:
                year = int(Path(member['path']).name.split('_', 1)[0])
                sources.setdefault(year, []).append({**member, 'start': f'{year}-01-01', 'end': f'{year}-12-31'})
        elif doc['contract'] == 'taifex_option_monthly_open_contract_vs_finmind_v2':
            origin = read_pinned_json(Path(doc['source_readback']), doc['source_readback_sha256'])
            for member in origin['sources']:
                sources.setdefault(int(member['start'][:4]), []).append(member)
        else:
            raise ValueError('unsupported official option coverage proof')
    return sources


def read_original_contract_days(audit: dict, coverages: list[Path]) -> tuple[dict[str, pl.DataFrame], dict]:
    days = {row['date'] for row in audit['results']}
    by_year = original_sources(audit, coverages)
    inputs, pieces = {}, {}
    for year in sorted({int(day[:4]) for day in days}):
        for item in by_year[year]:
            wanted = {day for day in days if item['start'] <= day <= item['end']}
            if not wanted:
                continue
            if wanted & pieces.keys():
                raise ValueError('multiple official owners for an audited option source day')
            path = Path(item['path'])
            parsed, _ = official_year(path, item['sha256'], year)
            pieces.update({day: parsed[day] for day in wanted})
            inputs[str(path)] = item['sha256']
    if pieces.keys() != days:
        raise ValueError('official originals omit one of the audited option days')
    return pieces, inputs


def verify_current_sources(audit: dict, originals: dict[str, pl.DataFrame], excluded: pl.DataFrame) -> None:
    root = Path(audit['finmind_root']).resolve()

    def check(row):
        return audit_day(row, root, originals[row['date']])

    missing = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for row, facts in pool.map(check, audit['results']):
            if row['source_status'] != 'contract_key_readback_verified':
                raise ValueError('full option-day comparison failed for ' + row['date'])
            missing.extend({**fact, 'date': date.fromisoformat(fact['date'])} for fact in facts)
    actual = pl.DataFrame(missing, schema={**KEY_SCHEMA, 'session': pl.String}).sort(*KEYS)
    if not actual.equals(excluded):
        raise ValueError('full option-day comparison differs from the reviewed exclusion keys')


def build(*, audit_path: Path, audit_sha256: str, coverages: list[Path], parent_catalog: Path,
          output: Path, manifest: Path, catalog: Path) -> dict:
    if any(path.exists() or path.is_symlink() for path in (output, manifest, catalog)):
        raise FileExistsError('use new option research scope outputs')
    existing = json.loads(parent_catalog.read_bytes())
    if existing.get('contract') != 'tw_derivative_research_scopes_v3':
        raise ValueError('expected the existing Taiwan derivatives research catalog v3')
    audit = read_pinned_json(audit_path, audit_sha256)
    excluded = unresolved_keys(audit)
    originals, official_pins = read_original_contract_days(audit, coverages)
    verify_current_sources(audit, originals, excluded)
    official = pl.concat([
        frame.with_columns(pl.lit(date.fromisoformat(day)).alias('date')).select(*KEYS)
        for day, frame in originals.items()
    ]).unique().sort(*KEYS)
    if excluded.join(official, on=list(KEYS), how='anti').height:
        raise ValueError('a missing option key is absent from its original official archive')
    kept = exclude_option_contract_days(official, excluded)
    if kept.height + excluded.height != official.height or kept['date'].n_unique() != official['date'].n_unique():
        raise ValueError('option scope must remove only the reviewed keys and retain the audited dates')
    output.mkdir(parents=True, exist_ok=False)
    excluded_file, retained_file = (output / f'{name}_contract_days.parquet' for name in ('excluded', 'retained'))
    atomic_write_parquet(excluded_file, excluded)
    atomic_write_parquet(retained_file, kept)

    def pin(path: Path) -> dict:
        return {'path': str(path.resolve()), 'sha256': sha256_file(path)}

    result = {
        'contract': CONTRACT, 'observed_at_utc': datetime.now(UTC).isoformat(),
        'key_fields': list(KEYS), 'strike_identity': 'official_FinMind_Float32_contract_audit',
        'application': 'exact_option_contract_day_exclusion_before_research_selection',
        'audit': pin(audit_path), 'official_originals_sha256': official_pins,
        'parent_catalog': pin(parent_catalog), 'affected_decision_dates': official['date'].n_unique(),
        'official_contract_days_in_affected_dates': official.height,
        'verified_against_current_finmind_whole_day_objects': True,
        'excluded_contract_days': {**pin(excluded_file), 'rows': excluded.height},
        'retained_contract_days_in_affected_dates': {**pin(retained_file), 'rows': kept.height},
        'excluded_by_year': {str(year): count for year, count in excluded.group_by(pl.col('date').dt.year())
                             .len().sort('date').iter_rows()},
        'excluded_by_source_session': dict(excluded.group_by('session').len().iter_rows()),
        'training_ready': False,
    }
    if result['audit']['sha256'] != audit_sha256:
        raise ValueError('current option audit changed during scoping')
    atomic_write_json(manifest, result)
    scoped_keys, _ = load_option_research_scope(manifest, expected_sha256=sha256_file(manifest))
    readback = pl.read_parquet(retained_file)
    if not readback.equals(kept) or readback.join(scoped_keys, on=list(KEYS), how='semi').height:
        raise ValueError('published option research universe failed its exclusion readback')
    existing.update(contract='tw_derivative_research_scopes_v4', option_contract_day_scope=pin(manifest))
    atomic_write_json(catalog, existing)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('audit-path', 'parent-catalog', 'output', 'manifest', 'catalog'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--audit-sha256', required=True)
    parser.add_argument('--coverages', type=Path, action='append', required=True)
    print(json.dumps(build(**vars(parser.parse_args())), ensure_ascii=False))


if __name__ == '__main__':
    main()
