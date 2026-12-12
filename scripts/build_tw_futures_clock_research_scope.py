#!/usr/bin/env python3
"""Publish source-admitted futures research candidates from a fixed clock pair."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, date, datetime
from hashlib import sha256
import json
from pathlib import Path
import sys
import tempfile

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_bytes, atomic_write_json, atomic_write_parquet, sha256_file
from downloader.provider_priority import inspect
from scripts.audit_tw_futures_residual_clock_sources import CONTRACT as FINMIND_AUDIT, KEYS
from scripts.derive_tw_futures_existing_source_clocks import RECOVERY_CONTRACT, UNKNOWN
from stockagent.data.polars_io import read_parquet

CONTRACT = 'tw_futures_existing_source_clock_research_scope_v1'


def pin(path: Path) -> dict:
    return {'path': str(path.resolve(strict=True)), 'sha256': sha256_file(path)}


def reviewed_clock(path: Path, digest: str, exclusions: pl.DataFrame) -> tuple[pl.DataFrame, dict]:
    """Match the complete quarantine before selecting eligible dated contracts."""
    if sha256_file(path) != digest:
        raise ValueError('parent clock manifest changed')
    manifest = json.loads(path.read_bytes())
    source = path.with_name('entries.parquet')
    if sha256_file(source) != manifest['entries_sha256']:
        raise ValueError('parent entry observations changed')
    entries = read_parquet(source)
    unknown = entries.filter(pl.col('status') == UNKNOWN)
    if (entries.height != manifest['rows'] or unknown.height != manifest['coverage_gaps']
            or unknown.filter(pl.col('entry_quote').is_not_null() | (pl.col('entry_volume') != 0)).height
            or not unknown.select(*KEYS).sort(*KEYS).equals(exclusions.select(*KEYS).sort(*KEYS))):
        raise ValueError('exclusion list must match the actual unverified clock keys')
    eligible = entries.join(exclusions.select(*KEYS), on=KEYS, how='anti', maintain_order='left').filter(
        pl.col('status') == 'observed_minute')
    if (eligible.height != manifest['counts']['observed_minute'] or eligible.select(*KEYS).is_duplicated().any()
            or eligible.filter(pl.col('entry_quote').is_null() | ~pl.col('entry_quote').is_finite()
                | (pl.col('entry_quote') <= 0) | pl.col('entry_volume').is_null()
                | ~pl.col('entry_volume').is_finite() | (pl.col('entry_volume') <= 0)).height):
        raise ValueError('the scope cannot alter or fabricate an observed execution window')
    return eligible, manifest


def build(*, scope: Path, finmind: Path, finlab_root: Path, finlab_handoff: Path, tej: Path,
          pair_readback: Path, catalog_parent: Path, catalog: Path, report: Path, output: Path) -> dict:
    if any(path.exists() or path.is_symlink() for path in (catalog, report, output)):
        raise FileExistsError('use new immutable research outputs')
    inputs = {path: pin(path) for path in (scope, finmind, tej, pair_readback, catalog_parent)}
    gaps = read_parquet(scope).sort(*KEYS)
    finmind_doc = json.loads(finmind.read_bytes())
    cutoff = date.fromisoformat(finmind_doc['last_completed_session'])
    if (finmind_doc['contract'] != FINMIND_AUDIT or finmind_doc['scope_sha256'] != inputs[scope]['sha256']
            or finmind_doc['contract_days'] != gaps.height or finmind_doc['reconciled_contract_days'] != 0
            or finmind_doc['whole_tick_volume_short_contract_days'] != gaps.height
            or not gaps.height or gaps.select(*KEYS).is_duplicated().any() or gaps['date'].max() > cutoff):
        raise ValueError('current native evidence changed or includes a recoverable clock')
    native_keys = {}
    for day in finmind_doc['days']:
        for product in day['products']:
            for row in product['keys']:
                key = (date.fromisoformat(day['date']), row['physical_contract'])
                if (key in native_keys or (row.get('market_minute_reported_volume') or 0) != 2 * row['tick_volume']
                        or product['minute_comparison'] == 'different_minute_rows_review_required'
                        or row['direct_tick_volume'] is not None and row['direct_tick_volume'] != row['tick_volume']):
                    raise ValueError('FinMind product or minute evidence needs exact review')
                native_keys[key] = row['outright_volume']
    if native_keys != {(day, physical): volume for day, physical, volume in
                       gaps.select(*KEYS, 'outright_volume').iter_rows()}:
        raise ValueError('FinMind audit did not cover the current exact gaps')
    tej_doc = json.loads(tej.read_bytes())
    if (tej_doc['contract'] != 'tej_nuk_native_pro_catalog_control_readback_20261120_v1'
            or not tej_doc['accessible_total'] or tej_doc['possible_intraday_items'] != []):
        raise ValueError('a native TEJ catalog without intraday access is required')
    handoff_raw = finlab_handoff.read_bytes()
    handoff = json.loads(handoff_raw)
    request = handoff['preferred_futures_request_ids'][0]
    finlab = inspect(finlab_root.resolve(strict=True), request)
    expected = {(f'tw_futures_minute:{p}_{m}', str(day)) for day, p, m in
                gaps.select('date', 'product', 'contract').iter_rows()}
    actual = {tuple(json.loads(item['key'])) for item in finlab['items']}
    if (handoff['family'] != 'futures' or handoff['futures_workspace_only'] is not True or not finlab['priority_active']
            or len(actual) != gaps.height or expected != actual
            or any(item['state'] != 'waiting_retry_existing_owner' or item['last_provider_code'] != 'not_ready'
                   for item in finlab['items'])):
        raise ValueError('FinLab response changed, or the preferred request is outside the residual scope')

    pair = json.loads(pair_readback.read_bytes())
    previous = json.loads(catalog_parent.read_bytes())
    if (pair['contract'] != RECOVERY_CONTRACT or pair['training_admitted'] is not False
            or set(pair['clocks']) != {'0845', '0900'}
            or previous['contract'] != 'tw_derivative_research_scopes_v4' or not previous['option_contract_day_scope']):
        raise ValueError('expected a verified paired clock and the current options-aware catalog')
    output = output.absolute()
    output.parent.mkdir(parents=True, exist_ok=True)
    clocks = {}
    with tempfile.TemporaryDirectory(prefix='.futures-research-scope-', dir=output.parent) as work:
        stage = Path(work) / 'scope'
        stage.mkdir()
        excluded = stage / 'excluded_contract_days.parquet'
        atomic_write_parquet(excluded, gaps)
        snapshot = stage / 'finlab_native_priority.json'
        atomic_write_json(snapshot, finlab)
        handoff_snapshot = stage / 'finlab_priority_handoff.json'
        atomic_write_bytes(handoff_snapshot, handoff_raw)
        for clock, review in pair['clocks'].items():
            origin = Path(pair['clock_root']) / clock / 'manifest.json'
            eligible, manifest = reviewed_clock(origin, review['manifest_sha256'], gaps)
            dates = eligible['date'].n_unique()
            if (manifest['pair_identity'] != pair['pair_identity'] or dates != review['decision_days']
                    or manifest['start_date'] != review['first_date'] or manifest['end_date'] != review['last_date']):
                raise ValueError('eligible clocks must match the same pair and retain all decision dates')
            path = stage / f'eligible_{clock}.parquet'
            atomic_write_parquet(path, eligible)
            clocks[clock] = {'path': str(output / path.name), 'sha256': sha256_file(path), 'rows': eligible.height,
                             'decision_dates': dates, 'first_date': review['first_date'],
                             'last_date': review['last_date'], 'parent_manifest': pin(origin)}
        result = {'contract': CONTRACT, 'observed_at_utc': datetime.now(UTC).isoformat(),
                  'as_of_last_completed_trade_date': str(cutoff), 'scope_applies_before': 'futures_research_entry_selection',
                  'physical_key': list(KEYS), 'affected_trade_dates': gaps['date'].n_unique(),
                  'excluded_contract_days': {'path': str(output / excluded.name), 'sha256': sha256_file(excluded),
                                             'rows': gaps.height, 'by_product': dict(Counter(gaps['product']))},
                  'recovered_since_residual_snapshot': 0, 'eligible_observed_candidates': clocks,
                  'source_inputs': {path.name: entry for path, entry in inputs.items()},
                  'finlab': {'request_id': request, 'preferred_first': True, 'priority_active': finlab['priority_active'],
                             'expires_at_utc': finlab['expires_at_utc'], 'latest_native_provider_code': 'not_ready',
                             'native_priority_readback': {'path': str(output / snapshot.name),
                                                          'sha256': sha256_file(snapshot)},
                             'first_priority_original': {'path': str(output / handoff_snapshot.name),
                                                         'sha256': sha256(handoff_raw).hexdigest()}},
                  'interpretation': 'excluded_from_current_research_until_exact_clock_is_source_verified',
                  'training_ready': False}
        for path, data in inputs.items():
            if sha256_file(path) != data['sha256']:
                raise ValueError('research evidence changed during publication')
        stage.rename(output)
    atomic_write_json(report, result)
    next_catalog = {**previous, 'contract': 'tw_derivative_research_scopes_v5',
                    'futures_contract_day_scope': pin(report)}
    atomic_write_json(catalog, next_catalog)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('scope', 'finmind', 'finlab-root', 'finlab-handoff', 'tej', 'pair-readback',
                 'catalog-parent', 'catalog', 'report', 'output'):
        parser.add_argument(f'--{name}', type=Path, required=True)
    result = build(**vars(parser.parse_args()))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
