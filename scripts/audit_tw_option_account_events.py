#!/usr/bin/env python3
"""Check shared option expiry accounting against retained real TXO sources.

This is a retrospective arithmetic audit of already held contracts. Daily
marks are not fills; today's source observation is never backdated. It does
not admit a strategy, another product's terms, margins, or historical clocks.
"""
from __future__ import annotations

import argparse
from datetime import UTC, date, datetime
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import polars as pl
import torch

from downloader.artifact_io import atomic_write_json, sha256_file
from scripts.download_taifex_final_settlement_history import parse_taifex_txo_final_settlement_html
from stockagent.backtest.tw_option_account import (
    OPTION_ACCOUNT_EVENT_ABI, OptionAccountState, settle_option_account_event,
)
from stockagent.data.tw_index_options_daily import TAIFEX_TXO_MULTIPLIER
from stockagent.data.tw_option_product_daily import iter_option_product_daily_batches
from stockagent.research.taifex_transaction_tax import option_cash_settlement_transaction_tax_twd


def audit(root: Path, *, end: date, years: list[int]) -> dict:
    root = root.resolve(strict=True)
    paths = (root/'manifest.json', root/'manifest_final_settlement.json', Path(__file__),
        ROOT/'stockagent/backtest/tw_option_account.py',
        ROOT/'stockagent/research/taifex_transaction_tax.py',
        ROOT/'stockagent/data/tw_option_product_daily.py',
        ROOT/'stockagent/data/tw_index_options_daily.py',
        ROOT/'scripts/download_taifex_final_settlement_history.py')
    pins = {p: sha256_file(p) for p in paths}
    manifest = json.loads(paths[0].read_bytes())
    final_manifest = json.loads(paths[1].read_bytes())
    if (manifest.get('status') != 'complete' or manifest.get('product') != 'TXO'
            or final_manifest.get('status') != 'complete' or final_manifest.get('product') != 'TXO'):
        raise ValueError('complete native TXO source manifests required')
    chain_path = Path(manifest['full_chain_path'])
    raw_final = Path(final_manifest['raw_receipt']['path'])
    final_path = Path(final_manifest['normalized']['path'])
    for p, digest in ((chain_path, manifest['full_chain_sha256']),
            (raw_final, final_manifest['raw_receipt']['sha256']),
            (final_path, final_manifest['normalized']['sha256'])):
        if sha256_file(p) != digest:
            raise ValueError('source manifest and retained payload differ')
        pins[p] = digest
    final = parse_taifex_txo_final_settlement_html(raw_final.read_bytes(),
        start_date=date.fromisoformat(final_manifest['requested_start_date']),
        end_date=date.fromisoformat(final_manifest['requested_end_date']),
        source_file=str(raw_final), source_sha256=pins[raw_final],
        source_url=final_manifest['query_url'])
    if not final.equals(pl.read_parquet(final_path)):
        raise ValueError('original final-settlement HTML and normalized rows differ')
    chain = pl.scan_parquet(chain_path)
    selections = []
    for year in years:
        finals = final.filter((pl.col('settlement_date').dt.year() == year)
            & (pl.col('settlement_date') <= end)
            & pl.col('option_series').str.contains(r'^\d{6}$')).sort('settlement_date')
        if finals.is_empty():
            raise ValueError(f'no sourced monthly expiry for {year}')
        settled = finals.tail(1).row(0, named=True)
        rows = chain.filter((pl.col('option_series') == settled['option_series'])
            & (pl.col('expiry') == settled['settlement_date'])
            & (pl.col('date') < settled['settlement_date']) & (pl.col('close') > 0)
            & pl.col('close').is_finite()).collect()
        if rows.is_empty():
            raise ValueError('no prior sourced valuation for selected expiry')
        rows = rows.filter(pl.col('date') == rows['date'].max())
        # Select one ITM and one OTM strike on each right, all from real rows.
        legs = []
        price = settled['final_settlement_price']
        for right in ('C', 'P'):
            for below in (True, False):
                selected = rows.filter((pl.col('option_right') == right)
                    & ((pl.col('strike') < price) if below else (pl.col('strike') > price)))
                selected = selected.with_columns((pl.col('strike')-price).abs().alias('_distance'))
                if selected.is_empty():
                    raise ValueError('real-source ITM/OTM sample is missing')
                legs.append(selected.sort('_distance').drop('_distance').row(0, named=True))
        selections.append((settled, legs))
    native = {}
    receipts = {Path(r['path']).name: r for r in manifest['receipts']}
    if len(receipts) != len(manifest['receipts']):
        raise ValueError('daily source receipt basenames are ambiguous')
    grouped = {}
    for _, legs in selections:
        for leg in legs:
            # Annual source identity retains archive:member; its digest pins
            # the original archive, which the shared iterator re-verifies.
            receipt = receipts.get(leg['source_file'].split(':', 1)[0])
            if receipt is None or receipt['sha256'] != leg['source_sha256']:
                raise ValueError('selected daily row lacks its original source receipt')
            path = Path(receipt['path'])
            grouped.setdefault(path, {'sha256': receipt['sha256'], 'dates': set()})['dates'].add(leg['date'])
    for path, scope in grouped.items():
        pins[path] = scope['sha256']
        for batch in iter_option_product_daily_batches(path, expected_sha256=scope['sha256'],
                products={'TXO'}, trading_dates=scope['dates']):
            for row in batch.iter_rows(named=True):
                if row['session'] not in ('day', 'unreported'):
                    continue
                try:
                    key = (row['date'], row['series'], float(row['strike_raw']), row['right'])
                    value = float(row['close_raw'])
                except (ValueError, TypeError):
                    continue
                native.setdefault(key, []).append(value)
    now = datetime.now(UTC)
    observed_ns = int(now.timestamp()*1_000_000_000)
    tensor = lambda x: torch.tensor(x, dtype=torch.float64)
    cases = []
    for settled, legs in selections:
        for leg in legs:
            key = (leg['date'], leg['option_series'], leg['strike'], leg['option_right'])
            if native.get(key) != [leg['close']]:
                raise ValueError('normalized daily mark and unique original CSV value differ')
        marks = [leg['close']*TAIFEX_TXO_MULTIPLIER for leg in legs]
        price = settled['final_settlement_price']
        payoff = [max((price-leg['strike']) if leg['option_right']=='C' else (leg['strike']-price), 0)
            * TAIFEX_TXO_MULTIPLIER for leg in legs]
        tax = [option_cash_settlement_transaction_tax_twd(price,
            settlement_date=settled['settlement_date'], multiplier_twd_per_point=TAIFEX_TXO_MULTIPLIER)
            if amount>0 else 0. for amount in payoff]
        expiry_ns = int(datetime.combine(settled['settlement_date'], datetime.min.time(), UTC).timestamp()*1e9)
        for quantity in (1., -1.):
            q = tensor([quantity]*len(legs))
            capital = 1_000_000.
            state = OptionAccountState(tensor(capital-sum(quantity*x for x in marks)), tensor(capital),
                q, torch.tensor(True))
            result = settle_option_account_event(state,
                settlement_mask=torch.ones(len(legs), dtype=torch.bool),
                settlement_cash_twd_per_contract=tensor(payoff),
                settlement_tax_twd_per_contract=tensor(tax),
                settlement_fee_twd_per_contract=torch.zeros_like(q),
                continuing_mark_values_twd=torch.full_like(q, float('nan')),
                expiry_event_ns=torch.full((len(legs),), expiry_ns, dtype=torch.int64),
                source_available_ns=torch.full((len(legs),), observed_ns, dtype=torch.int64),
                event_ns=torch.tensor(observed_ns, dtype=torch.int64))
            expected = capital+sum(quantity*(p-m)-abs(quantity)*t for p,m,t in zip(payoff,marks,tax,strict=True))
            if (abs(result.state.equity.item()-expected)>1e-8 or result.state.contracts.any()
                    or result.state.cash.item()!=result.state.equity.item()):
                raise ValueError('whole-contract cash settlement and independent cash arithmetic differ')
            cases.append({'series': settled['option_series'], 'expiry': str(settled['settlement_date']),
                'prior_mark_date': str(legs[0]['date']), 'quantity_each_leg': quantity,
                'final_index_points': price, 'strikes': [leg['strike'] for leg in legs],
                'rights': [leg['option_right'] for leg in legs], 'prior_marks_twd': marks,
                'cash_deliverables_twd': payoff, 'tax_per_contract_twd': tax,
                'equity_twd': result.state.equity.item(), 'expected_equity_twd': expected})
    if any(sha256_file(path)!=digest for path,digest in pins.items()):
        raise ValueError('original source or accounting implementation changed during audit')
    return {'contract':'tw_option_real_source_expiry_cash_arithmetic_audit_v1',
        'observed_at_utc':now.isoformat(), 'account_abi':OPTION_ACCOUNT_EVENT_ABI,
        'source_sha256':{str(p):h for p,h in pins.items()}, 'cases':cases,
        'source_vs_normalized_daily_legs':sum(len(legs) for _,legs in selections),
        'original_final_settlement_rows':final.height, 'all_checks_passed':True,
        'broker_fee_assumption_twd':0., 'fills_simulated':False,
        'historical_source_availability_verified':False, 'training_admitted':False,
        'limitations':['Posthoc held-position arithmetic only; no daily price is an executable fill.',
            'The source observation clock is today, not a fabricated historical publication time.',
            'TXO dated tax and point value do not admit adjusted stock/ETF/other options.',
            'No margin admission, broker fee estimate, strategy return or whole-period completion is claimed.']}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=ROOT/'data_tw_index_options_daily')
    parser.add_argument('--end', type=date.fromisoformat, required=True)
    parser.add_argument('--years', nargs='+', type=int, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError('preserve the earlier accounting audit')
    report = audit(args.root, end=args.end, years=args.years)
    atomic_write_json(args.output, report)
    print(json.dumps({'output':str(args.output), 'cases':len(report['cases']),
        'all_checks_passed':report['all_checks_passed']}))


if __name__ == '__main__':
    main()
