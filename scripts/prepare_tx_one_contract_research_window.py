#!/usr/bin/env python3
"""Assemble and replay a market window using the existing TX account engine."""
from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta
import json
import math
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from scripts.build_tw_derivative_v5_account_review import pinned
from scripts.build_tx_account_mark_reference import write_account_event_replay
from stockagent.data.polars_io import read_parquet, scan_parquet
from stockagent.data.tw_futures_benchmark import TxOneContractReplayContext, tx_one_contract_replay_from_payload

TAIPEI = ZoneInfo('Asia/Taipei')


def at(day: date, clock: str) -> datetime:
    return datetime.combine(day, time.fromisoformat(clock), TAIPEI)


def by_month_day(frame: pl.DataFrame) -> dict:
    if frame.select('date', 'contract').is_duplicated().any():
        raise ValueError('ambiguous dated physical TX month')
    return {(row['date'], row['contract']): row for row in frame.iter_rows(named=True)}


def assemble(marks, daily, rules, pre_expiry, rolls, *, opening, clock, opening_fee, settlement_fee,
             marks_source_sha256, holiday_exits=None, holiday_reentries=None,
             fund_opening_margin_changes=False, carried_position=None) -> tuple[list[dict], float]:
    events = []

    def add(event, when, contract, **fields):
        physical = daily[when.date(), contract]['physical_contract']
        if not physical.startswith(f'TX:{contract}@') or not physical.endswith('#generation=0'):
            raise ValueError('TX replay month cannot represent a different physical generation')
        events.append({'event': event, 'time': when.isoformat(), 'contract': f'TX:{contract}',
                       'financial_physical_contract': physical, **fields})

    def margin(day, contract, when, *, settlement=False):
        rule = rules[day, contract]
        amount_key, known_key, effective_key = (('settlement_initial', 'settlement_known_at', 'settlement_effective_at')
            if settlement else ('initial', 'known_at', 'effective_at'))
        amount = rule[amount_key]
        if (rule['margin_kind'] != 'fixed_twd' or rule['contract_multiplier'] != 200
                or not math.isfinite(amount) or amount <= 0
                or any(datetime.fromisoformat(rule[field]) > when for field in (known_key, effective_key))):
            raise ValueError(f'TX initial margin not effective and known on {day} {contract}')
        return {'margin_twd': amount, 'margin_evidence': f'{day}:{contract}:{known_key}:{rule[known_key]}'}

    def trade(kind, day, contract, witness):
        when = at(day, clock) + timedelta(minutes=2)
        if (witness['physical_contract'] != daily[day, contract]['physical_contract']
                or witness['entry_volume'] < 1 or not witness['source_file_sha256']):
            raise ValueError(f'{kind} has no verified same-contract TX print on {day} {clock}')
        parameters = margin(day, contract, when) if kind == 'open' else {}
        add(kind, when, contract, price=witness['entry_quote'], fee=opening_fee,
            price_evidence=witness['source_file_sha256'], **parameters)
        return parameters

    first = marks[0]
    if holiday_exits is None:
        holiday_exits = {}
    if holiday_reentries is None:
        holiday_reentries = {}
    current = first['contract']
    if carried_position is None:
        first_margin_twd = trade('open', first['date'], current, opening)['margin_twd']
    else:
        previous = datetime.fromisoformat(carried_position['time'])
        if (opening is not None or carried_position['event'] != 'mark' or previous.tzinfo is None
                or previous.date() >= first['date'] or carried_position['contract'] != 'TX:' + current
                or not carried_position['financial_physical_contract'].startswith('TX:' + current + '@')
                or not carried_position['financial_physical_contract'].endswith('#generation=0')
                or not math.isfinite(carried_position['margin_twd']) or carried_position['margin_twd'] <= 0):
            raise ValueError('TX continuation requires the verified earlier closing position and margin')
        first_margin_twd = carried_position['margin_twd']
    current_margin = first_margin_twd
    for row in marks:
        day = row['date']
        if current is None:
            if day not in holiday_reentries:
                raise ValueError(f'TX account remained flat after the excluded interval on {day}')
            current = row['contract']
            trade('open', day, current, holiday_reentries[day])
        if row['contract'] != current:
            raise ValueError('TX front contract changed without a sourced previous expiry and roll')
        if day in holiday_exits:
            if day == first['date'] or day in holiday_reentries:
                raise ValueError(f'TX cannot open and close at the same measured window on {day}')
            trade('close', day, current, holiday_exits[day])
            current = None
            continue
        if fund_opening_margin_changes and (carried_position is not None or day != first['date']):
            known_at_open = at(day, clock)
            opening_margin = margin(day, current, known_at_open)
            if opening_margin['margin_twd'] != current_margin:
                add('margin', known_at_open, current, **opening_margin)
        held = daily[day, current]
        marked_at = at(day, '17:30')
        if row['cash_settlement_event']:
            before, roll = pre_expiry[day, current], rolls[day]
            next_contract = roll['incoming_contract']
            expiry = at(day, roll['roll_expiry_clock'])
            pre_mark = at(day, '00:00') + timedelta(minutes=before['value_available_by_minute'])
            replacement = at(day, '00:00') + timedelta(minutes=roll['proxy_window_close_minute'])
            final_cash = at(day, '14:30')
            if (roll['outgoing_contract'] != current or next_contract == current
                    or roll['status'] != 'source_verified_one_minute_vwap_candidate'
                    or not pre_mark < expiry < replacement < final_cash
                    or before['observed_contracts'] < 1 or roll['observed_window_contracts'] < 1
                    or not held['cash_settlement'] or held['official_expiry'] != day
                    or held['final_settlement_price'] != roll['outgoing_final_fixing']
                    or row['account_settlement_mark'] != roll['outgoing_final_fixing']):
                raise ValueError(f'TX dated expiry and trade source disagree on {day}')
            add('mark', pre_mark, current, price=before['mark_price'], price_evidence=before['source_file_sha256'],
                **margin(day, current, pre_mark))
            add('expiry', expiry, current, expiry_evidence=marks_source_sha256)
            add('open', replacement, next_contract, price=roll['roll_vwap'], fee=opening_fee,
                price_evidence=roll['native_sha256'], **margin(day, next_contract, replacement))
            add('cash_settlement', final_cash, current, price=row['account_settlement_mark'],
                fee=settlement_fee, price_evidence=marks_source_sha256)
            current = next_contract
            held = daily[day, current]
            expected_mark = roll['incoming_day_mark']
        else:
            expected_mark = row['account_settlement_mark']
        if (not held['official_row_observed'] or float(held['official_settlement']) != expected_mark
                or not math.isfinite(expected_mark) or expected_mark <= 0):
            raise ValueError(f'TX same-contract official daily settlement differs on {day}')
        closing_margin = margin(day, current, marked_at, settlement=True)
        add('mark', marked_at, current, price=expected_mark, price_evidence=held['official_source_sha256'],
            **closing_margin)
        current_margin = closing_margin['margin_twd']
    return events, first_margin_twd


def run(financial_root: Path, review: Path, start: date, end: date, output: Path, report: Path) -> dict:
    if output.exists() or report.exists() or not date(2026, 1, 1) <= start < end < date(2027, 1, 1):
        raise ValueError('use a new output and the retained 2026 research fee/clock policy')
    prep = ROOT/'data_tw_index_futures/preparation_sources'
    proof = json.loads(review.read_bytes())
    calendar_path = pinned(proof['outputs']['account_calendar'])
    calendar = read_parquet(calendar_path).filter(pl.col('date').is_between(start, end))
    if calendar['date'].min() != start or calendar['date'].max() != end or calendar['accounting_only_date'].any():
        raise ValueError('window requires exact decision boundaries with no unresolved account-only dates')
    marks_manifest = (ROOT/'data_tw_index_futures/training_prepared'
                      /'tx_daily_account_marks_full_history_20261030_v1/manifest.json')
    marks = pinned({'path': str(marks_manifest.with_name('daily_account_marks.parquet')),
                    'sha256': json.loads(marks_manifest.read_bytes())['data_sha256']})
    pre_info = json.loads((prep/'tx_one_contract_pre_expiry_proof_20261119_v1/manifest.json').read_bytes())
    pre = pinned({'path': pre_info['data_path'], 'sha256': pre_info['data_sha256']})
    roll_info = json.loads((prep/'tx_one_contract_roll_window_proof_20261119_v1/roll_window_manifest.json').read_bytes())
    roll = pinned({'path': roll_info['parquet'], 'sha256': roll_info['parquet_sha256']})
    sample = prep/'tx_one_contract_account_replay_20261119_v2/event_plan_0845.json'
    sampled_events = json.loads(sample.read_bytes())['events']
    entry_fee = next(row['fee'] for row in sampled_events if row['event'] == 'open')
    settle_fee = next(row['fee'] for row in sampled_events if row['event'] == 'cash_settlement')
    day_filter = (pl.col('product') == 'TX') & pl.col('date').is_between(start, end)
    daily = scan_parquet(pinned({'path': str(financial_root/'daily/continuous_daily.parquet'),
                                 'sha256': proof['financial_daily_sha256']})).filter(day_filter).select(
        'date', 'contract', 'physical_contract', 'official_source_sha256', 'official_expiry',
        'official_settlement', 'final_settlement_price', 'official_row_observed', 'cash_settlement').collect()
    rules = scan_parquet(pinned({'path': str(financial_root/'rules/rules.parquet'),
                                 'sha256': proof['financial_rules_sha256']})).filter(day_filter).select(
        'date', 'contract', 'physical_contract', 'known_at', 'effective_at', 'initial', 'settlement_initial',
        'settlement_known_at', 'settlement_effective_at', 'contract_multiplier', 'margin_kind').collect()
    if not daily.select('date', 'physical_contract').sort('date', 'physical_contract').equals(
            rules.select('date', 'physical_contract').sort('date', 'physical_contract')):
        raise ValueError('TX source terms lack an exact dated physical financial row')
    market = read_parquet(marks).filter(pl.col('date').is_between(start, end)).sort('date')
    if not market['date'].equals(calendar['date'].sort()):
        raise ValueError('TX full window marks differ from the market calendar')
    output.mkdir(parents=True)
    projected = (output/'tx_daily_projection.parquet', output/'tx_rules_projection.parquet')
    atomic_write_parquet(projected[0], daily)
    atomic_write_parquet(projected[1], rules)
    daily_index, rules_index, pre_index = by_month_day(daily), by_month_day(rules), by_month_day(read_parquet(pre))
    window_rolls = {row['date']: row for row in read_parquet(roll).iter_rows(named=True)}
    if len(window_rolls) != roll_info['roll_dates']:
        raise ValueError('duplicate dated rolls')
    windows = {}
    for clock in ('08:45', '09:00'):
        tag = clock.replace(':', '')
        entry = pinned(proof['outputs'][f'eligible_prior_listing_{tag}'])
        first = market.row(0, named=True)
        opening = scan_parquet(entry).filter((pl.col('date') == start)
            & (pl.col('physical_contract') == daily_index[start, first['contract']]['physical_contract'])).collect()
        if opening.height != 1 or not opening['source_file_sha256'][0] or opening['entry_volume'][0] < 1:
            raise ValueError(f'TX opening clock has no usable dated trade on {start} {clock}')
        sources = (review, calendar_path, entry, marks, pre, roll, sample, *projected)
        events, initial = assemble(market.to_dicts(), daily_index, rules_index, pre_index, window_rolls,
            opening=opening.row(0, named=True), clock=clock,
            opening_fee=entry_fee, settlement_fee=settle_fee, marks_source_sha256=sha256_file(marks))
        plan = output/f'event_plan_{tag}.json'
        atomic_write_json(plan, {'contract': 'tx_one_contract_dated_account_event_plan_research_v1',
            'decision_dates': [str(day) for day in market['date']], 'account_only_dates': [], 'events': events,
            'source_sha256': {str(path.resolve()): sha256_file(path) for path in sources}, 'initial_capital_twd': initial,
            'research_assumptions': ['Retained 2026 fixed research commission; actual broker commission unverified.',
                'Held contract official settlement; 17:30 research mark and 14:30 modeled final cash step.',
                'Fresh independent window begins after the 2026 holiday and rolls continuously.']})
        destination = output/f'replay_{tag}'
        result = write_account_event_replay(plan, sha256_file(plan), destination)
        context = TxOneContractReplayContext(**json.loads((destination/'tx_one_contract_context.json').read_bytes()))
        replay = tx_one_contract_replay_from_payload(
            json.loads((destination/'tx_one_contract_replay.json').read_bytes()), context=context)
        deposits = float(replay['external_deposit_twd'].sum())
        trading = float(replay['gross_pnl_twd'].sum()) - float(replay['transaction_and_settlement_cost_twd'].sum())
        end_equity = float(replay['equity_twd'][-1])
        if not math.isclose(end_equity-initial-deposits, trading, abs_tol=1e-7):
            raise ValueError('external funding or net trading P&L fails account reconciliation')
        windows[clock] = {'source_readback': result, 'start_equity_twd': initial,
                          'external_deposit_twd': deposits, 'net_trading_pnl_twd': trading,
                          'end_equity_twd': end_equity, 'manifest': str(destination/'manifest.json')}
    outcome = {'contract': 'tx_one_contract_continuous_market_window_readback_v1', 'start': str(start),
               'end': str(end), 'windows': windows, 'funding_reconciled_separately': True,
               'historical_broker_fees_verified': False, 'full_history_source_admitted': False, 'training_started': False}
    atomic_write_json(report, outcome)
    return outcome


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('financial-root', 'review', 'output', 'report'):
        parser.add_argument(f'--{arg}', type=Path, required=True)
    for arg in ('start', 'end'):
        parser.add_argument(f'--{arg}', type=date.fromisoformat, required=True)
    result = run(**vars(parser.parse_args()))
    print(json.dumps({k: v for k,v in result.items() if k != 'windows'}))


if __name__ == '__main__':
    main()
