#!/usr/bin/env python3
"""Stage dated TX settlement marks for a future source-bound margin benchmark.

The result is a research-only valuation input, not a price at which an order
can be executed, a complete account replay, or a training-admission receipt.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import sys

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file  # noqa: E402
from scripts import audit_tx_daily_margin_marks as mark_audit  # noqa: E402
from stockagent.data.partitioned_parquet import ParquetSource  # noqa: E402
from stockagent.data.tw_futures_decision_clock import (  # noqa: E402
    bind_entry_specifications, decision_clock_contract, observed_window_entries,
)
from stockagent.data.tw_futures_finmind_ticks import pin_bulk_tick_inventory, read_bulk_stock_tick_day  # noqa: E402
from stockagent.data.tw_stock_futures_repair import apply_block_evidence  # noqa: E402


def build(reference: pl.DataFrame, daily: pl.DataFrame) -> pl.DataFrame:
    review = mark_audit.audit(reference, daily)
    if review["candidate_market_sessions"] == 0 or review["invalid_or_missing_own_contract_marks"]:
        raise ValueError("TX account marks require a reviewed observed own-contract mark every candidate day")
    tx = daily.filter((pl.col("product") == "TX") & ~pl.col("accounting_only_date"))
    result = (reference.select("date", "contract", "front_month_roll", "observed_front_close",
                               "cash_settlement_event", "final_settlement_price")
              .join(tx.select("date", "contract", "official_settlement"),
                    on=["date", "contract"], how="left", validate="1:1")
              .with_columns(pl.col("official_settlement").cast(pl.Float64, strict=False)
                            .alias("official_daily_settlement"))
              .with_columns(pl.when(pl.col("cash_settlement_event"))
                            .then(pl.col("final_settlement_price"))
                            .otherwise(pl.col("official_daily_settlement"))
                            .alias("account_settlement_mark"))
              .drop("official_settlement").sort("date"))
    return result


def build_same_day_roll_marks(marks: pl.DataFrame, official_daily: pl.LazyFrame) -> pl.DataFrame:
    """Find the incoming TX settlement mark on each outgoing contract's expiry date."""
    axes = ('date', 'contract', 'cash_settlement_event', 'front_month_roll')
    if (not set(axes + ('final_settlement_price',)) <= set(marks.columns) or not marks.height
            or any(marks[name].null_count() for name in axes)
            or marks['date'].is_duplicated().any() or not marks['date'].is_sorted()
            or not marks['contract'].str.contains(r'^\d{6}$').all()):
        raise ValueError('TX roll marks require a complete ordered market-day reference')
    timeline = marks.select(*axes, 'final_settlement_price').with_columns(
        pl.col('date').shift(-1).alias('following_market_date'),
        pl.col('contract').shift(-1).alias('incoming_contract'),
        pl.col('front_month_roll').shift(-1).alias('following_is_roll'),
    )
    changes = pl.col('incoming_contract').is_not_null() & (pl.col('incoming_contract') != pl.col('contract'))
    if (timeline.filter(changes != pl.col('following_is_roll').fill_null(False)).height
            or timeline.filter(changes != pl.col('cash_settlement_event')).height):
        raise ValueError('every TX expiry must have exactly one sourced next-month switch')
    required = timeline.filter(pl.col('cash_settlement_event')).rename({
        'contract': 'outgoing_contract', 'final_settlement_price': 'outgoing_final_fixing'}).drop(
        'cash_settlement_event', 'front_month_roll', 'following_is_roll')
    if not required.height or required.filter(
            (pl.col('incoming_contract') <= pl.col('outgoing_contract'))
            | ~pl.col('outgoing_final_fixing').is_finite().fill_null(False)
            | (pl.col('outgoing_final_fixing') <= 0)).height:
        raise ValueError('invalid incoming physical TX contract or outgoing final fixing')
    days = required['date'].implode()
    official = (official_daily.filter((pl.col('product') == 'TX') & (pl.col('session') == '一般')
                                      & (pl.col('series_type') == 'monthly') & pl.col('date').is_in(days))
                .select('date', pl.col('contract').alias('incoming_contract'),
                        pl.col('settlement').alias('incoming_daily_settlement'),
                        pl.col('source_file').alias('settlement_source_file'),
                        pl.col('source_sha256').alias('settlement_source_sha256')).collect())
    joined = required.join(official, on=['date', 'incoming_contract'], how='left', validate='1:1')
    valid = (pl.col('incoming_daily_settlement').is_finite() & (pl.col('incoming_daily_settlement') > 0)
             & pl.col('settlement_source_sha256').str.contains(r'^[0-9a-f]{64}$')
             & (pl.col('settlement_source_file').str.len_chars() > 0))
    if joined.filter(~valid.fill_null(False)).height:
        raise ValueError('incoming TX settlement or official source proof missing on expiry date')
    return joined.sort('date')


def write_same_day_roll_marks(marks_manifest: Path, official_manifest: Path, output: Path) -> dict:
    if output.exists() or output.is_symlink():
        raise FileExistsError('use a new TX roll-mark evidence directory')
    marks_path = marks_manifest.with_name('daily_account_marks.parquet')
    pins = {path: sha256_file(path) for path in (marks_path, marks_manifest, official_manifest)}
    prior = json.loads(marks_manifest.read_bytes())
    if (prior.get('contract') != 'tx_daily_account_settlement_mark_research_v1'
            or prior.get('data_sha256') != pins[marks_path]):
        raise ValueError('TX daily mark manifest and bytes differ')
    daily = json.loads(official_manifest.read_bytes())['all_futures_daily']
    daily_path = Path(daily['path'])
    pins[daily_path] = daily['sha256']
    if sha256_file(daily_path) != pins[daily_path]:
        raise ValueError('official daily source differs from its manifest')
    marks = pl.read_parquet(marks_path)
    with ParquetSource(daily_path) as source:
        table = build_same_day_roll_marks(marks, source.scan())
    if (marks.height != prior['market_sessions'] or table.height != prior['final_settlement_sessions']
            or any(sha256_file(path) != digest for path, digest in pins.items())):
        raise ValueError('TX daily source identities or session counts changed')
    output.mkdir(parents=True)
    path = output / 'same_day_roll_marks.parquet'
    atomic_write_parquet(path, table)
    result = {'contract': 'tx_one_contract_incoming_same_day_roll_mark_research_v1',
              'observed_at_utc': datetime.now(UTC).isoformat(), 'market_days_checked': marks.height,
              'expiry_dates_with_both_contract_marks': table.height, 'start_expiry': str(table['date'][0]),
              'end_expiry': str(table['date'][-1]), 'data_path': str(path), 'data_sha256': sha256_file(path),
              'input_sha256': {str(p): digest for p, digest in pins.items()},
              'implementation_sha256': sha256_file(Path(__file__)), 'provider_calls': 0,
              'trading_or_training_admitted': False,
              'remaining_evidence': ['executable opening and roll timestamps and prices',
                                     'dated fee, margin and settlement event timeline', 'holiday account marks']}
    atomic_write_json(output / 'manifest.json', result)
    return result


def _verified_tx_tick_days(targets, official, specifications, *, block_manifest, provider_root):
    if (targets.is_empty() or targets['date'].null_count() or targets['date'].is_duplicated().any()
            or not targets['date'].is_sorted()
            or not targets['contract'].str.contains(r'^\d{6}$').fill_null(False).all()):
        raise ValueError('TX source requires an ordered market-day reference')
    days = targets['date'].to_list()
    selected = official.join(targets, on=['date', 'contract'], how='semi').filter(
        (pl.col('product') == 'TX') & pl.col('official_row_observed') & pl.col('source_row_observed'))
    if (not selected.select('date', 'contract').sort('date').equals(targets)
            or selected.filter(~pl.col('official_source_sha256').str.contains(r'^[0-9a-f]{64}$')
                               .fill_null(False)).height):
        raise ValueError('missing or ambiguous official TX contract-day')
    selected, _ = apply_block_evidence(selected, block_manifest)
    expected = bind_entry_specifications(selected.with_columns(
        pl.lit('index_future').alias('asset_class'),
        pl.concat_str('product', 'contract', separator=':').alias('physical_contract'),
        pl.col('official_open').cast(pl.Float64).alias('observed_open'),
        *(pl.col(f'official_{key}').cast(pl.Float64).alias(key) for key in ('high', 'low', 'close')),
    ), specifications)
    daily = {key[0].isoformat(): part for key, part in expected.partition_by('date', as_dict=True).items()}
    for item in pin_bulk_tick_inventory(provider_root, days):
        fact = daily[item['date']]
        bars, coverage, _ = read_bulk_stock_tick_day(item, fact, asset_scope='all_twd')
        if coverage.height != 1 or not coverage['verified'].all():
            raise ValueError(f"TX missing full observed regular book on {item['date']}")
        yield item, fact, bars


def build_opening_windows(marks, official, specifications, *, block_manifest, provider_root):
    """Use the same post-decision minute as the strategy for each annual reset check."""
    if (marks.is_empty() or marks['date'].null_count() or marks['date'].is_duplicated().any()
            or not marks['date'].is_sorted()):
        raise ValueError('TX opening windows require an ordered market-day reference')
    targets = (marks.select('date', 'contract').with_columns(pl.col('date').dt.year().alias('year'))
               .group_by('year', maintain_order=True).first().drop('year'))
    clocks = [decision_clock_contract(decision, asset_scope='all_twd') for decision in ('08:45', '09:00')]
    openings = []
    for item, fact, bars in _verified_tx_tick_days(targets, official, specifications,
            block_manifest=block_manifest, provider_root=provider_root):
        for clock in clocks:
            entry = observed_window_entries(bars, clock)
            if entry.height != 1 or entry['entry_volume'][0] < 1:
                raise ValueError(f"TX opening has no positive volume on {item['date']} at {clock['decision_time']}")
            openings.append(entry.with_columns(pl.lit(clock['decision_time']).alias('decision_time'),
                pl.lit(clock['window_start_minute']).alias('window_start_minute'),
                pl.lit(clock['window_end_minute']).alias('window_end_minute'),
                pl.lit(fact['contract'][0]).alias('contract'),
                pl.lit(fact['official_source_sha256'][0]).alias('official_source_sha256'),
                pl.lit(item['receipt_sha256']).alias('trade_receipt_sha256')))
    if len(openings) != 2 * targets.height:
        raise ValueError('TX opening source inventory did not cover every configured window')
    return pl.concat(openings).sort('date', 'decision_time')


def build_pre_expiry_valuations(marks, official, specifications, *, block_manifest, provider_root):
    """Bind a fully observed valuation minute strictly before TX expiry."""
    targets = marks.filter(pl.col('cash_settlement_event')).select('date', 'contract')
    valuations = []
    for item, fact, bars in _verified_tx_tick_days(targets, official, specifications,
            block_manifest=block_manifest, provider_root=provider_root):
        if fact['date'][0] != fact['official_expiry'][0]:
            raise ValueError(f"TX final-trading session differs on {item['date']}")
        clock = fact['spec_expiry_time'][0]
        hour, minute, second = map(int, clock.split(':'))
        if second:
            raise ValueError('TX expiry clock differs from the full-minute valuation policy')
        mark = bars.filter(pl.col('minute') < hour * 60 + minute).sort('minute').tail(1)
        if mark.height != 1 or mark['volume'][0] < 1:
            raise ValueError(f"TX has no verified pre-expiry valuation minute on {item['date']}")
        valuations.append(mark.select('date', 'physical_contract',
            pl.col('minute').alias('value_available_by_minute'), pl.col('vwap').alias('mark_price'),
            pl.col('volume').alias('observed_contracts'), 'source_file_sha256').with_columns(
            pl.lit(clock).alias('expiry_clock'), pl.lit(fact['contract'][0]).alias('contract'),
            pl.lit(fact['official_source_sha256'][0]).alias('official_source_sha256'),
            pl.lit(item['receipt_sha256']).alias('trade_receipt_sha256')))
    if len(valuations) != targets.height:
        raise ValueError('TX pre-expiry valuation inventory did not cover every expiring contract')
    return pl.concat(valuations).sort('date')


def write_opening_windows(marks_manifest, projection_manifest, specifications, block_manifest,
                          provider_root, output, *, pre_expiry=False):
    if output.exists() or output.is_symlink():
        raise FileExistsError('use a new TX opening-window evidence directory')
    marks = marks_manifest.with_name('daily_account_marks.parquet')
    official = projection_manifest.with_name('tx_contract_days.parquet')
    inputs = (marks_manifest, marks, projection_manifest, official, specifications, block_manifest)
    pins = {str(path): sha256_file(path) for path in inputs}
    mark_receipt = json.loads(marks_manifest.read_bytes())
    day_receipt = json.loads(projection_manifest.read_bytes())
    if (mark_receipt.get('contract') != 'tx_daily_account_settlement_mark_research_v1'
            or mark_receipt.get('data_sha256') != pins[str(marks)]
            or day_receipt.get('contract') != 'tx_contract_day_research_audit_projection_v1'
            or day_receipt.get('projection_sha256') != pins[str(official)]):
        raise ValueError('TX opening inputs differ from reviewed daily source receipts')
    market_days = pl.read_parquet(marks, columns=['date', 'contract', 'cash_settlement_event'])
    if market_days.height != mark_receipt['market_sessions']:
        raise ValueError('TX market day count differs from the marks receipt')
    builder = build_pre_expiry_valuations if pre_expiry else build_opening_windows
    windows = builder(market_days, pl.read_parquet(official), pl.read_parquet(specifications),
                      block_manifest=block_manifest, provider_root=provider_root)
    if any(sha256_file(Path(path)) != digest for path, digest in pins.items()):
        raise ValueError('TX opening source changed during readback')
    output.mkdir(parents=True)
    path = output / ('pre_expiry_valuations.parquet' if pre_expiry else 'annual_opening_windows.parquet')
    atomic_write_parquet(path, windows)
    result = {'contract': 'source_bound_tx_year_opening_one_minute_vwap_research_v1',
              'observed_at_utc': datetime.now(UTC).isoformat(), 'market_days_checked': market_days.height,
              'annual_opening_days': windows['date'].n_unique(), 'source_verified_windows': windows.height,
              'input_sha256': pins, 'implementation_sha256': sha256_file(Path(__file__)),
              'data_path': str(path), 'data_sha256': sha256_file(path), 'provider_calls': 0,
              'historical_source_delivery_clock_verified': False, 'benchmark_training_admitted': False}
    if pre_expiry:
        result['contract'] = 'source_bound_tx_pre_expiry_one_minute_vwap_research_v1'
        result['expiry_days'] = result.pop('annual_opening_days')
    atomic_write_json(output / 'manifest.json', result)
    return result


def write_account_event_replay(plan_path: Path, plan_sha256: str, output: Path) -> dict:
    """Build and read back the canonical replay from an explicit scoped event plan."""
    import numpy as np
    from stockagent.data.tw_futures_account_calendar import _calendar_from_nodes, build_futures_account_calendar
    from stockagent.data.tw_futures_benchmark import (
        TxOneContractReplayContext, tx_one_contract_event_cost, tx_one_contract_replay_from_payload,
        tx_one_contract_replay_input_fingerprint, tx_one_contract_replay_payload,
    )
    from stockagent.data.tw_index_futures import TAIFEX_INDEX_FUTURES_MULTIPLIERS

    if output.exists() or output.is_symlink():
        raise FileExistsError('use a new TX replay directory')
    raw = plan_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != plan_sha256:
        raise ValueError('TX event plan SHA-256 differs')
    plan = json.loads(raw)
    if plan.get('contract') != 'tx_one_contract_dated_account_event_plan_research_v1':
        raise ValueError('unsupported TX event plan contract')
    sources = {Path(path): digest for path, digest in plan['source_sha256'].items()}
    if not sources or any(sha256_file(path) != digest for path, digest in sources.items()):
        raise ValueError('TX event plan is missing referenced originals or their hashes differ')
    decisions = plan['decision_dates']
    holidays = plan['account_only_dates']
    all_dates = decisions + holidays
    if (not decisions or len(set(all_dates)) != len(all_dates) or not plan['events']
            or any(day != str(np.datetime64(day, 'D')) for day in all_dates)):
        raise ValueError('TX event plan needs exact unique ISO dates and events')
    days = sorted(all_dates)
    account_only = np.isin(days, holidays)
    if "independent_opening" in plan and days[0] < decisions[0]:
        calendar = _calendar_from_nodes(
            np.asarray(days, dtype="datetime64[D]"),
            np.asarray(decisions, dtype="datetime64[D]"),
            account_only,
        )
    else:
        calendar = build_futures_account_calendar(decisions, days, account_only)
    if len(calendar.dates) != len(days):
        raise ValueError('TX event plan cannot discard account dates outside the requested scope')

    def price_cost(row):
        event = dict(row)
        if 'cost_twd' in event:
            raise ValueError('TX event plan costs must be derived from price and dated fees')
        if event['event'] in {'open', 'close', 'cash_settlement'}:
            fees = event.pop('fee')
            event.update(tx_one_contract_event_cost(event['price'],
                when=datetime.fromisoformat(event['time']), **fees))
        elif 'fee' in event:
            raise ValueError('only TX trades and cash settlements incur fees')
        elif event['event'] == 'mark':
            event['cost_twd'] = 0.
        return event

    events = [price_cost(row) for row in plan['events']]
    opening = price_cost(plan['independent_opening']) if 'independent_opening' in plan else None
    flat_dates = plan.get('flat_market_dates', [])
    if (not isinstance(flat_dates, list) or len(set(flat_dates)) != len(flat_dates)
            or not set(flat_dates).issubset(decisions)):
        raise ValueError('TX account plan has invalid flat market dates')
    kwargs = dict(initial_capital_twd=plan['initial_capital_twd'],
                  multiplier_twd_per_point=TAIFEX_INDEX_FUTURES_MULTIPLIERS['TX'], opening_event=opening,
                  require_market_close_position=not flat_dates)
    if 'account_policy' in plan:
        kwargs['account_policy'] = plan['account_policy']
    execution_hash = hashlib.sha256((sha256_file(Path(__file__)) + sha256_file(
        ROOT / 'stockagent/data/tw_futures_benchmark.py') + sha256_file(
        ROOT / 'stockagent/research/taifex_transaction_tax.py')).encode('ascii')).hexdigest()
    context = TxOneContractReplayContext(plan_sha256, execution_hash, calendar.fingerprint,
        tx_one_contract_replay_input_fingerprint(events, **kwargs))
    payload = tx_one_contract_replay_payload(events, calendar=calendar, context=context, **kwargs)
    verified = tx_one_contract_replay_from_payload(payload, context=context)
    if flat_dates:
        flat = verified['end_contract_months'] == ''
        if (not np.array_equal(flat[calendar.decision_indices], np.isin(calendar.decision_dates.astype(str), flat_dates))
                or not flat[calendar.account_only_indices].all()):
            raise ValueError('TX replay must close at precisely the selected gap boundaries')
    if sha256_file(plan_path) != plan_sha256 or any(sha256_file(path) != digest for path, digest in sources.items()):
        raise ValueError('TX event source changed while preparing replay')
    output.mkdir(parents=True)
    replay_file, context_file = output / 'tx_one_contract_replay.json', output / 'tx_one_contract_context.json'
    atomic_write_json(replay_file, payload)
    atomic_write_json(context_file, asdict(context))
    result = {'contract': 'source_bound_tx_one_contract_account_research_receipt_v1',
              'observed_at_utc': datetime.now(UTC).isoformat(), 'event_plan_sha256': plan_sha256,
              'decision_days': len(calendar.decision_dates), 'account_days': len(calendar.dates),
              'initial_capital_twd': plan['initial_capital_twd'], 'event_count': len(events),
              'rolls': int(verified['cash_settlement_mask'].sum()),
              'replay_inputs': {str(path): sha256_file(path) for path in (replay_file, context_file)},
              'research_assumptions': plan.get('research_assumptions', []),
              'source_or_training_admitted': False}
    atomic_write_json(output / 'manifest.json', result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--daily", type=Path)
    parser.add_argument("--verified-marks-manifest", type=Path)
    parser.add_argument("--official-market-manifest", type=Path)
    parser.add_argument('--tx-contract-day-projection-manifest', type=Path)
    parser.add_argument('--dated-specifications', type=Path)
    parser.add_argument('--block-manifest', type=Path)
    parser.add_argument('--pre-expiry-valuations', action='store_true')
    parser.add_argument('--provider-root', type=Path, default=ROOT / 'data_finmind/complement')
    parser.add_argument('--account-event-plan', type=Path)
    parser.add_argument('--account-event-plan-sha256')
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    opening_inputs = (args.tx_contract_day_projection_manifest, args.dated_specifications, args.block_manifest)
    if args.account_event_plan or args.account_event_plan_sha256:
        if (not args.account_event_plan or not args.account_event_plan_sha256 or any(opening_inputs)
                or args.pre_expiry_valuations or args.verified_marks_manifest or args.official_market_manifest
                or args.reference or args.daily):
            parser.error('account replay requires only the explicit event plan and its SHA-256')
        print(json.dumps(write_account_event_replay(args.account_event_plan, args.account_event_plan_sha256,
                                                   args.output), ensure_ascii=False))
        return
    if any(opening_inputs) or args.pre_expiry_valuations:
        if (not all(opening_inputs) or args.verified_marks_manifest is None or args.official_market_manifest
                or args.reference or args.daily):
            parser.error('opening window evidence needs verified marks, official projection, specifications and block evidence')
        print(json.dumps(write_opening_windows(args.verified_marks_manifest, *opening_inputs,
            args.provider_root, args.output, pre_expiry=args.pre_expiry_valuations), ensure_ascii=False))
        return
    if args.verified_marks_manifest is not None or args.official_market_manifest is not None:
        if (args.verified_marks_manifest is None or args.official_market_manifest is None
                or args.reference is not None or args.daily is not None):
            parser.error('same-day roll evidence needs both manifests')
        print(json.dumps(write_same_day_roll_marks(args.verified_marks_manifest,
                         args.official_market_manifest, args.output), ensure_ascii=False))
        return
    if args.reference is None or args.daily is None:
        parser.error('daily mark preparation needs --reference and --daily')
    if args.output.exists():
        raise FileExistsError("preserve earlier data; use a new dataset directory")
    reference = pl.read_parquet(args.reference)
    daily = (pl.scan_parquet(args.daily).filter(pl.col("product") == "TX")
             .select("date", "product", "contract", "accounting_only_date", "official_settlement",
                     "settlement", "daily_mark", "observed_close", "official_row_observed",
                     "source_row_observed", "cash_settlement", "final_settlement_price").collect())
    result = build(reference, daily)
    args.output.mkdir(parents=True)
    table = args.output / "daily_account_marks.parquet"
    result.write_parquet(table)
    manifest = {"contract": "tx_daily_account_settlement_mark_research_v1",
                "observed_at_utc": datetime.now(UTC).isoformat(),
                "start_date": str(result["date"][0]), "end_date": str(result["date"][-1]),
                "market_sessions": result.height,
                "final_settlement_sessions": result.filter(pl.col("cash_settlement_event")).height,
                "daily_settlement_sessions": result.filter(~pl.col("cash_settlement_event")).height,
                "data_sha256": sha256_file(table),
                "inputs_sha256": {str(p): sha256_file(p) for p in
                                  (args.reference, args.daily, Path(__file__), Path(mark_audit.__file__))},
                "research_only": True, "historical_point_in_time": False,
                "one_contract_benchmark_admitted": False, "training_admitted": False,
                "limitations": ["Marks are not trade prices; entry and roll observations are separate.",
                                "Account-only dates, broker funding, fee/tax and intraday margin are not modeled.",
                                "Dated source availability and own-contract continuity require further verification."]}
    (args.output / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(manifest, ensure_ascii=False))


if __name__ == "__main__":
    main()
