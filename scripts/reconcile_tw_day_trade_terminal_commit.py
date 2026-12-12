#!/usr/bin/env python3
"""Recognize source-verified retained terminal paper rows once, never new fills.

This is an explicit, stopped-owner financial reconciliation, not liquidation,
replay, journal replacement or an executor. Preserve every raw row and clock.
The ordinary financial WAL makes checkpoint publication recoverable.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json
from stockagent.live import paper_mode_commit as commit
from stockagent.live.paper_journal import open_paper_journal_range
from stockagent.live.paper_mode_snapshot import read_paper_state
from stockagent.live.tw_day_trade_service_sync import paper_journal_generations
from stockagent.live.tw_day_trade_simulation import TAIPEI, TwDayTradeSimulationEngine
from scripts.audit_tw_day_trade_terminal_close_sources import compare, PURPOSE
from scripts.settle_tw_day_trade_official_close import official_closes

CONTRACT = 'explicit_retained_terminal_paper_reconciliation_v2'


def economic(value):
    if isinstance(value, dict):
        return {key: economic(item) for key, item in value.items()
                if key not in {'recorded_at', 'replay_generated_at'}}
    if isinstance(value, list):
        return [economic(item) for item in value]
    return value


def build_plan(root, boundary_path, raw_root, *, observed):
    boundary = json.loads(Path(boundary_path).read_bytes())
    if boundary.get('status') != 'accepted_preserved_inventory':
        raise ValueError('an exact pre-interruption controlled boundary is required')
    state = read_paper_state(root / 'state.json')
    if state.get('simulation_only') is not True or state.get('production_order_possible') is not False:
        raise ValueError('only paper state may be reconciled')
    generations = paper_journal_generations(root)
    observed_rows, all_rows = {}, {}
    for name in ('orders.jsonl', 'fills.jsonl'):
        start = boundary['ledger_inputs'][name]['size_bytes']
        with open_paper_journal_range(root / name, minimum_offset=start) as handle:
            body = handle.read(32 * 1024**2 + 1)
        if not body or len(body) > 32 * 1024**2 or not body.endswith(b'\n'):
            raise ValueError('missing or unbounded complete retained suffix')
        rows = [json.loads(line) for line in body.splitlines()]
        if any(not isinstance(row, dict) for row in rows):
            raise ValueError('retained suffix contains a non-object')
        observed_rows[name] = dict(start=start, size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest(),
                                   parent=commit._parent(root / name), selected=[])
        all_rows[name] = rows
    selected = {}
    for row in all_rows['fills.jsonl']:
        if row.get('purpose') != PURPOSE or not row.get('order_id'):
            raise ValueError('interruption includes an unsupported financial row')
        key = row['order_id']
        if key in selected and economic(selected[key]) != economic(row):
            raise ValueError('repeated settlement has conflicting financial/source values')
        selected.setdefault(key, row)  # Original earliest retained occurrence.
    markets = {row['market'] for row in selected.values()}
    days = {row['session_date'] for row in selected.values()}
    if len(markets) != 1 or len(days) != 1:
        raise ValueError('one source-verified mode/session per financial decision')
    market, day = markets.pop(), date.fromisoformat(days.pop())
    closes, sources = official_closes(raw_root, day)
    cache = {}
    def pinned(exchange, digest):
        key = exchange, digest
        if key not in cache:
            values, proofs = official_closes(raw_root / '.close_evidence' / digest, day, exchanges=(exchange,))
            if len(proofs) != 1 or proofs[0]['sha256'] != digest:
                raise ValueError('retained official source digest changed')
            cache[key] = values, proofs[0]
        return cache[key][0]
    source_audit = compare(list(selected.values()), day, closes, pinned)
    if source_audit['errors'] or source_audit['row_counts'].get('official_retained_digest_verified') != len(selected):
        raise ValueError(f'retained terminal source validation failed: {source_audit}')
    sources = list({row['path']: row for row in [*sources, *(value[1] for value in cache.values())]}.values())
    before = deepcopy(state['modes'][market])
    if before.get('ledger_state_divergence') or before.get('research_short_limit_up_close_penalty_rate'):
        raise ValueError('research-cost or unrelated divergence requires its own matching recovery contract')
    with tempfile.TemporaryDirectory(prefix='retained-terminal-preview-') as temporary:
        preview = TwDayTradeSimulationEngine(Path(temporary))
        preview.state = deepcopy(state)
        after = preview.state['modes'][market]
        for key, row in selected.items():
            position = after['positions'][row['position_id']]
            if (position.get('market') != market or position.get('session_date') != str(day)
                    or abs(position.get('signed_shares', 0)) != row['quantity']):
                raise ValueError('retained settlement does not exactly close the original cohort')
            orders, fills = [], []
            preview._book_position_close(position, after, price=row['price'],
                quote={'fill_contract': row['fill_contract'],
                       'depth_assumption': 'full_residual_ignores_close_capacity_no_exchange_fill_claim'},
                now=datetime.fromisoformat(row['fill_at']), reason=row['purpose'],
                order_type='PAPER_CLOSE_SETTLEMENT', quantity=row['quantity'], ledger_rows=(orders, fills))
            if len(orders) != 1 or len(fills) != 1:
                raise ValueError('original accounting did not produce exactly one retained close')
            for field, expected in fills[0].items():
                if field != 'recorded_at' and row.get(field) != expected:
                    raise ValueError(f'retained fill disagrees with canonical accounting: {key} {field}')
            matching_orders = [order for order in all_rows['orders.jsonl'] if order.get('order_id') == key]
            if (not matching_orders or any(economic(order) != economic(matching_orders[0]) for order in matching_orders)):
                raise ValueError('retained full paper settlement lacks consistent paired order evidence')
            for field, expected in orders[0].items():
                if field != 'recorded_at' and matching_orders[0].get(field) != expected:
                    raise ValueError(f'retained order disagrees with canonical accounting: {key} {field}')
            paired = [order for order in matching_orders if order['recorded_at'] == row['recorded_at']]
            if len(paired) != 1:
                raise ValueError('earliest retained fill must have one exact matching order clock')
            observed_rows['orders.jsonl']['selected'].append(paired[0])
            observed_rows['fills.jsonl']['selected'].append(row)
            position['terminal_close_receipt'] = deepcopy(row['terminal_close_receipt'])
            position['closing_auction_order_status'] = 'paper_settled_not_exchange_fill'
        for name, proof in observed_rows.items():
            proof['duplicate_clocks'] = {row['order_id']: sorted({
                value['recorded_at'] for value in all_rows[name]
                if value.get('order_id') == row['order_id'] and value.get('recorded_at') != row['recorded_at']
            }) for row in proof['selected']}
        remaining = sum(bool(position.get('signed_shares')) for position in after['positions'].values())
        after.update(closing_auction_pending_count=remaining, force_exit_failures=remaining,
                     execution_evidence_complete=not remaining,
                     terminal_flatten_count=int(after.get('terminal_flatten_count') or 0) + len(selected))
        if not remaining:
            after['closing_auction_settled_at'] = after['residual_conversion_completed_at'] = observed.isoformat()
        preview._mark_mode(market, observed, {}, append_history=False)
        from stockagent.live.opening_execution_latency import inventory_rebalance_quantities
        if after.get('day_trade_signal_update_policy') == 'progressive_open_reference_rebalance_v1':
            after['inventory_rebalance'] = inventory_rebalance_quantities(after)
        operation = hashlib.sha256(json.dumps(observed_rows, sort_keys=True).encode()).hexdigest()
        after.setdefault('retained_terminal_reconciliations', []).append({
            'contract': CONTRACT, 'operation_id': operation, 'recognized_unique_settlements': len(selected),
            'retained_fill_rows': len(all_rows['fills.jsonl']), 'raw_rows_preserved': True,
            'new_fill_rows': 0, 'source_verified': True, 'recorded_at': observed.isoformat()})
        after = deepcopy(after)
    if paper_journal_generations(root) != generations or read_paper_state(root / 'state.json') != state:
        raise OSError('stopped paper source changed during reconciliation planning')
    # Preserve the canonical configured symlink spelling: constructors retain
    # executed_positions_path verbatim under that same owner namespace.
    return dict(contract=CONTRACT, state_dir=str(root.absolute()), market=market, session_date=str(day),
        boundary_path=str(Path(boundary_path).absolute()), raw_root=str(raw_root.absolute()),
        observed_at=observed.isoformat(), before=before, after=after, observed=observed_rows, sources=sources,
        source_audit=source_audit, unique_settlements=len(selected), retained_fill_rows=len(all_rows['fills.jsonl']),
        newly_appended_fills=0, newly_appended_orders=0, broker_orders=0,
        journal_generations=generations, prior_state_revision=state['state_revision'],
        expected_open_positions_before=sum(bool(p.get('signed_shares')) for m in state['modes'].values() for p in m['positions'].values()),
        expected_open_positions_after=sum(bool(p.get('signed_shares')) for m in state['modes'].values() for p in m['positions'].values())-len(selected))


def apply_plan(plan, *, output):
    from stockagent.live.day_trade_maintenance import control_lease
    from scripts.promote_tw_day_trade_replay import _acquire_engine_lock
    root = Path(plan['state_dir'])
    with control_lease(owner='qualified-paper-service-preserving-recovery', timeout_seconds=0):
        lock = _acquire_engine_lock(root)
        try:
            state = subprocess.run(['systemctl', 'show', 'stockagent-tw-day-trade-simulation.service',
                '-p', 'ActiveState', '--value'], text=True, capture_output=True, check=True, timeout=5).stdout.strip()
            if state != 'inactive':
                raise ValueError('retained-row reconciliation requires the stopped native owner')
            if plan.get('contract') != CONTRACT or paper_journal_generations(root) != plan['journal_generations']:
                raise ValueError('reconciliation scope or exact journal generations changed')
            # A private JSON plan is an inspectable proposal, not financial
            # authority. Recompute from the same source bytes and clock under
            # the writer lease; reject any changed after-state or row mask.
            verified = build_plan(root, Path(plan['boundary_path']), Path(plan['raw_root']),
                                  observed=datetime.fromisoformat(plan['observed_at']))
            if verified != plan:
                raise ValueError('reconciliation plan differs from independently recomputed source/accounting')
            engine = TwDayTradeSimulationEngine(root, allow_research_commit_repair=True)
            market = plan['market']
            if (engine.state['state_revision'] != plan['prior_state_revision']
                    or engine.state['modes'][market] != plan['before'] or commit.pending(root) is not None):
                raise ValueError('reconciliation checkpoint changed or another financial decision is pending')
            # Publication of a financial repair is not a native runtime heartbeat.
            engine._engine_run_id = engine.state['engine_run_id']
            observed = datetime.now(TAIPEI)
            event = dict(event='retained_terminal_paper_rows_recognized_once', market=market,
                session_date=plan['session_date'], recorded_at=observed.isoformat(), simulation_only=True,
                unique_settlements=plan['unique_settlements'], retained_fill_rows=plan['retained_fill_rows'],
                broker_fill=False, new_fill_rows=0, native_runtime_resumed=False)
            decision = commit.decide(root, market=market, before=plan['before'], after=plan['after'],
                rows={'events.jsonl': [event]}, observed=plan['observed'], sources=plan['sources'],
                recorded_at=observed.isoformat())
            engine.recover_mode_financial_commit()
            if (engine.state['modes'][market] != plan['after'] or paper_journal_generations(root)['fills.jsonl'] != plan['journal_generations']['fills.jsonl']
                    or paper_journal_generations(root)['orders.jsonl'] != plan['journal_generations']['orders.jsonl']):
                raise RuntimeError('retained recognition changed a raw fill/order or diverged from preview')
            result = dict(contract=CONTRACT, status='recognized_retained_rows_not_runtime_recovery',
                state_dir=str(root.resolve()),
                market=market, commit_id=decision['id'], financial_decision=decision['reference'],
                source_audit=plan['source_audit'], unique_settlements=plan['unique_settlements'],
                retained_fill_rows=plan['retained_fill_rows'], newly_appended_fills=0, newly_appended_orders=0,
                broker_orders=0, native_runtime_resumed=False, expected_open_positions_after=plan['expected_open_positions_after'],
                state_revision=engine.state['state_revision'], published_at=observed.isoformat())
            from stockagent.private_json import ledger_bytes
            result['complete_mode_values_sha256'] = hashlib.sha256(ledger_bytes(engine.state['modes'])).hexdigest()
            atomic_write_json(output, result, durable=True)
            return result
        finally:
            lock.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path)
    parser.add_argument('--boundary', type=Path)
    parser.add_argument('--raw-root', type=Path, default=ROOT / 'data_tw_public/raw')
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if args.apply:
        if args.output is None or args.output.exists():
            parser.error('apply requires a new output receipt')
        result = apply_plan(json.loads(args.plan.read_bytes()), output=args.output)
    else:
        if args.state_dir is None or args.boundary is None or args.plan.exists():
            parser.error('planning requires state-dir, boundary and a new plan path')
        result = build_plan(args.state_dir, args.boundary, args.raw_root, observed=datetime.now(TAIPEI))
        atomic_write_json(args.plan, result, durable=True)
    print(json.dumps({key: result.get(key) for key in ('status', 'market', 'unique_settlements',
        'retained_fill_rows', 'expected_open_positions_after')}, ensure_ascii=False))


if __name__ == '__main__':
    main()
