"""Closed-session presentation cannot turn evidenced terminal rows into work."""
from copy import deepcopy
from datetime import datetime
import json

import pytest

from scripts import repair_tw_day_trade_flat_opening as repair
from test_tw_day_trade_flat_opening_repair import _settled_terminal_orders


@pytest.mark.parametrize('damage', [None, 'event_missing', 'wrong_quantity', 'still_working',
    'nonflat', 'not_complete', 'pending', 'unconsumed', 'future_settlement', 'same_day', 'unknown_status'])
def test_waiting_trading_day_keeps_every_financial_and_cancellation_gate(tmp_path, damage):
    mode,event = _settled_terminal_orders()
    mode['engine_status'] = 'waiting_trading_day'
    now = datetime(2026,10,8,14,tzinfo=repair.TAIPEI)
    if damage == 'wrong_quantity':event['cancelled'][1]['shares'] += 1000
    if damage == 'still_working':mode['pending_reduction_orders']['0050']['status'] = 'working'
    if damage == 'nonflat':mode['positions'] = {'p':{'signed_shares':1000}}
    if damage == 'not_complete':mode['execution_evidence_complete'] = False
    if damage == 'pending':mode['pending_entry_source_count'] = 1
    if damage == 'unconsumed':mode['processed_signal_ids'] = []
    if damage == 'future_settlement':mode['closing_auction_settled_at'] = '2026-10-09T13:30:00+08:00'
    if damage == 'same_day':now = now.replace(day=7)
    if damage == 'unknown_status':mode['engine_status'] = 'unknown'
    events = tmp_path/'events.jsonl'
    events.write_text('' if damage == 'event_missing' else json.dumps(event)+'\n')
    before = deepcopy(mode)
    assert repair._previous_terminal_orders_proven(mode,now.date(),events,completed_same_day_at=now) is (damage is None)
    assert mode == before
