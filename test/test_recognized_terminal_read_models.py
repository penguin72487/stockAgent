"""Logical approved duplicates never remove raw data or unrelated fills."""
from contextlib import contextmanager
import json

import pytest

from stockagent.live import paper_mode_commit as commit
from stockagent.live.paper_mode_snapshot import ModeSnapshotWriter, _directory, _put_object
from stockagent.private_json import ledger_bytes, ledger_lines_bytes


@pytest.mark.parametrize('reader', ['columnar', 'arrow', 'rows'])
def test_only_known_duplicate_clocks_are_projected_once(tmp_path, monkeypatch, reader):
    import os
    root = tmp_path / 'state'
    root.mkdir()
    row = dict(order_id='private-close', position_id='private-cohort', session_date='2026-11-13',
        recorded_at='2026-11-13T13:31:00+08:00', fill_at='2026-11-13T13:30:00+08:00', market='mode',
        symbol='2330', purpose='13_30_unlimited_close_paper_settlement', price=995., quantity=1000,
        simulation_only=True, status='filled')
    duplicate = dict(row, recorded_at='2026-11-13T13:32:00+08:00')
    # An unapproved new occurrence must stay visible for investigation.
    unknown = dict(row, recorded_at='2026-11-13T13:33:00+08:00')
    raw = ledger_lines_bytes([row, duplicate, unknown])
    for name in ('fills.jsonl', 'orders.jsonl'):
        (root / name).write_bytes(raw)
    mode = {'market': 'mode', 'session_date': '2026-11-13', 'positions': {},
            'retained_terminal_reconciliations': [{'operation_id': 'approved'}]}
    state = {'enabled_markets': ['mode'], 'modes': {'mode': mode}}
    writer = ModeSnapshotWriter(root)
    writer.prepare(state)
    decision = {'contract': commit.CONTRACT, 'id': 'a'*32, 'observed': {
        name: {'selected': [row], 'duplicate_clocks': {row['order_id']: [duplicate['recorded_at']]}}
        for name in ('orders.jsonl', 'fills.jsonl')}}
    fd = _directory(root)
    try:
        reference, _ = _put_object(fd, ledger_bytes(decision) + b'\n')
    finally:
        os.close(fd)
    (root / commit.RECOGNIZED).write_text(json.dumps({'contract': commit.CONTRACT,
        'decisions': [{'id': decision['id'], 'decision': reference, 'operation_id': 'approved'}]}))
    (root / 'state.json').write_text(json.dumps(state))
    from stockagent.live import tw_day_trade_dashboard as dashboard
    monkeypatch.setenv('STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR', str(tmp_path / 'indexes'))
    if reader == 'rows':
        monkeypatch.setattr(dashboard, '_projected_ledger_session_frame', lambda *args, **kwargs: None)
        @contextmanager
        def no_batches(*args, **kwargs):
            yield None
        monkeypatch.setattr(dashboard, '_projected_recent_ledger_batches', no_batches)
    page = dashboard.build_dashboard_event_page(state_dir=root, session_date='2026-11-13',
        symbol='2330' if reader == 'arrow' else '', limit=100)
    fills = [value for value in page['rows'] if value['event_kind'] == 'fill']
    assert {value['recorded_at'] for value in fills} == {row['recorded_at'], unknown['recorded_at']}
    assert not any('order_id' in value or 'position_id' in value for value in page['rows'])
    assert (root / 'fills.jsonl').read_bytes() == raw
    assert (root / 'orders.jsonl').read_bytes() == raw
    # A receipt alone, before the financial state publishes its scope, cannot
    # conceal anything. No general order-ID dedup or last-writer-wins rule.
    assert commit.recognized_rows(root, state={'modes': {'mode': {}}}) == {}
    (root / commit.RECOGNIZED).unlink()
    with pytest.raises(OSError, match='missing'):
        commit.recognized_rows(root, state=state)
