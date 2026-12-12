import json
from types import SimpleNamespace

import polars as pl

from services.discord_bot import bot
from stockagent.live.tw_completed_session_source import STOCK_CLOSE_SOURCES, qualified_stock_close_events


def test_discord_accepts_exact_official_stock_close_without_a_successful_aggregate(tmp_path, monkeypatch):
    day = '2026-11-27'
    stock = tmp_path / 'stock'
    stock.mkdir()
    publications = tmp_path / 'publications'
    (publications / 'close_event').mkdir(parents=True)
    (publications / 'close_event/latest.json').write_text(json.dumps({'status': 'failed'}))
    events = tmp_path / 'events/latest.json'
    events.parent.mkdir()
    datasets = {}
    for name, provider in STOCK_CLOSE_SOURCES.items():
        pl.DataFrame({'date': [day]}).write_parquet(stock / f'{name}.parquet')
        datasets[name] = {'dataset': name, 'source': provider, 'applied_version': 'accepted-'+name,
                          'observed_version': 'accepted-'+name, 'last_download_status': 'ok',
                          'last_applied_at_taipei': day+'T14:00:00+08:00'}
    events.write_text(json.dumps({'datasets': datasets}))
    # Exercise the actual shared event contract in the admitted Discord owner.
    # The independently versioned source finalizer is tested under its own ABI.
    accepted = qualified_stock_close_events(publications, expected_date=day, live_root=stock)
    assert accepted is not None
    receipt = tmp_path / 'completed.json'
    current = {'status': 'ok', 'expected_date': day, 'live_root': str(stock), 'source_publication_phase': 'close_event',
               'source_publication_completed_at_taipei': accepted['completed_at_taipei'],
               'source_publication_evidence': accepted, 'after': {'current': True, 'dates': {'stock_panel': day,
                                                                                          'public_features': day}}}
    receipt.write_text(json.dumps(current))
    monkeypatch.setattr(bot, '_completed_session_receipt_paths', lambda: (receipt, publications))
    monkeypatch.setattr(bot, '_completed_session_target_date', lambda _: day)
    status = SimpleNamespace(cfg=SimpleNamespace(day_trade_rule_data_dir=str(stock)))
    assert bot._completed_session_publication_ready(status)
    assert bot._completed_session_receipt_ready(status)

    invalid = dict(current, live_root=str(tmp_path))
    receipt.write_text(json.dumps(invalid))
    assert not bot._completed_session_receipt_ready(status)
    receipt.write_text(json.dumps(current))
    datasets['tpex_daily_ohlcv']['observed_version'] = 'new-not-applied-version'
    events.write_text(json.dumps({'datasets': datasets}))
    assert not bot._completed_session_publication_ready(status)
    assert not bot._completed_session_receipt_ready(status)
    datasets['tpex_daily_ohlcv']['applied_version'] = 'new-not-applied-version'
    events.write_text(json.dumps({'datasets': datasets}))
    assert bot._completed_session_publication_ready(status)
    assert not bot._completed_session_receipt_ready(status)  # requires a newer fenced derivation
