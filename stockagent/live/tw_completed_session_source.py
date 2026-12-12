"""Shared read-only proof for a stock close accepted from downloader events."""
from datetime import date, datetime, time
import json
from pathlib import Path
from zoneinfo import ZoneInfo


STOCK_CLOSE_SOURCES = {'twse_daily_ohlcv': 'TWSE', 'tpex_daily_ohlcv': 'TPEx'}
STOCK_CLOSE_EVENT_CONTRACT = 'stock_close_from_downloader_events_v1'
TAIPEI = ZoneInfo('Asia/Taipei')


def stock_close_max_date(path):
    try:
        import polars as pl
        from stockagent.data.polars_io import scan_parquet

        value = (scan_parquet(path).select(pl.col('date').cast(pl.Date, strict=False).max())
                 .collect().item())
        return value.isoformat() if value is not None else None
    except Exception:
        return None  # Not a source acknowledgment; the caller must fail closed.


def qualified_stock_close_events(publication_root, *, expected_date, live_root, dates_checked=False,
                                 observed=None, max_date=stock_close_max_date):
    """Require both official observations and their applied, current versions."""
    checked = observed or datetime.now(TAIPEI)
    try:
        day = date.fromisoformat(expected_date)
        if day.isoformat() != expected_date or checked.utcoffset() is None:
            return None
    except (ValueError, TypeError, AttributeError):
        return None
    close_at = datetime.combine(day, time(13, 30), TAIPEI)
    receipt_path = Path(publication_root).parent / 'events' / 'latest.json'
    try:
        state = json.loads(receipt_path.read_bytes())
    except (OSError, ValueError, UnicodeError):
        return None
    rows = state.get('datasets') if isinstance(state, dict) else None
    if checked < close_at or not isinstance(rows, dict):
        return None
    proof = {}
    for name, source in STOCK_CLOSE_SOURCES.items():
        row = rows.get(name)
        if (not isinstance(row, dict) or row.get('dataset') != name or row.get('source') != source
                or row.get('last_download_status') not in ('ok', 'up_to_date')
                or not isinstance(row.get('applied_version'), str) or not row['applied_version']
                or row.get('observed_version') != row['applied_version']):
            return None
        try:
            applied = datetime.fromisoformat(str(row.get('last_applied_at_taipei')))
        except ValueError:
            return None
        if applied.utcoffset() is None or not close_at <= applied <= checked:
            return None
        if not dates_checked and (live_root is None or max_date(Path(live_root) / f'{name}.parquet') != expected_date):
            return None
        proof[name] = {'source': source, 'applied_version': row['applied_version'],
                       'applied_at_taipei': applied.astimezone(TAIPEI).isoformat(),
                       'download_status': row['last_download_status'], 'effective_end_date': expected_date}
    return {'contract': STOCK_CLOSE_EVENT_CONTRACT, 'source_event_receipt': str(receipt_path),
            'source_versions': proof, 'completed_at_taipei': max(v['applied_at_taipei'] for v in proof.values()),
            'observed_at_taipei': checked.astimezone(TAIPEI).isoformat()}
