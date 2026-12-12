"""Run exact futures-partition SDK calls under the existing FinLab owner.

The isolated SDK shares the owner's native authenticated session; it never
logs in or takes an account lock. Callers retain quota, timing and disk gates.
"""
from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile

from downloader.artifact_io import atomic_write_json, sha256_file

SDK_NAME = 'finlab-2.2.18-cp312-cp312-manylinux_2_24_x86_64.manylinux_2_28_x86_64.whl'
SDK_SHA256 = '70fdd2e3fcee81332510bf81abd00d9703f1ed799e1d9446fe4a577133a10a22'
MINUTE_RECOVERY_CONTRACT = 'finlab_exact_month_closed_minute_recovery_v1'
FUTURES_RANGE_MAX_DAYS = 31
FUTURES_REQUESTS_PER_PASS = 4


def validate_futures_range_days(days: list[date]) -> list[date]:
    """Allow a finite exact-date plan to span calendar weekends."""
    selected = sorted(days)
    if (not 2 <= len(selected) <= FUTURES_RANGE_MAX_DAYS or len(set(selected)) != len(selected)
            or (selected[-1] - selected[0]).days >= FUTURES_RANGE_MAX_DAYS):
        raise ValueError('futures range requires unique exact dates within 31 calendar days')
    for earlier, later in zip(selected, selected[1:]):
        if any((earlier + timedelta(days=offset)).weekday() < 5
               for offset in range(1, (later - earlier).days)):
            raise ValueError('futures range cannot span an unrequested weekday')
    return selected


def read_native_futures_minutes(root: Path, key: str, day: date):
    """Read a native receipt under its original validator without source calls."""
    import polars as pl
    from scripts.download_finlab_intraday import _partition_paths, _stored_receipt, _validate_frame
    from downloader.provider_priority import _finlab_futures_partition

    _finlab_futures_partition({'dataset': key, 'partition': day.isoformat()})
    root = root.resolve(strict=True)
    path = _partition_paths(root, key, day)[0]
    before = path.read_bytes()
    receipt = _stored_receipt(path, root, key, day, verify_hash=True)
    if not receipt or receipt.get('status') != 'downloaded_unverified_for_pit':
        raise ValueError('native minute receipt or payload failed verification')
    if (receipt.get('source_contract') != 'finlab_futures_contract_month_minute_v1'
            or receipt.get('source_grain') != 'futures_contract_month_trade_day_left_labelled_minute'
            or receipt.get('raw_volume_unit') != 'contracts' or receipt.get('volume_scope') != 'outright_only'):
        raise ValueError('unsupported futures minute source semantics')
    payload = root/receipt['parquet_path']
    frame = pl.read_parquet(payload)
    if frame.height != receipt['rows']:
        raise ValueError('native minute row count differs')
    _validate_frame(frame, key, day, attrs={'volume_scope': receipt['volume_scope']})
    if frame.filter(pl.col('volume') != pl.col('volume').floor()).height:
        raise ValueError('fractional source contract count')
    if path.read_bytes() != before or sha256_file(payload) != receipt['sha256']:
        raise ValueError('native source changed during readback')
    return frame, {**receipt, 'receipt_path': str(path), 'receipt_sha256': sha256_file(path),
                   'data_path': str(payload)}


def normalize_finlab_futures_minutes(frame, *, key: str, day: date, physical_contract: str,
                                     source_sha256: str, asset_class: str):
    """Adapt only completed regular-session bars; retain the native VWAP.

    The source is left-labelled. A bar stamped 09:00 is observable at 09:01;
    the boundary minute at the session close is retained in the raw file but
    cannot authorize a later fill after the session has closed. Overnight
    observations require their own account/session path.
    """
    import polars as pl
    from downloader.provider_priority import _finlab_futures_partition
    from scripts.download_finlab_intraday import _validate_frame
    from stockagent.data.tw_price_rules import taifex_futures_day_session_minutes
    from stockagent.data.tw_stock_futures_kbars import normalize_futures_kbars, empty_minute_bars

    _finlab_futures_partition({'dataset': key, 'partition': day.isoformat()})
    product, month = key.split(':', 1)[1].split('_', 1)
    if physical_contract != product+':'+month:
        raise ValueError('FinLab recovery requires an exact physical month')
    _validate_frame(frame, key, day, attrs={'volume_scope': 'outright_only'})
    if 'vwap' not in frame.columns or frame.filter(
            pl.col('vwap').is_null() | ~pl.col('vwap').is_finite()
            | (pl.col('volume') != pl.col('volume').floor())
            | ((pl.col('volume') > 0) & ~pl.col('vwap').is_between(
                pl.col('low')-1e-9, pl.col('high')+1e-9))).height:
        raise ValueError('native futures VWAP or whole-contract volume is invalid')
    start, end = taifex_futures_day_session_minutes(day, product_code=product, asset_class=asset_class)
    regular = frame.filter(pl.col('session') == 'regular').with_columns(
        pl.col('timestamp').dt.convert_time_zone('Asia/Taipei').dt.replace_time_zone(None).alias('_label'))
    minute = pl.col('_label').dt.hour().cast(pl.Int32)*60+pl.col('_label').dt.minute()
    if regular.filter(~minute.is_between(start, end)).height:
        raise ValueError('FinLab regular minute lies outside the dated product session')
    usable = regular.filter((minute < end) & (pl.col('volume') > 0)).with_columns(
        (minute+1).alias('_observable_minute'))
    stats = {'raw_regular_rows': regular.height, 'raw_regular_volume': int(regular['volume'].sum()),
             'excluded_close_boundary_rows': regular.filter(minute == end).height,
             'excluded_close_boundary_volume': int(regular.filter(minute == end)['volume'].sum()),
             'clock_contract': MINUTE_RECOVERY_CONTRACT}
    if usable.is_empty():
        return empty_minute_bars(), stats
    adapted = usable.select(
        (pl.col('_label')+pl.duration(minutes=1)).cast(pl.Datetime('ns')).cast(pl.Int64).alias('ts'),
        pl.lit(day).alias('trading_date'), pl.lit(key.split(':',1)[1]).alias('query_contract'),
        pl.lit('FUT').alias('security_type'),
        *(pl.col(name).alias(name.title()) for name in ('open','high','low','close','volume')),
        # Internal adapter arithmetic only; native VWAP is restored below.
        (pl.col('vwap')*pl.col('volume')).alias('Amount'))
    result = normalize_futures_kbars(adapted, code=key.split(':',1)[1], physical_contract=physical_contract,
        source_sha256=source_sha256, full_session=True, product=product, asset_class=asset_class)
    result = result.drop('vwap').join(usable.select(pl.col('_observable_minute').alias('minute'),'vwap'),
        on='minute', how='left', validate='1:1').select(empty_minute_bars().columns)
    return result, stats


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def validated_overlay(root: Path) -> Path | None:
    """Reject missing, modified or extra importable SDK files before any call."""
    location = root / 'tooling/finlab_futures_sdk_2_2_18_v1'
    wheel, overlay = location / SDK_NAME, location / 'overlay'
    try:
        if wheel.is_symlink() or _sha256(wheel.read_bytes()) != SDK_SHA256 or not overlay.is_dir():
            return None
        with zipfile.ZipFile(wheel) as archive:
            names = [n for n in archive.namelist() if n.startswith('finlab/') and not n.endswith('/')]
            names.append('finlab-2.2.18.dist-info/METADATA')
            if len(names) != len(set(names)):
                return None
            expected = set(names)
            for name in names:
                path = overlay / name
                if path.is_symlink() or not path.is_file() or _sha256(path.read_bytes()) != _sha256(archive.read(name)):
                    return None
        for path in (overlay / 'finlab').rglob('*'):
            if path.is_symlink():
                return None
            if path.is_file() and (path.suffix in {'.py', '.pyc', '.so', '.pyd', '.pth'}):
                if path.relative_to(overlay).as_posix() not in expected:
                    return None
        return overlay
    except (OSError, ValueError, KeyError, zipfile.BadZipFile):
        return None


class PartitionFailure(Exception):
    def __init__(self, category: str):
        super().__init__(category)
        self.category = category


def _bridge_reply(root: Path, key: str, query: dict, *, overlay: Path, futures_workspace: bool) -> dict:
    from finlab import get_token
    from finlab.auth import get_session

    get_token()
    session = get_session()
    if not session:
        raise PartitionFailure('authentication_failed')
    repo = Path(__file__).resolve().parents[2]
    env = dict(os.environ)
    env['PYTHONPATH'] = os.pathsep.join(filter(None, (str(overlay), str(repo), env.get('PYTHONPATH', ''))))
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    request = json.dumps({'root': str(root.resolve()), 'key': key, **query,
                          'session': session, 'futures_workspace': futures_workspace})
    try:
        child = subprocess.run([sys.executable, '-B', '-m', 'scripts.finlab_futures_sdk_bridge'],
            input=request, text=True, capture_output=True, env=env, cwd=repo, timeout=170, check=False)
        payload = json.loads(child.stdout)
        if child.returncode == 0 and isinstance(payload, dict) and payload.get('sdk_version') == '2.2.18':
            return payload
    except (subprocess.TimeoutExpired, json.JSONDecodeError, OSError, TypeError, ValueError):
        pass
    return {}


def _receipt_after_bridge(root: Path, key: str, day: date) -> dict | None:
    """Read a durable success even if the child died before acknowledging it."""
    from scripts.download_finlab_intraday import _partition_paths, _stored_receipt

    return _stored_receipt(_partition_paths(root, key, day)[0], root, key, day, verify_hash=True)


def _failure_after_bridge(root: Path, key: str, day: date, started: datetime | None = None) -> str:
    from scripts.download_finlab_intraday import _partition_paths

    _, attempt_path = _partition_paths(root, key, day)
    if started is not None:
        try:
            attempt = json.loads(attempt_path.read_bytes())
            attempted = datetime.fromisoformat(attempt['attempted_at_utc'])
            if (attempt['dataset'] == key and attempt['trade_date'] == day.isoformat()
                    and attempted.tzinfo is not None and attempted >= started
                    and isinstance(attempt['status'], str)):
                return attempt['status']
        except (OSError, ValueError, KeyError, TypeError):
            pass
    atomic_write_json(attempt_path, {'dataset': key, 'trade_date': day.isoformat(),
        'status': 'source_outcome_unknown', 'attempted_at_utc': datetime.now(UTC).isoformat(),
        'exception_class': 'FuturesSdkBridgeIncomplete', 'message_retained': False})
    return 'source_outcome_unknown'


def fetch_with_owner_session(root: Path, key: str, day: date, *, overlay: Path,
                             futures_workspace: bool = False) -> dict:
    """Copy the live owner's native session through a private stdin pipe only."""
    from scripts.download_finlab_intraday import record_failed_partition

    try:
        payload = _bridge_reply(root, key, {'day': day.isoformat()}, overlay=overlay,
                                futures_workspace=futures_workspace)
    except PartitionFailure:
        record_failed_partition(root, key, day, RuntimeError('unauthenticated: owner session unavailable'))
        raise
    if payload.get('failure'):
        raise PartitionFailure(payload['failure'])
    receipt = _receipt_after_bridge(root, key, day)
    if receipt is not None:
        return receipt
    raise PartitionFailure(_failure_after_bridge(root, key, day))


def fetch_futures_range_with_owner_session(root: Path, key: str, days: list[date], *,
                                           overlay: Path) -> dict[date, dict]:
    """A single SDK range under the same owner, reconciled to its day receipts."""
    from scripts.download_finlab_intraday import record_failed_partition

    started = datetime.now(UTC)
    try:
        reply = _bridge_reply(root, key, {'days': [day.isoformat() for day in days]},
                              overlay=overlay, futures_workspace=True)
    except PartitionFailure:
        return {day: {'failure': record_failed_partition(
            root, key, day, RuntimeError('unauthenticated: owner session unavailable'))} for day in days}
    if reply.get('failure') == 'workspace_unavailable_before_source':
        return {day: {'failure': reply['failure']} for day in days}
    replies = reply.get('outcomes', {})
    if not isinstance(replies, dict) or set(replies) - {day.isoformat() for day in days}:
        replies = {}
    results = {}
    for day in days:
        row = replies.get(day.isoformat(), {})
        if isinstance(row, dict) and isinstance(row.get('failure'), str):
            results[day] = {'failure': row['failure']}
            continue
        receipt = _receipt_after_bridge(root, key, day)
        results[day] = {'receipt': receipt} if receipt is not None else {
            'failure': _failure_after_bridge(root, key, day, started)}
    return results
