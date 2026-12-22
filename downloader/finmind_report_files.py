"""Financial/annual originals owned by the existing Sponsor queue and quota.

Document identity is company/period/category, not a /data row. Immutable bytes
and revision receipts stay private; source missing files remain incomplete.
"""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import atexit
import fcntl
from datetime import UTC, date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import threading
import time
import uuid
from types import SimpleNamespace
from typing import Callable

import requests

from downloader.artifact_io import atomic_write_json, durable_replace, sha256_file
from downloader.finmind_errors import SourceError
from downloader.parquet_integrity import signature

DATASET = 'TaiwanStockFinancialReportFile'
CONTRACT = 'finmind_private_report_originals_v1'
ENDPOINT = 'https://api.finmindtrade.com/api/v4/storage_objects'
MAX_BYTES = 96 * 1024**2
_POOL = None
_POOL_LOCK = threading.Lock()
_SESSIONS = []
_LOCAL = threading.local()


def _pool():
    global _POOL
    with _POOL_LOCK:
        if _POOL is None:
            _POOL = ThreadPoolExecutor(max_workers=8,thread_name_prefix='finmind-report')
        return _POOL


def _session():
    if not hasattr(_LOCAL,'session'):
        _LOCAL.session = requests.Session()
        with _POOL_LOCK:
            _SESSIONS.append(_LOCAL.session)
    return _LOCAL.session


def _close():
    if _POOL is not None:
        _POOL.shutdown(wait=True)
    for session in _SESSIONS:
        session.close()


atexit.register(_close)


def _http_error(response, limiter, *, stage):
    code = response.status_code
    if code in {402, 429}:
        try:
            retry = max(60, int(float(response.headers.get('Retry-After', '3600'))))
        except (ValueError, TypeError):
            retry = 3600
        limiter.defer(retry)
        raise SourceError('rate_limited', retry_after=retry)
    if code == 401:
        raise SourceError('invalid_token', retry_after=3600)
    if code == 403:
        raise SourceError('report_' + stage + '_forbidden', retry_after=3600)
    raise SourceError('report_' + stage + '_http_' + str(code), retry_after=300)


def _report_stamp(path):
    # Sponsor's worker root is resolved by main(). Never follow a redirected
    # receipt, revision directory, temporary destination or special file.
    if path.resolve() != path.absolute():
        raise ValueError('report_path_redirected')
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError('report_path_not_regular')
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _report_bytes(path, stamp):
    if stamp is None:
        return None
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        opened = os.fstat(fd)
        if (not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1
                or (opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns, opened.st_ctime_ns) != stamp
                or opened.st_size > MAX_BYTES):
            raise ValueError('report_receipt_changed')
        raw = stream.read(opened.st_size + 1)
        if len(raw) != opened.st_size or _report_stamp(path) != stamp:
            raise ValueError('report_receipt_changed')
        return raw


def _matches(row, receipt):
    if not isinstance(receipt, dict) or not isinstance(receipt.get('request'), dict):
        return False
    request = receipt['request']
    # Preserve existing v1 identities that omit the redundant dataset label.
    return (receipt.get('contract') == CONTRACT and receipt.get('state') == 'complete'
            and receipt.get('dataset', DATASET) == DATASET and request.get('dataset', DATASET) == DATASET
            and all(str(request[k]) == str(row[v]) for k, v in (
                ('data_id', 'stock_id'), ('year', 'year'), ('quarter', 'quarter'),
                ('report_category', 'category'))))


def _accepted(root, row):
    """Verify the retained receipt and return its exact file generation."""
    try:
        path = _receipt(root, row)
        observed = _report_stamp(path)
        if observed is None:
            return None
        receipt = json.loads(_report_bytes(path, observed))
        if not _matches(row, receipt):
            return None
        relative = Path(receipt['object_path'])
        if relative.is_absolute() or '..' in relative.parts:
            return None
        path = root / relative
        if path.resolve() != path.absolute():
            raise ValueError("report_object_redirected")
        observed = signature(path)
        if observed[2] != receipt['bytes'] or sha256_file(path) != receipt['sha256'] or signature(path) != observed:
            return None
        return receipt, observed
    except (OSError, ValueError, KeyError, TypeError):
        return None


def schema(con):
    con.execute('CREATE TABLE IF NOT EXISTS report_file_tasks ('
        'stock_id TEXT,year INTEGER,quarter INTEGER,category TEXT,period TEXT,state TEXT,'
        'checked_at_utc TEXT,next_check_at_utc TEXT,receipt_path TEXT,error_code TEXT,'
        'PRIMARY KEY(stock_id,year,quarter,category)) WITHOUT ROWID')
    con.execute('CREATE INDEX IF NOT EXISTS report_file_due ON report_file_tasks(state,next_check_at_utc,period DESC)')
    con.execute("CREATE INDEX IF NOT EXISTS report_file_pending_frontier ON report_file_tasks(period DESC,stock_id,category) WHERE state='pending'")
    con.execute("CREATE INDEX IF NOT EXISTS report_file_refresh_frontier ON report_file_tasks(next_check_at_utc,period DESC,stock_id,category) "
                "WHERE state IN ('failed','source_missing','complete') AND next_check_at_utc IS NOT NULL")
    con.execute('CREATE TABLE IF NOT EXISTS report_file_seeds (identity TEXT PRIMARY KEY) WITHOUT ROWID')


def seed(con, stocks, now):
    schema(con)
    # Company shares include six-digit TDR codes; ETFs/warrants are not
    # separate corporate report issuers. Match the canonical delisted universe.
    stocks = sorted({s for s in stocks if re.fullmatch(r'[1-9][0-9]{3}|9[0-9]{5}', s)})
    quarter = (now.month-1)//3+1
    fingerprint = hashlib.sha256(json.dumps([stocks, now.year, quarter]).encode()).hexdigest()
    if con.execute('SELECT 1 FROM report_file_seeds WHERE identity=?', (fingerprint,)).fetchone():
        return
    rows = []
    for year in range(2013, now.year+1):
        for q in range(1, 5):
            end = date(year+int(q==4), q*3 % 12+1, 1)-timedelta(days=1)
            if end > now.date():
                continue
            for category in (('financial_report', 'annual_report') if q == 4 else ('financial_report',)):
                rows.extend((stock, year, q, category, end.isoformat(), 'pending', None, None, None, None)
                            for stock in stocks)
    with con:
        con.executemany('INSERT OR IGNORE INTO report_file_tasks VALUES (?,?,?,?,?,?,?,?,?,?)', rows)
        con.execute('INSERT INTO report_file_seeds VALUES (?)', (fingerprint,))


def _receipt(root, row):
    return root / 'report_files/receipts' / row['stock_id'] / f"{row['year']}Q{row['quarter']}-{row['category']}.json"


def _next_rows(con,now,limit):
    """Two indexed frontiers: due refresh first, then newest missing originals.

    An OR plus ORDER BY over the entire issuer/quarter grid sorts hundreds of
    thousands of candidates for every few files. Each branch stops at LIMIT.
    """
    def rows(sql,params):
        cursor=con.execute(sql,params)
        fields=[field[0] for field in cursor.description]
        return [dict(zip(fields,row,strict=True)) for row in cursor]
    selected=rows("SELECT * FROM report_file_tasks INDEXED BY report_file_refresh_frontier "
        "WHERE state IN ('failed','source_missing','complete') AND next_check_at_utc IS NOT NULL "
        "AND next_check_at_utc<=? ORDER BY next_check_at_utc,period DESC,stock_id,category LIMIT ?",
        (now.isoformat(),limit))
    if len(selected)<limit:
        selected+=rows("SELECT * FROM report_file_tasks INDEXED BY report_file_pending_frontier "
                       "WHERE state='pending' ORDER BY period DESC,stock_id,category LIMIT ?",(limit-len(selected),))
    return selected


class _Rechecked(dict):
    """Carry the in-memory proof from this fetch only. Never serialize a path or inode."""

    def __init__(self, result, path, stamp):
        super().__init__(result)
        self.path, self.stamp = path, stamp


def _observation_only(current, row, result):
    """Only the Sponsor SQLite owner may advance time without publishing a new head."""
    if not isinstance(result, _Rechecked) or not current:
        return False
    if result.path.resolve() != result.path.absolute() or signature(result.path) != result.stamp:
        raise ValueError('cached_report_changed_before_commit')
    prior = json.loads(current)
    if not _matches(row, prior):
        raise ValueError('report_identity_mismatch')
    # Preserve the existing repair of noncanonical receipt encodings.
    if current != (json.dumps(prior, ensure_ascii=False, indent=2) + '\n').encode('utf-8'):
        return False

    def stable(doc):
        excluded = {'source_checked_at_utc', 'next_check_at_utc', 'unchanged'}
        return json.dumps({k: v for k, v in doc.items() if k not in excluded},
                          sort_keys=True, allow_nan=False)

    # All other fields count, including ETag, object, media type, source
    # identity and future fields. Never infer equality from unchanged alone.
    if stable(prior) != stable(result):
        return False
    checked = datetime.fromisoformat(result['source_checked_at_utc'])
    if checked.tzinfo is None or result['next_check_at_utc'] != _next_check(row, checked):
        raise ValueError('report_refresh_schedule_mismatch')
    return True


def fetch(root, row, token, limiter, *, session=None):
    from downloader.finmind_storage_objects import _safe_object_url
    from downloader.download_finmind_free import _record_request_start
    from downloader.finmind_pacing import for_task
    limiter = for_task(limiter, SimpleNamespace(dataset=DATASET, priority=5, kind='report_file', data_id=row['stock_id']))
    limiter.wait()
    _record_request_start(root.parent, DATASET)
    params = {'dataset': DATASET, 'data_id': row['stock_id'], 'year': row['year'],
              'quarter': row['quarter'], 'report_category': row['category']}
    own_session = session is None
    session = session or requests.Session()
    temporary = None
    checked = datetime.now(UTC)
    result = {'contract': CONTRACT, 'dataset': DATASET, 'request': params,
              'source_checked_at_utc': checked.isoformat(), 'period_end': row['period'],
              'historical_publication_time': None, 'raw_source_publish': False,
              'provider_query_requests': 1, 'signed_transfer_requests': 0}
    try:
        with session.get(ENDPOINT, params=params, headers={'Authorization': f'Bearer {token}'},
                         timeout=(10, 90), stream=True, allow_redirects=False) as response:
            if response.status_code == 404:
                return {**result, 'state': 'source_missing', 'next_check_at_utc': _next_check(row,checked),
                        'missing_basis':'official_file_404_at_observation; not_a_complete_report'}
            if response.status_code not in {302, 303, 307, 308}:
                _http_error(response, limiter, stage='api')
            target = _safe_object_url(response.headers.get('Location', ''))
        previous, previous_generation = _accepted(root, row) or (None, None)
        headers = {'Authorization': None}
        if previous and previous.get('etag'):
            headers['If-None-Match'] = previous['etag']
        with session.get(target, headers=headers, auth=(), timeout=(10, 90), stream=True,
                         allow_redirects=False) as response:
            result['signed_transfer_requests'] = 1
            if response.status_code == 304 and previous:
                path = root / previous['object_path']
                if signature(path) != previous_generation:
                    raise ValueError('cached_report_changed_during_refresh')
                refreshed = {**previous, **result, 'state': 'complete', 'unchanged': True,
                             'next_check_at_utc': _next_check(row, checked)}
                return _Rechecked(refreshed, path, previous_generation) if previous.get('etag') else refreshed
            if response.status_code != 200:
                _http_error(response, limiter, stage='object')
            folder = root / 'report_files/.incoming'
            folder.mkdir(parents=True, exist_ok=True)
            fd, name = tempfile.mkstemp(dir=folder, suffix='.part'); temporary = Path(name)
            digest = hashlib.sha256(); count = 0; magic = b''
            with os.fdopen(fd, 'wb') as output:
                for block in response.iter_content(1024**2):
                    if not block:
                        continue
                    count += len(block)
                    if count > MAX_BYTES:
                        raise ValueError('report_exceeds_size_bound')
                    magic = (magic+block[:8])[:8]
                    digest.update(block); output.write(block)
                output.flush(); os.fsync(output.fileno())
            extension = 'pdf' if magic.startswith(b'%PDF-') else 'doc' if magic.startswith(bytes.fromhex('d0cf11e0a1b11ae1')) else None
            if extension is None or count < 100:
                raise ValueError('report_is_not_pdf_or_legacy_word')
            sha = digest.hexdigest(); path = root / 'report_files/objects' / sha[:2] / (sha+'.'+extension)
            path.parent.mkdir(parents=True, exist_ok=True)
            # Serialize only the tiny CAS commit, not network transfers. Two
            # report identities may legitimately return identical bytes.
            with (root/'report_files/objects.lock').open('a') as lock:
                fcntl.flock(lock,fcntl.LOCK_EX)
                if path.is_symlink():
                    raise ValueError('report_object_redirected')
                unchanged = False
                if path.exists():
                    unchanged = (previous is not None and path == root / previous['object_path']
                                 and sha == previous['sha256'] and signature(path) == previous_generation)
                    actual = sha if unchanged else sha256_file(path)
                    if actual != sha:
                        quarantine=root/'report_files/quarantine'/(sha+'-'+uuid.uuid4().hex+'.'+extension)
                        quarantine.parent.mkdir(parents=True,exist_ok=True)
                        durable_replace(path,quarantine)
                        atomic_write_json(quarantine.with_suffix('.json'),{
                            'expected_sha256':sha,'retained_bad_sha256':actual,
                            'replacement_response_verified':True,'replacement_sha256':sha})
                        result['recovered_corrupt_object']=True
                if not path.exists():
                    os.chmod(temporary,0o444)
                    durable_replace(temporary, path); temporary = None
            result.update(state='complete', sha256=sha, bytes=count, object_path=str(path.relative_to(root)),
                          media_type=extension, etag=response.headers.get('ETag'), next_check_at_utc=_next_check(row, checked))
            if unchanged:
                return _Rechecked(result, path, previous_generation)
        return result
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
        if own_session:
            session.close()


def _next_check(row, now):
    # Recent originals can be revised; older accepted originals are reused.
    return (now+timedelta(days=1)).isoformat() if date.fromisoformat(row['period']) >= now.date()-timedelta(days=550) else None


def status(con):
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='report_file_tasks'").fetchone():
        return {'contract': CONTRACT, 'owner': 'sponsor', 'dataset': DATASET,
                'states': {}, 'candidate_files': None, 'history_complete': False,
                'state': 'awaiting_owner_seeding', 'raw_source_publish': False}
    counts = dict(con.execute('SELECT state,count(*) FROM report_file_tasks GROUP BY state'))
    waiting = con.execute("SELECT count(*) FROM report_file_tasks WHERE state='pending' OR "
                          "(state='failed' AND next_check_at_utc IS NOT NULL)").fetchone()[0]
    return {'contract': CONTRACT, 'owner': 'sponsor', 'dataset': DATASET, 'states': counts,
            'candidate_files': sum(counts.values()), 'history_complete': False,
            'remaining_initial_lookup_requests':waiting,
            'checked_candidate_files':counts.get('complete',0)+counts.get('source_missing',0),
            'source_grain': 'company/fiscal_year/quarter/report_category', 'raw_source_publish': False}


_UNBOUND = object()


def _publish_report(receipt, row, result, expected, *, from_queue=False):
    """One Sponsor writer. A retained replay still has a SQLite transition."""
    digest = result['sha256']
    if not re.fullmatch('[0-9a-f]{64}', digest) or not _matches(row, result):
        raise ValueError('report_identity_mismatch')
    revision = receipt.parent / 'revisions' / (receipt.stem+'-'+digest+'.json')
    if _report_stamp(receipt) != expected:
        raise ValueError('report_receipt_changed')
    receipt.parent.mkdir(parents=True, exist_ok=True)
    # The original worker.lock covers the full queue transaction. A second
    # writer bypassing that owner must not race the compare/publish section.
    directory = os.open(receipt.parent, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        current = _report_bytes(receipt, expected)
        first = _report_bytes(revision, _report_stamp(revision))
        if first is not None:
            original = json.loads(first)
            if not _matches(row, original) or any(original[k] != result[k] for k in ('sha256', 'bytes', 'object_path')):
                raise ValueError('report_revision_mismatch')
        # The head dates describe its publication. Current check and due
        # times always commit to report_file_tasks, including revalidations.
        stable = from_queue and _observation_only(current, row, result)
        payload = (json.dumps(result, ensure_ascii=False, indent=2) + '\n').encode('utf-8')
        if not os.path.samestat(receipt.parent.lstat(), os.fstat(directory)) or _report_stamp(receipt) != expected:
            raise ValueError('report_receipt_changed')
        if first is None:
            atomic_write_json(revision, result, mode=0o600)
        if _report_stamp(receipt) != expected:
            raise ValueError('report_receipt_changed')
        if current != payload and not stable:
            atomic_write_json(receipt, result, mode=0o600)
    finally:
        os.close(directory)


def _commit(con, root, row, result, *, expected=_UNBOUND):
    receipt = _receipt(root, row)
    if expected is _UNBOUND:
        expected = _report_stamp(receipt)
    if result['state'] == 'complete':
        _publish_report(receipt, row, result, expected, from_queue=True)
    elif _report_stamp(receipt) != expected:
        raise ValueError('report_receipt_changed')
    con.execute('UPDATE report_file_tasks SET state=?,checked_at_utc=?,next_check_at_utc=?,receipt_path=?,error_code=? '
        'WHERE stock_id=? AND year=? AND quarter=? AND category=?',
        (result['state'],result.get('source_checked_at_utc', datetime.now(UTC).isoformat()),
         result.get('next_check_at_utc'), str(receipt.relative_to(root)) if receipt.exists() else None,
         result.get('error_code'),row['stock_id'],row['year'],row['quarter'],row['category']))


def run_batch(con, root, token, account, limiter, capacity, *, maximum=32, workers=4,
              primary_ready: Callable[[datetime], bool] | None = None):
    from downloader.download_finmind_complement import _snapshot_ids, _official_delisted_ids
    from downloader.finmind_account import backfill_budget, pacing_interval, refresh_dispatch_account
    from downloader.finmind_scheduling import incremental_reservation, protected_stock_opening
    from downloader.common import RateLimitWaitCancelled
    from downloader.finmind_pacing import CancellableFinMindLimiter, live_priority_ready, work_conserving
    started=time.monotonic()
    now = datetime.now(UTC)
    stocks = _snapshot_ids(root.parent/'complement', 'TaiwanStockInfo', 'stock_id')
    stocks += list(_official_delisted_ids(root.parent/'complement'))
    seed(con, stocks, now)
    if account.get('tier') != 'SponsorPro':
        return {**status(con), 'state': 'not_entitled'}
    workers = max(1, min(8, workers))
    accepted = calls = reused = cancelled = refills = peak = 0
    pause_reason = 'batch_complete'
    capacity_pause = None
    stop = threading.Event()
    dispatch = CancellableFinMindLimiter(limiter, stop) if work_conserving(limiter) else limiter
    jobs = {}

    def acquire(row):
        if stop.is_set():
            return None
        try:
            return fetch(root, row, token, dispatch, session=_session())
        except RateLimitWaitCancelled:
            # A reserved local slot never entered the request ledger.
            return None
        except SourceError as error:
            terminal = error.code in {'rate_limited', 'invalid_token', 'report_api_forbidden'}
            if terminal:
                stop.set()
            return {'state': 'failed', 'error_code': error.code, 'stop_dispatch': terminal,
                    'next_check_at_utc': (datetime.now(UTC)+timedelta(seconds=error.retry_after)).isoformat()}
        except Exception as error:
            return {'state': 'failed', 'error_code': type(error).__name__,
                    'next_check_at_utc': (datetime.now(UTC)+timedelta(minutes=5)).isoformat()}

    def admission(now, slots):
        nonlocal account, capacity_pause
        if protected_stock_opening(now):
            return 0, 'protected_opening'
        if primary_ready is not None and primary_ready(now):
            return 0, 'primary_ready'
        sample = capacity.sample()
        if sample.get('state') not in {'admitted', 'not_enrolled'}:
            capacity_pause = sample
            return 0, 'disk_guard'
        account = refresh_dispatch_account(account, token, root.parent, now)
        if account.get('tier') != 'SponsorPro':
            return 0, 'not_entitled'
        limiter.interval_seconds = pacing_interval(account)
        reservation = incremental_reservation(root.parent, now)
        budget = backfill_budget(account, root.parent, fixed_incremental_requests=reservation['reserve_requests'],
                                 now=now, prioritize_due=True, reservation_plan=reservation, in_flight=len(jobs),
                                 priority_pacing_verified=(work_conserving(limiter)
                                     and live_priority_ready(root.parent, now)))
        free = budget['remaining'] - budget['reserve'] - len(jobs)
        if not budget['allowed'] or free <= 0:
            return 0, 'incremental_reserve'
        return min(slots, free), 'batch_complete'

    def key(row):
        return row['stock_id'], row['year'], row['quarter'], row['category']

    try:
        while True:
            # The Sponsor lock and this thread own SQLite. Rows stay in their
            # original state until the corresponding receipt has settled.
            remaining = maximum - calls - reused - len(jobs)
            if remaining > 0 and len(jobs) < workers and not stop.is_set() and pause_reason == 'batch_complete':
                now = datetime.now(UTC)
                limit, pause_reason = admission(now, min(workers - len(jobs), remaining))
                if pause_reason in {'not_entitled', 'disk_guard', 'protected_opening'}:
                    stop.set()
                if limit and not stop.is_set():
                    # Both indexed frontiers may still include in-flight rows.
                    # Read at most one window, keeping refreshes ahead of history.
                    active = {key(row) for row, _ in jobs.values()}
                    rows = [r for r in _next_rows(con, now, limit + len(active))
                            if key(r) not in active][:limit]
                    if not rows:
                        pause_reason = 'current_queue'
                    pending = []
                    for row in rows:
                        head = _report_stamp(_receipt(root, row))
                        retained = _accepted(root, row) if row['state'] == 'pending' else None
                        receipt = retained[0] if retained else None
                        if receipt and (receipt.get('next_check_at_utc') is None
                                        or receipt['next_check_at_utc'] > now.isoformat()):
                            _commit(con, root, row, receipt, expected=head)
                            reused += 1
                        else:
                            pending.append((row, head))
                    con.commit()
                    overlap = bool(jobs)
                    for row, head in pending:
                        if stop.is_set():
                            break
                        jobs[_pool().submit(acquire, row)] = row, head
                        refills += int(overlap)
                    peak = max(peak, len(jobs))
                    if len(rows) > len(pending):
                        continue  # Local reuse left room. No network wait required.
            if not jobs:
                break
            done, _ = wait(jobs, return_when=FIRST_COMPLETED)
            for future in done:
                row, head = jobs.pop(future)
                result = future.result()
                if result is None:
                    cancelled += 1
                    continue
                calls += 1
                accepted += int(result['state'] == 'complete')
                _commit(con, root, row, result, expected=head)
            con.commit()
    finally:
        # Do not let the shared pool outlive this queue turn on a failed
        # receipt CAS, admission exception or interrupted owner.
        stop.set()
        if jobs:
            wait(jobs)
    result = {**status(con), 'observed_at_utc': datetime.now(UTC).isoformat(),
              'attempted_this_run': calls, 'downloaded_this_run': accepted, 'reused_this_run': reused,
              'elapsed_seconds': round(time.monotonic()-started, 3), 'file_workers': workers,
              'pause_reason': pause_reason, 'capacity_admission': capacity_pause,
              'dispatch_version': 2, 'peak_in_flight': peak, 'rolling_refills': refills,
              'cancelled_before_request': cancelled}
    atomic_write_json(root/'report_files/status.json', result)
    return result
