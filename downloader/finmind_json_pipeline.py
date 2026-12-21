"""Overlap bounded JSON I/O inside the existing Complement queue owner.

Do not turn concurrency into a larger entitlement. Threads use independent,
reused HTTP sessions and the shared limiter/traffic ledger. Only the owner
selects, claims and updates its SQLite queue. Independent keys may publish
through a bounded pool; the owner acknowledges only durable receipts.
One large option turn may overlap independent work. Bulk ranges, overlapping
history and derived queries keep their canonical handlers.
"""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import UTC, datetime, timedelta
from decimal import getcontext, localcontext, setcontext
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import threading
import time
import uuid

import pyarrow as pa
import requests
from downloader.common import RateLimitWaitCancelled
from downloader.artifact_io import atomic_write_json
from downloader.finmind_pacing import CancellableFinMindLimiter
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

CONFIG = Path(__file__).resolve().parents[1] / 'configs/finmind_json_pipeline.json'
CONTRACT_VERSION = 36  # Overlap authenticated receipt reads with unrelated publications.
LOCAL_PREFLIGHT_ERRORS = frozenset({'local_traffic_busy', 'local_traffic_unavailable'})
# A fully occupied 180 ms clock already consumes an entire SponsorPro hour.
# Allow up to six starts/s only with at least one minute of verified slack
# after reservation and in-flight deductions. Retain the standard pace near
# either ceiling and the provider's own cooldown for every lane.
CATCHUP_INTERVAL = 1 / 6
CATCHUP_MIN_HEADROOM = 360


def settings(path=CONFIG, *, max_requests_per_cycle=None):
    value = json.loads(path.read_bytes())
    if value.get('schema_version') != 1 or type(value.get('enabled')) is not bool:
        raise ValueError('invalid_json_pipeline_configuration')
    value.setdefault('publication_workers', 1)
    for key, minimum, maximum in (('download_workers', 1, 32), ('max_batch_requests', 1, 2400),
                                 ('publication_workers', 1, 4),
                                 ('max_requests_per_cycle', 1, 10000),
                                 ('max_buffered_response_bytes', 64 * 1024**2, 1024**3)):
        if type(value.get(key)) is not int or not minimum <= value[key] <= maximum:
            raise ValueError('invalid_json_pipeline_configuration')
    if max_requests_per_cycle is not None:
        if type(max_requests_per_cycle) is not int or max_requests_per_cycle < 0:
            raise ValueError('invalid_json_pipeline_cycle_limit')
        # Finite/operator runs cannot calibrate the production work quantum.
        value['max_requests_per_cycle'] = max_requests_per_cycle
    fingerprint = hashlib.sha256(json.dumps([CONTRACT_VERSION, value], sort_keys=True).encode()).hexdigest()
    return {**value, 'configuration_sha256': fingerprint}


def _publication_context(context):
    setcontext(context.copy())


class Sessions:
    """Account-scoped sessions/publication pool; drain before owner release."""
    def __init__(self, *, traffic_root=None):
        self.local = threading.local()
        self.sessions = []
        self.lock = threading.Lock()
        self.traffic_root, self.traffic_anchor = traffic_root, None
        self.reservation_reads = None
        self.publication_executor = None
        self.publication_workers = None
        self._hourly_window_probe = None

    def window_has_slack(self, now, limit):
        if self.traffic_anchor is None:
            return False
        checked = self._hourly_window_probe
        if checked is None or checked[0] != limit or not 0 <= (now - checked[1]).total_seconds() < 1:
            try:
                cutoff = (now - timedelta(hours=1)).isoformat()
                # Only a bound is needed. Keep one extra second of slack for
                # starts between checks; never infer slack from a failed read.
                full = self.traffic_anchor.execute(
                    'SELECT 1 FROM requests WHERE started_at_utc>? AND started_at_utc<=? LIMIT 1 OFFSET ?',
                    (cutoff, now.isoformat(), limit - CATCHUP_MIN_HEADROOM - 6),
                ).fetchone() is not None
            except sqlite3.Error:
                full = True
            self._hourly_window_probe = checked = (limit, now, not full)
        return checked[2]

    def publisher(self, workers):
        """Owner-thread admission only; drain before releasing this account."""
        if self.publication_executor is None:
            self.publication_workers = workers
            self.publication_executor = ThreadPoolExecutor(
                max_workers=workers, thread_name_prefix='finmind-json-publish',
                initializer=_publication_context, initargs=(getcontext().copy(),))
        elif workers != self.publication_workers:
            raise ValueError('publication_configuration_changed_during_cycle')
        return self.publication_executor

    def get(self):
        if not hasattr(self.local, 'session'):
            self.local.session = requests.Session()
            with self.lock:
                self.sessions.append(self.local.session)
        return self.local.session

    def __enter__(self):
        if self.traffic_root is not None:
            from downloader.finmind_scheduling import ReservationReads
            self.reservation_reads = ReservationReads(self.traffic_root)
            self.reservation_reads.__enter__()
        if self.traffic_root is not None:
            path = (self.traffic_root / 'request_traffic.sqlite3').resolve()
            if path.is_file():
                try:
                    # Keep this existing WAL open while requests run. Repeated
                    # last-close checkpoints can race new writers/readers even
                    # after the per-process write gate. No read transaction,
                    # new ledger, row mutation or relaxed fsync is introduced.
                    self.traffic_anchor = sqlite3.connect(path.as_uri()+'?mode=rw', uri=True, timeout=5)
                    self.traffic_anchor.execute('PRAGMA query_only=ON')
                    self.traffic_anchor.execute('SELECT 1 FROM requests LIMIT 1').fetchone()
                except sqlite3.Error:
                    if self.traffic_anchor is not None:
                        self.traffic_anchor.close()
                        self.traffic_anchor = None
                    # Optional lifetime optimization, never an accounting grant.
                    # The request's canonical durable preflight remains required.
        return self

    def __exit__(self, *args):
        try:
            if self.publication_executor is not None:
                self.publication_executor.shutdown(wait=True)
                self.publication_executor = None
        finally:
            try:
                for session in self.sessions:
                    session.close()
            finally:
                try:
                    if self.traffic_anchor is not None:
                        self.traffic_anchor.close()
                        self.traffic_anchor = None
                finally:
                    if self.reservation_reads is not None:
                        self.reservation_reads.__exit__(*args)
                        self.reservation_reads = None


def recover_claims(connection):
    # Reuse the same recoverable claims as object prefetch, not another owner.
    from downloader.finmind_object_pipeline import recover_claims as recover
    recover(connection)
    _schema(connection)


def _schema(connection):
    connection.execute('CREATE TABLE IF NOT EXISTS finmind_json_pipeline_samples ('
                       'id INTEGER PRIMARY KEY,dataset TEXT,requests INTEGER,seconds REAL,rows INTEGER,'
                       'nonempty_requests INTEGER,configuration_sha256 TEXT,observed_at_utc TEXT,'
                       'fetch_validate_publish_seconds REAL,cycle_wall_verified INTEGER NOT NULL DEFAULT 0)')
    columns = {row[1] for row in connection.execute('PRAGMA table_info(finmind_json_pipeline_samples)')}
    for name, kind in (('cycle_id', 'TEXT'), ('cycle_wall_seconds', 'REAL'), ('excluded_work_seconds', 'REAL'),
                       ('cycle_started_at_utc', 'TEXT'), ('cycle_finished_at_utc', 'TEXT')):
        if name not in columns:
            connection.execute(f'ALTER TABLE finmind_json_pipeline_samples ADD COLUMN {name} {kind}')


class CycleCosts:
    """Charge real preparation/status/pool-shutdown time, not just socket time.

    Measured preempting work is stored separately: the ETA calendar already
    models those requests. Common planning, status and pool shutdown stay in
    JSON capacity; complete observed wall time remains available for acceptance.
    Failed/interrupted cycles never calibrate capacity.
    """
    def __init__(self, connection, started):
        self.connection, self.started = connection, started
        self.calibration_invalid = False
        self.excluded_seconds = 0.0
        self.cycle_id = uuid.uuid4().hex

    def exclude_elapsed(self, started):
        self.excluded_seconds += time.monotonic() - started

    def __enter__(self):
        _schema(self.connection)
        self.first = self.connection.execute('SELECT COALESCE(MAX(id),0) FROM finmind_json_pipeline_samples').fetchone()[0]
        return self

    def __exit__(self, kind, error, traceback):
        if kind is not None or self.calibration_invalid:
            return
        rows = self.connection.execute('SELECT id,seconds FROM finmind_json_pipeline_samples WHERE id>?', (self.first,)).fetchall()
        total = sum(seconds for _, seconds in rows)
        elapsed = time.monotonic() - self.started
        attributable = max(total, elapsed - self.excluded_seconds)
        finished = datetime.now(UTC)
        from datetime import timedelta
        started = finished - timedelta(seconds=elapsed)
        if total > 0:
            for key, seconds in rows:
                self.connection.execute('UPDATE finmind_json_pipeline_samples SET '
                                        'fetch_validate_publish_seconds=seconds,seconds=?,cycle_wall_verified=1,'
                                        'cycle_id=?,cycle_wall_seconds=?,excluded_work_seconds=?,'
                                        'cycle_started_at_utc=?,cycle_finished_at_utc=? WHERE id=?',
                                        (attributable * seconds / total, self.cycle_id, elapsed,
                                         self.excluded_seconds, started.isoformat(), finished.isoformat(), key))
            self.connection.commit()


def supported(connection, task):
    from downloader import download_finmind_complement as worker
    from downloader.finmind_option_stream import eligible, stream_marked
    if task.kind == 'derived' or task.kind == 'snapshot' and task.dataset not in worker.LIVE_SNAPSHOT_ENDPOINTS:
        return False
    if task.dataset in worker.BULK_GLOBAL_HISTORY:
        return False
    if (task.dataset in worker.storage_objects.active_datasets(connection) and not task.data_id):
        return False
    if eligible(task):
        prior = connection.execute('SELECT error_code FROM tasks WHERE dataset=? AND data_id=? AND partition=?',
                                   (task.dataset, task.data_id, task.partition)).fetchone()
        if stream_marked(connection, task, prior[0] if prior else None):
            return False
    return (task.dataset in worker.supplemental.SOURCES or task.dataset == worker.news.DATASET
            or task.dataset in worker.LIVE_SNAPSHOT_ENDPOINTS
            or task.kind in {'id_history', 'year'})


def compatible(connection, current, candidate, *, interrupt_for_due=False):
    """Overlap independent due releases without reordering history stages.

    The canonical selector still picks every task. Its baseline, object and
    derivation handlers remain outside this pool. Only priority-zero work may
    cross a dataset boundary. The scheduled pool can admit a newly due release
    without first draining unrelated history. Initial due batches stay due-only.
    """
    return (candidate is not None and supported(connection, candidate)
            and (candidate.dataset == current.dataset
                 or (candidate.priority == 0 and (current.priority == 0 or interrupt_for_due))))


def _fetch(sessions, limiter, root, task, token, today, *, history_options=None):
    from downloader import download_finmind_complement as worker
    return worker._request_independent(sessions.get(), limiter, root, task, token, today=today,
        **({'history_options': history_options} if history_options is not None else {}))


def _fetch_option(sessions, limiter, root, task, token, today, mode, capacity_sampler, decimal_context):
    from downloader.finmind_option_stream import fetch_turn
    with localcontext(decimal_context):
        return fetch_turn(sessions.get(), limiter, root, task, token,
                          today=today, mode=mode, capacity_sampler=capacity_sampler)


def _publish(store, root, task, rows, now, *, capacity_sampler, options):
    from stockagent.data.working_parquet import use_source_owner_capacity
    with use_source_owner_capacity(root, capacity_sampler):
        return store(root, task, rows, now, **options)


def _can_recover_idle_slots(account, available, sessions, now, *, scheduled):
    from downloader.finmind_account import ACCOUNT_CACHE_SECONDS, USER_INFO_URL

    if (not scheduled or available < CATCHUP_MIN_HEADROOM or account.get('tier') != 'SponsorPro'
            or account.get('source') != USER_INFO_URL or account.get('official_requests_per_hour') != 20_000):
        return False
    try:
        age = (now - datetime.fromisoformat(account['observed_at_utc'])).total_seconds()
    except (ValueError, TypeError, KeyError):
        return False
    return 0 <= age < ACCOUNT_CACHE_SECONDS and sessions.window_has_slack(now, account['official_requests_per_hour'])


def _ready_turn(done, jobs, publishing, receipt_windows):
    """Choose a completed peer of the same background lane, never wait for one.

    A set returned by wait() has no queue order. Taking a newly arrived US
    fetch while older peers are ready can open another entire D pin census
    for a single receipt. Publish the old window first. A completed write,
    another source, priority-zero or a failed/cancelled fetch keeps its turn.
    """
    if not done:
        return ()
    first = next(iter(done))
    task = jobs[first]
    if (len(done) > 1 and receipt_windows and first not in publishing and first not in receipt_windows
            and task.dataset == 'USStockPriceMinute' and task.priority > 0
            and not first.cancelled() and first.exception() is None):
        for peer in receipt_windows:
            if (peer in done and peer not in publishing
                    and jobs[peer].priority == task.priority and jobs[peer].kind == task.kind
                    and jobs[peer].dataset == task.dataset
                    and not peer.cancelled() and peer.exception() is None):
                return (peer,)
    return (first,)


def _queue_receipt_waiters(done, jobs, publishing, parked, receipt_windows,
                            worker, root, selected, pool, report):
    """Group completed misses without revisiting account/queue admission per peer.

    Only the original fetch may open a window. A new same-lane miss can
    await the current issue without joining its version or consuming its
    payload. Other priorities, local heads and failures stay runnable.
    """
    task = jobs[selected]
    window = receipt_windows.get(selected)
    if window is None:
        # Avoid splitting a steady stream into tiny requests as each of
        # the preceding window's writers frees its response slot.
        if task.priority > 0 and parked:
            existing = next((t for j, t in parked.items()
                             if not t.done() and jobs[j].kind == task.kind
                             and jobs[j].priority == task.priority), None)
            if existing is not None and worker._ClaimedReceipts.missing(root, task):
                parked[selected] = existing
                return 1
        peers = {job: pending for job, pending in jobs.items()
                 if job not in publishing and job not in receipt_windows
                 and pending.dataset == task.dataset}
        window = worker._ClaimedReceipts(root, peers.values(), report)
        receipt_windows.update(dict.fromkeys(peers, window))
    if pool is None:
        return 0
    ticket = window.prepare(task, pool)
    if ticket is None or ticket.done():
        return 0
    parked[selected] = ticket
    added = 1
    for job in done:
        if (job != selected and receipt_windows.get(job) is window
                and not job.cancelled() and job.exception() is None
                and worker._ClaimedReceipts.missing(root, jobs[job])):
            parked[job] = ticket
            added += 1
    return added


def _completed_turn(jobs, publishing, parked, publication_workers):
    """Keep fetched bodies in their original slots while one reader does I/O.

    No response is acknowledged or published by the reader. Wake on the
    common ticket or an independent completion, never on a fetched body
    that is already parked. Reader work shares the publication pool so the
    configured worker bound holds even while D is busy.
    """
    for job, ticket in tuple(parked.items()):
        if ticket.done():
            del parked[job]
    tickets = set(parked.values())
    saturated = len(publishing) + len(tickets) >= publication_workers
    waiting = publishing | tickets if saturated else (jobs.keys() - parked.keys()) | tickets
    done, _ = wait(waiting, timeout=1, return_when=FIRST_COMPLETED)
    if not tickets:
        return done
    ready = done - tickets
    for job, ticket in tuple(parked.items()):
        if ticket in done:
            ready.add(job)
            del parked[job]
    return ready


def run_batch(connection, executor, sessions, root, current, account, budget, reservation, now,
              limiter, token, *, config, max_calls, delegated=frozenset(), datasets=None,
              required_keys=None, capacity_sampler, heartbeat, overlap_options=False):
    from downloader import download_finmind_complement as worker
    from downloader.finmind_object_pipeline import _claim, _release
    from downloader.finmind_account import backfill_budget, refresh_dispatch_account, pacing_interval
    from downloader.finmind_pacing import work_conserving, live_priority_ready
    from downloader.finmind_scheduling import incremental_reservation, protected_stock_opening
    from downloader.finmind_corrections import correction_context
    from downloader.finmind_option_stream import transport
    from downloader.finmind_product_query_verification import permits

    due = current.priority == 0
    overlap_options = overlap_options and datasets is None and work_conserving(limiter)
    initial_option = transport(connection, root, current) if overlap_options else None
    if (not config['enabled'] or not (initial_option or supported(connection, current))
            or not account.get('observed_at_utc') or (not due and not budget.get('allowed'))
            or (not due and reservation.get('ready_requests', 0) and not work_conserving(limiter))
            or (required_keys is not None and not initial_option)):
        return None
    reserve = 2 if due else budget.get('reserve', 0)
    # This is a continuous work quantum, not a buffer size. Keep refilling the
    # bounded in-flight window instead of draining it every 120 requests. Each
    # admission still checks due work, shared quota, calendars and disk space.
    limit = min(config['max_batch_requests'], max_calls, max(0, budget.get('remaining', 0) - reserve))
    if limit <= 0 or current.dataset in worker.DAILY_EQUITY and limit < 2:
        return None
    # A worst-case response is 64 MiB. Bound admitted responses, not just
    # sockets: completed futures may retain their body until the owner stores it.
    workers = min(config['download_workers'], config['max_buffered_response_bytes'] // worker.BULK_MAX_RESPONSE_BYTES)
    publication_workers = min(workers, config.get('publication_workers', 1))
    started = time.monotonic()
    jobs = {}
    publishing = set()
    receipt_windows = {}
    parked = {}
    parked_total = 0
    receipt_lock = threading.Lock()
    receipt_stats = {'verified': 0, 'isolated': 0, 'busy': 0, 'failed': 0,
                     'verified_paths': 0, 'peak_verified_paths': 0}

    def report_receipt_window(count, outcome):
        # One event per actual cold lookup, never a filename or response body.
        with receipt_lock:
            receipt_stats[outcome] += 1
            if outcome == 'verified':
                receipt_stats['verified_paths'] += count
                receipt_stats['peak_verified_paths'] = max(receipt_stats['peak_verified_paths'], count)

    option_jobs = {}
    peak_inflight = peak_publications = 0
    attempts = accepted = nonempty = rows_total = failures = cancelled = preflight_holds = 0
    option_attempts = option_checkpoints = option_assemblies = option_local_receipts = 0
    reserved_calls = extra_calls = 0
    accepted_by_dataset = {}
    attempted_datasets = set()
    failure_codes = {}
    tier = account.get('tier')
    stop = threading.Event()
    cancellable = CancellableFinMindLimiter(limiter, stop)
    last = pause = None
    initial = current
    next_heartbeat = started + worker.STATUS_INTERVAL_SECONDS
    used_catchup = False
    while True:
        if pause == 'disk_guard_pending':
            pause = None
        stamp = worker._now()
        account = refresh_dispatch_account(account, token, root.parent, stamp)
        if account.get('tier') != tier:
            pause = 'account_tier_changed'
            stop.set()
        plan = incremental_reservation(root.parent, stamp)
        if not due and datasets is None:
            from downloader.provider_priority import finmind_reservation
            plan = finmind_reservation(connection, plan, stamp, delegated)
        if protected_stock_opening(stamp):
            pause = 'protected_opening'
        elif shutil.disk_usage(root).free < worker.MIN_FREE_BYTES:
            pause = 'disk_guard'
        else:
            capacity_status = capacity_sampler.sample()
            if capacity_status.get('state') not in {'admitted', 'not_enrolled'}:
                pause = 'disk_guard_pending' if worker._capacity_probe_pending(capacity_status) else 'disk_guard'
        if not pause and ((not due and plan.get('ready_requests', 0) and not work_conserving(limiter)) or plan.get('queue_errors')):
            pause = 'incremental_reserve'
        if not pause:
            inflight_cost = sum(2 if task.dataset in worker.DAILY_EQUITY else 1 for task in jobs.values())
            admission = backfill_budget(account, root.parent, fixed_incremental_requests=plan['reserve_requests'],
                                        in_flight=inflight_cost, now=stamp, prioritize_due=True, reservation_plan=plan,
                                        priority_pacing_verified=work_conserving(limiter) and live_priority_ready(root.parent, stamp))
            reserve = 2 if due else admission['reserve']
            if (not due and not admission['allowed']) or admission['remaining'] <= reserve + inflight_cost:
                pause = 'incremental_reserve'
            available = max(0, admission['remaining'] - reserve - inflight_cost)
        else:
            available = 0
        catching_up = _can_recover_idle_slots(account, available, sessions, stamp,
                                             scheduled=overlap_options and required_keys is None and not pause)
        interval = CATCHUP_INTERVAL if catching_up else pacing_interval(account)
        if limiter.interval_seconds != interval:
            limiter.interval_seconds = interval
        used_catchup |= catching_up
        while not pause and available > 0 and reserved_calls < limit and len(jobs) < workers:
            capacity_status = capacity_sampler.sample()
            if capacity_status.get('state') not in {'admitted', 'not_enrolled'}:
                pause = 'disk_guard_pending' if worker._capacity_probe_pending(capacity_status) else 'disk_guard'
                break
            candidate = initial or worker._next_task(connection, stamp, delegated=delegated,
                datasets=datasets, incremental_only=due,
                source_verification_priority=plan.get('source_verification_priority', False),
                finite_query_priority=plan.get('finite_query_priority', False))
            initial = None
            if not due and candidate is None and worker._refill_current_history(connection, root, stamp,
                                                                    delegated=delegated, datasets=datasets):
                candidate = worker._next_task(connection, stamp, delegated=delegated,
                                               datasets=datasets)
            mode = transport(connection, root, candidate) if overlap_options and candidate else None
            if mode and option_jobs:
                # The one large-response decoder or writer is occupied. Work
                # of equal/greater priority was selected first. A dated release
                # still takes precedence, even when its selected transport is busy.
                candidate = None if due or candidate.priority <= 0 else worker._next_task(
                    connection, stamp, delegated=delegated, datasets=('USStockPriceMinute',),
                    background_only=True)
                mode = None
            if not (mode or compatible(connection, current, candidate, interrupt_for_due=overlap_options) or (
                    (initial_option or option_jobs) and candidate is not None and supported(connection, candidate))):
                break
            if overlap_options and not mode and permits(
                    connection, (candidate.dataset, candidate.data_id, candidate.partition)):
                break  # Keep the canonical exact handler for other registered product checks.
            # A changed adjustment may legitimately need one extra full
            # query. Reserve both calls before claiming this independent ID;
            # do not discover an unfunded retry at the end of the account hour.
            cost = 2 if candidate.dataset in worker.DAILY_EQUITY else 1
            if available < cost or reserved_calls + cost > limit:
                break
            history_options = None
            if candidate.dataset in worker.INCREMENTAL_HISTORY and candidate.kind == 'id_history':
                from downloader import finmind_retry_cohorts
                had_prior = bool(connection.execute('SELECT 1 FROM tasks WHERE dataset=? '
                    'AND data_id=? AND partition=? AND rows>0',
                    (candidate.dataset, candidate.data_id, candidate.partition)).fetchone())
                history_options = {'correction': correction_context(connection, candidate),
                    'force_full_history': finmind_retry_cohorts.full_probe_required(connection, candidate),
                    'had_prior_rows': had_prior}
            if mode:
                # Retain the original retry transport before the durable claim.
                mode = transport(connection, root, candidate, mark_at=stamp)
            _claim(connection, candidate, advance_cursor=True)
            try:
                from downloader.provider_priority import finmind_request_limiter
                request_limiter = finmind_request_limiter(connection, cancellable, candidate, stamp)
                today = stamp.astimezone(worker.TAIPEI).date()
                if mode:
                    future = executor.submit(_fetch_option, sessions, request_limiter, root, candidate, token,
                                             today, mode, capacity_sampler, getcontext().copy())
                    option_jobs[future] = None
                    option_attempts += 1
                else:
                    future = executor.submit(_fetch, sessions, request_limiter, root, candidate, token, today,
                                             **({'history_options': history_options} if history_options is not None else {}))
                jobs[future] = candidate
                peak_inflight = max(peak_inflight, len(jobs))
                attempts += 1
                reserved_calls += cost
                attempted_datasets.add(candidate.dataset)
                available -= cost
            except BaseException:
                _release(connection, candidate)
                raise
        if not jobs:
            if pause == 'disk_guard_pending' and reserved_calls < limit and not stop.is_set():
                # No provider work is admitted from stale evidence. Await only
                # the same physical probe, retaining the prepared owner and
                # queues; calendar/quota checks still run on every iteration.
                capacity_sampler.wait_for_refresh(timeout_seconds=1)
                continue
            break
        # Publishing retains its original response slot. When the publication
        # pool is full, wait on it rather than spinning on finished downloads.
        done = _completed_turn(jobs, publishing, parked, publication_workers)
        for future in _ready_turn(done, jobs, publishing, receipt_windows):
            task = jobs[future]
            if (future not in publishing and task.dataset == 'USStockPriceMinute'
                    and not future.cancelled() and future.exception() is None):
                staged = _queue_receipt_waiters(
                    done, jobs, publishing, parked, receipt_windows, worker, root, future,
                    sessions.publisher(publication_workers) if publication_workers > 1 else None,
                    report_receipt_window)
                if staged:
                    parked_total += staged
                    break
            task = jobs.pop(future)
            receipt_window = receipt_windows.pop(future, None)
            publication_done = future in publishing
            publishing.discard(future)
            option = future in option_jobs
            option_calls = option_jobs.pop(future, None)
            release_task = True
            try:
                receipt = None
                if publication_done:
                    receipt = future.result()
                else:
                    if option:
                        rows, metadata, option_calls = future.result()
                        option_assemblies += int(option_calls == 0)
                        if rows is None:
                            option_checkpoints += 1
                            last = {'dataset': task.dataset, 'data_id': task.data_id, 'partition': task.partition,
                                    'status': 'option_history_windows_in_progress', **metadata,
                                    'observed_at_utc': worker._iso(worker._now())}
                            break
                    else:
                        rows, metadata = future.result()
                        extra_calls += metadata.get('request_count', 1) - 1
                    metadata.update(json_pipeline_contract_version=CONTRACT_VERSION,
                                    pipeline_configuration_sha256=config['configuration_sha256'])
                    context = correction_context(connection, task)
                    options = {'request_metadata': metadata,
                               **({'correction': context} if context else {})}
                    if task.dataset == 'USStockPriceMinute':
                        options['receipt_window'] = receipt_window
                    if publication_workers > 1:
                        published = sessions.publisher(publication_workers).submit(
                            _publish, worker._store, root, task, rows, worker._now(),
                            capacity_sampler=capacity_sampler if overlap_options else None, options=options)
                        jobs[published] = task
                        publishing.add(published)
                        if option:
                            option_jobs[published] = option_calls
                        peak_publications = max(peak_publications, len(publishing))
                        release_task = False
                    else:
                        receipt = worker._store(root, task, rows, worker._now(), **options)
                if receipt is not None:
                    # Queue result and claim release remain one owner-thread
                    # commit, strictly after the complete durable receipt.
                    worker._save_result(connection, task, receipt, worker._now(), commit=False)
                    accepted += 1
                    option_local_receipts += int(option_calls == 0)
                    accepted_by_dataset[task.dataset] = accepted_by_dataset.get(task.dataset, 0) + 1
                    nonempty += int(option_calls != 0 and receipt['rows'] > 0)
                    rows_total += receipt['rows']
                    last = {'dataset': task.dataset, 'data_id': task.data_id, 'partition': task.partition,
                            'status': receipt['status'], 'rows': receipt['rows'],
                            'observed_at_utc': worker._iso(worker._now())}
            except RateLimitWaitCancelled:
                # No request/ledger write happened. Restore the prior task;
                # do not manufacture a failure, retry or consumed API call.
                cancelled += 1
            except (worker.SourceError, OSError, ValueError, pa.ArrowException, CapacityDeferred) as exception:
                error = worker._publication_error(exception)
                worker._save_failure(connection, task, error, worker._now(), commit=False)
                failures += 1
                failure_codes[error.code] = failure_codes.get(error.code, 0) + 1
                if error.code in LOCAL_PREFLIGHT_ERRORS:
                    preflight_holds += 1  # The durable ledger failed before HTTP.
                last = {'dataset': task.dataset, 'data_id': task.data_id, 'partition': task.partition,
                        'status': 'failed', 'error_code': error.code,
                        'observed_at_utc': worker._iso(worker._now())}
                if error.code in {'rate_limited', 'invalid_token', 'ip_banned', 'not_entitled'} | LOCAL_PREFLIGHT_ERRORS:
                    pause = error.code
                    stop.set()
            finally:
                if release_task:
                    _release(connection, task)
            # Refill one vacated slot before publishing another completed
            # response. A completion burst must not drain every socket behind
            # synchronous publication. Unconsumed futures remain in jobs, so
            # the same byte bound includes all retained response bodies.
            break
        if time.monotonic() >= next_heartbeat:
            heartbeat(next(iter(jobs.values()), None), last)
            next_heartbeat = time.monotonic() + worker.STATUS_INTERVAL_SECONDS
    limiter.interval_seconds = pacing_interval(account)
    elapsed = time.monotonic() - started
    if pause == 'disk_guard_pending':
        pause = 'disk_guard'
    mixed = len(attempted_datasets) > 1
    calls = attempts + extra_calls - cancelled - preflight_holds - option_assemblies
    accepted_requests = accepted + extra_calls - option_local_receipts
    calibratable = (accepted == attempts and accepted >= 2 and not failures and not cancelled
                    and not option_attempts
                    and not mixed and pause != 'disk_guard')
    # A batch without an ETA sample still needs observable real outcomes. Do
    # not turn cancellation, failure or an incomplete cycle into capacity.
    atomic_write_json(root / 'json_pipeline_last.json', {
        'contract_version': CONTRACT_VERSION, 'observed_at_utc': datetime.now(UTC).isoformat(),
        'configuration_sha256': config['configuration_sha256'], 'dataset': current.dataset,
        'attempted_datasets': sorted(attempted_datasets), 'accepted_by_dataset': accepted_by_dataset,
        'mixed_due_releases': mixed and not option_attempts,
        'download_workers': workers, 'claimed_attempts': attempts, 'cancelled_before_request': cancelled,
        'publication_workers': publication_workers, 'peak_publications': peak_publications,
        'retained_receipt_windows': receipt_stats,
        'receipt_waiters_off_publishers': parked_total,
        'peak_inflight_responses': peak_inflight,
        'calls': calls, 'accepted_requests': accepted_requests, 'accepted_tasks': accepted,
        'option_turns': option_attempts, 'option_window_checkpoints': option_checkpoints,
        'option_local_assemblies': option_assemblies,
        'nonempty_requests': nonempty, 'fallback_extra_calls': extra_calls,
        'failed_request_count_is_lower_bound': failures > 0,
        'local_preflight_holds': preflight_holds,
        'rows': rows_total, 'failed_tasks': failures, 'state': pause, 'elapsed_seconds': elapsed,
        'failure_codes': failure_codes, 'used_verified_catchup_pacing': used_catchup,
        'batch_capacity_candidate': calibratable, 'whole_cycle_cost_verified': False,
    })
    if calibratable:
        connection.execute('INSERT INTO finmind_json_pipeline_samples '
                           '(dataset,requests,seconds,rows,nonempty_requests,configuration_sha256,observed_at_utc) '
                           'VALUES (?,?,?,?,?,?,?)', (current.dataset, accepted+extra_calls, elapsed, rows_total, nonempty,
                           config['configuration_sha256'], datetime.now(UTC).isoformat()))
        connection.commit()
    return {'calls': calls, 'last': last, 'state': pause, 'seconds': elapsed,
            'accepted_requests': accepted_requests, 'nonempty_requests': nonempty, 'failed_tasks': failures,
            'mixed_due_releases': mixed and not option_attempts}


def measured_rates(connection, dataset, now=None):
    if not connection.execute("SELECT 1 FROM sqlite_master WHERE name='finmind_json_pipeline_samples'").fetchone():
        return None
    if 'cycle_id' not in {row[1] for row in connection.execute('PRAGMA table_info(finmind_json_pipeline_samples)')}:
        return None  # Read-only telemetry before the canonical owner's migration.
    config = settings()
    stamp = now or datetime.now(UTC)
    from datetime import timedelta
    rows = connection.execute('SELECT requests,seconds,rows,nonempty_requests,cycle_id,cycle_wall_seconds,excluded_work_seconds '
                              'FROM finmind_json_pipeline_samples '
                              'WHERE dataset=? AND configuration_sha256=? AND requests>=2 AND seconds>0 AND cycle_wall_verified=1 '
                              'AND observed_at_utc>=? ORDER BY id DESC LIMIT 32',
                              (dataset, config['configuration_sha256'], (stamp - timedelta(hours=24)).isoformat())).fetchall()
    if len(rows) < 2:
        return None
    rates = sorted(row[0] * 3600 / row[1] for row in rows)
    calls, seconds = sum(r[0] for r in rows), sum(r[1] for r in rows)
    central = calls * 3600 / seconds
    return {'samples': len(rows), 'capacity_basis': 'accepted_parallel_pipeline_wall',
            'rates': {'fastest': rates[-1], 'central': central,
                      'slowest': min(central, rates[int((len(rates)-1)*.1)])},
            'central_rate_basis': 'sum_accepted_requests_over_sum_attributable_cycle_wall',
            'sampled_requests': calls, 'sampled_wall_seconds': seconds,
            'sampled_rows': sum(r[2] for r in rows), 'nonempty_requests': sum(r[3] for r in rows),
            'download_workers': config['download_workers'], 'derivation_workers': 0,
            'publication_workers': config.get('publication_workers', 1),
            'arrow_threads': 1, 'configuration_sha256': config['configuration_sha256'],
            'processing_engine': ('bounded_json_keepalive_parallel_publication_single_queue_owner'
                                  if config.get('publication_workers', 1) > 1 else
                                  'bounded_json_keepalive_single_publication_owner'),
            'full_cycle_wall_verified': True,
            'measured_preemption_time_excluded': True,
            'full_owner_cycles': len({row[4] for row in rows if row[4]}),
            'owner_cycle_wall_seconds': sum({row[4]: row[5] for row in rows if row[4]}.values())}
