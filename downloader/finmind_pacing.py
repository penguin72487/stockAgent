"""Work-conserving FinMind pacing under the original account-wide rate bucket.

Only request-start order changes. The existing bucket still owns every slot
and provider cooldown. Locked wait markers announce actual urgent requests,
not an entire due backlog; a slow publisher cannot strand unused API capacity.
Markers are ephemeral control state, never provider data or quota evidence.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import uuid

from downloader.common import SharedRateLimiter

CONTRACT = 'finmind_shared_priority_pacing_v1'
_MARKER = re.compile(r'([01])-[0-9a-f]{32}\Z')
LOADED_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _process_start(pid):
    return (Path('/proc') / str(pid) / 'stat').read_text().rsplit(')', 1)[1].split()[19]


def runtime_identity():
    return {'request_pacing_contract': CONTRACT, 'loaded_pacing_sha256': LOADED_SHA256,
            'owner_pid': os.getpid(), 'owner_start_ticks': _process_start(os.getpid()),
            'owner_boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip()}


def live_priority_ready(root, now):
    """Do not enable spare-capacity admission alongside a legacy owner."""
    for owner in ('complement', 'sponsor'):
        try:
            with (Path(root) / owner / 'worker_status.json').open('rb') as stream:
                raw = stream.read(8193)
            value = json.loads(raw) if len(raw) <= 8192 else {}
            if (value.get('request_pacing_contract') != CONTRACT
                    or value.get('loaded_pacing_sha256') != LOADED_SHA256
                    or type(value.get('owner_pid')) is not int
                    or value.get('owner_boot_id') != Path('/proc/sys/kernel/random/boot_id').read_text().strip()
                    or _process_start(value['owner_pid']) != value.get('owner_start_ticks')):
                return False
        except (OSError, ValueError, KeyError, IndexError):
            return False
    return True


class _Bucket(SharedRateLimiter):
    def __init__(self, interval_seconds, *, priority, **kwargs):
        super().__init__(interval_seconds, **kwargs)
        self.priority = priority
        self.waiters = self._state_path.with_suffix('.priority-waiters')

    @contextmanager
    def _gate(self):
        self.waiters.mkdir(mode=0o700, parents=True, exist_ok=True)
        with (self.waiters / '.gate').open('a+b') as gate:
            fcntl.flock(gate, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(gate, fcntl.LOCK_UN)

    @contextmanager
    def _announce(self):
        if self.priority == 2:
            yield
            return
        path = self.waiters / f'{self.priority}-{uuid.uuid4().hex}'
        with self._gate():
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_CLOEXEC, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            with self._gate():
                path.unlink(missing_ok=True)
                os.close(fd)

    def _higher_waiter(self):
        for path in self.waiters.iterdir():
            match = _MARKER.fullmatch(path.name)
            if match is None or int(match[1]) >= self.priority:
                continue
            fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return True
                # Only our unlocked ephemeral announcement is stale. OS locks
                # release after a process dies; no PID guessing or source-lock
                # deletion is involved. Hold the gate through this check.
                path.unlink()
            finally:
                os.close(fd)
        return False

    def _claim_process_shared(self, cost=1.0):
        with self._gate():
            if self.priority and self._higher_waiter():
                return False, min(0.05, max(0.001, self.interval_seconds))
            return super()._claim_process_shared(cost=cost)

    def wait(self, cost=1.0, *, cancel_event=None):
        with self._announce():
            return super().wait(cost, cancel_event=cancel_event)


class FinMindRateLimiter:
    """Three persistent local queues, one unchanged host-global rate/cooldown.

    0 = due release, 1 = finite priority lookup, 2 = ordinary acquisition.
    Requests already granted or in flight drain normally. No speculative
    priority slot is reserved while parsing, publishing or waiting on disk.
    """
    contract = CONTRACT

    def __init__(self, interval_seconds, *, name='finmind-v4-data', state_dir=None):
        self.name = name
        self._buckets = tuple(_Bucket(interval_seconds, priority=priority, name=name, state_dir=state_dir)
                              for priority in range(3))
        self._views = tuple(_View(self, priority) for priority in range(3))

    @property
    def interval_seconds(self):
        return self._buckets[2].interval_seconds

    @interval_seconds.setter
    def interval_seconds(self, value):
        for bucket in self._buckets:
            bucket.interval_seconds = value

    def for_priority(self, priority):
        if type(priority) is not int or not 0 <= priority <= 2:
            raise ValueError('invalid_finmind_request_priority')
        return self._views[priority]

    def wait(self, cost=1.0, *, cancel_event=None):
        return self._buckets[2].wait(cost, cancel_event=cancel_event)

    def defer(self, seconds):
        self._buckets[2].defer(seconds)

    def pending_waiters(self):
        return sum(bucket.pending_waiters() for bucket in self._buckets)


class _View:
    def __init__(self, owner, priority):
        self.owner, self.priority = owner, priority

    def for_priority(self, priority):
        return self.owner.for_priority(min(self.priority, priority))

    def wait(self, cost=1.0, *, cancel_event=None):
        return self.owner._buckets[self.priority].wait(cost, cancel_event=cancel_event)

    def defer(self, seconds):
        self.owner.defer(seconds)


def for_task(limiter, task):
    """Keep mock/legacy limiters compatible; a task never changes quota cost."""
    if isinstance(limiter, (FinMindRateLimiter, _View)):
        return limiter.for_priority(0 if task.priority == 0 else 2)
    method = getattr(type(limiter), 'for_priority', None)
    return limiter.for_priority(0 if task.priority == 0 else 2) if method else limiter


class CancellableFinMindLimiter:
    """Cancel queued requests when an owner's admission changes while draining."""

    def __init__(self, limiter, stop):
        self.limiter, self.stop = limiter, stop

    def wait(self):
        self.limiter.wait(cancel_event=self.stop)

    def defer(self, seconds):
        self.stop.set()
        self.limiter.defer(seconds)

    def for_priority(self, priority):
        method = getattr(type(self.limiter), 'for_priority', None)
        return type(self)(self.limiter.for_priority(priority), self.stop) if method else self


def work_conserving(limiter):
    return isinstance(limiter, (FinMindRateLimiter, _View))
