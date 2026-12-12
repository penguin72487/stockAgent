#!/usr/bin/env python3
"""Run the existing storage owner until its next trading-priority boundary."""
from __future__ import annotations

from datetime import datetime, time as wall_time, timedelta
import math
import json
import os
from pathlib import Path
import stat
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.check_outside_tw_opening_resource_window import TAIPEI
from stockagent.data_sync.desync_snapshots import SnapshotError

MAX_RUNTIME_SECONDS = 8 * 60 * 60
MAX_AUTHORIZED_RUNTIME_SECONDS = 48 * 60 * 60
PRIORITY_START = wall_time(8, 0)
PRIORITY_END = wall_time(13, 30)
ALLOWED = frozenset({'scripts/run_source_local_repack_queue.py',
                     'scripts/run_offline_replay_pair_migration.py',
                     'scripts/run_private_subset_reuse_queue.py',
                     'scripts/run_prepared_stream_install_queue.py',
                     'scripts/run_dedup_candidate_queue.py',
                     'scripts/run_packed_object_placement.py',
                     'scripts/run_vast_sealed_e_handoff.py'})
GUARD_ENV = 'STOCKAGENT_TRADING_PRIORITY_GUARD'
OFFLINE_OWNER = 'scripts/run_offline_replay_pair_migration.py'
WINDOW_OVERRIDE = Path('/run/stockagent/offline-migration-window-override.json')
WINDOW_OVERRIDE_CONTRACT = 'stockagent.offline_migration_window_override.v1'


def window_override(owner: str | None) -> dict | None:
    """Read a root-owned, boot-scoped user override for this migration only.

    This changes the scheduling window, never a capacity, reader or data gate.
    Removing the runtime record also restores the guard in a running worker.
    """
    if owner != OFFLINE_OWNER:
        return None
    try:
        fd = os.open(WINDOW_OVERRIDE, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
                    or stat.S_IMODE(info.st_mode) != 0o600 or not 0 < info.st_size <= 4096):
                return None
            value = json.loads(stream.read(4097))
        if (not isinstance(value, dict) or value.get('contract') != WINDOW_OVERRIDE_CONTRACT
                or value.get('owner') != OFFLINE_OWNER or value.get('enabled') is not True
                or value.get('boot_id') != Path('/proc/sys/kernel/random/boot_id').read_text().strip()):
            return None
        return value
    except (OSError, ValueError, TypeError):
        return None


def session_requires_protection(day) -> bool:
    """Use the official schedule, including exceptional weekend sessions."""
    from stockagent.live.market_status import tw_stock_day_decision
    try:
        decision = tw_stock_day_decision(day, parquet_root=ROOT/'data_tw_public')
    except (OSError, ValueError, RuntimeError, KeyError, TypeError):
        return True
    return decision.status != 'closed'


class TradingPriorityGuard:
    """Yield after a clock change or host resume as well as at normal cutoff."""
    def __init__(self, *, owner=None):
        self.owner = owner
        self.day, self.checked_at, self.session = None, 0.0, True
        self._override_generation = None
        self._override_allowed = False
        from stockagent.data_sync.local_migration_window import enrolled_unit
        self.local_migration_owner = enrolled_unit() is not None
        self._migration_checked_at = float('-inf')
        self._migration_running = False

    def _current_override(self):
        """Reuse parsed policy only while its exact live file generation matches.

        Every callback still stats the named policy. Removal, replacement,
        content/permission changes and visibility errors revoke it immediately.
        The initial validation binds the boot; a reboot terminates this guard.
        No capacity, source, publication or cancellation check is cached here.
        """
        if self.owner != OFFLINE_OWNER:
            return False
        def generation():
            info = WINDOW_OVERRIDE.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
                    or stat.S_IMODE(info.st_mode) != 0o600 or not 0 < info.st_size <= 4096):
                return None
            return (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
                    info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        try:
            current = generation()
            if current is None:
                self._override_generation, self._override_allowed = None, False
                return False
            if current != self._override_generation:
                allowed = window_override(self.owner) is not None
                # Bind the parsed bytes to both sides of the read. A policy
                # changed during validation must not populate the fast path.
                if generation() != current:
                    self._override_generation, self._override_allowed = None, False
                    return False
                self._override_generation, self._override_allowed = current, allowed
            return self._override_allowed
        except OSError:
            self._override_generation, self._override_allowed = None, False
            return False

    def check(self, observed=None):
        if os.environ.get(GUARD_ENV) != '1':
            return
        local = (observed or datetime.now(TAIPEI)).astimezone(TAIPEI)
        wall = local.timetz().replace(tzinfo=None)
        if not PRIORITY_START <= wall < PRIORITY_END:
            return
        # Outside the protected window no override can change the decision.
        # Millions of tiny-file callbacks must not reopen the runtime policy
        # and boot-id files for an already-permitted operation.
        if self._current_override():
            return
        now = time.monotonic()
        if self.local_migration_owner:
            if now-self._migration_checked_at >= 1:
                from stockagent.data_sync.local_migration_window import active
                self._migration_running = active()
                self._migration_checked_at = now
            if self._migration_running:
                return
        if self.day != local.date() or now-self.checked_at >= 60:
            self.session = session_requires_protection(local.date())
            self.day, self.checked_at = local.date(), now
        if self.session:
            raise SnapshotError('Taiwan day-trade priority window; maintenance deferred')


def allowed_seconds(observed: datetime, *, session_on=None, maximum=MAX_RUNTIME_SECONDS) -> int:
    """Bound even a stalled child before the next protected stock session.

    Unknown calendar evidence is treated as a possible session.
    An 08:00 deadline leaves an hour before the ordinary 09:00 market open.
    """
    if observed.tzinfo is None or type(maximum) is not int or maximum <= 0:
        raise ValueError('maintenance deadline requires an aware clock and positive bound')
    now = observed.astimezone(TAIPEI)
    if session_on is None:
        session_on = session_requires_protection
    deadline = now + timedelta(seconds=maximum)
    for offset in range(9):
        day = now.date() + timedelta(days=offset)
        start = datetime.combine(day, PRIORITY_START, tzinfo=TAIPEI)
        end = datetime.combine(day, PRIORITY_END, tzinfo=TAIPEI)
        if end <= now or start >= deadline:
            continue
        if not session_on(day):
            continue
        if start <= now < end:
            return 0
        deadline = min(deadline, start)
        break
    return max(0, math.floor((deadline-now).total_seconds()))


def maintenance_work_completion(observed: datetime, work_seconds: float, *, session_on=None,
                                ignore_trading_window=False):
    """Map measured work time through this owner's actual calendar/window.

    This predicts no unmeasured stage, admission wait or lock duration. Unknown
    calendar evidence uses the same protected-session decision as execution.
    """
    if (type(ignore_trading_window) is not bool or observed.tzinfo is None or not isinstance(work_seconds,(int,float))
            or not math.isfinite(work_seconds) or work_seconds<0):
        raise ValueError('maintenance forecast requires an aware clock and finite work')
    cursor=observed.astimezone(TAIPEI)
    if work_seconds==0:return cursor
    if ignore_trading_window:
        return cursor+timedelta(seconds=work_seconds) if work_seconds <= 32*86400 else None
    session_on=session_on or session_requires_protection
    remaining=float(work_seconds)
    for _ in range(32):
        day=cursor.date();start=datetime.combine(day,wall_time.min,tzinfo=TAIPEI)
        end=start+timedelta(days=1)
        intervals=([(start,datetime.combine(day,PRIORITY_START,tzinfo=TAIPEI)),
                    (datetime.combine(day,PRIORITY_END,tzinfo=TAIPEI),end)]
                   if session_on(day) else [(start,end)])
        for left,right in intervals:
            left=max(left,cursor)
            if left>=right:continue
            available=(right-left).total_seconds()
            if remaining<=available:return left+timedelta(seconds=remaining)
            remaining-=available
        cursor=end
    return None


def main() -> int:
    placement_apply = (len(sys.argv) == 3 and sys.argv[1:] ==
                       ['scripts/run_packed_object_placement.py', '--apply'])
    if (len(sys.argv) < 2 or sys.argv[1] not in ALLOWED
            or (len(sys.argv) != 2 and not placement_apply)):
        raise ValueError('maintenance owner is not enrolled')
    from stockagent.data_sync.local_migration_window import active, enrolled_unit
    if enrolled_unit() is not None and active():
        print('continuous local migration admitted across the exchange session', flush=True)
        os.environ[GUARD_ENV] = '1'
        # The original owner still bounds each batch and can yield at its
        # journal boundary. There is no exchange-clock timeout in catch-up.
        os.execv('/bin/bash', ['/bin/bash', str(ROOT/'scripts/run_authority_storage_operation.sh'), *sys.argv[1:]])
        return 127
    override = window_override(sys.argv[1])
    overridden = override is not None
    # Large enrolled SDK censuses can outlast one ordinary eight-hour turn.
    # Honor only the same root-owned, boot-scoped authorization; other owners
    # and missing/invalid bounds keep the ordinary deadline and market guard.
    maximum = override.get('maximum_runtime_seconds',MAX_RUNTIME_SECONDS) if overridden else MAX_RUNTIME_SECONDS
    if type(maximum) is not int or not MAX_RUNTIME_SECONDS<=maximum<=MAX_AUTHORIZED_RUNTIME_SECONDS:
        maximum = MAX_RUNTIME_SECONDS
    duration = maximum if overridden else allowed_seconds(datetime.now(TAIPEI))
    if duration <= 0:
        print('Taiwan day-trade priority window; maintenance deferred', file=sys.stderr)
        return 75
    print(f'storage maintenance time budget: {duration} seconds', flush=True)
    if overridden:
        print('user-authorized offline migration window override active', flush=True)
    # GNU timeout signals the child process group, with a bounded final stop.
    # The original systemd owner, dataset locks, journals and timers stay in use.
    os.environ[GUARD_ENV] = '1'
    os.execv('/usr/bin/timeout', ['/usr/bin/timeout', '--signal=TERM', '--kill-after=30s',
        f'{duration}s', '/bin/bash', str(ROOT/'scripts/run_authority_storage_operation.sh'), *sys.argv[1:]])
    return 127


if __name__ == '__main__':
    raise SystemExit(main())
