"""Bounded local conversion using existing provider locks; never requests data.

This is a finite maintenance invocation, not another downloader or daemon.
FinLab/FinMind retain receipt-aware migration in their original account workers.
Unenrolled locks are never guessed, busy providers yield without stopping them.
"""
from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
from collections import deque
from copy import deepcopy
from contextlib import contextmanager,ExitStack
from datetime import UTC,datetime
import fcntl
import json
import os
import hashlib
from pathlib import Path
import stat
import sys
import time

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(REPO))

from downloader.artifact_io import atomic_write_json
from stockagent.data.source_working_inventory import SOURCES,migrate_after_collector
from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
from stockagent.data_sync.workspace_source_handoff import guard_path,guard_locked_path
from downloader.dataset_lock import DatasetLockTimeout,DatasetLockPathChanged

# Timings from a slower implementation must not survive an upgrade as the
# current ETA. Cursor, completed keys, retained sources and retries do survive.
RUNTIME_PROFILE = hashlib.sha256(b''.join((REPO/name).read_bytes() for name in (
    'scripts/migrate_source_working_storage.py','stockagent/data/working_parquet.py',
    'stockagent/data/source_working_progress.py',
    'stockagent/data/ordered_parquet_stream.py','stockagent/data_sync/cache_capacity.py',
    'downloader/finmind_working_storage.py','stockagent/data/legacy_parquet_recovery.py',
    'downloader/dataset_lock.py','stockagent/data_sync/bybit_workspace_guard.py'))).hexdigest()

# The Bybit root lock is a handoff fence. Its minute/daily collectors also
# own an exclusive dataset lock; never upgrade a separately opened shared FD.
DOWNLOAD_LOCKS = frozenset({'data_binance','data_bybit','data_okx',
    'data_coinmetrics_community','data_crypto_etf','data_crypto_historical_public',
    'data_free_public','data_forex_frankfurter'})
ROOT_WRITER_LOCKS = frozenset({'data_yahoo','data_parquet','data_peperstone',
                              'data_fred_crypto_macro','data_taifex_public_history'})


@contextmanager
def held_existing(path,root):
    """Use a specifically enrolled native lock, never create a replacement."""
    guard_path(root)
    descriptor = os.open(path,os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC)
    with os.fdopen(descriptor,'r+') as handle:
        fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            guard_path(root)
            current,opened = path.lstat(),os.fstat(handle.fileno())
            if not stat.S_ISREG(current.st_mode) or not os.path.samestat(current,opened):
                raise ValueError('original source lock identity changed')
            yield handle
        finally:
            fcntl.flock(handle,fcntl.LOCK_UN)


@contextmanager
def migration_capacity(root,candidate,*,enrolled):
    """Share the existing E/C transaction leases, without weakening reserves."""
    if not enrolled:
        yield
        return
    from stockagent.data.partitioned_parquet import ParquetSource,is_partition_manifest,resolve_source
    source = resolve_source(candidate)
    if is_partition_manifest(source):
        yield
        return
    from stockagent.data_sync import workspace_volume as volume
    from stockagent.data_sync.cache_capacity import (load_acquisition_verification_reserve,
        load_capacity_policy,_control_directory)
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity,CapacityDeferred
    from stockagent.data.working_parquet import admit_registered_source
    import hashlib
    from stockagent.data.legacy_parquet_recovery import legacy_snapshot
    with legacy_snapshot(source) as snapshot:
        growth = 64*1024**2 + 3*sum(footer.row_group(i).total_byte_size
            for footer in snapshot.member_footers for i in range(footer.num_row_groups))
    config = volume.configuration()
    workspace = Path(config['mount_point'])
    if root.stat().st_dev == workspace.stat().st_dev:
        volume.check(c=config)
        controls = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
        controls.mkdir(mode=0o700,parents=True,exist_ok=True)
        if controls.resolve(strict=True)!=controls:
            raise ValueError('redirected source capacity controls')
    else:
        controls = _control_directory(f'filesystem-{root.stat().st_dev}')
        if controls.stat().st_dev!=root.stat().st_dev:
            raise ValueError('source capacity controls on another filesystem')
    floor = max(load_acquisition_verification_reserve(),load_capacity_policy()['minimum_free_bytes'])
    key = hashlib.sha256(('source-working:'+str(candidate)).encode()).hexdigest()
    try:
        with reserve_capacity(controls,key=key,maximum_growth_bytes=growth,
                capacity_bytes=2**63-1,minimum_free_bytes=floor,timeout_seconds=0) as lease:
            admission = admit_registered_source(root,growth+lease['other_reserved_growth_bytes'])
            if admission.get('state') not in {'admitted','not_enrolled'}:
                raise SourceWorkingCapacityDeferred(admission)
            yield
    except CapacityDeferred as error:
        raise SourceWorkingCapacityDeferred({'state':'deferred','reason':'shared_capacity_reservation',
                                             'error_type':type(error).__name__}) from error


@contextmanager
def source_owner(root,*,candidate=None,native_boundary_wait_seconds=0):
    """Exact existing writer fences; a busy downloader always wins."""
    with ExitStack() as locks:
        if root.name in {'data_fred_crypto_macro','data_taifex_public_history'}:
            locks.enter_context(held(root,shared=True))
            if root.name=='data_fred_crypto_macro' or candidate is None or not candidate.is_relative_to(root/'rules'):
                locks.enter_context(held_existing(root/'state/collector.lock',root))
            if root.name=='data_taifex_public_history' and (candidate is None or candidate.is_relative_to(root/'rules')):
                locks.enter_context(held_existing(root/'rules/state/collector.lock',root))
        elif root.name == 'data_bybit':
            relative = candidate.relative_to(root) if candidate is not None else None
            partition = relative.parts[0] if relative is not None and len(relative.parts)>1 else None
            from stockagent.data_sync.bybit_workspace_guard import dataset_writer_guard,DATASET_SCOPES
            scope=root/partition if partition in DATASET_SCOPES else root
            # Queue on the original inode for a bounded natural batch boundary;
            # a nonblocking probe can miss every very short unlocked interval.
            locks.enter_context(dataset_writer_guard(scope,timeout_seconds=native_boundary_wait_seconds,
                adoption_timeout_seconds=1,kernel_wait=bool(native_boundary_wait_seconds)))
            if candidate is None:
                # The legacy whole-root command can visit sibling datasets.
                # Its root-only output fence cannot authorize those writes.
                # Acquire every existing native scope, or defer the full turn.
                for name in sorted(DATASET_SCOPES):
                    if (root/name).is_dir():
                        locks.enter_context(dataset_writer_guard(root/name,timeout_seconds=0,
                                                                 adoption_timeout_seconds=0))
        elif root.name in DOWNLOAD_LOCKS|ROOT_WRITER_LOCKS:
            locks.enter_context(held(root))
        elif root.name == 'data_tw_shioaji_history':
            locks.enter_context(held_existing(root/'download.lock',root))
        elif root.name == 'data_tw_index_futures':
            locks.enter_context(held_existing(root/'state/all_futures_daily.lock',root))
        elif root.name == 'data_tw_public':
            from stockagent.service_layout import canonical_service_path
            lock = canonical_service_path('/srv/stockagent-live')/'.locks/tw-public-refresh.lock'
            locks.enter_context(held_existing(lock,root))
        else:
            raise ValueError('source requires its original receipt-aware owner')
        yield


@contextmanager
def held(root, name='.download.lock',*,shared=False):
    guard_path(root)
    # No placeholder workspace or new lock is created by a maintenance probe.
    with (root/name).open('r+') as handle:
        fcntl.flock(handle,(fcntl.LOCK_SH if shared else fcntl.LOCK_EX)|fcntl.LOCK_NB)
        guard_locked_path(root,handle,lock_name=name)
        try:
            yield handle
        finally:
            fcntl.flock(handle,fcntl.LOCK_UN)


def convert(root: Path, *, seconds=15,candidates=None,native_boundary_wait_seconds=0):
    spec = SOURCES[root.name]
    result = {'root':root.name,'provider_calls':0,'source_files_removed':0}
    if not spec.mutable_patterns and root.name != 'data_finmind':
        return {**result,'state':'immutable_period_owner'}
    phase = 'source_guard'
    try:
        from stockagent.data.working_parquet import admit_registered_source
        if candidates is not None and any(not Path(path).resolve().is_relative_to(root.resolve())
                                           for path in candidates):
            raise ValueError('conversion candidate escaped registered source')
        guard_path(root)
        admission = admit_registered_source(root)
        if admission.get('state') not in {'admitted','not_enrolled'}:
            return {**result,'state':'capacity_deferred','migrated':0,'issue_count':0,
                    'deferred':admission}
        if root.name in DOWNLOAD_LOCKS|ROOT_WRITER_LOCKS|{
                'data_tw_shioaji_history','data_tw_index_futures','data_tw_public'}:
            phase = 'source_lock'
            with source_owner(root,candidate=Path(candidates[0]) if candidates else None,
                              native_boundary_wait_seconds=native_boundary_wait_seconds):
                phase = 'source_table'
                if candidates is None and root.name in DOWNLOAD_LOCKS:
                    migration = migrate_after_collector(root,
                        'frankfurter' if root.name=='data_forex_frankfurter' else root.name[5:],
                        limit=100000,seconds=seconds)
                else:
                    from stockagent.data.working_parquet import migrate_existing_tables
                    from stockagent.data.source_working_inventory import working_sources
                    paths = candidates if candidates is not None else working_sources(root,spec.mutable_patterns)
                    if candidates is None:
                        from stockagent.data.partitioned_parquet import is_partition_manifest,resolve_source
                        paths = (path for path in paths if not is_partition_manifest(resolve_source(path)))
                    from itertools import islice
                    paths = list(islice(paths,1))
                    if not paths:
                        migration = {'migrated':[],'already_incremental':[],'issues':[]}
                    else:
                        with migration_capacity(root,paths[0],enrolled=admission['state']=='admitted'):
                            migration = migrate_existing_tables(paths,
                                source_identity={'provider':root.name[5:],'contract':'local_working_migration_v1'},
                                limit=1,seconds=seconds)
        elif root.name == 'data_public_economic':
            from downloader.download_public_economic_history import PROVIDERS,migrate_local_receipts
            migration = {'migrated':[],'issues':[]}
            for provider in PROVIDERS:
                try:
                    with held(root,f'.{provider}.lock') as lock:
                        one = migrate_local_receipts(root,provider,lock,limit=100000,
                                                     seconds=max(1,seconds/len(PROVIDERS)))
                    migration['migrated'] += one['migrated']
                    migration['issues'] += one['issues']
                    if one.get('deferred'):
                        migration['deferred'] = one['deferred']
                except BlockingIOError:
                    migration['issues'].append({'provider':provider,'error_type':'owner_busy'})
        elif root.name == 'data_finmind':
            base = root/'complement'
            with held_existing(base/'worker.lock',root) as lock:
                from downloader.finmind_working_storage import migrate_local
                migration = migrate_local(base,lock.fileno(),limit=256,seconds=seconds)
        else:
            return {**result,'state':'original_receipt_or_workspace_owner_retained',
                    'owner':spec.local_owner_migration}
        return {**result,'state':'capacity_deferred' if migration.get('deferred') else 'bounded_conversion_observed',
            'migrated':len(migration['migrated']),'issues':migration['issues'][:32],
            'examined':migration.get('examined',0),
            'already_incremental':len(migration.get('already_incremental',[])),
            'samples':[{'input_bytes':item.get('input_bytes',0),
                        'elapsed_seconds':item.get('elapsed_seconds',0),
                        'new_payload_bytes':item.get('new_payload_bytes',0)}
                       for item in migration['migrated'] if isinstance(item,dict)],
            'issue_count':len(migration['issues']),
            'deferred':migration.get('deferred'),
            'completion_scope':'local turn only; independent census establishes remaining heads'}
    except SourceWorkingCapacityDeferred as error:
        return {**result,'state':'capacity_deferred','deferred':error.admission}
    except DatasetLockTimeout as error:
        if isinstance(error,DatasetLockPathChanged):
            return {**result,'state':'deferred','error_type':type(error).__name__,'failure_scope':'source'}
        return {**result,'state':'original_owner_busy'}
    except BlockingIOError:
        return {**result,'state':'original_owner_busy'}
    except (OSError,ValueError,RuntimeError,KeyError,TypeError) as error:
        return {**result,'state':'deferred','error_type':type(error).__name__,
            'failure_scope':'item' if phase=='source_table' and type(error).__name__ not in {
                'SnapshotError','PermissionError','FileNotFoundError'} else 'source'}


def owner_wait_domain(name,relative):
    """Only a negative scheduling hint; a ready turn always takes fresh locks."""
    if name=='data_bybit':
        parts=Path(relative).parts
        from stockagent.data_sync.bybit_workspace_guard import DATASET_SCOPES
        return parts[0] if len(parts)>1 and parts[0] in DATASET_SCOPES else 'root'
    if name in DOWNLOAD_LOCKS|ROOT_WRITER_LOCKS and name not in {
            'data_fred_crypto_macro','data_taifex_public_history'}:
        return 'root'
    return relative


def _legacy_generation(path):
    """Describe an ordinary legacy leaf only while no new head is available."""
    from stockagent.data.partitioned_parquet import manifest_path
    from stockagent.data.working_parquet import reference_path

    try:
        info = path.lstat()
    except OSError:
        return None
    if not stat.S_ISREG(info.st_mode) or reference_path(path).exists() or manifest_path(path).exists():
        return None
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def run_cohort(args):
    """Resume exact old heads, release the source lock after every table.

    A finite round count is never a completion condition. The frozen census
    supplies the denominator; failed items remain queued with a bounded retry.
    Receipt-backed account owners continue their own migrations independently.
    """
    from stockagent.data.source_working_progress import load_cohort,write_summary
    from scripts.check_outside_tw_opening_resource_window import evaluate
    previous = json.loads(args.output.read_bytes()) if args.output.is_file() else None
    digest,cohort = load_cohort(args.inventory,REPO,previous=previous)
    cohort = {name:row for name,row in cohort.items() if name in args.roots}
    if not cohort:
        raise ValueError('selected sources are absent from the fixed cohort')
    receipt_positions={name:{item['path']:index for index,item in enumerate(row['items'])}
                       for name,row in cohort.items() if name=='data_finmind'}
    state = {}
    if previous is not None:
        if previous.get('contract')!='source_working_fixed_cohort_progress_v1' or previous.get('cohort_sha256')!=digest:
            raise ValueError('resume output belongs to a different source cohort')
        if {row['root'] for row in previous['roots']}!=set(cohort):
            raise ValueError('resume source selection changed')
        state = previous['resume']
    started = time.monotonic()
    boot_id = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    next_attempt = {}
    timing_profile=hashlib.sha256(f'{RUNTIME_PROFILE}:{args.native_boundary_wait_seconds}'.encode()).hexdigest()
    for name in cohort:
        state.setdefault(name,{'offset':0,'completed':0,'completed_input_bytes':0,'retry':{},'samples':[]})
        value = state[name]
        profile_changed = value.get('timing_profile')!=timing_profile
        if profile_changed:
            value.update(samples=[],timing_profile=timing_profile)
            value.pop('last_success_monotonic',None)
            value.pop('boot_id',None)
        for index,entry in value['retry'].items():
            generation = entry.get('legacy_generation')
            if generation is None:
                continue
            candidate = REPO/name/cohort[name]['items'][int(index)]['path']
            if profile_changed or _legacy_generation(candidate) != generation:
                entry.pop('legacy_generation')
                entry['retry_after'] = 0

    def turn(name):
        # A root has at most one future. Publish its entire cursor/counters
        # together on the controller thread, including after a deadline.
        base,value = cohort[name],deepcopy(state[name])
        items = base['items']
        if base['census_issues'] or not items:
            return value,time.time()+60
        now = time.time()
        retry = value['retry']
        receipt_lane = items[0].get('kind')=='finmind_receipt'
        bitmap = None
        if receipt_lane:
            if value.get('next_producer_observation',0)<=now:
                producer_path = REPO/name/'complement/local_storage_migration.json'
                try:
                    producer = json.loads(producer_path.read_bytes())
                    stamp = producer['observed_at_utc']
                    if stamp!=value.get('producer',{}).get('observed_at_utc'):
                        priority=value.setdefault('producer_priority_indices',[])
                        for item in producer.get('migrated',[]):
                            position=receipt_positions[name].get(item.get('receipt_path'))
                            if position is not None and position not in priority:
                                priority.append(position)
                        observations = [item for item in producer.get('migrated',[])
                            if item.get('input_bytes',0)>0 and item.get('elapsed_seconds',0)>0]
                        # The producer atomically replaces its last-turn JSON.
                        # Several complete turns can occur between our polls;
                        # dividing the whole polling gap by only the final
                        # turn's files invents idle time and inflates the ETA.
                        # Include that turn's measured preparation/selector
                        # overhead, without inventing unobserved wall cadence.
                        active=sum(item['elapsed_seconds'] for item in observations)
                        full_turn=max(active,float(producer.get('elapsed_seconds') or active))
                        scale=full_turn/active if active else 1.
                        for item in observations:
                            sample = {key:item[key] for key in ('input_bytes','elapsed_seconds','new_payload_bytes')}
                            sample['elapsed_seconds']*=scale
                            value['samples'] = [*value['samples'],sample][-128:]
                        value['producer'] = {key:producer.get(key) for key in ('observed_at_utc',
                            'remaining_candidates','waiting_for_longer_idle','yielded_to_priority',
                            'retryable_migration_issues','elapsed_seconds')}
                        value['producer']['migrated_items']=len(observations)
                        value['producer']['deferred']=producer.get('deferred')
                except (OSError,ValueError,KeyError,TypeError):
                    pass  # Original owner may not have reached its first turn.
                value['next_producer_observation'] = now+15
            bitmap = bytearray(base64.b64decode(value.get('completed_bitmap','')))
            bitmap.extend(b'\0'*max(0,(len(items)+7)//8-len(bitmap)))
            from itertools import chain
            priority=value.setdefault('producer_priority_indices',[])
            priority[:]=[index for index in priority if not bitmap[index//8] & (1<<(index%8))]
            # Recheck old observation failures promptly instead of waiting for
            # another complete 40k-receipt pass. A genuine failure backs off,
            # so it cannot monopolize this read-only lane.
            recovered = sorted((int(key) for key,entry in retry.items()
                                if entry['retry_after']<=now),
                               key=lambda index:retry[str(index)]['retry_after'])
            candidates = chain(priority,recovered,
                               ((value['offset']+step)%len(items) for step in range(len(items))))
            index = next((index for index in candidates if not bitmap[index//8] & (1<<(index%8))
                and retry.get(str(index),{}).get('retry_after',0)<=now),len(items))
        else:
            ready = [int(key) for key,entry in retry.items()
                     if 'legacy_generation' not in entry and entry['retry_after']<=now]
            # Expired busy items can outnumber an entire retry interval. A
            # lowest-index-first retry loop then never reaches later, idle
            # datasets. Reserve forward turns, while retaining bounded retry
            # service even before the first complete pass has finished.
            if value['offset']<len(items) and (not ready or value.get('forward_since_retry',0)<8):
                index=value['offset']
                value['forward_since_retry']=value.get('forward_since_retry',0)+1
            else:
                index=min(ready,key=lambda index:retry[str(index)]['retry_after']) if ready else value['offset']
                value['forward_since_retry']=0
        if index>=len(items):
            return value,min((entry['retry_after'] for entry in retry.values()
                             if 'legacy_generation' not in entry),default=now+60)
        if next_attempt.get(name,0)>now:
            return value,next_attempt[name]
        entry = items[index]
        tick = time.monotonic()
        legacy_generation = None
        candidate = REPO/name/entry['path']
        if entry.get('kind')=='finmind_receipt':
            # Observe exact original receipt keys. Never infer completed old
            # heads from new acquisitions increasing a moving aggregate.
            from downloader.artifact_io import sha256_file
            from stockagent.data.partitioned_parquet import ParquetSource,is_partition_manifest
            base_path = REPO/name/'complement'
            observation_phase = 'workspace_guard'
            try:
                guard_path(REPO/name)
                observation_phase = 'receipt_read'
                receipt_path = base_path/entry['path']
                if not receipt_path.resolve().is_relative_to(base_path.resolve()):
                    raise ValueError('receipt escaped account owner')
                before = receipt_path.read_bytes()
                receipt = json.loads(before)
                source = base_path/receipt['parquet_path']
                if not source.resolve().is_relative_to(base_path.resolve()):
                    raise ValueError('receipt payload escaped account owner')
                observation_phase = 'payload_open'
                if is_partition_manifest(source):
                    if sha256_file(source)!=receipt['sha256']:
                        raise ValueError('current receipt byte SHA differs')
                    with ParquetSource(source) as checked:
                        observation_phase = 'member_verify'
                        if checked.rows!=receipt['rows']:
                            raise ValueError('current receipt row count differs')
                    if receipt_path.read_bytes()!=before:
                        raise ValueError('current receipt changed during observation')
                    result = {'state':'bounded_conversion_observed','already_incremental':1}
                else:
                    # A transient observation failure is not a damaged source.
                    # Validate the restored legacy head without consuming its
                    # pending migration or touching the account queue.
                    import pyarrow.parquet as pq
                    with pq.ParquetFile(source) as checked:
                        if checked.metadata.num_rows!=receipt['rows']:
                            raise ValueError('legacy receipt row count differs')
                    if receipt_path.read_bytes()!=before:
                        raise ValueError('current receipt changed during observation')
                    retry.pop(str(index),None)
                    result = {'state':'original_receipt_owner_pending'}
            except (OSError,ValueError,KeyError,TypeError) as error:
                result = {'state':'deferred','issues':[{'error_type':type(error).__name__,
                                                       'phase':observation_phase}]}
        else:
            domain=owner_wait_domain(name,entry['path'])
            waits=value.setdefault('owner_wait_until',{})
            if waits.get(domain,0)>now:
                result={'state':'original_owner_busy'}
            else:
                legacy_generation = _legacy_generation(candidate)
                result = convert(REPO/name,seconds=args.seconds,candidates=[candidate],
                                 native_boundary_wait_seconds=args.native_boundary_wait_seconds)
                if result['state']=='original_owner_busy':
                    waits[domain]=now+60
                else:
                    waits.pop(domain,None)
            if result.get('migrated') or result.get('already_incremental'):
                from stockagent.data.partitioned_parquet import ParquetSource,is_partition_manifest,resolve_source
                source = REPO/name/entry['path']
                try:
                    source = resolve_source(source)
                    if not is_partition_manifest(source):
                        raise ValueError('selected cohort head was not converted')
                    with ParquetSource(source):
                        pass
                except (OSError,ValueError,KeyError,TypeError) as error:
                    result = {'state':'deferred','issues':[{'error_type':type(error).__name__}]}
        elapsed = time.monotonic()-tick
        value.update(state=result['state'],observed_at_utc=datetime.now(UTC).isoformat(),
                     deferred=result.get('deferred'),error_type=result.get('error_type'))
        completed = result.get('migrated',0)+result.get('already_incremental',0)
        if completed:
            value['completed'] += 1
            value['completed_input_bytes'] += entry['bytes'] or 0
            retry.pop(str(index),None)
            if bitmap is not None:
                bitmap[index//8] |= 1<<(index%8)
                value['completed_bitmap'] = base64.b64encode(bitmap).decode()
            if result.get('migrated'):
                last_tick = value.get('last_success_monotonic') if value.get('boot_id')==boot_id else None
                wall_interval = time.monotonic()-last_tick if last_tick is not None else elapsed
                value['samples'] = [*value['samples'],{
                    'input_bytes':entry['bytes'] or 0,'elapsed_seconds':elapsed,
                    'wall_interval_seconds':max(elapsed,wall_interval),
                    'new_payload_bytes':sum(s.get('new_payload_bytes',0) for s in result.get('samples',[]))}][-128:]
                value.update(last_success_monotonic=time.monotonic(),boot_id=boot_id)
        elif result.get('issues') or result.get('failure_scope')=='item':
            issues = result.get('issues') or [{'error_type':result['error_type']}]
            waiting = {'retry_after':now+60,'issues':issues}
            if (legacy_generation is not None and len(issues)==1
                    and issues[0].get('error_type')=='LegacyParquetFramingError'
                    and _legacy_generation(candidate)==legacy_generation):
                waiting['legacy_generation'] = legacy_generation
            retry[str(index)] = waiting
        elif result['state']=='original_owner_busy':
            # A busy minute partition must not hide unrelated idle partitions.
            # Keep the exact item debt, separately from source/data failures.
            retry[str(index)] = {**retry.get(str(index),{}),
                                 'retry_after':waits.get(domain,now+60),
                                 'issues':retry.get(str(index),{}).get('issues',[]),
                                 'wait_state':'original_owner_busy'}
        else:
            if receipt_lane and result['state']=='original_receipt_owner_pending':
                # A large or busy first receipt must not hide later converted
                # keys. The compact bitmap records exact accepted observations.
                value['offset'] = (index+1)%len(items)
                return value,time.time()+(60 if value['offset']==0 else 0)
            return value,time.time()+max(1,args.capacity_wait_seconds)
        if receipt_lane:
            if index in value.get('producer_priority_indices',[]):
                value['producer_priority_indices'].remove(index)
            value['offset'] = (index+1)%len(items)
        elif index==value['offset']:
            value['offset'] += 1

        return value,time.time()+.05

    attempts = {name:0 for name in cohort}
    rotation = deque(cohort)
    report = write_summary(args.output,cohort_sha256=digest,cohort=cohort,state=state)
    last_report = time.monotonic()
    allowed,last_admission = False,float('-inf')
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        active = {}
        while True:
            managed = [name for name,base in cohort.items() if base['items'] and not base['census_issues']
                       and (state[name]['completed']<len(base['items']) if base['items'][0].get('kind')=='finmind_receipt'
                            else state[name]['offset']<len(base['items']) or any(
                                'legacy_generation' not in entry for entry in state[name]['retry'].values()))
                       and (args.until_complete or attempts[name]<args.rounds)]
            remaining_runtime = args.max_runtime_seconds-(time.monotonic()-started)
            if (not managed or remaining_runtime<=0) and not active:
                break
            if time.monotonic()-last_admission>=1:
                allowed = evaluate(datetime.now().astimezone(),official_calendar_root=REPO/'data_tw_public')['allowed']
                last_admission = time.monotonic()
            if allowed and remaining_runtime>0:
                busy = set(active.values())
                for _ in range(len(rotation)):
                    if len(active)>=args.workers:break
                    name = rotation.popleft();rotation.append(name)
                    if name in managed and name not in busy and next_attempt.get(name,0)<=time.time():
                        active[pool.submit(turn,name)] = name
                        busy.add(name)
            elif not allowed:
                for name in managed:
                    if name not in active.values():
                        state[name].update(state='protected_opening',observed_at_utc=datetime.now(UTC).isoformat())
            if active:
                done,_ = wait(active,timeout=1,return_when=FIRST_COMPLETED)
                for future in done:
                    name = active.pop(future)
                    try:
                        state[name],next_attempt[name] = future.result()
                    except Exception as error:
                        # One root's I/O/parser defect must not cancel other
                        # roots or consume its exact pending item.
                        state[name].update(state='deferred',error_type=type(error).__name__,
                                           observed_at_utc=datetime.now(UTC).isoformat())
                        next_attempt[name] = time.time()+60
                        print(json.dumps({'event':'source_working_turn_exception',
                            'root':name,'error_type':type(error).__name__}),flush=True)
                    attempts[name] += 1
            else:
                delays = [max(.05,next_attempt.get(name,0)-time.time()) for name in managed]
                time.sleep(min(1,min(delays,default=1)))
            if time.monotonic()-last_report>=5:
                report = write_summary(args.output,cohort_sha256=digest,cohort=cohort,state=state)
                last_report = time.monotonic()
    report = write_summary(args.output,cohort_sha256=digest,cohort=cohort,state=state,finished=True)
    print(json.dumps({'cohort_complete':report['cohort_complete'],
        'remaining':sum(row['remaining'] for row in report['roots']),
        'provider_calls':0,'source_files_removed':0,'evidence':str(args.output)}))
    return 0 if report['cohort_complete'] else 75


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--roots',nargs='+',choices=sorted(SOURCES),default=sorted(SOURCES))
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--seconds',type=int,default=15)
    parser.add_argument('--workers',type=int,default=4)
    parser.add_argument('--rounds',type=int,default=1)
    parser.add_argument('--capacity-wait-seconds',type=int,default=0)
    parser.add_argument('--native-boundary-wait-seconds',type=int,default=0,
                        help='Bybit only: wait 0..60 seconds on its original output lock; other roots stay independent')
    parser.add_argument('--max-wait-seconds',type=int,default=0)
    parser.add_argument('--inventory',type=Path,help='completed census defining the exact old-head cohort')
    parser.add_argument('--until-complete',action='store_true',help='continue the fixed cohort beyond a round count')
    parser.add_argument('--max-runtime-seconds',type=int,default=21600)
    parser.add_argument('--fx-retirement-evidence',type=Path,
                        help='dry run for verified legacy FX baselines using the source-redundancy audit directory')
    parser.add_argument('--fx-retirement-fingerprint',
                        help='apply the exact FX retirement dry run stored at --output')
    parser.add_argument('--output',type=Path,required=True)
    args = parser.parse_args(argv)
    if args.fx_retirement_evidence is not None or args.fx_retirement_fingerprint is not None:
        from stockagent.data_sync import fx_baseline_retirement as retirement
        if args.apply and args.fx_retirement_fingerprint and args.fx_retirement_evidence is None:
            result = retirement.apply(REPO, args.output, args.fx_retirement_fingerprint, source_owner=source_owner)
        elif not args.apply and args.fx_retirement_evidence and args.fx_retirement_fingerprint is None:
            result = retirement.prepare(REPO, args.fx_retirement_evidence, args.output)
        else:
            parser.error('FX retirement needs either dry-run evidence or --apply with the dry-run fingerprint')
        print(json.dumps({k: v for k, v in result.items() if k not in {'old_files', 'cold_object_signatures'}},
                         ensure_ascii=False))
        return 0
    if not 1 <= args.seconds <= 60 or not 1 <= args.workers <= 8 or not 1 <= args.rounds <= 240:
        parser.error('seconds must be 1..60; workers 1..8; rounds 1..240')
    if not 0 <= args.capacity_wait_seconds <= 60 or not 0 <= args.max_wait_seconds <= 21600:
        parser.error('capacity wait must be 0..60; total wait budget 0..21600')
    if not 0 <= args.native_boundary_wait_seconds <= 60:
        parser.error('native boundary wait must be 0..60')
    if not 1<=args.max_runtime_seconds<=86400:
        parser.error('runtime must be 1..86400 seconds')
    if args.until_complete and (not args.inventory or not args.apply):
        parser.error('until-complete requires an applied fixed inventory')
    if args.inventory and args.apply:
        # This invocation owns only its metadata output; source ownership is
        # acquired afresh for each table by source_owner().
        args.output.parent.mkdir(parents=True,exist_ok=True)
        with args.output.with_suffix('.lock').open('a+') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            return run_cohort(args)
    start = time.monotonic()
    completed = 0
    waited = 0
    exhausted = False
    if args.apply:
        from scripts.check_outside_tw_opening_resource_window import evaluate
        # Same opening protection as registered acquisition; no override.
        admission = evaluate(datetime.now().astimezone(),official_calendar_root=REPO/'data_tw_public')
        if not admission['allowed']:
            raise RuntimeError('original opening resource window protects acquisition')
        cumulative = {}
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            while completed < args.rounds:
                if not evaluate(datetime.now().astimezone(),official_calendar_root=REPO/'data_tw_public')['allowed']:
                    raise RuntimeError('original opening resource window protects acquisition')
                rows = list(pool.map(lambda name:convert(REPO/name,seconds=args.seconds,
                    native_boundary_wait_seconds=args.native_boundary_wait_seconds),dict.fromkeys(args.roots)))
                productive = any(row.get('migrated',0) for row in rows)
                blocked = any(row.get('state') in {'capacity_deferred','original_owner_busy','deferred'} for row in rows)
                waiting = not productive and blocked and args.capacity_wait_seconds>0
                for row in rows:
                    row['migrated'] = cumulative.get(row['root'],{}).get('migrated',0)+row.get('migrated',0)
                    cumulative[row['root']] = row
                rows = list(cumulative.values())
                if not waiting:
                    completed += 1
                atomic_write_json(args.output,{'contract':'source_working_local_maintenance_v1',
                    'apply':True,'observed_at_utc':datetime.now(UTC).isoformat(),
                    'turns_completed':completed,'wall_seconds':time.monotonic()-start,
                    'waiting_for_capacity_or_owner':waiting,'capacity_wait_seconds':waited,
                    'provider_calls':0,'source_files_removed':0,'roots':rows},durable=True)
                # Release every original provider lock at each bounded turn.
                # Existing collectors/priority queries can enter in between.
                if waiting:
                    remaining = args.max_wait_seconds-waited
                    if remaining <= 0:
                        exhausted = True
                        break
                    delay = min(args.capacity_wait_seconds,remaining)
                    time.sleep(delay)
                    waited += delay
                    continue
                if completed < args.rounds:
                    time.sleep(.25)
    else:
        rows = [{'root':name,'owner':SOURCES[name].local_owner_migration,
                 'mutable_patterns':SOURCES[name].mutable_patterns} for name in dict.fromkeys(args.roots)]
    report = {'contract':'source_working_local_maintenance_v1','apply':args.apply,
        'observed_at_utc':datetime.now(UTC).isoformat(),'wall_seconds':time.monotonic()-start,
        'turns_completed':completed,'capacity_wait_seconds':waited,'wait_budget_exhausted':exhausted,
        'provider_calls':0,'source_files_removed':0,'roots':rows}
    atomic_write_json(args.output,report,durable=True)
    print(json.dumps({'roots':len(rows),'migrated':sum(row.get('migrated',0) for row in rows),
                      'provider_calls':0,'source_files_removed':0,'evidence':str(args.output)}))
    return 75 if exhausted else 0


if __name__ == '__main__':
    raise SystemExit(main())
