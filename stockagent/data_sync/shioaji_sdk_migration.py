"""Drain native history batches, retain SDK beforeimages and route new writes to E.

Only the enrolled Shioaji SDK cache qualifies. Existing collectors keep their
own login mutex; live trading/streaming never uses this history-only fence.
Placement leaves C intact and does not grant cold acceptance or retirement.
"""
from contextlib import contextmanager, closing, ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import time

from stockagent.data_sync import workspace_relocation as copy
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

DATASET='offline-workset-shioaji-sdk'
CONTRACT='stockagent.shioaji_sdk_writer_placement.v1'
LOGIN=Path('/root/stockAgent/artifacts/data_repair/shioaji_history_shared/login.lock')
MINUTE=Path('/root/stockAgent/artifacts/data_repair/shioaji_minute_full/runner.lock')


@contextmanager
def history_boundary():
    """Never signal a provider: let its bounded batch release the real mutex."""
    with ExitStack() as held:
        for path in (LOGIN,MINUTE):
            fd=os.open(path,os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC|os.O_NONBLOCK)
            held.callback(os.close,fd)
            info=os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_nlink!=1
                    or not os.path.samestat(info,path.lstat())):
                raise SnapshotError('native Shioaji history mutex differs; provider retained')
            try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise BlockingIOError('native Shioaji history batch is active; migration waits without restarting it') from error
        yield


def require_boundary():
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    if any(lock_owner_pid(path)!=os.getpid() for path in (LOGIN,MINUTE)):
        raise SnapshotError('Shioaji SDK reconciliation lacks the native history boundary')


def cache_member(name):
    path=Path(name)
    return (not path.is_absolute() and '..' not in path.parts and len(path.parts)>=4
        and path.parts[0] in {'ticks','kbars'} and path.suffix in {'.parquet','.holiday'})


def checkpoint_index(evidence):
    """Fold committed SQLite WAL under the native/source owners, never unlink it.

    The index is still mutable placement evidence. A sealed source, completed
    E proof or busy SQLite checkpoint must be preserved rather than rewritten.
    """
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    from stockagent.data_sync import archived_working_sets as working, workspace_volume as volume
    require_boundary();source=working.ensure_source_view(DATASET)
    if lock_owner_pid(source/'.download.lock')!=os.getpid():
        raise SnapshotError('SDK index checkpoint lacks its original source mutex')
    expected=Path(volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'/DATASET/'source-index'
    if evidence!=expected:
        raise SnapshotError('SDK checkpoint is outside the enrolled original index')
    status=working._regular_json(evidence.parent/'status.json')
    if (status.get('dataset')!=DATASET or status.get('source')!=str(source)
            or (evidence/'copy-result.json').exists()
            or any(status.get(k) for k in ('source_identity','D_archive_committed','verified_E_seed'))):
        raise SnapshotError('sealed SDK evidence cannot be checkpointed by reconciliation')
    index=evidence/'files.sqlite';wal=evidence/'files.sqlite-wal'
    if (evidence.is_symlink() or evidence.resolve(strict=True)!=evidence
            or index.is_symlink() or not stat.S_ISREG(index.lstat().st_mode)
            or wal.is_symlink()):
        raise SnapshotError('SDK checkpoint evidence is redirected')
    before=wal.stat().st_size if wal.exists() else 0
    if not before:return {'state':'no_committed_WAL','wal_bytes':0}
    old_wal=copy.digest(wal,no_follow=True)
    with closing(sqlite3.connect(index,timeout=0)) as db:
        version=db.execute('PRAGMA data_version').fetchone()[0]
        result=db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
        if not result or result[0]!=0:
            raise BlockingIOError('SDK evidence WAL checkpoint waits for its SQLite reader; all data retained')
        if db.execute('PRAGMA data_version').fetchone()[0]!=version:
            raise BlockingIOError('SDK evidence changed during checkpoint; original index retained')
    if wal.exists() and wal.stat().st_size:
        raise BlockingIOError('SDK evidence WAL remains active; original index retained')
    record={'contract':CONTRACT+'.index-checkpoint','state':'committed_WAL_folded',
        'old_WAL_sha256':old_wal,'old_WAL_bytes':before,'WAL_removed_by_application':False,
        'source_files_deleted':0,'source_values_changed':False,'observed_at_epoch':time.time()}
    atomic_write_json(evidence/'wal-checkpoint.json',record,durable=True)
    return record


def repair(evidence,destination,*,guard,progress):
    from stockagent.data_sync import archived_working_sets as working, workspace_relocation_reconcile as reconcile
    from stockagent.data_sync import workspace_volume as volume
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    require_boundary();source=working.ensure_source_view(DATASET)
    status=working._regular_json(evidence.parent/'status.json')
    if any(status.get(k) for k in ('source_identity','D_archive_committed','verified_E_seed')):
        return []
    checkpoint_index(evidence)
    root=evidence.parent/'sdk-source-deltas';root.mkdir(mode=0o700,exist_ok=True)
    active=root/'active.json';completed=[]
    if active.exists():
        pending=working._regular_json(active);transaction=pending['transaction']
        if len(transaction)!=64 or any(c not in '0123456789abcdef' for c in transaction):
            raise SnapshotError('Shioaji SDK delta transaction differs')
        journal=root/transaction
        if (journal/'files-reconciliation.json').exists():
            reconcile.reconcile_files(source,destination,evidence,{},journal,guard=guard,nested_members=True)
        elif (journal/'payload').exists() or (journal/'candidate.sqlite').exists():
            raise SnapshotError('unplanned Shioaji delta payload retained')
        active.unlink()
    for path in root.glob('*/files-reconciliation.json'):
        plan=working._regular_json(path,limit=32*1024**2)
        if plan.get('state')=='complete':completed.append(plan)
    appended=reconcile.append_new_members(source,destination,evidence,guard=guard,progress=progress)
    atomic_write_json(evidence/'sdk-namespace-append.json',appended,durable=True)
    checkpoint_index(evidence)
    before=copy.signature(source);changes={};seen=0;last=0.
    with closing(sqlite3.connect(f'file:{evidence/"files.sqlite"}?mode=ro',uri=True)) as db:
        total=db.execute('SELECT count(*) FROM files').fetchone()[0]
        for batch in copy._namespace_batches(copy.walk(source),128):
            guard();marks=','.join('?' for _ in batch)
            indexed={r[0]:r[1:] for r in db.execute('SELECT path,kind,sig FROM files WHERE path IN ('+marks+')',
                [r[0] for r in batch])}
            for name,kind,sig in batch:
                row=indexed.get(name)
                if row is None or row[0]!=kind:
                    raise SnapshotError('Shioaji source namespace changed after native batch drain')
                if json.loads(row[1])!=sig:
                    if kind!='file' or not cache_member(name):
                        raise SnapshotError('Shioaji changed member is outside the native data cache')
                    changes[name]=sig
                seen+=1
            if progress and time.monotonic()-last>=1:
                progress({'stage':'reconciling_SDK_changed_files','inventory_items_completed':seen,
                          'inventory_items_total':total});last=time.monotonic()
        if seen!=total or copy.signature(source)!=before:
            raise BlockingIOError('Shioaji source changed during drained cache census; C/E retained')
    if not changes:return completed
    config=volume.configuration();workspace=Path(config['mount_point'])
    controls=workspace/'migration/provider-state-temporary-20261103/capacity-leases'
    controls.mkdir(mode=0o700,parents=True,exist_ok=True)
    identity=hashlib.sha256((copy.digest(evidence/'files.sqlite',no_follow=True)
        +json.dumps(changes,sort_keys=True)).encode()).hexdigest()
    growth=(2*(evidence/'files.sqlite').stat().st_size
        +sum(((v[3]+4095)//4096)*4096 for v in changes.values())
        +len(changes)*32*1024+64*1024**2)
    with reserve_capacity(controls,key=identity,maximum_growth_bytes=growth,capacity_bytes=2**63-1,
                          minimum_free_bytes=config['minimum_free_bytes']) as lease:
        volume.admit(growth+lease['other_reserved_growth_bytes'],c=config)
        atomic_write_json(active,{'transaction':identity},durable=True)
        completed.append(reconcile.reconcile_files(source,destination,evidence,changes,root/identity,
                                                  guard=guard,nested_members=True))
        active.unlink()
    return completed


def prepared_placement(dataset,state):
    """Restore only the exact, previously verified mutable E root at startup."""
    from stockagent.data_sync import archived_working_sets as working, working_set_policy as policy
    from stockagent.data_sync import workspace_volume as volume
    if dataset!=DATASET:raise SnapshotError('pre-cold writer placement is outside the enrolled SDK')
    value=working._regular_json(state/'writer-placement.json')
    queue=Path(volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'/dataset
    status=working._regular_json(queue/'status.json');seed=status.get('verified_E_seed',{})
    target=queue/'empty-destination'
    if (value.get('contract')!=CONTRACT or value.get('dataset')!=dataset
            or value.get('target')!=str(target) or target.is_symlink() or target.resolve(strict=True)!=target
            or target.stat().st_dev!=state.stat().st_dev or target.stat().st_ino!=value.get('E_root_inode')
            or seed.get('copy_result_sha256')!=value.get('copy_result_sha256')
            or seed.get('source_index_sha256')!=value.get('source_index_sha256')
            or value.get('C_source_files_deleted')!=0 or value.get('cold_acceptance') is not False):
        raise SnapshotError('provisional SDK writer placement differs; C and E retained')
    proof=queue/'source-index/copy-result.json'
    if copy.digest(proof,no_follow=True)!=value['copy_result_sha256']:
        raise SnapshotError('provisional SDK placement lost its original E readback')
    return value


def place_writer(queue,status,*,guard):
    from stockagent.data_sync import archived_working_sets as working, working_set_policy as policy
    from stockagent.data_sync import provider_workspace
    require_boundary();source=working.ensure_source_view(DATASET)
    seed=status.get('verified_E_seed',{})
    target=working._verified_seed(DATASET,queue,{**status,'index_sha256':seed.get('source_index_sha256')})
    if target is None:raise SnapshotError('SDK writer placement needs complete C/E readback')
    state=working._state_root(DATASET);state.mkdir(mode=0o700,parents=True,exist_ok=True)
    path=state/'writer-placement.json'
    if not path.exists():
        atomic_write_json(path,{'contract':CONTRACT,'dataset':DATASET,'target':str(target),
            'E_root_inode':target.stat().st_ino,'source_index_sha256':seed['source_index_sha256'],
            'copy_result_sha256':seed['copy_result_sha256'],'C_source_files_deleted':0,
            'cold_acceptance':False,'new_E_writes_accepted_by_D':False,'observed_at_epoch':time.time()},durable=True)
    prepared_placement(DATASET,state);guard()
    units=working._install_readers(DATASET,target)
    if not provider_workspace.exact_mount(policy.scope(DATASET),target):
        raise SnapshotError('SDK provisional writer is not bound to E')
    old=source.stat()
    observations=working._handoff_namespace_path(policy.scope(DATASET),target,(old.st_dev,old.st_ino))
    result={'contract':CONTRACT,'state':'mutable_E_writer_C_baseline_retained','target':str(target),
        'units':units,'reader_namespaces':observations,'cold_acceptance':False,'C_source_files_deleted':0,
        'copy_result_sha256':seed['copy_result_sha256'],'observed_at_epoch':time.time()}
    atomic_write_json(state/'writer-handoff.json',result,durable=True)
    return result


def require_writer():
    from stockagent.data_sync import archived_working_sets as working, working_set_policy as policy
    from stockagent.data_sync import provider_workspace
    state=working._state_root(DATASET);value=prepared_placement(DATASET,state)
    target=Path(value['target'])
    if not provider_workspace.exact_mount(policy.scope(DATASET),target):
        raise SnapshotError('SDK mutable writer no longer resolves to its verified E root')
    source=working.ensure_source_view(DATASET);old=source.stat()
    working._handoff_namespace_path(policy.scope(DATASET),target,(old.st_dev,old.st_ino))
    return value
