"""Original-path readers for reviewed C working sets, using the existing E cache.

An immutable D pin backs the initial working copy. SDK writes remain on E;
they are never certified or evicted using the older immutable READY receipt.
The retained C bind view remains accessible to the original retirement journal.
"""
from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager, nullcontext
from functools import lru_cache
import hashlib
import fcntl
import errno
import gzip
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time

from stockagent.data_sync import working_set_policy as policy, workspace_volume as volume
from stockagent.data_sync import provider_workspace, workspace_relocation as relocation
from stockagent.data_sync.desync_snapshots import (
    SnapshotError, _fsync_directory, atomic_write_json, rename_without_overwrite, scan_tree,
)


PRESSURE_RESEARCH = ('offline-workset-overnight-research', 'offline-workset-strategy-research')
PRESSURE_CONTRACT = policy.CONTRACT + '.idle_research_retirement'
INTERRUPTED_INDEX_ARCHIVE = policy.CONTRACT + '.interrupted_index_archive'


def _command(argv, *, pass_fds=()):
    try:
        return subprocess.run([str(x) for x in argv], check=True, capture_output=True, text=True,
                              timeout=60, pass_fds=pass_fds).stdout.strip()
    except subprocess.CalledProcessError as error:
        raise SnapshotError('working-set command failed; C retained: '+error.stderr[-1200:]) from error


@lru_cache(maxsize=64)
def _unit(path, suffix):
    return _command(['systemd-escape', '--path', '--suffix='+suffix, path])


def _row(dataset):
    value = policy.enrollments().get(dataset)
    if value is None:
        raise SnapshotError('working set has no fixed enrollment')
    return value


def sdk_expiry_lock(source):
    """Pin FileStorage's real lock, retaining its SDK-created permissions."""
    path=source/'expiry.pkl.lock'
    descriptor=os.open(path,os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW|os.O_CLOEXEC,0o600)
    stream=os.fdopen(descriptor,'r+b')
    try:
        info=os.fstat(descriptor)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid()
                or info.st_nlink!=1 or info.st_size!=0 or info.st_mode & 0o022):
            raise SnapshotError('FinLab SDK expiry lock metadata differs')
        fcntl.flock(descriptor,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if not os.path.samestat(info,path.lstat()):
            raise SnapshotError('FinLab SDK expiry lock inode changed')
        return stream
    except BaseException:
        stream.close()
        raise


def replan_unfinished_sdk_inventory(dataset, evidence, destination):
    """Retain an unsealed FinLab inventory and start a fresh source census.

    FileStorage may replace its root metadata between failed attempts. An
    unfinished index with no E payload or published identity is not a fixed
    source proof. Preserve that metadata instead of rebasing a sealed index.
    The caller holds both the canonical source lock and SDK expiry lock.
    """
    if dataset!='offline-workset-finlab-sdk' or not (evidence/'intent.json').exists():
        return
    source=ensure_source_view(dataset)
    intent=_regular_json(evidence/'intent.json')
    if intent.get('state')!='indexing':
        return
    current=relocation.signature(source)
    recorded=intent.get('source_root_signature')
    if recorded==current:
        return
    status=_regular_json(evidence.parent/'status.json')
    if (status.get('dataset')!=dataset or status.get('source_identity')
            or status.get('D_archive_committed') or status.get('verified_E_seed')
            or os.path.lexists(destination) or evidence.is_symlink()
            or evidence.resolve(strict=True)!=evidence
            or intent.get('contract')!='workspace_exact_relocation_v1'
            or intent.get('source')!=str(source) or intent.get('destination')!=str(destination)
            or not isinstance(recorded,list) or len(recorded)!=9
            or any(recorded[k]!=current[k] for k in (0,1,2,6,7))):
        raise SnapshotError('unfinished SDK inventory cannot be replanned; originals retained')
    allowed={'files.sqlite','files.sqlite-wal','files.sqlite-shm','files.sqlite-journal','intent.json','progress.json'}
    members=list(evidence.iterdir())
    if any(p.name not in allowed or p.is_symlink() or not stat.S_ISREG(p.lstat().st_mode)
           or p.lstat().st_uid!=os.geteuid() for p in members):
        raise SnapshotError('unfinished SDK inventory has unknown members; preserve it')
    fixed={}
    for path in members:
        before=relocation.signature(path)
        digest=relocation.digest(path,no_follow=True)
        if relocation.signature(path)!=before:
            raise SnapshotError('unfinished SDK metadata changed while preserving evidence')
        fixed[path.name]={'sha256':digest,'signature':before}
    identity=hashlib.sha256((evidence/'intent.json').read_bytes()).hexdigest()
    retained=evidence.with_name('interrupted-source-index-'+identity)
    record={'contract':policy.CONTRACT+'.unfinished_inventory_replan','dataset':dataset,
            'source':str(source),'old_source_root_signature':recorded,'new_source_root_signature':current,
            'retained_metadata':str(retained),'members':fixed,'source_files_deleted':0,
            'published_identity_rebased':False,'observed_at_epoch':time.time()}
    atomic_write_json(evidence.parent/('unfinished-index-replan-'+identity+'.json'),record,durable=True)
    if os.path.lexists(retained):
        raise SnapshotError('unfinished SDK metadata retention path already exists')
    os.rename(evidence,retained)
    descriptor=os.open(evidence.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def reclaim_interrupted_sdk_index(*, state, apply, guard, progress):
    """Archive only the superseded FinLab census database as a C control record."""
    from stockagent.data_sync import cache_capacity, packed_archive_headroom, packed_object_placement
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    from stockagent.data_sync.immutable_cache_files import payload_info
    from stockagent.data_sync.materialized_cache import process_references_many
    from stockagent.data_sync.offline_candidate import require_reader
    from stockagent.data_sync.packed_snapshots import _try_publication_lock

    placement = packed_object_placement.load_policy()
    request = packed_archive_headroom.workspace_request(placement) if placement else None
    if request is None:
        return {'state': 'not_enrolled'}
    workspace = Path(volume.check()['mount_point'])
    state = state.absolute()
    if (workspace != Path(placement['workspace_root']) or state.resolve(strict=True) != state
            or state.stat().st_dev == workspace.stat().st_dev or state.stat().st_uid != os.geteuid()
            or state.stat().st_mode & 0o022):
        raise SnapshotError('interrupted index archive is outside its original control scope')
    target = volume.catalog_reclaim_target(request['available_bytes'])
    available = shutil.disk_usage(workspace).free
    result = {'state': 'target_met' if available >= target else 'no_candidate',
              'available_bytes': available, 'target_bytes': target, 'released_allocation_bytes': 0}
    if available >= target:
        return result
    dataset = 'offline-workset-finlab-sdk'
    queue = workspace/'migration/offline-replay-pairs-v1'
    root = queue/dataset
    if not root.exists():
        return result
    if root.resolve(strict=True) != root:
        raise SnapshotError('offline SDK evidence directory is redirected')
    with _try_publication_lock(queue/'owner.lock'):
        status = _regular_json(root/'status.json')
        if (status.get('state') != 'completed' or status.get('dataset') != dataset
                or status.get('D_archive_committed') is not True or status.get('C_payload_retired') is not True
                or status.get('working_set_handoff', {}).get('state') != 'original_path_reads_E'):
            return result
        for note in sorted(root.glob('unfinished-index-replan-*.json'))[:32]:
            identity = note.stem.removeprefix('unfinished-index-replan-')
            if not re.fullmatch('[a-f0-9]{64}', identity):
                continue
            receipt = _regular_json(note)
            retained = root/('interrupted-source-index-'+identity)
            source = retained/'files.sqlite'
            if not os.path.lexists(source):
                continue
            members = receipt.get('members') or {}
            index = members.get(source.name) or {}
            fingerprint = index.get('signature')
            if (receipt.get('contract') != policy.CONTRACT+'.unfinished_inventory_replan'
                    or receipt.get('dataset') != dataset or receipt.get('retained_metadata') != str(retained)
                    or receipt.get('source_files_deleted') != 0 or receipt.get('published_identity_rebased') is not False
                    or retained.resolve(strict=True) != retained
                    or (members.get('intent.json') or {}).get('sha256') != identity
                    or relocation.digest(retained/'intent.json', no_follow=True) != identity
                    or not re.fullmatch('[a-f0-9]{64}', str(index.get('sha256')))
                    or not isinstance(fingerprint, list) or len(fingerprint) != 9
                    or any(type(value) is not int for value in fingerprint)
                    or not 0 < fingerprint[3] <= 1024**3):
                raise SnapshotError('interrupted index is missing exact replan evidence')
            before = payload_info(source)
            if (relocation.signature(source)[1:] != fingerprint[1:] or before['nlink'] != 1
                    or before['device'] != workspace.stat().st_dev or before['xattrs']):
                raise SnapshotError('interrupted index generation changed')
            cold = Path(placement['cold_root'])
            _check_d_primary_mount(cold)
            binding = status['reader_handoff']
            if binding.get('manifest_sha256') != status.get('D_manifest_sha256'):
                raise SnapshotError('successor SDK reader receipt differs from its D release')
            require_reader(cold/'.local-state/private-history', dataset, binding)
            result.update(state='would_archive', candidate_bytes=before['allocated'])
            if not apply:
                return result
            guard()
            archive = state/f'finlab-interrupted-index-{identity}.sqlite.gz'
            evidence = archive.with_suffix('.json')
            if not os.path.lexists(archive):
                cache_capacity._admit_backing_volume(state,
                    cache_capacity.load_capacity_policy()['minimum_free_bytes'] + before['size'] + 1024**2)
                with tempfile.NamedTemporaryFile(dir=state, prefix='.finlab-index-', delete=False) as output:
                    temporary = Path(output.name)
                    try:
                        with os.fdopen(os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC), 'rb') as raw:
                            with gzip.GzipFile(fileobj=output, mode='wb', filename='', compresslevel=1, mtime=0) as encoded:
                                shutil.copyfileobj(raw, encoded, length=1024**2)
                        output.flush()
                        os.fsync(output.fileno())
                        rename_without_overwrite(temporary, archive)
                        _fsync_directory(state)
                    finally:
                        temporary.unlink(missing_ok=True)
            saved = payload_info(archive)
            if saved['nlink'] != 1 or saved['xattrs'] or saved['device'] != state.stat().st_dev:
                raise SnapshotError('interrupted index archive is not an exclusive local control file')
            sha, size = hashlib.sha256(), 0
            with gzip.open(archive, 'rb') as restored:
                while block := restored.read(1024**2):
                    size += len(block)
                    if size > before['size']:
                        raise SnapshotError('interrupted index archive exceeds the original size')
                    sha.update(block)
            if size != before['size'] or sha.hexdigest() != index['sha256'] or payload_info(archive) != saved:
                raise SnapshotError('interrupted index archive failed its original SHA-256 readback')
            if process_references_many((source,), inode_keys={(before['device'], before['inode'])}):
                raise BlockingIOError('interrupted SDK index still has a reader')
            guard()
            journal = {'contract': INTERRUPTED_INDEX_ARCHIVE, 'dataset': dataset, 'identity': identity,
                       'source_sha256': index['sha256'], 'source_bytes': size, 'source': str(source),
                       'archive': str(archive), 'archive_bytes': saved['size'],
                       'successor_manifest_sha256': binding['manifest_sha256'], 'state': 'unlink_planned'}
            atomic_write_json(evidence, journal, durable=True)
            if payload_info(source) != before or _regular_json(note) != receipt or payload_info(archive) != saved:
                raise SnapshotError('interrupted index or its evidence changed before recovery')
            source.unlink()
            _fsync_directory(retained)
            result.update(state='retired', released_allocation_bytes=before['allocated'],
                          available_bytes=shutil.disk_usage(workspace).free, archived_control_bytes=saved['size'])
            atomic_write_json(evidence, {**journal, **result, 'observed_at_epoch': time.time()}, durable=True)
            progress(result)
            return result
    return result


def _sdk_file_read_lock(source,name):
    """Use the SDK's shared feather lock; current readers remain allowed."""
    path=source/(name+'.lock')
    descriptor=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC)
    stream=os.fdopen(descriptor,'rb')
    try:
        info=os.fstat(descriptor)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid()
                or info.st_size or info.st_nlink!=1):
            raise SnapshotError('SDK shared source lock differs')
        fcntl.flock(descriptor,fcntl.LOCK_SH|fcntl.LOCK_NB)
        if not os.path.samestat(info,path.lstat()):
            raise SnapshotError('SDK shared source lock was replaced')
        return stream
    except BaseException:
        stream.close();raise


def repair_unsealed_sdk_copy(dataset,evidence,destination,*,locks,guard=lambda:None,progress=None):
    """Reconcile actual changed SDK values; preserve every earlier E payload.

    Never refresh a fixed source identity or D publication. The complete normal
    C/E verification still follows. Changed feather files keep their SDK shared
    lock through publication/handoff; unrelated SDK tables and reads continue.
    """
    if dataset=='offline-workset-shioaji-sdk' and (evidence/'intent.json').exists():
        status=_regular_json(evidence.parent/'status.json')
        if (status.get('source_identity') or status.get('D_archive_committed')
                or status.get('verified_E_seed') or (evidence/'copy-result.json').exists()):
            return []
        from stockagent.data_sync import shioaji_sdk_migration
        return shioaji_sdk_migration.repair(evidence,destination,guard=guard,progress=progress)
    if dataset!='offline-workset-finlab-sdk' or not (evidence/'intent.json').exists():
        return []
    from stockagent.data_sync import workspace_relocation_reconcile as reconcile
    status=_regular_json(evidence.parent/'status.json')
    if status.get('source_identity') or status.get('D_archive_committed') or (evidence/'copy-result.json').exists():
        return []
    source=ensure_source_view(dataset);intent=_regular_json(evidence/'intent.json')
    if intent.get('state')!='indexed' or not destination.is_dir():
        return []
    root=evidence.parent/'sdk-source-deltas';root.mkdir(mode=0o700,exist_ok=True)
    active=root/'active.json';completed=[]
    for path in root.glob('*/files-reconciliation.json'):
        if not re.fullmatch('[0-9a-f]{64}',path.parent.name):
            raise SnapshotError('SDK delta history has an unknown transaction')
        retained=_regular_json(path,limit=4*1024**2)
        if retained.get('state')=='complete':
            completed.append(retained)
    if active.exists():
        record=_regular_json(active);journal=root/record['transaction']
        if journal.parent!=root or not re.fullmatch('[0-9a-f]{64}',record['transaction']):
            raise SnapshotError('SDK reconciliation pointer differs')
        plan_path=journal/'files-reconciliation.json'
        if not plan_path.exists():
            # No plan can mean a crash while copying disposable SQLite
            # metadata. The algorithm cannot exchange payload before a plan.
            if (journal/'payload').exists() or (journal/'candidate.sqlite').exists():
                raise SnapshotError('unplanned SDK delta contains unexpected payload; preserve it')
        else:
            pending=_regular_json(plan_path,limit=4*1024**2)
            for row in pending['changes']:
                if row['path'].endswith('.feather'):
                    locks.enter_context(_sdk_file_read_lock(source,row['path']))
            newer=(pending.get('state')=='planned' and any(
                relocation.signature(source/r['path'])!=r['new_source_signature'] for r in pending['changes']))
            if newer:
                # No exchange has occurred in this state. Keep any already
                # captured replacement bytes as their own recovery layer,
                # then reconcile the newest source against the unchanged E.
                pending.update(state='complete',layer_kind='superseded_unpublished_replacement',
                    retained_previous_payload=str(journal/'payload'),source_files_deleted=0,
                    main_index_unchanged=True)
                (journal/'payload').mkdir(mode=0o700,exist_ok=True)
                atomic_write_json(plan_path,pending,durable=True);resumed=pending
            else:
                resumed=reconcile.reconcile_files(source,destination,evidence,{},journal,guard=guard)
            if not any(p.get('retained_previous_payload')==resumed.get('retained_previous_payload') for p in completed):
                completed.append(resumed)
        active.unlink()
        intent=_regular_json(evidence/'intent.json')
    before=relocation.signature(source)
    if intent.get('source_root_signature')==before:
        return completed
    if (intent.get('contract')!='workspace_exact_relocation_v1' or intent.get('source')!=str(source)
            or intent.get('destination')!=str(destination)
            or any(intent['source_root_signature'][k]!=before[k] for k in (0,1,2,6,7))):
        raise SnapshotError('SDK source root identity changed outside an unsealed capture')
    changes={};seen=0
    with sqlite3.connect(f'file:{evidence/"files.sqlite"}?mode=ro',uri=True) as db:
        total=db.execute('SELECT count(*) FROM files').fetchone()[0]
        for batch in relocation._namespace_batches(relocation.walk(source),128):
            guard();marks=','.join('?' for _ in batch)
            indexed={row[0]:row[1:] for row in db.execute(
                'SELECT path,kind,sig FROM files WHERE path IN ('+marks+')',[row[0] for row in batch])}
            for name,kind,sig in batch:
                row=indexed.get(name)
                if row is None or kind!=row[0]:
                    raise SnapshotError('SDK reconciliation found an unknown namespace; preserve both copies')
                if json.loads(row[1])!=sig:
                    if (kind!='file' or '/' in name or
                            not (name.endswith('.feather') or name in policy.FINLAB_LOCAL_CONTROLS)):
                        raise SnapshotError('SDK reconciliation found an unsupported changed member')
                    changes[name]=sig
                seen+=1
        if seen!=total or relocation.signature(source)!=before:
            raise BlockingIOError('SDK changed during delta census; retain C and E and retry')
    for name in changes:
        if name.endswith('.feather'):
            locks.enter_context(_sdk_file_read_lock(source,name))
    # Admission covers the retained/candidate index plus new file payloads.
    # Old payloads move by same-filesystem exchange and are never overwritten.
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    configuration=volume.configuration();workspace=Path(configuration['mount_point'])
    controls=workspace/'migration/provider-state-temporary-20261103/capacity-leases'
    controls.mkdir(mode=0o700,parents=True,exist_ok=True)
    key=hashlib.sha256((relocation.digest(evidence/'files.sqlite',no_follow=True)+json.dumps(before)).encode()).hexdigest()
    growth=2*(evidence/'files.sqlite').stat().st_size+sum(v[3] for v in changes.values())+64*1024**2
    with reserve_capacity(controls,key=key,maximum_growth_bytes=growth,capacity_bytes=2**63-1,
                          minimum_free_bytes=configuration['minimum_free_bytes']) as lease:
        volume.admit(growth+lease['other_reserved_growth_bytes'],c=configuration)
        atomic_write_json(active,{'transaction':key},durable=True)
        plan=reconcile.reconcile_files(source,destination,evidence,changes,root/key,guard=guard)
        completed.append(plan);active.unlink()
    return completed


def publish_sdk_beforeimages(private,workspace,plan,*,guard,admit_install,admit_next):
    """Publish only the replaced cache files, through the original D publisher.

    All older captured values stay available. This is a private recovery layer,
    not a full earlier SDK snapshot or a point-in-time training observation.
    """
    from stockagent.data_sync import (offline_candidate,offline_replay_pairs,
        handoff_index_archive,index_archive_publish,workspace_source_handoff,packed_snapshots as packed)
    payload=Path(plan['retained_previous_payload']);journal=payload.parent
    if (payload.name!='payload' or payload.is_symlink() or payload.resolve(strict=True)!=payload
            or not re.fullmatch('[0-9a-f]{64}',journal.name)):
        raise SnapshotError('SDK beforeimage source is redirected')
    prefix=('offline-shioaji-sdk-delta-' if plan.get('source')==str(policy.source_view('offline-workset-shioaji-sdk'))
            else 'offline-finlab-sdk-delta-')
    dataset=prefix+journal.name[:32]
    record=journal/'beforeimage-D.json'
    if record.exists():
        previous=_regular_json(record)
        if previous.get('dataset')!=dataset:
            raise SnapshotError('SDK beforeimage D receipt differs')
        offline_candidate.require_reader(private,dataset,previous['reader'])
        return previous
    provenance={'contract':policy.CONTRACT+'.captured_sdk_beforeimages','source':plan['source'],
        'old_index_sha256':plan['old_index_sha256'],'changes':plan['changes'],
        'layer_kind':plan.get('layer_kind','replaced_E_beforeimages'),
        'full_previous_SDK_snapshot':False,'training_ready':False,'source_files_deleted':0}
    provenance_path=payload/'beforeimage-provenance.json'
    provenance_limit=32*1024**2 if prefix=='offline-shioaji-sdk-delta-' else 4*1024**2
    if len(json.dumps(provenance).encode())>provenance_limit:
        raise SnapshotError('SDK beforeimage provenance exceeds its bounded control size')
    if provenance_path.exists():
        if _regular_json(provenance_path,limit=provenance_limit)!=provenance:
            raise SnapshotError('SDK beforeimage provenance changed')
    else:
        atomic_write_json(provenance_path,provenance,durable=True)
    with workspace_source_handoff._lock_supplemental_file(payload/'.download.lock') as lock:
        index=offline_replay_pairs.hash_index(payload,journal/'unused-destination',journal/'beforeimage-index',guard=guard)
        identity=relocation.digest(index,no_follow=True)
        stage=journal/'beforeimage-archive'/identity
        with sqlite3.connect(f'file:{index}?mode=ro',uri=True) as db:
            total,count=db.execute("SELECT coalesce(sum(bytes),0),count(*) FROM files WHERE kind='file'").fetchone()
        from stockagent.data_sync.completed_forward_capacity import reserve_capacity
        configuration=volume.configuration()
        controls=workspace/'migration/provider-state-temporary-20261103/capacity-leases'
        controls.mkdir(mode=0o700,parents=True,exist_ok=True)
        growth=total+count*1024+64*1024**2
        key=hashlib.sha256(('SDK-beforeimages:'+identity).encode()).hexdigest()
        with reserve_capacity(controls,key=key,maximum_growth_bytes=growth,capacity_bytes=2**63-1,
                              minimum_free_bytes=configuration['minimum_free_bytes']) as lease:
            volume.admit(growth+lease['other_reserved_growth_bytes'],c=configuration)
            handoff_index_archive.prepare(payload,stage,dataset,identity,index,
                original_inode=payload.stat().st_ino,original_lock_inode=os.fstat(lock.fileno()).st_ino,
                preserved_paths=['.download.lock'],guard=guard)
        result=index_archive_publish.publish(private,stage,dataset,identity,index,payload.name,
            guard=guard,admit_install=admit_install,admit_next=admit_next,
            install_lock=workspace/'migration/cold-install-write-owner.lock')
        with ExitStack() as pins:
            pins.enter_context(packed._try_publication_lock(private/'.local-state/locks/publish-retention-global.lock',shared=True))
            pins.enter_context(packed._try_publication_lock(private/'.local-state/locks'/f'publish-{dataset}.lock'))
            reader=offline_candidate.bind_reader(private,dataset,result['new_manifest_sha256'],payload)
    captured=sum(p.is_file() for p in payload.rglob('*') if p.name not in ('.download.lock','beforeimage-provenance.json'))
    previous={'contract':policy.CONTRACT+'.SDK_beforeimage_D','dataset':dataset,
        'reader':reader,'changed_files':captured,'C_source_files_deleted':0,
        'E_beforeimages_retained':True,'observed_at_epoch':time.time()}
    atomic_write_json(record,previous,durable=True)
    return previous


def _regular_json(path, limit=65536):
    info = path.lstat()
    if (path.is_symlink() or not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o022 or info.st_size > limit):
        raise SnapshotError('working-set control identity differs')
    return json.loads(path.read_bytes())


def ensure_C_root_view():
    """A private nonrecursive home bind; E submounts never hide retained C."""
    anchor = policy.C_ROOT_VIEW
    if anchor.is_symlink() or anchor.exists() and anchor.resolve(strict=True) != anchor:
        raise SnapshotError('working-set C filesystem view is redirected')
    # A fresh kernel mount record and fresh inode identity prove the existing
    # private bind. Avoid spawning three findmnt/systemd helpers for each of
    # the hundreds of enrolled roots on every original-owner cycle.
    for line in Path('/proc/self/mountinfo').read_text().splitlines():
        fields=line.split()
        if len(fields)>=10 and fields[4]==str(anchor) and '-' in fields:
            boundary=fields.index('-')
            if (not fields[6:boundary] and fields[boundary+1]=='ext4'
                    and anchor.samefile(policy.C_REFERENCE_ROOT)):
                return anchor
            break
    unit = _unit(anchor, 'mount')
    text = ('[Unit]\nDescription=Private original C home view for archive retirement\n'
            '\n[Mount]\n'
            f'What={policy.C_REFERENCE_ROOT}\nWhere={anchor}\nType=none\nOptions=bind,private\n')
    if not anchor.exists() or volume._mount_info(anchor)['target'] != str(anchor):
        _install_units({unit: text})
        _command(['systemctl', 'start', unit])
    mount = volume._mount_info(anchor)
    propagation = _command(['findmnt', '-n', '-o', 'PROPAGATION', '-T', anchor])
    if (mount['target'] != str(anchor) or not anchor.samefile(policy.C_REFERENCE_ROOT)
            or propagation != 'private'):
        raise SnapshotError('working-set original C filesystem view differs')
    return anchor


def ensure_source_view(dataset):
    """Keep an exact C inode view before any original-path reader cutover."""
    row = _row(dataset)
    source, view = policy.scope(dataset), policy.source_view(dataset)
    ensure_C_root_view()
    # A nonrecursive, private home view keeps the old C inode reachable after
    # the host adds an E/autofs mount at the original pathname. It does not
    # recursively mirror E or introduce a mount dependency cycle.
    if (view.is_symlink() or view.resolve(strict=True) != view
            or view.stat().st_ino != row['root_inode'] or view.stat().st_dev != policy.ROOT.stat().st_dev):
        raise SnapshotError('working-set retained C source differs')
    marker = view/policy.MARKER
    if hashlib.sha256(marker.read_bytes()).hexdigest() != row['marker_sha256']:
        raise SnapshotError('working-set marker changed')
    return view


def source_summary(dataset, *, progress=None):
    """One fresh metadata stream; keep only shared inodes in memory.

    The packing index independently binds the complete namespace and hashes.
    This summary never authorizes unlink, and never reuses an older census.
    """
    source = ensure_source_view(dataset)
    device = source.stat().st_dev
    pending = [str(source)]
    files = logical = allocated = 0
    shared = {}
    ignored_lock=str(source/'.download.lock')
    entries_done=0;reported=0.0
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                entries_done+=1
                if info.st_dev != device:
                    raise SnapshotError('working-set source crosses a filesystem')
                if stat.S_ISDIR(info.st_mode):
                    pending.append(entry.path)
                elif stat.S_ISREG(info.st_mode):
                    if entry.path == ignored_lock:
                        continue
                    files += 1
                    logical += info.st_size
                    if info.st_nlink == 1:
                        allocated += info.st_blocks*512
                    else:
                        key = (info.st_dev, info.st_ino)
                        row = shared.setdefault(key, [0, info.st_nlink, info.st_blocks*512])
                        if row[1:] != [info.st_nlink, info.st_blocks*512]:
                            raise SnapshotError('working-set shared inode changed during census')
                        row[0] += 1
                else:
                    raise SnapshotError('working-set source contains an unsupported member')
                if progress is not None and time.monotonic()-reported>=1:
                    progress({'stage':'checking_source_namespace','inventory_items_completed':entries_done})
                    reported=time.monotonic()
    ensure_source_view(dataset)
    external = 0
    for names, links, blocks in shared.values():
        if names > links:
            raise SnapshotError('working-set hardlink namespace changed during census')
        if names == links:
            allocated += blocks
        else:
            external += 1
    return {'files': files, 'logical_bytes': logical, 'allocated_bytes': allocated,
            'external_hardlink_groups': external, 'namespace_entries':entries_done}


@lru_cache(maxsize=2)
def _original_inode_keys(index, signature, device, preserved=('.download.lock',policy.MARKER)):
    with sqlite3.connect(f'file:{index}?mode=ro', uri=True) as db:
        placeholders=','.join('?' for _ in preserved)
        keys = frozenset((device,row[0]) for row in db.execute(
            "SELECT DISTINCT json_extract(sig,'$[1]') FROM files WHERE kind IN ('file','directory') "
            f"AND path NOT IN ({placeholders})",preserved))
    if relocation.signature(Path(index)) != list(signature):
        raise SnapshotError('working-set source index changed during inode lookup')
    return keys


@lru_cache(maxsize=32)
def _indexed_inode_members(index, signature, inodes):
    """Cache immutable index metadata, never a retirement authorization."""
    with closing(sqlite3.connect(f'file:{index}?mode=ro',uri=True)) as db:
        rows=tuple(db.execute('SELECT path,kind,sig FROM files WHERE '
            "json_extract(sig,'$[1]') IN ("+','.join('?' for _ in inodes)+')',inodes))
    if relocation.signature(Path(index))!=list(signature):
        raise SnapshotError('working-set source index changed during alias lookup')
    return rows


@lru_cache(maxsize=1)
def _sdk_source_rowids(index, signature):
    """Index immutable SDK row locations once per owner, without a disk sort."""
    from stockagent.data_sync.handoff_source_repack import _index_connection

    rowids = {}
    with closing(_index_connection(index)) as db:
        for rowid, inode in db.execute(
            "SELECT rowid,json_extract(sig,'$[1]') FROM files "
            "WHERE kind IN ('file','directory') AND path NOT IN (?,?)",
            ('.download.lock', policy.MARKER),
        ):
            if type(inode) is not int or inode <= 0:
                raise SnapshotError('fixed SDK source index has an invalid inode')
            previous = rowids.get(inode)
            if previous is None:
                rowids[inode] = rowid
            elif isinstance(previous, list):
                previous.append(rowid)
            else:
                rowids[inode] = [previous, rowid]
    if tuple(relocation.signature(index)) != signature:
        raise SnapshotError('fixed SDK source index changed during inode lookup')
    return rowids


class _SdkInodeLookup:
    def __init__(self, index, device):
        self.index = index
        self.device = device
        self.signature = tuple(relocation.signature(index))
        self.rowids = _sdk_source_rowids(index, self.signature)

    def __contains__(self, key):
        device, inode = key
        return device == self.device and inode in self.rowids

    def check_generation(self):
        if tuple(relocation.signature(self.index)) != self.signature:
            raise SnapshotError('fixed SDK source index changed during process reference scan')

    def members(self, inodes):
        from stockagent.data_sync.handoff_source_repack import _index_connection

        self.check_generation()
        groups = {}
        with closing(_index_connection(self.index)) as db:
            for inode in inodes:
                locations = self.rowids[inode]
                rows = []
                for rowid in locations if isinstance(locations, list) else (locations,):
                    row = db.execute('SELECT path,kind,sig,sha FROM files WHERE rowid=?', (rowid,)).fetchone()
                    if row is None:
                        raise SnapshotError('fixed SDK inode lookup lost an original row')
                    name, kind, encoded, digest = row
                    original = json.loads(encoded)
                    if len(original) != 9 or original[1] != inode:
                        raise SnapshotError('fixed SDK inode lookup found a different original row')
                    rows.append((name, kind, original, digest))
                groups[inode] = rows
        self.check_generation()
        return groups


def _fully_retired_inode_keys(dataset,index,view,inodes,*,source_members=None):
    """Require fresh journal rows and absent aliases before accepting reuse."""
    from stockagent.data_sync import stream_repack,packed_snapshots
    if not inodes:return set()
    try:
        queue=index.parent.parent
        if index.parent.name!='source-index' or index.name!='files.sqlite' or queue.name!=dataset:
            return set()
        value=_regular_json(queue/'status.json')
        identity=value.get('source_identity')
        if (value.get('contract')!='stockagent.offline_replay_pair_migration.v1'
                or value.get('dataset')!=dataset or value.get('D_archive_committed') is not True
                or value.get('source')!=str(view) or not isinstance(identity,str)
                or re.fullmatch('[0-9a-f]{64}',identity) is None):
            return set()
        stage=queue/'archive'/identity
        if stage.is_symlink() or stage.resolve(strict=True)!=stage:return set()
        if dataset=='offline-workset-minute-parity' and value.get('compressed_minute_cache') is True:
            from stockagent.data_sync import minute_cache_archive as images
            prepared=images.retirement_preparation(view,stage,index,dataset=dataset,identity=identity,
                original_inode=view.stat().st_ino,original_lock_inode=(view/'.download.lock').stat().st_ino)
            if prepared['identity_sha256']!=value.get('D_manifest_sha256'):return set()
        else:
            prepared=stream_repack._prepared_metadata(stage,dataset,identity)
            if prepared['identity_sha256']!=value.get('prepared_sha256'):return set()
        journal=stage/'C-payload-retirement.sqlite';info=journal.lstat()
        if (journal.is_symlink() or not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid()
                or stat.S_IMODE(info.st_mode)!=0o600 or info.st_nlink!=1):return set()
        signature=relocation.signature(index);root=view.stat();result=set()
        if source_members is None:
            groups={inode:[] for inode in inodes}
            for name,kind,encoded in _indexed_inode_members(str(index),tuple(signature),tuple(sorted(inodes))):
                original=json.loads(encoded)
                groups[original[1]].append((name,kind,original,None))
        else:
            groups=source_members
        with closing(sqlite3.connect(journal.as_uri()+'?mode=ro',uri=True)) as db:
            db.execute('BEGIN')
            binding={key:json.loads(encoded) for key,encoded in db.execute('SELECT key,value FROM meta')}
            if (binding.get('contract')!='stockagent.handoff_C_payload_retirement.v1'
                    or binding.get('dataset')!=dataset or binding.get('old_manifest_sha256')!=identity
                    or binding.get('prepared_sha256')!=prepared['identity_sha256']
                    or binding.get('source_inode')!=root.st_ino or binding.get('source_device')!=root.st_dev
                    or binding.get('source_lock_inode')!=(view/'.download.lock').stat().st_ino
                    or not stream_repack._generation_matches(index,binding.get('source_index_signature'),signature)
                    or not stream_repack._generation_matches(index,prepared.get('source_index_signature'),signature)):
                return set()
            for inode,members in groups.items():
                if not members or any(kind!='file' or len(original)!=9 or original[0]!=root.st_dev
                        or original[8]!=len(members) for _,kind,original,_ in members):continue
                valid=True
                for name,_,original,_ in members:
                    member=view/packed_snapshots._safe_relative_path(name,'retired original member')
                    if member.parent.resolve(strict=True)!=member.parent:valid=False;break
                    try:member.lstat()
                    except FileNotFoundError:pass
                    else:valid=False;break
                    retired=db.execute('SELECT sig,state FROM files WHERE path=?',(name,)).fetchone()
                    if retired is None or retired[1]!=2 or json.loads(retired[0])!=original:
                        valid=False;break
                if valid:result.add((root.st_dev,inode))
        return result if relocation.signature(index)==signature else set()
    except (OSError,ValueError,TypeError,KeyError,IndexError,sqlite3.Error,SnapshotError):
        return set()  # Unknown proof retains every original consumer gate.


def _live_fd_identity(info):
    return info.st_dev,info.st_ino,stat.S_IFMT(info.st_mode),info.st_nlink


def _reused_fd_candidates(references,view,original,*,holds=None,allow_deleted=False,allow_shared=False):
    candidates={}
    for reference in references:
        match=re.fullmatch(r'pid=(\d+):fd=(\d+):(.+)',reference,re.S)
        if match is None:continue
        pid,number,target=match.groups();deleted=target.endswith(' (deleted)')
        name=Path(target.removesuffix(' (deleted)'))
        if (not name.is_absolute() or deleted and not allow_deleted
                or name.is_relative_to(view) or name.is_relative_to(original)):continue
        descriptor=Path('/proc')/pid/'fd'/number
        exposed=None if deleted else Path('/proc')/pid/'root'/target.lstrip('/')
        held=None
        try:
            # Pin the current object while checking its original retirement
            # aliases. A growing unrelated log may change clocks/size without
            # changing this identity; it must not restart a million-file plan.
            held=os.open(descriptor,os.O_PATH|os.O_CLOEXEC)
            info=os.fstat(held);identity=_live_fd_identity(info)
            links_ok=(info.st_nlink>=0 if deleted and allow_shared else info.st_nlink==0 if deleted
                      else info.st_nlink>=1 if allow_shared else info.st_nlink==1)
            if (stat.S_ISREG(info.st_mode) and links_ok
                    and os.readlink(descriptor)==target
                    and _live_fd_identity(descriptor.stat())==identity):
                visible=False
                if exposed is not None:
                    try:visible=_live_fd_identity(exposed.stat())==identity
                    except OSError:pass
                if not visible:
                    if not deleted and not allow_shared:continue
                    # A collector can retire one pathname while another
                    # hardlink/namespace keeps the same object open. The FD
                    # remains observable; require the stronger original
                    # size/SHA proof instead of trusting an absent pathname.
                    exposed=None
                if holds is not None:
                    holds.callback(os.close,held)
                    pinned,held=held,None
                else:pinned=None
                candidates[reference]=((info.st_dev,info.st_ino),descriptor,exposed,target,identity,pinned)
        except OSError:pass  # A closed or unobservable FD is rechecked by the original scanner.
        finally:
            if held is not None:os.close(held)
    return candidates


def _reused_mapping_candidates(references, view, original, holds):
    """Pin only a still-linked mapped file visible outside both SDK paths."""
    wanted = {}
    for reference in references:
        match = re.fullmatch(r'pid=(\d+):maps-inode:(\d+):(\d+)', reference)
        if match:
            pid, device, inode = map(int, match.groups())
            wanted.setdefault(pid, {})[device, inode] = reference
    candidates = {}
    for pid, keys in wanted.items():
        process = Path('/proc')/str(pid)
        try:
            lines = (process/'maps').read_text(encoding='utf-8', errors='replace').splitlines()
        except OSError:
            continue  # The canonical refresh still retains any unproved mapping.
        for line in lines:
            columns = line.split(maxsplit=5)
            try:
                major, minor = (int(part, 16) for part in columns[3].split(':'))
                key = os.makedev(major, minor), int(columns[4])
            except (IndexError, ValueError):
                continue
            reference = keys.get(key)
            if reference is None or reference in candidates:
                continue
            descriptor = process/'map_files'/columns[0]
            held = None
            try:
                target = os.readlink(descriptor)
                name = Path(target)
                if (target.endswith(' (deleted)') or not name.is_absolute()
                        or name.is_relative_to(view) or name.is_relative_to(original)):
                    continue
                exposed = process/'root'/name.relative_to('/')
                held = os.open(descriptor, os.O_PATH | os.O_CLOEXEC)
                identity = _live_fd_identity(os.fstat(held))
                if (identity != (*key, stat.S_IFREG, 1) or os.readlink(descriptor) != target
                        or _live_fd_identity(exposed.stat()) != identity
                        or _live_fd_identity(descriptor.stat()) != identity):
                    continue
                holds.callback(os.close, held)
                candidates[reference] = key, descriptor, exposed, target, identity, held
                held = None
            except OSError:
                pass  # Inaccessible or changed mapping cannot prove reuse.
            finally:
                if held is not None:
                    os.close(held)
    return candidates


@lru_cache(maxsize=32)
def _indexed_inode_digests(index,signature,key):
    """Only immutable original size/SHA pairs; no cached FD or journal proof."""
    with closing(sqlite3.connect(f'file:{index}?mode=ro',uri=True)) as db:
        hashes=frozenset(db.execute(
            "SELECT sha,json_extract(sig,'$[3]') FROM files WHERE kind='file' AND json_extract(sig,'$[0]')=? "
            "AND json_extract(sig,'$[1]')=?",key))
    if relocation.signature(Path(index))!=list(signature):
        raise SnapshotError('working-set source index changed during content lookup')
    return hashes


def _pinned_fd_has_different_content(index,key,pinned,*,contents=None):
    """Prove different bytes on a pinned unrelated deleted/shared object.

    The caller has freshly proved that EVERY original alias is absent and at
    committed retirement state 2. A deleted pathname alone is insufficient:
    compare its exact length, or the whole small replacement's original SHA.
    An unequal length already proves different bytes, even while a temporary
    writer grows. Equal-length objects need stable bounded full-SHA readback.
    The exact old bytes, unknown hashes and unstable equal-size reads block.
    This avoids changing/closing a long-running service request's descriptor.
    """
    try:
        info=os.fstat(pinned)
        if not stat.S_ISREG(info.st_mode):return False
        signature=tuple(relocation.signature(index))
        if contents is None:
            contents=_indexed_inode_digests(str(index),signature,key)
        if len(contents)!=1:return False
        original_sha,original_size=next(iter(contents))
        if (not isinstance(original_sha,str) or re.fullmatch('[0-9a-f]{64}',original_sha) is None
                or type(original_size) is not int or original_size<0):return False
        if info.st_size!=original_size:
            current=os.fstat(pinned)
            return (_live_fd_identity(current)[:3]==_live_fd_identity(info)[:3]
                and current.st_size!=original_size and tuple(relocation.signature(index))==signature)
        if not 0<=info.st_size<=16*1024**2:return False
        expected=relocation.signature_from_stat(info)
        with os.fdopen(os.open(f'/proc/self/fd/{pinned}',os.O_RDONLY|os.O_CLOEXEC|os.O_NONBLOCK),'rb') as stream:
            if relocation.signature_from_stat(os.fstat(stream.fileno()))!=expected:return False
            data=stream.read(info.st_size+1)
            if len(data)!=info.st_size:return False
            if relocation.signature_from_stat(os.fstat(stream.fileno()))!=expected:return False
        return hashlib.sha256(data).hexdigest()!=original_sha and tuple(relocation.signature(index))==signature
    except (OSError,ValueError,TypeError,sqlite3.Error,SnapshotError):
        return False


def _refresh_C_fd_references(references,view,keys,*,reused=frozenset(),original=None):
    """A full /proc scan is not atomic: recheck its recorded FD positives.

    An atomic publisher may have closed/renamed its temporary long before a
    large scan finishes. Drop only a now-absent descriptor or a fresh negative
    from the SAME path/inode rules. A reused descriptor targeting another
    original inode is retained with its current name. Lost visibility blocks.
    """
    result=[]
    for ref in references:
        match=re.fullmatch(r'pid=(\d+):fd=(\d+):(.+)',ref,re.S)
        if match is None:
            result.append(ref);continue
        pid,number,_target=match.groups();descriptor=Path('/proc')/pid/'fd'/number
        try:
            target=os.readlink(descriptor);info=descriptor.stat()
            if os.readlink(descriptor)!=target:
                result.append(ref);continue  # Concurrent replacement remains a positive.
        except OSError as error:
            if error.errno in {errno.ENOENT,errno.ESRCH}:continue
            raise SnapshotError(f'incomplete original C FD recheck: {descriptor}: {error}') from error
        name=Path(target.removesuffix(' (deleted)'))
        key = (info.st_dev,info.st_ino)
        if (name.is_relative_to(view) or key in keys
                and (key not in reused or original is not None and name.is_relative_to(original))):
            result.append(f'pid={pid}:fd={number}:{target}')
    return result


def _refresh_sdk_reference_roster(references, view, original, lookup, reused):
    """Discard closed mmap observations, preserving every still-live positive."""
    from stockagent.data_sync.materialized_cache import _mapped_inode_keys

    result = []
    mappings = {}
    for ref in _refresh_C_fd_references(references, view, lookup, reused=reused, original=original):
        match = re.fullmatch(r'pid=(\d+):maps-inode:(\d+):(\d+)', ref)
        if match is None:
            result.append(ref)
            continue
        pid, device, inode = map(int, match.groups())
        key = (device, inode)
        if key in reused:
            continue  # A held pin proves the current generation and prevents another reuse.
        if pid not in mappings:
            path = Path('/proc')/str(pid)/'maps'
            try:
                text = path.read_text(encoding='utf-8', errors='replace')
            except OSError as error:
                if error.errno not in {errno.ENOENT, errno.ESRCH}:
                    raise SnapshotError('incomplete SDK mapped-inode recheck') from error
                text = ''
            mappings[pid] = set(_mapped_inode_keys(text.splitlines()))
        if key in mappings[pid]:
            result.append(ref)
    return result


def _prove_reused_C_inodes(dataset, index, view, keys, references, holds, *, lookup=None):
    original = policy.scope(dataset)
    probes = _reused_fd_candidates(references, view, original, holds=holds,
                                   allow_deleted=True, allow_shared=True)
    if lookup is not None:
        probes.update(_reused_mapping_candidates(references, view, original, holds))
    inodes = {row[0][1] for row in probes.values() if row[0] in keys}
    if not inodes:
        return probes, set()
    members = lookup.members(inodes) if lookup is not None else None
    retired = _fully_retired_inode_keys(dataset, index, view, inodes,
        **({'source_members': members} if members is not None else {}))

    def different_content(key, pinned):
        if members is None:
            return _pinned_fd_has_different_content(index, key, pinned)
        contents = {(digest, signature[3]) for _, _, signature, digest in members[key[1]]}
        return _pinned_fd_has_different_content(index, key, pinned, contents=contents)

    reused = set()
    for key, descriptor, exposed, target, identity, pinned in probes.values():
        if key not in retired:
            continue
        try:
            current_target = os.readlink(descriptor)
            if (exposed is None or identity[3] > 1) and not different_content(key, pinned):
                continue
            if (current_target == target and _live_fd_identity(os.fstat(pinned)) == identity
                    and _live_fd_identity(descriptor.stat()) == identity
                    and (exposed is None or _live_fd_identity(exposed.stat()) == identity)):
                reused.add(key)
            elif (_live_fd_identity(os.fstat(pinned))[:3] == identity[:3]
                    and _live_fd_identity(descriptor.stat())[:3] == identity[:3]
                    and not Path(current_target.removesuffix(' (deleted)')).is_relative_to(view)
                    and not Path(current_target.removesuffix(' (deleted)')).is_relative_to(original)
                    and different_content(key, pinned)):
                # An unrelated file may lose a link during the check. Keep
                # the pinned identity and require different original bytes.
                reused.add(key)
        except OSError:
            pass
    return probes, reused


def _sdk_C_process_references(dataset, index, view, scan):
    """Check one complete roster, refreshing positives with proven pins held."""
    lookup = _SdkInodeLookup(index, view.stat().st_dev)
    limit = 4096
    raw = scan([view], limit=limit, inode_matches=lookup.__contains__)
    references = _refresh_C_fd_references(raw, view, lookup)
    with ExitStack() as holds:
        _, reused = _prove_reused_C_inodes(dataset, index, view, lookup, references, holds, lookup=lookup)
        if len(raw) == limit:
            # Pinning prevents the proven inode numbers from being recycled
            # again. Scan an unseen tail only when the first scan hit its cap.
            raw = scan([view], limit=limit, inode_matches=lambda key: key in lookup and key not in reused)
            references = raw
        references = _refresh_sdk_reference_roster(references, view, policy.scope(dataset), lookup, reused)
        lookup.check_generation()
        # An exhausted scan can hide a further live consumer, even if all
        # the reported descriptors closed while we were checking them.
        if len(raw) == limit and not references:
            return raw[:1]
        return references


def old_C_process_references(dataset, index):
    """Check all original payload inodes, including FDs opened before cutover."""
    from stockagent.data_sync.materialized_cache import process_references_many
    view = ensure_source_view(dataset)
    index = Path(index)
    if dataset == 'offline-workset-shioaji-sdk':
        return _sdk_C_process_references(dataset, index, view, process_references_many)
    preserved=('.download.lock',policy.MARKER)
    if dataset=='offline-workset-finlab-sdk':
        preserved+=policy.FINLAB_LOCAL_CONTROLS
    keys = _original_inode_keys(str(index), tuple(relocation.signature(index)), view.stat().st_dev,preserved)
    for _ in range(4):
        references=_refresh_C_fd_references(process_references_many([view],inode_keys=keys),view,keys)
        with ExitStack() as holds:
            probes,reused=_prove_reused_C_inodes(dataset,index,view,keys,references,holds)
            if not reused:return _refresh_C_fd_references(references,view,keys)
            if len(references)<20:
                def already_proved(ref):
                    if ref in probes:return probes[ref][0] in reused
                    match=re.fullmatch(r'pid=\d+:maps-inode:(\d+):(\d+)',ref)
                    # A live pin prevents numeric inode reuse underneath a
                    # mapping of the same dev/inode. Textual source mappings
                    # and every unproved key still reach the original gate.
                    return match is not None and tuple(map(int,match.groups())) in reused
                return _refresh_C_fd_references([ref for ref in references if not already_proved(ref)],view,keys)
        # A bounded scanner may have hidden a real 21st consumer. Repeat with
        # only the proven recycled keys removed; never return a truncated [].
        keys=keys.difference(reused)
    return _refresh_C_fd_references(references,view,keys)


def wait_for_old_C_consumers(dataset,index,*,guard=lambda:None):
    """Recheck short-lived references before unwinding a large retirement plan.

    Never disregard a positive reference. A bounded wait only lets the exact
    original scanner establish that it has disappeared or prove inode reuse.
    Continuous/unknown references still reach the original caller's blocker.
    """
    guard()
    references=old_C_process_references(dataset,index)
    if not references:return []
    deadline=time.monotonic()+2.0
    delay=0.05
    for _ in range(8):
        guard()
        remaining=deadline-time.monotonic()
        if remaining<=0:break
        time.sleep(min(delay,remaining))
        guard()
        references=old_C_process_references(dataset,index)
        if not references:return []
        delay=min(delay*2,0.5)
    return references


def _state_root(dataset):
    return Path(volume.configuration()['mount_point'])/'migration/archived-working-sets'/dataset


def _verified_seed(dataset, queue, status):
    value=status.get('verified_E_seed')
    if value is None:
        return None
    target=queue/'empty-destination'
    proof=queue/'source-index/copy-result.json'
    if (dataset not in policy.DIRECT_E_COPY|{'offline-workset-minute-parity'} or not isinstance(value,dict)
            or value.get('target')!=str(target) or target.is_symlink() or target.resolve(strict=True)!=target
            or target.stat().st_ino!=value.get('root_inode')
            or target.stat().st_dev!=queue.stat().st_dev
            or relocation.digest(proof,no_follow=True)!=value.get('copy_result_sha256')
            or value.get('source_index_sha256')!=status.get('index_sha256')):
        raise SnapshotError('working-set verified E seed differs; preserve C and E')
    record=_regular_json(proof)
    if (record.get('state')!='exact_destination_readback_verified'
            or record.get('all_source_sha256_and_destination_readback_verified') is not True
            or record.get('source_namespace_unchanged') is not True or record.get('source_files_deleted')!=0):
        raise SnapshotError('working-set E seed lacks exact original relocation proof')
    return target


@contextmanager
def _research_reader_lock(state, *, nonblocking=False):
    if state.resolve(strict=True) != state:
        raise SnapshotError('working-set reader state is redirected')
    path = state / 'reader-admission.lock'
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    with os.fdopen(descriptor, 'r+b') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or info.st_mode & 0o022):
            raise SnapshotError('working-set reader lock identity differs')
        fcntl.flock(stream, fcntl.LOCK_EX | (fcntl.LOCK_NB if nonblocking else 0))
        if not os.path.samestat(info, path.lstat()):
            raise SnapshotError('working-set reader lock inode changed')
        yield


def _futures_research_reader(dataset):
    return re.fullmatch(r'offline-workset-futures-[0-9a-f]{16}', dataset) is not None


def _idle_research_reader(dataset, target, workspace, *, detached=False, allow_idle_bind=False,
                          allow_systemd_setup_view=False):
    from stockagent.data_sync import materialized_cache, transport_namespace_handoff

    original, mounted = None, False
    if not detached:
        original = policy.scope(dataset)
        mount = _unit(original, 'mount')
        prepare = 'stockagent-working-set-reader-' + dataset + '.service'
        for unit in (mount, prepare):
            keys = ('ActiveState', 'Job', 'Where', 'ForceUnmount', 'LazyUnmount') if unit == mount else ('ActiveState', 'Job')
            observed = dict(line.split('=', 1) for line in _command(
                ['systemctl', 'show', unit, '-p', ','.join(keys)]).splitlines())
            if (allow_idle_bind and unit == mount and observed == {'ActiveState': 'active', 'Job': '',
                    'Where': str(original), 'ForceUnmount': 'no', 'LazyUnmount': 'no'}):
                mounted = True
            elif observed.get('ActiveState') != 'inactive' or observed.get('Job') != '':
                raise BlockingIOError('research reader is mounted or has a pending job')
    local = transport_namespace_handoff.mounts(Path('/proc/self/mountinfo').read_text())
    disk = [row for row in local if row['target'] == str(workspace)]
    if len(disk) != 1 or disk[0]['filesystem'] != 'ext4':
        raise SnapshotError('research workspace mount identity differs')
    fs_root = Path(disk[0]['root']) / target.relative_to(workspace)
    setup_path = Path('/run/systemd/mount-rootfs' + str(original)) if mounted and allow_systemd_setup_view else None
    def exact_bind(row):
        return (row['target'] == str(original) and row['root'] == str(fs_root)
                and row['filesystem'] == 'ext4' and row['source'] == disk[0]['source'])
    def exact_setup_view(row):
        return (setup_path is not None and row['target'] == str(setup_path)
                and row['root'] == str(fs_root) and row['source'] == disk[0]['source'])

    if mounted and (sum(exact_bind(row) for row in local) != 1 or
                    not any(row['target'] == str(original) and row['filesystem'] == 'autofs'
                            and row['source'] == 'systemd-1' for row in local)):
        raise SnapshotError('research bind is outside its original on-demand mount')
    for attempt in range(3):
        try:
            namespaces = transport_namespace_handoff.namespaces()
            break
        except BlockingIOError:
            if attempt == 2:
                raise
            time.sleep(0.1)
    for _, rows in namespaces.values():
        if any(Path(row['target']).is_relative_to(target) or
               (row['filesystem'] == 'ext4' and Path(row['root']).is_relative_to(fs_root)
                and not (mounted and exact_bind(row) or exact_setup_view(row)))
               for row in rows):
            raise BlockingIOError('research tree still has a mount reference')
    check = (target, original) if mounted else (target,)
    if setup_path is not None:
        check += (setup_path,)
    if materialized_cache.process_references_many(check):
        raise BlockingIOError('research tree still has a process reference')
    return mounted


def _research_retirement(state, binding, target):
    path = state / 'pressure-retirement.json'
    record = _regular_json(path) if os.path.lexists(path) else None
    if record is None:
        return path, None, None
    old = record.get('active', {})
    inode = old.get('E_root_inode')
    if (record.get('contract') != PRESSURE_CONTRACT
            or record.get('state') not in {'prepared', 'detached', 'retired'}
            or record.get('exact_D_and_E_checked') is not True
            or any(old.get(key) != binding.get(key) for key in ('dataset', 'snapshot_id', 'manifest_sha256'))
            or old.get('target') != str(target) or type(inode) is not int or inode <= 0):
        raise SnapshotError('research retirement journal differs from the fixed reader')
    return path, record, target.with_name(f'.{target.name}.retiring-{inode}')


def _finish_research_detach(state, path, record, target, tomb):
    """Finish a proved rename before permitting original-path demand restores."""
    from stockagent.data_sync import materialized_cache as cache

    active_path = state / 'active.json'
    if os.path.lexists(tomb):
        info = tomb.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_dev != state.stat().st_dev
                or info.st_ino != record['active']['E_root_inode']):
            raise SnapshotError('research retirement payload inode changed')
    elif record['state'] == 'prepared':
        return record
    if record['state'] == 'prepared':
        record = {**record, 'state': 'detached'}
        atomic_write_json(path, record, durable=True)
    if not os.path.lexists(target) and os.path.lexists(active_path):
        active = _regular_json(active_path)
        if active != record['active']:
            raise SnapshotError('detached research active reader differs from the journal')
        dataset, snapshot = active['dataset'], active['snapshot_id']
        root = target.parent.parent
        lease_path = cache._lease_path(root, dataset, snapshot)
        lease = _regular_json(lease_path)
        if (cache._validated_lease_identity(root, lease)[2] != target
                or lease.get('manifest_sha256') != active['manifest_sha256']):
            raise SnapshotError('detached research cache lease differs from the journal')
        if lease.get('state') == 'hot':
            if (root / 'current').resolve() != root / 'current':
                raise SnapshotError('detached research cache link directory is redirected')
            ns = time.time_ns()
            lease.update(state='cold-only', evicted_ns=ns, evicted_at=cache._utc_iso_from_ns(ns),
                         eviction_reason='verified-idle-research', removed_links=cache._unlink_registered_links(lease, target))
            atomic_write_json(lease_path, lease, durable=True)
        elif lease.get('state') != 'cold-only':
            raise SnapshotError('detached research cache lease is unrecognized')
        cache._ready_path(root, dataset, snapshot).unlink(missing_ok=True)
        active_path.unlink()
        _fsync_directory(state)
    return record


def _retire_idle_research(workspace, private, dataset, *, apply, guard, announce):
    from stockagent.data_sync import materialized_cache as cache, offline_candidate
    from stockagent.data_sync.build_restore_pressure import _D_generation, _payload_allocation

    state = _state_root(dataset)
    binding = _regular_json(state / 'reader.json')
    fixed = offline_candidate.require_reader(private, dataset, binding)
    snapshot = binding['snapshot_id']
    root = workspace / 'restore/offline-candidates'
    target = root / dataset / snapshot
    lease_path = cache._lease_path(root, dataset, snapshot)
    path, record, tomb = _research_retirement(state, binding, target)
    if apply and record and record['state'] != 'retired' and (os.path.lexists(tomb) or record['state'] == 'detached'):
        with _research_reader_lock(state, nonblocking=True), cache._exclusive_lock(cache._lock_path(root, dataset)):
            record = _finish_research_detach(state, path, record, target, tomb)
    else:
        active_path = state / 'active.json'
        if not os.path.lexists(active_path) or not os.path.lexists(target):
            return 'cold-only'
        active = _regular_json(active_path)
        lease = _regular_json(lease_path)
        if lease.get('state') != 'hot' or lease.get('expires_ns', 0) > time.time_ns():
            return 'lease-active'
        if (root.resolve(strict=True) != root or target.resolve(strict=True) != target
                or not target.is_dir() or target.stat().st_dev != state.stat().st_dev
                or target.stat().st_ino != active.get('E_root_inode') or active.get('target') != str(target)
                or active.get('contract') != policy.CONTRACT or lease.get('sync_root') != str(private)
                or set(lease.get('link_paths', [])) - {str(root / 'current' / dataset)}
                or any(active.get(key) != binding.get(key) for key in ('dataset', 'snapshot_id', 'manifest_sha256'))):
            raise SnapshotError('idle research cache identity differs')
        ready_path = cache._ready_path(root, dataset, snapshot)
        ready = _regular_json(ready_path)
        if (cache._validated_lease_identity(root, lease)[:3] != (dataset, snapshot, target)
                or lease.get('manifest_sha256') != binding['manifest_sha256']
                or ready.get('snapshot_id') != snapshot or ready.get('manifest_sha256') != binding['manifest_sha256']):
            raise SnapshotError('idle research cache lease or READY receipt differs')
        futures = _futures_research_reader(dataset)
        mounted = _idle_research_reader(dataset, target, workspace, allow_idle_bind=futures,
                                        allow_systemd_setup_view=futures)
        if apply and mounted:
            with _research_reader_lock(state, nonblocking=True), cache._exclusive_lock(cache._lock_path(root, dataset)):
                if (_regular_json(active_path) != active or _regular_json(lease_path) != lease
                        or _regular_json(state / 'reader.json') != binding
                        or snapshot in cache._pinned_snapshot_ids(root)):
                    raise BlockingIOError('research cache changed before idle unmount')
                if _idle_research_reader(dataset, target, workspace, allow_idle_bind=True,
                                         allow_systemd_setup_view=True):
                    guard()
                    mount = _unit(policy.scope(dataset), 'mount')
                    _command(['systemctl', '--job-mode=fail', 'stop', mount])
                # Surviving references cannot be resolved by more disk reads.
                _idle_research_reader(dataset, target, workspace)
        fingerprint = scan_tree(target)['stability_fingerprint_sha256']
        generation = {'contract': PRESSURE_CONTRACT+'.readback', 'manifest_sha256': fixed.manifest_sha256,
                      'D_generation': _D_generation(private, fixed), 'E_tree': fingerprint,
                      'target': str(target)}
        comparison = state/'pressure-readback.json'
        proof = _regular_json(comparison) if os.path.lexists(comparison) else {}
        if proof.get('generation') != generation or proof.get('exact_D_and_E_checked') is not True:
            started, last_update, last_stage = time.time(), 0., None

            def checking(event):
                nonlocal last_update, last_stage
                if event.get('stage') == 'reconstruct-original-pack-files':
                    # ZIP member checks are inside the same object readback.
                    # Keep its accepted-object counter continuous between packs.
                    event = {'stage': 'verify-cold-objects', 'completed_items': event.get('verified_objects'),
                             'total_items': event.get('total_objects'),
                             'completed_bytes': event.get('verified_object_bytes'),
                             'total_bytes': event.get('total_object_bytes')}
                now, stage = time.monotonic(), event.get('stage')
                if stage != last_stage or now - last_update >= 5:
                    announce('checking_research_copy', dataset,
                             {'check_started_at_epoch': started, 'progress': event})
                    last_update, last_stage = now, stage

            checking({'stage': 'checking_research_copy'})
            plan = cache.evict_materialized_snapshots(private, root, dataset=dataset, snapshot_id=snapshot,
                                                      dry_run=True, build_progress=checking)
            if plan['would_evict'] != 1:
                return str(plan['results'][0]['reason']).split(':', 1)[0] if plan['results'] else 'lease-unavailable'
            if (scan_tree(target)['stability_fingerprint_sha256'] != fingerprint
                    or _D_generation(private, fixed) != generation['D_generation']):
                raise BlockingIOError('research cache changed after exact comparison')
            if apply:
                # A temporary mount or a competing reader can prevent
                # retirement after a full readback. Reuse it on exact generations.
                atomic_write_json(comparison, {'generation': generation, 'exact_D_and_E_checked': True,
                                               'observed_at_epoch': time.time()}, durable=True)
        if not apply:
            return 'would-retire'
        with _research_reader_lock(state, nonblocking=True), cache._exclusive_lock(cache._lock_path(root, dataset)):
            allocation = _payload_allocation(target)
            if (_regular_json(active_path) != active or _regular_json(lease_path) != lease or _regular_json(ready_path) != ready
                    or _regular_json(state / 'reader.json') != binding or snapshot in cache._pinned_snapshot_ids(root)
                    or _D_generation(private, fixed) != generation['D_generation']
                    or scan_tree(target)['stability_fingerprint_sha256'] != fingerprint):
                raise BlockingIOError('research cache changed after exact comparison')
            _idle_research_reader(dataset, target, workspace)
            offline_candidate.require_reader(private, dataset, binding, resolved=fixed)
            guard()
            tomb = target.with_name(f'.{target.name}.retiring-{active["E_root_inode"]}')
            record = {'contract': PRESSURE_CONTRACT, 'state': 'prepared', 'active': active,
                      'exact_D_and_E_checked': True, 'reclaimed_single_link_bytes': allocation,
                      'observed_at_epoch': time.time()}
            atomic_write_json(path, record, durable=True)
            rename_without_overwrite(target, tomb)
            _fsync_directory(target.parent)
            record = _finish_research_detach(state, path, record, target, tomb)
    announce('retiring_research_copy', dataset)
    if os.path.lexists(tomb):
        _idle_research_reader(dataset, tomb, workspace, detached=True)
        guard()
        shutil.rmtree(tomb)
        _fsync_directory(tomb.parent)
    atomic_write_json(path, {**record, 'state': 'retired', 'observed_at_epoch': time.time()}, durable=True)
    return 'retired'


def _futures_pressure_candidates(workspace, shortfall, *, recently_blocked=(), foreign_binds=()):
    """Read enrolled, expired lease metadata only, ordered by available relief."""
    from stockagent.data_sync import materialized_cache as cache

    root = workspace/'restore/offline-candidates'
    state_root = workspace/'migration/archived-working-sets'
    now = time.time_ns()
    interrupted, expired = [], []
    for dataset in policy.enrollments():
        if not _futures_research_reader(dataset):
            continue
        state = state_root/dataset
        try:
            journal = state/'pressure-retirement.json'
            if journal.exists() and _regular_json(journal)['state'] != 'retired':
                interrupted.append(dataset)
                continue
            if shortfall <= 0:
                continue
            active = _regular_json(state/'active.json')
            snapshot = cache.validate_slug(active['snapshot_id'], 'snapshot_id')
            lease = _regular_json(cache._lease_path(root, dataset, snapshot))
            size = lease['source_logical_bytes']
            expires = lease['expires_ns']
            if (lease.get('state') == 'hot' and type(expires) is int and 0 < expires <= now
                    and type(size) is int and size > 0):
                # Choose the least bytes to verify that can meet the request.
                # If no single cache fills it, try the largest contribution first.
                expired.append((dataset in foreign_binds, dataset in recently_blocked,
                                not (state/'pressure-readback.json').is_file(), size < shortfall,
                                size if size >= shortfall else -size, dataset))
        except (OSError, ValueError, KeyError, SnapshotError):
            continue
    return sorted(interrupted), [row[-1] for row in sorted(expired)]


def _research_foreign_binds(workspace):
    """Find mounts outside the enrolled host binds that normal unmount can drain."""
    from stockagent.data_sync import transport_namespace_handoff as namespace

    own = os.readlink('/proc/self/ns/mnt')
    local = namespace.mounts(Path('/proc/self/mountinfo').read_text())
    disk = next(row for row in local if row['target'] == str(workspace) and row['filesystem'] == 'ext4')
    restore_root = Path(disk['root']) / 'restore/offline-candidates'
    originals = {row['source']: dataset for dataset, row in policy.enrollments().items()}
    normal_binds = set()
    for row in local:
        dataset = originals.get(row['target'])
        root = Path(row['root'])
        if (dataset and row['filesystem'] == 'ext4' and row['source'] == disk['source']
                and root.is_relative_to(restore_root / dataset)):
            normal_binds.add((row['target'], row['root']))
            normal_binds.add(('/run/systemd/mount-rootfs' + row['target'], row['root']))
    result = set()
    for identity, (_, rows) in namespace.namespaces().items():
        if identity == own:
            continue
        for row in rows:
            if row['filesystem'] != 'ext4' or row['source'] != disk['source']:
                continue
            if (row['target'], row['root']) in normal_binds:
                continue
            root = Path(row['root'])
            if root.is_relative_to(restore_root) and root != restore_root:
                result.add(root.relative_to(restore_root).parts[0])
    return result


def research_retry_hints(receipt, now):
    """Remember which candidates were blocked across consecutive pressure turns."""
    if receipt.get('contract') != PRESSURE_CONTRACT:
        return {}
    prior = receipt.get('recent_blockers')
    prior = prior if isinstance(prior, dict) else {}
    hints = {name: stamp for name, stamp in prior.items()
             if _futures_research_reader(name) and type(stamp) in (int, float) and 0 <= now - stamp <= 600}
    stamp = receipt.get('observed_at_epoch')
    results = receipt.get('results')
    if isinstance(results, dict) and type(stamp) in (int, float) and 0 <= now - stamp <= 600:
        for name, state in results.items():
            if not _futures_research_reader(name):
                continue
            if state in ('retired', 'cold-only', 'would-retire'):
                hints.pop(name, None)
            else:
                hints[name] = stamp
    return hints


def _pressure_attempts(expired, foreign_binds, limit=4):
    """Do not spend recovery slots on a mount known to be outside host control."""
    eligible, skipped = [], []
    for dataset in expired:
        if dataset in foreign_binds:
            skipped.append(dataset)
        elif len(eligible) < limit:
            eligible.append(dataset)
    return eligible, skipped


def _research_runway(config, workspace):
    """Measure both sides of the VHD. An existing reservation cannot be spent twice."""
    checked = volume.check(c=config, physical=True)
    if Path(checked['mount_point']) != workspace:
        raise SnapshotError('research pressure workspace changed')
    backing = checked['physical_free_bytes']
    reserved = volume.observed_reserved_growth(config)
    fs = os.statvfs(workspace)
    guest = fs.f_bavail * fs.f_frsize
    if any(type(n) is not int or n < 0 for n in (guest, backing, reserved)):
        raise SnapshotError('research pressure capacity is unknown')
    return {'guest_free_bytes': guest, 'backing_free_bytes': backing,
            'reserved_growth_bytes': reserved, 'available_bytes': max(0, min(guest, backing) - reserved)}


def reclaim_idle_research(*, apply, guard, progress, recently_blocked=()):
    """Use the existing pressure owner and wake original-path readers on demand."""
    from stockagent.data_sync import packed_archive_headroom, packed_object_placement
    from stockagent.data_sync.cold_primary import _check_d_primary_mount

    placement = packed_object_placement.load_policy()
    if placement is None or not packed_archive_headroom.single_cold_volume(placement):
        return {'state': 'not_enrolled'}
    config = volume.configuration()
    request = packed_archive_headroom.workspace_request(placement)
    if request is None and not config.get('reclaim_margin_bytes'):
        return {'state': 'not_enrolled'}
    workspace = Path(volume.check()['mount_point'])
    cold = Path(placement['cold_root'])
    if workspace != Path(placement['workspace_root']):
        raise SnapshotError('research pressure references another workspace')
    _check_d_primary_mount(cold)
    private = cold / '.local-state/private-history'
    next_batch = volume.background_write_reserve(config)
    target_bytes = next_batch + config.get('reclaim_margin_bytes', 0)
    def observe():
        try:
            return _research_runway(config, workspace)
        except (OSError, ValueError, KeyError, SnapshotError, subprocess.SubprocessError) as error:
            # Do not start new evictions using a stale sample. A published
            # detach journal still has its own mount and recovery fences.
            return {'available_bytes': None, 'capacity_error': type(error).__name__}

    capacity = observe()
    before = capacity['available_bytes']
    results = {}
    reclaimed = 0
    def report(state, dataset=None):
        return {'state': state, 'dataset': dataset, **capacity,
                'initial_available_bytes': before, 'target_bytes': target_bytes, 'results': dict(results)}

    deficit = 0 if before is None else (next_batch if before < next_batch else target_bytes) - before
    foreign_binds = set()
    if deficit > 0:
        try:
            foreign_binds = _research_foreign_binds(workspace)
        except (OSError, ValueError, SnapshotError, StopIteration):
            pass  # The original per-reader proof still fences each candidate.
    interrupted_futures, expired_futures = _futures_pressure_candidates(workspace, deficit,
        recently_blocked=recently_blocked, foreign_binds=foreign_binds)
    # A proven blocking foreign view is a scheduling hint only. Do not
    # consume bounded attempts resolving the same pinned D generations. A
    # new census each cycle lets them rejoin as soon as the view disappears.
    # Fully recheck eligible and interrupted transactions before any mutation.
    eligible, skipped = _pressure_attempts(expired_futures, foreign_binds)
    for dataset in (*PRESSURE_RESEARCH, *interrupted_futures, *eligible):
        if not _state_root(dataset).is_dir():
            continue
        journal = _state_root(dataset) / 'pressure-retirement.json'
        interrupted = journal.exists() and _regular_json(journal)['state'] != 'retired'
        # A VHD can retain physical allocations long after unlink. Never
        # keep evicting caches in this pass to chase the Windows counter.
        # A pending journal still takes precedence over a new selection.
        if not interrupted and (capacity['available_bytes'] is None or capacity['available_bytes'] >= target_bytes
                                or reclaimed >= deficit):
            continue
        try:
            guard()
            if not interrupted:
                capacity = observe()
                if capacity['available_bytes'] is None or capacity['available_bytes'] >= target_bytes:
                    continue
            results[dataset] = _retire_idle_research(workspace, private, dataset, apply=apply, guard=guard,
                announce=lambda state, subject, detail=None: progress({**report(state, subject), **(detail or {})}))
            if results[dataset] == 'retired':
                allocation = _regular_json(journal)['reclaimed_single_link_bytes']
                reclaimed += allocation
                capacity = observe()
                progress({**report('retired', dataset), 'released_allocation_bytes': allocation})
        except (OSError, SnapshotError, subprocess.SubprocessError) as error:
            results[dataset] = str(error) if isinstance(error, BlockingIOError) else type(error).__name__
    reached = capacity['available_bytes'] is not None and capacity['available_bytes'] >= target_bytes
    return {**report('target_met' if reached else 'deferred'),
            'reclaimed_single_link_bytes': reclaimed, 'known_foreign_mount_blockers': len(skipped)}


def prepare_reader(dataset, *, progress=None, guard=lambda:None):
    """Original systemd mount preparation; no provider request or C allocation."""
    volume.check()
    state = _state_root(dataset)
    lock = _research_reader_lock(state) if dataset in PRESSURE_RESEARCH or _futures_research_reader(dataset) else nullcontext()
    with lock:
        return _prepare_reader(dataset, state, progress=progress, guard=guard)


def _prepare_reader(dataset, state, *, progress, guard):
    from stockagent.data_sync import offline_candidate
    if not (state/'reader.json').exists() and (state/'writer-placement.json').exists():
        from stockagent.data_sync import shioaji_sdk_migration
        return shioaji_sdk_migration.prepared_placement(dataset,state)
    binding = _regular_json(state/'reader.json')
    private = Path('/srv/stockagent-packed/.local-state/private-history')
    offline_candidate.require_reader(private, dataset, binding)
    if binding.get('representation')=='compressed-minute-cache-v1':
        from stockagent.data_sync import minute_cache_archive
        return minute_cache_archive.prepare_reader(dataset,binding,state,
            guard=guard,progress=progress or (lambda _event:None))
    active = state/'active.json'
    if (dataset in PRESSURE_RESEARCH or _futures_research_reader(dataset)) and (state / 'pressure-retirement.json').exists():
        from stockagent.data_sync import materialized_cache as cache
        root = Path(volume.configuration()['mount_point']) / 'restore/offline-candidates'
        target = root / dataset / binding['snapshot_id']
        path, record, tomb = _research_retirement(state, binding, target)
        if record and not os.path.lexists(target):
            with cache._exclusive_lock(cache._lock_path(root, dataset)):
                _finish_research_detach(state, path, record, target, tomb)
    if active.exists():
        value = _regular_json(active)
        target = Path(value['target'])
        queue=Path(volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'/dataset
        status=_regular_json(queue/'status.json')
        seeded=_verified_seed(dataset,queue,status) if status.get('verified_E_seed') else None
        expected = seeded or Path(volume.configuration()['mount_point'])/'restore/offline-candidates'/dataset/binding['snapshot_id']
        if (value.get('contract') != policy.CONTRACT or value.get('dataset') != dataset
                or target != expected or value.get('manifest_sha256') != binding['manifest_sha256']
                or target.is_symlink() or target.resolve(strict=True) != target
                or target.stat().st_ino != value.get('E_root_inode')
                or target.stat().st_dev != state.stat().st_dev):
            raise SnapshotError('working-set active E copy differs; preserve its uncommitted writes')
        return value
    queue=Path(volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'/dataset
    status=_regular_json(queue/'status.json')
    seeded=_verified_seed(dataset,queue,status)
    if seeded is not None:
        # The original relocation owner already verified every source SHA,
        # independent E readback, namespace, portable metadata and fs barrier.
        # Reuse that same source index for D packing and the E reader. Do not
        # decode the just-published HDD archive into a second identical tree.
        value={'contract':policy.CONTRACT,'dataset':dataset,'manifest_sha256':binding['manifest_sha256'],
               'snapshot_id':binding['snapshot_id'],'target':str(seeded),'E_root_inode':seeded.stat().st_ino,
               'mode':'mutable_E_working_copy','new_E_writes_accepted_by_D':False,
               'initial_preparation':'verified_original_C_to_E_copy','original_file_clocks_restored':True,
               'source_index_sha256':status['index_sha256'],'observed_at_epoch':time.time()}
        atomic_write_json(active,value,durable=True)
        return value
    config = volume.configuration()
    # A metadata probe can also wake autofs. A cold research extraction shares
    # E with the already queued catalog write and must leave its measured room.
    minimum = (volume.background_write_reserve(config)
               if dataset in PRESSURE_RESEARCH or _futures_research_reader(dataset) else 0)
    result = offline_candidate.restore(private, Path(config['mount_point']), dataset, binding,
                                       minimum_free_bytes=minimum,
                                       prune_interrupted=True,
                                       **({'progress':progress} if progress is not None else {}))
    target = Path(result['target'])
    index=queue/'source-index/files.sqlite'
    if relocation.digest(index,no_follow=True)!=status.get('index_sha256'):
        raise SnapshotError('working-set original file clocks lack their fixed source index')
    intent=_regular_json(queue/'source-index/intent.json')
    root_signature=intent.get('source_root_signature')
    if (not isinstance(root_signature,list) or len(root_signature)!=9
            or root_signature[:2]!=status.get('source_root') or not stat.S_ISDIR(root_signature[2])):
        raise SnapshotError('working-set original root metadata differs from its fixed index')
    # SDK cache freshness may use filesystem mtime. A newly extracted old
    # Feather must not appear newly published. Original data bytes stay as
    # reconstructed; only the exact captured local clocks are restored.
    with sqlite3.connect(f'file:{index}?mode=ro',uri=True) as db:
        total=db.execute('SELECT count(*) FROM files').fetchone()[0]
        done=0;reported=0.0
        for name,kind,encoded in db.execute('SELECT path,kind,sig FROM files ORDER BY length(path) DESC,path'):
            relative=Path(name)
            if relative.is_absolute() or '..' in relative.parts:
                raise SnapshotError('working-set clock path leaves its root')
            path=target/relative;recorded=json.loads(encoded)
            if path.is_symlink() or kind not in {'file','directory'}:
                raise SnapshotError('working-set clock source contains an unsupported member')
            os.utime(path,ns=(recorded[4],recorded[4]),follow_symlinks=False)
            done+=1
            if progress is not None and (done==total or time.monotonic()-reported>=1):
                progress({'stage':'restore-original-file-clocks','completed_items':done,'total_items':total})
                reported=time.monotonic()
    os.chown(target,root_signature[6],root_signature[7])
    os.chmod(target,stat.S_IMODE(root_signature[2]))
    os.utime(target,ns=(root_signature[4],root_signature[4]),follow_symlinks=False)
    value = {'contract': policy.CONTRACT, 'dataset': dataset, 'manifest_sha256': binding['manifest_sha256'],
             'snapshot_id': binding['snapshot_id'], 'target': str(target), 'E_root_inode': target.stat().st_ino,
             'mode': 'mutable_E_working_copy', 'new_E_writes_accepted_by_D': False,
             'original_file_clocks_restored':True,'source_index_sha256':status['index_sha256'],
             'observed_at_epoch': time.time()}
    atomic_write_json(active, value, durable=True)
    return value


def _install_units(units):
    installed = []
    for name, text in units.items():
        path = Path('/etc/systemd/system')/name
        if path.is_symlink():
            raise SnapshotError('working-set reader unit is redirected')
        replace_own_previous = False
        if path.exists() and path.read_text() != text:
            previous=path.read_text()
            # This is the one generated early mount revision that inherited
            # local-fs.target ordering. Only this exact text delta is adopted;
            # unrelated installed unit content still fails closed.
            if 'DefaultDependencies=no\n' not in text or previous != text.replace('DefaultDependencies=no\n','',1):
                raise SnapshotError('working-set reader unit is occupied by another version')
            history=policy.CONTROL/'unit-history';history.mkdir(mode=0o700,parents=True,exist_ok=True)
            atomic_write_json(history/(hashlib.sha256(previous.encode()).hexdigest()+'.json'),
                              {'name':name,'previous_source':previous,'adopted_source_sha256':hashlib.sha256(text.encode()).hexdigest()},durable=True)
            replace_own_previous=True
        if not path.exists() or replace_own_previous:
            temporary = path.with_name(path.name+'.stockagent-partial')
            temporary.write_text(text);os.chmod(temporary, 0o644);os.replace(temporary, path)
        installed.append(path)
    _command(['systemd-analyze', 'verify', *installed])
    _command(['systemctl', 'daemon-reload'])


def _install_readers(dataset, target):
    """Persist dependency order: retain C first, then demand-load the E view."""
    source, view = policy.scope(dataset), policy.source_view(dataset)
    retained = _unit(policy.C_ROOT_VIEW, 'mount')
    mounted, demand = _unit(source, 'mount'), _unit(source, 'automount')
    prepare = 'stockagent-working-set-reader-'+dataset+'.service'
    root = policy.ROOT
    mount_options='rbind' if dataset=='offline-workset-minute-parity' else 'bind'
    units = {
        prepare: f'[Unit]\nDescription=Prepare E working reader for {dataset}\nRequires=stockagent-e-workspace-mount.service\nAfter=stockagent-e-workspace-mount.service\n\n[Service]\nType=oneshot\nWorkingDirectory={root}\nExecStart=/bin/bash -c \'source scripts/runtime_env.sh; run_fintech_python scripts/prepare_archived_working_set.py {dataset}\'\nTimeoutStartSec=infinity\n',
        mounted: f'[Unit]\nDescription=E working-set reader for {dataset}\nDefaultDependencies=no\nRequires={retained} {prepare}\nAfter={retained} {prepare}\n\n[Mount]\nWhat={target}\nWhere={source}\nType=none\nOptions={mount_options}\nTimeoutSec=60\n',
        demand: f'[Unit]\nDescription=On-demand archived working set {dataset}\nRequires={retained}\nAfter={retained}\n\n[Automount]\nWhere={source}\nTimeoutIdleSec=3600\n\n[Install]\nWantedBy=multi-user.target\n',
    }
    _install_units(units)
    # The retained view already exists. Starting its generated unit adopts
    # that identical mount rather than creating another copy or moving C.
    _command(['systemctl', 'start', retained])
    _command(['systemctl', 'enable', '--now', demand])
    _command(['systemctl', 'start', mounted])
    return {'retained_view_unit': retained, 'mount_unit': mounted, 'automount_unit': demand,
            'prepare_unit': prepare}


def _process_generation(pid):
    return (Path('/proc')/str(pid)/'stat').read_text().split(') ', 1)[1].split()[19]


def _reader_namespace_candidate(process):
    """Code/SDK and interactive launchers; never unrelated OS sandboxes."""
    try:
        comm = (process/'comm').read_text().strip()
        # Windows PE helpers use the host's Windows/UNC filesystem view, not
        # a POSIX SDK working directory. Their transient WSL exec roots can
        # report ELOOP; do not attempt Linux mount transport into them.
        if comm.endswith('.exe'):
            return False
        # Linux comm is truncated at 15 bytes. A long Windows executable
        # therefore need not end in .exe there; inspect its full exec identity.
        try:
            if os.readlink(process/'exe').lower().endswith('.exe'):
                return False
        except (PermissionError,FileNotFoundError):
            pass  # A protected Linux reader remains subject to the usual gates.
        group = (process/'cgroup').read_text()
        if 'stockagent-' in group or comm.startswith(('python', 'codex', 'node')) or comm in {'bash', 'zsh', 'fish'}:
            return True
        cwd = Path(os.readlink(process/'cwd'))
        return cwd == policy.ROOT or policy.ROOT in cwd.parents
    except (FileNotFoundError, ProcessLookupError):
        return False


def _mount_reader_namespace(process, source, target, expected, flags, *,
                            original_identity=None, automount_device=None):
    from stockagent.data_sync.transport_namespace_handoff import prepared_tree
    namespace = os.open(process/'ns/mnt', os.O_RDONLY | os.O_CLOEXEC)
    root = os.open(process/'root',os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    proc = os.open('/proc',os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        dataset=next((k for k in policy.enrollments() if policy.scope(k)==source),'namespace-probe')
        original=(policy.C_ROOT_VIEW/source.relative_to(policy.C_REFERENCE_ROOT)).stat()
        recursive=source==policy.SCOPES.get('offline-workset-minute-parity')
        with prepared_tree(target,['rw','relatime'],**({'recursive':True} if recursive else {})) as tree:
            info=os.fstat(tree)
            if (info.st_dev,info.st_ino)!=expected:
                raise SnapshotError('working-set prepared E generation changed')
            request={'dataset':dataset,'source':str(source),'namespace_fd':namespace,'namespace_root_fd':root,
                     'namespace_inode':os.fstat(namespace).st_ino,'proc_fd':proc,'tree_fd':tree,
                     'destination_identity':list(expected),
                     'original_identity':list(original_identity or (original.st_dev,original.st_ino)),
                     'allowed_automount_device':automount_device}
            if recursive:
                request['children']={path.name:[path.stat().st_dev,path.stat().st_ino] for path in target.iterdir()}
            result=subprocess.run([sys.executable,'-S','-c',
                'import scripts.archived_working_set_namespace as h;h.main()'],cwd=policy.ROOT,
                input=json.dumps(request),text=True,capture_output=True,timeout=30,
                pass_fds=(namespace,root,proc,tree))
            if result.returncode or json.loads(result.stdout).get('verified') is not True:
                raise SnapshotError('working-set reader namespace mount failed; C retained: '+result.stderr[-800:])
    finally:
        os.close(proc);os.close(root);os.close(namespace)


def _namespace_source_flags(native, source, mountinfo, automount_device=None):
    """Read an inherited systemd autofs mount without activating it.

    statvfs can recurse into a stale private automount and raise ELOOP. Its
    exact kernel mount record already declares the flags that must survive
    replacement. Other mounts keep their ordinary statvfs verification.
    """
    if automount_device is None:
        return os.statvfs(native).f_flag
    try:
        return policy.automount_flags(source,mountinfo,automount_device)
    except ValueError as error:
        raise SnapshotError(str(error)) from error


def _handoff_namespace_path(source, target, original_identity):
    """Existing private namespaces do not inherit a new host bind mount.

    Mount only this already pinned/prepared source path. Hidden paths remain
    hidden, original read-only flags remain read-only, and inode-generation
    mismatches retain C instead of changing another namespace's private data.
    """
    expected = target.stat()
    expected = expected.st_dev, expected.st_ino
    seen, observations = set(), []
    own_namespace = os.readlink('/proc/self/ns/mnt')
    automount_device=policy.automount_device(source,Path('/proc/self/mountinfo').read_text())
    children=({path.name:(path.stat().st_dev,path.stat().st_ino) for path in target.iterdir()}
              if source==policy.SCOPES.get('offline-workset-minute-parity') else {})
    for process in sorted(Path('/proc').iterdir(), key=lambda p: int(p.name) if p.name.isdigit() else -1):
        if not process.name.isdigit():
            continue
        try:
            try:
                namespace = os.readlink(process/'ns/mnt')
            except PermissionError:
                if not _reader_namespace_candidate(process):continue
                raise
            if namespace in seen:
                continue
            if not _reader_namespace_candidate(process):
                continue
            generation = _process_generation(process.name)
            native = process/'root'/source.relative_to('/')
            try:
                info = native.stat()
            except FileNotFoundError:
                # A private service root that does not expose this source is
                # not permission to mount it into that root.
                seen.add(namespace)
                continue
            except OSError as error:
                import errno
                if error.errno!=errno.ELOOP:
                    raise
                if not process.exists() or _process_generation(process.name)!=generation:
                    continue
                raise BlockingIOError('live reader root temporarily unavailable; source retained for next owner cycle') from error
            actual = info.st_dev, info.st_ino
            if actual == expected:
                if any((item.stat().st_dev,item.stat().st_ino)!=identity
                       for name,identity in children.items() for item in [native/name]):
                    raise BlockingIOError('minute reader recursive child handoff incomplete; C retained')
                seen.add(namespace)
                observations.append({'namespace':namespace,'pid':int(process.name),'state':'already_E'})
                continue
            namespace_mounts=(process/'mountinfo').read_text()
            own_automount=(automount_device is not None and info.st_dev==automount_device
                and policy.automount_device(source,namespace_mounts)==automount_device)
            if actual != original_identity and not own_automount:
                state=_state_root(next(k for k in policy.enrollments() if policy.scope(k)==source))
                atomic_write_json(state/'namespace-blocker.json',{'contract':policy.CONTRACT,
                    'pid':int(process.name),'namespace':namespace,'actual_identity':list(actual),
                    'original_C_identity':list(original_identity),'expected_E_identity':list(expected),
                    'observed_at_epoch':time.time(),'C_source_retained':True},durable=True)
                raise SnapshotError('working-set reader namespace contains another source generation')
            original_flags = _namespace_source_flags(native,source,namespace_mounts,
                automount_device if own_automount else None)
            readonly = bool(original_flags & os.ST_RDONLY)
            if namespace == own_namespace:
                raise SnapshotError('working-set host reader is not the prepared E mount')
            if _process_generation(process.name) != generation:
                continue
            # An existing sandbox may not expose the host E pathname. Pass
            # this verified directory FD; never create an E-looking C path
            # or broaden another namespace's accessible parent directories.
            mask = sum(getattr(os,key,0) for key in
                       ('ST_RDONLY','ST_NOSUID','ST_NODEV','ST_NOEXEC','ST_NOATIME','ST_NODIRATIME'))
            flags = original_flags & mask
            if original_flags & getattr(os,'ST_RELATIME',0):
                flags |= 1 << 21
            _mount_reader_namespace(process, source, target, expected, flags,
                **({'original_identity':actual,'automount_device':automount_device} if own_automount else {}))
            if _process_generation(process.name) != generation:
                continue
            info = native.stat()
            if ((info.st_dev, info.st_ino) != expected
                    or bool(os.statvfs(native).f_flag & os.ST_RDONLY) != readonly):
                raise SnapshotError('working-set namespace readback or original read-only policy differs')
            observations.append({'namespace':namespace,'pid':int(process.name),'state':'handed_off','readonly_preserved':readonly})
            seen.add(namespace)
        except (FileNotFoundError, ProcessLookupError):
            continue  # A namespace that actually exited cannot retain a reader.
    return observations


def handoff_reader(dataset, binding, *, guard=lambda: None, progress=None):
    """Expose prepared E bytes at the original pathname before C retirement."""
    ensure_source_view(dataset)
    state = _state_root(dataset);state.mkdir(mode=0o700, parents=True, exist_ok=True)
    reader = state/'reader.json'
    if reader.exists() and _regular_json(reader) != binding:
        raise SnapshotError('working-set reader binding changed')
    if not reader.exists():
        atomic_write_json(reader, binding, durable=True)
    active = prepare_reader(dataset, progress=progress,guard=guard)
    guard()
    units = _install_readers(dataset, Path(active['target']))
    source, target = policy.scope(dataset), Path(active['target'])
    if not provider_workspace.exact_mount(source, target):
        raise SnapshotError('working-set original pathname is not the E reader')
    view = policy.source_view(dataset)
    original = view.stat()
    namespaces = _handoff_namespace_path(source, target, (original.st_dev, original.st_ino))
    result = {'contract': policy.CONTRACT, 'dataset': dataset, 'state': 'original_path_reads_E',
              'original_source': str(source), 'retained_C_view': str(policy.source_view(dataset)),
              'target': str(target), 'manifest_sha256': binding['manifest_sha256'],
              'observed_at_epoch': time.time(), 'units': units, 'new_E_writes_accepted_by_D': False}
    result['reader_namespaces'] = namespaces
    atomic_write_json(state/'handoff.json', result, durable=True)
    return result


def require_handoff(dataset, binding, *, resolved=None, writer_target=None):
    from stockagent.data_sync import offline_candidate
    offline_candidate.require_reader(Path('/srv/stockagent-packed/.local-state/private-history'), dataset, binding,
        **({'resolved':resolved} if resolved is not None else {}))
    value = _regular_json(_state_root(dataset)/'handoff.json')
    if (value.get('contract') != policy.CONTRACT or value.get('dataset') != dataset
            or value.get('manifest_sha256') != binding['manifest_sha256']
            or (writer_target is not None and value.get('target') != writer_target)
            or not provider_workspace.exact_mount(policy.scope(dataset), Path(value['target']))):
        raise SnapshotError('working-set original reader handoff differs')
    # A new private namespace may have appeared since publication. Never
    # unlink C merely because the host and an older process list were ready.
    view = ensure_source_view(dataset)
    original = view.stat()
    _handoff_namespace_path(policy.scope(dataset), Path(value['target']), (original.st_dev, original.st_ino))
    return value


def external_hardlink_scope(source,index,dataset,original_inode):
    """Only a fixed, handed-off original C view can unlink shared old names."""
    try:
        if dataset not in policy.enrollments() or source != policy.source_view(dataset):
            return False
        row=policy.enrollments()[dataset]
        queue=Path(volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'/dataset
        status=_regular_json(queue/'status.json')
        if (index != queue/'source-index/files.sqlite' or original_inode != row['root_inode']
                or status.get('D_archive_committed') is not True or not status.get('working_set_handoff')):
            return False
        require_handoff(dataset,status['reader_handoff'])
        return True
    except (OSError,ValueError,KeyError,SnapshotError):
        return False
