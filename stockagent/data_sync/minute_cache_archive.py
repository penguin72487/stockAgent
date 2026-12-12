"""Bounded, hardlink-coherent minute cache images in the original private D lake.

This representation is deliberately restricted to the enrolled derived minute
cache. SDK databases retain their existing mutable E readers. Each batch is a
canonical pinned packed snapshot containing a SquashFS image; no raw E mirror
is created. The original source index and all original nanosecond clocks are
retained. An indexed metacopy overlay accepts future writes on E.
"""
from __future__ import annotations

from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import time

from stockagent.data_sync import (packed_snapshots as p, working_set_policy as policy,
    workspace_relocation as relocation, workspace_volume as volume)
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

CONTRACT = 'stockagent.minute_compressed_working_set.v1'
DATASET = 'offline-workset-minute-parity'
BATCH_BYTES = 16*1024**3
SCRATCH_BYTES = 512*1024**2
PRESERVED = ['.download.lock', policy.MARKER]
PRIVATE = Path('/srv/stockagent-packed/.local-state/private-history')


def _json(path):
    if path.is_symlink() or not stat.S_ISREG(path.stat().st_mode) or path.stat().st_size > 4*1024**2:
        raise SnapshotError('compressed minute control is redirected or oversized')
    return json.loads(path.read_bytes())


def _directory(path):
    path.mkdir(mode=0o700,parents=True,exist_ok=True)
    if path.is_symlink() or path.resolve(strict=True)!=path:
        raise SnapshotError('minute working directory is redirected')
    return path


def plan(index: Path, *, maximum_bytes=BATCH_BYTES) -> dict:
    """Union top-level names connected by an original hardlink, then bin whole groups.

    No original link group crosses a batch. Equal independent files are left
    independent; SquashFS may deduplicate their encoded data without joining
    their writable identities. Counts distinguish names from physical content.
    """
    parents, sizes, inode_groups, logical, files = {}, {}, {}, 0, 0
    def find(name):
        while parents[name] != name:
            parents[name] = parents[parents[name]]
            name = parents[name]
        return name
    with closing(sqlite3.connect(f'file:{index}?mode=ro', uri=True)) as db:
        for name, kind, encoded, size in db.execute('SELECT path,kind,sig,bytes FROM files ORDER BY path'):
            if p._safe_relative_path(name,'minute source member').as_posix()!=name:
                raise SnapshotError('minute source member leaves its indexed dataset')
            top = Path(name).parts[0]
            parents.setdefault(top, top)
            sizes.setdefault(top, 0)
            if kind != 'file':
                continue
            sig = json.loads(encoded)
            if not stat.S_ISREG(sig[2]) or sig[3] != size:
                raise SnapshotError('minute batch contains an unsupported source')
            files += 1; logical += size
            key = sig[0], sig[1]
            prior = inode_groups.get(key)
            if prior is None:
                inode_groups[key] = [top, size, 1, sig[8]]
                sizes[top] += size
            else:
                if prior[1] != size or prior[3] != sig[8]:
                    raise SnapshotError('minute hardlink identity changed')
                parents[find(top)] = find(prior[0]); prior[2] += 1
    if any(row[2] != row[3] for row in inode_groups.values()):
        raise SnapshotError('minute batch has unaccounted external hardlinks')
    components = {}
    for name in parents:
        components.setdefault(find(name), []).append(name)
    groups = [(sorted(names), sum(sizes[name] for name in names)) for names in components.values()]
    # Small first gives a complete native handoff/progress sample promptly.
    groups.sort(key=lambda item:(item[1], item[0]))
    batches, current, current_bytes = [], [], 0
    for names, size in groups:
        if size > maximum_bytes:
            raise SnapshotError('one minute hardlink component exceeds the bounded image budget')
        if current and current_bytes + size > maximum_bytes:
            batches.append({'names':sorted(current), 'unique_bytes':current_bytes})
            current, current_bytes = [], 0
        current.extend(names); current_bytes += size
    if current:
        batches.append({'names':sorted(current), 'unique_bytes':current_bytes})
    unique = sum(row[1] for row in inode_groups.values())
    return {'contract':CONTRACT, 'batches':batches, 'files':files, 'logical_bytes':logical,
            'unique_bytes':unique, 'hardlink_aliases':files-len(inode_groups),
            'maximum_image_growth_bytes':max((row['unique_bytes'] for row in batches), default=0)+SCRATCH_BYTES,
            'raw_E_mirror_required_bytes':0}


def _run(argv, *, guard=lambda:None, progress=None, log=None):
    """Cancellation joins mksquashfs before the original queue lock is released."""
    guard()
    with (open(log, 'ab') if log is not None else open(os.devnull, 'wb')) as output:
        child = subprocess.Popen([str(x) for x in argv], stdout=output, stderr=subprocess.STDOUT)
        try:
            while child.poll() is None:
                guard()
                if progress:
                    progress()
                time.sleep(0.25)
            if child.returncode:
                raise SnapshotError(f'compressed minute command failed ({child.returncode}): {argv[0]}')
        except BaseException:
            if child.poll() is None:
                child.terminate()
                try: child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill(); child.wait()
            raise
    guard()


def _snapshot_file(private, fixed, name):
    matches = [row for row in p._iter_inventory(private, fixed.manifest) if row['path']==name]
    if len(matches)!=1 or matches[0].get('storage',{}).get('kind')!='blob':
        raise SnapshotError('minute container member is not its canonical whole blob')
    row=matches[0]; digest=row['storage']['object_sha256']
    obj=next((obj for obj in fixed.manifest['archive']['objects'] if obj['sha256']==digest), None)
    if obj is None or row['sha256']!=digest:
        raise SnapshotError('minute container blob identity differs')
    path=p._path_under(private,obj['relpath'],'minute container blob')
    if path.is_symlink() or not path.is_file() or path.stat().st_size!=row['size']:
        raise SnapshotError('minute container blob is unavailable')
    if row['size']<=32*1024**2 and relocation.digest(path,no_follow=True)!=digest:
        raise SnapshotError('minute container metadata SHA differs')
    return path


def _publish(private, bundle, dataset, metadata, *, guard, progress):
    from stockagent.data_sync import offline_candidate
    result=p.publish_packed_snapshot(private,dataset,bundle,loose_file_threshold_bytes=1,
        large_file_layout=p.WHOLE_LARGE_FILE_LAYOUT,metadata=metadata,
        source_guard=guard,publication_lock_nonblocking=True,
        progress=lambda event:progress({**event,'upstream_stage':event.get('stage'),
                                        'stage':'publishing_minute_image'}))
    fixed=p.resolve_latest_packed(private,dataset)
    if result.manifest_sha256!=fixed.manifest_sha256:
        raise SnapshotError('minute container publication result differs')
    with p._try_publication_lock(private/'.local-state/locks/publish-retention-global.lock',shared=True), \
            p._try_publication_lock(private/'.local-state/locks'/f'publish-{dataset}.lock'):
        return offline_candidate.bind_reader(private,dataset,fixed.manifest_sha256,bundle)


def _batch_fixed(private, binding):
    from stockagent.data_sync import offline_candidate
    offline_candidate.require_reader(private,binding['dataset'],binding)
    return p.resolve_packed_pin(private,Path(binding['pin_path']),expected_dataset=binding['dataset'])


def _mounted(path):
    return any(line.split()[4] == str(path) for line in Path('/proc/self/mountinfo').read_text().splitlines())


_MEDIA_PROOFS=Path('/run/stockagent/fixed-minute-image-proofs')

def _verified_image_signature(image, original, *, guard=lambda:None):
    """A remounted medium is not corruption, but its former inode receipt alone is insufficient."""
    current=relocation.signature(image)
    if current==original:return current
    sha=image.stem
    if (not isinstance(original,list) or len(original)!=9 or current[0]==original[0]
            or any(current[i]!=original[i] for i in (1,2,3,4,6,7,8))
            or not stat.S_ISREG(current[2]) or current[8]!=1 or image.resolve(strict=True)!=image
            or re.fullmatch('[0-9a-f]{64}',sha) is None):
        raise SnapshotError('minute fixed image identity changed beyond a device remount')
    directory=_directory(_MEDIA_PROOFS)
    if directory.stat().st_uid!=os.geteuid() or directory.stat().st_mode&0o077:
        raise SnapshotError('untrusted minute image verification directory')
    proof={'contract':CONTRACT+'.full_content_on_remount_v1','boot':Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
           'path':str(image),'original_signature':original,'physical_signature':current,'sha256':sha}
    key=hashlib.sha256(json.dumps(proof,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    receipt=directory/(key+'.json')
    fd=os.open(directory/(key+'.lock'),os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,'r+b') as owner:
        fcntl.flock(owner,fcntl.LOCK_EX)
        if relocation.signature(image)!=current:raise SnapshotError('minute image changed before verification')
        if receipt.exists():
            if _json(receipt)!=proof or relocation.signature(image)!=current:
                raise SnapshotError('fixed minute image readback receipt differs')
            return current
        # A single original immutable blob is hashed, never a whole E copy.
        guard()
        observed=relocation.digest(image,no_follow=True)
        guard()
        if observed!=sha or relocation.signature(image)!=current:
            raise SnapshotError('fixed minute image content or generation differs on remount')
        atomic_write_json(receipt,proof,durable=True)
        return current


def _cached_image(image,lower):
    """Accept only a generation-bound, full-SHA copy on the enrolled E volume."""
    journal=lower.parent/'ssd-cache.json'
    if not journal.exists():return image
    row=_json(journal);cached=lower.parent/'ssd'/image.name
    current=volume.check()
    if (row.get('contract')!=CONTRACT+'.SSD_image' or row.get('source')!=str(image)
            or row.get('target')!=str(cached) or cached.is_symlink()
            or cached.parent.resolve(strict=True)!=cached.parent
            or row.get('target_signature')!=relocation.signature(cached)
            or row.get('filesystem_uuid')!=current.get('filesystem_uuid')
            or row.get('sha256')!=image.stem or cached.stat().st_nlink!=1):
        raise SnapshotError('minute SSD image proof changed; retain C and E')
    _verified_image_signature(image,row.get('source_signature'))
    return cached


def _mount_lower(image, target):
    _directory(target)
    cached=_cached_image(image,target)
    if _mounted(target):
        # Loop backing identity, not just the existence of an arbitrary mount.
        observed=subprocess.run(['findmnt','-n','-o','FSTYPE,SOURCE','-M',str(target)],
                                check=True,capture_output=True,text=True).stdout.split()
        if len(observed)!=2 or observed[0]!='squashfs':
            raise SnapshotError('minute lower mount is occupied')
        record=json.loads(subprocess.run(['losetup','--json','--list',observed[1]],check=True,
                                         capture_output=True,text=True).stdout)['loopdevices'][0]
        if Path(record['back-file']) not in {image,cached} or not record.get('ro'):
            raise SnapshotError('minute loop is not the fixed read-only D blob')
        return
    _run(['mount','-t','squashfs','-o','loop,ro',cached,target])


def cache_images(binding,state,*,remaining_only=False,guard=lambda:None):
    """Populate compressed SSD working copies without restarting active readers.

    D remains authoritative. Only an identical full-SHA image may replace a
    read-only loop backing FD; the loop device, inode and open readers survive.
    No overlay upper/work tree or original C source is modified.
    """
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    from stockagent.data_sync import offline_candidate
    configuration=volume.configuration();native=volume.check(physical=True,c=configuration)
    offline_candidate.require_reader(PRIVATE,DATASET,binding)
    fixed=_batch_fixed(PRIVATE,binding)
    catalog=_json(_snapshot_file(PRIVATE,fixed,'catalog.json'))
    if catalog.get('contract')!=CONTRACT or catalog.get('dataset')!=DATASET:
        raise SnapshotError('SSD cache requires the exact minute catalog')
    root=_directory(state/'compressed');status_path=state/'ssd-cache-status.json'
    lock=state/'ssd-cache-owner.lock'
    with lock.open('a+b') as owner:
        fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB)
        remaining=None
        if remaining_only:
            local=root/'original-files.sqlite'
            if relocation.digest(local,no_follow=True)!=catalog['source_index_sha256']:
                raise SnapshotError('SSD remaining-work index differs')
            queue=Path(configuration['mount_point'])/'migration/offline-replay-pairs-v1'/DATASET
            active=_json(queue/'status.json');event=active.get('progress',{})
            if (active.get('D_manifest_sha256')!=binding['manifest_sha256']
                    or event.get('stage')!='verifying_minute_compressed_reader'
                    or type(event.get('files_completed')) is not int
                    or not 0<=event['files_completed']<=catalog['plan']['files']):
                raise SnapshotError('SSD remaining-work hint is not the active verifier')
            with closing(sqlite3.connect(local.as_uri()+'?mode=ro',uri=True)) as db:
                remaining={Path(row[0]).parts[0] for row in db.execute(
                    "SELECT path FROM files WHERE kind='file' ORDER BY path LIMIT -1 OFFSET ?",
                    (event['files_completed'],))}
        selected=[]
        for n,batch in enumerate(catalog['batches']):
            if remaining is not None and not remaining.intersection(batch['names']):continue
            image=_snapshot_file(PRIVATE,_batch_fixed(PRIVATE,batch['reader']),'image.sqfs')
            _verified_image_signature(image,batch['D_signature'],guard=guard)
            layer=_directory(root/'layers'/str(n));selected.append((image,layer,batch))
        total=sum(image.stat().st_size for image,_layer,_batch in selected)
        budget=sum(image.stat().st_size for image,layer,_batch in selected
                   if not (layer/'ssd-cache.json').exists())+64*1024**2
        controls=Path(configuration['mount_point'])/'migration/provider-state-temporary-20261103/capacity-leases'
        _directory(controls)
        key=hashlib.sha256(('minute-SSD-images:'+binding['manifest_sha256']).encode()).hexdigest()
        done=0;completed=0;last_report=0.0
        def report(phase,partial=0):
            nonlocal last_report
            guard()
            if phase=='running' and time.monotonic()-last_report<1:return
            last_report=time.monotonic()
            atomic_write_json(status_path,{'contract':CONTRACT+'.SSD_cache',
                'manifest_sha256':binding['manifest_sha256'],'state':phase,
                'images_completed':completed,'images_total':len(selected),
                'encoded_bytes_completed':done,'encoded_bytes_total':total,
                'work_bytes_completed':2*done+partial,'work_bytes_total':2*total,
                'observed_at_epoch':time.time(),'D_objects_removed':0,'C_files_removed':0},durable=True)
        report('running')
        with reserve_capacity(controls,key=key,maximum_growth_bytes=budget,capacity_bytes=2**63-1,
                minimum_free_bytes=configuration['minimum_free_bytes']) as lease:
            volume.admit(budget+lease['other_reserved_growth_bytes'],c=configuration)
            for image,layer,batch in selected:
                guard();target=_directory(layer/'ssd');lower=layer/'lower';cached=target/image.name
                if not (layer/'ssd-cache.json').exists():
                    image_signature=_verified_image_signature(image,batch['D_signature'],guard=guard)
                    _name,digest,_size=relocation._copy((image.name,json.dumps(image_signature),image.stat().st_size),
                        image.parent,target,native_read=True,
                        progress=lambda _name,phase,count,_total:report('running',
                            count if phase=='copy' else image.stat().st_size+count))
                    if digest!=image.stem:raise SnapshotError('minute SSD copied image SHA differs')
                    atomic_write_json(layer/'ssd-cache.json',{'contract':CONTRACT+'.SSD_image',
                        'source':str(image),'source_signature':image_signature,'target':str(cached),
                        'target_signature':relocation.signature(cached),'sha256':digest,
                        'filesystem_uuid':native['filesystem_uuid']},durable=True)
                cached=_cached_image(image,lower)
                if _mounted(lower):
                    device=subprocess.run(['findmnt','-n','-o','SOURCE','-M',str(lower)],
                        check=True,capture_output=True,text=True).stdout.strip()
                    record=json.loads(subprocess.run(['losetup','--json','--list',device],
                        check=True,capture_output=True,text=True).stdout)['loopdevices'][0]
                    if not record['ro'] or Path(record['back-file']) not in {image,cached}:
                        raise SnapshotError('SSD cache found another active loop generation')
                    if Path(record['back-file'])!=cached:
                        descriptor=os.open(device,os.O_RDONLY|os.O_CLOEXEC)
                        replacement=os.open(cached,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC)
                        try:fcntl.ioctl(descriptor,0x4C06,replacement)  # LOOP_CHANGE_FD, read-only equal bytes.
                        finally:os.close(replacement);os.close(descriptor)
                    _mount_lower(image,lower)  # Exact post-switch backing readback.
                done+=image.stat().st_size;completed+=1;report('image_cached')
        report('completed')
        return _json(status_path)


def _restore_clocks(index, target, *, guard, progress):
    with sqlite3.connect(f'file:{index}?mode=ro',uri=True) as db:
        total=db.execute('SELECT count(*) FROM files').fetchone()[0]
        for done,(name,encoded) in enumerate(db.execute('SELECT path,sig FROM files ORDER BY length(path) DESC,path'),1):
            sig=json.loads(encoded);path=target/name
            info=path.lstat()
            if stat.S_IFMT(info.st_mode)!=stat.S_IFMT(sig[2]) or info.st_size!=sig[3] and stat.S_ISREG(sig[2]):
                raise SnapshotError('minute compressed reader member differs')
            if (info.st_uid,info.st_gid)!=(sig[6],sig[7]): os.chown(path,sig[6],sig[7],follow_symlinks=False)
            if stat.S_IMODE(info.st_mode)!=stat.S_IMODE(sig[2]): os.chmod(path,stat.S_IMODE(sig[2]))
            # utimensat directly: opening O_WRONLY (e.g. touch) copies DATA up.
            os.utime(path,ns=(sig[4],sig[4]),follow_symlinks=False)
            if done%128==0 or done==total:
                guard();progress({'stage':'restoring_E_file_clocks','files_completed':done,'files_total':total})


def verify_view(source_index, target, *, guard=lambda:None, progress=lambda _event:None):
    """One SHA read per original inode, no extraction and no alias rehashing."""
    aliases={};reverse={};files=done_bytes=0
    with sqlite3.connect(f'file:{source_index}?mode=ro',uri=True) as db:
        total,logical=db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM files WHERE kind='file'").fetchone()
        for name,encoded,digest,size in db.execute("SELECT path,sig,sha,bytes FROM files WHERE kind='file' ORDER BY path"):
            guard();sig=json.loads(encoded);path=target/name;info=path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_size!=size or info.st_mtime_ns!=sig[4]
                    or stat.S_IMODE(info.st_mode)!=stat.S_IMODE(sig[2]) or (info.st_uid,info.st_gid)!=(sig[6],sig[7])):
                raise SnapshotError('minute reader original metadata differs')
            original=(sig[0],sig[1]);actual=(info.st_dev,info.st_ino)
            prior=aliases.get(original)
            if prior is None:
                if actual in reverse and reverse[actual]!=original:
                    raise SnapshotError('independent minute files were incorrectly hardlinked')
                if relocation.digest(path,no_follow=True)!=digest:
                    raise SnapshotError('minute compressed reader SHA differs')
                aliases[original]=(actual,digest,size);reverse[actual]=original
            elif prior!=(actual,digest,size):
                raise SnapshotError('minute original hardlink group was split')
            files+=1;done_bytes+=size
            progress({'stage':'verifying_minute_compressed_reader','files_completed':files,'files_total':total,
                      'logical_bytes_processed':done_bytes,'logical_bytes_total':logical})
    return {'files':files,'logical_bytes':done_bytes,'unique_inodes':len(aliases),
            'hardlink_aliases':files-len(aliases),'original_ns_clocks_verified':True,
            'all_original_SHA_verified':True,'raw_extraction_bytes':0}


def prepare_reader(dataset, binding, state, *, guard=lambda:None, progress=lambda _event:None):
    """Reserve only bounded index/metacopy metadata, never a raw restore tree."""
    if dataset!=DATASET:
        raise SnapshotError('compressed reader is restricted to the enrolled minute cache')
    if (state/'active.json').exists():
        return _prepare_reader(dataset,binding,state,guard=guard,progress=progress)
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity, CapacityDeferred
    config=volume.configuration()
    if config.get('minute_image_ssd_cache') is True:
        try:cache_images(binding,state,guard=guard)
        except CapacityDeferred:
            # The original 1-GiB metadata-only D reader remains available.
            # No corrupt/changed cache proof is converted to this fallback.
            pass
    controls=Path(config['mount_point'])/'migration/provider-state-temporary-20261103/capacity-leases'
    _directory(controls)
    budget=1024**3
    key=hashlib.sha256(('minute-reader-metadata:'+binding['manifest_sha256']).encode()).hexdigest()
    with reserve_capacity(controls,key=key,maximum_growth_bytes=budget,capacity_bytes=2**63-1,
            minimum_free_bytes=config['minimum_free_bytes']) as lease:
        volume.admit(budget+lease['other_reserved_growth_bytes'],c=config)
        return _prepare_reader(dataset,binding,state,guard=guard,progress=progress)


def _prepare_reader(dataset, binding, state, *, guard, progress):
    if dataset!=DATASET:
        raise SnapshotError('compressed reader is restricted to the enrolled minute cache')
    from stockagent.data_sync import offline_candidate
    private=PRIVATE
    offline_candidate.require_reader(private,dataset,binding)
    fixed=_batch_fixed(private,binding)
    catalog=_json(_snapshot_file(private,fixed,'catalog.json'))
    if catalog.get('contract')!=CONTRACT or catalog.get('dataset')!=dataset:
        raise SnapshotError('minute image catalog identity differs')
    root=_directory(state/'compressed')
    target=_directory(root/'view')
    for n,batch in enumerate(catalog['batches']):
        guard();image=_snapshot_file(private,_batch_fixed(private,batch['reader']),'image.sqfs')
        _verified_image_signature(image,batch['D_signature'],guard=guard)
        layer=_directory(root/'layers'/str(n))
        lower=layer/'lower';_mount_lower(image,lower)
        for name in ('upper','work','view'):_directory(layer/name)
        merged=layer/'view'
        # SquashFS has no UUID. Multiple lower filesystems make OverlayFS
        # silently disable index=on; one overlay per coherent image avoids
        # that downgrade and preserves every original hardlink group.
        desired=[f'lowerdir={lower}',f'upperdir={layer/"upper"}',f'workdir={layer/"work"}']
        if not _mounted(merged):
            options=','.join([*desired,'index=on','metacopy=on'])
            _run(['mount','-t','overlay','overlay','-o',options,merged],guard=guard)
        options=subprocess.run(['findmnt','-n','-o','OPTIONS','-M',str(merged)],check=True,capture_output=True,text=True).stdout.strip()
        if not all(token in options.split(',') for token in (*desired,'index=on','metacopy=on')):
            atomic_write_json(layer/'mount-options-blocker.json',{'expected':desired,'actual':options},durable=True)
            raise SnapshotError('minute reader must preserve hardlinks and use metadata-only copy-up')
        for name in batch['names']:
            original=merged/name;destination=target/name
            if destination.is_symlink():raise SnapshotError('minute assembly member is redirected')
            if _mounted(destination):
                if not destination.samefile(original):raise SnapshotError('minute assembly contains another generation')
                continue
            if original.is_dir():_directory(destination)
            elif not destination.exists():destination.touch(mode=0o600)
            elif destination.stat().st_size:
                raise SnapshotError('minute assembly would hide an uncommitted E file')
            _run(['mount','--bind',original,destination],guard=guard)
    active=state/'active.json'
    if active.exists():
        value=_json(active)
        if (value.get('mode')!='mutable_E_overlay_on_D_images' or value.get('target')!=str(target)
                or value.get('manifest_sha256')!=binding['manifest_sha256']):
            raise SnapshotError('minute mutable overlay identity differs; preserve all E writes')
        return value
    index=_snapshot_file(private,fixed,'files.sqlite')
    local=root/'original-files.sqlite'
    if not local.exists():
        shutil.copyfile(index,local)
        if relocation.digest(local,no_follow=True)!=catalog['source_index_sha256']:
            raise SnapshotError('minute original clocks index differs')
    elif relocation.digest(local,no_follow=True)!=catalog['source_index_sha256']:
        raise SnapshotError('minute retained original metadata changed')
    _restore_clocks(local,target,guard=guard,progress=progress)
    proof=verify_view(local,target,guard=guard,progress=progress)
    value={'contract':policy.CONTRACT,'dataset':dataset,'target':str(target),
           'manifest_sha256':binding['manifest_sha256'],'snapshot_id':binding['snapshot_id'],
           'E_root_inode':target.stat().st_ino,'mode':'mutable_E_overlay_on_D_images',
           'new_E_writes_accepted_by_D':False,'original_file_clocks_restored':True,
           'compressed_reader_verification':proof,'observed_at_epoch':time.time()}
    atomic_write_json(active,value,durable=True)
    return value


def image_growth_budget(image,unique_bytes):
    """A sealed image is immutable input: publishing it grows D, not E raw data."""
    if os.path.lexists(image):
        info=image.lstat()
        if not stat.S_ISREG(info.st_mode) or image.is_symlink():
            raise SnapshotError('minute sealed image is not a regular file')
        return SCRATCH_BYTES
    return unique_bytes+SCRATCH_BYTES


def build(source, queue, private, index, identity, *, guard, progress, save, config):
    """Reuse finished image batches after cancellation; only one image needs E space."""
    from stockagent.data_sync import offline_candidate
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    plan_path=queue/'minute-image-plan.json'
    original_sha=relocation.digest(index,no_follow=True)
    current=plan(index)
    current.update(source_index_sha256=original_sha,source_identity=identity)
    if plan_path.exists():
        if _json(plan_path)!=current:raise SnapshotError('minute image plan changed')
    else:atomic_write_json(plan_path,current,durable=True)
    save(minute_image_plan={key:value for key,value in current.items() if key!='batches'},
         minute_image_batches_total=len(current['batches']),capacity_deferred=None)
    rows=[];encoded_total=0;start=time.monotonic()
    controls=queue.parent.parent/'provider-state-temporary-20261103/capacity-leases'
    controls.mkdir(mode=0o700,parents=True,exist_ok=True)
    for n,cohort in enumerate(current['batches']):
        guard();batch=_directory(queue/'minute-images'/str(n))
        done=batch/'published.json'
        if done.exists():
            row=_json(done);fixed=_batch_fixed(private,row['reader'])
            _snapshot_file(private,fixed,'image.sqfs')
            old=batch/'bundle/image.sqfs'
            if old.exists():
                if relocation.signature(old)!=row['E_signature']:
                    raise SnapshotError('minute E batch changed after publication')
                old.unlink();p._fsync_directory(old.parent)
            rows.append(row);encoded_total+=row['encoded_bytes'];continue
        bundle=_directory(batch/'bundle')
        image=bundle/'image.sqfs';growth=image_growth_budget(image,cohort['unique_bytes'])
        partial=bundle/'image.partial'
        if not image.exists() and partial.exists():
            if partial.is_symlink() or not stat.S_ISREG(partial.lstat().st_mode):
                raise SnapshotError('minute interrupted encoding is redirected or not a regular file')
            # No D publication or C retirement references this owner-only
            # unfinished image. Remove it before admission, so its own bytes
            # cannot deadlock the bounded retry reservation.
            partial.unlink();p._fsync_directory(bundle)
        key=hashlib.sha256(f'{identity}:minute-image:{n}'.encode()).hexdigest()
        with reserve_capacity(controls,key=key,maximum_growth_bytes=growth,capacity_bytes=2**63-1,
                minimum_free_bytes=config['minimum_free_bytes']) as lease:
            volume.admit(growth+lease['other_reserved_growth_bytes'],c=config)
            if not image.exists():
                # An unfinished image was produced by this owner from a retained
                # C source. It is neither a published archive nor a recovery copy.
                def report():
                    progress({'stage':'encoding_minute_image','batches_completed':n,
                        'batches_total':len(current['batches']),'batch_unique_bytes':cohort['unique_bytes'],
                        'batch_encoded_bytes':partial.stat().st_size if partial.exists() else 0,
                        'encoded_bytes_installed':encoded_total,'raw_E_mirror_required_bytes':0})
                _run(['mksquashfs',*[source/name for name in cohort['names']],partial,
                      '-keep-as-directory','-noappend','-comp','lz4','-b','1048576',
                      '-processors','8','-mem','1024M','-no-progress'],guard=guard,progress=report,log=batch/'encode.log')
                with partial.open('rb') as stream:os.fsync(stream.fileno())
                os.rename(partial,image)
            if image.stat().st_size>cohort['unique_bytes']+SCRATCH_BYTES:
                raise SnapshotError('minute image exceeded its admitted upper bound')
            # Keep the existing install owner and D reserve. Image publication
            # never borrows an E raw-copy allocation or a safety reserve.
            if shutil.disk_usage(private).free < image.stat().st_size+16*1024**3:
                raise BlockingIOError('D minute image installation needs its object plus reserve')
            dataset=DATASET+'-image-'+hashlib.sha256((identity+':'+str(n)).encode()).hexdigest()[:16]
            reader=_publish(private,bundle,dataset,{'storage_contract':CONTRACT,'original_source_identity':identity},
                            guard=guard,progress=progress)
            fixed=_batch_fixed(private,reader);D_image=_snapshot_file(private,fixed,'image.sqfs')
            row={'contract':CONTRACT,'batch':n,'names':cohort['names'],'reader':reader,
                 'unique_bytes':cohort['unique_bytes'],'encoded_bytes':image.stat().st_size,
                 'D_signature':relocation.signature(D_image),
                 'E_signature':relocation.signature(image),'observed_at_epoch':time.time()}
            atomic_write_json(done,row,durable=True)
        rows.append(row);encoded_total+=row['encoded_bytes']
        # Canonical D publication fully hashes and independently reads installed
        # objects; the fixed retention pin now owns this exact image. Only the
        # unchanged intermediate E image is removed, never a lower or upper tree.
        if image.exists():
            if relocation.signature(image)!=row['E_signature']:
                raise SnapshotError('minute sealed E image changed before cleanup')
            _batch_fixed(private,row['reader']);image.unlink();p._fsync_directory(bundle)
        seconds=time.monotonic()-start
        save(minute_image_batches_completed=len(rows),minute_image_encoded_bytes=encoded_total,
             minute_image_elapsed_seconds=seconds,
             minute_image_unique_bytes_committed=sum(r['unique_bytes'] for r in rows))
        progress({'stage':'minute_image_batch_committed','batches_completed':len(rows),
                  'batches_total':len(current['batches']),'logical_bytes_processed':sum(r['unique_bytes'] for r in rows),
                  'logical_bytes_total':current['unique_bytes'],'encoded_bytes_installed':encoded_total})
    catalog={'contract':CONTRACT,'dataset':DATASET,'source_identity':identity,
             'source_index_sha256':original_sha,'plan':current,'batches':rows}
    bundle=_directory(queue/'minute-catalog')
    catalog_path=bundle/'catalog.json'
    if not catalog_path.exists():atomic_write_json(catalog_path,catalog,durable=True)
    elif _json(catalog_path)!=catalog:raise SnapshotError('minute final catalog changed')
    local=bundle/'files.sqlite'
    if not local.exists():shutil.copyfile(index,local)
    if relocation.digest(local,no_follow=True)!=original_sha:raise SnapshotError('minute final source index changed')
    reader=_publish(private,bundle,DATASET,{'storage_contract':CONTRACT,'original_source_identity':identity},
                    guard=guard,progress=progress)
    return reader


def retirement_preparation(source,stage,index,*,dataset,identity,original_inode,original_lock_inode):
    """Narrow adapter to the original exact journalled C retirement engine."""
    from stockagent.data_sync import archived_working_sets as work, offline_candidate
    if dataset!=DATASET or source!=policy.source_view(DATASET) or source.stat().st_ino!=original_inode:
        raise SnapshotError('compressed minute retirement scope differs')
    queue=stage.parents[1];status=_json(queue/'status.json')
    reader=status.get('reader_handoff',{})
    if (status.get('dataset')!=DATASET or status.get('D_archive_committed') is not True
            or status.get('compressed_minute_cache') is not True
            or status.get('D_manifest_sha256')!=reader.get('manifest_sha256')):
        raise SnapshotError('compressed minute retirement has no matching committed transaction')
    work.require_handoff(dataset,reader)
    private=PRIVATE
    offline_candidate.require_reader(private,dataset,reader)
    catalog=_json(_snapshot_file(private,_batch_fixed(private,reader),'catalog.json'))
    if (catalog['source_identity']!=identity or relocation.digest(index,no_follow=True)!=catalog['source_index_sha256']
            or (source/'.download.lock').stat().st_ino!=original_lock_inode):
        raise SnapshotError('compressed minute source or D catalog changed')
    active=_json(work._state_root(dataset)/'active.json')
    if active.get('compressed_reader_verification',{}).get('all_original_SHA_verified') is not True:
        raise SnapshotError('compressed minute lacks exact reader readback')
    body={'source_mode':'retained_handoff_C_index','source_root_inode':original_inode,
          'source_index_signature':relocation.signature(index),'preserved_paths':PRESERVED,
          'files':catalog['plan']['files'],'logical_bytes':catalog['plan']['logical_bytes'],
          'identity_sha256':reader['manifest_sha256']}
    return body
