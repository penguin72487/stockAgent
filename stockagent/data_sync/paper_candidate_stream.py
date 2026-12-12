"""Bounded, local-only recovery of the five sealed paper repair candidates.

The source index is the oracle. A fixed D ZIP can supply identical members
and ranges. Everything else is an independently pinned, compressed D part.
No source inode, cache or live journal is needed to decode a committed recipe.
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import closing, contextmanager, nullcontext
import errno
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import tempfile
import time
import zipfile
import zlib

from stockagent.data_sync import handoff_source_repack as handoff, offline_candidate as candidates
from stockagent.data_sync import packed_snapshots as packed, workspace_relocation as relocation, workspace_volume
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.workspace_source_handoff import _same_source_generation
from stockagent.live import paper_journal

CONTRACT = 'offline_paper_source_parts_v1'
FIXED_CARRIER_CONTRACT = 'paper_sparse_fixed_commit_independent_D_runtime_v2'
FIXED_CARRIER_MEMBERS = {'original.zip':'archive_sha256','manifest.json':'manifest_sha256',
                         'capture.json':'capture_sha256'}
PRIVATE = Path('/srv/stockagent-packed/.local-state/private-history')
DONOR = ('tw-paper-verified-fixed-commit-580887',
         'tw-paper-verified-fixed-commit-580887-20261128T094925608304868Z-l0-penguin-f49f8e91cd9a-d088330d8840bbe3',
         '72e15ac28d81d39f0d017a241a5f6bd05fe16bb837a91ac9681c730a49473e62')
PART = 32 * 1024**2
BLOCK = 4 * 1024**2
INDEX_LIMIT = 128 * 1024**2
METADATA_LIMIT = 96 * 1024**2
ZERO = bytes(BLOCK)
LOADED_IMPLEMENTATION_SHA = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def active(queue, dataset, status, *, retirement=False):
    """Only the reviewed deployment can start the new path in the running timer."""
    from stockagent.data_sync.offline_replay_policy import APPROVED_PAPER_REPAIR_CANDIDATES
    path=queue/'paper-parts-release.json'
    if not path.exists() and not path.is_symlink():return False
    value=json.loads(read_stable_bytes(path,maximum=65536))
    if (value.get('contract')!=CONTRACT+'.release' or dataset not in APPROVED_PAPER_REPAIR_CANDIDATES
            or dataset not in value.get('indexes',{})):return False
    if (value['indexes'][dataset]!=status.get('index_sha256') or not status.get('source_identity')
            or value.get('implementation_sha256')!=LOADED_IMPLEMENTATION_SHA
            or value.get('implementation_sha256')!=relocation.digest(Path(__file__),no_follow=True)):
        raise SnapshotError('paper archive release or enrolled source index changed')
    return value.get('allow_retirement') is True if retirement else True


def inflate(payload, size, limit):
    if type(size) is not int or not 0 <= size <= limit:
        raise SnapshotError('paper frame exceeds its declared expansion limit')
    decoder=zlib.decompressobj()
    raw=decoder.decompress(payload,size+1)
    if len(raw)!=size or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
        raise SnapshotError('invalid compressed paper frame')
    return raw


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def directory(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.is_symlink() or path.resolve(strict=True) != path or not path.is_dir():
        raise SnapshotError('paper archive control directory redirected')
    return path


def packed_file(private, fixed, name):
    # A true D-only restore cannot consult the relocatable object registry
    # (its SQLite state lives on C). These carriers have tiny D inventories.
    inventory=fixed.manifest['archive']['inventory']
    inv=physical_file(private,inventory['relpath'])
    compressed=read_stable_bytes(inv,maximum=1<<20)
    if (len(compressed)!=inventory['bytes'] or sha(compressed)!=inventory['sha256']
            or inventory.get('format')!='jsonl-gzip-v1'):
        raise SnapshotError('physical D carrier inventory differs')
    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream: decoded=stream.read((2<<20)+1)
    if len(decoded)>2<<20: raise SnapshotError('unexpected D carrier inventory expansion')
    entries=[json.loads(row) for row in decoded.splitlines()]
    names=[_safe_name(row['path']) for row in entries]
    if names!=sorted(set(names)):raise SnapshotError('noncanonical D carrier inventory')
    rows=[row for row in entries if row['path']==name]
    if len(rows) != 1:
        raise SnapshotError('missing or duplicate paper archive member')
    row = rows[0]
    digest = packed._validate_hash(row.get('sha256'), 'paper archive member')
    if row['kind'] != 'file' or row['storage'].get('kind')!='blob' or packed._storage_extents(row['storage'],row['size'])!=[(digest,row['size'])]:
        raise SnapshotError('paper archive member is not a whole canonical blob')
    relative = packed._object_relpath('blobs', digest, '.blob').as_posix()
    path=physical_file(private,relative)
    if path.stat().st_size != row['size']:
        raise SnapshotError('paper archive member is not on its fixed D authority')
    return path, row['size'], digest


def physical_file(private,relative):
    path=private/packed._safe_relative_path(relative,'physical D recovery member')
    info=path.lstat()
    if path.resolve(strict=True)!=path or info.st_dev!=private.stat().st_dev or not stat.S_ISREG(info.st_mode):
        raise SnapshotError('paper recovery file is not physical on its fixed D authority')
    return path


def physical_generation(private,dataset,snapshot,digest):
    packed.validate_slug(dataset,'dataset');packed.validate_slug(snapshot,'snapshot');packed._validate_hash(digest,'manifest')
    path=physical_file(private,'manifests/'+dataset+'/'+snapshot+'.json')
    raw=read_stable_bytes(path,maximum=2<<20)
    if sha(raw)!=digest:raise SnapshotError('physical D manifest SHA differs')
    manifest=json.loads(raw);packed._validate_manifest(manifest)
    if manifest['dataset']!=dataset or manifest['snapshot_id']!=snapshot:raise SnapshotError('physical D generation differs')
    return packed.ResolvedSnapshot(manifest=manifest,manifest_sha256=digest,manifest_path=path,head_path=None)


def read_blob(private, fixed, name, limit):
    path, size, digest = packed_file(private, fixed, name)
    raw = read_stable_bytes(path, maximum=limit)
    if len(raw) != size or sha(raw) != digest:
        raise SnapshotError('paper archive member hash differs')
    return raw


def restore_pin(private, dataset, snapshot, digest):
    binding = packed.resolve_packed_pin(private, candidates._pin_path(dataset), expected_dataset=dataset)
    if (binding.manifest['snapshot_id'],binding.manifest_sha256) != (snapshot,digest):
        raise SnapshotError('paper recovery dependency differs from its fixed retention pin')
    return binding


def retain(private, dataset, snapshot, digest, origin):
    locks = private/'.local-state/locks'
    with packed._try_publication_lock(locks/'publish-retention-global.lock', shared=True), \
            packed._try_publication_lock(locks/f'publish-{dataset}.lock'):
        return candidates.bind_reader(private, dataset, digest, origin, fixed_snapshot_id=snapshot)


def wait_for_owner(action,guard,*,seconds=180):
    """Retry only explicit owner contention; do not discard a loaded donor or encoded part."""
    deadline=time.monotonic()+seconds
    delay=.2
    while True:
        guard()
        try:return action()
        except packed.PackedPublicationBusy:
            remaining=deadline-time.monotonic()
            if remaining<=0:raise
            time.sleep(min(remaining,delay));delay=min(2.,delay*1.6)


@contextmanager
def base_reader(private, donor, *, guard, preparing=False):
    """Fresh D-origin bytes. Anonymous RAM is optional, never an E before-image."""
    fixed = physical_generation(private, *donor)
    path, size, digest = packed_file(private, fixed, 'archive/original.zip')
    meta = json.loads(read_blob(private, fixed, 'archive/manifest.json', METADATA_LIMIT))
    if meta.get('archive_sha256') != digest or meta.get('archive_bytes') != size:
        raise SnapshotError('paper donor ZIP is not bound to its fixed manifest')
    generation = relocation.signature(path)
    # During planning the final independent decoder will still check each
    # original SHA. During acceptance fully hash the D carrier as it is read.
    # An SSD/working copy or a previously read source is never substituted.
    with path.open('rb') as physical:
        from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
        tmp=tmpfs_stage(size)
        scratch=tempfile.TemporaryFile(dir=tmp) if tmp is not None else None
        with scratch if scratch is not None else nullcontext(physical) as carrier:
            if scratch is not None or not preparing:
                h = hashlib.sha256()
                while block := physical.read(8*1024**2):
                    h.update(block)
                    if scratch is not None:carrier.write(block)
                    guard()
                if h.hexdigest() != digest:raise SnapshotError('D donor ZIP SHA differs')
            carrier.seek(0)
            with zipfile.ZipFile(carrier) as z:yield meta['files'], z
    if relocation.signature(path) != generation:
        raise SnapshotError('D donor changed across original-byte readback')


def _zip_object(z, ref, suffix, maximum):
    digest = packed._validate_hash(ref.get('sha256'), 'journal member')
    name = 'journal_objects/'+digest+suffix
    size = ref['size_bytes']
    if type(size) is not int or not 0 < size <= maximum or z.getinfo(name).file_size != size:
        raise SnapshotError('paper donor journal object size differs')
    value = z.read(name)
    if sha(value) != digest:
        raise SnapshotError('paper donor journal object hash differs')
    return value


def signal_spans(z, start, end):
    """Yield exact uncompressed donor signal bytes within the named interval."""
    pointer = json.loads(z.read('journal_heads/signals.jsonl.json'))
    if not paper_journal._valid_pointer(pointer,'signals.jsonl') or not 0 <= start <= end <= pointer['source_generation'][2]:
        raise SnapshotError('donor signal pointer/range differs')
    ref=pointer['head']; chain=[]; seen=set(); top=pointer['source_generation'][2]; epoch=None
    while top > start:
        if not paper_journal._reference(ref) or ref['sha256'] in seen or len(seen)>=paper_journal.MAX_NODES:
            raise SnapshotError('invalid donor signal lineage')
        seen.add(ref['sha256'])
        node=json.loads(_zip_object(z,ref,'.json',paper_journal.MAX_HEAD_BYTES))
        if (node['contract']!=paper_journal.CONTRACT or node['size_bytes']!=top
                or node['operation'] not in {'seed','replace','append'}
                or not 0<=node['base_size']<=top or (epoch is not None and epoch!=node['epoch'])
                or sum(c['raw_size_bytes'] for c in node['chunks'])!=top-node['base_size']):
            raise SnapshotError('non-contiguous donor journal')
        if node['base_size'] < end:
            chain.append(node)
        top, ref, epoch=node['base_size'],node['parent'],node['epoch']
        if node['operation'] != 'append' and top != 0:
            raise SnapshotError('donor root does not start at zero')
    for node in reversed(chain):
        at=node['base_size']
        for chunk in node['chunks']:
            n=chunk['raw_size_bytes']
            if type(n) is not int or not 0<n<=paper_journal.CHUNK_BYTES:
                raise SnapshotError('invalid donor signal block length')
            if at+n>start and at<end:
                import pyarrow as pa
                compressed=_zip_object(z,chunk,'.zst',paper_journal.MAX_ENCODED_CHUNK_BYTES)
                raw=pa.decompress(compressed,decompressed_size=n,codec='zstd',asbytes=True)
                if len(raw)!=n or sha(raw)!=chunk['raw_sha256']:
                    raise SnapshotError('decoded donor signal block differs')
                yield raw[max(0,start-at):min(n,end-at)]
            at+=n


def groups(blocks, width=None):
    """Reblock an iterator without changing its byte order."""
    width=PART if width is None else width
    buf=bytearray()
    for block in blocks:
        view=memoryview(block)
        while view:
            n=min(width-len(buf),len(view)); buf.extend(view[:n]);view=view[n:]
            if len(buf)==width:
                yield bytes(buf);buf.clear()
    if buf:
        yield bytes(buf)


def zero_prefix(stream, size):
    if size == 0 or not hasattr(os,'SEEK_DATA'):
        return 0
    try:
        start=os.lseek(stream.fileno(),0,os.SEEK_DATA)
    except OSError as exc:
        if exc.errno==errno.ENXIO:return size
        if exc.errno in (errno.EINVAL,errno.ENOTSUP):return 0
        raise
    if start == 0:return 0
    # ext4 reports allocation at block boundaries. A sealed partial block
    # may have a few additional real zero bytes. Never discard an edge tick.
    sample=os.pread(stream.fileno(),min(4096,size-start),start)
    return start + len(sample)-len(sample.lstrip(b'\0'))


def _indexed(index):
    return handoff._index_connection(index)


def index_rows(db):
    return db.execute('SELECT path,kind,sig,bytes,sha,state FROM files ORDER BY path')


def open_index_image(db, raw):
    # deserialize() can't open sidecars. The source sealer checks that no WAL
    # frames remain. Verify the original SHA first; normalize *only* the
    # private in-memory pager mode, never the archived bytes or source file.
    if raw[:16]!=b'SQLite format 3\0' or raw[18:20] not in (b'\1\1',b'\2\2'):
        raise SnapshotError('unsupported sealed SQLite header')
    if raw[18:20]==b'\2\2':raw=raw[:18]+b'\1\1'+raw[20:]
    db.deserialize(raw)
    db.execute('PRAGMA query_only=ON')
    db.execute('PRAGMA trusted_schema=OFF')


def _native_write_admission(private):
    if private == PRIVATE:
        from stockagent.data_sync.dataset_migration import _publication_write_admission
        return _publication_write_admission
    return None


def fixed_carrier_identity(ack, capture_sha, archive_sha, manifest_sha):
    metadata = {"contract":FIXED_CARRIER_CONTRACT,"capture_sha256":capture_sha,"archive_sha256":archive_sha,
                "manifest_sha256":manifest_sha,"simulation_only":True,"public_export_authorized":False}
    digest = sha(json.dumps([ack,metadata],sort_keys=True,allow_nan=False,separators=(",",":")).encode())
    return "tw-paper-before-"+digest[:32],metadata


def require_bounded_publisher(private,dataset,bundle,meta,admission,*,overrides=None):
    """Limit volatile scratch to the actual compressed fragment, without changing the D waterline."""
    from stockagent.data_sync.offline_replay_policy import APPROVED_PAPER_REPAIR_CANDIDATES
    if (private!=PRIVATE or bundle.parent!=Path('/dev/shm') or not bundle.name.startswith('paper-part-')
            or bundle.resolve(strict=True)!=bundle or bundle.stat().st_uid!=os.geteuid() or bundle.stat().st_mode&0o077
            or admission is None or admission is not _native_write_admission(private) or not isinstance(meta,dict)):
        raise SnapshotError('volatile paper publisher outside its scoped private scratch or D admission')
    direct = {}
    if meta.get('contract') == FIXED_CARRIER_CONTRACT:
        names=FIXED_CARRIER_MEMBERS.keys()
        if set(overrides or ())!=names:
            raise SnapshotError('fixed paper archive needs precisely its three sealed members')
        capture=read_stable_bytes(overrides['capture.json'],maximum=8<<20)
        manifest=read_stable_bytes(overrides['manifest.json'],maximum=128<<20)
        bound=json.loads(capture)
        archive=json.loads(manifest)
        zip_info=overrides['original.zip'].lstat()
        archive_sha=packed._validate_hash(archive.get('archive_sha256'),'fixed paper archive')
        wanted,identity=fixed_carrier_identity(bound['durability_ack'],sha(capture),archive_sha,sha(manifest))
        if (dataset!=wanted or dict(meta)!=identity or not stat.S_ISREG(zip_info.st_mode)
                or archive.get('independent_archive_readback') is not True or archive.get('archive')!='original.zip'
                or archive.get('archive_bytes')!=zip_info.st_size or zip_info.st_size<=0
                or bound.get('contract')!='fixed_committed_paper_restore_v1'
                or bound.get('exact_complete_original_commit_captured') is not True
                or bound.get('original_live_ledger_modified') is not False):
            raise SnapshotError('not an independently checked, fixed paper archive')
        direct={member:identity[key] for member,key in FIXED_CARRIER_MEMBERS.items()}
    elif overrides:
        raise SnapshotError('paper fragments cannot override their source members')
    elif dataset in APPROVED_PAPER_REPAIR_CANDIDATES and meta.get('storage_contract')==CONTRACT:
        names={'recipe.json','source-index.deflate'}
        for key in ('recipe_sha256','source_identity','index_sha256'):packed._validate_hash(meta.get(key),key)
    elif (meta.get('storage_contract')==CONTRACT+'.part'
            and dataset=='offline-paper-part-'+packed._validate_hash(meta.get('encoded_sha256'),'encoded SHA')):
        names={'payload.deflate'};packed._validate_hash(meta.get('raw_sha256'),'raw SHA')
    else:raise SnapshotError('unreviewed volatile paper publication')
    members=list(bundle.iterdir())
    if ({p.name for p in members}!=names or any(p.is_symlink() or not p.is_file() for p in members)
            or sum(p.stat().st_size for p in members)>INDEX_LIMIT+(16<<20)):
        raise SnapshotError('unexpected paper range publisher contents')
    return direct


def pinned_generation(private,dataset,metadata,origin):
    """A newer physical repack is not a reason to replace an original retention pin."""
    pin=candidates._pin_path(dataset)
    if not pin.exists() and not pin.is_symlink():return None
    fixed=packed.resolve_packed_pin(private,pin,expected_dataset=dataset,require_objects=False)
    if any(fixed.manifest.get('metadata',{}).get(k)!=v for k,v in metadata.items()):
        raise SnapshotError('retained paper generation does not match the requested content')
    if metadata['storage_contract']==CONTRACT+'.part':
        # Even when latest is an equivalent pack, the original physical blob
        # is the canonical decoder dependency, not the newest head.
        _,_,digest=packed_file(private,fixed,'payload.deflate')
        if digest!=metadata['encoded_sha256']:raise SnapshotError('retained paper part differs')
    return candidates.bind_reader(private,dataset,fixed.manifest_sha256,origin,
                                  fixed_snapshot_id=fixed.manifest['snapshot_id'],existing_only=True)


def publish(private, dataset, bundle, metadata, guard, *, origin):
    """One exact content generation; a crashed head-before-receipt is reusable."""
    retained=pinned_generation(private,dataset,metadata,origin)
    if retained:return retained
    heads=private/'heads'/dataset
    if heads.is_dir() and any(heads.glob('*.json')):
        fixed=packed.resolve_latest_packed(private,dataset)
        if any(fixed.manifest.get('metadata',{}).get(k)!=v for k,v in metadata.items()):
            raise SnapshotError('existing paper D publication does not bind this generation')
    else:
        guard()
        fixed=packed.publish_packed_snapshot(private,dataset,bundle,metadata=metadata,
            large_file_layout=packed.WHOLE_LARGE_FILE_LAYOUT,loose_file_threshold_bytes=1,
            source_guard=guard,publication_lock_nonblocking=True,batch_directory_fsync=True,
            write_admission=_native_write_admission(private),
            paper_range_in_ram=private==PRIVATE and bundle.parent==Path('/dev/shm'))
    locks=private/'.local-state/locks'
    with packed._try_publication_lock(locks/'publish-retention-global.lock',shared=True), \
            packed._try_publication_lock(locks/f'publish-{dataset}.lock'):
        retained=pinned_generation(private,dataset,metadata,origin)
        return retained or candidates.bind_reader(private,dataset,fixed.manifest_sha256,origin,
                                                  fixed_snapshot_id=fixed.manifest['snapshot_id'])


def triple(binding):
    return [binding[k] for k in ('dataset','snapshot_id','manifest_sha256')]


def budget(workspace, config, key, growth):
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    controls=directory(workspace/'migration/provider-state-temporary-20261103/capacity-leases')
    @contextmanager
    def lease():
        with reserve_capacity(controls,key=key,maximum_growth_bytes=growth,capacity_bytes=2**63-1,
                              minimum_free_bytes=config['minimum_free_bytes']) as value:
            workspace_volume.admit(growth+value['other_reserved_growth_bytes'],c=config)
            yield
    return lease()


@contextmanager
def scratch(stage, workspace, config, limit):
    """Transient encoded bytes need no persistent E mirror when genuine RAM is admitted."""
    from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
    ram=tmpfs_stage(limit)
    with budget(workspace,config,sha(str(stage).encode()),(1<<20) if ram is not None else limit):
        with tempfile.TemporaryDirectory(prefix='paper-part-',dir=ram or stage) as tmp:
            yield Path(tmp)


def publish_part(raw, private, stage, workspace, config, guard):
    encoded=zlib.compress(raw,3)
    digest=sha(encoded); dataset='offline-paper-part-'+digest
    metadata={'storage_contract':CONTRACT+'.part','encoded_sha256':digest,'raw_sha256':sha(raw)}
    # Source bytes are retained on C. At most one source part and its bounded
    # publisher staging are charged to this lease; never the whole archive.
    binding=pinned_generation(private,dataset,metadata,stage)
    if binding is None:
        with scratch(stage,workspace,config,3*len(encoded)+(4<<20)) as bundle:
            (bundle/'payload.deflate').write_bytes(encoded)
            binding=wait_for_owner(lambda:publish(private,dataset,bundle,metadata,guard,origin=stage),guard)
    fixed=restore_pin(private,*triple(binding))
    _,n,s=packed_file(private,fixed,'payload.deflate')
    if (n,s)!=(len(encoded),digest):
        raise SnapshotError('paper part D receipt differs')
    return {'pin':triple(binding),'sha256':digest,'raw_sha256':metadata['raw_sha256'],'bytes':len(encoded)}


def _part(private, entry, size):
    fixed=physical_generation(private,*entry['pin'])
    if entry['pin'][0]!='offline-paper-part-'+entry['sha256']:
        raise SnapshotError('paper part pin does not match its address')
    encoded=read_blob(private,fixed,'payload.deflate',PART+1024**2)
    if len(encoded)!=entry['bytes'] or sha(encoded)!=entry['sha256'] or not 0<size<=PART:
        raise SnapshotError('paper D part size/address differs')
    decoded=inflate(encoded,size,PART)
    if len(decoded)!=size or sha(decoded)!=entry['raw_sha256']:
        raise SnapshotError('paper D part original differs')
    return decoded


def _safe_name(name):
    if packed._safe_relative_path(name,'paper archive member').as_posix()!=name:
        raise SnapshotError('unsafe paper member')
    return name


def _identity_index(index, status):
    with closing(_indexed(index)):
        pass
    if relocation.digest(index,no_follow=True)!=status['index_sha256']:
        raise SnapshotError('paper candidate frozen index SHA changed')


def _checkpoint(stage, dataset, status):
    path=stage/'segments.sqlite'
    if path.is_symlink() or path.resolve()!=path:
        raise SnapshotError('paper stream checkpoint redirected')
    db=sqlite3.connect(path)
    try:
        db.execute('PRAGMA synchronous=FULL')
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS identity (binding TEXT PRIMARY KEY)')
            db.execute('CREATE TABLE IF NOT EXISTS segments (name TEXT,offset INTEGER,size INTEGER,body TEXT,PRIMARY KEY(name,offset)) WITHOUT ROWID')
            binding=json.dumps([CONTRACT,dataset,status['source_identity'],status['index_sha256'],list(DONOR),PART])
            existing=db.execute('SELECT binding FROM identity').fetchall()
            if existing and existing!=[(binding,)]:
                raise SnapshotError('paper stream checkpoint belongs to another source')
            db.execute('INSERT OR IGNORE INTO identity VALUES (?)',(binding,))
        return db
    except BaseException:
        db.close(); raise


def _stored(donor, name, size, digest):
    record=donor.get(name,{})
    return (record.get('size'),record.get('sha256'),record.get('stored_offset',0))==(size,digest,0)


def build(private, source, index, stage, dataset, status, *, workspace, config, guard, progress):
    """Append verified spans; on retry only the uncommitted suffix is encoded."""
    directory(stage); _identity_index(index,status)
    wait_for_owner(lambda:retain(private,*DONOR,origin=stage),guard)
    rebind=handoff._source_index_rebind(source,index,status['source_root'][1])
    with closing(_indexed(index)) as src, closing(_checkpoint(stage,dataset,status)) as journal, \
            base_reader(private,DONOR,guard=guard,preparing=True) as (donor,z):
        handoff._check_source(source,src,original_inode=status['source_root'][1],
            original_lock_inode=status['source_lock_inode'],source_rebind=rebind)
        exceptions={}; direct=0; stored_bytes=0
        for name,kind,signature,size,digest,state in index_rows(src):
            if kind!='file':continue
            if state!='verified':raise SnapshotError('paper source index is not sealed')
            if _stored(donor,name,size,digest):
                direct+=1;continue
            _safe_name(name)
            path=source/name; sig=relocation.signature(path)
            if not _same_source_generation(sig,json.loads(signature),rebind):
                raise SnapshotError('paper source changed since its accepted index')
            segments=[]; exceptions[name]=segments
            existing=journal.execute('SELECT offset,size,body FROM segments WHERE name=? ORDER BY offset',(name,)).fetchall()
            at=0
            for offset,n,body in existing:
                if offset!=at or not 0<n<=size-at:raise SnapshotError('non-contiguous paper stream checkpoint')
                segments.append([n,json.loads(body)]); at+=n
            if at==size:continue
            guard()
            def commit(n,desc):
                nonlocal at
                with journal:
                    journal.execute('INSERT INTO segments VALUES (?,?,?,?)',(name,at,n,json.dumps(desc,separators=(',',':'))))
                segments.append([n,desc]);at+=n
            fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
            with os.fdopen(fd,'rb') as current:
                if relocation.signature_from_stat(os.fstat(fd))!=sig:raise SnapshotError('candidate changed before range read')
                if at==0 and name=='signals.jsonl' and (hole:=zero_prefix(current,size)):
                    commit(hole,'zero')
                current.seek(at)
                kind_of_reference='zip'
                if name=='signals.jsonl' and at<size and size<=donor.get(name,{}).get('size',0):
                    comparison=groups(signal_spans(z,at,size)); reference=nullcontext(None)
                    kind_of_reference='journal'
                elif name in z.NameToInfo and not donor.get(name,{}).get('stored_offset') and z.getinfo(name).file_size>at:
                    reference=z.open(name); comparison=None
                else:
                    reference=nullcontext(None);comparison=iter(())
                with reference as other:
                    if other is not None:other.seek(at)
                    while at<size:
                        guard()
                        raw=current.read(min(PART,size-at))
                        if not raw:raise SnapshotError('candidate ended in the middle of a range')
                        comparable=other.read(len(raw)) if other is not None else next(comparison,b'')
                        if raw==comparable:
                            desc=kind_of_reference
                        else:
                            desc=publish_part(raw,private,stage,workspace,config,guard)
                            stored_bytes+=desc['bytes']
                        commit(len(raw),desc)
                        progress({'stage':'paper_D_range_committed','member':name,'member_bytes':size,
                                  'committed_offset':at,'encoded_bytes_this_attempt':stored_bytes})
                if relocation.signature_from_stat(os.fstat(fd))!=sig or relocation.signature(path)!=sig:
                    raise SnapshotError('candidate range source changed during encoding')
        catalog={'contract':CONTRACT,'dataset':dataset,'source_identity':status['source_identity'],
                 'index_sha256':status['index_sha256'],'index_bytes':index.stat().st_size,'donor':list(DONOR),
                 'parts_bytes':PART,'exceptions':exceptions,'direct_members':direct,'files':status['files']+1,
                 'logical_bytes':status['logical_bytes']}
    _identity_index(index,status); guard()
    with scratch(stage,workspace,config,3*index.stat().st_size+(16<<20)) as bundle:
        raw=read_stable_bytes(index,maximum=INDEX_LIMIT)
        if sha(raw)!=catalog['index_sha256']:raise SnapshotError('sealed catalog index changed')
        (bundle/'source-index.deflate').write_bytes(zlib.compress(raw,3))
        atomic_write_json(bundle/'recipe.json',catalog,durable=True)
        meta={'storage_contract':CONTRACT,'source_identity':status['source_identity'],
              'index_sha256':status['index_sha256'],'recipe_sha256':sha((bundle/'recipe.json').read_bytes())}
        return wait_for_owner(lambda:publish(private,dataset,bundle,meta,guard,origin=source),guard)


def load_catalog(private, binding):
    fixed=physical_generation(private,*triple(binding)); meta=fixed.manifest.get('metadata',{})
    body=read_blob(private,fixed,'recipe.json',16<<20)
    if meta.get('storage_contract')!=CONTRACT or sha(body)!=meta.get('recipe_sha256'):
        raise SnapshotError('D paper catalog source identity differs')
    catalog=json.loads(body)
    if (catalog['contract']!=CONTRACT or catalog['dataset']!=binding['dataset']
            or catalog['source_identity']!=meta.get('source_identity')
            or catalog['index_sha256']!=meta.get('index_sha256') or catalog['donor']!=list(DONOR)
            or catalog['parts_bytes']!=PART):
        raise SnapshotError('unrecognized D paper catalog')
    return catalog


def dependencies(private,binding):
    """Bind durable original-byte proof to exact physical D objects and pins."""
    catalog=load_catalog(private,binding)
    roots={tuple(triple(binding)):('recipe.json','source-index.deflate'),
           tuple(DONOR):('archive/original.zip','archive/manifest.json')}
    for steps in catalog['exceptions'].values():
        for _size,desc in steps:
            if isinstance(desc,dict):roots[tuple(desc['pin'])]=('payload.deflate',)
    records={}
    for pin,names in sorted(roots.items()):
        fixed=restore_pin(private,*pin)
        paths=[candidates._pin_path(pin[0]),fixed.manifest_path,
               private/fixed.manifest['archive']['inventory']['relpath']]
        paths.extend(packed_file(private,fixed,name)[0] for name in names)
        for path in paths:
            if path.is_symlink() or path.resolve(strict=True)!=path:
                raise SnapshotError('D original-recovery reference was redirected')
            records[str(path)]=relocation.signature(path)
    return records


def fence_sha(records):
    return sha(json.dumps(records,sort_keys=True,separators=(',',':')).encode())


def check_fence(records):
    if any(relocation.signature(Path(name))!=sig for name,sig in records.items()):
        raise SnapshotError('D recovery component changed after independent original readback')


def _merged(rows):
    last=None; count=0
    for n,desc in rows:
        if type(n) is not int or n<=0:
            raise SnapshotError('invalid D paper range')
        if isinstance(last,str) and desc==last:
            count+=n; continue
        if count:yield count,last
        count,last=n,desc
    if count:yield count,last


def _read_span(z, name, at, n):
    if z.getinfo(name).file_size<at+n:
        raise SnapshotError('D donor member is too short')
    with z.open(name) as member:
        if at:member.seek(at)
        while n:
            block=member.read(min(BLOCK,n))
            if not block:raise SnapshotError('short D donor span')
            n-=len(block);yield block


def decode(private, binding, *, guard, progress, output=None, verify_target=None):
    """Independent original-file decoder. With no output it still consumes ALL bytes."""
    catalog=load_catalog(private,binding)
    fixed=physical_generation(private,*triple(binding))
    original=inflate(read_blob(private,fixed,'source-index.deflate',INDEX_LIMIT),catalog['index_bytes'],INDEX_LIMIT)
    if sha(original)!=catalog['index_sha256']:
        raise SnapshotError('D recovery index SHA differs')
    if output is not None and (output.resolve(strict=True)!=output or any(output.iterdir())):
        raise SnapshotError('paper reconstruction requires a new empty private directory')
    if verify_target is not None and (output is not None or verify_target.resolve(strict=True)!=verify_target):
        raise SnapshotError('invalid paper reconstruction verification target')
    files=logical=direct=0; exceptions=set(); last=0.; directories=[]; hardlinks={}
    all_names=set()
    def report(force=False):
        nonlocal last
        now=time.monotonic()
        if force or now-last>=3:
            guard(); progress({'stage':'independent_D_paper_originals','files_completed':files,
                'files_total':catalog['files'],'logical_bytes_processed':logical,
                'logical_bytes_total':catalog['logical_bytes']});last=now
    with closing(sqlite3.connect(':memory:')) as db, base_reader(private,DONOR,guard=guard) as (donor,z):
        open_index_image(db,original);del original
        for name,kind,signature,size,digest,state in index_rows(db):
            _safe_name(name);sig=json.loads(signature)
            target=(output or verify_target)/name if output or verify_target else None
            if target is not None:all_names.add(name)
            if kind=='directory':
                if target is not None:
                    directories.append((target,sig))
                    if output:target.mkdir(mode=0o700)
                    elif not stat.S_ISDIR(target.lstat().st_mode):raise SnapshotError('paper restored directory differs')
                continue
            if (kind!='file' or state!='verified' or not stat.S_ISREG(sig[2]) or sig[3]!=size
                    or len(sig)!=9):
                raise SnapshotError('unexpected D paper recovery index member')
            packed._validate_hash(digest,'expected original SHA')
            recipe=catalog['exceptions'].get(name)
            if recipe is None:
                if not _stored(donor,name,size,digest):
                    raise SnapshotError('D donor does not contain the declared original')
                recipe=[[size,'zip']] if size else [];direct+=1
            else:exceptions.add(name)
            at=0; h=hashlib.sha256(); key=(sig[0],sig[1]); alias=False
            if output and sig[8]>1:
                if key in hardlinks:
                    representative, expected = hardlinks[key]
                    if expected!=digest:raise SnapshotError('conflicting original hardlink contents')
                    os.link(representative,target,follow_symlinks=False);alias=True
                else:hardlinks[key]=(target,digest)
            with target.open('xb') if output and not alias else nullcontext(None) as writer:
                for n,desc in _merged(recipe):
                    if n>size-at:raise SnapshotError('D paper recipe exceeds original size')
                    count=0
                    if desc=='zero':
                        if name!='signals.jsonl' or at!=0:raise SnapshotError('unexpected paper sparse interval')
                        while count<n:
                            k=min(BLOCK,n-count);h.update(memoryview(ZERO)[:k]);count+=k;report()
                        if writer:writer.seek(n,os.SEEK_CUR)
                    else:
                        if desc=='zip':blocks=_read_span(z,name,at,n)
                        elif desc=='journal' and name=='signals.jsonl':blocks=signal_spans(z,at,at+n)
                        elif isinstance(desc,dict):blocks=(_part(private,desc,n),)
                        else:raise SnapshotError('unknown paper source segment')
                        for block in blocks:
                            h.update(block);count+=len(block)
                            if writer:writer.write(block)
                            report()
                    if count!=n:raise SnapshotError('incomplete D paper segment')
                    at+=n
                if writer:
                    writer.truncate(size);writer.flush();os.fsync(writer.fileno())
            if at!=size or h.hexdigest()!=digest:
                raise SnapshotError('D reconstruction differs from sealed original SHA: '+name)
            if output:
                os.chown(target,sig[6],sig[7]);os.chmod(target,stat.S_IMODE(sig[2]))
                os.utime(target,ns=(sig[4],sig[4]))
            elif verify_target:
                info=target.lstat()
                if (not stat.S_ISREG(info.st_mode) or info.st_size!=size or stat.S_IMODE(info.st_mode)!=stat.S_IMODE(sig[2])
                        or info.st_mtime_ns!=sig[4] or relocation.digest(target,no_follow=True)!=digest):
                    raise SnapshotError('materialized paper original differs: '+name)
            files+=1;logical+=size;report()
    if (set(catalog['exceptions'])!=exceptions or direct!=catalog['direct_members']
            or files!=catalog['files'] or logical!=catalog['logical_bytes']):
        raise SnapshotError('D paper original namespace or totals differ')
    if output:
        for target,sig in reversed(directories):
            os.chown(target,sig[6],sig[7]);target.chmod(stat.S_IMODE(sig[2]))
            os.utime(target,ns=(sig[4],sig[4]))
        packed._fsync_directory(output)
    if verify_target:
        seen={str((Path(p)/n).relative_to(verify_target)) for p,dirs,names in os.walk(verify_target)
              for n in [*dirs,*names]}
        if seen!=all_names:raise SnapshotError('materialized paper namespace differs')
    report(True)
    return {'snapshot_id':binding['snapshot_id'],'manifest_sha256':binding['manifest_sha256'],
            'source_index_sha256':catalog['index_sha256'],'contract':CONTRACT+'.original-readback',
            'donor':list(DONOR),'physical_D_only':True,'independently_reconstructed_files':files,'independently_reconstructed_bytes':logical,
            'direct_donor_members':direct,'exception_members':len(exceptions),'source_C_payload_reads':0}


def preparation(source, stage, index, dataset, identity, original_inode, original_lock_inode):
    """Narrow adapter to the existing journalled C retire transaction."""
    from stockagent.data_sync.offline_replay_policy import APPROVED_PAPER_REPAIR_CANDIDATES, paper_candidate_full_readback_matches
    status=json.loads(read_stable_bytes(stage.parents[1]/'status.json',maximum=2<<20))
    proof=status.get('D_full_source_readback') or {}
    if (dataset not in APPROVED_PAPER_REPAIR_CANDIDATES or status.get('dataset')!=dataset
            or status.get('source')!=str(source) or status.get('source_identity')!=identity
            or original_inode!=source.stat().st_ino or original_lock_inode!=(source/'.download.lock').stat().st_ino
            or status.get('D_archive_committed') is not True or not paper_candidate_full_readback_matches(status)
            or proof.get('contract')!=CONTRACT+'.original-readback'
            or proof.get('physical_D_only') is not True
            or proof.get('source_index_sha256')!=status['index_sha256']):
        raise SnapshotError('paper retirement lacks its own independently restored originals')
    _identity_index(index,status)
    return {'source_mode':'retained_handoff_C_index','source_root_inode':original_inode,
            'source_index_signature':relocation.signature(index),'preserved_paths':['.download.lock'],
            'files':status['files']+1,'logical_bytes':status['logical_bytes'],
            'identity_sha256':status['D_manifest_sha256']}


def materialize(private, root, resolved, binding, *, progress=None):
    """Use the canonical cache lock/lease; only reveal an fsynced full original tree."""
    from stockagent.data_sync import materialized_cache as cache
    target=cache._target_path(root,binding['dataset'],binding['snapshot_id'])
    directory(target.parent)
    if os.path.lexists(target):raise SnapshotError('unverified paper restore target already exists')
    partial=Path(tempfile.mkdtemp(prefix='.paper-originals-',dir=target.parent))
    decode(private,binding,guard=lambda:None,progress=progress or (lambda e:None),output=partial)
    # Independently read the written tree before READY rather than accepting
    # a decompressor exit or a checksum computed before a target write.
    check_materialization(private,binding,partial)
    if os.path.lexists(target):raise SnapshotError('paper materialization target appeared')
    os.rename(partial,target);packed._fsync_directory(target.parent)
    atomic_write_json(cache._ready_path(root,binding['dataset'],binding['snapshot_id']),{
        'snapshot_id':binding['snapshot_id'],'manifest_sha256':resolved.manifest_sha256,
        'inventory_sha256':resolved.manifest['archive']['inventory']['sha256'],'representation':CONTRACT,
        'verified_at':packed._utc_iso_from_ns(time.time_ns())},durable=True)
    return target


def check_materialization(private,binding,target):
    catalog=load_catalog(private,binding)
    fixed=physical_generation(private,*triple(binding))
    raw=inflate(read_blob(private,fixed,'source-index.deflate',INDEX_LIMIT),catalog['index_bytes'],INDEX_LIMIT)
    if sha(raw)!=catalog['index_sha256']:raise SnapshotError('D materialization index differs')
    seen={str((Path(p)/n).relative_to(target)) for p,dirs,names in os.walk(target)
          for n in [*dirs,*names]}
    hardlinks={}
    with closing(sqlite3.connect(':memory:')) as db:
        open_index_image(db,raw)
        for name,kind,encoded,size,digest,_ in index_rows(db):
            _safe_name(name);path=target/name;sig=json.loads(encoded)
            if name not in seen or path.resolve(strict=True)!=path:raise SnapshotError('paper restored name differs')
            seen.remove(name);info=path.lstat()
            if ((kind=='directory')!=stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode)!=stat.S_IMODE(sig[2])
                    or (info.st_mtime_ns,info.st_uid,info.st_gid)!=(sig[4],sig[6],sig[7])):
                raise SnapshotError('paper restored metadata differs: '+name)
            if kind=='file':
                same=hardlinks.setdefault(tuple(sig[:2]),(info.st_dev,info.st_ino)) if sig[8]>1 else (info.st_dev,info.st_ino)
                if (not stat.S_ISREG(info.st_mode) or info.st_size!=size or same!=(info.st_dev,info.st_ino)
                        or info.st_nlink!=sig[8] or relocation.digest(path,no_follow=True)!=digest):
                    raise SnapshotError('paper restored content or link group differs: '+name)
    if seen:raise SnapshotError('extra files in materialized paper original')
