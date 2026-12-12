"""Read the reviewed close candidate from its three fixed D generations."""
from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
import time

from stockagent.data_sync import offline_candidate as candidate, offline_candidate_selection as selection
from stockagent.data_sync import packed_snapshots as packed, workspace_volume
from stockagent.data_sync.completed_forward_capacity import reserve_capacity
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.stream_repack import _identity

CONTRACT = 'stockagent.offline_close_composite_reader.v1'
SIGNAL_DATASET = 'tw-paper-closed-signal-recovery'


def _fixed(private, dataset, descriptor):
    resolved = packed.resolve_packed_pin(private, candidate._pin_path(dataset), expected_dataset=dataset)
    if (descriptor['dataset'] != dataset or resolved.manifest_sha256 != descriptor['manifest_sha256']
            or resolved.manifest['snapshot_id'] != descriptor['snapshot_id']):
        raise SnapshotError('close composite pin differs from its fixed version')
    return resolved


def _parts(private, reader):
    previous = reader['source_selection']['predecessor_readers']
    independent, signal = previous['partial_reader'], previous['signal_reader']
    candidate.require_reader(private, selection.DATASET, independent)
    candidate.require_reader(private, selection.PARENT, reader)
    return {'independent':_fixed(private, selection.DATASET, independent),
            'aliases':_fixed(private, selection.PARENT, reader),
            'signal':_fixed(private, SIGNAL_DATASET, signal)}, signal


def _files(private, fixed):
    with packed._open_inventory(private, fixed.manifest) as rows:
        packed._validate_inventory(fixed.manifest, rows, retain_object_members=False)
        return {row['path']:row for row in rows if row['kind']=='file' and row['path']!='.download.lock'}


def _namespace(private, parts, signal):
    files, digest = {}, hashlib.sha256()
    for role in ('independent', 'aliases'):
        for name, row in _files(private, parts[role]).items():
            if name == selection.CLOSED_SIGNAL or name in files:
                raise SnapshotError('close composite component paths overlap')
            files[name] = role, row
    files[selection.CLOSED_SIGNAL] = 'signal', {'size':signal['logical_bytes'], 'sha256':signal['logical_sha256']}
    for name, (role, row) in sorted(files.items()):
        digest.update(json.dumps([name, role, row['size'], row['sha256']], ensure_ascii=False,
                                 separators=(',', ':')).encode()+b'\n')
    return files, digest.hexdigest()


def _check_source_index(index, files, role):
    with closing(sqlite3.connect(f'file:{index}?mode=ro', uri=True)) as db:
        expected = {name:(size, sha) for name, size, sha in db.execute(
            "SELECT path,bytes,sha FROM files WHERE kind='file' AND path!='.download.lock' AND state='verified'")}
    actual = {name:(row['size'], row['sha256']) for name, (part, row) in files.items() if part==role}
    if actual != expected:
        raise SnapshotError('close composite D members differ from the original fixed source index')


def _generations(private, parts):
    members = {fixed.manifest_path for fixed in parts.values()}
    for fixed in parts.values():
        archive = fixed.manifest['archive']
        for row in (archive['inventory'], *archive['objects']):
            members.add(packed._read_object_path(private, row['relpath'], 'close composite input'))
    signatures = {}
    for path in sorted(members):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or path.resolve(strict=True)!=path:
            raise SnapshotError('close composite D member is redirected')
        signatures[str(path)] = list(packed._source_stat(info))
    return signatures


def verify(private, source, index, reader, *, guard, progress):
    """Verify every original in the unified namespace without writing raw signals."""
    from scripts.verify_tw_closed_signal_prefix import reconstruct_fixed

    scope = reader['source_selection']
    selection.validate(source, index, selection.PARENT, scope)
    parts, signal = _parts(private, reader)
    files, namespace = _namespace(private, parts, signal)
    _check_source_index(index, files, 'aliases')
    previous = index.parent.parent.parent/selection.DATASET/'source-index/files.sqlite'
    _check_source_index(previous, files, 'independent')
    signal_control = json.loads(read_stable_bytes(source/(selection.CLOSED_SIGNAL+'.cold-restore.json'), maximum=128*1024))
    meta = signal_control['selection']['original_metadata']
    if (not isinstance(meta,dict) or type(meta.get('mode')) is not int or not 0<=meta['mode']<=0o777
            or type(meta.get('mtime_ns')) is not int or meta['mtime_ns']<=0):
        raise SnapshotError('close composite signal original metadata differs')
    before = _generations(private, parts)
    native = private == Path('/srv/stockagent-packed/.local-state/private-history')
    total_bytes = sum(row['size'] for _, row in files.values())
    done_files = done_bytes = 0
    last = 0.
    def report(count=0, size=0, *, force=False):
        nonlocal last
        guard()
        now = time.monotonic()
        if force or now-last>=5:
            last = now
            progress({'stage':'verifying_D_closed_ledger_aliases', 'files_completed':done_files+count,
                'files_total':len(files), 'logical_bytes_processed':done_bytes+size,
                'logical_bytes_total':total_bytes})
    report(force=True)
    for role in ('independent', 'aliases'):
        fixed = parts[role]
        def decoded(event):
            if event.get('stage') == 'reconstruct-original-files':
                report(min(event.get('completed_items',0), fixed.manifest['source']['files']-1),
                       event.get('completed_bytes',0))
            else:
                guard()
        receipt = packed.verify_packed_snapshot(private, fixed, reconstruct_all=True,
            d_primary_native_pack_reads=native, progress=decoded)
        if (receipt.get('independently_reconstructed_files')!=fixed.manifest['source']['files']
                or receipt.get('independently_reconstructed_bytes')!=fixed.manifest['source']['logical_bytes']):
            raise SnapshotError('close composite did not decode every fixed D original')
        rows = [row for name,(part,row) in files.items() if part==role]
        done_files += len(rows)
        done_bytes += sum(row['size'] for row in rows)
        report(force=True)
    proof = reconstruct_fixed(signal['logical_bytes'], signal['logical_sha256'],
        fixed_version=(signal['snapshot_id'], signal['manifest_sha256']), progress=lambda size, _total:report(size=size))
    if (proof.get('independent_D_to_E_decode') is not True or proof.get('raw_materialized') is not False
            or proof.get('logical_prefix_sha256')!=signal['logical_sha256']
            or proof.get('logical_prefix_bytes')!=signal['logical_bytes']):
        raise SnapshotError('close composite signal prefix readback differs')
    if _generations(private, parts)!=before:
        raise SnapshotError('close composite D generation changed during readback')
    report(1, signal['logical_bytes'], force=True)
    result = {'contract':CONTRACT, 'state':'fixed_composite_verified', 'dataset':selection.PARENT,
        'reader_handoff':reader, 'namespace_sha256':namespace, 'files':len(files), 'logical_bytes':total_bytes,
        'signal_metadata':meta, 'signal_readback':proof, 'fixed_D_generations':before,
        'observed_at_epoch':time.time()}
    return {**result, 'identity_sha256':_identity(result)}


def require(private, description, reader, *, parts=None, check_generations=True):
    if (description.get('contract')!=CONTRACT or description.get('state')!='fixed_composite_verified'
            or description.get('dataset')!=selection.PARENT or description.get('reader_handoff')!=reader
            or description.get('identity_sha256')!=_identity({k:v for k,v in description.items() if k!='identity_sha256'})):
        raise SnapshotError('close composite reader evidence differs')
    if parts is None:
        parts, _ = _parts(private, reader)
    if check_generations and description['fixed_D_generations']!=_generations(private, parts):
        raise SnapshotError('close composite D objects changed after verification')
    return parts


def restore(private, workspace, description, *, member=None):
    """Resolve the verified namespace, with bounded materialization for a requested file."""
    from scripts.verify_tw_closed_signal_prefix import reconstruct_fixed

    reader = description['reader_handoff']
    with packed._try_publication_lock(private/'.local-state/locks/publish-retention-global.lock', shared=True):
        # C retirement requires the exact verified stat generation. An on-demand
        # read can run after a remount: fixed pins, inventory SHA and member SHA
        # still bind the contents. Use the current generations for the read fence.
        parts = require(private, description, reader, check_generations=False)
        before = _generations(private, parts)
        signal = reader['source_selection']['predecessor_readers']['signal_reader']
        files, digest = _namespace(private, parts, signal)
        if (digest!=description['namespace_sha256'] or len(files)!=description['files']
                or sum(row['size'] for _, row in files.values())!=description['logical_bytes']):
            raise SnapshotError('close composite reader namespace differs')
        result = {'contract':CONTRACT, 'state':'fixed_composite_verified', 'namespace_sha256':digest,
                  'files':len(files), 'logical_bytes':description['logical_bytes'],
                  'fixed_versions':{key:value.manifest_sha256 for key,value in parts.items()}}
        if member is None:
            return result
        if packed._safe_relative_path(member, 'close composite member').as_posix()!=member or member not in files:
            raise SnapshotError('close composite member is outside the fixed namespace')
        role, row = files[member]
        config = workspace_volume.configuration()
        workspace_volume.check(c=config)
        if workspace!=Path(config['mount_point']):
            raise SnapshotError('close composite restore requires the enrolled workspace')
        root = workspace/'restore/offline-candidates'
        controls = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
        for path in (root, controls):
            if path.resolve()!=path:
                raise SnapshotError('close composite restore location is redirected')
            path.mkdir(mode=0o700,parents=True,exist_ok=True)
        native = private==Path('/srv/stockagent-packed/.local-state/private-history')
        scratch = max((item['bytes'] for item in parts[role].manifest['archive']['objects']
                       if item['kind']=='pack'),default=0) if native and role!='signal' else 0
        growth = row['size']+scratch+64*1024**2
        with reserve_capacity(controls,key=hashlib.sha256(f'{digest}:{member}'.encode()).hexdigest(),
                maximum_growth_bytes=growth,capacity_bytes=2**63-1,minimum_free_bytes=config['minimum_free_bytes']) as lease:
            workspace_volume.admit(growth+lease['other_reserved_growth_bytes'],c=config)
            with tempfile.TemporaryDirectory(prefix='closed-composite-',dir=root) as tmp:
                target = Path(tmp)/'member'
                if role=='signal':
                    with target.open('xb') as output:
                        reconstruct_fixed(row['size'], row['sha256'],
                            fixed_version=(signal['snapshot_id'],signal['manifest_sha256']),output=output)
                        output.flush()
                        os.fsync(output.fileno())
                    meta = description['signal_metadata']
                    target.chmod(meta['mode'])
                    os.utime(target, ns=(meta['mtime_ns'],meta['mtime_ns']))
                else:
                    packed._materialize_indexed_files(private,parts[role].manifest,[row],lambda _row:target,
                        d_primary_native_blob_reads=native,d_primary_native_pack_reads=native,durable=True,
                        on_copy=None,durability_queue=None)
                if _generations(private, parts) != before:
                    raise SnapshotError('close composite D objects changed during member read')
                output_dir = Path(tempfile.mkdtemp(prefix='restored-close-member-',dir=root))
                output = output_dir/Path(member).name
                os.link(target,output,follow_symlinks=False)
                result.update(member=member,target=str(output),bytes=row['size'],sha256=row['sha256'])
                atomic_write_json(output_dir/'READY.json',result,durable=True)
                return result
