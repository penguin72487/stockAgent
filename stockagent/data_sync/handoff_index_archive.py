"""Build a source-local E archive from an exact retained handoff index.

This supports C generations that differ from the latest D release. The result
is an intermediate fixed source archive; it is not a published D snapshot.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import io
import json
import os
from pathlib import Path
import stat
import time
import uuid

from stockagent.data_sync import handoff_source_repack as h, packed_snapshots as p
from stockagent.data_sync import stream_repack as s, workspace_relocation as relocation
from stockagent.data_sync.workspace_source_handoff import _same_source_generation
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_metadata import MetadataRows

MAX_SMALL_MEMBER_BYTES = 1024 * 1024
MAX_SOURCE_READ_WORKERS = 64


@contextmanager
def _checkpoint_hints(checkpoint, *, ordered=False):
    """Merge a fixed committed prefix without a SQLite transaction per file.

    The sole archive owner appends only already-consumed names. Once its
    initial committed cursor is exhausted, later source names cannot be in
    that prefix. A sparse checkpoint falls back to the original point lookup.
    """
    if not ordered:
        yield lambda name,size:checkpoint.lookup(name)
        return
    members=checkpoint.ordered_members()
    current=next(members,None)
    last=None;fallback=False
    def lookup(name,size):
        nonlocal current,last,fallback
        key=name.encode('utf-8',errors='surrogatepass')
        if last is not None and key<=last:
            raise SnapshotError('checkpoint source names are not strictly ordered')
        last=key
        if fallback:return checkpoint.lookup(name)
        if current is None:return None
        if current[0]<key:
            raise SnapshotError('checkpoint member is absent from fixed source order')
        if current[0]>key:
            members.close();fallback=True
            return checkpoint.lookup(name)
        if current[2]!=size:
            raise SnapshotError('checkpoint member size differs from fixed source')
        result=current[1];current=next(members,None)
        return result
    try:
        yield lookup
        if not fallback and current is not None:
            raise SnapshotError('checkpoint contains members beyond fixed source')
    finally:
        members.close()


def _sdk_census_byte_cache(source,cache,index,dataset,*,source_overrides,source_selection,preserve_symlinks):
    """Bind the optional byte cache to the original sealed SDK copy and owner.

    The caller has just checked every original source signature. That same
    complete namespace gate runs after packing and before preparation commits.
    Cache bytes always pass their fixed SHA, even when the native writer has
    updated E. This reuses those whole-source gates rather than statting C for
    every cache hit; a miss still follows the original C read path.
    """
    if dataset!='offline-workset-shioaji-sdk' or cache is None:
        return False
    from stockagent.data_sync import shioaji_sdk_migration as sdk,archived_working_sets as working
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    proof=sdk.require_writer()
    if (source_overrides or source_selection is not None or preserve_symlinks
            or source!=working.ensure_source_view(dataset) or cache!=Path(proof['target'])
            or index!=cache.parent/'source-index/files.sqlite'
            or lock_owner_pid(source/'.download.lock')!=os.getpid()
            or relocation.digest(index,no_follow=True)!=proof['source_index_sha256']):
        raise SnapshotError('SDK byte cache lacks its fixed index and original source owner')
    return True


def _indexed_member(row):
    name,_kind,signature,digest,size,_state=row
    expected=json.loads(signature)
    if type(size) is not int or size<0 or size!=expected[3]:
        raise SnapshotError('indexed source size differs')
    return p._SourceEntry(path=name,kind='file',mode=stat.S_IMODE(expected[2]),size=size,sha256=digest)


def _source_member(source, row, original_lock_inode, overrides, source_rebind):
    name, _kind, signature, digest, size, _state = row
    target = source/name
    if target.parent.resolve(strict=True) != target.parent:
        raise SnapshotError('indexed source member parent redirected')
    actual, expected = relocation.signature(target), overrides.get(name, json.loads(signature))
    if ((name == '.download.lock' and actual[1] != original_lock_inode)
            or (name != '.download.lock' and not _same_source_generation(actual, expected, source_rebind))):
        raise SnapshotError('indexed source generation changed before packing')
    if type(size) is not int or size<0 or size!=actual[3]:
        raise SnapshotError('indexed source size changed before packing')
    return p._SourceEntry(path=name, kind='file', mode=stat.S_IMODE(expected[2]),
        size=size, sha256=digest, source_stat=(actual[0],actual[1],actual[3],actual[4],actual[5]))


def _small_source_member(source, row, original_lock_inode, overrides, source_rebind, source_byte_cache=None,
                         source_census_bound=False):
    """Read at most one bounded member, retaining every source and SHA check."""
    entry = (_indexed_member(row) if source_census_bound and row[4]<=MAX_SMALL_MEMBER_BYTES else
             _source_member(source,row,original_lock_inode,overrides,source_rebind))
    if entry.size > MAX_SMALL_MEMBER_BYTES:
        return entry, None, 'direct'  # Large members keep the existing streaming path.
    if source_byte_cache is not None:
        cached = source_byte_cache/entry.path
        try:
            if cached.parent.resolve(strict=True) != cached.parent:
                raise SnapshotError('source byte cache parent redirected')
            cached_entry = p._SourceEntry(path=entry.path,kind='file',mode=entry.mode,
                size=entry.size,sha256=entry.sha256,source_stat=p._source_stat(cached.lstat()))
            with p._open_source_entry(source_byte_cache,cached_entry) as stream:
                payload=b''.join(p._verified_member_blocks(stream,entry.size,entry.sha256,label=entry.path))
        except (OSError,SnapshotError):
            pass  # Mutable cache misses never replace newer values with the old baseline.
        else:
            if entry.source_stat is not None:p._ensure_source_stat(source/entry.path,entry)
            return entry,payload,'cache'
    if entry.source_stat is None:
        entry=_source_member(source,row,original_lock_inode,overrides,source_rebind)
    with p._open_source_entry(source, entry) as stream:
        payload = b''.join(p._verified_member_blocks(stream, entry.size, entry.sha256, label=entry.path))
    return entry, payload, 'fallback' if source_byte_cache is not None else 'direct'


@contextmanager
def _member_stream(source,entry,payload):
    if payload is None:
        with p._open_source_entry(source,entry) as stream:
            yield stream
    else:
        target=source/entry.path
        if entry.source_stat is not None and target.parent.resolve(strict=True)!=target.parent:
            raise SnapshotError('prefetched source member parent redirected')
        if entry.source_stat is not None:p._ensure_source_stat(target,entry)
        with io.BytesIO(payload) as stream:
            yield stream
        if entry.source_stat is not None:p._ensure_source_stat(target,entry)


def _source_streams(source, rows, checkpoint, *, original_lock_inode, overrides, source_rebind,
                    guard, workers=1,source_byte_cache=None,read_metrics=None,source_census_bound=False):
    """Overlap small-file latency while one writer consumes source order.

    SQLite, policy and cancellation checks stay on the caller thread. At most
    twice the worker count is queued; each payload is at most one MiB. No raw
    tree is created. Ordinary source signatures are checked around each
    buffered write. The index-bound SDK cache reuses complete before/after C
    namespace checks and verifies every cached byte against its original SHA.
    """
    if type(workers) is not int or not 1 <= workers <= MAX_SOURCE_READ_WORKERS:
        raise ValueError('source read workers must be between one and 64')
    def candidates():
        with _checkpoint_hints(checkpoint,ordered=source_census_bound) as lookup:
            for row in rows:
                if row[1] == 'file' and lookup(row[0],row[4]) is None:
                    guard()
                    yield row
    def observed(method):
        if read_metrics is not None:
            key={'cache':'cache_hits','fallback':'cache_fallbacks','direct':'direct_reads'}[method]
            read_metrics[key]=read_metrics.get(key,0)+1
    if workers == 1 and source_byte_cache is None:
        for row in candidates():
            entry = _source_member(source, row, original_lock_inode, overrides, source_rebind)
            with p._open_source_entry(source, entry) as stream:
                yield entry, stream
        return
    pending = deque()
    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix='source-pack-read')
    remaining=None
    try:
        remaining = iter(candidates())
        exhausted = False
        while pending or not exhausted:
            while not exhausted and len(pending) < 2 * workers:
                try:
                    row = next(remaining)
                except StopIteration:
                    exhausted = True
                else:
                    pending.append(pool.submit(_small_source_member, source, row,
                        original_lock_inode, overrides, source_rebind,source_byte_cache,source_census_bound))
            if not pending:
                break
            entry, payload,method = pending.popleft().result()
            observed(method)
            guard()
            with _member_stream(source,entry,payload) as stream:
                yield entry,stream
    finally:
        if remaining is not None:remaining.close()
        for future in pending:
            future.cancel()
        pool.shutdown(wait=True, cancel_futures=True)


def prepare(source: Path, stage: Path, dataset: str, identity: str, index: Path, *,
            original_inode: int, original_lock_inode: int, preserved_paths: list[str],
            supplemental_root_lock=False, source_overrides=None, guard=lambda: None, progress=None,
            preserve_internal_symlinks=False, large_member_deflate_workers=1, source_selection=None,
            small_member_read_workers=1,source_byte_cache=None,source_metadata_workers=1):
    source, stage, index = (Path(path).absolute() for path in (source, stage, index))
    dataset = p.validate_slug(dataset, 'dataset')
    identity = p._validate_hash(identity, 'fixed handoff index identity')
    if source_selection is not None:
        from stockagent.data_sync import offline_candidate_selection as selection
        selection.validate(source, index, dataset, source_selection)
    if type(preserve_internal_symlinks) is not bool:
        raise SnapshotError('index archive symlink policy differs')
    if type(large_member_deflate_workers) is not int or not 1 <= large_member_deflate_workers <= s.MAX_PARALLEL_DEFLATE_WORKERS:
        raise SnapshotError('index archive deflate worker count differs')
    if type(small_member_read_workers) is not int or not 1 <= small_member_read_workers <= MAX_SOURCE_READ_WORKERS:
        raise SnapshotError('index archive read worker count differs')
    if type(source_metadata_workers) is not int or not 1<=source_metadata_workers<=16:
        raise SnapshotError('index archive metadata worker count differs')
    if source_byte_cache is not None:
        source_byte_cache=Path(source_byte_cache).absolute()
        if (source_byte_cache.is_symlink() or source_byte_cache.resolve(strict=True)!=source_byte_cache
                or not source_byte_cache.is_dir() or p._paths_overlap(source,source_byte_cache)
                or p._paths_overlap(stage,source_byte_cache)
                or source_byte_cache.stat().st_dev!=stage.parent.stat().st_dev):
            raise SnapshotError('source byte cache is not a separate native workspace directory')
    if p._paths_overlap(source, stage) or stage.is_symlink():
        raise SnapshotError('index archive stage overlaps its original source')
    if (not isinstance(preserved_paths, list) or '.download.lock' not in preserved_paths
            or len(set(preserved_paths)) != len(preserved_paths)):
        raise SnapshotError('index archive protected locks differ')
    for name in preserved_paths:
        if not isinstance(name, str) or p._safe_relative_path(name, 'protected lock').as_posix() != name:
            raise SnapshotError('index archive protected lock path differs')
    stage.mkdir(mode=0o700, parents=True, exist_ok=True)
    if stage.resolve(strict=True) != stage or stat.S_IMODE(stage.stat().st_mode) != 0o700:
        raise SnapshotError('index archive stage is redirected or not private')
    intent = {'contract': s.CONTRACT+'.intent', 'dataset': dataset, 'old_manifest_sha256': identity}
    path = stage/'intent.json'
    if path.exists():
        if path.is_symlink() or json.loads(path.read_text()) != intent:
            raise SnapshotError('index archive stage belongs to another transaction')
    else:
        if any(stage.iterdir()):
            raise SnapshotError('index archive stage is not empty')
        atomic_write_json(path, intent, durable=True)
    guard()
    index_before = relocation.signature(index)
    source_rebind = h._source_index_rebind(source, index, original_inode)
    if (stage/'prepared.json').exists():
        result = s._read_prepared(stage, dataset, identity)
        if (result.get('source_mode') != 'retained_handoff_C_index'
                or result.get('source_root_inode') != original_inode
                or not s._generation_matches(index, result.get('source_index_signature'), index_before)
                or result.get('preserved_paths') != preserved_paths
                or result.get('supplemental_root_lock') is not supplemental_root_lock
                or type(result.get('large_member_deflate_workers', 1)) is not int
                or not 1 <= result.get('large_member_deflate_workers', 1) <= s.MAX_PARALLEL_DEFLATE_WORKERS
                or type(result.get('small_member_read_workers', 1)) is not int
                or not 1 <= result.get('small_member_read_workers', 1) <= MAX_SOURCE_READ_WORKERS
                or type(result.get('source_byte_cache_used',False)) is not bool
                or result.get('preserve_internal_symlinks', False) is not preserve_internal_symlinks
                or result.get('source_generation_overrides', {}) != (source_overrides or {})):
            raise SnapshotError('completed index archive source identity differs')
        if result.get('source_selection') != source_selection:
            raise SnapshotError('completed index archive source selection differs')
        return result
    with closing(h._index_connection(index)) as db, \
            MetadataRows(p._entry_record, p._entry_from_record, memory_rows=p.METADATA_MEMORY_ROWS) as output:
        overrides = h._validated_source_overrides(dataset, db, source_overrides)
        last_scan_report = 0.0
        def scan_report(phase):
            def update(completed, total):
                nonlocal last_scan_report
                guard()
                now = time.monotonic()
                if progress is not None and (completed == 0 or completed == total or now-last_scan_report >= 1):
                    last_scan_report = now
                    progress({'stage': phase, 'inventory_items_completed': completed,
                              'inventory_items_total': total})
            return update
        h._check_source(source, db, original_inode=original_inode, original_lock_inode=original_lock_inode,
                        supplemental_root_lock=supplemental_root_lock, source_rebind=source_rebind,
                        source_overrides=overrides, progress=scan_report('checking_source_namespace'),
                        metadata_workers=source_metadata_workers,
                        preserve_internal_symlinks=preserve_internal_symlinks, source_selection=source_selection)
        cache_census_bound=_sdk_census_byte_cache(source,source_byte_cache,index,dataset,
            source_overrides=source_overrides,source_selection=source_selection,
            preserve_symlinks=preserve_internal_symlinks)
        checkpoint = s._Checkpoint(stage, dataset, identity)
        try:
            s._reset_unfinished(stage, (item['name'] for item in checkpoint.packages))
            query = 'SELECT path,kind,sig,sha,bytes,state FROM files ORDER BY path'
            total_entries = db.execute('SELECT count(*) FROM files').fetchone()[0]
            index_progress = scan_report('indexing_source_inventory')
            index_progress(0, total_entries)
            with _checkpoint_hints(checkpoint,ordered=cache_census_bound) as lookup:
                for processed, (name, kind, signature, digest, size, state) in enumerate(db.execute(query), 1):
                    if p._safe_relative_path(name, 'indexed source member').as_posix() != name:
                        raise SnapshotError('indexed source path differs')
                    signature = json.loads(signature)
                    if (kind not in ({'directory', 'file', 'symlink'} if preserve_internal_symlinks else {'directory', 'file'})
                            or not isinstance(signature, list) or len(signature) != 9):
                        raise SnapshotError('indexed source member metadata differs')
                    if kind == 'file':
                        p._validate_hash(digest, 'fixed source member SHA')
                        if state != 'verified' or type(size) is not int or size != signature[3]:
                            raise SnapshotError('indexed source file was not completely verified')
                    target = None
                    if kind == 'symlink':
                        if state != 'verified' or size != 0:
                            raise SnapshotError('indexed source symlink was not verified')
                        target = h._checked_internal_symlink(source, db, name, digest)
                    item = p._SourceEntry(path=name, kind=kind, mode=stat.S_IMODE(signature[2]),
                        size=size if kind == 'file' else 0, sha256=digest if kind == 'file' else None,
                        target=target)
                    completed = lookup(name,size) if kind == 'file' else None
                    if completed is not None:
                        item.storage = {'kind': 'pack', 'member': name, 'object_sha256': completed}
                    output.append(item)
                    if processed % 1024 == 0 or processed == total_entries:
                        index_progress(processed, total_entries)
            read_metrics={}
            def report(event):
                guard()
                if progress is not None:
                    progress({**event,'source_read_workers':small_member_read_workers,
                        'source_byte_cache_enabled':source_byte_cache is not None,
                        'source_cache_hits':read_metrics.get('cache_hits',0),
                        'source_cache_fallbacks':read_metrics.get('cache_fallbacks',0)})
            builder = s._PackBuilder(stage, output, checkpoint=checkpoint, progress=report,
                                     large_member_deflate_workers=large_member_deflate_workers)
            try:
                with closing(_source_streams(source, db.execute(query), checkpoint,
                        original_lock_inode=original_lock_inode, overrides=overrides,
                        source_rebind=source_rebind, guard=guard, workers=small_member_read_workers,
                        source_byte_cache=source_byte_cache,read_metrics=read_metrics,
                        source_census_bound=cache_census_bound)) as members:
                    for item, stream in members:
                        builder.consume(stream, p._entry_record(item))
                packages = builder.close()
            except BaseException:
                builder.abort()
                raise
            files, logical = db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM files WHERE kind='file'").fetchone()
            if builder.files != files or builder.bytes != logical:
                raise SnapshotError('index archive did not consume all fixed source files')
            h._check_source(source, db, original_inode=original_inode, original_lock_inode=original_lock_inode,
                            supplemental_root_lock=supplemental_root_lock, source_rebind=source_rebind,
                            source_overrides=overrides, progress=scan_report('rechecking_source_namespace'),
                            metadata_workers=source_metadata_workers,
                            preserve_internal_symlinks=preserve_internal_symlinks, source_selection=source_selection)
            if relocation.signature(index) != index_before:
                raise SnapshotError('fixed handoff index changed during packing')
            temporary = stage/('inventory-'+uuid.uuid4().hex+'.partial')
            inventory_progress = scan_report('writing_E_inventory')
            inventory_progress(0, total_entries)
            digest = p._write_inventory(temporary, output,
                progress=lambda completed: inventory_progress(completed, total_entries))
            inventory = stage/('inventory-'+digest+'.jsonl.gz')
            os.rename(temporary, inventory)
            p._fsync_directory(stage)
        finally:
            checkpoint.close()
        checkpoint_path = s._safe_stage_file(stage, 'checkpoint.sqlite')
        body = {'contract': s.CONTRACT+'.prepared', 'dataset': dataset,
            'old_manifest_sha256': identity, 'old_snapshot_id': 'handoff-index-'+identity[:24],
            'packages': packages, 'inventory': {'sha256': digest, 'name': inventory.name,
                'bytes': inventory.stat().st_size, 'E_signature': s._signature(inventory)},
            'resume_index': {'name': checkpoint_path.name, 'bytes': checkpoint_path.stat().st_size,
                             'E_signature': s._signature(checkpoint_path)},
            'files': files, 'logical_bytes': logical, 'source_member_sha_streamed': True,
            'small_member_read_workers': small_member_read_workers,
            'source_metadata_workers':source_metadata_workers,
            'source_byte_cache_used':source_byte_cache is not None,
            'source_byte_cache_bound_to_index':cache_census_bound,
            'destination_independent_readback': False, 'raw_extraction_tree_created': False,
            'source_mode': 'retained_handoff_C_index', 'source_root_inode': original_inode,
            'source_index_signature': index_before, 'preserved_paths': preserved_paths,
            'supplemental_root_lock': supplemental_root_lock, 'observed_at_epoch': time.time()}
        if overrides:
            body['source_generation_overrides'] = overrides
            from stockagent.data_sync import research_hardlink_generation as research
            if dataset in research.DATASETS:
                body['source_generation_override_policy'] = research.CONTRACT
        if source_selection is not None:
            body['source_selection'] = source_selection
        if preserve_internal_symlinks:
            body['preserve_internal_symlinks'] = True
        if large_member_deflate_workers != 1:
            body['large_member_deflate_workers'] = large_member_deflate_workers
        body['identity_sha256'] = s._identity(body)
        atomic_write_json(stage/'prepared.json', body, durable=True)
        return body
