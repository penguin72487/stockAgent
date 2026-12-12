"""Read current D manifest metadata without scanning or opening data payloads.

Object names and content identities are separate totals. Neither is allocated
disk usage, a recovery proof, or permission to remove a referenced object.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timezone
import hashlib
from functools import lru_cache
import json
import math
import os
from pathlib import Path
import stat
import gzip
import threading
from collections import deque
import time

from stockagent.data_sync import packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError

CONTRACT = 'stockagent.d_pack_layout_inventory.v1'
MAX_DATASETS = 20_000
MAX_MANIFESTS = 100_000
MAX_DOCUMENT_BYTES = 32*1024**2
CACHE_CONTRACT = CONTRACT+'.metadata-cache.v1'
CACHE_TTL_SECONDS = 6*3600
MAX_CACHE_BYTES = 64*1024**2


def _bounded_map(function, jobs, *, workers, prefix, ordered=True):
    """Keep at most two jobs per worker queued; cancel unstarted IO on exit."""
    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix=prefix)
    pending = deque()
    iterator = iter(jobs)
    def submit():
        try:
            job=next(iterator)
        except StopIteration:
            return
        pending.append(pool.submit(function,job))
    try:
        for _ in range(workers*2):
            submit()
        while pending:
            future=pending.popleft() if ordered else next(iter(wait(pending,return_when=FIRST_COMPLETED)[0]))
            if not ordered:
                pending.remove(future)
            yield future.result()
            submit()
    finally:
        for future in pending:
            future.cancel()
        pool.shutdown(wait=True, cancel_futures=True)


def _digest(value):
    return hashlib.sha256(p._canonical_json_bytes(value)).hexdigest()


def _cache_validator_identity():
    from stockagent.data_sync import repack_generation_evidence, stream_repack, testing_disposition
    # Classification depends on the shared format proof. Scheduling registry,
    # retry and fairness changes do not change immutable layout observations.
    return hashlib.sha256(b''.join(Path(module.__file__).read_bytes()
        for module in (p,repack_generation_evidence,stream_repack,testing_disposition))
        + Path(__file__).read_bytes() + p._canonical_json_bytes(_testing_policy())).hexdigest()


def _testing_policy():
    from stockagent.data_sync.testing_disposition import DEFAULT_POLICY, load_policy
    try:
        return load_policy(DEFAULT_POLICY)
    except (OSError, ValueError, TypeError, KeyError, SnapshotError):
        return None  # Unknown policy never excuses missing source objects.


def _manifest_discarded(manifest, policy):
    from stockagent.data_sync.testing_disposition import manifest_discarded
    return policy is not None and manifest_discarded(manifest, policy)


def _metadata_generation(paths, *, guard=lambda:None):
    result = []
    for index,path in enumerate(paths):
        if index % 64 == 0:
            guard()
        value = path.lstat()
        if not stat.S_ISREG(value.st_mode):
            raise SnapshotError('layout metadata generation is not a regular file')
        result.append([path.name,value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,value.st_ctime_ns])
    return result


def _cached_observation(path, *, now):
    try:
        if path.is_symlink():
            return None
        with path.open('rb') as source:
            before = os.fstat(source.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                    or before.st_mode & 0o077 or before.st_size > MAX_CACHE_BYTES):
                return None
            with gzip.GzipFile(fileobj=source) as stream:
                raw = stream.read(MAX_CACHE_BYTES+1)
            after = os.fstat(source.fileno())
        signature = lambda row:(row.st_dev,row.st_ino,row.st_size,row.st_mtime_ns,row.st_ctime_ns)
        if (len(raw)>MAX_CACHE_BYTES or signature(before)!=signature(after)
                or signature(after)!=signature(path.lstat())):
            return None
        value = json.loads(raw)
        if not isinstance(value,dict):
            return None
        identity = value.pop('identity_sha256',None)
        stamp = value.get('observed_at_epoch')
        if (value.get('contract') == CACHE_CONTRACT and isinstance(value.get('binding'), dict)
                and type(stamp) in (int,float) and 0 <= now-stamp <= CACHE_TTL_SECONDS
                and identity == _digest(value) and isinstance(value.get('rows'),list)
                and len(value['rows']) <= MAX_MANIFESTS):
            return value
    except (OSError,ValueError,KeyError,TypeError,EOFError):
        pass  # A disposable observation cache never replaces source checks.
    return None


def _cached_rows(path, binding, *, now):
    value = _cached_observation(path, now=now)
    return value['rows'] if value is not None and value['binding'] == binding else None


def cached_encoded_footprint(layout, cache_root, cold, *, now, dataset_output=None, history_output=None,
                             sparse_output=None):
    """Historical per-namespace measurements during an active cold writer.

    The namespace roster comes from the last completed census. Observation
    times stay unchanged; this has no current head, presence or recovery claim.
    """
    from stockagent.data_sync.archive_footprint import EncodedFootprint
    roster = layout.get('dataset_inventory')
    if (layout.get('contract') != CONTRACT+'.presence' or
            (layout.get('incomplete_datasets') != 0 and history_output is None)
            or not isinstance(roster, list) or len(roster) != layout.get('dataset_count')
            or not 0 < len(roster) <= MAX_DATASETS or cache_root.resolve(strict=True) != cache_root):
        return None
    info = cache_root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        return None
    footprint = EncodedFootprint()
    dates = []
    for row in roster:
        name = p.validate_slug(row['dataset'], 'cached archive namespace')
        authority = row['authority']
        if authority not in ('public','private'):
            raise SnapshotError('cached archive authority differs')
        cached = _cached_observation(cache_root/f'{authority}-{name}.json.gz', now=now)
        if cached is None:
            continue
        binding = cached['binding']
        if ((binding.get('cold_root'), binding.get('authority'), binding.get('dataset')) != (str(cold),authority,name)
                or any((r['authority'],r['dataset']) != (authority,name) for r in cached['rows'])):
            raise SnapshotError('cached archive observation belongs to a different source')
        footprint.observe_namespace(cached['rows'])
        dates.append(cached['observed_at_epoch'])
    if not dates:
        return None
    if dataset_output is not None:
        dataset_output.update(footprint.namespaces)
    if history_output is not None:
        history_output.update(footprint.history_attribution())
    if sparse_output is not None:
        sparse_output.extend(footprint.sparse_current_packs())
    iso = lambda stamp: datetime.fromtimestamp(stamp, timezone.utc).isoformat()
    result = footprint.summary(observed_at=iso(max(dates)), incomplete=len(roster)-len(dates))
    result.update(earliest_observation_utc=iso(min(dates)), basis='individual_namespace_receipts',
                  roster_observed_at_utc=layout['observed_at_utc'],
                  roster_incomplete_namespaces=layout['incomplete_datasets'])
    return result


def _store_rows(path, binding, rows, *, expected_device):
    if (path.parent.resolve(strict=True) != path.parent or path.parent.stat().st_dev != expected_device):
        raise SnapshotError('layout metadata cache volume changed')
    estimate = sum(1024+sum(256+len(item['relpath']) for item in row['objects']) for row in rows)
    if estimate > MAX_CACHE_BYTES:
        return
    value = {'contract':CACHE_CONTRACT,'binding':binding,'rows':rows,
             'observed_at_epoch':time.time(),'payloads_read':False,'retirement_authorized':False}
    value['identity_sha256'] = _digest(value)
    raw = p._canonical_json_bytes(value)
    if len(raw) <= MAX_CACHE_BYTES:
        from stockagent.data_sync.desync_snapshots import atomic_write_bytes
        atomic_write_bytes(path,gzip.compress(raw,compresslevel=1,mtime=0),mode=0o600)


DATASET_COUNTERS = ('new_versions', 'old_versions', 'unconfirmed_versions',
                    'D_names', 'D_reference_bytes', 'E_names', 'E_reference_bytes',
                    'missing_names', 'unavailable_names', 'current_missing_names')


def dataset_inventory(observed, measured):
    """Reuse the fixed manifest census and name observations; perform no IO.

    Dataset reference lengths overlap when packages are shared. They are not
    physical allocation, a content verification or retirement permission.
    """
    datasets = {}
    current = {}
    dispositions, quarantines = {}, {}
    def entry(authority, name):
        return datasets.setdefault((authority, name), {'authority': authority, 'dataset': name,
            **dict.fromkeys(DATASET_COUNTERS, 0)})
    for manifest in observed.get('manifests', []):
        key = manifest['authority'], manifest['dataset']
        row = entry(*key)
        layout = manifest['layout']
        row[{'new': 'new_versions', 'old': 'old_versions'}.get(layout, 'unconfirmed_versions')] += 1
        dispositions.setdefault(key, []).append(manifest.get('testing_disposition') is True)
        quarantines.setdefault(key, []).append(manifest.get('quarantine_history') is True)
        if manifest['current']:
            current.setdefault(key, set()).add(layout)
    presence = {(item['authority'], item['relative']): item for item in measured['objects']}
    for item in observed['objects']:
        found = presence[(item['authority'], item['relative'])]
        state = found['state']
        for name in item.get('datasets', []):
            row = entry(item['authority'], name)
            if state in {'present', 'placed_on_E'}:
                tier = 'D' if state == 'present' else 'E'
                row[tier+'_names'] += 1
                row[tier+'_reference_bytes'] += item['bytes']
            elif state == 'missing':
                row['missing_names'] += 1
                row['current_missing_names'] += int(item.get('current_reference') is True)
            else:
                row['unavailable_names'] += 1
    for key, row in datasets.items():
        kinds = current.get(key, set())
        row['current_layout'] = next(iter(kinds)) if len(kinds) == 1 else 'mixed' if kinds else 'no_head'
        row['remaining_reason'] = (
            'authorized_testing_record' if all(dispositions.get(key, [False])) else
            'quarantine_history' if not kinds and all(quarantines.get(key, [False])) else
            'source_objects_missing' if row['current_missing_names'] else
            'multiple_current_heads' if row['current_layout'] == 'mixed' else
            'retained_without_head' if not kinds else
            'layout_pending' if row['current_layout'] != 'new' else None)
    for error in observed.get('errors', []):
        key = error.get('authority'), error.get('dataset')
        if key[0] in {'public', 'private'} and isinstance(key[1], str):
            row = entry(*key)
            row.update(current_layout='unobserved', **dict.fromkeys(DATASET_COUNTERS))
            row['remaining_reason'] = ('observation_busy' if error.get('error_type') == 'PackedPublicationBusy'
                                       else 'observation_failed')
    return [datasets[key] for key in sorted(datasets)]


REMAINING_REASONS = {
    'authorized_testing_record': ('已授權處置的測試紀錄', '保留處置清冊；不重新下載已授權丟棄的測試內容'),
    'quarantine_history': ('隔離歷史封存', '保留來源診斷與封存；不自動建立正式 head'),
    'source_objects_missing': ('現行封存缺少來源物件', '依固定 SHA／長度查找來源副本；其他資料集照常執行'),
    'multiple_current_heads': ('多個現行 head 尚待交接', '由原來源與 reader owner 核對各版本獨有資料及使用狀態'),
    'retained_without_head': ('保留版本尚無現行 head', '由原發布 owner 確認用途；不從時間戳自行選定主版本'),
    'layout_pending': ('等待原排程轉換封裝', '沿原串流封裝與回收排程處理；使用中的舊版本保留'),
    'observation_busy': ('發布者忙碌，待重新盤點', '原盤點先延後此項，釋放 owner 後有限重試'),
    'observation_failed': ('清冊仍待確認', '保留原盤點錯誤；由原 observer 重試與回報'),
}


def public_remaining_summary(rows):
    """Reasons are source observations, never deletion or recovery authority."""
    if not isinstance(rows, list) or len(rows) > MAX_DATASETS:
        return []
    counts = dict.fromkeys(REMAINING_REASONS, 0)
    for row in rows:
        if isinstance(row, dict) and row.get('remaining_reason') in counts:
            counts[row['remaining_reason']] += 1
    return [{'reason': reason, 'label': label, 'datasets': counts[reason], 'next_action': action,
             'completion_at_utc': None, 'eta_state': 'not_applicable' if reason in {
                 'authorized_testing_record', 'quarantine_history'} else 'dependency_unknown'}
            for reason, (label, action) in REMAINING_REASONS.items() if counts[reason]]


def public_dataset_groups(rows):
    """Group by the existing safe source vocabulary, never private identities."""
    from stockagent.data_sync.storage_progress import source_subject, SUBJECTS
    if not isinstance(rows, list) or len(rows) > MAX_DATASETS:
        return []
    groups = {}
    for row in rows:
        if not isinstance(row, dict) or row.get('authority') not in {'public', 'private'}:
            return []
        subject = source_subject(row.get('dataset'))
        if subject not in SUBJECTS:
            return []
        group = groups.setdefault(subject, {'id': subject, 'label': SUBJECTS[subject], 'datasets': 0,
            'current_new_datasets': 0, 'current_old_datasets': 0, 'current_pending_datasets': 0,
            'unobserved_datasets': 0, **dict.fromkeys(DATASET_COUNTERS, 0)})
        group['datasets'] += 1
        layout = row.get('current_layout')
        if layout == 'unobserved':
            group['unobserved_datasets'] += 1
            continue
        if any(type(row.get(k)) is not int or not 0 <= row[k] < 2**53 for k in DATASET_COUNTERS):
            return []
        group[{'new': 'current_new_datasets', 'old': 'current_old_datasets'}.get(
            layout, 'current_pending_datasets')] += 1
        for key in DATASET_COUNTERS:
            group[key] += row[key]
    return [groups[key] for key in sorted(groups)]


def public_status(value, *, now):
    """Publish aggregate names/lengths only, never private source identities."""
    from stockagent.data_sync.archive_footprint import public_footprint
    if not isinstance(value, dict) or value.get('contract') != CONTRACT+'.presence':
        return None
    try:
        observed = datetime.fromisoformat(value['observed_at_utc'])
        if observed.tzinfo is None or observed.timestamp() > now+120:
            return None
    except (ValueError, TypeError, KeyError):
        return None
    def count(value):
        return value if type(value) is int and 0 <= value < 2**53 else None
    labels={'new_only':'新封裝','old_only':'舊封裝',
            'shared_old_new':'新舊共用','unconfirmed':'增量／混合待確認'}
    groups=value.get('groups')
    if not isinstance(groups, dict) or set(groups) != set(labels):
        return None
    rows=[]
    for name,label in labels.items():
        row=groups[name]
        if not isinstance(row, dict):
            return None
        clean={key:count(row.get(key)) for key in ('present_names','present_name_bytes',
            'placed_on_E_names','placed_on_E_name_bytes','missing_names','other_names')}
        if any(number is None for number in clean.values()):
            return None
        rows.append({'id':name,'label':label,**clean})
    return {'observed_at_utc':observed.isoformat(),'stale':now-observed.timestamp()>12*3600,
        'encoded_footprint':public_footprint(value.get('encoded_footprint'),
            observed_at=value.get('layout_observed_at_utc'), incomplete=value.get('incomplete_datasets')),
        'groups':rows,'incomplete_datasets':count(value.get('incomplete_datasets')),
        'dataset_count':count(value.get('dataset_count')),
        'present_allocated_bytes_hardlinks_once':count(value.get('present_allocated_bytes_hardlinks_once')),
        'dataset_groups':public_dataset_groups(value.get('dataset_inventory')),
        'remaining_summary':public_remaining_summary(value.get('dataset_inventory')),
        'scope':'non_atomic_observed_names_not_disk_usage_or_recovery',
        'retirement_authorized':False,'payload_SHA_verified':False}


def public_progress(value, *, now):
    """Only a phase heartbeat; never refresh the last completed inventory."""
    if not isinstance(value,dict) or value.get('contract') != CONTRACT+'.progress':
        return None
    state=value.get('state')
    if state not in {'metadata','presence','completed','waiting_priority','waiting_owner','failed'}:
        return None
    try:
        observed=datetime.fromisoformat(value['observed_at_utc'])
        if observed.tzinfo is None or observed.timestamp()>now+120:
            return None
    except (KeyError,ValueError,TypeError):
        return None
    def count(key):
        number=value.get(key)
        return number if type(number) is int and 0 <= number < 2**53 else None
    done,total=count('completed_items'),count('total_items')
    if done is not None and total is not None and done>total:
        done=total=None
    resume=None
    if state=='waiting_priority':
        try:
            target=datetime.fromisoformat(value['work_not_before_utc'])
            if target.tzinfo is not None and now<target.timestamp()<=observed.timestamp()+86400:
                resume=target.isoformat()
        except (KeyError,ValueError,TypeError):
            pass
    if state in {'metadata','presence'} and now-observed.timestamp()>180:
        state='stale'
    elif state=='waiting_priority' and resume is None:
        state='waiting_retry'
    return {'state':state,'observed_at_utc':observed.isoformat(),
        'phase':value.get('phase') if value.get('phase') in {'metadata','presence','completed'} else None,
        'completed_items':done,'total_items':total,'metadata_cache_hits':count('metadata_cache_hits'),
        'work_not_before_utc':resume,'completion_at_utc':None,
        'scope':'layout_metadata_and_name_presence_only','retirement_authorized':False}


def _direct_layout(root: Path, workspace: Path, name: str, manifest: dict, *, include_inherited=False) -> bool:
    """Verify direct encodings, plus bounded inheritance for current heads only.

    Historical rows keep the cheap direct check. Current increments may use
    the original planner's bounded proof through fixed base manifests;
    declared layout or reuse counters alone never prove an old object's origin.
    """
    archive = manifest['archive']
    if archive.get('new_pack_layout') != 'source-dataset-v1':
        return False
    if archive.get('reused_files') != 0 or archive.get('external_reused_files', 0):
        if not include_inherited:
            return False
        from stockagent.data_sync.repack_generation_evidence import source_layout_confirmed
        return source_layout_confirmed(root, name, manifest, workspace=workspace)
    selection = manifest['source'].get('selection') or {}
    if not isinstance(selection, dict):
        return False
    if not selection.get('retained_source_contract') and not selection.get('incremental_base'):
        return True
    from stockagent.data_sync import repack_generation_evidence as evidence, stream_repack
    old = manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256')
    try:
        p._validate_hash(old, 'layout original manifest')
        prepared = stream_repack._prepared_metadata(workspace/'migration/stream-source-repack-v1'/name/old, name, old)
        evidence.transition(root, workspace, name, old_sha=old, old_id=prepared['old_snapshot_id'],
            new_sha=hashlib.sha256(p._canonical_json_bytes(manifest)).hexdigest(), new_id=manifest['snapshot_id'],
            private=root.name == 'private-history' and root.parent.name == '.local-state',
            files=manifest['source']['files'], logical_bytes=manifest['source']['logical_bytes'],
            current_manifest=manifest)
        return True
    except (OSError, ValueError, TypeError, KeyError, SnapshotError):
        return False


def _read(path: Path) -> dict:
    if path.is_symlink():
        raise SnapshotError('layout inventory metadata redirected')
    with path.open('rb') as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_DOCUMENT_BYTES:
            raise SnapshotError('layout inventory metadata is not bounded regular data')
        raw = stream.read(MAX_DOCUMENT_BYTES+1)
        after = os.fstat(stream.fileno())
    identity = lambda row: (row.st_dev, row.st_ino, row.st_size, row.st_mtime_ns, row.st_ctime_ns)
    if (len(raw) > MAX_DOCUMENT_BYTES or identity(before) != identity(after)
            or identity(after) != identity(path.stat(follow_symlinks=False))):
        raise SnapshotError('layout inventory metadata changed')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise SnapshotError('layout inventory metadata is not an object')
    return value


def _directory_generation(path: Path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISDIR(info.st_mode) or path.resolve(strict=True) != path:
        raise SnapshotError('layout inventory directory redirected')
    return info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns


@contextmanager
def _authority_read(root: Path, *, wait_seconds, guard):
    """Yield briefly to a publisher without holding any partially acquired owner."""
    deadline = time.monotonic()+wait_seconds
    while True:
        owners = ExitStack()
        try:
            guard()
            owners.enter_context(p._try_publication_lock(
                root/'.local-state/locks/publish-retention-global.lock', shared=True))
        except p.PackedPublicationBusy:
            owners.close()
            remaining = deadline-time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(.25, remaining))
        except BaseException:
            owners.close()
            raise
        else:
            break
    try:
        yield
    finally:
        owners.close()


def collect(cold: Path, workspace: Path, *, workers=4, progress=lambda _event: None,
            layout_check=None, guard=lambda:None, cache_root: Path | None=None,
            authority_wait_seconds=0, authority_retry_passes=0, admission_guard=lambda:None,
            observe_namespace=None) -> dict:
    """Classify fixed public/private manifests under each original dataset lock.

    Gate the observation at the global owner, then release it. Inspecting a
    large dataset may take minutes and must leave global retirement runnable.
    Recheck per-dataset namespace generations before publishing observations.
    """
    if type(workers) is not int or not 1 <= workers <= 4:
        raise SnapshotError('layout inventory concurrency must be bounded')
    if (type(authority_wait_seconds) not in (int, float) or not math.isfinite(authority_wait_seconds)
            or not 0 <= authority_wait_seconds <= 60):
        raise SnapshotError('layout inventory authority wait must be bounded')
    if type(authority_retry_passes) is not int or not 0 <= authority_retry_passes <= 2:
        raise SnapshotError('layout inventory authority retries must be bounded')
    cold, workspace = Path(cold).absolute(), Path(workspace).absolute()
    if cold.is_symlink() or cold.resolve(strict=True) != cold:
        raise SnapshotError('layout inventory D root redirected')
    guard()
    validator = None
    cache_device = None
    if cache_root is not None:
        if layout_check is not None:
            raise SnapshotError('custom layout validators cannot reuse the source metadata cache')
        cache_root = Path(cache_root).absolute()
        if not cache_root.is_relative_to(workspace/'verify'):
            raise SnapshotError('layout metadata cache leaves the E verification workspace')
        cache_root.mkdir(mode=0o700,parents=True,exist_ok=True)
        info = cache_root.lstat()
        if (cache_root.resolve(strict=True) != cache_root or info.st_uid != os.geteuid()
                or not stat.S_ISDIR(info.st_mode) or info.st_mode & 0o077):
            raise SnapshotError('layout metadata cache directory redirected')
        cache_device = info.st_dev
        validator = _cache_validator_identity()
    use_default_layout = layout_check is None
    testing_policy = _testing_policy()
    def admit():
        guard()
        admission_guard()
    jobs = []
    for authority, root in (('public', cold), ('private', cold/'.local-state/private-history')):
        directory = root/'manifests'
        if not directory.exists():
            continue
        if directory.is_symlink() or directory.resolve(strict=True) != directory:
            raise SnapshotError('layout inventory manifest root redirected')
        # A busy authority cannot be observed at all. Avoid enumerating all
        # its dataset directories before discovering the same global wait.
        with _authority_read(root, wait_seconds=authority_wait_seconds, guard=admit):
            pass
        with os.scandir(directory) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    jobs.append((authority, root, p.validate_slug(entry.name, 'inventory dataset')))
                    if len(jobs) > MAX_DATASETS:
                        raise SnapshotError('layout inventory dataset bound exceeded')
    started = datetime.now(timezone.utc).isoformat()

    def scan(job, busy):
        authority, root, name = job
        guard()
        if busy[authority].is_set():
            return [], {'authority': authority, 'dataset': name, '_authority_busy': True,
                        'reason': 'authority already busy during this observer pass'}, False
        authority_owner_acquired = False
        dataset_owner_acquired = False
        try:
            with _authority_read(root, wait_seconds=authority_wait_seconds, guard=admit):
                authority_owner_acquired = True
            locks = root/'.local-state/locks'
            with p._try_publication_lock(locks/f'publish-{name}.lock', shared=True):
                dataset_owner_acquired = True
                manifest_root, head_root = root/'manifests'/name, root/'heads'/name
                roots = manifest_root, head_root
                initial_generation = tuple(_directory_generation(path) for path in roots)
                if initial_generation[0] is None:
                    raise SnapshotError('layout inventory manifest directory disappeared')
                paths = sorted(manifest_root.glob('*.json'))
                if len(paths) > MAX_MANIFESTS:
                    raise SnapshotError('layout inventory manifest bound exceeded')
                head_paths = sorted(head_root.glob('*.json')) if initial_generation[1] is not None else []
                def check_namespace():
                    if tuple(_directory_generation(path) for path in roots) != initial_generation:
                        raise SnapshotError('layout inventory namespace changed while classifying')
                binding = {'cold_root':str(cold),'authority':authority,'dataset':name,
                    'validator_sha256':validator,'manifests':_metadata_generation(paths,guard=guard),
                    'heads':_metadata_generation(head_paths,guard=guard)} if cache_root is not None else None
                cache_path = cache_root/(authority+'-'+name+'.json.gz') if cache_root is not None else None
                cached = _cached_rows(cache_path,binding,now=time.time()) if cache_path is not None else None
                if cached is not None:
                    check_namespace()
                    return cached, None, True
                heads = {}
                for path in head_paths:
                    guard()
                    value = _read(path)
                    if value.get('dataset') != name:
                        raise SnapshotError('layout inventory head dataset differs')
                    snapshot = p.validate_slug(value.get('snapshot_id'), 'inventory head snapshot')
                    digest = p._validate_hash(value.get('manifest_sha256'), 'inventory head SHA')
                    if snapshot in heads and heads[snapshot] != digest:
                        raise SnapshotError('layout inventory head identities conflict')
                    heads[snapshot] = digest
                results = []
                for path in paths:
                    guard()
                    manifest = _read(path)
                    p._validate_manifest(manifest)
                    digest = hashlib.sha256(p._canonical_json_bytes(manifest)).hexdigest()
                    if manifest['dataset'] != name or path.name != manifest['snapshot_id']+'.json':
                        raise SnapshotError('layout inventory manifest path differs')
                    current = manifest['snapshot_id'] in heads
                    if current and heads[manifest['snapshot_id']] != digest:
                        raise SnapshotError('layout inventory head SHA differs')
                    archive = manifest['archive']
                    confirmed = (_direct_layout(root, workspace, name, manifest, include_inherited=current)
                                 if use_default_layout else layout_check(root, name, manifest))
                    layout = ('new' if confirmed else 'old' if
                        archive.get('new_pack_layout') != 'source-dataset-v1' else 'unconfirmed')
                    results.append({'authority': authority, 'dataset': name,
                        'snapshot_id': manifest['snapshot_id'], 'manifest_sha256': digest,
                        'current': current, 'layout': layout,
                        'logical_bytes': manifest['source']['logical_bytes'],
                        'files': manifest['source']['files'],
                        'testing_disposition': _manifest_discarded(manifest, testing_policy),
                        'quarantine_history': manifest.get('metadata', {}).get('transport_role') == 'legacy-quarantine-archive',
                        'objects': [dict(item) for item in archive['objects']],
                        'inventory': dict(archive['inventory'])})
                    delta = archive.get('daily_source_delta')
                    if isinstance(delta, dict) and delta.get('contract') == 'stockagent.published_working_delta.v1':
                        results[-1]['daily_source_delta'] = {
                            'changed_file_logical_bytes':delta['changed_file_logical_bytes'],
                            'installed_encoded_bytes':archive['new_stored_bytes']}
                if heads and not set(heads).issubset({row['snapshot_id'] for row in results}):
                    raise SnapshotError('layout inventory current manifest missing')
                check_namespace()
                if cache_path is not None:
                    if (_metadata_generation(paths,guard=guard) != binding['manifests']
                            or _metadata_generation(head_paths,guard=guard) != binding['heads']):
                        raise SnapshotError('layout inventory metadata changed while classifying')
                    check_namespace()
                    try:
                        _store_rows(cache_path,binding,results,expected_device=cache_device)
                    except (OSError,ValueError):
                        pass  # Valid source observations survive cache IO failure.
                return results, None, False
        except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
            if (isinstance(error, p.PackedPublicationBusy) and authority_owner_acquired
                    and not dataset_owner_acquired and authority_retry_passes):
                return [], {'authority': authority, 'dataset': name, '_dataset_busy': True,
                            'error_type': type(error).__name__, 'reason': str(error)[:240]}, False
            if isinstance(error, p.PackedPublicationBusy) and not authority_owner_acquired:
                # Spend the bounded lock wait once per worker/authority/pass.
                # New jobs on that authority rejoin the next pass; the other
                # authority can still make progress without held read locks.
                if authority_retry_passes:
                    busy[authority].set()
                    return [], {'authority': authority, 'dataset': name,
                                '_authority_busy': True, 'reason': str(error)}, False
                raise
            return [], {'authority': authority, 'dataset': name, 'error_type': type(error).__name__,
                        'reason': str(error)[:240]}, False

    objects, manifests, errors = {}, [], []
    cache_hits = 0
    completed_count = 0
    by_name = {(authority, name): (authority, root, name) for authority, root, name in jobs}
    def scans_with_retry():
        pending_jobs = sorted(jobs)
        for attempt in range(authority_retry_passes+1):
            deferred = []
            busy = {name: threading.Event() for name in ('public', 'private')}
            with closing(_bounded_map(lambda job: scan(job, busy), pending_jobs, workers=workers,
                                      prefix='cold-layout', ordered=False)) as results:
                for rows, error, cached in results:
                    if error is not None and (error.get('_authority_busy') or error.get('_dataset_busy')):
                        if attempt == authority_retry_passes:
                            if error.get('_authority_busy'):
                                raise p.PackedPublicationBusy(error['reason'])
                            error.pop('_dataset_busy')
                            yield rows, error, cached
                            continue
                        deferred.append(by_name[error['authority'], error['dataset']])
                        progress({'datasets_completed': completed_count, 'datasets_total': len(jobs),
                                  'metadata_cache_hits': cache_hits, 'waiting_owner': True,
                                  'authority_retry_pass': attempt+1})
                    else:
                        yield rows, error, cached
            if not deferred:
                return
            guard()
            pending_jobs = deferred
    with closing(scans_with_retry()) as scans:
        for number, (rows,error,cached) in enumerate(scans,1):
            completed_count = number
            cache_hits += int(cached)
            if error is not None:
                errors.append(error)
            if observe_namespace is not None and rows:
                observe_namespace(rows)
            for row in rows:
                refs = row.pop('objects')
                row['encoded_reference_bytes'] = sum(item['bytes'] for item in refs)
                row['object_count'] = len(refs)
                manifests.append(row)
                if len(manifests) > MAX_MANIFESTS:
                    raise SnapshotError('layout inventory total manifest bound exceeded')
                for item in refs:
                    relative = p._safe_relative_path(item['relpath'], 'inventory object').as_posix()
                    key = row['authority']+':'+relative
                    prior = objects.setdefault(key, {'authority': row['authority'], 'relative': relative,
                        'sha256': item['sha256'], 'bytes': item['bytes'], 'layouts': set(),
                        'datasets': set(), 'current_reference': False})
                    if prior['sha256'] != item['sha256'] or prior['bytes'] != item['bytes']:
                        raise SnapshotError('layout inventory object descriptors conflict')
                    prior['layouts'].add(row['layout'])
                    prior['datasets'].add(row['dataset'])
                    prior['current_reference'] |= row['current']
            progress({'datasets_completed': number, 'datasets_total': len(jobs),
                      'manifests': len(manifests), 'objects': len(objects), 'errors': len(errors),
                      'metadata_cache_hits':cache_hits})
    totals = {key: {'object_names': 0, 'reference_bytes': 0} for key in
              ('new_only', 'old_only', 'shared_old_new', 'unconfirmed')}
    content = {}
    for item in objects.values():
        kinds = item['layouts']
        group = ('shared_old_new' if {'new', 'old'}.issubset(kinds) else
                 'new_only' if kinds == {'new'} else 'old_only' if kinds == {'old'} else 'unconfirmed')
        item['layout_group'] = group
        item['layouts'], item['datasets'] = sorted(kinds), sorted(item['datasets'])
        totals[group]['object_names'] += 1
        totals[group]['reference_bytes'] += item['bytes']
        if item['sha256'] in content and content[item['sha256']] != item['bytes']:
            raise SnapshotError('layout inventory content lengths conflict')
        content[item['sha256']] = item['bytes']
    return {'contract': CONTRACT, 'started_at_utc': started,
        'observed_at_utc': datetime.now(timezone.utc).isoformat(),
        'complete': not errors, 'dataset_count': len(jobs), 'manifest_count': len(manifests),
        'metadata_cache_hits':cache_hits,'metadata_cache_scope':'same_code_and_immutable_namespace_generations',
        'groups': totals, 'referenced_object_names': len(objects),
        'referenced_name_bytes': sum(item['bytes'] for item in objects.values()),
        'distinct_content_objects': len(content), 'distinct_content_bytes': sum(content.values()),
        'payloads_read': False, 'object_presence_checked': False, 'allocated_bytes_checked': False,
        'atomic_cross_dataset_snapshot': False, 'retirement_authorized': False,
        'manifests': sorted(manifests, key=lambda row: (row['authority'], row['dataset'], row['snapshot_id'])),
        'objects': sorted(objects.values(), key=lambda row: (row['authority'], row['relative'])),
        'errors': sorted(errors, key=lambda row: (row['authority'], row['dataset']))}


def object_presence(cold: Path, objects: list[dict], *, workers=4,
                    progress=lambda _event: None, guard=lambda:None) -> dict:
    """Observe exact referenced names without reading or hashing payloads.

    Manifest references can outlive retired files. Keep missing and changed
    names separate, and count hardlinked inode allocation once across both
    authorities. These observations never authorize removal or prove recovery.
    """
    cold = Path(cold).absolute()
    if (type(workers) is not int or not 1 <= workers <= 4
            or cold.is_symlink() or cold.resolve(strict=True) != cold
            or len(objects) > 1_000_000):
        raise SnapshotError('invalid presence inventory root or bounds')
    seen = set()
    jobs = []
    for item in objects:
        authority = item.get('authority')
        group = item.get('layout_group')
        size = item.get('bytes')
        if (authority not in {'public', 'private'} or group not in
                {'new_only', 'old_only', 'shared_old_new', 'unconfirmed'}
                or type(size) is not int or size < 0):
            raise SnapshotError('invalid presence inventory descriptor')
        relative = p._safe_relative_path(item.get('relative'), 'presence object')
        p._validate_hash(item.get('sha256'), 'presence object SHA')
        key = (authority, relative.as_posix())
        if key in seen:
            raise SnapshotError('duplicate presence object descriptor')
        seen.add(key)
        root = cold if authority == 'public' else cold/'.local-state/private-history'
        jobs.append((item, root/relative))
    started = datetime.now(timezone.utc).isoformat()

    @lru_cache(maxsize=100_000)
    def local_parent(parent):
        # Observe each immutable object directory once. Resolving every
        # ancestor for every small blob would turn a census into millions of
        # DrvFS metadata round trips. This is only a non-atomic observation.
        return parent.resolve(strict=True) == parent

    def observe(job):
        guard()
        item, path = job
        row = {key: item[key] for key in ('authority', 'relative', 'sha256', 'bytes', 'layout_group')}
        try:
            if not local_parent(path.parent):
                return {**row, 'state': 'redirected'}, None
            value = path.stat(follow_symlinks=False)
            if not stat.S_ISREG(value.st_mode):
                return {**row, 'state': 'not_regular'}, None
            if value.st_size != item['bytes']:
                return {**row, 'state': 'length_changed', 'observed_bytes': value.st_size}, None
            return {**row, 'state': 'present', 'allocated_bytes': value.st_blocks*512,
                    'hardlinks': value.st_nlink}, (value.st_dev, value.st_ino)
        except FileNotFoundError:
            # The logical D name may now have an exact, source-hashed E
            # placement. Keep that tier distinct from both D usage and loss.
            root = cold if item['authority'] == 'public' else cold/'.local-state/private-history'
            try:
                physical = p._read_object_path(root, item['relative'], label='presence object')
                if physical != path:
                    value = physical.stat(follow_symlinks=False)
                    if stat.S_ISREG(value.st_mode) and value.st_size == item['bytes']:
                        return {**row, 'state': 'placed_on_E', 'allocated_bytes': value.st_blocks*512,
                                'hardlinks': value.st_nlink}, (value.st_dev, value.st_ino)
                    return {**row, 'state': 'placement_changed'}, None
            except (OSError, ValueError, SnapshotError):
                return {**row, 'state': 'placement_unavailable'}, None
            return {**row, 'state': 'missing'}, None
        except OSError as error:
            return {**row, 'state': 'unreadable', 'error_type': type(error).__name__}, None

    rows, inodes, E_inodes = [], {}, {}
    groups = {key: {'present_names': 0, 'present_name_bytes': 0,
                    'missing_names': 0, 'missing_reference_bytes': 0, 'other_names': 0,
                    'placed_on_E_names': 0, 'placed_on_E_name_bytes': 0}
              for key in ('new_only', 'old_only', 'shared_old_new', 'unconfirmed')}
    with closing(_bounded_map(observe,jobs,workers=workers,prefix='cold-presence')) as observations:
        # Bounded ordered batches preserve locality without one future per file.
        for number, (row, inode) in enumerate(observations, 1):
            rows.append(row)
            group = groups[row['layout_group']]
            if row['state'] == 'present':
                group['present_names'] += 1
                group['present_name_bytes'] += row['bytes']
                prior = inodes.setdefault(inode, {'bytes': row['allocated_bytes'], 'groups': set()})
                if prior['bytes'] != row['allocated_bytes']:
                    raise SnapshotError('presence allocation changed across hardlinked names')
                prior['groups'].add(row['layout_group'])
            elif row['state'] == 'placed_on_E':
                group['placed_on_E_names'] += 1
                group['placed_on_E_name_bytes'] += row['bytes']
                E_inodes[inode] = row['allocated_bytes']
            elif row['state'] == 'missing':
                group['missing_names'] += 1
                group['missing_reference_bytes'] += row['bytes']
            else:
                group['other_names'] += 1
            if number % 256 == 0 or number == len(jobs):
                progress({'objects_completed': number, 'objects_total': len(jobs)})
    return {'contract': CONTRACT+'.presence', 'started_at_utc': started,
            'observed_at_utc': datetime.now(timezone.utc).isoformat(), 'groups': groups,
            'present_unique_inodes': len(inodes),
            'present_allocated_bytes_hardlinks_once': sum(x['bytes'] for x in inodes.values()),
            'placed_E_allocated_bytes_hardlinks_once': sum(E_inodes.values()),
            'shared_group_allocated_bytes': sum(x['bytes'] for x in inodes.values() if len(x['groups']) > 1),
            'objects': rows, 'payloads_read': False, 'payload_SHA_verified': False,
            'atomic_cross_dataset_snapshot': False, 'retirement_authorized': False}
