"""Explicit source references for copy-on-write provider working tables.

The old physical Parquet remains a preserved, immutable-by-policy baseline.
A small, separately named reference selects a sealed manifest in its own
namespace. It is never JSON disguised as Parquet, and a manifest's digest is
never substituted for an old raw-file SHA. Consumers opt into ParquetSource.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import threading
from collections import OrderedDict
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar

_CAPACITY_SAMPLERS = {}
_CAPACITY_LOCK = threading.Lock()
_OWNER_CAPACITY = ContextVar('provider_working_owner_capacity', default=None)
_BASELINE_PROOFS = OrderedDict()
_BASELINE_LOCK = threading.Lock()
MINUTE_TAIL_LAYOUT = 'minute_hot_tail_v2'
MINUTE_TAIL_PARTITION_ROWS = 1024


class SourceWorkingCapacityDeferred(OSError):
    """A failed admission is scheduling evidence, never a source-data error."""
    REASON = 'provider_working_source_capacity_deferred'

    def __init__(self, admission):
        self.admission = {key:admission[key] for key in (
            'state','reason','error_type','available_bytes','required_bytes',
            'minimum_free_bytes','sample_age_seconds','probe_inflight','retry_growth_bytes') if key in admission}
        if admission.get('volume') in ('C', 'D', 'E'):
            self.admission['volume'] = admission['volume']
        super().__init__(self.REASON)


def _baseline_signature(path):
    info = path.stat()
    return (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)


def _verify_preserved_baseline(path, record):
    if not path.exists():
        return
    original = record.get('preserved_legacy')
    if path.is_symlink() or not isinstance(original,dict) or original.get('path') != path.name:
        raise ValueError('uncoordinated legacy source appeared beside working reference')
    signature = _baseline_signature(path)
    key = (str(path),signature,original.get('sha256'))
    if list(signature) == original.get('generation'):
        return
    with _BASELINE_LOCK:
        if key in _BASELINE_PROOFS:
            _BASELINE_PROOFS.move_to_end(key)
            return
    from downloader.artifact_io import sha256_file
    if (signature[2] != original.get('bytes') or sha256_file(path) != original.get('sha256')
            or _baseline_signature(path) != signature):
        raise ValueError('preserved legacy source changed outside its incremental owner')
    with _BASELINE_LOCK:
        _BASELINE_PROOFS[key] = True
        if len(_BASELINE_PROOFS) > 4096:
            _BASELINE_PROOFS.popitem(last=False)


@contextmanager
def use_source_owner_capacity(root, sampler):
    """Offer a scheduled owner's actual sampler to its own publication thread."""
    scope = (Path(root).absolute(), sampler)
    marker = _OWNER_CAPACITY.set(scope)
    try:
        yield
    finally:
        _OWNER_CAPACITY.reset(marker)


def admit_source_growth(root, growth, *, wait_for_sample=True):
    """Coalesce native physical probes inside one existing provider process.

    Samples retain the canonical 30-second maximum age. Each bucket admits
    at least the requested growth; this is still a preflight, not a lease.
    """
    from stockagent.data_sync.cache_capacity import acquisition_dispatch_status
    from stockagent.data_sync.acquisition_capacity_sampler import AcquisitionCapacitySampler
    if type(growth) is not int or not 0<=growth<2**63:
        raise ValueError('source growth must be a nonnegative bounded byte count')
    # Large concurrent leases are additive, not powers of two. Rounding a
    # 64 GiB reservation plus one small table to 128 GiB wrongly deferred
    # useful work while retaining tens of GiB of unused admitted headroom.
    quantum = 64*1024**2
    bucket = ((growth+quantum-1)//quantum*quantum if growth>2*quantum
              else 1 << max(20,(max(1,growth)-1).bit_length()))
    root = Path(root).absolute()
    probe_root = root
    scope = ('root',str(root))
    sampler = None
    from stockagent.data_sync import workspace_volume as volume,provider_workspace
    try:
        placement = provider_workspace.check_path(root)
        configuration = volume.configuration()
        workspace = Path(configuration['mount_point'])
        # A missing E bind can expose its empty C mountpoint inside a service
        # namespace. Same st_dev then says both paths are on C, not E. Only
        # share E's sampler after establishing the mount. A request explicitly
        # inside E must still fail closed rather than write into that placeholder.
        if placement is None and root.is_relative_to(workspace):
            volume.check(c=configuration)
        shares_mounted_workspace = (
            (placement is not None or workspace.is_mount())
            and root.stat().st_dev == workspace.stat().st_dev
        )
        if shares_mounted_workspace:
            # Every alias still has its own fresh placement/mount fence. The
            # expensive host free-space measurement belongs to the volume.
            if placement is None and not root.is_relative_to(workspace):
                volume.check(c=configuration)
            probe_root = workspace
            scope = ('volume',str(workspace),workspace.stat().st_dev)
            reuse = _OWNER_CAPACITY.get()
            if placement is not None and reuse is not None and reuse[0].parent == root:
                owner_root, owner_sampler = reuse
                if (getattr(owner_sampler, 'root', None) == owner_root
                        and owner_root.resolve(strict=True) == owner_root
                        and owner_root.stat().st_dev == workspace.stat().st_dev):
                    sampler = owner_sampler
    except (OSError,ValueError,RuntimeError) as error:
        from stockagent.data_sync.desync_snapshots import SnapshotError
        if isinstance(error,SnapshotError):
            return {'state':'deferred','reason':'provider_workspace_unavailable','error_type':type(error).__name__}
        # Custom/test/non-E roots retain the exact per-root path below.
    if sampler is None:
        key = (*scope,0)
        with _CAPACITY_LOCK:
            sampler = _CAPACITY_SAMPLERS.get(key)
            if sampler is None:
                if len(_CAPACITY_SAMPLERS) >= 64:
                    _CAPACITY_SAMPLERS.pop(next(iter(_CAPACITY_SAMPLERS)))
                sampler = AcquisitionCapacitySampler(probe_root,probe=lambda selected:
                    acquisition_dispatch_status(selected,maximum_growth_bytes=0))
                _CAPACITY_SAMPLERS[key] = sampler
    value = sampler.initial_sample(timeout_seconds=29) if wait_for_sample else sampler.sample()
    if value.get('state')!='admitted':
        return value
    if (type(value.get('physical_free_bytes')) is int
            and type(value.get('minimum_free_bytes')) is int):
        import os
        filesystem = os.statvfs(root)
        guest = filesystem.f_bavail*filesystem.f_frsize
        required = value['minimum_free_bytes']+growth
        available = min(guest,value['physical_free_bytes'])
        return {**value,'available_bytes':guest,'required_bytes':required,
            'state':'admitted' if available>=required else 'deferred',
            **({'reason':'filesystem_reserve' if guest<required else 'physical_backing_reserve'}
               if available<required else {})}
    # Older/custom probes without a physical byte measurement cannot prove a
    # larger allowance. Retain their exact growth-qualified admission path.
    key = (str(root),bucket)
    with _CAPACITY_LOCK:
        legacy = _CAPACITY_SAMPLERS.get(key)
        if legacy is None:
            if len(_CAPACITY_SAMPLERS)>=64:_CAPACITY_SAMPLERS.pop(next(iter(_CAPACITY_SAMPLERS)))
            legacy = AcquisitionCapacitySampler(root,probe=lambda selected:
                acquisition_dispatch_status(selected,maximum_growth_bytes=bucket))
            _CAPACITY_SAMPLERS[key] = legacy
    return legacy.initial_sample(timeout_seconds=29) if wait_for_sample else legacy.sample()


def admit_registered_source(root, growth=0, *, wait_for_sample=True):
    """Apply the same physical gate before requests and before source writes."""
    from stockagent.service_layout import canonical_service_path
    root = Path(root).absolute()
    canonical = canonical_service_path(root)
    repo = Path(__file__).resolve().parents[2]
    if (canonical.is_relative_to(repo) and canonical.relative_to(repo).parts[:1]
            and (canonical.relative_to(repo).parts[0].startswith('data_')
                 or canonical.relative_to(repo).parts[0] == 'service_data'
                 and any(parent.name.startswith('data_') for parent in (root,*root.parents)))):
        owner = next((parent for parent in (root,*root.parents)
                      if parent.name.startswith('data_')),root)
        owner = owner.resolve(strict=True)
        if not wait_for_sample:
            return admit_source_growth(owner, growth, wait_for_sample=False)
        return admit_source_growth(owner, growth)
    return {'state':'not_enrolled'}


def require_source_acquisition_capacity(root):
    """The original collector calls this before constructing its API client."""
    from datetime import UTC, datetime, timedelta
    path = Path(root)/'acquisition_capacity.json'
    now = datetime.now(UTC)
    growth, write_time = 0, None
    resume = {}
    if path.is_file():
        try:
            prior = json.loads(path.read_bytes())
            sample = datetime.fromisoformat(prior.get('last_write_refusal_at_utc', ''))
            required = prior.get('retry_growth_bytes')
            if (prior.get('contract') == 'minute_tail_capacity_retry_v1'
                    and isinstance(prior.get('resume_from_code'), str)):
                resume = {'contract': prior['contract'], 'resume_from_code': prior['resume_from_code'],
                          'last_write_refusal_at_utc': sample.isoformat()}
            if (prior.get('contract') == 'minute_tail_capacity_retry_v1' and type(required) is int
                    and 0 < required < 2**63 and timedelta(0) <= now - sample <= timedelta(minutes=5)):
                growth, write_time = required, sample.isoformat()
        except (OSError, ValueError, TypeError, AttributeError, OverflowError):
            pass
    capacity = admit_registered_source(root, growth) if growth else admit_registered_source(root)
    if capacity.get('state') not in {'admitted','not_enrolled'}:
        from downloader.artifact_io import atomic_write_json
        retry = ({'contract':'minute_tail_capacity_retry_v1','last_write_refusal_at_utc':write_time,
                  'retry_growth_bytes':growth} if growth else {})
        atomic_write_json(path, {'state':'capacity_deferred','observed_at_utc':now.isoformat(),
            'provider_calls':0,'phase':'before_requests','admission':capacity,**resume,**retry},durable=True)
        raise SourceWorkingCapacityDeferred(capacity)


def record_minute_capacity_refusal(root, admission, *, resume_from_code=None):
    from datetime import UTC, datetime
    from downloader.artifact_io import atomic_write_json
    floor, required = admission.get('minimum_free_bytes'), admission.get('required_bytes')
    growth = max(0, required-floor) if type(floor) is int and type(required) is int else 0
    own_growth = admission.get('retry_growth_bytes')
    if type(own_growth) is int and 0 < own_growth < 2**63:
        growth = own_growth
    stamp = datetime.now(UTC).isoformat()
    atomic_write_json(Path(root)/'acquisition_capacity.json', {'contract':'minute_tail_capacity_retry_v1',
        'state':'capacity_deferred','observed_at_utc':stamp,'phase':'writing_received_data','provider_calls':None,
        'last_write_refusal_at_utc':stamp,'retry_growth_bytes':growth,'admission':admission,
        **({'resume_from_code':resume_from_code} if resume_from_code else {})},durable=True)


def require_working_stream_headroom(root, *, retry_pending=False):
    """Require a fresh sample, optionally retaining one prepared stream through a renewal."""
    admission = admit_registered_source(root, 0)
    if (retry_pending and admission.get('probe_inflight') is True
            and admission.get('reason') in {'capacity_sample_expired', 'capacity_sample_pending'}):
        # The same sampler still owns the single in-flight probe. Its next
        # bounded wait must revalidate the age and the unchanged physical floor.
        admission = admit_registered_source(root, 0)
    if admission.get('state') not in {'admitted', 'not_enrolled'}:
        raise SourceWorkingCapacityDeferred(admission)
    return admission


@contextmanager
def _stream_write_budget(path, maximum, *, reserve_as_written, fallback_to_actual_growth=False,
                         retry_pending_capacity=False):
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.cache_capacity import (
        GenerationWriteBudget, _admit_backing_volume, _control_directory,
        load_capacity_policy, reserve_capacity, CapacityDeferred,
    )
    from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES
    from stockagent.data_sync.packed_object_placement import WORKSPACE

    elastic = reserve_as_written
    if reserve_as_written:
        admission = (require_working_stream_headroom(path.parent, retry_pending=True)
                     if retry_pending_capacity else require_working_stream_headroom(path.parent))
    else:
        admission = admit_registered_source(path.parent, maximum)
        if (fallback_to_actual_growth and admission.get('probe_inflight')
                and admission.get('reason') in {'capacity_sample_expired', 'capacity_sample_pending'}):
            # Keep the received minute rows while the shared physical probe is
            # renewing. The second bounded wait still needs a fresh admission.
            admission = admit_registered_source(path.parent, maximum)
        if admission.get('state') not in {'admitted', 'not_enrolled'}:
            if not fallback_to_actual_growth or admission.get('reason') not in {'filesystem_reserve', 'physical_backing_reserve'}:
                raise SourceWorkingCapacityDeferred(admission)
            admission = require_working_stream_headroom(path.parent)
            elastic = True
    device = path.parent.stat().st_dev
    on_e = WORKSPACE.is_mount() and WORKSPACE.stat().st_dev == device
    if not on_e and (not elastic or admission['state'] == 'not_enrolled'):
        with GenerationWriteBudget(maximum) as budget:
            yield budget
        return

    floor = max(load_capacity_policy()['minimum_free_bytes'], admission.get('minimum_free_bytes') or 0)
    controls = None
    if not on_e:
        controls = _control_directory(f'filesystem-{device}')
        if controls.stat().st_dev != device:
            raise SourceWorkingCapacityDeferred({'state': 'deferred', 'reason': 'cache_controls_on_other_filesystem'})
    key = hashlib.sha256(('provider-stream\0' + str(path)).encode()).hexdigest()
    reserved = 0
    headroom_reasons = {'filesystem_headroom_exhausted', 'physical_backing_reserve',
                        'source_workspace_backing_headroom_exhausted'}

    with ExitStack() as leases:
        own_retry_growth = None

        def reserve(addition):
            # E is shared by all providers. A burst of minute-part leases
            # can occupy the registry across the former two-second limit.
            # Wait at admission only, never re-run the stream or its commit.
            timeout = 20 if on_e or fallback_to_actual_growth else 2
            if on_e:
                leases.enter_context(workspace_volume.reserve_write(addition, key=key, minimum_free_bytes=floor,
                                                                   timeout_seconds=timeout))
                return
            with ExitStack() as attempt:
                lease = attempt.enter_context(reserve_capacity(controls, key=key, maximum_growth_bytes=addition,
                    capacity_bytes=2**63-1, minimum_free_bytes=floor, timeout_seconds=timeout))
                _admit_backing_volume(path.parent, floor + addition + lease['other_reserved_growth_bytes']
                                      + lease['control_bytes'])
                leases.enter_context(attempt.pop_all())

        def extend(required):
            nonlocal reserved, own_retry_growth
            own_retry_growth = required + CONTROL_HEADROOM_BYTES
            if required > maximum:
                raise CapacityDeferred('prepared_generation_byte_budget_exhausted', required_bytes=required)
            needed = required - reserved
            # A received CEX minute part is usually smaller than the serializer's
            # 1 MiB buffer. Large enrolled batch writers keep their own quantum.
            quantum = (1 if fallback_to_actual_growth else 512) << 20
            addition = min(maximum - reserved, max(needed, quantum))
            try:
                reserve(addition)
            except CapacityDeferred as error:
                if addition == needed or error.details.get('reason') not in headroom_reasons:
                    raise
                addition = needed
                reserve(addition)
            reserved += addition
            return reserved

        try:
            if not elastic:
                own_retry_growth = maximum + CONTROL_HEADROOM_BYTES
                try:
                    reserve(maximum)
                    reserved = maximum
                except CapacityDeferred as error:
                    if not fallback_to_actual_growth or error.details.get('reason') not in headroom_reasons:
                        raise
            with GenerationWriteBudget(reserved, extend=extend) as budget:
                yield budget
        except CapacityDeferred as error:
            detail = error.details
            floor = detail.get('minimum_free_bytes', floor)
            required = detail.get('required_bytes_including_reserve', detail.get('required_bytes'))
            if required is None and 'reserved_and_requested_growth_bytes' in detail:
                required = floor + detail['reserved_and_requested_growth_bytes']
            # Keep the refusal's full simultaneous demand for audit. Tomorrow's
            # preflight must not re-charge other processes' since-released leases.
            retry = ({'retry_growth_bytes':own_retry_growth} if fallback_to_actual_growth and own_retry_growth
                     and detail.get('reason') in headroom_reasons else {})
            reason = detail.get('reason')
            if reason == 'source_workspace_backing_headroom_exhausted':
                reason = 'physical_backing_reserve'
            raise SourceWorkingCapacityDeferred({'state': 'deferred', 'reason': reason,
                'minimum_free_bytes': floor, 'available_bytes': detail.get('physical_free_bytes', detail.get('available_bytes')),
                'required_bytes': required, **retry}) from error

CONTRACT = 'provider_working_parquet_reference_v1'
DIRECTORY = '_working_incremental_v1'
REFERENCE_SUFFIX = '.source.json'


def reference_path(path):
    path = Path(path)
    return path.with_name(path.name + REFERENCE_SUFFIX)


def resolve_working_source(path):
    """Resolve only a declared reference with an exact sealed-manifest hash."""
    path = Path(path)
    if path.suffix != '.parquet':
        return path
    reference = reference_path(path)
    if not reference.exists():
        return path
    if reference.is_symlink() or reference.stat().st_size > 16384:
        raise ValueError('invalid working source reference')
    record = json.loads(reference.read_bytes())
    member = record.get('source_path')
    pattern = (re.escape(DIRECTORY) + r'/[0-9a-f]{24}/' + re.escape(path.name) +
               r'\.manifest\.json\.parts/generation_[0-9a-f]{64}\.json')
    if (record.get('contract') != CONTRACT or record.get('logical_name') != path.name
            or not isinstance(member, str) or not re.fullmatch(pattern, member)
            or not re.fullmatch(r'[0-9a-f]{64}', str(record.get('source_sha256', '')))):
        raise ValueError('working source identity/path mismatch')
    _verify_preserved_baseline(path,record)
    source = path.parent / member
    expected = path.parent.resolve(strict=True)/member
    if source.is_symlink() or source.resolve(strict=True) != expected:
        raise ValueError('redirected working source manifest')
    body = source.read_bytes()
    if len(body) > 16*1024**2 or hashlib.sha256(body).hexdigest() != record['source_sha256']:
        raise ValueError('working source manifest bytes differ from reference')
    return expected


def store_table(path, table, *, source_identity, partition_rows=65536, before_commit=None,
                compression='zstd',layout_tag=None,reserve_as_written=False,retry_pending_capacity=False):
    """Publish one complete canonical table while retaining every old source.

    Call inside the existing provider owner. Network requests, release clocks,
    natural-key upserts and correction scope remain the collector's job.
    """
    import pyarrow as pa
    if not isinstance(table, pa.Table):
        table = table.to_arrow()
    return store_stream(path, table.to_batches(max_chunksize=partition_rows), table.schema,
        rows=table.num_rows, maximum_growth_bytes=3*table.nbytes+64*1024**2,
        source_identity=source_identity, partition_rows=partition_rows,
        before_commit=before_commit, compression=compression, layout_tag=layout_tag,
        **({'reserve_as_written': True} if reserve_as_written else {}),
        **({'retry_pending_capacity': True} if retry_pending_capacity else {}))


def store_stream(path, batches, schema, *, rows, maximum_growth_bytes, source_identity,
                 partition_rows=65536, before_commit=None, compression='zstd',
                 unchanged_prefix_members=0, prefix_manifest_sha256=None,layout_tag=None,
                 reserve_as_written=False,retry_pending_capacity=False):
    """Same publication protocol for a bounded canonical source stream."""
    if retry_pending_capacity and not reserve_as_written:
        raise ValueError('capacity-renewal retry requires an elastic stream')
    from downloader.artifact_io import atomic_write_json, sha256_file
    from stockagent.data.ordered_parquet_stream import write_ordered_stream
    from stockagent.data.partitioned_parquet import ParquetSource
    path = Path(path).absolute()
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise ValueError('working source leaf cannot be redirected')
    # The selected parent may be the repository's enrolled compatibility
    # alias. Its internal part namespace must still contain no redirects.
    path = path.parent.resolve(strict=True)/path.name
    repair_working_reference(path)
    schema_hash = hashlib.sha256(schema.remove_metadata().serialize().to_pybytes()).hexdigest()[:24]
    if layout_tag is not None:
        if not isinstance(layout_tag,str) or not re.fullmatch(r'[a-z0-9_]{1,64}',layout_tag):
            raise ValueError('explicit working layout tag required')
        schema_hash = hashlib.sha256(json.dumps({'schema':schema_hash,'layout':layout_tag,
            'partition_rows':partition_rows},sort_keys=True).encode()).hexdigest()[:24]
        source_identity = {**source_identity,'working_layout':layout_tag,'partition_rows':partition_rows}
    target = path.parent / DIRECTORY / schema_hash / (path.name + '.manifest.json')
    target.parent.mkdir(parents=True, exist_ok=True)
    before = reference_path(path).read_bytes() if reference_path(path).is_file() else None

    def unchanged():
        current = reference_path(path).read_bytes() if reference_path(path).is_file() else None
        if current != before:
            raise ValueError('another provider writer advanced the working reference')
        if before_commit is not None:
            before_commit()

    # Elastic enrollment still holds the normal filesystem and native-volume
    # reserve, extending only for actual writes before the serializer writes.
    minute_tail = path.parent.name == '_hot_tail' and (
        layout_tag == 'minute_hot_tail_v1' or layout_tag == MINUTE_TAIL_LAYOUT
        and partition_rows == MINUTE_TAIL_PARTITION_ROWS and path.parent.parent.name == '1m')
    with _stream_write_budget(path, maximum_growth_bytes, reserve_as_written=reserve_as_written,
            **({'fallback_to_actual_growth': True} if minute_tail else {}),
            **({'retry_pending_capacity': True} if retry_pending_capacity else {})) as budget:
        saved = write_ordered_stream(batches, schema, target,
            partition_rows=partition_rows, source_identity=source_identity, write_budget=budget,
            compression=compression, before_commit=unchanged,
            unchanged_prefix_members=unchanged_prefix_members, prefix_manifest_sha256=prefix_manifest_sha256,
            keep_existing_grain=True)
        if rows is not None and saved['rows'] != rows:
            raise ValueError('working source stream row count differs')
        rows = saved['rows']
        source = Path(saved['immutable_manifest'])
        record = {'contract':CONTRACT, 'logical_name':path.name,
                  'source_path':source.relative_to(path.parent).as_posix(),
                  'source_sha256':sha256_file(source), 'rows':rows,
                  'source_identity':source_identity}
        old_record = json.loads(before) if before is not None else None
        original = None
        if old_record is not None:
            _verify_preserved_baseline(path,old_record)
            original = old_record.get('preserved_legacy')
            if original is not None and path.is_file():
                original = {**original,'generation':list(_baseline_signature(path))}
        elif path.is_file():
            fingerprint = _baseline_signature(path)
            original = {'path':path.name, 'sha256':sha256_file(path), 'bytes':fingerprint[2],
                        'generation':list(fingerprint)}
            if fingerprint != _baseline_signature(path):
                raise ValueError('legacy source changed during working storage adoption')
        if original is not None:
            record['preserved_legacy'] = original
        with ParquetSource(source) as verified:
            if verified.rows != rows:
                raise ValueError('working source row accounting differs')
        unchanged()
        if old_record != record:
            budget.charge_json(record)
            atomic_write_json(reference_path(path), record, durable=True)
    if reserve_as_written or (minute_tail and getattr(budget, 'extend', None) is not None):
        saved['generation_write_budget'] = budget.stats()
    return {**saved, 'source_path':str(source), 'source_sha256':record['source_sha256'],
            'reference_path':str(reference_path(path)), 'legacy_files_removed':0}


def source_receipt(path):
    """Return explicit member lineage; byte-SHA callers retain real byte paths."""
    from stockagent.data.parquet_lineage import ParquetLineage
    with ParquetLineage(resolve_working_source(path)) as source:
        return source.identity


def byte_object_receipt(path):
    """The selected file's real byte receipt, plus its complete member proof."""
    from downloader.artifact_io import sha256_file
    from stockagent.data.partitioned_parquet import resolve_source,is_partition_manifest
    actual = resolve_source(path)
    before = actual.stat()
    digest = sha256_file(actual)
    result = {'path':str(actual),'size':before.st_size,'sha256':digest}
    if is_partition_manifest(actual):
        result['source_byte_lineage'] = source_receipt(path)
    after = actual.stat()
    if (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns) != (
            after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):
        raise ValueError('selected byte object changed during receipt')
    return result


def repair_working_reference(path):
    """Restore only exact manifest bytes from their still-valid current copy.

    Preserve the damaged bytes in quarantine. Missing/changed data members,
    an older unknown generation or an unbound copy never qualify for repair.
    This makes no provider request and does not manufacture a new receipt SHA.
    """
    import fcntl
    from downloader.artifact_io import atomic_write_bytes, atomic_write_json
    from stockagent.data.partitioned_parquet import ParquetSource
    path = Path(path).absolute()
    if path.parent.is_dir():
        path = path.parent.resolve(strict=True)/path.name
    reference = reference_path(path)
    if not reference.is_file():
        return False
    body = reference.read_bytes()
    if len(body) > 16384:
        raise ValueError('unbounded working source reference')
    record = json.loads(body)
    member = str(record.get('source_path',''))
    pattern = (re.escape(DIRECTORY)+r'/[0-9a-f]{24}/'+re.escape(path.name)+
               r'\.manifest\.json\.parts/generation_[0-9a-f]{64}\.json')
    if (record.get('contract') != CONTRACT or record.get('logical_name') != path.name
            or not re.fullmatch(pattern, member)):
        raise ValueError('working repair source identity differs')
    source = path.parent/member
    if source.is_file() and not source.is_symlink() and source.stat().st_size <= 16*1024**2:
        if hashlib.sha256(source.read_bytes()).hexdigest() == record.get('source_sha256'):
            return False
    if source.parent.resolve() != source.parent or source.is_symlink():
        raise ValueError('working repair namespace redirected')
    head = source.parent.parent/(path.name+'.manifest.json')
    with (source.parent/'writer.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        candidate = head.read_bytes()
        if len(candidate) > 16*1024**2 or hashlib.sha256(candidate).hexdigest() != record.get('source_sha256'):
            raise ValueError('exact working manifest recovery bytes unavailable')
        with ParquetSource(head) as snapshot:
            if source.name != f"generation_{snapshot.manifest['manifest_sha256']}.json":
                raise ValueError('working recovery generation differs')
        if reference.read_bytes() != body:
            raise ValueError('working reference changed during recovery')
        quarantine = source.parent/'quarantine'
        quarantine.mkdir(mode=0o700,exist_ok=True)
        damaged = None
        if source.exists():
            import os,uuid
            damaged = quarantine/(source.name+'.damaged-'+uuid.uuid4().hex)
            os.replace(source,damaged)
        atomic_write_bytes(source,candidate,mode=0o444,durable=True)
        with ParquetSource(source):
            pass
        recovery = {
            'contract':'exact_working_manifest_recovery_v1','source':source.name,
            'expected_sha256':record['source_sha256'],'damaged_path':str(damaged) if damaged else None,
            'provider_calls':0,'data_members_replaced':0}
        atomic_write_bytes(quarantine/(source.name+'.recovery.json'),
            (json.dumps(recovery,ensure_ascii=False,indent=2)+'\n').encode(),mode=0o600,durable=True)
    return True


def read_table(path, **kwargs):
    from stockagent.data.partitioned_parquet import read_table as read_source
    return read_source(resolve_working_source(path), **kwargs)


def read_frame(path, **kwargs):
    import polars as pl
    n_rows = kwargs.pop('n_rows', None)
    table = read_table(path, **kwargs)
    return pl.from_arrow(table if n_rows is None else table.slice(0, n_rows))


def collect_parquet(path, query):
    from stockagent.data.partitioned_parquet import ParquetSource
    with ParquetSource(resolve_working_source(path)) as source:
        return query(source.scan()).collect()


def polars_schema(path):
    import pyarrow as pa
    import polars as pl
    from stockagent.data.partitioned_parquet import ParquetSource
    with ParquetSource(resolve_working_source(path)) as source:
        return pl.from_arrow(pa.Table.from_batches([], schema=source.schema)).schema


def source_exists(path):
    from stockagent.data.partitioned_parquet import source_exists as exists
    return exists(resolve_working_source(path))


def path_exists(path):
    from stockagent.data.partitioned_parquet import resolve_source
    path = Path(path)
    return (resolve_source(path) if path.suffix == '.parquet' else path).exists()


def source_is_file(path):
    from stockagent.data.partitioned_parquet import resolve_source
    path = Path(path)
    return (resolve_source(path) if path.suffix == '.parquet' else path).is_file()


def source_stat(path):
    """Stat the actual selected byte object, never invent aggregate stat fields."""
    from stockagent.data.partitioned_parquet import resolve_source
    path = Path(path)
    return (resolve_source(path) if path.suffix == '.parquet' else path).stat()


def logical_stem(path):
    return Path(source_name(path)).stem


def source_name(path):
    from stockagent.data.partitioned_parquet import logical_name
    path = Path(path)
    if (path.name.endswith('.parquet.manifest.json') or
            path.parent.name.endswith('.parquet.manifest.json.parts')):
        return logical_name(path)
    return path.name


def logical_path(path):
    """Recover the declared logical name, including a sealed working generation."""
    from stockagent.data.partitioned_parquet import _manifest_location
    path = Path(path)
    location = _manifest_location(path)
    if location is None:
        return path
    base = location[0]
    if base.parent.name == DIRECTORY and re.fullmatch(r'[a-f0-9]{24}',base.name):
        base = base.parent.parent
    return base/source_name(path)


def write_working_parquet(path, table, *, reserve_as_written=False, retry_pending_capacity=False, **_legacy_encoding):
    """Small provider adapter; return the real sealed manifest byte path."""
    from pathlib import Path
    path = Path(path)
    root = next((p for p in (path.absolute(), *path.absolute().parents)
                 if p.name.startswith('data_')), path.parent)
    result = store_table(path, table, source_identity={
        'contract':'provider_native_working_table_v1', 'root':root.name, 'logical_name':path.name},
        before_commit=_legacy_encoding.get('before_commit'),
        partition_rows=_legacy_encoding.get('partition_rows',65536),layout_tag=_legacy_encoding.get('layout_tag'),
        **({'reserve_as_written': True} if reserve_as_written else {}),
        **({'retry_pending_capacity': True} if retry_pending_capacity else {}))
    return Path(result['source_path'])


def store_lazy(path, query, *, rows, source_identity, maximum_growth_bytes=None, before_commit=None,
               reserve_as_written=False):
    """Publish a native streaming Polars plan without a whole-table staging file."""
    import polars as pl
    schema = pl.DataFrame(schema=query.collect_schema()).to_arrow().schema
    if maximum_growth_bytes is None:
        # A bounded estimate, never an exemption from the physical reserve.
        # The writer aborts without advancing the head if it is insufficient.
        import pyarrow as pa
        row_bytes = sum(8 if (pa.types.is_floating(field.type) or pa.types.is_integer(field.type)
                            or pa.types.is_date(field.type) or pa.types.is_timestamp(field.type))
                        else 1 if pa.types.is_boolean(field.type) else 64 for field in schema)
        maximum_growth_bytes = 64*1024**2 + max(1,rows)*max(64,row_bytes)*3
    def batches():
        for frame in query.collect_batches(chunk_size=65536,maintain_order=True,engine='streaming'):
            yield frame.to_arrow()
    return store_stream(path,batches(),schema,rows=rows,
        maximum_growth_bytes=maximum_growth_bytes,source_identity=source_identity,
        before_commit=before_commit,reserve_as_written=reserve_as_written)


def append_working_parquet(path, fresh, *, source_identity=None, before_commit=None,
                           reserve_as_written=False):
    """Append a producer-certified disjoint suffix without decoding the prefix.

    The caller must establish natural-key uniqueness and append order. This
    operation does not infer those semantics from a timestamp maximum.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    from stockagent.data.partitioned_parquet import ParquetSource, resolve_source
    path = Path(path).absolute()
    if not isinstance(fresh, pa.Table):
        fresh = fresh.to_arrow()
    old = ParquetSource(resolve_source(path))
    def verify_base():
        old.verify()
        if before_commit is not None:
            before_commit()

    verify_base()
    if not old.schema.remove_metadata().equals(fresh.schema.remove_metadata()):
        raise ValueError('append source schema differs')
    prefix, digest, boundary = 0, None, None
    schema_hash = hashlib.sha256(old.schema.remove_metadata().serialize().to_pybytes()).hexdigest()[:24]
    head = path.parent/DIRECTORY/schema_hash/(path.name+'.manifest.json')
    current = ParquetSource(head) if head.is_file() else None
    full_prefix_read = (old.manifest is None or current is None
                        or old.manifest['manifest_sha256'] != current.manifest['manifest_sha256'])
    if not full_prefix_read:
        members = old.manifest['members']
        grain = old.manifest.get('partition_rows',65536)
        prefix = len(members)
        if members and members[-1]['rows'] != grain:
            prefix -= 1
            boundary = old.members[-1]
        digest = old.manifest['manifest_sha256']
    else:
        grain = 65536

    def batches():
        if full_prefix_read:
            yield from old.iter_batches(batch_size=grain, use_threads=False)
        elif boundary is not None:
            with pq.ParquetFile(boundary) as parquet:
                yield from parquet.iter_batches(batch_size=grain, use_threads=False)
        yield from fresh.replace_schema_metadata(old.schema.metadata).to_batches(max_chunksize=grain)

    # The boundary part is bounded. First adoption needs one complete
    # rewrite into parts; subsequent appends admit only boundary+suffix.
    boundary_bytes = (sum(footer.row_group(i).total_byte_size
        for footer in old.member_footers for i in range(footer.num_row_groups))
        if full_prefix_read else
        sum(old.member_footers[-1].row_group(i).total_byte_size
            for i in range(old.member_footers[-1].num_row_groups)) if boundary else 0)
    identity = source_identity or {'contract':'provider_native_working_table_v1',
                                  'logical_name':path.name}
    result = store_stream(path, batches(), old.schema, rows=old.rows+fresh.num_rows,
        maximum_growth_bytes=3*(boundary_bytes+fresh.nbytes)+64*1024**2,
        source_identity=identity, partition_rows=grain, before_commit=verify_base,
        unchanged_prefix_members=prefix, prefix_manifest_sha256=digest,
        **({'reserve_as_written': True} if reserve_as_written else {}))
    return Path(result['source_path'])


def migrate_existing_tables(paths, *, source_identity, limit=8, seconds=15, after_migrate=None):
    """Adopt retained working heads locally under their existing collector.

    No provider call or source deletion. A complete source snapshot fences each
    conversion, including its original row count/order/schema and all values.
    Already-native sources are skipped; large sources stream in bounded parts.
    """
    import time
    from downloader.artifact_io import sha256_file
    from stockagent.data.partitioned_parquet import ParquetSource,resolve_source,is_partition_manifest,MAX_MEMBERS
    started = time.monotonic()
    result = {'contract':'local_working_migration_v1','provider_calls':0,
              'data_files_removed':0,'migrated':[],'already_incremental':[],
              'issues':[],'examined':0}
    for value in paths:
        if len(result['migrated']) >= limit or time.monotonic()-started >= seconds:
            break
        path = Path(value)
        result['examined'] += 1
        try:
            selected = resolve_source(path)
            if not selected.is_file():
                result['issues'].append({'logical_name':path.name,'error_type':'source_unavailable'})
                continue
            if is_partition_manifest(selected):
                result['already_incremental'].append(path.name)
                if after_migrate is not None:
                    origin = logical_path(path)
                    reference = reference_path(origin)
                    if reference.is_file():
                        record = json.loads(reference.read_bytes())
                        digest = record.get('source_identity',{}).get('migration_original_sha256')
                        if digest:
                            after_migrate(origin,digest)
                continue
            from stockagent.data.legacy_parquet_recovery import legacy_snapshot
            with legacy_snapshot(path) as snapshot:
                input_bytes = sum(member.stat().st_size for member in snapshot.members)
                item_started = time.monotonic()
                growth = 64*1024**2 + 3*sum(footer.row_group(i).total_byte_size
                    for footer in snapshot.member_footers for i in range(footer.num_row_groups))
                original_sha = sha256_file(path)
                grain = max(65536,1 << (max(1,(snapshot.rows+MAX_MEMBERS-1)//MAX_MEMBERS)-1).bit_length())
                identity = {**source_identity,'migration_original_sha256':original_sha}
                if hasattr(snapshot,'recovery'):
                    identity['legacy_framing_recovery'] = snapshot.recovery
                saved = store_stream(path,snapshot.iter_batches(batch_size=65536,use_threads=False),snapshot.schema,
                    rows=snapshot.rows,maximum_growth_bytes=growth,partition_rows=grain,
                    source_identity=identity,before_commit=snapshot.verify)
                if after_migrate is not None:
                    after_migrate(path,original_sha)
                result['migrated'].append({'logical_name':path.name,'rows':snapshot.rows,
                    'input_bytes':input_bytes,'elapsed_seconds':time.monotonic()-item_started,
                    'new_payload_bytes':saved['written_payload_bytes'],'source_path':saved['source_path'],
                    **({'recovery':snapshot.recovery} if hasattr(snapshot,'recovery') else {})})
        except SourceWorkingCapacityDeferred as error:
            # Do not hash thousands of other tables against the same denied
            # volume. Leave this candidate at the cursor for the next turn.
            result['examined'] -= 1
            result['deferred'] = error.admission
            break
        except (OSError,ValueError,TypeError,KeyError) as error:
            result['issues'].append({'logical_name':path.name,'error_type':type(error).__name__})
    return result


class WorkingParquetWriter:
    """ParquetWriter-style bounded conversion into the same source protocol."""
    def __init__(self, path, schema, *, maximum_growth_bytes, source_identity,
                 partition_rows=65536, compression='zstd', before_commit=None, minimum_rows=1,
                 reserve_as_written=False):
        from stockagent.data.ordered_parquet_sink import OrderedParquetSink
        self.rows = 0
        self.minimum_rows = minimum_rows
        self.closed = False
        self.result = None
        self.schema = schema
        self.sink = OrderedParquetSink(path, schema, partition_rows=partition_rows,
            source_identity=source_identity, write_budget=None,
            consumer=lambda batches:store_stream(path,batches,schema,rows=None,
                maximum_growth_bytes=maximum_growth_bytes,source_identity=source_identity,
                partition_rows=partition_rows,compression=compression,before_commit=before_commit,
                reserve_as_written=reserve_as_written))
        self.sink.__enter__()

    def __enter__(self):
        return self

    def write_table(self, table, **_encoding):
        self.rows += table.num_rows
        self.sink.write_table(table)

    def write_batch(self, batch, **kwargs):
        import pyarrow as pa
        self.write_table(pa.Table.from_batches([batch]),**kwargs)

    def close(self):
        if self.closed:
            return
        if self.rows < self.minimum_rows:
            error = ValueError('empty source stream cannot replace accepted history')
            self.__exit__(type(error),error,error.__traceback__)
            raise error
        self.__exit__(None,None,None)

    def abort(self,error):
        if not self.closed:
            self.__exit__(type(error),error,error.__traceback__)

    def __exit__(self, exc_type, exc, traceback):
        if self.closed:
            return
        self.closed = True
        if exc is None and self.rows < self.minimum_rows:
            exc = ValueError('empty source stream cannot replace accepted history')
            exc_type = type(exc)
        self.sink.__exit__(exc_type,exc,traceback)
        self.result = self.sink.result
        if exc is not None and exc_type is not None:
            if traceback is None:
                raise exc
