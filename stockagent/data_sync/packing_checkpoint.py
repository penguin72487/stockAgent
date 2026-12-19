"""Disposable sealed-pack routing hints owned by the original migration journal.

These are not manifests, source observations, or recovery receipts. An original
must be hashed or bound to a previously hashed, unchanged source generation.
Only a closed pack is eligible. A pending SSD seal must pass the same install
and source-byte fences before use; partial ZIPs are never resumed.
"""
from __future__ import annotations

from contextlib import ExitStack
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
import time
import zipfile

from stockagent.data_sync.desync_snapshots import (
    SnapshotError, _canonical_json_bytes, _fsync_directory, _path_under, _safe_relative_path,
    atomic_write_bytes, atomic_write_json, validate_slug, write_immutable_json,
)
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from stockagent.data_sync.sealed_install_evidence import bind_interrupted_catalog_seal, catalog_seal_waiting

CONTRACT = 'sealed_pack_routing_hints_v1'
CATALOG_SEAL_CONTRACT = 'stockagent.catalog_sealed_pack_install.v1'
MAX_HINT_BYTES = 32 * 1024**2
_NAME = re.compile(r'[0-9a-f]{64}\.json\Z')
_TRANSIENT_PACK = re.compile(r'(?:blob|inventory|pack-[0-9]{4})-[0-9a-f]{32}\.partial\Z')


def _signature(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _boot_time_ns():
    for line in Path('/proc/stat').read_text().splitlines():
        if line.startswith('btime '):
            return int(line.split()[1]) * 10**9
    return None


def retire_abandoned_pack_work(workspace: Path, cold: Path, *, apply: bool, guard) -> dict:
    """Reclaim unpublished UUID pack, blob and inventory scratch."""
    from stockagent.data_sync.materialized_cache import process_references_many
    from stockagent.data_sync.packed_snapshots import PackedPublicationBusy, _try_publication_lock

    totals = {'files_eligible':0, 'allocated_bytes_eligible':0, 'files_removed':0,
              'allocated_bytes_reclaimed':0, 'deferred_scopes':0}
    for name, authority in (('packed', cold), ('private-packed', cold/'.local-state/private-history')):
        root = workspace/'build'/name
        if not os.path.lexists(root):
            continue
        if root.resolve(strict=True) != root or not root.is_dir():
            raise SnapshotError('abandoned pack staging differs from its enrolled root')
        with ExitStack() as held:
            boot_cutoff = None
            try:
                held.enter_context(_try_publication_lock(authority/'.local-state/locks/publish-retention-global.lock'))
            except PackedPublicationBusy:
                totals['deferred_scopes'] += 1
                # UUID work names are only kept in the writer's stack. No
                # publisher from this boot can resume a pre-boot temporary.
                boot_cutoff = _boot_time_ns()
                if boot_cutoff is None:
                    continue
            guard()
            candidates = []
            for path in root.iterdir():
                if not _TRANSIENT_PACK.fullmatch(path.name):
                    continue
                try:
                    info = path.lstat()
                except FileNotFoundError:
                    continue
                if (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and info.st_nlink == 1
                        and (boot_cutoff is None or max(info.st_mtime_ns, info.st_ctime_ns) < boot_cutoff)):
                    candidates.append((path, info))
            if not candidates:
                continue
            if process_references_many([path for path, _ in candidates], immutable_regular_paths=True):
                totals['deferred_scopes'] += 1
                continue
            for path, info in candidates:
                live = path.lstat()
                if live.st_nlink != 1 or _signature(info) != _signature(live):
                    continue
                allocated = info.st_blocks * 512
                totals['files_eligible'] += 1
                totals['allocated_bytes_eligible'] += allocated
                if apply:
                    path.unlink()
                    totals['files_removed'] += 1
                    totals['allocated_bytes_reclaimed'] += allocated
            if apply:
                _fsync_directory(root)
    return totals


def catalog_seal_evidence(directory, authority, dataset, attempt, digest, size):
    """Read a durable proof for one unchanged installed D object."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    from stockagent.data_sync.packed_snapshots import _object_relpath
    from stockagent.data_sync.stream_repack import _signature_matches

    if (not isinstance(dataset, str) or not re.fullmatch('[a-z0-9][a-z0-9-]{0,127}', dataset)
            or not isinstance(attempt, str) or not re.fullmatch('[a-f0-9]{32}', attempt)
            or not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest)
            or type(size) is not int or size <= 0):
        return None
    try:
        root = directory/'sealed-installs'
        proof = root/f'{dataset}-{attempt}-{digest}.json'
        try:
            raw = read_stable_bytes(proof, maximum=8192)
        except FileNotFoundError:
            raw = read_stable_bytes(root/(digest+'.json'), maximum=8192)
        evidence = json.loads(raw)
        if not isinstance(evidence, dict):
            return None
        hint = evidence.get('hint_sha256')
        if (evidence.get('contract') != CATALOG_SEAL_CONTRACT+'.object' or evidence.get('dataset') != dataset
                or evidence.get('attempt_id') != attempt or evidence.get('encoded_sha256') != digest
                or evidence.get('bytes') != size or not isinstance(hint, str) or not re.fullmatch('[a-f0-9]{64}', hint)):
            return None
        kind = evidence.get('object_kind', 'pack')
        if kind not in ('pack','blob') or kind == 'blob' and hint != digest:
            return None
        relative = _object_relpath('blobs', digest, '.blob') if kind == 'blob' else _object_relpath('packs', digest, '.zip')
        target = _path_under(authority, relative.as_posix(), 'installed catalog seal')
        info = target.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_size != size
                or not _signature_matches(target, evidence['D_signature'])):
            return None
        return evidence
    except (OSError, ValueError, AttributeError, TypeError, KeyError, SnapshotError):
        return None


def installed_catalog_seal(directory: Path, authority: Path, dataset: str, attempt: str, size: int | None,
                           *, expected_sha256=None):
    """Reconcile a D reservation using its exact proof, even after an interruption."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    if expected_sha256 is not None:
        proof = catalog_seal_evidence(directory, authority, dataset, attempt, expected_sha256, size)
        return {'encoded_sha256':expected_sha256, 'bytes':size, 'attempt_id':attempt} if proof else None

    receipts = directory/'sealed-installs'
    try:
        status = json.loads(read_stable_bytes(receipts/(dataset+'.json'), maximum=8192))
        if size is None:
            size = status.get('total_bytes')
        if type(size) is not int or size <= 0:
            return None
        if (status.get('contract') != CATALOG_SEAL_CONTRACT or status.get('dataset') != dataset
                or status.get('attempt_id') != attempt or status.get('state') != 'installed'
                or status.get('independently_verified_D') is not True or status.get('total_bytes') != size
                or status.get('bytes') != size):
            return None
        digest = status.get('encoded_sha256')
        evidence = catalog_seal_evidence(directory, authority, dataset, attempt, digest, size)
        if (not evidence or evidence['hint_sha256'] != status.get('hint_sha256')
                or evidence['D_signature'] != status.get('D_signature')):
            return None
        return {'encoded_sha256':digest, 'bytes':size, 'attempt_id':attempt}
    except (OSError, ValueError, AttributeError, TypeError, KeyError, SnapshotError):
        return None


class SourceCensusCheckpoint:
    """One sealed metadata index belonging to the current private operation."""

    def __init__(self, root, admit, *, volatile_scope=None, memory_checkpoint=None, durable_census=False):
        self.root = root
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if root.resolve(strict=True) != root or stat.S_IMODE(root.stat().st_mode) != 0o700 or root.stat().st_uid != os.geteuid():
            raise SnapshotError('source census checkpoint escaped its private owner')
        self.index, self.record = root/'census.sqlite', root/'census.json'
        self.admit = admit
        self.receipt = None
        self.volatile_scope = volatile_scope
        self.memory_checkpoint = memory_checkpoint
        self.durable_census = durable_census

    @property
    def caches_routed_hashes(self):
        return self.volatile_scope is not None or self.memory_checkpoint is not None

    def _memory_binding(self, binding):
        return hashlib.sha256(_canonical_json_bytes([binding, self.memory_checkpoint.volatile_scope])).hexdigest()

    def frozen_control_proofs(self, staging):
        """Reuse a private RAM index only for this operation and staging tree."""
        from stockagent.data_sync.packed_member_stream import read_stable_bytes

        if self.volatile_scope is None:
            return {}
        path = self.root / 'frozen-controls.proof'
        try:
            self._metadata(path)
            raw = read_stable_bytes(path, maximum=64 * 1024**2)
            digest, separator, body = raw.partition(b'\n')
            if separator and digest == hashlib.sha256(body).hexdigest().encode():
                value = json.loads(body)
                if (isinstance(value, list) and len(value) == 3 and value[:2] == [self.volatile_scope, staging]
                        and isinstance(value[2], dict) and isinstance(value[2].get('files'), dict)):
                    return value[2]
        except (OSError, ValueError, SnapshotError):
            pass
        return {}

    def save_frozen_control_proofs(self, staging, receipt):
        from stockagent import private_json

        if self.volatile_scope is None:
            return
        path = self.root / 'frozen-controls.proof'
        body = private_json.compact_plain_bytes([self.volatile_scope, staging, receipt])
        size = 65 + len(body)
        if size > 64 * 1024**2:
            return
        try:
            if os.path.lexists(path):
                self._metadata(path)
            with self.admit(self.root, size):
                atomic_write_bytes(path, hashlib.sha256(body).hexdigest().encode() + b'\n' + body,
                                   mode=0o600, durable=False)
        except (OSError, SnapshotError):
            # The current hashes were already checked. A missing accelerator
            # merely makes the next attempt hash again.
            return

    def _metadata(self, path):
        info = path.lstat()
        if (path.resolve(strict=True) != path or not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid() or info.st_nlink != 1 or info.st_mode & 0o022):
            raise SnapshotError('source census checkpoint file is not privately owned')
        return info

    def __enter__(self):
        return self

    def __exit__(self, _kind, error, _traceback):
        if isinstance(error, FileNotFoundError) or isinstance(error, SnapshotError) and any(
                text in str(error) for text in ('source file changed', 'source directory was replaced',
                    'observation cohort root was replaced', 'selected cohort directory changed',
                    'selected cohort symlink changed', 'partitioned head member is missing',
                    'partitioned head changed', 'captured partitioned', 'partitioned generation differs',
                    'frozen controls are absent', 'source entry disappeared',
                    'FinMind option checkpoint member is missing')):
            self.invalidate()

    def _copy(self, source, target, *, expected=None, progress=None, before_replace=None):
        before = self._metadata(source)
        digest = hashlib.sha256()
        work = 0
        with (self.admit(target.parent, before.st_size) as reserved,
              tempfile.NamedTemporaryFile(dir=target.parent, prefix='.census-', delete=False) as output):
            temporary = Path(output.name)
            try:
                with source.open('rb') as stream:
                    if _signature(os.fstat(stream.fileno())) != _signature(before):
                        raise SnapshotError('source census index changed while opening')
                    while chunk := stream.read(8*1024**2):
                        output.write(chunk)
                        digest.update(chunk)
                        work += len(chunk)
                        if progress is not None:
                            progress(work, before.st_size, reserved)
                    if (work != before.st_size or _signature(os.fstat(stream.fileno())) != _signature(before)
                            or _signature(source.lstat()) != _signature(before)):
                        raise SnapshotError('source census index changed during copy')
                result = digest.hexdigest()
                if expected is not None and result != expected:
                    raise SnapshotError('sealed source census index SHA differs')
                output.flush()
                os.fsync(output.fileno())
                if os.path.lexists(target):
                    self._metadata(target)
                if before_replace is not None:
                    before_replace()
                os.replace(temporary, target)
                _fsync_directory(target.parent)
                return result
            finally:
                temporary.unlink(missing_ok=True)

    def _read_record(self):
        if not os.path.lexists(self.record):
            return None
        if self._metadata(self.record).st_size > 16*1024:
            raise SnapshotError('source census checkpoint metadata exceeds its bound')
        value = json.loads(self.record.read_bytes())
        if not isinstance(value, dict):
            raise SnapshotError('source census checkpoint metadata is invalid')
        return value

    def retire_superseded(self, progress=None, *, replaced_receipt=None):
        """Return the space held by a rejected census under its original operation lock."""
        from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
        from stockagent.data_sync.materialized_cache import process_references_many

        value = self._read_record()
        replaced = value is not None and value.get('state') == 'sealed' and value == replaced_receipt
        if value is None or not (replaced or value.get('state') == 'superseded'):
            return
        expected = value.get('sha256')
        if (not re.fullmatch('[a-f0-9]{64}', str(expected))
                or not re.fullmatch('[a-f0-9]{64}', str(value.get('binding')))
                or type(value.get('bytes')) is not int or value['bytes'] <= 0):
            raise SnapshotError('superseded source census lacks exact index evidence')
        receipt = self.root / f'census-retirement-{expected}.json'
        if os.path.lexists(receipt):
            self._metadata(receipt)
        if not os.path.lexists(self.index):
            if receipt.exists():
                prior = json.loads(receipt.read_bytes())
                if prior.get('state') == 'unlink_planned' and prior.get('sha256') == expected:
                    _fsync_directory(self.root)
                    atomic_write_json(receipt, {**prior, 'state':'already_absent'}, durable=True)
            return
        self._metadata(self.index)
        before = payload_info(self.index)
        if before['size'] != value['bytes'] or before['nlink'] != 1 or before['xattrs']:
            raise SnapshotError('superseded source census index identity differs')
        if progress is not None:
            progress(0, before['size'], 0)
        if stable_payload_hash(self.index, before) != expected:
            raise SnapshotError('superseded source census index SHA differs')
        references = process_references_many((self.index,),
            inode_keys={(before['device'], before['inode'])}, include_current_process=True)
        if references:
            raise BlockingIOError('superseded source census index is still referenced')
        result = {'state':'unlink_planned', 'sha256':expected, 'binding':value['binding'],
                  'bytes':before['size'], 'allocated_bytes_reclaimed':0}
        atomic_write_json(receipt, result, durable=True)
        if payload_info(self.index) != before or self._read_record() != value:
            raise SnapshotError('superseded source census changed before retirement')
        if replaced:
            self.receipt = value
            self.invalidate()
        self.index.unlink()
        _fsync_directory(self.root)
        atomic_write_json(receipt, {**result, 'state':'retired',
            'allocated_bytes_reclaimed':before['allocated']}, durable=True)
        if progress is not None:
            progress(before['size'], before['size'], before['allocated'])

    def load(self, rows, binding, progress, *, repair_replaced_control=False):
        if self.memory_checkpoint is not None and not repair_replaced_control:
            summary = self.memory_checkpoint.load(rows, self._memory_binding(binding), progress)
            if summary is not None:
                if self.durable_census:
                    record = self._read_record()
                    if record and record.get('state') == 'sealed' and record.get('binding') == binding:
                        self.receipt = record  # Publish both scratch names to the existing retirement owner.
                return summary
        value = self._read_record()
        if (value is None or value.get('binding') != binding
                or not (value.get('state') == 'sealed'
                        or repair_replaced_control and value.get('state') == 'superseded')):
            return None
        summary = value.get('summary')
        if (not isinstance(summary, dict) or any(type(summary.get(name)) is not int or summary[name] < 0
                for name in ('files','directories','symlinks','logical_bytes'))
                or not re.fullmatch('[a-f0-9]{64}', str(value.get('sha256')))):
            raise SnapshotError('source census checkpoint counters differ')
        self.receipt = value
        if not self.index.exists():
            self.invalidate()
            return None
        info = self._metadata(self.index)
        if info.st_size != value.get('bytes'):
            self.invalidate()
            raise SnapshotError('source census checkpoint index identity differs')
        if self.volatile_scope and not rows.can_resume_volatile_census(info.st_size):
            return None  # A RAM checkpoint may not spill a copy into E.
        count = sum(summary[name] for name in ('files','directories','symlinks'))
        try:
            if rows.can_resume_volatile_census(info.st_size):
                self._resume_in_memory(rows, count, value['sha256'], progress)
            else:
                def copy(target):
                    if progress is not None:
                        progress(0, info.st_size, 0)
                    try:
                        self._copy(self.index, target, expected=value['sha256'], progress=progress)
                    except CapacityDeferred as error:
                        error.details['workspace_phase'] = 'reading_source_census_checkpoint'
                        raise

                from stockagent.data_sync.packed_metadata import MetadataWorkspaceCapacity

                try:
                    rows.resume_census_index(count, copy)
                except MetadataWorkspaceCapacity as error:
                    # The workspace can reject the empty SQLite scratch before
                    # the copy obtains its own lease. Schedule against the
                    # full sealed checkpoint size rather than the first page.
                    raise MetadataWorkspaceCapacity(error.available_bytes, error.minimum_free_bytes,
                        allocated_bytes=0, checkpoint_bytes=info.st_size) from error
        except SnapshotError as error:
            if str(error) in {'sealed source census index SHA differs', 'sealed source census changed during resume'}:
                self.invalidate()
            raise
        return summary

    def _resume_in_memory(self, rows, count, digest, progress):
        from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
        from stockagent.data_sync.packed_member_stream import read_stable_bytes

        before = payload_info(self.index)
        size = before['size']
        proof = None
        prior = None
        proof_path = self.root / 'resume-sha-proof.json'
        if self.volatile_scope is not None:
            proof = {'scope':self.volatile_scope, 'sha256':digest, 'generation':before,
                     'boot':Path('/proc/sys/kernel/random/boot_id').read_text().strip()}
            try:
                self._metadata(proof_path)
                prior = json.loads(read_stable_bytes(proof_path, maximum=8192))
            except (OSError, ValueError, SnapshotError):
                pass
        reuse = proof is not None and bool(proof['boot']) and prior == proof
        hash_bytes = 0 if reuse else size
        work = size + hash_bytes
        if progress is not None:
            progress(0, work, 0)
        if not reuse:
            notify = (lambda consumed: progress(consumed, work, 0)) if progress is not None else None
            if stable_payload_hash(self.index, before, progress=notify) != digest:
                raise SnapshotError('sealed source census index SHA differs')

        def copying(_status, remaining, pages):
            if progress is not None and pages:
                progress(hash_bytes + size * (pages - remaining) // pages, work, 0)

        rows.resume_volatile_census(count, self.index, copying)
        if payload_info(self.index) != before:
            raise SnapshotError('sealed source census changed during resume')
        if proof is not None and not reuse:
            try:
                payload = _canonical_json_bytes(proof)
                if len(payload) <= 8192:
                    with self.admit(self.root, len(payload)):
                        atomic_write_bytes(proof_path, payload, mode=0o600, durable=False)
            except (OSError, SnapshotError):
                pass  # Full verification already succeeded. Retry without this hint.

    def _seal_volatile(self, rows, size, progress, mark_building):
        from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash

        with self.admit(self.root, size) as reserved:
            with tempfile.NamedTemporaryFile(dir=self.root, prefix='.census-', delete=False) as output:
                temporary = Path(output.name)
            try:
                def copying(_status, remaining, pages):
                    if progress is not None and pages:
                        progress(size * (pages - remaining) // pages, size * 2, reserved)

                rows.backup_volatile_census(temporary, copying)
                before = payload_info(temporary)
                if before['size'] != size:
                    raise SnapshotError('volatile census backup size differs from the admitted index')
                notify = (lambda consumed: progress(size+consumed, size*2, reserved)) if progress is not None else None
                digest = stable_payload_hash(temporary, before, progress=notify)
                with temporary.open('rb') as stream:
                    os.fsync(stream.fileno())
                if os.path.lexists(self.index):
                    self._metadata(self.index)
                mark_building()
                os.replace(temporary, self.index)
                _fsync_directory(self.root)
                if progress is not None:
                    progress(size * 2, size * 2, reserved)
                return digest
            finally:
                temporary.unlink(missing_ok=True)

    def save(self, rows, binding, summary, progress, *, covered_predecessor=None, retirement_progress=None):
        clean_on_E = self.durable_census and not summary.get('routed_source_hashes')
        if clean_on_E:
            try:
                if self._save_local(rows, binding, summary, progress, covered_predecessor, retirement_progress):
                    return True
            except OSError as error:
                if error.errno not in {errno.ENOSPC, errno.EDQUOT}:
                    raise
            except sqlite3.Error as error:
                if getattr(error, 'sqlite_errorcode', None) != sqlite3.SQLITE_FULL:
                    raise
        if self.memory_checkpoint is not None:
            try:
                if self.memory_checkpoint.save(rows, self._memory_binding(binding), summary, progress):
                    return True
            except OSError as error:
                if error.errno not in {errno.ENOSPC, errno.EDQUOT}:
                    raise
            except sqlite3.Error as error:
                if getattr(error, 'sqlite_errorcode', None) != sqlite3.SQLITE_FULL:
                    raise
        if clean_on_E or (summary.get('routed_source_hashes') and self.volatile_scope is None):
            return False  # A transient routing cache must never require a full E rewrite.
        return self._save_local(rows, binding, summary, progress, covered_predecessor, retirement_progress)

    def _save_local(self, rows, binding, summary, progress, covered_predecessor, retirement_progress):
        source = rows.census_index()
        volatile_size = rows.volatile_census_bytes() if source is None else 0
        if source is None and not volatile_size:
            return False
        def mark_building():
            atomic_write_json(self.record, {'state':'building', 'binding':binding})

        # A new physical selection can be smaller yet fail to coexist with the
        # old disposable SSD index. Only the caller's exact full-selection
        # predecessor may retire after the new in-memory/on-disk walk is complete.
        for attempt in range(2):
            try:
                digest = (self._copy(source, self.index, progress=progress, before_replace=mark_building)
                          if source is not None else self._seal_volatile(rows, volatile_size, progress, mark_building))
                break
            except CapacityDeferred as error:
                if error.details['reason'] not in {'filesystem_headroom_exhausted',
                                                   'source_workspace_backing_headroom_exhausted'}:
                    raise
                if attempt or covered_predecessor is None:
                    return False
                prior = self._read_record()
                if (not prior or prior.get('state') != 'sealed' or prior.get('binding') == binding
                        or not covered_predecessor(prior.get('binding'))):
                    return False
                self.receipt = prior
                self.invalidate()
                try:
                    self.retire_superseded(progress=retirement_progress)
                except BlockingIOError:
                    # Another reader still owns its handle. The running census
                    # remains usable; the original retirement journal will retry.
                    return False
        value = {'state':'sealed', 'binding':binding, 'sha256':digest, 'bytes':self.index.stat().st_size,
                 'summary':summary}
        atomic_write_json(self.record, value, durable=self.durable_census)
        self.receipt = value
        return True

    def invalidate(self):
        if self.memory_checkpoint is not None:
            self.memory_checkpoint.invalidate()
        if self.receipt is not None:
            atomic_write_json(self.record, {**self.receipt, 'state':'superseded'})
            self.receipt = None

    def retirement_targets(self):
        if self.receipt is None:
            return {}
        return {str(self.index):self.receipt['sha256'],
                str(self.record):hashlib.sha256(self.record.read_bytes()).hexdigest()}


class SealedPackHints:
    def __init__(self, root: Path, cold: Path, source: Path, dataset: str):
        self.root = root.absolute()
        self.binding = {'contract': CONTRACT, 'cold': str(cold), 'source': str(source),
                        'dataset': validate_slug(dataset, 'checkpoint dataset')}
        if (self.root.resolve() != self.root or self.root.is_relative_to(cold)
                or self.root.is_relative_to(source)):
            raise SnapshotError('sealed-pack hints must remain in their real private journal')
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = self.root.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o700):
            raise SnapshotError('sealed-pack hint owner/permissions differ')
        self._root_identity = (info.st_dev, info.st_ino)
        self.receipts: dict[str, dict] = {}
        self.landings: dict[str, Path] = {}
        self.statistics = {'hint_files': 0, 'files_loaded': 0, 'objects_loaded': 0,
                           'missing_objects': 0, 'rejected': 0}

    def publication_member_index(self, estimate):
        """The live publisher owns its disposable SQLite index.

        Direct reader and offline trial calls to member_index still enforce
        explicit bounds. Preserve a zero grant and make the RAM/E decision
        before loading any receipts, never by replaying a partially fed index.
        """
        from stockagent.data_sync.packed_metadata import volatile_growth_bytes

        if type(estimate) is not int or estimate < 0:
            raise ValueError("invalid retry estimate")
        if not estimate:
            return self.member_index(0)
        free = volatile_growth_bytes()
        # The growth probe has already subtracted the codec margin.
        if not free:
            return self.member_index(0)
        index = self.member_index(min(estimate, free))
        grow = getattr(index, 'use_publisher_headroom', None)
        if grow is not None:
            grow()
        return index

    @staticmethod
    def member_index(volatile_index_bytes):
        from stockagent.data_sync.packed_metadata import MetadataRows

        def encode(row):
            # The path is already the primary key, and a sealed ZIP member has
            # that exact path. This lookup needs only one copy of the pack SHA.
            return {'path': row['path'], 'kind': 'file', 'size': row['size'], 'mode': row['mode'],
                    'sha256': row['sha256'], 'pack_sha256': row['storage']['object_sha256']}

        def decode(row):
            row['storage'] = {'kind': 'pack', 'member': row['path'], 'object_sha256': row.pop('pack_sha256')}
            return row

        return MetadataRows(encode, decode, volatile_index_bytes=volatile_index_bytes)

    def install(self, seal, item, *, volatile_pack=False, **options):
        """Bind each native D incoming inode before writing and resume it under the dataset owner."""
        from stockagent.data_sync import packed_snapshots as packed
        from stockagent.data_sync.packed_archive_headroom import _reconcile_incoming
        from stockagent.data_sync import packed_object_placement as placement
        from stockagent.data_sync.materialized_cache import process_references_many
        from stockagent.data_sync import cold_primary, workspace_volume

        cold = Path(self.binding['cold'])
        digest, size = item['sha256'], item['bytes']
        destination = cold/item['relpath']
        stage_name = 'private-packed' if cold.name == 'private-history' else 'packed'
        kind = item.get('kind')
        landing_kind = 'chunk' if kind == 'blob' and seal.suffix == '.sealed-chunk' else kind
        stage = placement.WORKSPACE/'build'/stage_name
        if volatile_pack:
            buffer = seal.parent
            parent_info, seal_info = buffer.lstat(), seal.lstat()
            if (cold != packed._NATIVE_PARTITIONED_AUTHORITY
                    or packed.VOLATILE_PRIVATE_PACK_ROOTS.get(self.binding['dataset']) != Path(self.binding['source']).name
                    or kind != 'pack' or type(size) is not int
                    or not 0 < size <= packed.VOLATILE_SOURCE_PACK_BYTES + 16 * 1024**2
                    or buffer.parent != Path('/dev/shm') or not buffer.name.startswith('stockagent-source-pack-')
                    or buffer.resolve(strict=True) != buffer or not stat.S_ISDIR(parent_info.st_mode)
                    or stat.S_IMODE(parent_info.st_mode) != 0o700 or parent_info.st_uid != os.geteuid()
                    or not re.fullmatch(r'pack-[0-9]{4}-[a-f0-9]{32}\.partial', seal.name)
                    or not stat.S_ISREG(seal_info.st_mode) or seal_info.st_uid != os.geteuid()
                    or seal_info.st_nlink != 1 or seal_info.st_size != size):
                raise SnapshotError('volatile sealed pack is outside its enrolled private publisher')
            workspace_volume.check()
        if (cold not in packed._NATIVE_IMMUTABLE_ROOTS or kind not in ('pack','blob')
                or options.get('write_admission') is None or options.get('on_incoming') is not None
                or not volatile_pack and (seal.name != self.binding['dataset']+'-'+digest+'.sealed-'+landing_kind
                                          or seal.parent != stage)):
            return packed._install_immutable_object(cold,seal,destination,expected_sha256=digest,**options)
        # A closed E or RAM pack needs no new payload allocation on E.
        if ((not volatile_pack and workspace_volume.path('build')/stage_name != seal.parent) or seal.resolve(strict=True) != seal
                or destination != cold/packed._object_relpath(kind+'s',digest,'.blob' if kind=='blob' else '.zip')
                or type(size) is not int or size <= 0):
            raise SnapshotError('sealed incoming is outside its dataset staging scope')
        self._recheck_root()
        directory = self.root/'D-incoming'
        directory.mkdir(mode=0o700,exist_ok=True)
        if directory.resolve(strict=True) != directory or stat.S_IMODE(directory.stat().st_mode) != 0o700:
            raise SnapshotError('catalog incoming journal directory changed')
        path = directory/(digest+'.json')
        binding = {'contract':'stockagent.catalog_incoming.v1','scope':self.binding,'sha256':digest,'bytes':size}
        if kind == 'blob':
            binding['object_kind'] = kind

        def commit_d(temporary, **install_options):
            directories = set()
            reused = packed._install_immutable_object(cold,temporary,destination,expected_sha256=digest,
                                                      **{**install_options, 'pending_directories':directories})
            packed._flush_object_directories(directories)
            return reused

        def bind(incoming):
            info = incoming.lstat()
            if (os.path.lexists(path) or incoming.parent != cold/'.local-state/incoming'
                    or not re.fullmatch(r'object-[a-f0-9]{32}\.partial',incoming.name)
                    or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != 0
                    or info.st_uid != os.geteuid()):
                raise SnapshotError('catalog incoming creation does not match the empty owned inode')
            atomic_write_json(path, {**binding, 'incoming':{'name':incoming.name,'device':info.st_dev,
                'inode':info.st_ino,'mode':info.st_mode,'uid':info.st_uid}}, durable=True)

        if os.path.lexists(path):
            journal = placement.regular_document(path)
            if journal.get('object_kind','pack') != kind or any(journal.get(k) != v for k,v in binding.items()):
                raise SnapshotError('pending incoming belongs to a different sealed pack')
            owned = journal.get('incoming')
            if owned is not None:
                if not isinstance(owned,dict) or not re.fullmatch(r'object-[a-f0-9]{32}\.partial',str(owned.get('name',''))):
                    raise SnapshotError('pending catalog incoming name is invalid')
                incoming = cold/'.local-state/incoming'/owned['name']
                complete = False
                if os.path.lexists(incoming):
                    info = incoming.lstat()
                    complete = (not os.path.lexists(destination) and stat.S_ISREG(info.st_mode)
                        and info.st_nlink == 1 and info.st_size == size and info.st_dev == owned.get('device')
                        and info.st_ino == owned.get('inode') and info.st_mode == owned.get('mode')
                        and info.st_uid == owned.get('uid') and incoming.resolve(strict=True) == incoming)
                source_generation = _signature(seal.lstat())
                packed._check_encoded_seal(seal,digest,size)
                if complete:
                    alias = cold_primary.d_primary_incoming_alias(incoming)
                    if process_references_many([incoming,alias], immutable_regular_paths=True, include_current_process=True):
                        raise BlockingIOError('catalog incoming still has a reader')
                    if cold_primary.hash_mounted_d_file(incoming,size,incoming=True) != digest:
                        raise SnapshotError('interrupted catalog incoming differs from the sealed bytes')
                # The complete payload already occupies D. Only the namespace
                # commit needs new capacity. A partial unlink must also work
                # when the volume is too full to admit another payload.
                admission = (options['write_admission'](max(1,os.statvfs(cold).f_frsize)) if complete else
                    packed._try_publication_lock(workspace_volume.path('migration')/'cold-install-write-owner.lock'))
                with admission:
                    if _signature(seal.lstat()) != source_generation:
                        raise SnapshotError('sealed catalog input changed during incoming recovery')
                    if complete:
                        if _signature(incoming.lstat()) != _signature(info):
                            raise SnapshotError('interrupted catalog incoming changed before publication')
                        if process_references_many([incoming,alias],immutable_regular_paths=True,include_current_process=True):
                            raise BlockingIOError('catalog incoming still has a reader')
                        reused = commit_d(incoming)
                        if not options.get('retain_source'):
                            if _signature(seal.lstat()) != source_generation:
                                raise SnapshotError('sealed catalog input changed before retirement')
                            seal.unlink()
                            _fsync_directory(seal.parent)
                        path.unlink()
                        _fsync_directory(directory)
                        if options.get('on_copy') is not None:
                            options['on_copy'](size)
                        return reused
                    # Only the inode durably recorded before the stream may be
                    # removed. A full input still exists throughout recovery.
                    _reconcile_incoming(cold,destination,item,journal,path,process_references_many)
            path.unlink()
            _fsync_directory(directory)
        generation = _signature(seal.lstat())
        # The buffer unlink is an independent volume transaction. Commit the D
        # directory first, including an existing winner from another attempt.
        result = commit_d(seal, **{**options, 'retain_source':True, 'on_incoming':bind})
        if not options.get('retain_source'):
            if result:
                packed._check_encoded_seal(seal,digest,size)
            if _signature(seal.lstat()) != generation:
                raise SnapshotError('sealed catalog input changed before retirement')
            seal.unlink()
            _fsync_directory(seal.parent)
        if os.path.lexists(path):
            path.unlink()
            _fsync_directory(directory)
        return result

    def _recheck_root(self):
        info = self.root.lstat()
        if (not stat.S_ISDIR(info.st_mode) or self.root.resolve() != self.root
                or (info.st_dev, info.st_ino) != self._root_identity
                or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700):
            raise SnapshotError('sealed-pack hint authority changed')

    def _read(self, path):
        self._recheck_root()
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as stream:
            before = os.fstat(stream.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                    or before.st_size > MAX_HINT_BYTES):
                raise SnapshotError('sealed-pack hint is not bounded owned metadata')
            raw = stream.read(MAX_HINT_BYTES + 1)
            after = os.fstat(stream.fileno())
        if (_signature(before) != _signature(after)
                or _signature(after) != _signature(path.lstat())
                or len(raw) != before.st_size
                or hashlib.sha256(raw).hexdigest() != path.stem):
            raise SnapshotError('sealed-pack hint signature/hash differs')
        self._recheck_root()
        return json.loads(raw)

    def _validate(self, document):
        from stockagent.data_sync import packed_snapshots as packed
        if not isinstance(document, dict) or document.get('binding') != self.binding:
            raise SnapshotError('sealed-pack hint source/authority binding differs')
        item, rows = document.get('object'), document.get('files')
        if not isinstance(item, dict) or not isinstance(rows, list) or not 1 <= len(rows) <= packed.MAX_PACK_MEMBERS:
            raise SnapshotError('sealed-pack hint is not one bounded pack')
        digest = packed._validate_hash(item.get('sha256'), 'sealed pack')
        if (set(item) != {'bucket', 'bytes', 'file_count', 'kind', 'logical_bytes', 'relpath', 'sha256'}
                or item.get('kind') != 'pack'
                or item.get('relpath') != packed._object_relpath('packs', digest, '.zip').as_posix()
                or any(type(item.get(k)) is not int or item[k] < 0 for k in
                       ('bucket', 'bytes', 'file_count', 'logical_bytes'))
                or not 0 <= item['bucket'] < 4096 or item['file_count'] != len(rows)):
            raise SnapshotError('sealed-pack hint descriptor differs')
        previous = ''
        for row in rows:
            if not isinstance(row, dict):
                raise SnapshotError('invalid sealed-pack file hint')
            name = row.get('path')
            # Stored names must already be canonical relative POSIX paths.
            # Check their components without constructing a Path for every row.
            parts = name.split('/') if isinstance(name, str) else ()
            if (not parts or not all(parts) or '.' in parts or '..' in parts or '\0' in name
                    or name <= previous or row.get('kind') != 'file'
                    or type(row.get('size')) is not int or row['size'] < 0
                    or type(row.get('mode')) is not int
                    or row.get('storage') != {'kind': 'pack', 'member': name, 'object_sha256': digest}):
                raise SnapshotError('invalid sealed-pack member/order/storage')
            previous = name
        # Reuse the canonical size/SHA/mode/member/count validator, not a second
        # file semantics implementation. This temporary shape is NOT published.
        packed._validate_inventory({'schema_version': 1, 'source': {
            'files': len(rows), 'directories': 0, 'symlinks': 0,
            'logical_bytes': item['logical_bytes']}, 'archive': {'objects': [item]}}, rows,
            retain_object_members=False)
        return item, rows

    def load_into(self, rows, objects, *, staging=None, progress=None):
        """Load bounded fragments; current original SHA is ALWAYS checked later.

        Invalid cache entries are preserved and counted, never accepted or used
        to block a fresh canonical publication. Missing objects simply disable
        the corresponding hint. Existing committed inventories retain priority.
        """
        from stockagent.data_sync.packed_metadata import MetadataWorkspaceCapacity

        self._recheck_root()
        # The incoming writer's own subjournal is not a rejected pack hint.
        # Retain the normal rejection path for a substituted symlink or file.
        paths = sorted(path for path in self.root.iterdir()
                       if not (path.name == 'D-incoming' and stat.S_ISDIR(path.lstat().st_mode)))
        last = 0.0
        for number, path in enumerate(paths):
            if progress is not None and time.monotonic() - last >= 5:
                progress(number, len(paths))
                last = time.monotonic()
            if not _NAME.fullmatch(path.name):
                if not path.name.startswith('.syncthing.'):
                    self.statistics['rejected'] += 1
                continue
            try:
                document = self._read(path)
                item, members = self._validate(document)
                self.receipts[str(path)] = {'path': str(path), 'sha256': path.stem}
                self.statistics['hint_files'] += 1
                if rows is None:
                    continue
                target = _path_under(Path(self.binding['cold']), item['relpath'], 'sealed pack')
                try:
                    observed = target.lstat()
                except FileNotFoundError:
                    seal = staging / (self.binding['dataset']+'-'+item['sha256']+'.sealed-pack') if staging else None
                    if seal is None or not seal.exists():
                        self.statistics['missing_objects'] += 1
                        continue
                    observed = seal.lstat()
                    if stat.S_ISREG(observed.st_mode) and observed.st_size == item['bytes']:
                        self.landings[item['sha256']] = seal
                if not stat.S_ISREG(observed.st_mode) or observed.st_size != item['bytes']:
                    self.statistics['rejected'] += 1
                    continue
                for member in members:
                    rows.upsert(member)
                objects[item['sha256']] = item
                self.statistics['files_loaded'] += len(members)
                self.statistics['objects_loaded'] += 1
            except MetadataWorkspaceCapacity:
                raise
            except (OSError, SnapshotError, ValueError, TypeError, KeyError, RecursionError):
                self.statistics['rejected'] += 1
        self._recheck_root()
        if progress is not None:
            progress(len(paths), len(paths))

    def recover_member_rows(self, seal, digest):
        """Rebuild missing routing hints from a closed writer-owned ZIP.

        This does not register any hint. The installer must first verify the
        entire encoded SHA on D and recheck the E generation.
        """
        from stockagent.data_sync import packed_snapshots as packed

        if seal.name != self.binding['dataset']+'-'+digest+'.sealed-pack':
            raise SnapshotError('unbound seal is outside its original dataset')
        self._recheck_root()
        fd = os.open(seal, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as stream:
            before = os.fstat(stream.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                    or before.st_nlink != 1 or not 0 < before.st_size):
                raise SnapshotError('unbound seal is not a closed owned pack')
            rows, names = [], set()
            with zipfile.ZipFile(stream) as archive:
                members = archive.infolist()
                if not 0 < len(members) <= packed.MAX_PACK_MEMBERS:
                    raise SnapshotError('unbound seal has an invalid member count')
                for member in members:
                    name, file_mode = member.filename, member.external_attr >> 16
                    if (name in names or _safe_relative_path(name, 'unbound seal member').as_posix() != name
                            or not stat.S_ISREG(file_mode) or member.flag_bits & 1
                            or member.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)):
                        raise SnapshotError('unbound seal member is outside the stock pack grammar')
                    names.add(name)
                    with archive.open(member) as body:
                        value = hashlib.file_digest(body, 'sha256').hexdigest()
                    rows.append({'path':name, 'kind':'file', 'mode':stat.S_IMODE(file_mode),
                                 'size':member.file_size, 'sha256':value,
                                 'storage':{'kind':'pack', 'member':name, 'object_sha256':digest}})
            if _signature(before) != _signature(os.fstat(stream.fileno())) or _signature(before) != _signature(seal.lstat()):
                raise SnapshotError('unbound seal changed while recovering member identities')
        item = {'bucket':0, 'bytes':before.st_size, 'file_count':len(rows), 'kind':'pack',
                'logical_bytes':sum(row['size'] for row in rows), 'sha256':digest,
                'relpath':packed._object_relpath('packs', digest, '.zip').as_posix()}
        return item, rows

    def record(self, item, entries):
        return self.record_rows(item, (entry.inventory_row() for entry in entries))

    def record_rows(self, item, rows):
        self._recheck_root()
        document = {'binding': self.binding, 'object': item,
                    'files': sorted(rows, key=lambda row: row['path'])}
        self._validate(document)
        raw = _canonical_json_bytes(document)
        if len(raw) > MAX_HINT_BYTES:
            self.statistics['rejected'] += 1
            return
        path = self.root / (hashlib.sha256(raw).hexdigest() + '.json')
        if path.exists() or path.is_symlink():
            try:
                self._read(path)
            except (OSError, SnapshotError, ValueError, RecursionError):
                self.statistics['rejected'] += 1
                return  # Preserve bad cache evidence; never overwrite it.
        else:
            write_immutable_json(path, document)
        if str(path) not in self.receipts:
            self.statistics['hint_files'] += 1
        self.receipts[str(path)] = {'path': str(path), 'sha256': path.stem}
        self._recheck_root()
        return path.stem

    def landing_objects(self, digests):
        """Use a cheap tail hint, then fully validate each matching seal journal."""
        wanted = set(digests)
        for path in sorted(self.root.iterdir()):
            if not _NAME.fullmatch(path.name) or not wanted:
                continue
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(fd, 'rb') as stream:
                    info = os.fstat(stream.fileno())
                    if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_HINT_BYTES:
                        continue
                    stream.seek(max(0, info.st_size - 2048))
                    tail = stream.read(2048)
                if not any(digest.encode() in tail for digest in wanted):
                    continue
                item, _ = self._validate(self._read(path))
                if item['sha256'] in wanted:
                    wanted.remove(item['sha256'])
                    yield item, path.stem
            except (OSError, SnapshotError, ValueError, TypeError, KeyError, RecursionError):
                continue
