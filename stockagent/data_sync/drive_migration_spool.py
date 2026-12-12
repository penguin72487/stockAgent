"""Stage fixed, independently verified cold releases in a private Drive folder."""

from __future__ import annotations

from collections import deque
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tarfile
from threading import Timer
import time

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import (
    SnapshotError,
    _fsync_directory,
    _safe_relative_path,
    atomic_write_json,
    rename_without_overwrite,
    sha256_file,
    validate_slug,
)
from stockagent.data_sync.packed_member_stream import read_stable_bytes

CONTRACT = 'stockagent.drive_migration_spool.v1'
PROVIDER_SHA256 = 'provider_sha256'
EQUIVALENT_RECOVERY = CONTRACT+'.equivalent_recovery'
MIGRATION_ENCODED_EVIDENCE = CONTRACT+'.migration_encoded_evidence'
QUOTA_PROJECT_ID = re.compile(r'[a-z][a-z0-9-]{4,28}[a-z0-9]')
MAX_CONTROL_BYTES = 32 * 1024**2
BLOCK_BYTES = 8 * 1024**2


def identity(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def cloud_proof(remote, *, allow_provider_sha256=False):
    return remote.get('independent_download_readback') is True or (
        allow_provider_sha256 and remote.get('independent_download_readback') is False
        and remote.get('verification') == PROVIDER_SHA256)


def document(path, maximum=MAX_CONTROL_BYTES):
    if path.resolve() != path:
        raise SnapshotError('Drive spool control is redirected')
    value = json.loads(read_stable_bytes(path, maximum=maximum))
    if not isinstance(value, dict):
        raise SnapshotError('Drive spool control must be an object')
    return value


def recovery_alias(stage, original):
    """Resolve an exact carrier uploaded under the existing app's file access."""
    path = stage/'rclone-restore.json'
    if not path.is_file():
        return None
    alias = document(path)
    if (original.get('remote') is not None or original.get('independent_full_download') is not True
            or alias.get('contract') != CONTRACT+'.remote' or not cloud_proof(alias)
            or alias.get('original_file_id') != original.get('file_id')
            or not isinstance(alias.get('remote'), str) or not alias.get('file_id')
            or any(alias.get(key) != original.get(key) for key in ('sha256','bytes','plan_sha256'))
            or alias.get('plan_sha256') != stage.name):
        raise SnapshotError('Drive restore alias differs from the original carrier proof')
    return alias


def _signature(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _recovery_document(path):
    if path.resolve() != path:
        raise SnapshotError('Drive reconstruction receipt is redirected')
    raw = read_stable_bytes(path, maximum=MAX_CONTROL_BYTES)
    proof = json.loads(raw)
    if not isinstance(proof, dict):
        raise SnapshotError('Drive reconstruction receipt must be an object')
    return proof, hashlib.sha256(raw).hexdigest()


def _public_recovery_release(cold, eligible, proof):
    from stockagent.data_sync.private_source_links import manifest_source_links

    name = validate_slug(proof.get('dataset'), 'Drive dataset')
    snapshot = validate_slug(proof.get('snapshot_id'), 'Drive snapshot')
    if name not in eligible:
        raise SnapshotError('Drive candidate is outside the public catalog')
    selected = packed.resolve_packed_snapshot_id(cold, name, snapshot, require_objects=False)
    metadata = selected.manifest.get('metadata', {})
    if (selected.manifest_sha256 != proof.get('manifest_sha256')
            or metadata.get('shared_export') == 'false' or metadata.get('nas_export') == 'false'
            or manifest_source_links(selected) or metadata.get('consistent_sqlite_bindings') not in (None, '[]')):
        raise SnapshotError('Drive candidate does not match its fixed public reconstruction')
    return selected


def _require_original_reconstruction(selected, proof):
    source = selected.manifest['source']
    archive = selected.manifest['archive']
    if 'independently_reconstructed_bytes' in proof:
        full_extent = proof['independently_reconstructed_bytes'] == source['logical_bytes']
    else:
        # The original verifier emitted complete file counts and encoded
        # lengths before emitting logical byte totals as a separate field.
        full_extent = (proof.get('source_files') == source['files']
                       and proof.get('inventory_sha256') == archive['inventory']['sha256']
                       and proof.get('verified_object_bytes') == sum(row['bytes'] for row in archive['objects']))
    if (proof.get('contract') != 'all_catalog_incremental_migration_v1'
            or proof.get('full_original_file_reconstruction_verified') is not True
            or proof.get('proof_scope') != 'fixed_D_release_not_NAS_or_source_retirement'
            or source['files'] != proof.get('independently_reconstructed_files')
            or not full_extent):
        raise SnapshotError('Drive candidate does not match an original-file reconstruction')


def check_equivalent_recovery(cold, catalog, proof):
    eligible = {row['dataset'] for row in catalog['datasets'] if row.get('publish') is True}
    selected = _public_recovery_release(cold, eligible, proof)
    donor, digest = _recovery_document(Path(proof['original_recovery_receipt']))
    if (digest != proof.get('original_recovery_receipt_sha256')
            or donor.get('dataset') != proof.get('dataset') or donor.get('snapshot_id') == proof['snapshot_id']):
        raise SnapshotError('Drive equivalent recovery lost its fixed donor identity')
    original = _public_recovery_release(cold, eligible, donor)
    _require_original_reconstruction(original, donor)
    archive, original_archive = selected.manifest['archive'], original.manifest['archive']
    versions = selected.manifest['schema_version'], original.manifest['schema_version']
    formats = archive['format'], original_archive['format']
    compatible = (versions[0] == versions[1] and formats[0] == formats[1]) or (
        set(versions) == {1, 2}
        and set(formats) == {'stockagent-path-bucket-zip-v1','stockagent-chunked-path-bucket-zip-v2'}
        and donor.get('chunked_files_verified') == 0)
    if (not compatible or selected.manifest['source'] != original.manifest['source']
            or archive['inventory'] != original_archive['inventory']
            or sorted(archive['objects'], key=lambda row:row['relpath']) !=
                sorted(original_archive['objects'], key=lambda row:row['relpath'])):
        raise SnapshotError('Drive equivalent recovery differs from the proven encoded closure')
    return selected


def encoded_members(cold, selected):
    """List the exact complete encoded closure of one checked manifest."""
    archive = selected.manifest['archive']
    for item in [archive['inventory'], *archive['objects'], {
            'relpath':selected.manifest_path.relative_to(cold).as_posix(),
            'sha256':selected.manifest_sha256, 'bytes':selected.manifest_path.stat().st_size}]:
        path = _safe_relative_path(item['relpath'], 'Drive member').as_posix()
        row = {'relative':path, 'sha256':packed._validate_hash(item['sha256'], 'Drive SHA'),
               'bytes':item['bytes']}
        if type(row['bytes']) is not int or row['bytes'] < 0:
            raise SnapshotError('Drive source member length differs')
        yield row


def fixed_members(cold, catalog, evidence_paths, *, retain_objects=(), transfer_objects=None,
                  migration_request=None):
    """Bind exact encoded members to the enrolled original-file or migration evidence."""
    eligible = {row['dataset'] for row in catalog['datasets'] if row.get('publish') is True}
    bindings, members, payload, inventories = [], {}, set(), set()
    for evidence in evidence_paths:
        proof, digest = _recovery_document(evidence)
        if proof.get('contract') == EQUIVALENT_RECOVERY:
            selected = check_equivalent_recovery(cold, catalog, proof)
        else:
            selected = _public_recovery_release(cold, eligible, proof)
            if proof.get('contract') == MIGRATION_ENCODED_EVIDENCE:
                if (not migration_request or proof.get('request_sha256') != migration_request
                        or proof.get('full_original_file_reconstruction_verified') is not False):
                    raise SnapshotError('Drive migration evidence differs from its active request')
            else:
                _require_original_reconstruction(selected, proof)
        name, snapshot = proof['dataset'], proof['snapshot_id']
        manifest = selected.manifest
        archive = manifest['archive']
        payload.update(row['relpath'] for row in archive['objects'])
        inventories.add(archive['inventory']['relpath'])
        for row in encoded_members(cold, selected):
            if members.setdefault(row['relative'], row) != row:
                raise SnapshotError('Drive source has conflicting immutable member identities')
        bindings.append({'dataset': name, 'snapshot_id': snapshot, 'manifest_sha256': selected.manifest_sha256,
                         'recovery_receipt': str(evidence), 'recovery_receipt_sha256': digest})
    if not bindings or len({item['dataset'] for item in bindings}) != 1:
        raise SnapshotError('a Drive package must contain one dataset')
    if len({item['snapshot_id'] for item in bindings}) != len(bindings):
        raise SnapshotError('Drive package contains duplicate releases')
    retained = set(retain_objects)
    if transfer_objects is not None:
        if retained or not set(transfer_objects) <= payload:
            raise SnapshotError('Drive partial carrier has objects outside its fixed manifests')
        retained = payload - set(transfer_objects)
    if not retained <= payload or retained & inventories:
        raise SnapshotError('Drive retained objects differ from their fixed manifests')
    plan = {'contract': CONTRACT, 'dataset': bindings[0]['dataset'],
            'releases': sorted(bindings, key=lambda item: item['snapshot_id']),
            'members': [members[key] for key in sorted(members.keys()-retained)]}
    if retained:
        plan['retained_objects'] = sorted(retained)
    return plan


class _HashReader:
    def __init__(self, stream, progress=None):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.progress = progress
        self.bytes = 0

    def read(self, size):
        block = self.stream.read(size)
        self.digest.update(block)
        if self.progress is not None:
            self.bytes += len(block)
            self.progress(self.bytes)
        return block


class _HashWriter:
    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()

    def write(self, block):
        self.digest.update(block)
        return self.stream.write(block)


def carrier_bound(plan):
    # PAX long-name headers and the tar end-of-record pad are bounded by
    # metadata size. Payload remains in its original encoding.
    return (sum((row['bytes'] + 511)//512*512 + 4096 for row in plan['members'])
            + len(json.dumps(plan).encode()) + tarfile.RECORDSIZE + 8192)


def _source(cold, relative):
    safe = _safe_relative_path(relative, 'Drive member')
    path = cold.joinpath(*safe.parts)
    if path.parent.resolve(strict=True) != path.parent:
        raise SnapshotError('Drive member parent is redirected')
    return path


def seal_carrier(cold, plan, stage, *, progress=lambda _event: None):
    """Read each immutable D member once and hash it during sequential tar output."""
    stage.mkdir(mode=0o700, parents=True, exist_ok=True)
    if stage.resolve() != stage or stage.stat().st_mode & 0o077:
        raise SnapshotError('Drive spool stage must be a private directory')
    plan_sha = identity(plan)
    receipt_path = stage/'sealed.json'
    carrier = stage/(plan_sha+'.tar')
    if os.path.lexists(receipt_path):
        receipt = document(receipt_path)
        if (receipt.get('plan_sha256') != plan_sha or not carrier.is_file() or carrier.is_symlink()
                or receipt.get('bytes') != carrier.stat().st_size
                or receipt.get('sha256') != sha256_file(carrier)):
            raise SnapshotError('sealed Drive carrier differs from its durable receipt')
        return receipt
    temporary = stage/(plan_sha+'.partial')
    source_signatures = {}
    if os.path.lexists(carrier):
        # A crash between sealing and publishing the receipt can be reconciled
        # through the same exact member validator used for restoration.
        digest = check_carrier(carrier, plan)
    else:
        if os.path.lexists(temporary):
            partial = temporary.lstat()
            if not stat.S_ISREG(partial.st_mode) or partial.st_nlink != 1 or partial.st_uid != os.geteuid():
                raise SnapshotError('incomplete Drive carrier is not an owned scratch file')
            temporary.unlink()
        from io import BytesIO
        encoded = json.dumps(plan, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
        completed = 0
        total = sum(row['bytes'] for row in plan['members'])
        with temporary.open('xb') as stream:
            output = _HashWriter(stream)
            with tarfile.open(mode='w|', fileobj=output, format=tarfile.PAX_FORMAT,
                              bufsize=BLOCK_BYTES, copybufsize=BLOCK_BYTES) as tape:
                entry = tarfile.TarInfo('stockagent-drive-plan.json')
                entry.size = len(encoded)
                tape.addfile(entry, BytesIO(encoded))
                for row in plan['members']:
                    path = _source(cold, row['relative'])
                    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC), 'rb') as member:
                        before = os.fstat(member.fileno())
                        if not stat.S_ISREG(before.st_mode) or before.st_size != row['bytes']:
                            raise SnapshotError('Drive source member changed before encoding')
                        entry = tarfile.TarInfo(row['relative'])
                        entry.size = before.st_size
                        entry.mode = stat.S_IMODE(before.st_mode)
                        entry.mtime = before.st_mtime_ns // 10**9
                        reader = _HashReader(member, lambda count: progress({
                            'stage':'sealing', 'completed_bytes':completed+count, 'total_bytes':total}))
                        tape.addfile(entry, reader)
                        if (reader.digest.hexdigest() != row['sha256']
                                or _signature(before) != _signature(os.fstat(member.fileno()))
                                or _signature(before) != _signature(path.lstat())):
                            raise SnapshotError('Drive member changed or failed its full SHA-256')
                        if row['relative'].startswith(('objects/packs/', 'objects/blobs/')):
                            source_signatures[row['relative']] = list(_signature(before))
                    completed += row['bytes']
                    progress({'stage': 'sealing', 'completed_bytes': completed, 'total_bytes': total})
            stream.flush()
            os.fsync(stream.fileno())
            digest = output.digest.hexdigest()
        if temporary.stat().st_size > carrier_bound(plan):
            raise SnapshotError('Drive carrier exceeded its exact workspace admission')
        rename_without_overwrite(temporary, carrier)
        _fsync_directory(stage)
    receipt = {'contract': CONTRACT+'.sealed', 'plan_sha256': plan_sha, 'carrier': str(carrier),
               'sha256': digest, 'bytes': carrier.stat().st_size, 'members': len(plan['members']),
               'signature': list(_signature(carrier.lstat())), 'source_signatures': source_signatures}
    atomic_write_json(receipt_path, receipt, durable=True)
    return receipt


def check_carrier(path, plan, *, consume=None, expected_sha256=None, progress=None):
    """Stream the exact closure. Restorers supply an already fenced member sink."""
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or path.resolve() != path:
        raise SnapshotError('Drive restore carrier is redirected')
    members = {item['relative']: item for item in plan['members']}
    seen = set()
    with path.open('rb') as stream:
        carrier = _HashReader(stream, progress)
        with tarfile.open(fileobj=carrier, mode='r|', bufsize=BLOCK_BYTES) as tape:
            control = tape.next()
            if (control is None or control.name != 'stockagent-drive-plan.json' or not control.isfile()
                    or not 0 < control.size <= MAX_CONTROL_BYTES
                    or json.loads(tape.extractfile(control).read()) != plan):
                raise SnapshotError('Drive restore plan differs')
            while (entry := tape.next()) is not None:
                row = members.get(entry.name)
                if row is None or entry.name in seen or not entry.isfile() or entry.size != row['bytes']:
                    raise SnapshotError('unexpected, repeated or changed Drive archive member')
                with closing(tape.extractfile(entry)) as contents:
                    reader = _HashReader(contents)
                    if consume is None:
                        while reader.read(BLOCK_BYTES):
                            pass
                    else:
                        consume(row, reader, entry.mode)
                    if reader.digest.hexdigest() != row['sha256']:
                        raise SnapshotError('Drive restore member SHA-256 differs')
                seen.add(entry.name)
        while carrier.read(BLOCK_BYTES):
            pass
    if seen != members.keys() or _signature(before) != _signature(path.lstat()):
        raise SnapshotError('Drive restore archive incomplete or changed')
    digest = carrier.digest.hexdigest()
    if expected_sha256 is not None and digest != expected_sha256:
        raise SnapshotError('Drive carrier SHA-256 differs from the seal')
    return digest


class DriveObjectMissing(SnapshotError):
    """The destination name can be safely created by the in-scope uploader."""


class DriveDeferred(SnapshotError):
    """Leave queued work intact while authorization, quota or pacing changes."""


class RcloneDrive:
    """Use the enrolled OAuth remote while preserving existing receipt paths."""

    def __init__(self, binary, config, remote, directory, *, pinned_root=False, generation='shared',
                 root_folder_id=None, quota_project=None):
        mode = config.lstat()
        if (config.resolve() != config or not stat.S_ISREG(mode.st_mode) or mode.st_nlink != 1
                or mode.st_uid != os.geteuid() or mode.st_mode & 0o077
                or re.fullmatch(r'[a-zA-Z0-9_-]+', remote) is None):
            raise SnapshotError('Drive transport credential is not an enrolled private file')
        self.command = [str(binary), '--config', str(config), '--contimeout', '15s', '--timeout', '2m',
                        '--retries', '2', '--low-level-retries', '5']
        if root_folder_id is not None:
            if not pinned_root or not re.fullmatch(r'[a-zA-Z0-9_-]{10,160}', root_folder_id):
                raise SnapshotError('Drive operation has an invalid folder anchor')
            self.command.extend(('--drive-root-folder-id', root_folder_id))
        if quota_project is not None:
            if root_folder_id is None or not QUOTA_PROJECT_ID.fullmatch(quota_project):
                raise SnapshotError('Drive operation has an invalid quota project')
            self.command.extend(('--header', f'x-goog-user-project: {quota_project}'))
        self.remote = remote + ':'
        self.folder = self.remote + _safe_relative_path(directory, 'Drive spool folder').as_posix()
        self.pinned_root = pinned_root
        self.generation = generation
        self.environment = ({key:value for key,value in os.environ.items() if not key.startswith('RCLONE_')}
                            if pinned_root else None)
        self._batch_quota = None

    def remote_path(self, path):
        if not self.pinned_root:
            return path
        if path == self.folder:
            return self.remote
        prefix = self.folder + '/'
        if not isinstance(path, str) or not path.startswith(prefix):
            raise SnapshotError('Drive receipt is outside the fixed migration folder')
        return self.remote + _safe_relative_path(path[len(prefix):], 'Drive receipt path').as_posix()

    def _run(self, *args, timeout=90):
        try:
            result = subprocess.run([*self.command, *map(str, args)], capture_output=True,
                                    text=True, timeout=timeout, env=self.environment)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise SnapshotError('Drive transport unavailable') from error
        self._check_result(result.returncode, result.stderr)
        return result.stdout

    @staticmethod
    def _check_result(returncode, stderr):
        if returncode:
            if returncode in (3, 4):
                raise DriveObjectMissing('Drive staging object does not exist')
            error = stderr.lower()
            if 'storagequotaexceeded' in error or 'storage quota' in error:
                raise DriveDeferred('Drive storage quota reached')
            if 'dailylimitexceeded' in error:
                raise DriveDeferred('Drive API project daily quota reached')
            if 'userratelimitexceeded' in error or 'user rate limit exceeded' in error:
                raise DriveDeferred('Drive upstream user request or upload quota reached')
            if ('ratelimitexceeded' in error or 'rate limit exceeded' in error
                    or re.search(r'\b429\s+(?:too many requests|:)', error)
                    or 'error 429:' in error):
                raise DriveDeferred('Drive API project request limit reached')
            if 'upload limit' in error:
                raise DriveDeferred('Drive upload limit reached')
            if 'invalid_grant' in error or 'token expired' in error or 'oauth2:' in error:
                raise DriveDeferred('Drive authorization is unavailable')
            raise SnapshotError('Drive transfer or readback failed')

    def _copy(self, args, progress, *, pace_requests=False):
        # Keep resumable data transfers large. Pacing applies only after this
        # transport has received a project/user rate response.
        pacing = self._pacing(pace_requests)
        if progress is None:
            self._run(*pacing, *args, timeout=8*3600)
            return
        command = [*self.command, '--use-json-log', '--stats', '15s', '--stats-one-line',
                   '--stats-log-level', 'NOTICE', *pacing,
                   *map(str, args)]
        with subprocess.Popen(command, text=True, stdout=subprocess.DEVNULL, env=self.environment,
                              stderr=subprocess.PIPE) as child:
            timeout = Timer(8*3600, child.kill)
            timeout.start()
            recent = deque(maxlen=12)
            try:
                for line in child.stderr:
                    recent.append(line)
                    try:
                        record = json.loads(line)
                    except ValueError:
                        continue
                    stats = record.get('stats')
                    if isinstance(stats, dict) and type(stats.get('bytes')) is int:
                        progress(stats['bytes'])
                self._check_result(child.wait(), ''.join(recent))
            finally:
                timeout.cancel()
                if child.poll() is None:
                    child.kill()

    @staticmethod
    def _pacing(enabled):
        return ['--tpslimit', '2', '--tpslimit-burst', '1', '--drive-pacer-burst', '1'] if enabled else []

    def quota(self, *, pace_requests=False):
        value = json.loads(self._run(*self._pacing(pace_requests), 'about', self.remote, '--json'))
        free = value.get('free')
        if type(free) is not int or free < 0:
            raise DriveDeferred('Drive storage quota has no reliable free-space observation')
        return free

    def verify(self, remote, sealed, *, pace_requests=False):
        item = json.loads(self._run(*self._pacing(pace_requests), 'lsjson', self.remote_path(remote), '--stat', '--hash',
                                    '--hash-type', 'SHA-256'))
        return self.verify_metadata(item, sealed)

    @staticmethod
    def verify_metadata(item, sealed):
        hashes = {re.sub('[^a-z0-9]', '', key.lower()): value
                  for key, value in (item.get('Hashes') or {}).items()}
        if (item.get('IsDir') or not item.get('ID') or item.get('Size') != sealed['bytes']
                or hashes.get('sha256', '').lower() != sealed['sha256']):
            raise SnapshotError('Drive object identity, size or SHA-256 differs')
        return item['ID']

    def readback(self, remote, sealed):
        """Independently hash cloud bytes without a second local materialization."""
        digest = hashlib.sha256()
        seen = 0
        with subprocess.Popen([*self.command, '--retries', '1', 'cat', self.remote_path(remote)], env=self.environment,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as child:
            try:
                while block := child.stdout.read(BLOCK_BYTES):
                    seen += len(block)
                    if seen > sealed['bytes']:
                        raise SnapshotError('Drive independent readback exceeds the sealed size')
                    digest.update(block)
            finally:
                if seen != sealed['bytes'] and child.poll() is None:
                    child.kill()
            if (child.wait() or seen != sealed['bytes'] or digest.hexdigest() != sealed['sha256']):
                raise SnapshotError('Drive independent readback differs from the carrier seal')
        return seen

    def upload(self, sealed, dataset, *, readback=True, progress=None, pace_requests=False):
        target = self.folder + '/' + validate_slug(dataset, 'Drive dataset') + '/' + sealed['sha256'] + '.tar'
        drive_id = self.upload_file(Path(sealed['carrier']), target, sealed, readback=readback,
                                    progress=progress, pace_requests=pace_requests)
        return {'contract': CONTRACT+'.remote', 'remote': target, 'file_id': drive_id,
                'sha256': sealed['sha256'], 'bytes': sealed['bytes'], 'observed_at_epoch': time.time(),
                'independent_download_readback': readback,
                'verification': 'full_readback' if readback else PROVIDER_SHA256,
                'plan_sha256': sealed['plan_sha256']}

    def upload_file(self, carrier, target, sealed, *, readback=True, progress=None, pace_requests=False):
        # Reuse an object verified on the server after an interrupted response.
        # copyto --immutable prevents a mismatch from becoming a new revision.
        try:
            drive_id = self.verify(target, sealed)
        except DriveObjectMissing:
            if self.quota() < sealed['bytes']:
                raise DriveDeferred('Drive free-space admission cannot fit the sealed carrier')
            self._copy(('copyto', carrier, self.remote_path(target), '--immutable', '--checksum',
                        '--drive-stop-on-upload-limit', '--drive-chunk-size', '64Mi'), progress,
                       pace_requests=pace_requests)
            drive_id = self.verify(target, sealed)
        if readback:
            self.readback(target, sealed)
        return drive_id

    def upload_batch_member(self, carrier, target, sealed, *, progress=None, pace_requests=False):
        """Use rclone's immutable destination check once, then require Drive SHA-256."""
        size = sealed['bytes']
        if self._batch_quota is None or size > self._batch_quota:
            self._batch_quota = self.quota(pace_requests=pace_requests)
        if size > self._batch_quota:
            # An already uploaded member consumes no additional headroom.
            try:
                return self.verify(target, sealed, pace_requests=pace_requests)
            except DriveObjectMissing:
                raise DriveDeferred('Drive free-space admission cannot fit the sealed carrier') from None
        self._copy(('copyto', carrier, self.remote_path(target), '--immutable', '--checksum', '--no-traverse',
                    '--drive-stop-on-upload-limit', '--drive-chunk-size', '256Mi',
                    '--retries', '1', '--low-level-retries', '8'), progress, pace_requests=pace_requests)
        # Account conservatively if immutable copy discovered an existing file.
        self._batch_quota -= size
        for delay in (0, 1, 3):
            if delay:
                time.sleep(delay)
            try:
                return self.verify(target, sealed, pace_requests=pace_requests)
            except DriveObjectMissing:
                if delay == 3:
                    raise

    def download(self, remote, sealed, partial, *, progress=None):
        if self.verify(remote['remote'], sealed) != remote['file_id']:
            raise SnapshotError('Drive restore file ID changed')
        self._copy(('copyto', self.remote_path(remote['remote']), partial, '--checksum'), progress)
        if partial.is_symlink() or partial.stat().st_size != sealed['bytes']:
            raise SnapshotError('downloaded Drive carrier size differs from the seal')


def checked_local_carrier(stage, sealed, expected_plan):
    """Bind an existing carrier to the durable seal without a repeated full read."""
    path = Path(sealed['carrier'])
    before = path.lstat()
    if (path != stage/(expected_plan+'.tar') or sealed.get('plan_sha256') != expected_plan
            or path.resolve() != path or not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
            or before.st_size != sealed['bytes']):
        raise SnapshotError('Drive local carrier changed')
    original = sealed.get('signature')
    if original is None:
        if sha256_file(path) != sealed['sha256']:
            raise SnapshotError('Drive local carrier checksum differs from its seal')
    elif list(_signature(before))[1:] != original[1:]:
        # The enrolled E mount can receive a new device number on WSL startup.
        raise SnapshotError('Drive local carrier generation differs from its seal')
    return path, before


def retire_local_carrier(stage, sealed, remote, expected_plan, *, references, allow_provider_sha256=False):
    """Remove only this reproducible staging carrier after a current remote proof."""
    path = Path(sealed['carrier'])
    if (path != stage/(expected_plan+'.tar') or remote.get('plan_sha256') != expected_plan
            or sealed.get('plan_sha256') != expected_plan
            or remote.get('sha256') != sealed.get('sha256')
            or remote.get('bytes') != sealed.get('bytes') or not remote.get('file_id')
            or not cloud_proof(remote, allow_provider_sha256=allow_provider_sha256)):
        raise SnapshotError('Drive retirement lacks exact cloud proof')
    journal = stage/'carrier-retirement.json'
    prior = document(journal) if journal.exists() else {}
    if not os.path.lexists(path):
        if (prior.get('plan_sha256') == expected_plan and prior.get('file_id') == remote['file_id']
                and prior.get('state') in {'unlink_pending', 'completed'}):
            return prior.get('allocated_bytes')
        raise SnapshotError('Drive local carrier disappeared without its retirement intent')
    path, before = checked_local_carrier(stage, sealed, expected_plan)
    if references([path]) or _signature(before) != _signature(path.lstat()):
        raise SnapshotError('Drive local carrier changed or has a reader')
    intent = {'contract': CONTRACT+'.carrier-retirement', 'plan_sha256': expected_plan,
              'file_id': remote['file_id'], 'state': 'unlink_pending', 'allocated_bytes': None}
    atomic_write_json(journal, intent)
    if _signature(before) != _signature(path.lstat()):
        raise SnapshotError('Drive carrier changed after retirement intent')
    path.unlink()
    _fsync_directory(stage)
    intent.update(state='completed', allocated_bytes=before.st_blocks*512)
    atomic_write_json(journal, intent)
    return intent['allocated_bytes']
