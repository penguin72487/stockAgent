"""Temporarily park exact, unpinned D history behind a verified Drive carrier."""

from __future__ import annotations

import hashlib
from contextlib import closing
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import time

from stockagent.data_sync import drive_migration_spool as spool
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import repack_retirement as retirement
from stockagent.data_sync import superseded_repack_history as history
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_bytes, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes

CONTRACT = 'stockagent.drive_cold_handoff.v1'
MAX_HEAD_BYTES = 1024 * 1024
MAX_HEADS = 128
AUTHORITY = Path('/srv/stockagent-packed')
ENABLED = Path('/var/lib/stockagent/drive-migration/cold-handoff.json')
SPOOL = Path('/srv/stockagent-workspace/migration/drive-archive-spool')


class SharedVersionReference(SnapshotError):
    def __init__(self, member, owner):
        super().__init__('D handoff objects still belong to another fixed version')
        self.member = member
        self.owner = owner


def recheck_shared_reference(cold, plan, retry, *, dry_run=None, cache_root=None):
    """An extant foreign manifest can defer this carrier. Only the full locked census can clear it."""
    witness = retry.get('shared_reference')
    plan_digest = spool.identity(plan)
    members = {item['relative'] for item in plan['members']}
    selected = {_manifest_path(item) for item in plan['releases']}
    if isinstance(witness,dict) and witness.get('plan_sha256') == plan_digest:
        _check_foreign_manifest(cold, members, selected, witness.get('member'), witness.get('owner'))
    binding = dry_run.get('binding') if isinstance(dry_run, dict) else None
    items = dry_run.get('items') if isinstance(dry_run, dict) else None
    if (retry.get('reason') != 'D handoff objects still belong to another fixed version' or not cache_root
            or not isinstance(binding, dict) or binding.get('plan_sha256') != plan_digest
            or not isinstance(items, list) or not items or not isinstance(items[0], dict)):
        return
    # Old retries lack an owner name. One known shared member is enough to
    # defer reclamation, even if the disposable index misses many other owners.
    member = items[0].get('relative')
    if not isinstance(member, str) or member not in members:
        return
    try:
        with closing(retirement.ManifestReferenceCache(cache_root,cold,retirement.MANIFEST_REFERENCE_VALIDATOR_SHA256,
                                                       read_only=True)) as cache:
            candidates = cache.suggested_owners(member)
    except (OSError, ValueError, sqlite3.Error, SnapshotError):
        return
    for owner in candidates:
        _check_foreign_manifest(cold, members, selected, member, owner)


def _check_foreign_manifest(cold, members, selected, member, owner):
    if not isinstance(owner, str) or not isinstance(member, str) or member not in members or owner in selected:
        return
    parts = Path(owner).parts
    if len(parts)!=3 or parts[0]!='manifests' or not parts[2].endswith('.json'):
        return
    try:
        dataset = packed.validate_slug(parts[1], 'foreign owner dataset')
        snapshot = packed.validate_slug(parts[2][:-5], 'foreign owner snapshot')
        if owner != f'manifests/{dataset}/{snapshot}.json':
            return
        retirement._regular(cold,owner)
        release = packed.resolve_packed_snapshot_id(cold,dataset,snapshot,require_objects=False)
    except (OSError, ValueError, SnapshotError):
        return
    if member in retirement._refs(release.manifest):
        raise SharedVersionReference(member, owner)


def remote_binding(plan, sealed, remote, *, allow_provider_sha256=False):
    plan_id = spool.identity(plan)
    if (sealed.get('contract') != spool.CONTRACT+'.sealed'
            or remote.get('contract') != spool.CONTRACT+'.remote'
            or remote.get('plan_sha256') != plan_id or sealed.get('plan_sha256') != plan_id
            or not spool.cloud_proof(remote, allow_provider_sha256=allow_provider_sha256)
            or remote.get('sha256') != sealed.get('sha256') or remote.get('bytes') != sealed.get('bytes')
            or not remote.get('file_id') or not remote.get('remote')):
        raise SnapshotError('D handoff requires the exact verified Drive carrier')
    binding = {'plan_sha256': plan_id, 'file_id': remote['file_id'],
               'sha256': sealed['sha256'], 'bytes': sealed['bytes']}
    if remote.get('independent_download_readback') is False:
        binding['verification'] = spool.PROVIDER_SHA256
    return binding


def _manifest_path(release):
    dataset, snapshot = release['dataset'], release['snapshot_id']
    return f'manifests/{dataset}/{snapshot}.json'


def transaction_releases(transaction):
    return transaction['releases'] if 'releases' in transaction else [transaction['release']]


def _closure(cold, plan, *, allow_missing=()):
    """Bind carried members and any remaining local objects to exact manifests."""
    allowed = set(allow_missing)
    releases = plan['releases']
    if not releases or any(row['dataset'] != plan['dataset'] for row in releases):
        raise SnapshotError('D handoff requires fixed releases from one dataset')
    manifests = {_manifest_path(row) for row in releases}
    members = {item['relative']: item for item in plan['members']}
    from stockagent.data_sync import private_recovery as recovery_guard
    recovery_guard.fence(cold, members)
    retained = plan.get('retained_objects', [])
    if not isinstance(retained,list) or any(not isinstance(path,str) for path in retained):
        raise SnapshotError('D handoff has invalid retained objects')
    retained_set = set(retained)
    if (len(manifests) != len(releases) or len(members) != len(plan['members'])
            or len(retained_set) != len(retained) or retained_set & members.keys()
            or any(not path.startswith('objects/') for path in members.keys()-manifests)):
        raise SnapshotError('D handoff closure differs from its fixed manifest')
    for relative in members:
        spool._source(cold, relative)
        if not os.path.lexists(cold/relative) and relative not in allowed:
            raise SnapshotError('D handoff source is incomplete')
    archive_members, local_payload, inventories = set(), {}, set()
    for release in releases:
        manifest = _manifest_path(release)
        resolved = packed.resolve_packed_snapshot_id(cold, release['dataset'], release['snapshot_id'],
                                                     require_objects=False)
        if resolved.manifest_sha256 != release['manifest_sha256'] or (
                members.get(manifest, {}).get('sha256') != resolved.manifest_sha256):
            raise SnapshotError('D handoff live archive membership differs')
        archive_members.update(retirement._refs(resolved.manifest))
        archive = resolved.manifest['archive']
        inventories.add(archive['inventory']['relpath'])
        for item in archive['objects']:
            if item['relpath'] in retained_set:
                local_payload[item['relpath']] = item['bytes']
    if (archive_members != ((members.keys()-manifests) | retained_set)
            or retained_set != local_payload.keys() or retained_set & inventories):
        raise SnapshotError('D handoff live archive membership differs')
    for relative, size in local_payload.items():
        target = spool._source(cold, relative)
        info = target.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size != size:
            raise SnapshotError('D handoff retained local object changed')
    return releases, manifests, members


def check_references(cold, releases, manifests, objects, *, materialized, retention_state,
                     cache_root=None, reserve_bytes=0, reference_check, historical_heads=()):
    for release in releases:
        retirement._require_not_current_head(cold, release['dataset'], release['manifest_sha256'],
                                            release['snapshot_id'])
    references = {path: set() for path in objects}
    known = retirement.fresh_manifest_references(cold, {}, set(objects), references,
        cache_root=cache_root, reserve_bytes=reserve_bytes)
    for member, owners in references.items():
        foreign = owners - manifests
        if foreign:
            raise SharedVersionReference(member, min(foreign))
        if not owners:
            raise SnapshotError('D handoff member has no fixed manifest owner')
    protected = history._protect(materialized, retention_state, known, cold=cold)
    if any(release['snapshot_id'] in protected for release in releases):
        raise SnapshotError('D handoff release has a research, rescue or materialization pin')
    if reference_check([cold/relative for relative in [*sorted(manifests), *objects, *historical_heads]]):
        raise SnapshotError('D handoff release has a live reader')


def _original_hashes(cold, members, prior_signatures):
    """Rehash only members whose complete physical generation was not sealed."""
    objects = {}
    for relative, descriptor in members.items():
        path = retirement._regular(cold, relative)
        info = path.lstat()
        objects[relative] = (path, info, spool._signature(info), descriptor)
        if info.st_size != descriptor['bytes']:
            raise SnapshotError('D handoff member size differs')
    for relative, (path, _, signature, descriptor) in objects.items():
        same_seal = prior_signatures.get(relative) == list(signature)
        if ((not same_seal and packed._installed_object_sha256(cold, path) != descriptor['sha256'])
                or spool._signature(path.lstat()) != signature):
            raise SnapshotError('D handoff original encoded SHA or generation differs')
    return objects


def ignored_payloads(cold, objects):
    """Match only the existing local-only CAS prefixes before any exception."""
    rules = read_stable_bytes(cold/'.stignore', maximum=64*1024).decode().splitlines()
    prefixes = set()
    for rule in (line.strip() for line in rules):
        if rule.startswith(('!', '#include')):
            break
        if rule in {'/objects/packs/*/*', '/objects/blobs/*/*'}:
            prefixes.add(rule.removeprefix('/').removesuffix('*/*'))
    return [path for path in objects if any(path.startswith(prefix) and path.count('/') == 3
                                             for prefix in prefixes)]


def prepare_retirement(cold, plan, binding, *, prior_signatures=None):
    releases, manifests, members = _closure(cold, plan)
    objects = sorted(members.keys()-manifests)
    eligible = ignored_payloads(cold, objects)
    if not eligible:
        raise SnapshotError('D handoff has no payload under the original local-only Syncthing rules')
    for release in releases:
        retirement._require_not_current_head(cold, release['dataset'], release['manifest_sha256'],
                                            release['snapshot_id'])
    verified = _original_hashes(cold, {key:members[key] for key in eligible}, prior_signatures or {})
    items = [{**retirement.plan_member(cold, 'object', relative), 'sha256':members[relative]['sha256']}
             for relative in eligible]
    for item in items:
        path, _, signature, _ = verified[item['relative']]
        # The original journal binds the inode it will actually unlink.
        if 'placement' in item or spool._signature(path.lstat()) != signature:
            raise SnapshotError('D handoff member is relocated or changed')
    headers = {}
    names = retirement._histories_many(cold, plan['dataset'],
        [(row['manifest_sha256'], row['snapshot_id']) for row in releases])
    if len(names) > MAX_HEADS * len(releases):
        raise SnapshotError('D handoff history scope exceeds its fixed bounds')
    for relative in names:
        path = retirement._regular(cold, relative)
        raw = read_stable_bytes(path, maximum=MAX_HEAD_BYTES)
        if hashlib.sha256(raw).hexdigest() != path.stem:
            raise SnapshotError('D handoff historical head changed')
        headers[relative] = raw.hex()
    allocated = sum(item['allocated_bytes'] for item in items if item['kind'] == 'object')
    if allocated <= 0:
        raise SnapshotError('D handoff has no allocated object bytes to reclaim')
    first = releases[0]
    return {'contract': CONTRACT+'.plan', 'binding': binding, 'release': first, 'manifest': _manifest_path(first),
            'releases': releases,
            'objects': objects, 'items': items, 'historical_heads_hex': headers,
            'planned_allocated_bytes': allocated}


def retire_d(cold, stage, plan, binding, *, guard, extra_locks, materialized, retention_state,
             reference_check, cache_root=None, reserve_bytes=0, on_lock=None):
    """Reuse the original D lease, reference fence, and resumable unlink journal."""
    path = stage/'D-retirement.json'
    staged_plan = spool.document(stage/'D-handoff-plan.json')
    journal = retirement.load_journal(path) if path.is_file() else {
        'contract': CONTRACT+'.retirement', 'dataset': plan['dataset'], 'state':'planned',
        'plan': staged_plan, 'plan_sha256': retirement.stream_repack._identity(staged_plan), 'removed': [],
    }
    if (journal.get('contract') != CONTRACT+'.retirement' or journal.get('plan') != staged_plan
            or staged_plan.get('binding') != binding or journal.get('dataset') != plan['dataset']):
        raise SnapshotError('D handoff plan, retirement journal and Drive receipt differ')
    if journal.get('state') == 'completed':
        return journal['reclaimed_D_allocated_bytes']
    known_deleted = set(journal['removed']) | set(journal.get('pending') or ())
    # Each attempt releases all partial locks before waiting. This catches the
    # gap between the independent backup and publication timers.
    with retirement._boundary(cold, extra_locks, attempts=31, queue_busy_extra=True):
        guard()
        if on_lock is not None:
            on_lock()
        releases, manifests, members = _closure(cold, plan, allow_missing=known_deleted)
        if releases != transaction_releases(staged_plan) or staged_plan['manifest'] != _manifest_path(releases[0]):
            raise SnapshotError('D handoff release changed after the dry run')
        removing = [item['relative'] for item in staged_plan['items']]
        if ignored_payloads(cold, removing) != removing:
            raise SnapshotError('D handoff payload is no longer local-only in Syncthing')
        # Keep the ordinary history namespace and its original metadata on D.
        names = retirement._histories_many(cold, plan['dataset'],
            [(row['manifest_sha256'], row['snapshot_id']) for row in releases])
        if set(names)!=staged_plan['historical_heads_hex'].keys():
            raise SnapshotError('D handoff historical pointer changed')
        check_references(cold, releases, manifests, removing, materialized=materialized,
                         retention_state=retention_state, reference_check=reference_check,
                         cache_root=cache_root, reserve_bytes=reserve_bytes, historical_heads=names)
        if members.keys() != set(staged_plan['objects'])|manifests:
            raise SnapshotError('D handoff original members and dry run differ')
        def still_local():
            guard()
            if ignored_payloads(cold, removing) != removing:
                raise SnapshotError('D handoff Syncthing fence changed before unlink')
        retirement.journalled_unlink(cold, path, journal, guard=still_local,
                                      parallel_objects=min(4,len(removing)), notify_syncthing=False)
        if any(os.path.lexists(cold/item['relative']) for item in staged_plan['items']):
            raise SnapshotError('D handoff original name remains after journalled unlink')
        journal.update(state='completed', completed_at_epoch=time.time(),
                       reclaimed_D_allocated_bytes=staged_plan['planned_allocated_bytes'])
        retirement.save_journal(path,journal)
    return journal['reclaimed_D_allocated_bytes']


def return_growth_bound(cold, plan, plan_identity):
    """Price new D writes, including room to resume an already complete partial."""
    needed = 0
    for row in plan['members']:
        target = packed._path_under(cold, row['relative'], 'D return member')
        if os.path.lexists(target):
            continue
        partial = target.with_name('.drive-'+plan_identity+'-'+row['sha256']+'.partial')
        try:
            info = partial.lstat()
        except FileNotFoundError:
            pass
        else:
            if (stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                    and info.st_uid == os.geteuid() and info.st_size == row['bytes']):
                # The installer will verify the exact hash before trusting this
                # existing allocation, or readmit its replacement after unlink.
                continue
        needed += ((row['bytes']+65535)//65536)*65536
    return needed


def return_d(cold, stage, carrier, plan, sealed, binding, *, extra_locks, guard, available_budget,
             progress=None):
    """Reinstall the same encoded bytes and then expose historical metadata."""
    parked = retirement.load_journal(stage/'D-retirement.json')
    transaction = spool.document(stage/'D-handoff-plan.json')
    if (parked.get('state') not in {'removing','completed'} or parked.get('plan') != transaction
            or transaction.get('binding') != binding or parked.get('dataset') != plan['dataset']):
        raise SnapshotError('D return does not match a completed cold handoff')
    releases = transaction_releases(transaction)
    if releases != plan['releases']:
        raise SnapshotError('D return release bindings differ from the fixed plan')
    manifests = {_manifest_path(row) for row in releases}
    objects = set(transaction['objects'])
    control = {}

    def materialize(row, reader, _mode):
        relative = row['relative']
        if relative in manifests:
            if row['bytes'] > spool.MAX_CONTROL_BYTES:
                raise SnapshotError('D return manifest exceeds its metadata bound')
            control[relative] = reader.read(row['bytes'])
            return
        if relative not in objects:
            raise SnapshotError('D return carrier extends its enrolled closure')
        target = packed._path_under(cold, relative, 'D return object')
        packed._ensure_shared_packed_directory(cold, target.parent)
        partial = target.with_name('.drive-'+binding['plan_sha256']+'-'+row['sha256']+'.partial')
        if os.path.lexists(target):
            if target.is_symlink() or packed._installed_object_sha256(cold, target) != row['sha256']:
                raise SnapshotError('D return destination already exists with different bytes')
            while reader.read(spool.BLOCK_BYTES):
                pass
            if os.path.lexists(partial) and os.path.samestat(target.lstat(), partial.lstat()):
                partial.unlink()  # Interrupted after the canonical immutable link.
                spool._fsync_directory(target.parent)
            return
        verified_partial = False
        if os.path.lexists(partial):
            info = partial.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid():
                raise SnapshotError('D return partial is redirected or shared')
            verified_partial = (info.st_size == row['bytes']
                                and packed._installed_object_sha256(cold, partial) == row['sha256']
                                and spool._signature(info) == spool._signature(partial.lstat()))
            if not verified_partial:
                partial.unlink()
        if verified_partial:
            while reader.read(spool.BLOCK_BYTES):
                pass
        else:
            if available_budget() < ((row['bytes']+65535)//65536)*65536:
                raise SnapshotError('D return is waiting for the original physical write reserve')
            with partial.open('xb') as stream:
                shutil.copyfileobj(reader, stream, length=spool.BLOCK_BYTES)
                stream.flush()
                os.fsync(stream.fileno())
            verified_partial = (partial.stat().st_size == row['bytes']
                                and packed._installed_object_sha256(cold, partial) == row['sha256'])
        if not verified_partial or reader.digest.hexdigest() != row['sha256']:
            raise SnapshotError('D return object did not match its independent SHA-256')
        # This is the same immutable CAS installation used by D publication.
        # DrvFs does not implement the ext4-only RENAME_NOREPLACE operation.
        packed._install_immutable_object(cold, partial, target, expected_sha256=row['sha256'])

    with retirement._boundary(cold, extra_locks, attempts=31):
        guard()
        missing = return_growth_bound(cold, plan, binding['plan_sha256'])
        if available_budget() < missing:
            raise SnapshotError('D return is waiting for the original physical write reserve')
        carrier_signature = list(spool._signature(carrier.lstat()))
        spool.check_carrier(carrier, plan, consume=materialize, expected_sha256=sealed['sha256'],
                            progress=progress)
        for relative, encoded in transaction['historical_heads_hex'].items():
            data = bytes.fromhex(encoded)
            if not relative.startswith(f"head-history/heads/{plan['dataset']}/") or hashlib.sha256(data).hexdigest() != Path(relative).stem:
                raise SnapshotError('D return historical head differs from the saved original')
            control[relative] = data
        for relative, data in control.items():
            path = packed._path_under(cold, relative, 'D return metadata')
            packed._ensure_shared_packed_directory(cold, path.parent)
            if os.path.lexists(path):
                if read_stable_bytes(path, maximum=spool.MAX_CONTROL_BYTES) != data:
                    raise SnapshotError('D return metadata already exists with different bytes')
            else:
                atomic_write_bytes(path, data, durable=True)
        restored = []
        for release in releases:
            resolved = packed.resolve_packed_snapshot_id(cold, plan['dataset'], release['snapshot_id'])
            if resolved.manifest_sha256 != release['manifest_sha256']:
                raise SnapshotError('D return archive did not resolve to its original release')
            restored.append(resolved)
        signatures = {item['relative']:retirement.stream_repack._signature(cold/item['relative'])
                      for item in transaction['items']}
        atomic_write_json(stage/'D-return.json', {'contract':CONTRACT+'.return','state':'completed',
            'binding':binding,'manifest_sha256':restored[0].manifest_sha256,
            'manifest_sha256s':[row.manifest_sha256 for row in restored],'returned_signatures':signatures,
            'restored_carrier_signature':carrier_signature,
            'observed_at_epoch':time.time()})
    return restored[0]


def find_handoff(cold, dataset, snapshot, manifest_sha=None):
    """Consult only active, private exact handoffs for the canonical D authority."""
    if cold != AUTHORITY or not ENABLED.is_file() or not SPOOL.is_dir():
        return None
    for path in SPOOL.glob('*/D-retirement.json'):
        stage = path.parent
        dry = spool.document(stage/'D-handoff-plan.json')
        if (dry.get('contract') == CONTRACT+'.plan' and dry['binding']['plan_sha256'] == stage.name
                and any(release['dataset'] == dataset and release['snapshot_id'] == snapshot
                        and manifest_sha in (None,release['manifest_sha256'])
                        for release in transaction_releases(dry))):
            return stage, dry
    return None


def request_return(cold, dataset, snapshot, manifest_sha, relative):
    selected = find_handoff(cold, dataset, snapshot, manifest_sha)
    if selected is None:
        return False
    stage, dry = selected
    if relative not in {item['relative'] for item in dry['items']} or (stage/'D-return.json').exists():
        return False
    atomic_write_json(stage/'D-return-request.json', {'contract':CONTRACT+'.request',
        'binding':dry['binding'], 'observed_at_epoch':time.time()})
    return True


def accepts_returned_generation(cold, dataset, snapshot, manifest_sha, relative, expected_sha, target):
    selected = find_handoff(cold, dataset, snapshot, manifest_sha)
    if selected is None:
        return False
    stage, dry = selected
    path = stage/'D-return.json'
    if not path.is_file():
        return False
    result = spool.document(path)
    return (result.get('contract') == CONTRACT+'.return' and result.get('state') == 'completed'
            and result.get('binding') == dry['binding']
            and manifest_sha in result.get('manifest_sha256s',[result.get('manifest_sha256')])
            and any(item['relative'] == relative and item['sha256'] == expected_sha for item in dry['items'])
            and retirement.stream_repack._signature_matches(target,result['returned_signatures'].get(relative, [])))
