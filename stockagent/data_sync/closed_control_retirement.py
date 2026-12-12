"""Release redundant E captures of an already committed private daily baseline."""
from __future__ import annotations

from contextlib import ExitStack
import errno
import os
from pathlib import Path
import re
import stat
import time

from stockagent.data_sync import dataset_migration as migration, packed_snapshots as packed, stream_repack
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.index_archive_existing import _locks
from stockagent.data_sync.packed_object_placement import regular_document


CONTRACT = 'stockagent.closed_baseline_control_retirement.v1'
WAVE_BYTES = 512 * 1024**2
RETENTION = Path('/var/lib/stockagent-packed-retention')


def pending_waves(operations):
    return sorted(operations.glob('*/pressure-retired-closed-controls/pending-finlab-research-*.json'))


def _bindings(active, row, dataset, waiver):
    if not isinstance(waiver, str) or not re.fullmatch('[a-f0-9]{64}', waiver):
        return None
    predecessor = migration._refresh_previous_record(active, dataset, row)
    if predecessor is None:
        return None
    path, previous = predecessor
    proof_path = path.with_suffix('.migration-commit.json')
    if previous.get('state') != 'recovery_deferred_user_migration' or not proof_path.is_file():
        return None
    proof = regular_document(proof_path)
    controls = previous.get('publication', {}).get('frozen_control_files')
    if (proof.get('contract') != migration.MIGRATION_COMMIT_CONTRACT or proof.get('request_sha256') != waiver
            or proof.get('dataset') != dataset or proof.get('snapshot_id') != previous.get('snapshot_id')
            or proof.get('manifest_sha256') != previous.get('manifest_sha256')
            or proof.get('encoded_members_present_at_expected_size') is not True
            or proof.get('full_original_file_reconstruction_verified') is not False
            or previous.get('domain') != 'host_private' or not isinstance(controls, dict) or not controls):
        return None
    return proof, controls


def _historical_bindings(active, row, dataset, waiver):
    """Find a fixed accepted donor even when a catalog addition started a new baseline."""
    if row.get('domain') != 'host_private' or not row.get('source'):
        return
    for commit in sorted(active.parent.glob('*/freshness-history/' + dataset + '/*.migration-commit.json'), reverse=True):
        previous = commit.with_name(commit.name.removesuffix('.migration-commit.json') + '.json')
        authorizer = previous.parents[2]
        if (not re.fullmatch('[a-f0-9]{16}-[a-f0-9]{32}', authorizer.name)
                or not re.fullmatch('[a-f0-9]{64}', previous.stem) or commit.resolve() != commit):
            continue
        binding = {'source': row['source'], 'domain': 'host_private', 'freshness_refresh': {
            'contract': 'stockagent.whole_root_refresh.v1', 'source_root': 'data_finlab',
            'previous_receipt': str(previous)}}
        bound = _bindings(authorizer, binding, dataset, waiver)
        if bound:
            yield authorizer, binding, bound


def _equivalent_captures(workspace, active, original, dataset, source, donor, preparation):
    """Only the former publisher's sealed same-path, same-content observations qualify."""
    stage = Path(preparation.get('controls_staging') or '/')
    records = preparation.get('controls')
    if (original == active or original.parent != active.parent or original.resolve() != original
            or not re.fullmatch('[a-f0-9]{16}-[a-f0-9]{32}', original.name)
            or preparation.get('contract') != migration.CONTRACT or preparation.get('state') != 'prepared'
            or preparation.get('dataset') != dataset or preparation.get('source') != source
            or stage.parent != workspace/'migration/dataset-versions'/original.name/'controls'
            or not re.fullmatch('controls-[a-f0-9]{32}', stage.name) or not isinstance(records, dict)):
        return []
    matches = {}
    for name, saved in records.items():
        accepted = donor.get(name)
        if (isinstance(accepted, dict) and isinstance(saved, dict)
                and accepted.get('capture_kind') == saved.get('capture_kind') == 'closed_atomic_published_payload'
                and saved.get('path') == str(stage/name)
                and (saved.get('bytes'),saved.get('sha256')) == (accepted.get('bytes'),accepted.get('sha256'))):
            matches[name] = saved
    return _closed_captures(workspace, active, matches)


def _preparation_path(original, dataset, refresh=None):
    if refresh is None:
        return original/'preparations'/(dataset+'.json')
    if not isinstance(refresh, str) or not re.fullmatch('[a-f0-9]{64}', refresh):
        raise SnapshotError('invalid closed refresh identity')
    return original/'pressure-retired-closed-controls'/('refresh-captures-'+refresh+'.json')


def _observe_closed_refresh(workspace, active, original, dataset, binding, bound, *, apply, guard, progress):
    """Recover a closed refresh's interrupted capture list from its actual E files and fixed D donor."""
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash

    prior = Path(binding['freshness_refresh']['previous_receipt'])
    if original == active or prior.parent != original/'freshness-history'/dataset:
        return None
    ledger = _preparation_path(original, dataset, prior.stem)
    raw = prior.with_suffix('')/'preparations'/(dataset+'.json')
    if not raw.is_file():
        return None
    if raw.resolve(strict=True) != raw or ledger.resolve() != ledger:
        raise SnapshotError('closed refresh observation is redirected')
    with migration._operation_owner(original):
        guard()
        prep = regular_document(raw, limit=16*1024**2)
        stage = Path(prep.get('controls_staging') or '/')
        if (prep.get('contract') != migration.CONTRACT or prep.get('state') != 'prepared'
                or prep.get('dataset') != dataset or prep.get('source') != binding['source']
                or stage.parent != workspace/'migration/dataset-versions'/original.name/'controls'
                or not re.fullmatch('controls-[a-f0-9]{32}', stage.name)
                or stage.resolve() != stage or not stage.is_dir()):
            return None
        freeze = regular_document(stage.with_suffix('.intent.json'))
        if (freeze.get('source') != prep['source']
                or not re.fullmatch(r'recursive_mutable_controls_v[1-9][0-9]*', str(freeze.get('contract')))):
            raise SnapshotError('closed refresh capture owner differs')
        origin = {'refresh':prior.stem, 'preparation_sha256':migration._identity(prep),
                  'intent_sha256':migration._identity(freeze), 'donor_manifest_sha256':bound[0]['manifest_sha256']}
        if os.path.lexists(ledger):
            result = regular_document(ledger, limit=16*1024**2)
            if result.get('closed_refresh_observation') != origin:
                raise SnapshotError('closed refresh capture evidence no longer matches its owner')
            return result
        expected = {name:{**record, 'path':str(stage/name)} for name,record in bound[1].items()
                    if isinstance(record,dict) and record.get('capture_kind') == 'closed_atomic_published_payload'
                    and re.fullmatch(r'normalized/builds/[a-f0-9]{24}/part-[0-9]{4}\.parquet',name)}
        candidates = [item for item in _closed_captures(workspace,active,expected) if item[0]]
        if not candidates:
            return None
        total = sum(record['bytes'] for _,_,_,record in candidates)
        observed, processed, reported = {}, 0, 0.0
        for index, (_, _, name, record) in enumerate(candidates):
            if time.monotonic()-reported >= 5:
                guard()
                if progress:
                    progress({'stage':'checking_closed_refresh_captures','dataset':dataset, 'completed_items':index,
                              'total_items':len(candidates),'completed_bytes':processed,'total_bytes':total})
                reported = time.monotonic()
            path = Path(record['path'])
            before = payload_info(path)
            if before['nlink'] == 1 and before['size'] == record['bytes'] and stable_payload_hash(path,before) == record['sha256']:
                observed[name] = record
            processed += record['bytes']
        guard()
        if regular_document(raw,limit=16*1024**2) != prep or regular_document(stage.with_suffix('.intent.json')) != freeze:
            raise SnapshotError('closed refresh preparation changed during observation')
        result = {**prep, 'closed_refresh_observation':origin, 'controls':observed}
        if apply:
            ledger.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            atomic_write_json(ledger,result,durable=True)
        return result


def _pin_donor(cold, dataset, release):
    from stockagent.data_sync.packed_retention import RESEARCH_PIN_MARKER, RESEARCH_PIN_CONTRACT
    if regular_document(RETENTION/RESEARCH_PIN_MARKER) != {'contract':RESEARCH_PIN_CONTRACT,'schema_version':1}:
        raise SnapshotError('closed control donor pin registry differs')
    pin = RETENTION/'research-pins'/('closed-control-donor-'+release.manifest_sha256)/'source.pin.json'
    pin.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if pin.resolve() != pin:
        raise SnapshotError('closed control donor pin is redirected')
    if not pin.exists():
        packed.write_packed_pin(pin, release, exclusive=True)
    if packed.resolve_packed_pin(cold, pin, expected_dataset=dataset, require_objects=False).manifest_sha256 != release.manifest_sha256:
        raise SnapshotError('closed control donor reference changed')


def reconciled_terminal_cohort(operations, cold, cohort):
    """Close a last-counter gap only from the original per-file unlink receipts."""
    if (not isinstance(cohort,dict) or cohort.get('stage') != 'closed_control_cohort'
            or cohort.get('dataset') != 'finlab-research' or cohort.get('terminal_receipts_reconciled')):
        return None
    manifest = cohort.get('manifest_sha256')
    if not re.fullmatch('[a-f0-9]{64}', str(manifest)) or pending_waves(operations):
        return None
    grouped, preparations = {}, {}
    for evidence in operations.glob('*/pressure-retired-closed-controls/*/D-object-binding.json'):
        binding = regular_document(evidence)
        capture = binding.get('capture_preparation_sha256')
        if not capture or binding.get('manifest_sha256') != manifest or binding.get('dataset') != cohort['dataset']:
            continue
        original = evidence.parents[2]
        group = original.name, capture
        if binding.get('operation') != original.name or migration._identity(binding) != evidence.parent.name:
            raise SnapshotError('closed control evidence changed before terminal reconciliation')
        if group not in preparations:
            prep = regular_document(_preparation_path(original,cohort['dataset'],binding.get('capture_refresh')),
                                    limit=16*1024**2)
            if migration._identity(prep) != capture or prep.get('dataset') != cohort['dataset']:
                raise SnapshotError('closed control terminal preparation differs')
            preparations[group] = prep['controls']
        receipt = evidence.parent/'scratch-retirement/finlab-research.json'
        if not receipt.exists():
            continue
        retirement = regular_document(receipt)
        if (retirement.get('contract') != 'owned_migration_scratch_retirement_v1'
                or retirement.get('dataset') != cohort['dataset'] or retirement.get('state') != 'retired'):
            continue
        verified = grouped.setdefault(group,{})
        for name, record in binding['members'].items():
            saved = retirement['files'].get(record['path'],{})
            if (preparations[group].get(name) != record or saved.get('state') != 'unlinked'
                    or saved.get('sha256') != record['sha256'] or os.path.lexists(record['path'])):
                continue
            allocation = saved.get('allocated_bytes_reclaimed')
            if type(allocation) is int and allocation > 0:
                amount = record['bytes'], allocation
                if verified.setdefault(name,amount) != amount:
                    raise SnapshotError('two closed control receipts disagree on allocation')
    for (original,capture), members in grouped.items():
        scope = migration._identity([original, capture, sorted(members)])
        if (scope != cohort.get('scope_sha256') or len(members) != cohort.get('total_items')
                or sum(size for size,_ in members.values()) != cohort.get('total_bytes')):
            continue
        pin = RETENTION/'research-pins'/('closed-control-donor-'+manifest)/'source.pin.json'
        if packed.resolve_packed_pin(cold,pin,expected_dataset=cohort['dataset'],require_objects=False).manifest_sha256 != manifest:
            raise SnapshotError('terminal control receipt differs from its fixed donor')
        return {**cohort,'completed_items':len(members),'completed_bytes':cohort['total_bytes'],
                'terminal_receipts_reconciled':True, 'confirmed_history_groups':sum(bool(g) for g in grouped.values()),
                'confirmed_history_files':sum(map(len,grouped.values())),
                'confirmed_history_allocated_bytes':sum(n for group in grouped.values() for _,n in group.values())}
    return None


def _closed_captures(workspace, active, controls):
    registry = workspace/'migration/dataset-versions'
    found = []
    for relative, record in controls.items():
        if (not isinstance(record, dict) or record.get('capture_kind') != 'closed_atomic_published_payload'
                or not re.fullmatch(r'normalized/builds/[a-f0-9]{24}/part-[0-9]{4}\.parquet', relative)):
            continue
        path = Path(record['path'])
        parts = path.relative_to(registry).parts if path.is_relative_to(registry) else ()
        if (len(parts) < 4 or not re.fullmatch('[a-f0-9]{16}-[a-f0-9]{32}', parts[0])
                or parts[0] == active.name or parts[1] != 'controls' or not re.fullmatch('controls-[a-f0-9]{32}', parts[2])
                or Path(*parts[3:]).as_posix() != relative or path.resolve() != path):
            continue
        try:
            info = path.lstat()
        except FileNotFoundError:
            found.append((0, parts[0], relative, record))
            continue
        if (stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_blocks > 0
                and info.st_size == record['bytes'] and re.fullmatch('[a-f0-9]{64}', record['sha256'])):
            found.append((info.st_blocks * 512, parts[0], relative, record))
    return sorted(found, key=lambda item:(-item[0], item[1], item[2]))


def _packed_controls(cold, release, candidates, registry, *, apply, progress, cache_only=False):
    """Build the small member projection from this authenticated D inventory once."""
    inventory = release.manifest['archive']['inventory']
    path = packed._read_object_path(cold, inventory['relpath'])
    if path != cold/inventory['relpath'] or path.resolve(strict=True) != path:
        raise SnapshotError('closed control inventory must reside on D')
    signature = stream_repack._signature(path)
    wanted = {name:(record['sha256'],record['bytes']) for _,_,name,record in candidates}
    binding = {'manifest_sha256':release.manifest_sha256,'inventory_sha256':inventory['sha256'],
               'inventory_signature':signature,'names_sha256':migration._identity(wanted)}
    projection = registry/('pack-members-'+release.manifest_sha256+'.json')
    if projection.is_file():
        stored = regular_document(projection,limit=16*1024**2)
        if (stored.get('binding')==binding and isinstance(stored.get('members'),dict)
                and stored.get('sha256')==migration._identity([binding,stored['members']])):
            return stored['members']
    if cache_only:
        return None
    selected = {}
    def rows():
        for row in packed._iter_inventory(cold,release.manifest):
            name = row['path']
            if name in wanted and row['kind']=='file':
                storage = row['storage']
                if (storage['kind']=='pack' and storage['member']==name
                        and (row['sha256'],row['size'])==wanted[name]):
                    selected[name] = storage['object_sha256']
            yield row
    report = (lambda event:progress({**event,'dataset':'finlab-research'})) if progress else None
    packed._validate_inventory(release.manifest,rows(),retain_object_members=False,progress=report)
    if stream_repack._signature(path)!=signature:
        raise SnapshotError('closed control D inventory changed during selection')
    if apply:
        registry.mkdir(parents=True,exist_ok=True,mode=0o700)
        atomic_write_json(projection,{'binding':binding,'members':selected,
                                      'sha256':migration._identity([binding,selected])})
    return selected


def _control_objects(cold, release, candidates, eligible, registry, *, apply, progress, mapping=None):
    objects = release.manifest['archive']['objects']
    blobs = {(o['sha256'],o['bytes']):o for o in objects if o['kind']=='blob'}
    pending = []
    for candidate in eligible:
        record = candidate[3]
        item = blobs.get((record['sha256'],record['bytes']))
        if item is None:
            pending.append(candidate)
        else:
            yield candidate,item
    packs = {o['sha256']:o for o in objects if o['kind']=='pack'}
    if pending and packs:
        if mapping is None:
            mapping = _packed_controls(cold,release,candidates,registry,apply=apply,progress=progress)
        # Consecutive files from the same physical ZIP share its full SHA
        # even when a capacity or open-inode boundary splits a wave.
        for candidate in sorted(pending,key=lambda c:(mapping.get(c[2],''),c[2])):
            if candidate[2] in mapping:
                yield candidate,packs[mapping[candidate[2]]]


def _certified_packs(registry, manifest_sha):
    cache = registry / ('checked-packs-' + manifest_sha + '.json')
    saved = regular_document(cache) if cache.is_file() else {}
    certified = saved.get('objects', {})
    if (not isinstance(certified, dict) or saved.get('manifest_sha256') != manifest_sha
            or saved.get('sha256') != migration._identity([manifest_sha, certified])):
        return {}
    return certified


def _verify_D_objects(cold, objects, registry, manifest_sha, allocated, progress, *, donor_registry=None):
    """Verify physical encoded bytes, reusing an unchanged, already checked ZIP."""
    signatures = {path: stream_repack._signature(path) for path in objects}
    cache = registry / ('checked-packs-' + manifest_sha + '.json')
    certified = _certified_packs(donor_registry, manifest_sha) if donor_registry else {}
    certified.update(_certified_packs(registry, manifest_sha))
    fresh = {}
    for path, item in objects.items():
        stamp = signatures[path]
        if not stat.S_ISREG(stamp[2]) or stamp[3] != item['bytes']:
            raise SnapshotError('closed preparation D object type or size differs')
        if item['kind'] != 'pack' or certified.get(item['sha256']) != stamp:
            fresh[path] = item

    total = sum(item['bytes'] for item in objects.values())
    checked = total - sum(item['bytes'] for item in fresh.values())
    def report():
        if progress:
            progress({'stage': 'verifying_frozen_preparation', 'dataset': 'finlab-research',
                      'completed_bytes': checked, 'total_bytes': total, 'allocated_bytes': allocated})
    report()
    native = cold in packed._NATIVE_IMMUTABLE_ROOTS
    if native:
        from stockagent.data_sync.packed_archive_headroom import _return_D_digest
        from stockagent.data_sync.windows_cold_io import NativeReadStartupUnavailable, hash_many

        batches = packed._native_blob_hash_batches((path, item['bytes']) for path, item in fresh.items())
        for batch in batches:
            try:
                hashes = hash_many(batch, single_read_admission=True)
            except NativeReadStartupUnavailable:
                hashes = None
            except OSError as error:
                if error.errno != errno.ENOMEM:
                    raise
                hashes = None
            if hashes is None:
                # Native process admission may run out of memory independently
                # of the file. Read the same NTFS objects through the registered
                # D mapping without trying the failed bridge for every member.
                hashes = {path: _return_D_digest(cold, path, fresh[path]['bytes'],native_admission=False) for path in batch}
            for path in batch:
                if hashes.get(path) != fresh[path]['sha256']:
                    raise SnapshotError('closed preparation D object failed SHA-256')
                checked += fresh[path]['bytes']
            report()
    for path, item in fresh.items():
        if not native or item['bytes'] > packed.MAX_NATIVE_HASH_MEMBER_BYTES:
            digest = (_return_D_digest(cold, path, item['bytes']) if native
                      else packed._installed_object_sha256(cold, path))
            if digest != item['sha256']:
                raise SnapshotError('closed preparation D object failed SHA-256')
            checked += item['bytes']
            report()
    if checked != total or any(stream_repack._signature(path) != stamp for path, stamp in signatures.items()):
        raise SnapshotError('closed preparation D checksum coverage or file generation changed')

    new_packs = {item['sha256']: signatures[path] for path, item in fresh.items() if item['kind'] == 'pack'}
    if new_packs:
        certified.update(new_packs)
        atomic_write_json(cache, {'manifest_sha256': manifest_sha, 'objects': certified,
                                  'sha256': migration._identity([manifest_sha, certified])})
    return signatures, len(fresh)


def retire_wave(active, workspace, cold, row, waiver, *, apply, need, guard, progress=None):
    """Match the predecessor, original operation and physical raw D blobs for one wave."""
    dataset = 'finlab-research'
    saved_row = row
    authorizer = active
    pending_paths = pending_waves(active.parent)
    equivalent = None
    refresh = None
    if pending_paths:
        pending_path = pending_paths[0]
        if pending_path.resolve(strict=True) != pending_path:
            raise SnapshotError('pending closed preparation recovery is redirected')
        existing = regular_document(pending_path)
        # Early wave intents pinned the manifest and members only. Rebind
        # those through the actual current predecessor, its commit and the
        # original operation below; a partially written binding cannot qualify.
        if 'acceptance_operation' in existing or 'source_binding' in existing:
            operation = existing.get('acceptance_operation')
            if (not isinstance(operation, str) or not re.fullmatch('[a-f0-9]{16}-[a-f0-9]{32}', operation)
                    or not isinstance(existing.get('source_binding'), dict)):
                raise SnapshotError('pending closed preparation authorizing operation differs')
            authorizer, saved_row = active.parent/operation, existing['source_binding']
        if 'capture_preparation_sha256' in existing:
            digest = existing['capture_preparation_sha256']
            if not re.fullmatch('[a-f0-9]{64}', str(digest)):
                raise SnapshotError('pending equivalent control preparation identity differs')
            equivalent = (pending_path.parent.parent, digest)
            refresh = existing.get('capture_refresh')
    elif need <= 0:
        return None
    bound = _bindings(authorizer, saved_row, dataset, waiver)
    if bound:
        result = _retire_bound_wave(active, workspace, cold, row, waiver, apply=apply, need=need, guard=guard,
            progress=progress, authorizer=authorizer, saved_row=saved_row, bound=bound,
            pending_paths=pending_paths, equivalent=equivalent, refresh=refresh)
        if result is not None or pending_paths:
            return result
    elif pending_paths:
        raise SnapshotError('pending closed preparation has no matching accepted predecessor')
    if not isinstance(waiver, str) or not re.fullmatch('[a-f0-9]{64}', waiver):
        return None
    for authority, binding, accepted in _historical_bindings(active, row, dataset, waiver):
        for path in sorted(active.parent.glob('*/preparations/'+dataset+'.json')):
            original = path.parent.parent
            if original == active:
                continue
            preparation = regular_document(path,limit=16*1024**2)
            captures = _equivalent_captures(workspace, active, original, dataset, row['source'], accepted[1], preparation)
            if not any(allocated for allocated, *_ in captures):
                continue
            result = _retire_bound_wave(active, workspace, cold, row, waiver, apply=apply, need=need, guard=guard,
                progress=progress, authorizer=authority, saved_row=binding, bound=accepted, pending_paths=[],
                equivalent=(original, migration._identity(preparation)))
            if result is not None:
                return result
        prep = _observe_closed_refresh(workspace,active,authority,dataset,binding,accepted,apply=apply,
                                       guard=guard,progress=progress)
        if prep and any(allocated for allocated,*_ in _equivalent_captures(
                workspace,active,authority,dataset,row['source'],accepted[1],prep)):
            result = _retire_bound_wave(active,workspace,cold,row,waiver,apply=apply,need=need,guard=guard,
                progress=progress,authorizer=authority,saved_row=binding,bound=accepted,pending_paths=[],
                equivalent=(authority,migration._identity(prep)),refresh=prep['closed_refresh_observation']['refresh'],
                observed_preparation=prep)
            if result is not None:
                return result
    return None


def _retire_bound_wave(active, workspace, cold, row, waiver, *, apply, need, guard, progress,
                       authorizer, saved_row, bound, pending_paths, equivalent, refresh=None, observed_preparation=None):
    dataset = 'finlab-research'
    proof, controls = bound
    if equivalent is None:
        candidates = _closed_captures(workspace, active, controls)
        owners = {owner for _, owner, _, _ in candidates}
        if len(owners) != 1:
            return None
        original = active.parent/owners.pop()
    else:
        original, capture_sha = equivalent
    if not original.is_dir() or original.resolve(strict=True) != original:
        raise SnapshotError('closed preparation operation is missing or redirected')
    with migration._operation_owner(original):
        release = packed.resolve_packed_snapshot_id(cold, dataset, proof['snapshot_id'], require_objects=False)
        if (release.manifest_sha256 != proof['manifest_sha256']
                or release.manifest['archive']['inventory']['sha256'] != proof.get('inventory_sha256')):
            raise SnapshotError('closed preparation does not match its accepted D baseline')
        previous = regular_document(original/'progress.json', limit=16*1024**2)
        entry = previous['datasets'][dataset]
        plan = regular_document(original/'plan.json', limit=16*1024**2)
        plan_sha = migration._identity({'catalog':plan['catalog'], 'policy':plan['policy']})
        prep_path = _preparation_path(original,dataset,refresh)
        preparation = (observed_preparation if not apply and observed_preparation is not None
                       else regular_document(prep_path,limit=16*1024**2))
        if refresh is not None:
            prior = Path(saved_row['freshness_refresh']['previous_receipt'])
            if (prior != original/'freshness-history'/dataset/(refresh+'.json')
                    or preparation['closed_refresh_observation']['donor_manifest_sha256'] != proof['manifest_sha256']
                    or migration._identity(regular_document(prior.with_suffix('')/'preparations'/(dataset+'.json'),
                        limit=16*1024**2)) != preparation['closed_refresh_observation']['preparation_sha256']):
                raise SnapshotError('nested capture is detached from its original publisher')
        if (plan.get('contract') != migration.CONTRACT or plan.get('plan_sha256') != plan_sha
                or not original.name.startswith(plan_sha[:16]+'-')
                or not any(item.get('dataset') == dataset and item.get('publish') is False for item in plan['catalog'])
                or previous.get('contract') != migration.CONTRACT or previous.get('plan_sha256') != plan_sha
                or preparation.get('contract') != migration.CONTRACT or preparation.get('dataset') != dataset
                or preparation.get('state') != 'prepared'):
            raise SnapshotError('closed preparation differs from the original operation')
        if equivalent is None:
            if ((entry.get('snapshot_id'), entry.get('manifest_sha256')) != (proof['snapshot_id'],proof['manifest_sha256'])
                    or entry.get('publication',{}).get('frozen_control_files') != controls
                    or preparation.get('controls') != controls):
                raise SnapshotError('closed preparation differs from the original operation')
        else:
            from scripts.publish_data_releases import _source_path
            original_source = next(item for item in plan['catalog'] if item['dataset'] == dataset)
            if (entry.get('domain') != 'host_private' or entry.get('source') != saved_row['source']
                    or str(_source_path(original_source)) != saved_row['source']
                    or migration._identity(preparation) != capture_sha):
                raise SnapshotError('earlier private capture changed before donor comparison')
            candidates = _equivalent_captures(workspace, active, original, dataset, saved_row['source'], controls, preparation)
        # A resumed active preparation may explicitly borrow an old path.
        # Its current write inputs keep priority over pressure relief.
        active_paths = set()
        active_inputs = {}
        active_refresh = migration._source_refresh_control_root(active, dataset, row.get('freshness_refresh'))
        for root in {active, active_refresh}:
            path = root/'preparations'/(dataset+'.json')
            signature = stream_repack._signature(path) if os.path.lexists(path) else None
            if signature is not None:
                values = regular_document(path, limit=16*1024**2)
                active_paths.update(item['path'] for item in values.get('controls', {}).values())
            active_inputs[path] = signature
        registry = original/'pressure-retired-closed-controls'
        if registry.resolve() != registry:
            raise SnapshotError('closed preparation retirement registry is redirected')
        pending = registry/('pending-'+dataset+'-'+release.manifest_sha256+'.json')
        if pending_paths and pending != pending_paths[0]:
            raise SnapshotError('closed preparation pending wave belongs to a different generation')
        pending_names = None
        if os.path.lexists(pending):
            intent = regular_document(pending)
            if (intent.get('contract') != CONTRACT or intent.get('manifest_sha256') != release.manifest_sha256
                    or not isinstance(intent.get('names'), list) or not 0 < len(intent['names']) <= 64
                    or any(not isinstance(n,str) for n in intent['names'])):
                raise SnapshotError('closed preparation pending wave differs')
            pending_names = set(intent['names'])
        names = set(release.manifest['source']['selection'].get('frozen_control_files', ()))
        mapping = None
        donor_registry = None
        cohort_event = None
        if equivalent is not None:
            donor_candidates = _closed_captures(workspace, active, controls)
            authorities = {owner for _,owner,_,_ in donor_candidates}
            if len(authorities) == 1:
                booked = active.parent/authorities.pop()/'pressure-retired-closed-controls'
                if booked.resolve() == booked and booked.is_dir():
                    donor_registry = booked
                    if (booked/('pack-members-'+release.manifest_sha256+'.json')).is_file():
                        mapping = _packed_controls(cold,release,donor_candidates,booked,apply=False,
                                                   progress=None,cache_only=True)
        if progress and (mapping is not None or (registry/('pack-members-'+release.manifest_sha256+'.json')).is_file()):
            if mapping is None:
                mapping = _packed_controls(cold,release,candidates,registry,apply=apply,progress=progress)
            blobs = {(o['sha256'],o['bytes']) for o in release.manifest['archive']['objects'] if o['kind']=='blob'}
            scope = [(allocated,relative,record) for allocated,_,relative,record in candidates
                     if relative in names and record['path'] not in active_paths
                     and (relative in mapping or (record['sha256'],record['bytes']) in blobs)]
            if scope:
                # These counters describe remaining logical work. Actual
                # filesystem savings remain exclusively in unlink receipts.
                cohort_event = {'stage':'closed_control_cohort','dataset':dataset,'manifest_sha256':release.manifest_sha256,
                          'scope_sha256':migration._identity([original.name,capture_sha,sorted(n for _,n,_ in scope)]
                                if equivalent is not None else sorted(n for _,n,_ in scope)),
                          'completed_items':sum(not allocated for allocated,_,_ in scope),'total_items':len(scope),
                          'completed_bytes':sum(r['bytes'] for a,_,r in scope if not a),
                          'total_bytes':sum(r['bytes'] for _,_,r in scope)}
                progress(cohort_event)
        selected, objects, selected_pack_members = {}, {}, {}
        size = 0
        eligible = (c for c in candidates if c[1]==original.name and c[2] in names and c[3]['path'] not in active_paths
                    and (c[2] in pending_names if pending_names is not None else c[0]>0))
        for (allocated, _, relative, record),item in _control_objects(
                cold,release,candidates,eligible,registry,apply=apply,progress=progress,mapping=mapping):
            expected = (packed._object_relpath('packs',item['sha256'],'.zip') if item['kind']=='pack' else
                        packed._object_relpath('blobs',item['sha256'],'.blob')).as_posix()
            if item['relpath'] != expected:
                raise SnapshotError('closed preparation D blob location differs')
            path = cold/expected
            if not path.is_file() or path.resolve(strict=True) != path or packed._read_object_path(cold, expected) != path:
                continue
            selected[relative] = record
            objects[path] = item
            if item['kind']=='pack':
                selected_pack_members[relative] = item['sha256']
            size += allocated
            if pending_names is None and (size >= min(WAVE_BYTES, need) or len(selected) >= 64):
                break
        if pending_names is not None and pending_names != set(selected):
            raise SnapshotError('closed preparation pending members changed')
        if not selected:
            return None
        result = {'state':'planned', 'dataset':dataset, 'allocated_bytes':size, 'files':len(selected),
                  'reclaimed_allocated_bytes':0, 'manifest_sha256':release.manifest_sha256,
                  'source_files_deleted':0, 'D_payload_bytes_written':0,'closed_baseline_controls':True}
        if not apply:
            return result
        # Probe the existing owner before hashing; do the long reads outside
        # its lock, then fence the exact D generations again before unlink.
        # The closed capture holds no live source or D lock while waiting for
        # admission. Queue behind the actual writer so a short busy interval
        # cannot discard already checked bytes at the final commit boundary.
        wait = {'blocking':True} if equivalent is not None and cold in packed._NATIVE_IMMUTABLE_ROOTS else {}
        if progress:
            progress({'stage':'waiting_D_publication_turn','dataset':dataset,'allocated_bytes':size})
        with _locks(cold, dataset, None, **wait):
            guard()
        signatures, hashed = _verify_D_objects(cold, objects, registry, release.manifest_sha256, size, progress,
                                                **({'donor_registry':donor_registry} if donor_registry else {}))
        identity = {'contract':CONTRACT,'dataset':dataset,'operation':original.name,'snapshot_id':proof['snapshot_id'],
                    'manifest_sha256':release.manifest_sha256,'members':selected,
                    'D_objects':{item['relpath']:item['sha256'] for item in objects.values()}}
        if equivalent is not None:
            identity['capture_preparation_sha256'] = capture_sha
        if refresh is not None:
            identity['capture_refresh'] = refresh
        if selected_pack_members:
            identity.update(D_pack_members=selected_pack_members,inventory_sha256=proof['inventory_sha256'])
        evidence = original/'pressure-retired-closed-controls'/migration._identity(identity)
        def recheck():
            guard()
            if any((stream_repack._signature(path) if os.path.lexists(path) else None) != signature
                   for path,signature in active_inputs.items()):
                raise packed.PackedPublicationBusy('active preparation changed during closed control verification')
            if (packed.resolve_packed_snapshot_id(cold,dataset,proof['snapshot_id'],require_objects=False).manifest_sha256
                    != release.manifest_sha256 or any(stream_repack._signature(path) != sig for path,sig in signatures.items())):
                raise SnapshotError('closed preparation D recovery changed before E cleanup')
        if progress:
            progress({'stage':'waiting_D_publication_turn','dataset':dataset,'allocated_bytes':size})
        with _locks(cold, dataset, None, **wait):
            recheck()
            if equivalent is not None:
                _pin_donor(cold, dataset, release)
            evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
            if evidence.resolve(strict=True) != evidence:
                raise SnapshotError('closed preparation recovery receipt is redirected')
            binding = evidence/'D-object-binding.json'
            if os.path.lexists(binding) and regular_document(binding) != identity:
                raise SnapshotError('closed preparation recovery receipt changed')
            atomic_write_json(binding, identity, durable=True)
            if pending_names is None:
                atomic_write_json(pending, {'contract':CONTRACT,'manifest_sha256':release.manifest_sha256,
                                            'acceptance_operation':authorizer.name,
                                            'source_binding':{key:saved_row[key] for key in ('source','domain','freshness_refresh')},
                                            **({'capture_preparation_sha256':capture_sha} if equivalent is not None else {}),
                                            **({'capture_refresh':refresh} if refresh is not None else {}),
                                            'names':sorted(selected)}, durable=True)
        cleanup_receipt = evidence/'scratch-retirement'/(dataset+'.json')
        previous_bytes = regular_document(cleanup_receipt).get('allocated_bytes_reclaimed',0) if cleanup_receipt.exists() else 0
        # The E hash pass can read hundreds of MiB. The closed operation owns
        # those bytes while the D publishers continue serving other datasets.
        with ExitStack() as final:
            def final_turn():
                if progress:
                    progress({'stage':'waiting_D_publication_turn','dataset':dataset,'allocated_bytes':size})
                final.enter_context(_locks(cold, dataset, None, **wait))
                recheck()
            cleanup = migration._retire_owned_scratch(original,dataset,{'frozen_control_files':selected},
                                                      control_root=evidence,progress=progress,
                                                      check_inode_references=True,before_reference_check=final_turn,
                                                      before_unlink=recheck)
            if cleanup['state'] == 'retired':
                pending.unlink()
                packed._fsync_directory(registry)
        if equivalent is not None and cohort_event and cleanup['state'] == 'retired':
            removed = [r['bytes'] for allocated,name,r in scope if allocated and name in selected
                       and cleanup['files'][r['path']]['state'] == 'unlinked']
            progress({**cohort_event,'completed_items':cohort_event['completed_items']+len(removed),
                      'completed_bytes':cohort_event['completed_bytes']+sum(removed)})
        return {**result, 'state':'waiting_process_reference' if cleanup['state'] == 'waiting' else cleanup['state'],
                'reclaimed_allocated_bytes':max(0,cleanup['allocated_bytes_reclaimed']-previous_bytes),
                'D_blob_SHA256_verified':all(i['kind']=='blob' for i in objects.values()),
                'D_object_SHA256_verified':True,'D_objects_hashed':hashed,
                'D_object_hashes_reused':len(objects)-hashed,
                'D_readback':False,'migration_restore_waiver':waiver,
                'receipt':str(binding)}
