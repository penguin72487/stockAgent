"""Retire unpinned private historical versions after an exact source repack.

This is local-only and never exports private data. Every remaining manifest,
current head, research pin and live reader is checked before journalled unlink.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import time
from contextlib import ExitStack, closing, contextmanager

from stockagent.data_sync import packed_snapshots as p, private_handoff_retirement as private, repack_retirement as r
from stockagent.data_sync import stream_repack as s, superseded_repack_history as history
from stockagent.data_sync import packed_alias_v3, packed_metadata
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.materialized_cache import process_references_many

CONTRACT = 'stockagent.private_stream_repack_history.v1'
CURRENT_CONTRACT = 'stockagent.current_and_research_history.v1'
EXACT_CONTRACT = 'stockagent.current_exact_value_history.v1'
MAX_APPENDED_MANIFESTS = 128
MAX_APPENDED_MANIFEST_BYTES = 32*1024**2
COVERAGE_CONTRACT = 'stockagent.fixed_inventory_path_coverage.v1'
COVERAGE_VALIDATOR_SHA256 = hashlib.sha256(b''.join(Path(module.__file__).read_bytes()
    for module in (p, packed_alias_v3, packed_metadata)) + Path(__file__).read_bytes()).hexdigest()


def _coverage_binding(cold, anchor, anchor_sha, old_manifest, old_sha, *, exact_values=False):
    """Bind a metadata-only coverage cache to both immutable inventories."""
    def inventory(manifest):
        descriptor = manifest['archive']['inventory']
        path = p._read_object_path(cold, descriptor['relpath'], 'inventory')
        return {'sha256':descriptor['sha256'],'signature':list(s._signature(path))}
    return {'contract':COVERAGE_CONTRACT+'.values' if exact_values else COVERAGE_CONTRACT,
            'validator_sha256':COVERAGE_VALIDATOR_SHA256,
            'anchor_manifest_sha256':anchor_sha,'anchor_inventory':inventory(anchor),
            'historical_manifest_sha256':old_sha,'historical_inventory':inventory(old_manifest)}


def _cached_coverage(stage, binding):
    """A cached comparison is never an unlink or publication authorization."""
    path = stage/'inventory-coverage'/(s._identity(binding)+'.json')
    if os.path.lexists(path.parent) and path.parent.resolve(strict=True) != path.parent:
        raise SnapshotError('ordinary coverage cache directory redirected')
    if not os.path.lexists(path):
        return path, None
    from stockagent.data_sync.packed_object_placement import regular_document
    value = regular_document(path)
    if (value.get('binding') != binding or type(value.get('covered')) is not bool
            or value.get('identity_sha256') != s._identity(value)):
        raise SnapshotError('ordinary historical coverage cache identity differs')
    return path, value['covered']


@contextmanager
def _path_inventory(cold, manifest, *, guard, exact_values=False):
    """Coverage needs only path/type, not repeated hashes and chunk extents."""
    from stockagent.data_sync.packed_metadata import MetadataRows, PathKindIndex
    limit, memory_guard = p._inventory_memory_policy(manifest)
    index = (MetadataRows(dict, dict, memory_rows=limit, memory_guard=memory_guard) if exact_values else
             PathKindIndex(memory_rows=limit, memory_guard=memory_guard))
    with index as rows:
        def projection():
            with closing(p._iter_inventory(cold, manifest)) as source:
                for number, row in enumerate(source):
                    if number % 8192 == 0:
                        guard()
                    yield ({k: v for k, v in row.items() if k != 'storage'} if exact_values else
                           {'path':row['path'], 'kind':row.get('kind')})
        rows.extend(projection())
        yield rows


def _include_appended_references(cold, before, after, references, *, guard):
    """Accept bounded immutable publications under the final original owner.

    A new manifest must be decoded for fresh object/dependency references.
    Changed or removed old manifests still reject the plan. Thus normal
    append-only publication need not restart a long metadata census, while
    no unseen reference can authorize deletion.
    """
    if any(after.get(name) != signature for name, signature in before.items()):
        raise SnapshotError('private history namespace changed during reference census')
    added = sorted(set(after)-set(before))
    if (len(added) > MAX_APPENDED_MANIFESTS
            or sum(after[name][3] for name in added) > MAX_APPENDED_MANIFEST_BYTES):
        raise SnapshotError('private history append delta exceeds bounded reference recheck')
    targets = set(references)
    for relative in added:
        guard()
        manifest = r._read_manifest(cold, relative)
        private.check_dependency_metadata(manifest)
        if s._signature(cold/relative) != after[relative]:
            raise SnapshotError('appended history manifest changed during reference recheck')
        for ref in r._refs(manifest) & targets:
            references[ref].add(relative)
    return len(added)


def retire(cold: Path, stage: Path, receipt: dict, *, public_index: Path, materialized: Path,
           retention_state: Path, extra_locks=(), guard=lambda: None, apply=False,
           process_check=process_references_many, prepared_only=False, current_head_only=False,
           exact_value_coverage=False):
    cold, stage = cold.absolute(), stage.absolute()
    dataset = p.validate_slug(receipt.get('dataset'), 'dataset')
    old_sha = p._validate_hash(receipt.get('old_manifest_sha256'), 'old manifest SHA')
    if (not current_head_only and (dataset not in s.PRIVATE_REPACK_DATASETS or receipt.get('private') is not True)) \
            or stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('private history requires an enrolled private stage')
    if type(exact_value_coverage) is not bool or exact_value_coverage and not current_head_only:
        raise SnapshotError('exact value coverage requires the fixed current-inventory owner')
    contract = EXACT_CONTRACT if exact_value_coverage else CURRENT_CONTRACT if current_head_only else CONTRACT
    if current_head_only:
        if (prepared_only or receipt.get('contract') != CURRENT_CONTRACT
                or receipt.get('state') != 'validated_current_inventory'
                or receipt.get('inventory_metadata_validated') is not True):
            raise SnapshotError('ordinary history requires its explicit current-inventory contract')
        new_sha = old_sha
        new_id = p.validate_slug(receipt.get('snapshot_id'), 'current snapshot')
        prepared = None
    elif prepared_only:
        if (receipt.get('contract') != 'stockagent.source_local_prepared_history.v1'
                or receipt.get('state') != 'source_hashed_E_packages_prepared'):
            raise SnapshotError('private history requires a complete E preparation')
        prepared = s._read_prepared(stage, dataset, old_sha)
        new_sha = old_sha
        new_id = p.validate_slug(prepared.get('old_snapshot_id'), 'prepared snapshot')
        if not history.prepared_head_matches(cold, dataset, old_sha, new_id, prepared):
            raise SnapshotError('private prepared history current D head changed')
    else:
        new_sha = p._validate_hash(receipt.get('new_manifest_sha256'), 'new manifest SHA')
        new_id = p.validate_slug(receipt.get('new_snapshot_id'), 'new snapshot')
        from stockagent.data_sync import private_subset_reuse as subset
        if (receipt.get('contract') != 'stockagent.source_local_exact_repack.v1'
                or receipt.get('state') != 'new_D_head_committed_from_exact_E_source'
                or receipt.get('source_mode') not in {'D_streamed_to_E_dataset_pack', subset.SOURCE_MODE}
                or (receipt.get('source_mode') == subset.SOURCE_MODE and dataset not in subset.REVIEWED_PAIRS)
                or receipt.get('old_release_removed') is not True):
            raise SnapshotError('private history requires its exact committed and retired stream release')
        prepared = s._prepared_metadata(stage, dataset, old_sha)
    unfinished = []
    journal_prefix = ('exact-history-retirement-' if exact_value_coverage else
                      'ordinary-history-retirement-' if current_head_only else
                      'private-prepared-history-retirement-' if prepared_only else 'private-history-retirement-')
    for path in stage.glob(journal_prefix+'*.json'):
        if path.is_symlink() or not path.is_file():
            raise SnapshotError('private history journal redirected')
        value = r.load_journal(path)
        if value.get('state') != 'completed':
            unfinished.append((path, value))
    if len(unfinished) > 1:
        raise SnapshotError('multiple unfinished private history retirements')
    journal_path, journal = unfinished[0] if unfinished else (None, None)
    if journal is not None and (journal.get('contract') != contract or journal.get('dataset') != dataset
            or journal.get('new_manifest_sha256') != new_sha or not isinstance(journal.get('plan'), dict)
            or journal.get('plan_sha256') != s._identity(journal['plan'])
            or journal.get('state') not in {'planned', 'removing'}):
        raise SnapshotError('private history journal identity differs')
    if journal is None and not current_head_only:
        current_source = p.resolve_latest_packed(cold, dataset, require_objects=False)
        if not s.private_repack_source_allowed(dataset, current_source.manifest):
            raise SnapshotError('private history belongs to an excluded source owner')

    with r._boundary(cold, extra_locks):
        guard()
        census = private._manifest_census(cold)
    dependency_pins = private._source_link_protections(cold, census, dataset)
    known = {Path(name).stem for name in census} | {new_id}
    if current_head_only:
        public = cold.parent.parent if cold.name == 'private-history' and cold.parent.name == '.local-state' else cold
        other = public if cold != public else public/'.local-state/private-history'
        if other.is_dir():
            known.update(Path(name).stem for name in private._manifest_census(other))
    else:
        known.update(private._public_known(public_index))
    if journal is not None:
        known.update(row['snapshot_id'] for row in journal['plan']['versions'])
    protected = (history._protect(materialized, retention_state, known, cold=cold)
                 | history._heads(cold, dataset) | {new_id} | set(dependency_pins))
    coverage_checks = {}
    if journal is None:
        candidates, occurrences = [], 0
        coverage_protected = 0
        manifest_prefix = f'manifests/{dataset}/'
        with ExitStack() as metadata:
            current_rows = None
            anchor = None
            if current_head_only:
                anchor = p.resolve_packed_snapshot_id(cold, dataset, new_id, require_objects=False)
                if anchor.manifest_sha256 != new_sha:
                    raise SnapshotError('ordinary archive fixed anchor changed before planning')
            for relative in sorted(name for name in census if name.startswith(manifest_prefix)):
                guard()
                path = cold/relative
                if path.stem in protected:
                    continue
                raw = r._regular(cold, relative).read_bytes()
                manifest = json.loads(raw)
                p._validate_manifest(manifest)
                if s._signature(path) != census[relative] or manifest['dataset'] != dataset or manifest['snapshot_id'] != path.stem:
                    raise SnapshotError('private history manifest changed during planning')
                if anchor is not None:
                    # A latest head may be an incomplete historical capture.
                    # Never remove the only recorded file or symlink merely
                    # because that old version was not used in research.
                    historical_sha = hashlib.sha256(raw).hexdigest()
                    binding = _coverage_binding(cold, anchor.manifest, new_sha, manifest, historical_sha,
                                                exact_values=exact_value_coverage)
                    cache_path, covered = _cached_coverage(stage, binding)
                    if covered is None:
                        if current_rows is None:
                            current_rows = metadata.enter_context(_path_inventory(cold, anchor.manifest, guard=guard,
                                **({'exact_values': True} if exact_value_coverage else {})))
                        covered = True
                        with closing(p._iter_inventory(cold, manifest)) as old_rows:
                            for number, old_row in enumerate(old_rows):
                                if number % 8192 == 0:
                                    guard()
                                if old_row['kind'] == 'directory' and not exact_value_coverage:
                                    continue
                                replacement = current_rows.lookup(old_row['path'])
                                same = (replacement is not None and replacement['kind'] == old_row['kind'])
                                if same and exact_value_coverage:
                                    same = replacement == {k: v for k, v in old_row.items() if k != 'storage'}
                                if not same:
                                    covered = False
                                    break
                        if _coverage_binding(cold, anchor.manifest, new_sha, manifest, historical_sha,
                                             exact_values=exact_value_coverage) != binding:
                            raise SnapshotError('ordinary historical inventory changed during coverage comparison')
                        cache_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                        if cache_path.parent.resolve(strict=True) != cache_path.parent:
                            raise SnapshotError('ordinary coverage cache directory redirected')
                        value = {'binding':binding,'covered':covered,'observed_at_epoch':time.time(),
                                 'retirement_authorized':False}
                        value['identity_sha256'] = s._identity(value)
                        from downloader.artifact_io import atomic_write_json
                        atomic_write_json(cache_path, value, durable=True)
                    if not covered:
                        coverage_protected += 1
                        continue
                refs = sorted(r._refs(manifest))
                if candidates and occurrences+len(refs) > history.MAX_REFERENCE_OCCURRENCES:
                    break
                candidates.append({'relative': relative, 'snapshot_id': path.stem,
                                   'sha256': hashlib.sha256(raw).hexdigest(),
                                   'signature': census[relative], 'refs': refs})
                if anchor is not None:
                    coverage_checks[relative] = (manifest, historical_sha, binding)
                occurrences += len(refs)
                if len(candidates) >= history.MAX_VERSIONS:
                    break
        if not candidates:
            return {'contract': contract, 'dataset': dataset,
                    'state': 'retained_unique_history' if coverage_protected else 'no_unpinned_history',
                    'versions_removed': 0, 'object_bytes_removed': 0,
                    'coverage_protected_versions': coverage_protected,
                    'protected_versions': sum(Path(name).stem in protected and Path(name).stem != new_id
                                              for name in census if name.startswith(manifest_prefix))}
        targets = {ref for candidate in candidates for ref in candidate['refs']}
    else:
        candidates, targets = journal['plan']['versions'], set(journal['plan']['old_refs'])
    references = {ref: set() for ref in targets}
    for relative, before in census.items():
        guard()
        manifest = r._read_manifest(cold, relative)
        private.check_dependency_metadata(manifest)
        if s._signature(cold/relative) != before:
            raise SnapshotError('private history manifest changed during reference census')
        for ref in r._refs(manifest) & targets:
            references[ref].add(relative)

    # The reference and coverage passes are complete. Reuse their work across
    # a brief owner handoff, with no partial locks held while waiting.
    with r._boundary(cold, extra_locks, attempts=60):
        guard()
        current_census = private._manifest_census(cold)
        appended = _include_appended_references(cold, census, current_census, references, guard=guard)
        census = current_census
        known.update(Path(name).stem for name in census)
        # Pin enrollment uses the same publication owner and may have completed
        # while the unlocked reference census was running.
        dependency_pins = private._source_link_protections(cold, census, dataset)
        if current_head_only:
            # A newly published head does not invalidate this immutable,
            # validated anchor. Keep the anchor as well as every actual head;
            # the reconciled census includes the new head's fresh references.
            anchor = p.resolve_packed_snapshot_id(cold, dataset, new_id, require_objects=True)
            if (anchor.manifest_sha256 != new_sha
                    or anchor.manifest['archive']['inventory']['sha256'] != receipt.get('inventory_sha256')):
                raise SnapshotError('ordinary archive fixed anchor changed during planning')
            for manifest, historical_sha, binding in coverage_checks.values():
                if _coverage_binding(cold, anchor.manifest, new_sha, manifest, historical_sha,
                                     exact_values=exact_value_coverage) != binding:
                    raise SnapshotError('ordinary historical inventory changed before retirement')
        elif prepared_only:
            prepared = s._read_prepared(stage, dataset, old_sha)
            if not history.prepared_head_matches(cold, dataset, old_sha, new_id, prepared):
                raise SnapshotError('private prepared history current D head changed')
        else:
            r.check_replacement(cold, stage, dataset, old_sha, new_sha, new_id, prepared)
        known.update(row['snapshot_id'] for row in candidates)
        protected = (history._protect(materialized, retention_state, known, cold=cold)
                     | history._heads(cold, dataset) | {new_id} | set(dependency_pins))
        if any(row['snapshot_id'] in protected for row in candidates):
            raise SnapshotError('private history candidate gained a head or research pin')
        retiring = {row['relative'] for row in candidates}
        deletable = {ref for ref, owners in references.items() if not (owners-retiring)}
        histories = r._histories_many(cold, dataset, [(row['sha256'], row['snapshot_id']) for row in candidates])
        if journal is None:
            items = []
            for candidate in candidates:
                if not s._signature_matches(r._regular(cold, candidate['relative']), candidate['signature']):
                    raise SnapshotError('private history candidate changed before unlink planning')
            for kind, relative in ([('history', value) for value in histories]
                                   + [('manifest', row['relative']) for row in candidates]
                                   + [('object', value) for value in sorted(deletable)]):
                if not os.path.lexists(cold/relative):
                    from stockagent.data_sync.packed_object_placement import retirement_record
                    if kind != 'object' or retirement_record(cold, relative) is None:
                        continue
                item = r.plan_member(cold, kind, relative)
                if kind != 'object':
                    item['allocated_bytes'] = 0
                items.append(item)
            plan = {'versions': candidates, 'old_refs': sorted(targets), 'items': items}
            identity = s._identity(plan)
            journal_path = stage/(journal_prefix+identity+'.json')
            journal = {'contract': contract, 'dataset': dataset, 'new_manifest_sha256': new_sha,
                       'plan': plan, 'plan_sha256': identity, 'removed': [], 'state': 'planned',
                       'coverage_protected_versions': coverage_protected,
                       'historical_versions_independently_recovered': False, 'NAS_accepted': False}
            if current_head_only:
                journal['retention_fence'] = 'fixed-validated-anchor-and-all-current-heads-v2'
                if exact_value_coverage:
                    journal['coverage_contract'] = COVERAGE_CONTRACT+'.values'
        else:
            plan = journal['plan']
            if (not {item['relative'] for item in plan['items'] if item['kind'] == 'object'}.issubset(deletable)
                    or set(histories) - {item['relative'] for item in plan['items'] if item['kind'] == 'history'}):
                raise SnapshotError('private history references changed during retry')
        if process_check([r.member_path(cold, item, missing_ok=True) for item in plan['items']
                          if os.path.lexists(r.member_path(cold, item, missing_ok=True))]):
            raise SnapshotError('private history candidate is used by a running process')
        if not apply:
            return {**journal, 'apply': False}
        for relative in journal['removed']:
            if os.path.lexists(cold/relative):
                raise SnapshotError('retired private history name unexpectedly returned')
        r.journalled_unlink(cold, journal_path, journal)
        journal.update(state='completed', completed_at_epoch=time.time(), versions_removed=len(candidates),
                       appended_manifests_reconciled=appended,
                       object_bytes_removed=sum(item['bytes'] for item in plan['items'] if item['kind'] == 'object'),
                       estimated_allocated_bytes_reclaimed=sum(item['allocated_bytes'] for item in plan['items'] if 'placement' not in item),
                       estimated_E_allocated_bytes_reclaimed=sum(item['allocated_bytes'] for item in plan['items'] if 'placement' in item))
        r.save_journal(journal_path, journal)
        return journal


def _exact_original_retirement(stage: Path, dataset: str, original_sha: str, original_id: str):
    """Recognize this owner's completed exact transaction after an interruption."""
    paths = sorted((stage/'missing-anchor-repair').glob('*/exact-history-retirement-*.json'))
    if len(paths) > 256:
        raise SnapshotError('exact original retirement proof exceeds its bound')
    relative = f'manifests/{dataset}/{original_id}.json'
    for path in paths:
        if path.resolve(strict=True) != path:
            raise SnapshotError('exact original retirement proof redirected')
        value = r.load_journal(path)
        if value.get('state') != 'completed':
            continue
        plan = value.get('plan', {})
        versions = [row for row in plan.get('versions', []) if row.get('sha256') == original_sha
                    and row.get('snapshot_id') == original_id and row.get('relative') == relative]
        if not versions:
            continue
        names = [row['relative'] for row in plan.get('items', [])]
        removed = value.get('removed', [])
        members = [row for row in plan.get('items', []) if row.get('kind') == 'manifest'
                   and row.get('relative') == relative]
        if (value.get('contract') != EXACT_CONTRACT or value.get('dataset') != dataset
                or value.get('new_manifest_sha256') != path.parent.name
                or value.get('coverage_contract') != COVERAGE_CONTRACT+'.values'
                or value.get('plan_sha256') != s._identity(plan)
                or path.name != 'exact-history-retirement-'+value['plan_sha256']+'.json'
                or len(versions) != 1 or len(members) != 1
                or versions[0].get('signature') != members[0].get('signature')
                or value.get('pending') is not None or len(set(names)) != len(names)
                or len(set(removed)) != len(removed) or set(names) != set(removed)):
            raise SnapshotError('exact original retirement transaction differs')
        return True
    return False


def repair_missing_anchor(cold: Path, stage: Path, receipt: dict, *, public_index: Path,
                          materialized: Path, retention_state: Path, extra_locks=(),
                          guard=lambda: None, apply=False, process_check=process_references_many,
                          pending_original=False):
    """Rebuild remaining-history evidence without inventing a retired successor.

    The original completed repack stays unchanged. A distinct fixed current
    inventory supplies exact SHA/length/portable-metadata coverage for remaining
    historical versions. Unique values, paths and every pin remain protected.
    No missing original manifest or historical payload recovery is asserted.
    """
    from stockagent.data_sync import temporary_e_authority
    from stockagent.data_sync.ordinary_archive import validate_current_inventory
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    cold, stage = Path(cold).absolute(), Path(stage).absolute()
    dataset = p.validate_slug(receipt.get('dataset'), 'repair dataset')
    old_sha = p._validate_hash(receipt.get('old_manifest_sha256'), 'repair original SHA')
    missing_sha = p._validate_hash(receipt.get('new_manifest_sha256'), 'repair missing anchor SHA')
    missing_id = p.validate_slug(receipt.get('new_snapshot_id'), 'repair missing anchor snapshot')
    private = receipt.get('private') is True
    if type(pending_original) is not bool:
        raise SnapshotError('missing-anchor original scope must be explicit')
    if (receipt.get('contract') != 'stockagent.source_local_exact_repack.v1'
            or receipt.get('state') != 'new_D_head_committed_from_exact_E_source'
            or receipt.get('old_release_removed') is not (False if pending_original else True)
            or receipt.get('source_mode') != 'D_streamed_to_E_dataset_pack'
            or private != (cold == s.PRIVATE_REPACK_ROOT)
            or (private and dataset not in s.PRIVATE_REPACK_DATASETS)
            or stage.name != old_sha or stage.parent.name != dataset
            or stage.is_symlink() or stage.resolve(strict=True) != stage):
        raise SnapshotError('missing-anchor repair has no matching completed original repack')
    prepared = s._prepared_metadata(stage, dataset, old_sha)
    old_id = p.validate_slug(prepared.get('old_snapshot_id'), 'repair original snapshot')
    old_path = cold/'manifests'/dataset/(old_id+'.json')
    install = json.loads(read_stable_bytes(stage/'install.json', maximum=32*1024**2))
    if (install.get('contract') != s.CONTRACT+'.install' or install.get('dataset') != dataset
            or install.get('old_manifest_sha256') != old_sha
            or install.get('prepared_sha256') != prepared['identity_sha256']
            or install.get('new_manifest_sha256') != missing_sha or install.get('snapshot_id') != missing_id):
        raise SnapshotError('missing-anchor repair original install differs')
    for path in stage.glob('*retirement*.json'):
        if path.name.startswith('retirement-plan-'):
            continue
        if path.name == temporary_e_authority.RETIREMENT_RECEIPT:
            if temporary_e_authority.read_retirement(stage, receipt) is None:
                raise SnapshotError('temporary E retirement receipt changed during anchor repair')
            continue
        journal = r.load_journal(path)
        if journal.get('state') != 'completed':
            raise SnapshotError('resume the unfinished original retirement before repairing its anchor')
    missing = cold/'manifests'/dataset/(missing_id+'.json')
    def repair_guard():
        guard()
        if os.path.lexists(missing):
            raise SnapshotError('original anchor returned; use its original retirement owner')
    with r._boundary(cold, extra_locks, attempts=1):
        repair_guard()
        if pending_original:
            if os.path.lexists(old_path):
                original = p.resolve_packed_snapshot_id(cold, dataset, old_id, require_objects=False)
                if original.manifest_sha256 != old_sha:
                    raise SnapshotError('pending original differs from its sealed source')
            elif not _exact_original_retirement(stage, dataset, old_sha, old_id):
                raise SnapshotError('missing original has no exact completed retirement')
        current = p.resolve_latest_packed(cold, dataset, require_objects=True)
    fixed = stage/'missing-anchor-repair'/current.manifest_sha256
    fixed.mkdir(mode=0o700, parents=True, exist_ok=True)
    if fixed.resolve(strict=True) != fixed:
        raise SnapshotError('missing-anchor repair workspace redirected')
    selected, validated = validate_current_inventory(cold, dataset, fixed, guard=repair_guard)
    if selected.manifest_sha256 != current.manifest_sha256:
        raise SnapshotError('repair current head advanced before inventory admission')
    result = retire(cold, fixed, validated, public_index=public_index, materialized=materialized,
        retention_state=retention_state, extra_locks=extra_locks, guard=repair_guard, apply=apply,
        process_check=process_check, current_head_only=True, exact_value_coverage=True)
    original_removed = receipt.get('old_release_removed') is True
    if pending_original:
        with r._boundary(cold, extra_locks, attempts=60):
            repair_guard()
            original_removed = (not os.path.lexists(old_path)
                and _exact_original_retirement(stage, dataset, old_sha, old_id))
            if original_removed:
                r._require_not_current_head(cold, dataset, old_sha, old_id)
    evidence = {'contract': 'stockagent.missing_anchor_exact_coverage_repair.v1',
        'dataset': dataset, 'original_repack_sha256': old_sha,
        'missing_anchor_manifest_sha256': missing_sha, 'missing_anchor_snapshot_id': missing_id,
        'fixed_anchor_manifest_sha256': current.manifest_sha256,
        'fixed_anchor_snapshot_id': current.manifest['snapshot_id'],
        'coverage_contract': COVERAGE_CONTRACT+'.values', 'original_anchor_recovered': False,
        'original_release_removed': original_removed,
        'repair_scope': 'pending_original' if pending_original else 'remaining_history',
        'historical_versions_independently_recovered': False,
        'observed_at_epoch': time.time(), 'apply': apply,
        'state': result['state'], 'coverage_protected_versions': result.get('coverage_protected_versions', 0)}
    evidence['identity_sha256'] = s._identity(evidence)
    if apply:
        from downloader.artifact_io import atomic_write_json
        atomic_write_json(fixed/'repair.json', evidence, durable=True)
    return {**result, 'missing_anchor_repair': evidence,
            'effective_new_manifest_sha256': current.manifest_sha256,
            'effective_new_snapshot_id': current.manifest['snapshot_id']}
