"""Prepare the index and verify on-demand reads for the frozen FinMind history."""
from __future__ import annotations

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
import time

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data_sync import finmind_history_reader as history, packed_snapshots as packed
from stockagent.data_sync import provider_workspace as provider, workspace_volume as volume
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.workspace_relocation import signature


_OPERATION_STATE = Path('/var/lib/stockagent/lakehouse-control/dataset-versions')


def record_census_workload(operation, checkpoint, attempt, anchor):
    """Forecast the current physical walk from the preceding sealed census once per index."""
    if (checkpoint is None or not re.fullmatch(r'[a-f0-9]{32}', str(attempt))
            or not re.fullmatch(r'[a-f0-9]{64}', str(anchor))):
        return
    target = operation/'publication'/'finmind-free.census-reference.json'
    try:
        record = checkpoint._read_record()
        if (not record or record.get('state') != 'sealed') and checkpoint.memory_checkpoint is not None:
            checkpoint = checkpoint.memory_checkpoint
            record = checkpoint._read_record()
        if not record or record.get('state') != 'sealed':
            return
        digest = record.get('sha256')
        total = record.get('summary', {}).get('files')
        identity = list(packed._source_stat(checkpoint._metadata(checkpoint.index)))
        if (not re.fullmatch(r'[a-f0-9]{64}', str(digest)) or type(total) is not int or total <= 0
                or identity[2] != record.get('bytes')):
            return
        binding = {'contract':'stockagent.finmind_physical_census_estimate.v1', 'dataset':history.DATASET,
                   'checkpoint_sha256':digest, 'index_signature':identity, 'anchor_sha256':anchor,
                   'previous_files':total, 'scopes':list(history.SCOPES), 'acceptance':False}
        try:
            cached = json.loads(read_stable_bytes(target, maximum=8192))
        except FileNotFoundError:
            cached = {}
        # Ranges describe this immutable index and scope list. A new
        # cutover anchor changes the projection, not those range counts.
        if all(cached.get(k) == v for k,v in binding.items() if k != 'anchor_sha256'):
            counts = cached.get('excluded_files_by_scope')
        else:
            # Three B-tree ranges on the previous immutable SSD index. Subsequent
            # retries reuse these counts, and an already narrowed index returns zeros.
            counts = {}
            # COUNT over millions of pages is advisory only. Keep the
            # collector off this path if counting would monopolize the
            # publication lease. A narrowed index needs only empty seeks.
            deadline = time.monotonic()+1.0
            with closing(sqlite3.connect(checkpoint.index.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
                db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 8192)
                for scope in history.SCOPES:
                    if time.monotonic() >= deadline:
                        return
                    low, high = (scope+'/').encode(), (scope+'0').encode()
                    counts[scope] = db.execute("SELECT count(*) FROM entries WHERE path>=? AND path<? "
                                               "AND kind='file'", (low, high)).fetchone()[0]
        if (not isinstance(counts, dict) or set(counts) != set(history.SCOPES)
                or any(type(n) is not int or n < 0 for n in counts.values())
                or sum(counts.values()) >= total
                or identity != list(packed._source_stat(checkpoint._metadata(checkpoint.index)))
                or checkpoint._read_record() != record):
            return
        projected = {**binding, 'attempt_id':attempt, 'excluded_files_by_scope':counts,
                     'estimated_files':total-sum(counts.values())}
        if projected != cached:
            # This sample is advisory. A restart can regenerate it from the
            # original sealed census without requiring a synchronous disk write.
            atomic_write_json(target, projected, durable=False)
        return projected
    except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError, SnapshotError):
        # This advisory reference must never delay a publication on a missing
        # or superseded previous index. The observed file counter remains valid.
        return


def _source_counts(workspace, entry):
    evidence = workspace/'migration/finmind-c-readonly-us-minute-e-20261120-v1'
    children = {row['relative']: row['source'] for row in entry['external_subtrees'] if row['readonly']}
    counts = {}
    for role in history.HISTORY_TREES:
        relative = f'complement/{role}/USStockPriceMinute'
        intent = evidence/role/'intent.json'
        if relative not in children or not intent.is_file() or intent.is_symlink():
            continue
        value = json.loads(intent.read_bytes())
        root = Path(children[relative])
        recorded = value.get('source_root_signature')
        current = signature(root)
        # This is comparison telemetry. A reboot can renumber the already
        # enrolled C device, while keeping every other root field unchanged.
        if (value.get('state') == 'indexed' and value.get('source') == str(root)
                and isinstance(recorded, list) and recorded[1:] == current[1:]):
            counts[role] = {'files': value['files'], 'logical_bytes': value['logical_bytes']}
    return counts


def _read_samples(cold, fixed, document, state, entry, *, transient_read=False):
    samples = []
    source = Path(entry['alias'])
    with history.open_index(cold, fixed, document) as (db, _):
        for prefix in history.SCOPES:
            # The scoped index already has its own bounded range. Sample a
            # surviving source leaf so both sides can be independently read.
            rows = db.execute('SELECT path,body FROM entries WHERE path >= ? AND path < ? ORDER BY path LIMIT 1024',
                              (prefix+'/', prefix+'0'))
            for name, raw in rows:
                entry = json.loads(raw)
                if entry['kind'] == 'file' and entry['size'] <= 16*1024**2 and (source/name).is_file():
                    samples.append((name, entry['sha256']))
                    break
    if not samples:
        return 0
    with history.materialize(cold, fixed, document, [name for name, _ in samples], state,
            reserve=lambda size: history.reserve_E(state, size, transient_read=transient_read)) as output:
        verified = 0
        for name, digest in samples:
            live = source/name
            before = signature(live)
            if sha256_file(live) == sha256_file(output/name) == digest and signature(live) == before:
                verified += 1
        return verified


def _operation_directory():
    operation = Path(json.loads(read_stable_bytes(_OPERATION_STATE/'current.json', maximum=512*1024))['operation_directory'])
    if operation.parent != _OPERATION_STATE/'operations':
        raise SnapshotError('FinMind history requires the original migration operation')
    return operation


def _verified_row(operation):
    value = json.loads(read_stable_bytes(operation/'progress.json', maximum=32*1024**2))
    row = value['datasets'].get(history.DATASET, {})
    return row if row.get('state') == 'verified' else {}


def _matches_recovery(fixed, proof):
    return (proof.get('dataset') == history.DATASET
            and proof.get('snapshot_id') == fixed.manifest['snapshot_id']
            and proof.get('manifest_sha256') == fixed.manifest_sha256
            and proof.get('full_original_file_reconstruction_verified') is True
            and proof.get('independently_reconstructed_files') == fixed.manifest['source']['files'])


def _independent_recovery(fixed, receipt=None, *, state=None):
    # Reuse the original worker's completed recovery pass of these same
    # manifest and original-file identities, without a second whole D read.
    if state is not None:
        retained = state/'D-recovery'/(fixed.manifest_sha256+'.json')
        try:
            if _matches_recovery(fixed, json.loads(read_stable_bytes(retained, maximum=16*1024**2))):
                return True
        except FileNotFoundError:
            pass
    try:
        operation = _operation_directory()
        if receipt is None:
            receipt = Path(_verified_row(operation)['recovery_receipt'])
        path = receipt
        if not path.is_relative_to(operation) or path.name != 'finmind-free.json':
            return False
        proof = json.loads(read_stable_bytes(path, maximum=16*1024**2))
    except (OSError, ValueError, KeyError, SnapshotError):
        return False
    return _matches_recovery(fixed, proof)


def _fixed_handoff_already_prepared(cold, state, report, *, resume_index=None, repair_mount=False):
    """Keep the accepted historical cut when subsequent daily heads advance."""
    scoped = report.get('scoped_C_reconstruction')
    if (report.get('contract') != history.STATE or report.get('phase') != 'waiting_reader_cutover'
            or report.get('independent_full_recovery_verified') is not True
            or not isinstance(scoped, dict) or set(scoped) != set(history.HISTORY_TREES)):
        return False
    try:
        fixed = packed.resolve_packed_snapshot_id(cold, history.DATASET, report['snapshot_id'], require_objects=False)
        if fixed.manifest_sha256 != report['manifest_sha256']:
            return False
        placement = provider.load()['providers']['finmind']
        provider.check_entry('finmind', placement)
        alias = Path(placement['alias'])
        if any(signature(alias/'complement'/role/'USStockPriceMinute') != scoped[role]['source_root_generation']
               for role in history.HISTORY_TREES):
            return False
        with history.open_index(cold, fixed, state/(fixed.manifest_sha256+'.json')):
            return True
    except history.HistoryIndexNeedsRebuild as error:
        if resume_index is None and not (repair_mount and isinstance(error, history.HistoryIndexNeedsMountProof)):
            return False
    except (OSError, ValueError, KeyError, SnapshotError, sqlite3.Error):
        return False
    history.build_index(cold, fixed, state, progress=resume_index or (lambda _event: None),
                        reserve=lambda size: history.reserve_E(state, size),
                        reserve_proof=lambda size: history.reserve_E(state, size, fixed_control=True))
    return True


def prepare_reader_handoff(cold, state, report, entry):
    """Accept the real E reader against the complete fixed C comparison."""
    proof_path = state/'reader-handoff.json'
    fixed = packed.resolve_packed_pin(cold, history.reader_pin(), expected_dataset=history.DATASET,
                                      require_objects=False)
    if (not _independent_recovery(fixed, state=state)
            or report['manifest_sha256'] != fixed.manifest_sha256):
        raise SnapshotError('FinMind reader handoff requires the exact D and C recovery receipts')
    binding = state/(fixed.manifest_sha256+'.json')
    with history.open_index(cold, fixed, binding) as (_, index):
        counts = index['counts']
    scopes = report['scoped_C_reconstruction']
    for role in history.HISTORY_TREES:
        if any(scopes[role][key] != counts[role][key] for key in ('files','logical_bytes')):
            raise SnapshotError('FinMind C comparison count differs from its fixed scope')
        if scopes[role]['directories'] + 1 != counts[role]['directories']:
            raise SnapshotError('FinMind C comparison directory count differs from its fixed scope')
    fixed_proof = {
        'contract': 'stockagent.finmind_fixed_cold_reader_preflight.v1',
        'snapshot_id': fixed.manifest['snapshot_id'], 'manifest_sha256': fixed.manifest_sha256,
        'index_generation': index['index_generation'],
        'source_generation': {role: scopes[role]['source_root_generation'] for role in history.HISTORY_TREES},
        'compared_originals': sum(row['files'] for row in scopes.values()),
    }
    try:
        prior = json.loads(read_stable_bytes(proof_path, maximum=64*1024))
    except FileNotFoundError:
        prior = {}
    fixed_proof.update(history.comparison_origin(binding, index, Path(entry['alias']), scopes, prior))
    if (all(prior.get(key) == val for key, val in fixed_proof.items())
            and prior.get('files_verified') == len(history.SCOPES)
            and prior.get('E_lease_released') is True):
        return prior
    checked = _read_samples(cold, fixed, binding, state, entry, transient_read=True)
    if checked != len(history.SCOPES):
        raise SnapshotError('FinMind E reader could not reproduce each compared C subtree')
    result = {**fixed_proof, 'files_verified': checked, 'E_lease_released': True,
              'observed_at_epoch': time.time()}
    atomic_write_json(proof_path, result, durable=True)
    return result


def catalog_history_anchor(cold, source):
    """Allow the live publisher to carry the preflighted C scope from D."""
    config = volume.configuration()
    catalog_source = Path(config['mount_point'])/'downloads'/provider.GENERATION/'finmind/data'
    if (source not in {catalog_source, provider.ROOT/'data_finmind'}
            or cold != Path(config['cold_root'])/'.local-state/private-history'):
        return None
    state = Path(config['mount_point'])/'migration'/history.STATE
    try:
        report = json.loads(read_stable_bytes(state/'progress.json', maximum=64*1024))
    except FileNotFoundError:
        if (state/'reader-cutover.json').exists() or provider.load()['providers'].get('finmind',{}).get('cold_history_reader'):
            raise SnapshotError('FinMind reader cutover is missing its fixed recovery report')
        return None
    from stockagent.data_sync import finmind_reader_cutover as cutover
    intent = state/'reader-cutover.json'
    if intent.exists() or provider.load()['providers'].get('finmind',{}).get('cold_history_reader'):
        binding = cutover.document(intent)
        fixed = packed.resolve_packed_pin(cold, history.reader_pin(), expected_dataset=history.DATASET,
                                          require_objects=False)
        cutover.check_anchor(cold,binding,fixed)
        if report['manifest_sha256'] != fixed.manifest_sha256:
            raise SnapshotError('FinMind reader and publisher refer to different fixed originals')
        return fixed.manifest_sha256
    if report.get('phase') == 'checking_finmind_readers':
        report = {**report,'phase':'waiting_reader_cutover'}
    if not _fixed_handoff_already_prepared(cold, state, report, repair_mount=True):
        return None
    placement = provider.load()['providers']['finmind']
    proof = prepare_reader_handoff(cold, state, report, placement)
    head = packed.resolve_latest_packed(cold, history.DATASET, require_objects=False)
    sha = proof['manifest_sha256']
    if not history.carries_fixed_history(cold, head, sha, state=state):
        return None
    return sha


def resume_verified():
    """Resume a proven historical cut even while the catalog builds the next one."""
    operation = _operation_directory()
    row = _verified_row(operation)
    config = volume.configuration()
    cold = Path(config['cold_root'])/'.local-state/private-history'
    workspace = Path(config['mount_point'])/'migration'/history.STATE
    try:
        previous = json.loads(read_stable_bytes(workspace/'progress.json', maximum=64*1024))
    except FileNotFoundError:
        previous = {}
    if (previous.get('contract') == history.STATE and previous.get('scoped_C_reconstruction')
            and previous.get('independent_full_recovery_verified') is True):
        from stockagent.data_sync import finmind_reader_cutover as cutover
        # Check the small catalog journal first. Millions of already compared
        # names never need another census while the next D version is pending.
        completed = cutover.advance(operation,cold,workspace,previous)
        if completed is not None:
            return completed
        if previous.get('phase') != 'waiting_reader_cutover' and (workspace/'reader-handoff.json').is_file():
            return previous
    if previous.get('phase') == 'waiting_reader_cutover':
        return advance()
    pin = history.reader_pin()
    if os.path.lexists(pin):
        retained = packed.resolve_packed_pin(cold, pin, expected_dataset=history.DATASET, require_objects=False)
        if _independent_recovery(retained, state=workspace):
            return advance(fixed=retained)
        raise SnapshotError('FinMind service pin lacks its completed D reconstruction')
    snapshot, sha = previous.get('snapshot_id'), previous.get('manifest_sha256')
    if (previous.get('contract') == history.STATE and isinstance(snapshot, str) and isinstance(sha, str)
            and re.fullmatch('[a-f0-9]{64}', sha)
            and previous.get('phase') in {'comparing_C_history', 'waiting_D_reader_lock', 'waiting_E_history_capacity',
                                          'history_readback_failed', 'waiting_full_scope_verification',
                                          'readback_D_sample', 'indexing_D_history', 'waiting_reader_cutover'}
            and (workspace/'D-recovery'/(sha+'.json')).is_file()):
        old = packed.resolve_packed_snapshot_id(cold, history.DATASET, snapshot, require_objects=False)
        if old.manifest_sha256 != sha:
            raise SnapshotError('recorded FinMind history has a different D manifest')
        if _independent_recovery(old, state=workspace):
            return advance(fixed=old)
    if not row:
        return
    if (previous.get('manifest_sha256') == row['manifest_sha256']
            and previous.get('phase') in {'history_source_difference', 'waiting_D_coverage'}):
        return
    fixed = packed.resolve_packed_snapshot_id(cold, history.DATASET, row['snapshot_id'], require_objects=False)
    if fixed.manifest_sha256 != row['manifest_sha256']:
        raise SnapshotError('FinMind original recovery row points to a different fixed version')
    advance(fixed=fixed, recovery=Path(row['recovery_receipt']))


def _confirmed_empty_staging(state, fixed, counts):
    """Do not wait for a known empty writer temporary to appear in cold storage."""
    try:
        evidence = json.loads(read_stable_bytes(state/'receipt-names-old-D-comparison.json', maximum=64*1024))
        items = evidence['items']
        if (evidence.get('contract') != 'finmind_legacy_receipt_missing_in_D_v1'
                or evidence.get('fixed_D_manifest_sha256') != fixed.manifest_sha256
                or evidence.get('source_count') != counts['receipts']['files']
                or evidence.get('query_truncated') is not False
                or evidence.get('missing_names_checked') != len(items)):
            return 0
        return sum(history.empty_receipt_staging(row['relative'], row['logical_bytes'])
            and row['sha256'] == 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'
            for row in items)
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return 0


def advance(*, fixed=None, recovery=None, verify_existing_D=False, prepare_reader_only=False):
    """Continue an immutable preparation without binding or retiring any C name."""
    placement = provider.load()['providers'].get('finmind')
    if not placement or not placement.get('external_subtrees'):
        return None
    provider.check_entry('finmind', placement)
    config = volume.configuration()
    workspace = Path(config['mount_point'])
    cold = Path(config['cold_root'])/'.local-state/private-history'
    state = volume.path('migration')/history.STATE
    state.mkdir(mode=0o700, exist_ok=True)
    history._regular_private_directory(state)
    progress_path = state/'progress.json'
    with packed._try_publication_lock(state/'owner.lock'):
        if fixed is None and os.path.lexists(history.reader_pin()):
            fixed = packed.resolve_packed_pin(cold, history.reader_pin(), expected_dataset=history.DATASET,
                                              require_objects=False)
        if fixed is None:
            fixed = packed.resolve_latest_packed(cold, history.DATASET, require_objects=False)
        metadata = {'contract': history.STATE, 'snapshot_id': fixed.manifest['snapshot_id'],
                    'manifest_sha256': fixed.manifest_sha256, 'source_files_reclaimed': 0}
        counts = _source_counts(workspace, placement)

        def progress(event):
            atomic_write_json(progress_path, {**metadata, **event, 'source_counts': counts,
                'observed_at_epoch': time.time()})

        def wait(phase, **fields):
            report = {**metadata, **fields, 'phase': phase, 'next_check_seconds': 60}
            progress(report)
            return report

        empty_staging = _confirmed_empty_staging(state, fixed, counts)
        if progress_path.is_file():
            previous = json.loads(progress_path.read_bytes())
            same = previous.get('manifest_sha256') == fixed.manifest_sha256
            if (same and previous.get('phase') == 'waiting_D_coverage'
                    and previous.get('empty_uncommitted_staging_files', 0) == empty_staging):
                return previous
            if same and previous.get('phase') == 'history_source_difference':
                return previous
            if (same and previous.get('phase') == 'waiting_full_scope_verification' and not verify_existing_D
                    and not _independent_recovery(fixed, recovery, state=state)):
                return previous
            index_events = False
            index_recovery = state/'reader-index-recovery.json'

            def report_index(event, status='running'):
                nonlocal index_events
                index_events = True
                atomic_write_json(index_recovery, {**metadata, **event,
                    'contract': history.MOUNT_PROOF+'.progress', 'state': status, 'observed_at_epoch': time.time()})

            try:
                prepared = same and _fixed_handoff_already_prepared(cold, state, previous, resume_index=report_index)
            except (packed.PackedPublicationBusy, CapacityDeferred, volume.WorkspaceHeadroom) as exc:
                report_index({'error_type': type(exc).__name__}, 'waiting')
                return previous
            except (OSError, ValueError, SnapshotError, sqlite3.Error) as exc:
                report_index({'error_type': type(exc).__name__}, 'failed')
                raise
            if prepared:
                try:
                    prior = json.loads(read_stable_bytes(index_recovery, maximum=16*1024))
                except FileNotFoundError:
                    prior = {}
                if (index_events or prior.get('contract') == history.MOUNT_PROOF+'.progress'
                        and prior.get('manifest_sha256') == fixed.manifest_sha256 and prior.get('state') != 'verified'):
                    report_index({}, 'verified')
                checked = prepare_reader_handoff(cold, state, previous, placement)
                return {**previous, 'reader_handoff_preflight': checked}
        if prepare_reader_only:
            raise SnapshotError('FinMind reader preparation requires the completed original C comparison')
        progress({'phase': 'indexing_D_history', 'files_completed': 0, 'files_total': None})
        name = fixed.manifest_sha256 + '.json'
        try:
            result = history.build_index(cold, fixed, state, progress=progress,
                                         reserve=lambda size: history.reserve_E(state, size),
                                         reserve_proof=lambda size: history.reserve_E(state, size, fixed_control=True))
            progress({'phase': 'readback_D_sample', 'counts': result['counts']})
            sample_count = _read_samples(cold, fixed, state/name, state, placement)
        except packed.PackedPublicationBusy:
            return wait('waiting_D_reader_lock')
        except CapacityDeferred as exc:
            return wait('waiting_E_history_capacity', error_type=type(exc).__name__)
        except (OSError, ValueError, SnapshotError, sqlite3.Error) as exc:
            return wait('history_readback_failed', error_type=type(exc).__name__, error=str(exc))
        missing = {key: row['files']-result['counts'][key]['files'] for key, row in counts.items()}
        if 'receipts' in missing:
            missing['receipts'] -= empty_staging
        missing = {key: count for key, count in missing.items() if count > 0}
        report = {**metadata, 'phase': 'waiting_D_coverage' if missing else 'waiting_full_scope_verification',
            'counts': result['counts'], 'historical_C_counts': counts, 'D_count_shortfall': missing,
            'empty_uncommitted_staging_files': empty_staging,
            'samples_readback_verified': sample_count, 'independent_full_recovery_verified': False,
            'reader_activated': False}
        if sample_count != len(history.SCOPES):
            return wait('history_readback_failed', **{key: value for key, value in report.items() if key != 'phase'})
        if not missing and verify_existing_D and not _independent_recovery(fixed, recovery, state=state):
            from stockagent.data_sync.dataset_migration import _recover

            recovery_root = state/'D-recovery'
            recovery_root.mkdir(mode=0o700, exist_ok=True)
            history._regular_private_directory(recovery_root)
            total = fixed.manifest['source']['files']

            def readback(event):
                original_files = event.get('stage', '').startswith(('reconstruct-original-', 'parallel-pack-'))
                progress({**report, 'phase': 'verifying_D_history', 'work_stage': event.get('stage'),
                          'files_completed': event.get('completed_items') if original_files else None,
                          'files_total': total if original_files else None})

            result_path = recovery_root/(fixed.manifest_sha256+'.json')
            try:
                progress({**report, 'phase': 'verifying_D_history'})
                growth = int(fixed.manifest['archive']['inventory']['bytes']) * 6 + 2*1024**3
                with (history.reserve_E(state, growth),
                        packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True)):
                    readback_proof = _recover(cold, history.DATASET, fixed.manifest['snapshot_id'], result_path,
                                              result_path.with_suffix('.progress.json'), on_progress=readback)
                    if not _matches_recovery(fixed, readback_proof):
                        raise SnapshotError('FinMind D history reconstruction has another fixed identity')
            except packed.PackedPublicationBusy:
                return wait('waiting_D_reader_lock')
            except CapacityDeferred as exc:
                return wait('waiting_E_history_capacity', error_type=type(exc).__name__)
            except (OSError, ValueError, SnapshotError, sqlite3.Error) as exc:
                return wait('history_readback_failed', error_type=type(exc).__name__, error=str(exc))

        if not missing and _independent_recovery(fixed, recovery, state=state):
            try:
                history.retain_reader_version(cold, fixed)
                source = Path(placement['alias'])
                # One small SQLite checkpoint per first-level shard, including
                # its rollback journal. Source bytes are read directly from C.
                shards = sum(sum(1 for _ in (source/prefix).iterdir()) for prefix in history.SCOPES)
                with history.reserve_E(state, 4*1024**2 + shards*2048):
                    compared = history.compare_C(cold, fixed, state/name, source, progress=progress)
            except packed.PackedPublicationBusy:
                return wait('waiting_D_reader_lock')
            except CapacityDeferred as exc:
                return wait('waiting_E_history_capacity', error_type=type(exc).__name__)
            except (OSError, sqlite3.Error) as exc:
                return wait('history_readback_failed', error_type=type(exc).__name__, error=str(exc))
            except (SnapshotError, ValueError) as exc:
                return wait('history_source_difference', error_type=type(exc).__name__, error=str(exc))
            report.update(phase='waiting_reader_cutover', scoped_C_reconstruction=compared,
                          independent_full_recovery_verified=True)
        progress(report)
        return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wait-seconds', type=int, default=0)
    parser.add_argument('--verify-existing-D', action='store_true',
                        help='independently reconstruct the indexed fixed D release while the new publication continues')
    parser.add_argument('--prepare-reader', action='store_true',
                        help='verify E reads for the fixed history with a completed C comparison')
    parser.add_argument('--read-member', help='stream one selected fixed original from an E work directory')
    parser.add_argument('--snapshot-id')
    parser.add_argument('--manifest-sha256')
    args = parser.parse_args()
    if args.read_member:
        if (not all((args.snapshot_id, args.manifest_sha256)) or args.wait_seconds or args.verify_existing_D
                or args.prepare_reader):
            parser.error('a history read needs one member, its fixed snapshot and manifest SHA')
        import shutil
        import sys

        with history.open_fixed_history(args.snapshot_id, args.manifest_sha256, [args.read_member]) as root:
            with (root/args.read_member).open('rb') as source:
                shutil.copyfileobj(source, sys.stdout.buffer, length=1024**2)
        raise SystemExit(0)
    selected = None
    if args.snapshot_id or args.manifest_sha256:
        if not all((args.snapshot_id, args.manifest_sha256, args.verify_existing_D)):
            parser.error('a fixed historical comparison requires snapshot ID, manifest SHA and --verify-existing-D')
        cold = Path(volume.configuration()['cold_root'])/'.local-state/private-history'
        selected = packed.resolve_packed_snapshot_id(cold, history.DATASET, args.snapshot_id, require_objects=False)
        if selected.manifest_sha256 != args.manifest_sha256:
            parser.error('the requested fixed manifest SHA differs from D')
    if not 0 <= args.wait_seconds <= 86400:
        parser.error('use a wait between 0 and 86400 seconds')
    deadline = time.monotonic() + args.wait_seconds
    while True:
        try:
            result = advance(fixed=selected, verify_existing_D=args.verify_existing_D,
                             prepare_reader_only=args.prepare_reader)
        except packed.PackedPublicationBusy:
            result = {'phase': 'waiting_existing_history_owner', 'next_check_seconds': 60}
        print(json.dumps(result, sort_keys=True), flush=True)
        remaining = deadline - time.monotonic()
        if not result or result['phase'] not in {
                'waiting_D_reader_lock', 'waiting_D_coverage', 'waiting_full_scope_verification',
                'waiting_E_history_capacity', 'history_readback_failed', 'history_source_difference',
                'waiting_existing_history_owner'} or remaining <= 0:
            break
        time.sleep(min(result.get('next_check_seconds', 60), remaining))
