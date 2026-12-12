"""Explicitly reviewed offline replay scopes; this module has no heavy imports."""
import re
import os
from pathlib import Path
import stat

CONTRACT = 'stockagent.offline_replay_pair_migration.v1'
SDK_DATASET = 'offline-workset-shioaji-sdk'
SDK_ACCEPTANCE = CONTRACT + '.sdk-local-acceptance'
PARTIAL_DATASET = 'offline-candidate-close-independent-20261112'
SHARED_LIVE_WAIT = 'offline candidate external hardlinks retain live source names'
SHARED_LIVE_HINTS = {
    'offline-candidate-close-20261112': ('ledger/signals.jsonl', 'tw_day_trade_simulation/signals.jsonl'),
}
ENROLLED = {
    'offline-replay-multibasis22': 'tw_day_trade_multi_basis_22_replay.h0NCLb',
    'offline-replay-multibasis22-final': 'tw_day_trade_multi_basis_22_replay_final.ffvbbw',
    'offline-replay-multibasis22-postclose': 'tw_day_trade_multi_basis_22_postclose.493dcrv5',
    'offline-candidate-recovery-20261111': 'tw_day_trade_simulation.recovery-20261111.candidate',
    'offline-candidate-mgda-addition-20261103': 'tw_day_trade_unit_mgda_2m_20261103.addition.av7q5_3p',
    PARTIAL_DATASET: 'official-close-settlement-atvdxj97',
    'offline-candidate-oct21-mgda-rollback': 'tw_day_trade_unit_mgda.addition.zuigt766',
    'offline-candidate-oct18-recovery': 'tw_day_trade_simulation.recovery-1d99055e2cff46d5a541781ad9c03491.candidate',
    'offline-candidate-oct18-ytd-sources': 'tw_day_trade_ytd_five_modes_sources_complete_20261018',
    'offline-candidate-oct18-ytd-verified': 'tw_day_trade_ytd_five_modes_verified_20261018',
    'offline-candidate-oct13-factorized-a': 'tw_day_trade_factorized_scale_separated_cash.addition.7bxwnvz2',
    'offline-candidate-oct13-factorized-b': 'tw_day_trade_factorized_scale_separated_cash.addition.uh_1d7dw',
    'offline-candidate-oct13-factorized-c': 'tw_day_trade_factorized_scale_separated_cash.addition.s8y99flq',
    'offline-candidate-oct18-ytd-five': 'tw_day_trade_ytd_five_modes_20261018',
    'offline-candidate-oct18-ytd-v2': 'tw_day_trade_ytd_candidate_20261018_v2',
    'offline-candidate-oct18-ytd-v3': 'tw_day_trade_ytd_candidate_20261018_v3',
    'offline-candidate-close-20261112': 'official-close-settlement-atvdxj97',
}

# These are fixed, reviewed generations, not a directory-name cleanup rule.
SINGLE_SOURCES = {
    'offline-candidate-recovery-20261111': (69518418, 'rebuild_receipt.json',
        '7213db439bde52d8966fd16808ad7f3abd0096f7fd009ce8e20c74bd1bc5c9a5'),
    'offline-candidate-mgda-addition-20261103': (73732112, 'rebuild_receipt.json',
        '433167979e2a8ca7b508a9021961978c99271416fca41dc169e1e7038b8b1de8'),
    'offline-candidate-close-20261112': (72722775, 'receipt.json',
        '29587f18156cf511bda132cb87f2602dcfc56f09d3a9ce9749762f2a3ee67bda'),
    'offline-candidate-oct21-mgda-rollback': (18313410, 'state.json',
        '21bb0df752fa2f21ebea498d3c71661558c2f3c56cda047434350637fb4615f4'),
    'offline-candidate-oct18-recovery': (17964890, 'state.json',
        '91cc2647251a8032e3882e78cfe3f9cc3bdf71efe5db8c3c1b87b2d38f68c254'),
    'offline-candidate-oct18-ytd-sources': (16797570, 'rebuild_receipt.json',
        '87a793a24f13dfde8c4fa057a564b63fe9263d177ce0b4d134b6720a4e641117'),
    'offline-candidate-oct18-ytd-verified': (17951402, 'state.json',
        'f0346f03d7bff07f7fa9f6d5ba57f7bf90879a8bcadc0e264713197df3e01257'),
    'offline-candidate-oct13-factorized-a': (16797743, 'rebuild_receipt.json',
        '6908018189fb5181be4c2fa754d0e0500045329cb4080b579c40cff90fc63d44'),
    'offline-candidate-oct13-factorized-b': (16784142, 'state.json',
        '1c4421659b43686cdd8d769691d41ab02eedc2b8903383e1fe152c2a61efd495'),
    'offline-candidate-oct13-factorized-c': (11885306, 'state.json',
        '510aacc24f6b0a4eadc3a0549ed6eec9e6503c373bb93bca77d7a740c7f345fe'),
    'offline-candidate-oct18-ytd-five': (17937983, 'rebuild_receipt.json',
        '6cade06a2e3ca6240027a6aa81584902e059ac7e5946eb38d393d49cc8538d73'),
    'offline-candidate-oct18-ytd-v2': (17938249, 'rebuild_receipt.json',
        '943cd866ed7d4843d160c345fb4639b2dde87ea54ca4a7fb6e4b090dec26b027'),
    'offline-candidate-oct18-ytd-v3': (17937312, 'rebuild_receipt.json',
        '63b6a19051f3cfbbbebd08305d1fe4eee9867ab6d16a0298625859fb24d327c2'),
}
SINGLE_SOURCES[PARTIAL_DATASET] = SINGLE_SOURCES['offline-candidate-close-20261112']

# Only these five explicitly reviewed, unapplied paper successors. A matching
# name or even an identical rebuild receipt cannot enroll another candidate.
_PAPER_REPAIR_MARKER_SHA = '020864bbf983b29d1679748e17588f590c6e4ea0ef62b81c6883650bcb6335b0'
APPROVED_PAPER_REPAIR_CANDIDATES = {
    'offline-paper-repair-f0s0v94t': ('f0s0v94t', 76287764, '2026-11-26/attempt-hnwnwqfi',
        '384621d3e9d38c957ff2487c2868141bc11ca22919ef814486270add25466f54', 157075, 242439088926),
    'offline-paper-repair-no51asd': ('no51asd_', 8071837, '2026-11-25/attempt-jijlr9x5',
        '3c8d7af0c405549807d6cdf22c9b6244c68b41d17059392ef21b11d954d05c4e', 150887, 236619207242),
    'offline-paper-repair-qy3h6ihd': ('qy3h6ihd', 76065879, '2026-11-25/attempt-u0go4s9w',
        'ed8417ad92a3cfa376564dfe44ce2cd212c19f05f94861730f8aeb7767505aed', 150882, 236607942985),
    'offline-paper-repair-ta-tw-40': ('ta_tw_40', 75831176, '2026-11-25/attempt-tttyf9e1',
        '4fb74c17ea816506ddf7212787dc5b934274e5f1584e6c0e54d2314933da4edc', 150882, 236607942985),
    'offline-paper-repair-ot1oooxu': ('ot1oooxu', 76036965, '2026-11-25/attempt-xy001vde',
        'd485726bd7505e4d033fafc10d6ccea6ce709ee4a8e3e59b553b60b30c72c585', 508, 177009772746),
}
for _dataset, (_suffix, _inode, *_rest) in APPROVED_PAPER_REPAIR_CANDIDATES.items():
    ENROLLED[_dataset] = 'tw_day_trade_simulation.verified-repair-' + _suffix
    SINGLE_SOURCES[_dataset] = (_inode, 'rebuild_receipt.json', _PAPER_REPAIR_MARKER_SHA)


def paper_candidate_full_readback_matches(value):
    proof = value.get('D_full_source_readback')
    return (value.get('independent_D_readback') is True and isinstance(proof, dict)
            and isinstance(value.get('D_manifest_sha256'), str)
            and re.fullmatch('[0-9a-f]{64}', value['D_manifest_sha256']) is not None
            and isinstance(value.get('D_snapshot_id'), str)
            and proof.get('manifest_sha256') == value['D_manifest_sha256']
            and proof.get('snapshot_id') == value['D_snapshot_id']
            and type(value.get('files')) is int and value['files'] > 0
            and type(value.get('logical_bytes')) is int and value['logical_bytes'] > 0
            # Source accounting excludes the original zero-byte writer
            # lock; the packed inventory preserves and decodes it too.
            and proof.get('independently_reconstructed_files') == value['files'] + 1
            and proof.get('independently_reconstructed_bytes') == value['logical_bytes'])

# Only fixed local enrollments join the original owner. Import performs no
# source discovery and cannot authorize unknown E objects or remote work.
from stockagent.data_sync import working_set_policy as _working_sets
from stockagent.data_sync import closed_opening_replay as _staged_opening
CLOSED_OPENING = _staged_opening.fixed_enrollments(Path(__file__).resolve().parents[2])
for _key, _reviewed in CLOSED_OPENING.items():
    ENROLLED[_key] = Path(_reviewed["source"]).name
    SINGLE_SOURCES[_key] = (_reviewed["inode"], "state.json", _reviewed["expected"]["state.json"])
_workset_rows = _working_sets.enrollments()
SOURCE_OVERRIDES = {}


def refresh_working_sets():
    """Observe newly enrolled exact roots without restarting a minute reader.

    Existing source identities may never change underneath an observer or
    migration transaction. Absence does not retire a prior protected scope.
    """
    rows = _working_sets.enrollments()
    for dataset, row in rows.items():
        identity = (row['root_inode'], _working_sets.MARKER, row['marker_sha256'])
        if dataset in SOURCE_OVERRIDES and SINGLE_SOURCES[dataset] != identity:
            raise ValueError('working-set enrolled generation changed')
    for dataset, row in rows.items():
        # Every row was validated by enrollments() above. Reopening that same
        # complete file through scope()/source_view() for every dataset adds
        # quadratic work and can mix generations within one refresh.
        source = Path(row['source'])
        ENROLLED[dataset] = source.name
        SINGLE_SOURCES[dataset] = (row['root_inode'], _working_sets.MARKER, row['marker_sha256'])
        SOURCE_OVERRIDES[dataset] = _working_sets.C_ROOT_VIEW/source.relative_to(_working_sets.C_REFERENCE_ROOT)
    return rows


refresh_working_sets()


def shared_live_inode_remains(source: Path, dataset: str) -> bool:
    """A named shared inode proves a current blocker without an inventory scan."""
    hint = SHARED_LIVE_HINTS.get(dataset)
    if hint is None:
        return False
    try:
        left, right = (source/hint[0]).lstat(), (source.parent/hint[1]).lstat()
    except FileNotFoundError:
        return False
    return (stat.S_ISREG(left.st_mode) and stat.S_ISREG(right.st_mode)
            and left.st_nlink > 1 and right.st_nlink > 1 and os.path.samestat(left, right))


def close_composite_reader_matches(value: dict) -> bool:
    reader = value.get('composite_reader')
    return (isinstance(reader, dict)
            and reader.get('contract') == 'stockagent.offline_close_composite_reader.v1'
            and reader.get('state') == 'fixed_composite_verified'
            and reader.get('reader_handoff') == value.get('reader_handoff')
            and value.get('independent_D_readback') is True
            and isinstance(reader.get('identity_sha256'), str)
            and re.fullmatch('[0-9a-f]{64}', reader['identity_sha256']) is not None)


def completed(value: dict, dataset: str) -> bool:
    if dataset in CLOSED_OPENING and (not isinstance(value, dict) or not _staged_opening.full_recovery(value)):
        return False
    """A no-op hint, never an authorization to delete a source or a D object."""
    retirement = value.get('C_retirement') if isinstance(value, dict) else None
    cleanup = value.get('E_archive_cleanup') if isinstance(value, dict) else None
    partial_complete = True
    working_complete = True
    if dataset in APPROVED_PAPER_REPAIR_CANDIDATES and (
            not isinstance(value, dict) or not paper_candidate_full_readback_matches(value)):
        return False
    if dataset in SOURCE_OVERRIDES:
        handoff = value.get('working_set_handoff') if isinstance(value, dict) else None
        working_complete = (isinstance(handoff, dict) and handoff.get('dataset') == dataset
            and handoff.get('state') == 'original_path_reads_E'
            and handoff.get('manifest_sha256') == value.get('D_manifest_sha256'))
    if dataset == PARTIAL_DATASET:
        proof = value.get('source_selection') if isinstance(value, dict) else None
        reader = value.get('reader_handoff') if isinstance(value, dict) else None
        partial_complete = (isinstance(proof, dict) and isinstance(reader, dict)
            and proof.get('contract') == 'stockagent.offline_candidate_selected_files.v1'
            and proof.get('dataset') == dataset
            and all(isinstance(proof.get(key), str) and re.fullmatch('[0-9a-f]{64}', proof[key])
                    for key in ('selected_namespace_sha256', 'retained_namespace_sha256', 'receipt_sha256'))
            and value.get('source_scope') == 'independent_files_only'
            and reader.get('source_scope') == 'independent_files_only'
            and reader.get('full_source_restore_ready') is False
            and reader.get('source_selection') == proof)
    if (dataset == 'offline-candidate-close-20261112' and isinstance(value,dict)
            and value.get('source_scope') == 'closed_ledger_alias_payload'):
        partial_complete = (close_composite_reader_matches(value)
            and isinstance(retirement,dict)
            and retirement.get('composite_reader_sha256') == value['composite_reader']['identity_sha256']
            and type(value.get('files')) is int and retirement.get('paired_names_removed') == 2*value['files'])
    return (isinstance(value, dict) and value.get('contract') == CONTRACT and value.get('dataset') == dataset
            and value.get('state') == 'completed' and value.get('D_archive_committed') is True
            and isinstance(value.get('D_manifest_sha256'), str)
            and re.fullmatch('[0-9a-f]{64}', value['D_manifest_sha256']) is not None
            and value.get('C_payload_retired') is True and isinstance(retirement, dict)
            and retirement.get('state') == ('C_payload_retired_root_and_lock_preserved'
                if dataset in SINGLE_SOURCES else 'paired_payload_retired')
            and (dataset not in SINGLE_SOURCES or isinstance(value.get('reader_handoff'), dict)
                 and value['reader_handoff'].get('manifest_sha256') == value['D_manifest_sha256']
                 and value['reader_handoff'].get('state') == 'fixed_pin_ready')
            and partial_complete and working_complete
            and isinstance(cleanup, dict)
            and cleanup.get('state') == 'completed')


def sdk_acceptance_matches(proof: dict, migration: dict) -> bool:
    return (completed(migration, SDK_DATASET) and proof.get('contract') == SDK_ACCEPTANCE
            and proof.get('D_manifest_sha256') == migration['D_manifest_sha256']
            and proof.get('D_snapshot_id') == migration.get('D_snapshot_id')
            and proof.get('source_identity') == migration.get('source_identity'))
