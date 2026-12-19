"""Fund local D writes by changing the physical encoding of immutable D files."""

from __future__ import annotations

from contextlib import ExitStack, closing, nullcontext
import errno
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import time
import zlib

from stockagent.data_sync import (
    cold_tiers as tiers,
    packed_object_placement as placement,
    packed_snapshots,
    retirement_turn,
)
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_bytes
from stockagent.data_sync.materialized_cache import process_references_many
from stockagent.data_sync.packed_archive_headroom import (
    CONTRACT as RETURN_CONTRACT,
    D_RESERVE_BYTES,
)

CONTRACT = "stockagent.archive_return_capacity_recovery.v1"
STATE = Path("/var/lib/stockagent-cold-tiers")
SCOPES = (
    "objects/packs",
    tiers.PRIVATE_PREFIX + "objects/packs",
    tiers.PRIVATE_PREFIX + "objects/blobs",
    "objects/blobs",
)
SHARDS = len(SCOPES) * 256
WINDOW = 64 * 1024
NATIVE_ENCODING_AND_ROLLBACK_COPIES = 2
PREPARED_INSTALL_CONTRACT = "stockagent.prepared_stream_install_queue.v1"


def payload(name):
    domain = "private" if name.startswith(tiers.PRIVATE_PREFIX) else "public"
    relative = name.removeprefix(tiers.PRIVATE_PREFIX)
    parts = relative.split("/")
    if (
        not placement.OBJECT.fullmatch(relative)
        or parts[1] not in {"blobs", "packs"}
        or parts[2] != parts[3][:2]
    ):
        raise SnapshotError("invalid D capacity recovery object")
    return domain, relative


def requirement(receipt, *, request_epoch, free, wave, now):
    """Use a fresh, enrolled owner observation only to schedule work, never to authorize mutation."""
    remaining = receipt.get("remaining_archive_bytes")
    minimum = receipt.get("smallest_remaining_object_bytes")
    reserve = receipt.get("prepared_D_install_reserved_bytes", 0)
    stamp = receipt.get("observed_at_epoch")
    if (
        receipt.get("contract") != RETURN_CONTRACT
        or receipt.get("apply") is not True
        or receipt.get("cold_residency") != "D"
        or receipt.get("requested_at_epoch") != request_epoch
        or type(stamp) not in (float, int)
        or not -5 <= now - stamp <= 300
        or type(remaining) is not int
        or remaining <= 0
        or type(minimum) is not int
        or not 0 < minimum <= remaining
        or type(reserve) is not int
        or reserve < 0
    ):
        return None
    budget = free - D_RESERVE_BYTES - reserve
    # Build a useful runway, including the smallest actual return if larger
    # than a wave. Each return consumes some runway but reduces the backlog.
    target = min(remaining, max(wave, minimum))
    return {
        "D_free_bytes": free,
        "D_return_reserve_bytes": D_RESERVE_BYTES,
        "D_prepared_reservation_bytes": reserve,
        "return_remaining_bytes": remaining,
        "return_shortfall_bytes": max(0, remaining - budget),
        "runway_shortfall_bytes": max(0, target - budget),
    }


def drained(receipt, request_epoch, now):
    stamp = receipt.get("observed_at_epoch")
    return (
        receipt.get("contract") == RETURN_CONTRACT
        and receipt.get("apply") is True
        and receipt.get("requested_at_epoch") == request_epoch
        and receipt.get("cold_residency") == "D"
        and receipt.get("state") == "cold_resident"
        and type(stamp) in (int, float)
        and -5 <= now - stamp <= 300
        and all(
            type(receipt.get(k)) is int and receipt[k] == 0
            for k in (
                "remaining_archive_bytes",
                "remaining_archive_objects",
                "pending_returns",
            )
        )
    )


def prepared_requirement(status, *, free, wave, now):
    """Schedule a bounded grant for a sealed local install with a measured D deficit."""
    from stockagent.data_sync.staged_head_capacity_relief import HEADROOM

    stamp = status.get("observed_at_epoch")
    entries = status.get("entries")
    if (status.get("contract") != PREPARED_INSTALL_CONTRACT
            or type(stamp) not in (float, int) or not -5 <= now - stamp <= 180
            or not isinstance(entries, list) or len(entries) > 1024):
        return None
    urgent = status.get("E_only_priority_count", 0)
    if type(urgent) is not int or not 0 <= urgent <= 1024:
        return None
    # The installer dispatches only from these generations while E is their
    # sole complete source. Funding a cheaper, ineligible generation can make
    # the capacity owner declare success and stop before the installer can run.
    if urgent:
        entries = [item for item in entries if isinstance(item, dict) and item.get("E_only_priority") is True]
    candidates = []
    for item in entries:
        if not isinstance(item, dict) or item.get("origin") not in ("cold", "private_cold"):
            continue
        if (item.get("encoded_bytes_remaining") == 0 and (item.get("retire_historical_E") is True
                                                        or item.get("retain_existing_layout") is True)):
            # A metadata-only confirmation or E cleanup has its own timer.
            # Neither needs a D write allocation or hides a payload writer.
            continue
        state = item.get("state")
        if state in ("running", "running_relief") or item.get("resume_relief") is True:
            return None  # The original installer or sole-E recovery has the turn.
        issue = item.get("error") if state == "retrying" else None
        measured_relief = issue == "insufficient_exclusive_space"
        delayed_relief = issue in ("owner_busy", "relief_pinned", "relief_reader_busy")
        can_drain = item.get("E_prepared_verified") is True and (
            state in ("waiting", "waiting_capacity", "waiting_relief")
            or delayed_relief or issue in ("retirement_turn", "capacity"))
        needs_funding = (item.get("E_prepared_verified") is True and issue == "capacity"
                         or item.get("E_temporary_authority_ready") is True and (
                             state in ("waiting_capacity", "waiting_relief") or measured_relief or delayed_relief))
        if (urgent and state == "waiting_original_owner" and item.get("E_prepared_verified") is True
                and type(item.get("D_install_batch_bytes")) is int):
            needs_funding = True
        if not (can_drain or needs_funding) or item.get("relief_head_owner"):
            continue
        try:
            dataset = packed_snapshots.validate_slug(item.get("dataset"), "dataset")
            digest = packed_snapshots._validate_hash(item.get("expected_manifest_sha256"), "manifest SHA")
        except (TypeError, ValueError, SnapshotError):
            continue
        remaining, reserve, observed_free, gap = (
            item.get(key) for key in ("encoded_bytes_remaining", "D_reserve_bytes", "D_free_bytes", "D_shortfall_bytes")
        )
        if any(type(value) is not int or not 0 <= value < 2**62 for value in (remaining, reserve, observed_free, gap)):
            continue
        batch = item.get("D_install_batch_bytes", remaining)
        if (type(batch) is not int or not 0 <= batch <= (remaining+65535)//65536*65536
                or bool(remaining) != bool(batch) or batch != remaining and not urgent
                or gap != max(0, batch + reserve - observed_free)):
            continue
        target = batch + reserve
        if can_drain and target <= free:
            candidates.append((0, dataset, digest, target, None, True, False))
            continue
        if not (needs_funding and remaining and gap):
            continue
        excluded_scope = None
        if measured_relief:
            credit, checked = item.get("D_exclusive_allocated_bytes"), item.get("relief_observed_at_epoch")
            if (type(credit) is int and 0 <= credit < 2**62 and type(checked) in (int, float)
                    and -5 <= now - checked <= 600 and credit > HEADROOM):
                target -= credit - HEADROOM
                # Do not compress objects whose allocated bytes could be the
                # same bytes that the measured relief plan expects to release.
                excluded_scope = "private" if item["origin"] == "private_cold" else "public"
        upper = item.get("D_old_object_bytes_upper_bound")
        relief_turn = (not measured_relief and not item.get("relief_completed_but_capacity_short")
                       and item.get("E_temporary_authority_ready") is True
                       and (state == "waiting_relief" or issue == "owner_busy")
                       and type(upper) is int and upper >= max(0, target-free)+HEADROOM)
        candidates.append((max(0, target - free), dataset, digest, target, excluded_scope, False, relief_turn))
    if not candidates:
        return None
    gap, dataset, digest, target, excluded_scope, ready, relief_turn = min(
        candidates, key=lambda row: (row[0], not row[5], row[3], row[1], row[2]))
    return {"D_free_bytes": free, "prepared_dataset": dataset, "prepared_manifest_sha256": digest,
            "prepared_required_free_bytes": target, "prepared_shortfall_bytes": gap,
            "prepared_excluded_scope": excluded_scope, "prepared_install_ready": ready,
            "prepared_relief_turn": relief_turn,
            **({"prepared_E_only_priority": True} if urgent else {}),
            "runway_shortfall_bytes": min(wave, gap)}


def read_prepared_requirement(workspace, *, free, wave, now, holding_private=False):
    path = workspace / "migration/source-local-exact-repack/prepared-install-queue-status.json"
    try:
        status = placement.regular_document(path, limit=4 * 1024**2)
    except (OSError, ValueError, SnapshotError):
        return None
    demand = prepared_requirement(status, free=free, wave=wave, now=now)
    if not demand or not demand["prepared_relief_turn"] or holding_private:
        return demand
    # Private head retirement needs the exclusive private retention inode.
    # A multi-hour FinMind publication can hold it shared while the D owner
    # is successfully compressing public objects. Recheck before yielding a
    # funded wave. This probe never authorizes an install or a retirement.
    private = any(item.get("origin") == "private_cold"
                  and item.get("dataset") == demand["prepared_dataset"]
                  and item.get("expected_manifest_sha256") == demand["prepared_manifest_sha256"]
                  for item in status["entries"] if isinstance(item, dict))
    if private:
        lock = tiers.AUTHORITY / ".local-state/private-history/.local-state/locks/publish-retention-global.lock"
        try:
            with os.fdopen(os.open(lock, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC), "rb+") as owner:
                info = os.fstat(owner.fileno())
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid()
                        or info.st_mode & 0o022 or lock.resolve(strict=True) != lock
                        or not os.path.samestat(info, lock.lstat())):
                    raise SnapshotError("private retirement admission inode changed")
                try:
                    fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    demand.update(prepared_relief_turn=False, prepared_relief_blocker="private_publisher")
        except FileNotFoundError:
            # The installer still checks both namespaces at its own boundary.
            # Keep funding if no private admission inode can be observed yet.
            demand.update(prepared_relief_turn=False, prepared_relief_blocker="private_lock_unobserved")
    return demand


def source_publication_requirement(progress, *, free, wave, now, publication=None):
    """Fund one admitted source wave through the current D maintenance owner."""
    from datetime import datetime
    from stockagent.data_sync.archive_schedule import (
        RESUMABLE_SOURCE_PUBLICATIONS, SOURCE_PUBLICATION_RUNWAY, source_write_budget,
    )
    from stockagent.data_sync.packing_checkpoint import CATALOG_SEAL_CONTRACT

    datasets = progress.get('datasets')
    if not isinstance(datasets, dict) or len(datasets) > 256:
        return None
    sealed_waits = progress.get('catalog_seal_D_waits')
    sealed_waits = sealed_waits if isinstance(sealed_waits, dict) else {}
    choices = []
    for dataset, row in datasets.items():
        planned = SOURCE_PUBLICATION_RUNWAY.get(dataset,0)
        measured_refusal = (isinstance(row, dict) and row.get('error_type') == '_PublicationObjectCapacity'
                            and type(row.get('pending_D_object_bytes')) is int)
        if not (planned or dataset in RESUMABLE_SOURCE_PUBLICATIONS or dataset in sealed_waits or measured_refusal):
            continue
        if isinstance(row, dict) and row.get('state') == 'processing' and publication:
            owner = progress.get('runtime_owner') or {}
            if (owner.get('active_dataset') == dataset and publication.get('dataset') == dataset
                    and isinstance(row.get('attempt_id'), str)
                    and row['attempt_id'] == owner.get('active_attempt_id') == publication.get('attempt_id')
                    and publication.get('stage') == 'waiting_D_source_capacity'
                    and publication.get('acceptance') is False):
                try:
                    stamp = datetime.fromisoformat(publication['observed_at_utc']).timestamp()
                except (KeyError, TypeError, ValueError, OverflowError):
                    continue
                size = publication.get('batch_D_encoded_bytes')
                reserve = publication.get('D_reserve_bytes')
                if (type(size) is int and 0 < size < 2**62 and type(reserve) is int
                        and D_RESERVE_BYTES <= reserve <= 3*D_RESERVE_BYTES and -5 <= now-stamp <= 30):
                    funded = source_write_budget(dataset, size)
                    if free < reserve + funded:
                        gap = reserve + funded - free
                        return {'D_free_bytes':free,'D_source_dataset':dataset,'D_source_wave_bytes':funded,
                                'D_source_reserve_bytes':reserve, 'D_source_target_bytes':reserve+funded,
                                'D_source_shortfall_bytes':gap, 'runway_shortfall_bytes':min(wave,gap),
                                'D_source_planning_basis':'current_sealed_object'}
            continue
        if not isinstance(row, dict) or row.get('state') != 'waiting_retry' or 'snapshot_id' in row:
            continue
        # An E admission failure can replace the lifecycle's previous D
        # capacity observation. Fund the same pack from the installer receipt.
        seal = sealed_waits.get(dataset, {})
        seal = seal if isinstance(seal, dict) else {}
        size, digest = seal.get('total_bytes'), seal.get('expected_encoded_sha256')
        pending_size, pending_digest = row.get('pending_D_object_bytes'), row.get('pending_D_object_sha256')
        bound = ((pending_size == size and pending_digest == digest)
                 or (pending_digest is None and pending_size in (None, size)
                     and seal.get('live_E_generation') is True))
        if (seal.get('live_D_installed') is True and type(size) is int and size > 0 and bound
                and seal.get('attempt_id') == row.get('attempt_id')):
            continue  # The D bytes already exist; only the source journal is behind.
        reserve, stamp = seal.get('D_reserve_bytes'), seal.get('observed_at_epoch')
        if ((row.get('domain') == 'host_private' or row.get('domain') == 'shared' and pending_digest is not None)
                and bound
                and seal.get('contract') == CATALOG_SEAL_CONTRACT and seal.get('dataset') == dataset
                and seal.get('state') == 'waiting' and seal.get('reason') == 'physical_capacity'
                and type(size) is int and 0 < size < 2**62
                and isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest)
                and isinstance(row.get('attempt_id'), str) and re.fullmatch('[0-9a-f]{32}', row['attempt_id'])
                and seal.get('attempt_id') == row['attempt_id']
                and type(stamp) in (float, int) and -5 <= now-stamp <= 900
                and type(reserve) is int and D_RESERVE_BYTES <= reserve <= 3*D_RESERVE_BYTES):
            funded = source_write_budget(dataset, size)
            if free < reserve + funded:
                choices.append((reserve + funded, dataset, funded, reserve, True))
            continue
        wait = row.get('capacity_wait')
        if not isinstance(wait, dict) or wait.get('contract') not in {
            'source_publication_capacity_v1', 'source_publication_capacity_v2'}:
            continue
        try:
            stamp = datetime.fromisoformat(wait['observed_at_utc']).timestamp()
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        reserve, target = wait.get('D_reserve_bytes'), wait.get('minimum_write_headroom_bytes')
        measured = wait.get('pending_D_object_bytes')
        exact = type(measured) is int and 0 < measured < 2**62
        current = wait['contract'] == 'source_publication_capacity_v2'
        bound_seal = (current and exact and measured == row.get('pending_D_object_bytes')
                      and row.get('error_type') == '_PublicationObjectCapacity')
        exact_or_wave = (source_write_budget(dataset, measured) if current else
                         max(planned, measured) if exact else planned)
        # A resumed publisher can start with a zero-size control preflight.
        # If that preflight already hit the D floor, clearing only those few
        # bytes sends the next sealed payload back into the same capacity wait.
        # Fund one ordinary wave while the original row still records the wait.
        floor_hit = (current and exact_or_wave == 0 and not exact
                     and type(wait.get('available_bytes')) is int and type(reserve) is int
                     and 0 <= wait['available_bytes'] < reserve)
        # The version owner may be busy with another admitted source. Keep its
        # bound demand through several five-minute maintenance turns, and always
        # measure free space anew before spending a compression turn.
        if (now-stamp < -5 or (not (bound_seal or floor_hit) and now-stamp > 15*60)
                or type(reserve) is not int or not D_RESERVE_BYTES <= reserve <= 3*D_RESERVE_BYTES
                or wait.get('planned_write_bytes') != exact_or_wave or target != reserve+exact_or_wave):
            continue
        funded = min(planned, wave) if floor_hit else exact_or_wave
        target = reserve + funded
        if free < target:
            digest = row.get('pending_D_object_sha256')
            identified = bound_seal and isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest) is not None
            choices.append((target, dataset, funded, reserve, identified))
    if not choices:
        return None
    target, dataset, planned, reserve, identified = min(choices, key=lambda choice: (not choice[4], choice[0]))
    return {'D_free_bytes':free, 'D_source_dataset':dataset, 'D_source_wave_bytes':planned,
            'D_source_reserve_bytes':reserve, 'D_source_target_bytes':target,
            'D_source_shortfall_bytes':target-free, 'runway_shortfall_bytes':min(wave,target-free),
            **({'D_source_planning_basis':'pending_sealed_object'} if identified else {})}


# The private publisher can hold its read lease for hours during routing.
# Start funding the *previously observed* size while that lease is still free.
# A real write request always takes precedence over this advisory lookahead.
_SOURCE_PREPARATION = frozenset({
    'preparing_source', 'freezing_mutable_controls', 'validating_frozen_controls',
    'reading_cached_source_census', 'censusing_source', 'saving_cached_source_census',
    'waiting_D_publication_turn', 'loading_previous_inventory', 'validating_previous_inventory',
    'loading_sealed_pack_hints',
})


def _resuming_before_write(publication):
    stage = publication.get('stage')
    return (isinstance(stage, str) and (stage in _SOURCE_PREPARATION or stage == 'routing_and_hashing')
            and 'batch_D_encoded_bytes' not in publication)


def _live_source_publication(*, include_sealed_waits=False):
    from scripts.run_private_subset_reuse_queue import LIFECYCLE, _current_operation
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS

    directory, progress = _current_operation(LIFECYCLE)
    name = (progress.get('runtime_owner') or {}).get('active_dataset')
    publication = None
    if isinstance(name, str) and name in RESUMABLE_SOURCE_PUBLICATIONS:
        try:
            publication = placement.regular_document(directory/'publication'/(name+'.json'))
        except (OSError, ValueError, SnapshotError):
            pass
        if include_sealed_waits and publication and publication.get('stage') in {
                'packing_changed_small_files','installing_sealed_source_batch'}:
            try:
                phases = placement.regular_document(directory/'publication'/(name+'.phases.json'))
                if (phases.get('contract')=='stockagent.catalog_publication_phases.v1' and phases.get('dataset')==name
                        and phases.get('attempt_id')==publication.get('attempt_id')):
                    publication['prior_sealed_install'] = phases.get('phases',{}).get('installing_sealed_source_batch')
            except (OSError,ValueError,SnapshotError):
                pass
    if include_sealed_waits:
        from stockagent.data_sync import stream_repack, workspace_volume
        from stockagent.data_sync.packing_checkpoint import bind_interrupted_catalog_seal, catalog_seal_evidence, catalog_seal_waiting

        if publication and _resuming_before_write(publication):
            row = progress['datasets'][name]
            seal = row.get('installed_D_seal') or {}
            if (isinstance(seal, dict) and seal.get('attempt_id') and not row.get('freshness_refresh')
                    and row.get('domain') in {'shared','host_private'} and isinstance(row.get('last_failure'),dict)
                    and row.get('scheduled_D_seal_sha256') == seal.get('encoded_sha256')
                    and row['last_failure'].get('attempt_id') == seal['attempt_id']):
                authority = tiers.AUTHORITY if row['domain'] == 'shared' else tiers.AUTHORITY/'.local-state/private-history'
                if catalog_seal_evidence(directory, authority, name, seal['attempt_id'],
                                         seal.get('encoded_sha256'), seal.get('bytes')):
                    publication['resumed_D_seal'] = seal
        waits = {}
        for dataset, row in progress['datasets'].items():
            row = bind_interrupted_catalog_seal(directory, dataset, row)
            if (not catalog_seal_waiting(row) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', dataset)):
                continue
            try:
                pending_sha, pending_size = row.get('pending_D_object_sha256'), row.get('pending_D_object_bytes')
                authority = (tiers.AUTHORITY if row['domain'] == 'shared'
                             else tiers.AUTHORITY/'.local-state/private-history')
                if catalog_seal_evidence(directory, authority, dataset, row.get('attempt_id'), pending_sha, pending_size):
                    waits[dataset] = {'expected_encoded_sha256':pending_sha, 'total_bytes':pending_size,
                                      'attempt_id':row['attempt_id'], 'live_D_installed':True}
                    continue
                seal = placement.regular_document(directory/'sealed-installs'/(dataset+'.json'), limit=8192)
                digest = seal.get('expected_encoded_sha256')
                if (not row.get('pending_D_object_sha256') and seal.get('reason') == 'physical_capacity'
                        and isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest)
                        and isinstance(seal.get('E_signature'), list)):
                    staged = workspace_volume.path('build')/'private-packed'/(dataset+'-'+digest+'.sealed-pack')
                    seal['live_E_generation'] = stream_repack._signature_matches(staged, seal['E_signature'])
                waits[dataset] = seal
            except (OSError, ValueError, SnapshotError):
                pass
        progress = {**progress, 'catalog_seal_D_waits': waits}
    return progress,publication


def upcoming_source_relief(progress, publication, *, free, wave, now):
    """Ask maintenance for lead time without reserving bytes or blocking a writer."""
    from datetime import datetime
    from stockagent.data_sync.archive_schedule import RESUMABLE_SOURCE_PUBLICATIONS
    from stockagent.data_sync.dataset_migration import _source_cold_minimum

    if not isinstance(publication,dict) or publication.get('acceptance') is not False:
        return None
    dataset = publication.get('dataset')
    owner = progress.get('runtime_owner') or {}
    row = progress.get('datasets',{}).get(dataset,{})
    stage = publication.get('stage')
    if (dataset not in RESUMABLE_SOURCE_PUBLICATIONS or owner.get('active_dataset')!=dataset
            or row.get('state')!='processing'
            or not re.fullmatch('[a-f0-9]{32}',str(publication.get('attempt_id')))
            or not publication['attempt_id']==owner.get('active_attempt_id')==row.get('attempt_id')):
        return None
    try:
        observed = datetime.fromisoformat(publication['observed_at_utc']).timestamp()
    except (KeyError,ValueError,TypeError,OverflowError):
        return None
    if _resuming_before_write(publication):
        # The previous physical install survived the interruption. Fund the
        # next writes while this attempt is reading; take no future writer lease.
        seal = publication.get('resumed_D_seal')
        if (not isinstance(seal, dict) or seal != row.get('installed_D_seal') or row.get('freshness_refresh')
                or not re.fullmatch('[a-f0-9]{64}',str(seal.get('encoded_sha256')))
                or not re.fullmatch('[a-f0-9]{32}',str(seal.get('attempt_id')))
                or seal['attempt_id']==publication['attempt_id'] or seal['encoded_sha256']!=row.get('scheduled_D_seal_sha256')
                or not isinstance(row.get('last_failure'),dict) or row['last_failure'].get('attempt_id')!=seal['attempt_id']):
            return None
        size = seal.get('bytes')
        basis = 'resumed_D_sealed_batch'
    elif isinstance(stage, str) and stage in {'packing_changed_small_files','installing_sealed_source_batch'}:
        prior = publication.get('prior_sealed_install')
        if not isinstance(prior,dict):
            return None
        try:
            sealed_at = datetime.fromisoformat(prior['last_observed_at_utc']).timestamp()
        except (KeyError,ValueError,TypeError,OverflowError):
            return None
        if not -5<=now-sealed_at<=1800:
            return None
        size = prior.get('total_bytes')
        basis = 'two_measured_sealed_batches'
    else:
        return None
    if (not -5<=now-observed<=60 or type(size) is not int or not 0<size<2**62
            or type(wave) is not int or wave<=0):
        return None
    # Keep at most the next two observed sealed batches funded. A tranche
    # is capped by remaining logical work and the existing maintenance size.
    planned = min(2*size, max(2*wave,size))
    done, total = publication.get('logical_bytes_processed'), publication.get('logical_bytes_total')
    # The census reports an explicit unknown total until its last name is
    # observed. Its processed count describes the scan, not written payload.
    if stage in _SOURCE_PREPARATION and total is None:
        if 'logical_bytes_processed' in publication or 'logical_bytes_total' in publication:
            if 'logical_bytes_total' not in publication or type(done) is not int or not 0 <= done < 2**63:
                return None
    else:
        if type(done) is not int or type(total) is not int or not 0 <= done < total:
            return None
        planned = min(planned, total-done)
    reserve = _source_cold_minimum(tiers.AUTHORITY)
    target = reserve + planned
    if free>=target:
        return None
    return {'D_free_bytes':free,'D_source_dataset':dataset,'D_source_wave_bytes':planned,
            'D_source_exemplar_bytes':size,
            'D_source_reserve_bytes':reserve,'D_source_target_bytes':target,'D_source_shortfall_bytes':target-free,
            'runway_shortfall_bytes':min(wave,target-free),'D_source_planning_basis':basis}


def read_source_publication_requirement(*, free, wave, now):
    try:
        progress,publication = _live_source_publication(include_sealed_waits=True)
        current = source_publication_requirement(progress,free=free,wave=wave,now=now,publication=publication)
        return current or upcoming_source_relief(progress,publication,free=free,wave=wave,now=now)
    except (OSError, KeyError, TypeError, ValueError, SnapshotError):
        return None


def next_install_demand(workspace, *, free, wave, now, include_sources):
    """Keep the ready install runnable while funding a different waiting source."""
    prepared = read_prepared_requirement(workspace, free=free, wave=wave, now=now)
    if not include_sources or prepared is not None and (
            prepared.get('prepared_E_only_priority') or prepared.get('prepared_relief_turn')):
        return prepared
    source = read_source_publication_requirement(free=free, wave=wave, now=now)
    if prepared and not prepared.get('prepared_install_ready'):
        # A real blocked source seal owns the running publication. An ordinary
        # unfunded install cannot release its lock. An actual relief turn above can.
        return source if source and source.get('D_source_planning_basis') in {
            'current_sealed_object', 'pending_sealed_object'} else prepared
    if source and prepared:
        wake_consumer('stockagent-prepared-stream-install.service')
    return source or prepared


def funded_source_writer(free, now):
    """Offer the next physical turn to a live, already sealed source object."""
    from datetime import datetime
    from stockagent.data_sync.archive_schedule import source_write_budget
    from stockagent.data_sync.dataset_migration import _source_cold_minimum
    try:
        progress,event = _live_source_publication()
        if not event or event.get('stage') != 'waiting_D_publication_turn' or event.get('acceptance') is not False:
            return None
        owner = progress['runtime_owner']
        name = owner['active_dataset']
        row = progress['datasets'][name]
        size = event.get('batch_D_encoded_bytes')
        stamp = datetime.fromisoformat(event['observed_at_utc']).timestamp()
        if (row.get('state') != 'processing' or event.get('dataset') != name or not row.get('attempt_id')
                or row['attempt_id'] != owner.get('active_attempt_id') or row['attempt_id'] != event.get('attempt_id')
                or not -5 <= now-stamp <= 30 or type(size) is not int or not 0 < size < 2**62):
            return None
        reserve = _source_cold_minimum(tiers.AUTHORITY)
        needed = source_write_budget(name,size)
        if free >= reserve+needed:
            return {'D_source_dataset':name,'D_source_target_bytes':reserve+needed,'D_source_wave_bytes':needed,
                    'D_source_reserve_bytes':reserve,'D_free_bytes':free,'D_source_shortfall_bytes':0,
                    'runway_shortfall_bytes':0,'source_queued_writer':True}
    except (OSError, KeyError, TypeError, ValueError, OverflowError, SnapshotError):
        pass
    return None


def steady_write_requirement(policy, *, free, wave, now, continuous=False):
    """Keep one write wave ready during migration and the full nightly reserve."""
    target = policy.get("reserve_bytes", 0)
    if tiers.is_work_window(policy, now):
        context = "nightly"
    elif continuous:
        context = "migration"
        target = min(target, D_RESERVE_BYTES + wave)
    else:
        return None
    if free >= target:
        return None
    return {"D_free_bytes": free, f"D_{context}_target_bytes": target,
            f"D_{context}_shortfall_bytes": target - free,
            "runway_shortfall_bytes": min(wave, target - free)}


def native_work_budget(free, wave, *, revolving, migration=False):
    """Bound concurrent encode and rollback allocations before touching immutable D bytes."""
    floor = D_RESERVE_BYTES
    if revolving:
        # The cycle limit is input bytes. NTFS may hold one encoded copy
        # and one rollback copy of that same input. Both are temporary.
        turnover = min(D_RESERVE_BYTES, wave * NATIVE_ENCODING_AND_ROLLBACK_COPIES)
        floor -= turnover - min(wave // 16, 64 * 1024**2)
        if migration and free < D_RESERVE_BYTES:
            # The normal floor can exceed all remaining space. Only the
            # temporary compressor can borrow further: leave half the free
            # disk (at least 1 GiB for controls), and budget BOTH copies
            # from the other half. The native check rounds to NTFS clusters.
            floor = min(floor, max(1024**3, (free + 1) // 2))
    return floor, max(0, min(wave, (free - floor) // NATIVE_ENCODING_AND_ROLLBACK_COPIES))


def wake_consumer(unit):
    try:
        subprocess.run(["systemctl", "start", "--no-block", unit],
                       capture_output=True, timeout=5, check=False)
    except (OSError, subprocess.SubprocessError):
        pass  # The original timer independently retries the same transaction.


def wake_workspace_pressure(state, receipt, request, *, now, start, pressure_receipt,
                            physical_return_due=None, catalog_reclaim_target=None, reclaim_margin_bytes=0):
    """A drained D queue can still leave E short of the next source batch."""
    target = request.get('available_bytes')
    epoch = request.get('requested_at_epoch')
    available = receipt.get('available_bytes')
    if (type(epoch) is not int or not 0<epoch<=now or type(target) is not int
            or target <= 0 or target != receipt.get('required_available_bytes')
            or type(available) is not int or available < 0
            or not drained(receipt,epoch,now)):
        return False
    path = state/'workspace-pressure-wake.json'
    try:
        prior = placement.regular_document(path)
    except FileNotFoundError:
        prior = {}
    started = prior.get('started_at_epoch')
    if (prior.get('contract') == CONTRACT+'.E_pressure_wake' and prior.get('request')==request
            and type(started) in (float,int) and 0 <= now-started < 120):
        return False
    if catalog_reclaim_target is not None:
        target = max(target, catalog_reclaim_target(target))
    target += reclaim_margin_bytes
    try:
        owner = placement.regular_document(pressure_receipt,limit=128*1024)
    except FileNotFoundError:
        owner = {}
    observed = owner.get('observed_at_epoch')
    valid_owner = owner.get('contract') == 'stockagent.frozen_preparation_retirement.v1'
    decision = owner.get('decision') or {}
    cohort = owner.get('closed_control_cohort')
    cohort = cohort if isinstance(cohort,dict) else {}
    unfinished = (valid_owner and owner.get('state') in {'deferred','waiting_process_reference'}
                  and cohort.get('stage') == 'closed_control_cohort' and cohort.get('dataset') == 'finlab-research'
                  and type(cohort.get('completed_items')) is int and type(cohort.get('total_items')) is int
                  and 0 <= cohort['completed_items'] < cohort['total_items']
                  and type(observed) in (int,float) and 0 <= now-observed <= 86400)
    if available >= target and not unfinished and not (physical_return_due and physical_return_due()):
        return False
    transient = isinstance(decision,dict) and (
        decision.get('errno') in (errno.EAGAIN,errno.ENOMEM) or decision.get('error_type') == 'PackedPublicationBusy'
        or 'PackedPublicationBusy' in (decision.get('deferred_error_counts') or {}))
    queued_retirement = isinstance(decision,dict) and isinstance(decision.get('waiting_catalog_retirement'),dict)
    grace = 60 if transient and (unfinished or queued_retirement and available < target) else 300
    if (owner.get('contract')=='stockagent.frozen_preparation_retirement.v1'
            and type(observed) in (float,int) and 0 <= now-observed < grace
            and owner.get('state') in {'verifying','retiring','deferred','waiting_process_reference',
                                       'no_recoverable_duplicate'}):
        return False
    result = start(['systemctl','start','--no-block','stockagent-storage-pressure.service'],
                   capture_output=True,timeout=5,check=False)
    if result.returncode != 0:
        return False
    packed_snapshots.atomic_write_json(path,{'contract':CONTRACT+'.E_pressure_wake','request':request,
                      'started_at_epoch':now,'observed_free_bytes':available,'reclaim_target_bytes':target})
    return True


def wake_if_blocked(*, now=None, start=subprocess.run):
    """An exhausted placement wave wakes the existing tier service. Its timer is the fallback."""
    now = time.time() if now is None else now
    enrolled = placement.load_policy()
    if not enrolled or enrolled.get("cold_residency") != "D":
        return False
    try:
        receipt = placement.regular_document(
            Path(enrolled["state_root"]) / "workspace-headroom.json"
        )
    except FileNotFoundError:
        return False
    request = enrolled.get('workspace_headroom') or {}
    if Path(enrolled['state_root']) == placement.STATE:
        try:
            from stockagent.data_sync.interrupted_carrier_placement import physical_return_due
            from stockagent.data_sync.workspace_volume import catalog_reclaim_target, configuration

            wake_workspace_pressure(placement.STATE,receipt,request,now=now,start=start,
                pressure_receipt=Path('/var/lib/stockagent-storage-pressure/frozen-preparation-retirement.json'),
                physical_return_due=physical_return_due, catalog_reclaim_target=catalog_reclaim_target,
                reclaim_margin_bytes=configuration().get('reclaim_margin_bytes', 0))
        except (OSError, SnapshotError, ValueError, subprocess.SubprocessError):
            pass  # The ordinary pressure timer remains responsible on retry.
    policy = tiers.load_policy()
    free = shutil.disk_usage(tiers.AUTHORITY).free
    wave = min(policy["maximum_cycle_bytes"], D_RESERVE_BYTES // 4)
    epoch = request.get('requested_at_epoch',0)
    need = requirement(
        receipt,
        request_epoch=epoch,
        free=free,
        wave=wave,
        now=now,
    ) if receipt.get("state") in {"waiting", "waiting_next_wave"} else None
    if need is None and Path(enrolled["state_root"]) == placement.STATE and drained(receipt, epoch, now):
        need = read_source_publication_requirement(free=free, wave=wave, now=now)
    if need is None or not need["runway_shortfall_bytes"]:
        return False
    try:
        last = placement.regular_document(STATE / "return-capacity.json")
    except FileNotFoundError:
        last = {}
    if (
        last.get("contract") == CONTRACT
        and (
            last.get("state") == "awaiting_eligible_object"
            or last.get("state") == "retry_scheduled"
            and last.get("blocker") == "windows_transport"
        )
        and now < last.get("next_retry_epoch", 0)
    ):
        return False
    grant=last.get("last_verified_epoch")
    if (last.get("contract")==CONTRACT and type(grant) in (int,float) and 0<=now-grant<45
            and return_can_take_turn(receipt,receipt["requested_at_epoch"],need["D_free_bytes"],
                                     wave,now)):
        return False
    return (
        start(
            ["systemctl", "start", "--no-block", "stockagent-cold-tiers.service"],
            capture_output=True,
            timeout=5,
            check=False,
        ).returncode
        == 0
    )


def version_handoff_due(*, now, path=None):
    """Compatibility for the preceding Temporal worker during its original owner handoff."""
    from stockagent.data_sync.archive_schedule import return_capacity_turn

    return bool(return_capacity_turn(now, path=path)[0])


def open_inventory(path, *, now=None):
    db = sqlite3.connect(path, timeout=5)
    db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS control(id INTEGER PRIMARY KEY CHECK(id=1),shard INTEGER,scan_after REAL);
        INSERT OR IGNORE INTO control VALUES(1,0,0);
        CREATE TABLE IF NOT EXISTS objects(
          path TEXT NOT NULL,device INTEGER NOT NULL,inode INTEGER NOT NULL,bytes INTEGER NOT NULL,
          mtime INTEGER NOT NULL,mode INTEGER NOT NULL,state TEXT NOT NULL DEFAULT 'new',
          benefit REAL,attempts INTEGER NOT NULL DEFAULT 0,retry REAL NOT NULL DEFAULT 0,
          before_bytes INTEGER,after_bytes INTEGER,saved INTEGER NOT NULL DEFAULT 0,
          interrupted INTEGER NOT NULL DEFAULT 0,finished REAL,detail TEXT,
          PRIMARY KEY(path,device,inode,bytes,mtime)
        );
        CREATE INDEX IF NOT EXISTS capacity_candidates ON objects(state,retry,benefit);
        CREATE INDEX IF NOT EXISTS capacity_new_device_size ON objects(device,bytes DESC) WHERE state='new';
        CREATE INDEX IF NOT EXISTS capacity_ready_device_benefit ON objects(device,benefit DESC,bytes DESC) WHERE state='ready';
        CREATE INDEX IF NOT EXISTS capacity_prior_generation ON objects(path,inode,bytes,mtime,mode)
            WHERE state IN ('verified','already_encoded');
        CREATE TABLE IF NOT EXISTS screening_cursor(device INTEGER PRIMARY KEY, last_row INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS returns(epoch INTEGER,stamp REAL,done INTEGER,PRIMARY KEY(epoch,stamp));
        CREATE TABLE IF NOT EXISTS headroom_observations(epoch INTEGER,stamp REAL,shortfall INTEGER,PRIMARY KEY(epoch,stamp));
        CREATE TABLE IF NOT EXISTS source_headroom(dataset TEXT,target INTEGER,stamp REAL,available INTEGER,
                                                   PRIMARY KEY(dataset,target,stamp));
        CREATE TABLE IF NOT EXISTS calibration(generation TEXT PRIMARY KEY,started REAL NOT NULL);
    """)
    with db:
        db.execute(
            "INSERT OR IGNORE INTO calibration VALUES('admitted_native_session_v1',?)",
            (time.time() if now is None else now,),
        )
    db.row_factory = sqlite3.Row
    return db


def generation(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_mode


def unchanged(path, row):
    try:
        info = path.lstat()
        return (
            stat.S_ISREG(info.st_mode)
            and info.st_nlink == 1
            and path.resolve(strict=True) == path
            and generation(info)
            == tuple(row[k] for k in ("device", "inode", "bytes", "mtime", "mode"))
        )
    except FileNotFoundError:
        return False


def discover(db, policy, now, *, shard_count=32):
    shard, scan_after = db.execute(
        "SELECT shard,scan_after FROM control WHERE id=1"
    ).fetchone()
    if now < scan_after:
        return
    for _ in range(shard_count):
        # Interleave domains and kinds instead of spending a cycle on one busy disk tree.
        scope, prefix = SCOPES[shard % len(SCOPES)], f"{shard // len(SCOPES):02x}"
        parent = tiers.AUTHORITY / scope
        directory = parent / prefix
        if directory.resolve(strict=False) != directory:
            raise SnapshotError("redirected immutable D shard")
        new = []
        if directory.is_dir():
            with os.scandir(directory) as entries:
                for entry in entries:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    name = f"{scope}/{prefix}/{entry.name}"
                    try:
                        payload(name)
                        info = entry.stat(follow_symlinks=False)
                    except (SnapshotError, FileNotFoundError):
                        continue
                    if (
                        info.st_nlink == 1
                        and policy["minimum_object_bytes"]
                        <= info.st_size
                        <= policy["maximum_cycle_bytes"]
                        and info.st_mtime <= now - policy["stable_after_hours"] * 3600
                    ):
                        new.append((name, *generation(info)))
        shard = (shard + 1) % SHARDS
        with db:
            db.executemany(
                "INSERT OR IGNORE INTO objects(path,device,inode,bytes,mtime,mode) VALUES(?,?,?,?,?,?)",
                new,
            )
            db.execute(
                "UPDATE control SET shard=?,scan_after=? WHERE id=1",
                (shard, now + 3600 if shard == 0 else 0),
            )
        if shard == 0:
            break


def screen_prior_generations(db, device):
    """Skip repeat codec trials for unchanged CAS names after a verified D remount.

    The scheduling hint can only skip work. It cannot prove a publication,
    credit savings, suppress an unresolved intent or authorize reclamation.
    """
    with db:
        first = db.execute('SELECT last_row FROM screening_cursor WHERE device=?', (device,)).fetchone()
        lower = first[0] if first else 0
        upper = db.execute('SELECT coalesce(max(rowid),0) FROM objects').fetchone()[0]
        if upper == lower:
            return 0
        count = db.execute("""
            UPDATE objects AS candidate SET state='prior_screened'
            WHERE rowid > ? AND rowid <= ? AND device=? AND state IN ('new','ready')
              AND attempts=0 AND saved=0 AND EXISTS (
                SELECT 1 FROM objects AS prior INDEXED BY capacity_prior_generation
                WHERE prior.state IN ('verified','already_encoded') AND prior.device!=candidate.device
                  AND prior.path=candidate.path AND prior.inode=candidate.inode
                  AND prior.bytes=candidate.bytes AND prior.mtime=candidate.mtime AND prior.mode=candidate.mode
                  AND CASE WHEN json_valid(prior.detail) THEN
                        json_extract(prior.detail,'$.bytes')=candidate.bytes
                    AND length(json_extract(prior.detail,'$.sha256'))=64
                    AND json_extract(prior.detail,'$.sha256') NOT GLOB '*[^a-f0-9]*'
                    AND (substr(candidate.path,-70) = '/' || json_extract(prior.detail,'$.sha256') || '.blob'
                      OR substr(candidate.path,-69) = '/' || json_extract(prior.detail,'$.sha256') || '.zip')
                    AND ((prior.state='verified' AND json_type(prior.detail,'$.native_full_sha_verified')='true')
                      OR (prior.state='already_encoded' AND json_type(prior.detail,'$.stable_metadata_only')='true'
                          AND json_type(prior.detail,'$.already_stable')='true'))
                      ELSE 0 END
              )
        """, (lower, upper, device)).rowcount
        db.execute('INSERT OR REPLACE INTO screening_cursor(device,last_row) VALUES(?,?)', (device, upper))
        return count


def sample_benefit(path, row):
    """Rank candidates from small independent windows. Only a full native proof earns credit."""
    if not unchanged(path, row):
        raise SnapshotError("candidate generation changed before sampling")
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK),
        "rb",
        buffering=0,
    ) as stream:
        if generation(os.fstat(stream.fileno())) != generation(path.lstat()):
            raise SnapshotError("sampling handle differs from immutable name")
        total = encoded = 0
        count = min(WINDOW, row["bytes"])
        for i in range(8):
            offset = (row["bytes"] - count) * (2 * i + 1) // 16
            data = os.pread(stream.fileno(), count, offset)
            if len(data) != count:
                raise SnapshotError("short D compression sample")
            total += count
            encoded += len(zlib.compress(data, 1))
    return max(0.0, 1 - encoded / total)


def rank(db, maximum, *, excluded="", device=None):
    if device is None:
        device = tiers.AUTHORITY.stat().st_dev
    # A paid-for, high-benefit turn must run before the next set of random
    # HDD probes. The old 24-file watermark could delay even one 4 GiB file
    # by 96 more remote reads. Refill once the useful cohort is exhausted.
    if (
        db.execute(
            """SELECT 1 FROM objects WHERE device=? AND state='ready' AND bytes<=?
            AND retry<=? AND benefit>=0.05 AND path NOT LIKE ? LIMIT 1""",
            (device, maximum, time.time(), excluded),
        ).fetchone()
    ):
        return
    rows = db.execute(
        """SELECT rowid,* FROM objects WHERE device=? AND state='new' AND bytes<=? AND retry<=? AND path NOT LIKE ?
                         ORDER BY bytes DESC LIMIT 12""",
        (device, maximum, time.time(), excluded),
    ).fetchall()
    for row in rows:
        try:
            benefit = sample_benefit(tiers.AUTHORITY / row["path"], row)
            state = "ready"
        except FileNotFoundError:
            benefit, state = None, "unavailable"
        except (OSError, SnapshotError):
            if unchanged(tiers.AUTHORITY / row["path"], row):
                with db:
                    db.execute(
                        "UPDATE objects SET retry=? WHERE rowid=?",
                        (time.time() + 120, row["rowid"]),
                    )
                continue
            benefit, state = None, "unavailable"
        with db:
            db.execute(
                "UPDATE objects SET state=?,benefit=? WHERE rowid=?",
                (state, benefit, row["rowid"]),
            )


# Only a fresh ranking hint can defer a ZIP. Keep retries, reconciliations
# and all existing proofs outside the rule. Use the same probe size and
# minimum benefit as the alternate publisher, never as verification.
_FRESH_LOW_ZIP = """(state='ready' AND bytes>? AND benefit IS NOT NULL
    AND benefit<? AND path LIKE '%.zip' AND attempts=0 AND retry=0
    AND interrupted=0 AND saved=0 AND detail IS NULL AND finished IS NULL
    AND before_bytes IS NULL AND after_bytes IS NULL)"""


def _capacity_candidates(db, *, maximum, now, device, excluded, limit, probe_bytes, minimum_saving):
    """Rank before LIMIT. With no other grant, try one ZIP and recheck demand."""
    rows = db.execute(
        f"""SELECT rowid,*,{_FRESH_LOW_ZIP} AS last_resort
            FROM objects WHERE state IN ('ready','intent','review') AND bytes<=?
              AND retry<=? AND (state!='ready' OR (device=? AND path NOT LIKE ?))
            ORDER BY state!='ready' DESC,last_resort,benefit DESC,bytes DESC LIMIT ?""",
        (probe_bytes, minimum_saving, maximum, now, device, excluded, limit),
    ).fetchall()
    return [row for row in rows if not row["last_resort"]] or rows[:1]


def public_fallback_candidates(db, *, maximum, minimum_saving, probe_bytes, limit, now, device, private=False):
    """A large low-yield guess must not take the next shared HDD turn."""
    return db.execute(
        """SELECT rowid,* FROM objects WHERE device=? AND state='ready' AND bytes<=? AND retry<=?
           AND path LIKE ? AND (benefit>=? OR bytes<=?)
           ORDER BY benefit DESC,bytes DESC LIMIT ?""",
        (device, maximum, now, tiers.PRIVATE_PREFIX + 'objects/%' if private else 'objects/%',
         minimum_saving, probe_bytes, limit),
    ).fetchall()


def _measured_wave_limit(db, *, now, device, seconds, maximum, probe_bytes):
    """Soft per-object budget, only from this device's recent completed leases.

    Prefer large-file samples if available. A slow upper quartile avoids
    letting one cached file set an unrealistic linear transfer estimate.
    The result only reorders work and never grants or revokes admission.
    """
    costs, large = [], []
    for size, raw in db.execute(
        """SELECT bytes,detail FROM objects WHERE device=? AND state='verified'
           AND finished BETWEEN ? AND ? AND detail IS NOT NULL AND interrupted=0
           ORDER BY finished DESC LIMIT 16""", (device, now-3600, now)
    ):
        try:
            proof = json.loads(raw)
        except (ValueError, TypeError):
            continue
        if (type(size) is not int or size <= 0 or not isinstance(proof, dict)
                or proof.get("already_stable") is not False
                or proof.get("native_full_sha_verified") is not True):
            continue
        elapsed = proof.get("lease_seconds")
        if type(elapsed) not in (float, int) or not 0 < elapsed <= 7200:
            continue
        cost = elapsed / size
        if cost > 0:
            costs.append(cost)
            if size >= probe_bytes:
                large.append(cost)
    if not costs:
        return None
    sample = sorted(large or costs)
    rate = sample[(3 * len(sample) - 1) // 4]
    if rate * maximum <= seconds:
        return maximum
    return max(1, int(seconds / rate))


def _short_wave(db, fallback, *, bound, device, now, limit, minimum_saving, private,
                probe_bytes=1024**3):
    """Prefer a useful fitting wave. Never lose the only available grant."""
    if bound is None or any(row["state"] != "ready" for row in fallback):
        return fallback
    if fallback and all(row["bytes"] <= bound for row in fallback):
        return fallback
    # No new sampling or retries. The regular ranking already paid to
    # measure these candidates. Respect the selected scope and generation.
    rows = db.execute(
        f"""SELECT rowid,* FROM objects INDEXED BY capacity_ready_device_benefit
            WHERE state='ready' AND device=? AND retry<=? AND bytes<=?
              AND path LIKE ? AND benefit>0 AND NOT {_FRESH_LOW_ZIP}
            ORDER BY benefit DESC,bytes DESC LIMIT ?""",
        (device, now, bound, tiers.PRIVATE_PREFIX+'objects/%' if private else 'objects/%',
         probe_bytes, minimum_saving, limit),
    ).fetchall()
    useful = [row for row in rows if row["benefit"] >= minimum_saving]
    if useful:
        return useful
    if fallback and (fallback[0]["benefit"] or 0) >= minimum_saving:
        return fallback
    # A low-yield probe can still help, but commit to just one, then
    # let the capacity owner re-evaluate demand and measured savings.
    return rows[:1] or fallback


def ranked_public_turn(db, *, maximum, minimum_saving, probe_bytes, limit, now, device, seconds, private=False):
    """Spend a contended writer turn on work that recently fit its time budget."""
    search = dict(minimum_saving=minimum_saving, probe_bytes=probe_bytes, limit=limit,
                  now=now, device=device, private=private)
    excluded = 'objects/%' if private else tiers.PRIVATE_PREFIX + '%'
    # A single native file cannot yield partway. The first file in a fresh
    # process otherwise escapes the measured per-byte check inside the batch.
    evidence = db.execute(
        """SELECT bytes,detail FROM objects WHERE device=? AND state='verified'
           AND finished BETWEEN ? AND ? AND detail IS NOT NULL ORDER BY finished DESC LIMIT 16""",
        (device, now - 3600, now),
    )
    for size, detail in evidence:
        try:
            proof = json.loads(detail)
        except (TypeError, ValueError):
            continue
        if not isinstance(proof, dict) or proof.get('already_stable') is not False:
            continue
        elapsed = proof.get('lease_seconds')
        if type(elapsed) not in (int, float) or not 0 < elapsed <= 7200 or size <= 0:
            continue
        measured = min(maximum, int(size * seconds / elapsed))
        if 0 < measured < maximum:
            rank(db, measured, excluded=excluded, device=device)
            short = public_fallback_candidates(db, maximum=measured, **search)
            if short and short[0]['benefit'] >= minimum_saving:
                return short
        break
    rows = public_fallback_candidates(db, maximum=maximum, **search)
    if not rows or rows[0]['benefit'] < minimum_saving:
        rank(db, maximum, excluded=excluded, device=device)
        rows = public_fallback_candidates(db, maximum=maximum, **search)
    return rows


def record_return(db, epoch, receipt):
    done, stamp = receipt.get("completed_bytes"), receipt.get("observed_at_epoch")
    if type(done) is not int or done < 0 or type(stamp) not in (int, float):
        return
    previous = db.execute(
        "SELECT stamp,done FROM returns WHERE epoch=? ORDER BY stamp DESC LIMIT 1",
        (epoch,),
    ).fetchone()
    if previous and (
        stamp <= previous[0] or (done == previous[1] and stamp - previous[0] < 900)
    ):
        return
    with db:
        db.execute("INSERT INTO returns VALUES(?,?,?)", (epoch, stamp, done))


def record_headroom(db, demand, now):
    epoch = demand["requested_at_epoch"]
    last = db.execute(
        "SELECT max(stamp) FROM headroom_observations WHERE epoch=?", (epoch,)
    ).fetchone()[0]
    if last is None or now - last >= 30:
        with db:
            db.execute(
                "INSERT INTO headroom_observations VALUES(?,?,?)",
                (epoch, now, demand["return_shortfall_bytes"]),
            )


def finish_range(db, demand, now):
    if not demand or not demand.get("return_remaining_bytes"):
        return {}
    # Both wall-clock rates include owner waits, sampling and validation. The
    # first completion establishes a baseline and earns no pre-baseline credit.
    rates = []
    work = [demand["return_shortfall_bytes"], demand["return_remaining_bytes"]]
    started = db.execute(
        "SELECT started FROM calibration WHERE generation='admitted_native_session_v1'"
    ).fetchone()[0]
    since = max(started, now - 6 * 3600)
    funding = db.execute(
        "SELECT finished,saved FROM objects WHERE state='verified' AND finished>=? ORDER BY finished",
        (since,),
    ).fetchall()
    transfers = db.execute(
        "SELECT stamp,done FROM returns WHERE epoch=? AND stamp>=? ORDER BY stamp",
        (demand["requested_at_epoch"], since),
    ).fetchall()
    for index, rows in enumerate((funding, transfers)):
        if not work[index]:
            rates.append(0)
            continue
        if len(rows) < 3 or now - rows[-1][0] > 900 or rows[-1][0] - rows[0][0] < 120:
            return {}
        increments = (
            [row[1] for row in rows[1:]]
            if not index
            else [new[1] - old[1] for old, new in zip(rows, rows[1:])]
        )
        if min(increments) < 0 or sum(n > 0 for n in increments) < 2:
            return {}
        amount = sum(increments)
        rates.append(work[index] * (now - rows[0][0]) / amount)
    # Competing D writes consume some gross savings. Only the observed
    # decline of the actual write shortfall can support a completion forecast.
    if work[0]:
        observed = db.execute(
            "SELECT stamp,shortfall FROM headroom_observations WHERE epoch=? AND stamp>=? ORDER BY stamp",
            (demand["requested_at_epoch"], since),
        ).fetchall()
        if (
            len(observed) < 3
            or now - observed[-1][0] > 900
            or observed[-1][0] - observed[0][0] < 120
        ):
            return {}
        net = observed[0][1] - observed[-1][1]
        if net <= 0:
            return {}
        rates[0] = max(rates[0], work[0] * (now - observed[0][0]) / net)
    return {
        "overlapping_finish_epoch": now + max(rates),
        "serial_finish_epoch": now + sum(rates),
    }


def source_funding_eta(db, dataset, target, free, now):
    """Forecast one D grant from its own observed net free-space change."""
    with db:
        db.execute("DELETE FROM source_headroom WHERE stamp<?", (now-6*3600,))
        last = db.execute("SELECT max(stamp) FROM source_headroom WHERE dataset=? AND target=?",
                          (dataset,target)).fetchone()[0]
        if last is None or now-last >= 30:
            db.execute("INSERT INTO source_headroom VALUES(?,?,?,?)", (dataset,target,now,free))
    points = db.execute("SELECT stamp,available FROM source_headroom WHERE dataset=? AND target=? AND stamp>=? ORDER BY stamp",
                        (dataset,target,now-1800)).fetchall()
    if len(points) < 3 or now-points[-1][0] > 300 or now-points[0][0] < 120 or free >= target:
        return None
    increases = [b[0] for a,b in zip(points,points[1:]) if b[1] > a[1]]
    net = free-points[0][1]
    return (now + (target-free)*(now-points[0][0])/net
            if len(increases) >= 2 and now-increases[-1] <= 300 and net > 0 else None)


def report(db, state_root, demand, phase, **extra):
    measured = db.execute("""SELECT count(*),coalesce(sum(saved),0),coalesce(sum(bytes),0),
                                    coalesce(sum(interrupted),0),max(finished)
                             FROM objects WHERE state='verified'""").fetchone()
    already_encoded = db.execute("SELECT count(*) FROM objects WHERE state='already_encoded'").fetchone()[0]
    now = time.time()
    timing=[]
    for size,saved,finished,detail in db.execute("SELECT bytes,saved,finished,detail FROM objects WHERE state='verified' AND detail IS NOT NULL ORDER BY finished DESC LIMIT 32"):
        proof=json.loads(detail)
        seconds=proof.get("lease_seconds") if isinstance(proof,dict) else None
        if type(seconds) in (int,float) and 0<seconds<=7200 and proof.get("already_stable") is False:
            timing.append({"bytes":size,"saved":saved,"seconds":seconds,"finished_epoch":finished})
    remaining = {}
    if demand and "prepared_required_free_bytes" in demand:
        free = shutil.disk_usage(tiers.AUTHORITY).free
        target = demand["prepared_required_free_bytes"]
        remaining = {"D_free_bytes": free, "prepared_shortfall_bytes": max(0, target - free)}
        generation = demand.get("prepared_manifest_sha256")
        if isinstance(generation, str) and re.fullmatch('[0-9a-f]{64}', generation):
            remaining['prepared_funding_eta_epoch'] = source_funding_eta(db, 'prepared/'+generation, target, free, now)
    if demand and "D_nightly_target_bytes" in demand:
        free = shutil.disk_usage(tiers.AUTHORITY).free
        remaining = {"D_free_bytes": free,
                     "D_nightly_shortfall_bytes": max(0, demand["D_nightly_target_bytes"] - free)}
    if demand and 'D_source_target_bytes' in demand:
        free = shutil.disk_usage(tiers.AUTHORITY).free
        target = demand['D_source_target_bytes']
        remaining = {'D_free_bytes':free, 'D_source_shortfall_bytes':max(0,target-free),
                     'D_source_eta_epoch':source_funding_eta(db,demand['D_source_dataset'],target,free,now)}
        # Another writer or a partially funded wave can leave the selected
        # object short. Do not advertise that wave as an admitted install.
        if phase == 'runway_funded' and free < target and not demand.get('prepared_install_ready'):
            phase = 'waiting_next_wave'
    value = {
        "contract": CONTRACT,
        "state": phase,
        "observed_at_epoch": now,
        **(demand or {}),
        "verified_objects": measured[0],
        "already_encoded_objects": already_encoded,
        "reclaimed_D_allocated_bytes": measured[1],
        "verified_logical_bytes": measured[2],
        "unmeasured_interrupted": measured[3],
        "last_verified_epoch": measured[4],
        "unresolved_generation_changes": db.execute(
            "SELECT count(*) FROM objects WHERE state='review'"
        ).fetchone()[0],
        "codec": "XPRESS16K",
        "stage_samples":timing,
        "source_objects_deleted": 0,
        **finish_range(db, demand, now),
        **remaining,
        **extra,
    }
    atomic_write_bytes(
        state_root / "return-capacity.json", json.dumps(value).encode(), mode=0o600
    )
    return value


def is_registered(row, places):
    """Release E routing only after the original transaction's final unlink."""
    domain, relative = payload(row["path"])
    location = places.get(domain, relative)
    if location is None:
        return False
    if location.get("state") != "E_retired":
        return True
    try:
        path = tiers.AUTHORITY / row["path"]
        if location["authority"] != domain or location["relative"] != relative or location["bytes"] != row["bytes"]:
            return True
        root, binding = placement.returned_object_binding(places, location, path)
        # An interrupted intent is verify-only until its complete native
        # digest matches. Never initiate a new write against changed ctime.
        if row["state"] not in {"intent", "review"} and not placement.returned_generation_verified(path,root,binding):
            return True
        source = places.workspace / location["physical_relative"]
        if (not source.is_relative_to(places.workspace / "archives")
                or source.parent.resolve(strict=True) != source.parent):
            return True
        try:
            source.lstat()
        except FileNotFoundError:
            return False
        return True
    except (OSError, ValueError, TypeError, KeyError, SnapshotError):
        return True


def bind_verified_return_encoding(places, row, proof, observed):
    """Keep original return receipts intact and bind the rehashed new ctime separately."""
    from stockagent.data_sync.desync_snapshots import atomic_write_json
    domain, relative = payload(row["path"])
    location = places.get(domain,relative)
    if location is None:
        return
    path = tiers.AUTHORITY / row["path"]
    root, binding = placement.returned_object_binding(places, location, path)
    if (proof.get("native_full_sha_verified") is not True or proof.get("sha256") != binding["sha256"]
            or binding["bytes"] != row["bytes"] or observed != binding["encoded_signature"]
            or not unchanged(path, row)):
        raise SnapshotError("D encoding checksum or generation changed before binding")
    receipt = root/"encoding-readback.json"
    if receipt.is_symlink():
        raise SnapshotError("D encoding proof path redirected")
    if binding["returned_signature"][4] != observed[4]:
        atomic_write_json(receipt, binding, durable=True)



def reconsider_legacy_exclusions(db, device):
    """Requeue only legacy ranking hints. All current fences still run at encoding."""
    with db:
        return db.execute(
            """UPDATE objects SET state='ready', retry=0, detail='recheck completed return'
               WHERE state='excluded' AND device=? AND attempts=0 AND saved=0
                 AND benefit IS NOT NULL AND finished IS NULL
                 AND detail='changed generation or placement before reconciliation'""",
            (device,),
        ).rowcount


def return_can_take_turn(receipt, epoch, free, wave, now):
    """A waiting consumer can use one confirmed grant without waiting for the full runway."""
    need=requirement(receipt,request_epoch=epoch,free=free,wave=wave,now=now)
    if not need or receipt.get("state") not in {"waiting","waiting_next_wave"}:
        return False
    if receipt.get("error_type") not in {None,"PackedPublicationBusy","D_capacity"}:
        return False
    budget=free-D_RESERVE_BYTES-need["D_prepared_reservation_bytes"]
    useful=min(need["return_remaining_bytes"],max(receipt["smallest_remaining_object_bytes"],min(wave,256*1024**2)))
    if (type(receipt.get("small_remaining_objects")) is int and receipt["small_remaining_objects"] > 0
            and receipt.get("error_type") == "D_capacity"):
        useful = receipt["smallest_remaining_object_bytes"]
    return budget>=useful


def recover_one(
    db, row, policy, demand, state_root, places, floor, *, verify_only=False
):
    with tiers.publication_window([row]):
        return _encode_under_owner(
            db, row, policy, demand, state_root, places, floor, verify_only=verify_only
        )


def _encode_under_owner(
    db,
    row,
    policy,
    demand,
    state_root,
    places,
    floor,
    *,
    verify_only=False,
    session=None,
):
    """Every caller holds the original publication and version fences for this exact domain."""
    lease_started=time.monotonic()
    path = tiers.AUTHORITY / row["path"]
    if not unchanged(path, row) or is_registered(row, places):
        state = "review" if row["state"] in {"intent", "review"} else "excluded"
        with db:
            db.execute(
                "UPDATE objects SET state=?,retry=?,detail=? WHERE rowid=?",
                (
                    state,
                    time.time() + 900,
                    "generation changed or placement lacks completed D return",
                    row["rowid"],
                ),
            )
        return "excluded"
    if process_references_many([path], inode_keys={(row["device"], row["inode"])}):
        raise BlockingIOError("immutable object has an active consumer")
    # The native process may have completed a write before its receipt timed
    # out. Resolve that intent read-only even when there is room to encode
    # again. An unencoded result returns to the ordinary ranked candidates.
    interrupted = row["state"] in {"intent", "review"}
    verify_only = verify_only or interrupted
    if (
        not verify_only
        and shutil.disk_usage(tiers.AUTHORITY).free < floor + NATIVE_ENCODING_AND_ROLLBACK_COPIES * row["bytes"]
    ):
        return "temporary_space_in_use"
    with db:
        db.execute("UPDATE objects SET state='intent' WHERE rowid=?", (row["rowid"],))
    active={"active_object_bytes":row["bytes"],"active_started_epoch":time.time(),
            "native_verify_only":verify_only}
    report(db, state_root, demand, "encoding", **active)
    native_row = {
        "path": row["path"],
        "sha256": path.stem,
        "bytes": row["bytes"],
        "mtime_ns": row["mtime"],
    }
    (proof,) = tiers.native_compress(
        [native_row],
        policy,
        capacity_floor_bytes=floor,
        **({"verify_only": True} if verify_only else {}),
        **(
            {
                "session": session,
                "skip_stable": not interrupted and not verify_only,
                "heartbeat": lambda: report(
                    db, state_root, demand, "encoding", **active
                ),
            }
            if session is not None
            else {}
        ),
    )
    if (not interrupted and not verify_only and session is not None and unchanged(path, row)
            and proof.get('stable_metadata_only') is True and proof.get('native_full_sha_verified') is False):
        # A metadata admission can reject an already encoded candidate. It
        # earns no bytes or verification credit and changes no payload.
        with db:
            db.execute("UPDATE objects SET state='already_encoded',detail=?,finished=? WHERE rowid=?",
                       (json.dumps(proof, separators=(',', ':')), time.time(), row['rowid']))
        return 'stable_skipped'
    if (
        not unchanged(path, row)
        or proof["sha256"] != path.stem
        or proof["native_full_sha_verified"] is not True
    ):
        raise SnapshotError("immutable D generation or full readback differs")
    bind_verified_return_encoding(places, row, proof, placement.signature(path))
    before, after = proof["before_allocated_bytes"], proof["after_allocated_bytes"]
    if verify_only and not proof["already_stable"]:
        with db:
            db.execute(
                "UPDATE objects SET state='ready',retry=0 WHERE rowid=?",
                (row["rowid"],),
            )
        return "intent_reconciled"
    credit = max(0, before - after)
    proof={**proof,"lease_seconds":time.monotonic()-lease_started}
    # A completed native operation with a lost acknowledgement is rehashed.
    # An already-encoded file cannot earn an inferred or duplicate saving.
    with db:
        db.execute(
            """UPDATE objects SET state='verified',before_bytes=?,after_bytes=?,saved=?,
                   interrupted=?,finished=?,detail=?,retry=0 WHERE rowid=?""",
            (
                before,
                after,
                credit,
                int(interrupted and proof["already_stable"]),
                time.time(),
                json.dumps(proof, separators=(",", ":")),
                row["rowid"],
            ),
        )
    return "verified"


def run(policy, *, state_root=STATE, admitted_session=None):
    enrolled = placement.load_policy()
    if not enrolled or enrolled.get("cold_residency") != "D":
        return None
    placement_root = Path(enrolled["state_root"])
    workspace = Path(enrolled["workspace_root"])
    try:
        receipt = placement.regular_document(placement_root / "workspace-headroom.json")
    except FileNotFoundError:
        return None
    now = time.time()
    wave = min(policy["maximum_cycle_bytes"], D_RESERVE_BYTES // 4)
    free = shutil.disk_usage(tiers.AUTHORITY).free
    epoch = (enrolled.get("workspace_headroom") or {}).get("requested_at_epoch", 0)
    complete = drained(receipt, epoch, now)
    demand = requirement(receipt, request_epoch=epoch, free=free, wave=wave, now=now)
    if demand is None and complete:
        demand = next_install_demand(workspace, free=free, wave=wave, now=now,
                                     include_sources=placement_root == placement.STATE)
        if demand is None:
            from stockagent.data_sync.local_migration_window import active

            demand = steady_write_requirement(policy, free=free, wave=wave, now=now,
                                              continuous=placement_root == placement.STATE and active())
    if not demand and not (state_root / "return-capacity.sqlite3").is_file():
        return None
    if demand:
        demand["requested_at_epoch"] = epoch
    _check_d_primary_mount(tiers.AUTHORITY)
    # Native encoding repays its temporary allocation before the writer is
    # released. The maintenance target describes the desired final free space.
    revolving = not demand or "D_nightly_target_bytes" not in demand
    migration = False
    if placement_root == placement.STATE and state_root == STATE:
        from stockagent.data_sync.local_migration_window import active
        migration = active()
    floor, maximum = native_work_budget(
        free, wave, revolving=revolving or migration, migration=migration,
    )
    if demand:
        demand.update(D_codec_work_floor_bytes=floor, D_codec_max_object_bytes=maximum)
    device = tiers.AUTHORITY.stat().st_dev
    state_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if state_root.resolve(strict=True) != state_root:
        raise SnapshotError("capacity recovery journal is redirected")
    index = state_root / "return-capacity.sqlite3"
    if index.is_symlink():
        raise SnapshotError("capacity recovery inventory is redirected")
    places = placement.Locations(
        placement_root, workspace, tiers.AUTHORITY
    )
    if places._reader() is None:
        raise SnapshotError("registered archive location index unavailable")
    with (
        tiers.maintenance_owner(policy),
        closing(open_inventory(index)) as db,
        ExitStack() as handles,
    ):
        if complete or (demand and demand.get("return_remaining_bytes")):
            record_return(db, epoch, receipt)
        if (
            demand
            and demand.get("return_remaining_bytes")
            and receipt.get("state") in {"waiting", "waiting_next_wave"}
            and receipt.get("pending_returns") == 0
        ):
            record_headroom(db, demand, now)
        pending = db.execute(
            "SELECT rowid,* FROM objects WHERE state IN ('intent','review') AND retry<=? ORDER BY retry LIMIT 1",
            (now,),
        ).fetchone()
        needs_write = bool(demand and demand["runway_shortfall_bytes"])
        if (needs_write and pending is None and admitted_session is not None
                and state_root == STATE and placement_root == placement.STATE
                and ("prepared_required_free_bytes" in demand or "D_source_target_bytes" in demand)):
            from stockagent.data_sync import benchmark_duplicates, local_migration_window
            if local_migration_window.active():
                try:
                    relief = benchmark_duplicates.compress_closed_report(state_root, policy,
                        maximum=maximum, floor=floor, session_factory=admitted_session,
                        write_owner=workspace/'migration/cold-install-write-owner.lock',
                        guard=lambda: _check_d_primary_mount(tiers.AUTHORITY))
                except packed_snapshots.PackedPublicationBusy:
                    relief = None
                except (OSError, SnapshotError, ValueError, KeyError) as error:
                    # A closed report is an optional funding source. Preserve
                    # its journal and let the regular CAS owner serve the batch.
                    _check_d_primary_mount(tiers.AUTHORITY)
                    demand['benchmark_funding_error_type'] = type(error).__name__
                    relief = None
                if relief is not None:
                    return report(db, state_root, demand, 'verified', **relief)
        fits_smallest = needs_write and maximum >= policy["minimum_object_bytes"]
        if not fits_smallest or (pending and pending['bytes'] > maximum):
            phase = 'temporary_space_in_use'
            if pending:
                try:
                    # A pending native handoff only reads to reconcile the
                    # original intent. It needs no second write reservation.
                    phase = recover_one(
                        db,
                        pending,
                        policy,
                        demand,
                        state_root,
                        places,
                        floor,
                        verify_only=True,
                    )
                except (
                    OSError,
                    ValueError,
                    SnapshotError,
                    subprocess.SubprocessError,
                ) as exc:
                    with db:
                        db.execute(
                            "UPDATE objects SET retry=?,attempts=attempts+1 WHERE rowid=?",
                            (time.time() + 60, pending["rowid"]),
                        )
                    report(
                        db,
                        state_root,
                        demand,
                        "retry_scheduled",
                        blocker=type(exc).__name__,
                    )
                    return None
            if needs_write:
                return report(db, state_root, demand, phase)
            if db.execute(
                "SELECT 1 FROM objects WHERE state IN ('intent','review') LIMIT 1"
            ).fetchone():
                report(
                    db, state_root, demand, "retry_scheduled", blocker="native_readback"
                )
                return None
            phase = (
                "runway_funded"
                if demand
                else "queue_drained"
                if complete
                else "waiting_return_observation"
            )
            result = report(db, state_root, demand, phase)
            if demand and demand.get("prepared_install_ready"):
                if placement_root == placement.STATE:
                    wake_consumer("stockagent-prepared-stream-install.service")
                return result
            # Regular overnight cold work keeps its own independent schedule.
            return None
        screen_prior_generations(db, device)
        reconsider_legacy_exclusions(db, device)
        # Discovery also walks hundreds of 9p directories. Consume the local
        # ranked queue first. Keep the persisted shard cursor for the refill.
        if not db.execute(
            """SELECT 1 FROM objects WHERE state='ready' AND device=? AND bytes<=?
               AND retry<=? AND benefit>=0.05 LIMIT 1""", (device, maximum, now)
        ).fetchone():
            discover(db, policy, now)
            screen_prior_generations(db, device)
        # Prove the entire path with a small first object. Larger later waves
        # favor savings per unit of I/O and break ties by sequential work size.
        if (
            db.execute(
                "SELECT count(*) FROM (SELECT 1 FROM objects WHERE state='verified' LIMIT 3)"
            ).fetchone()[0]
            < 3
        ):
            small = min(maximum, policy["native_batch_bytes"])
            if db.execute(
                "SELECT 1 FROM objects WHERE device=? AND state IN ('new','ready','intent') AND bytes<=? LIMIT 1",
                (device, small),
            ).fetchone():
                maximum = small
        scope = demand.get("prepared_excluded_scope")
        excluded = tiers.PRIVATE_PREFIX + "%" if scope == "private" else "objects/%" if scope == "public" else ""
        rank(db, maximum, excluded=excluded, device=device)
        candidates = _capacity_candidates(
            db, maximum=maximum, now=now, device=device, excluded=excluded,
            limit=min(policy["maximum_cycle_objects"], 32), probe_bytes=policy["native_batch_bytes"],
            minimum_saving=policy.get("minimum_saving_ratio", 0.05),
        )
        if not candidates:
            cursor, scan_after = db.execute(
                "SELECT shard,scan_after FROM control"
            ).fetchone()
            retry = db.execute(
                "SELECT min(retry) FROM objects WHERE (state IN ('intent','review') OR (state='ready' AND device=?)) AND retry>?",
                (device, now),
            ).fetchone()[0]
            return report(
                db,
                state_root,
                demand,
                "inventory_scanning" if cursor else "awaiting_eligible_object",
                next_retry_epoch=retry or scan_after or now,
            )
        row = candidates[0]
        domain = payload(row["path"])[0]
        wave_rows = [item for item in candidates if payload(item["path"])[0] == domain]
        measured = None
        if admitted_session is not None and pending is None:
            measured = _measured_wave_limit(
                db, now=now, device=device, seconds=policy["maximum_cycle_seconds"],
                maximum=maximum, probe_bytes=policy["native_batch_bytes"])
            wave_rows = _short_wave(
                db, wave_rows, bound=measured, device=device, now=now,
                limit=min(policy["maximum_cycle_objects"], 32),
                minimum_saving=policy.get("minimum_saving_ratio", 0.05), private=domain=="private",
                probe_bytes=policy["native_batch_bytes"])
            row = wave_rows[0]
        tried_domains = {domain}
        def other_domain_turn(busy):
            nonlocal row, domain, wave_rows
            if busy.owner != domain + '_publisher' or len(tried_domains) > 1:
                return False
            alternate = 'private' if domain == 'public' else 'public'
            if scope == alternate:
                return False
            tried_domains.add(alternate)
            rows = ranked_public_turn(
                db, maximum=maximum, minimum_saving=policy.get('minimum_saving_ratio', 0.05),
                probe_bytes=policy['native_batch_bytes'], limit=min(policy['maximum_cycle_objects'], 32),
                now=time.time(), device=device, seconds=policy['maximum_cycle_seconds'],
                private=alternate == 'private',
            )
            if measured is not None:
                rows = _short_wave(
                    db, rows, bound=measured, device=device, now=time.time(),
                    limit=min(policy["maximum_cycle_objects"], 32),
                    minimum_saving=policy.get("minimum_saving_ratio", 0.05), private=alternate=="private",
                    probe_bytes=policy["native_batch_bytes"])
            if rows:
                row, domain, wave_rows = rows[0], alternate, rows
            return bool(rows)
        extra = {}
        admitted = False
        warmed = None
        notify_return=False
        next_prepared = None
        write_owner = workspace / "migration/cold-install-write-owner.lock"
        turn_root = workspace / 'migration/source-local-exact-repack'
        coordinate_retirement = placement_root == placement.STATE and state_root == STATE and turn_root.exists()

        def waiting_for_retirement():
            report(db, state_root, demand, 'waiting_owner', blocker='retirement_turn',
                   eligible_D_object_bytes=row['bytes'])

        # A two-minute research or return lease must not consume repeated
        # Windows process startups. Probe and release the original complete
        # fence, waiting on just the inode that is actually busy.
        deadline=time.monotonic()+min(60,policy["maximum_cycle_seconds"])
        while True:
            try:
                with tiers.publication_window(wave_rows):
                    pass
                break
            except tiers.ColdTierOwnerBusy as busy:
                if other_domain_turn(busy):
                    continue  # The same D grant can come from the other namespace.
                receipt=report(db,state_root,demand,"waiting_owner",blocker=busy.owner,
                               eligible_D_object_bytes=row["bytes"])
                left=deadline-time.monotonic()
                if left<=0:
                    return receipt
                if busy.owner == "dataset_versions" and state_root == STATE:
                    from stockagent.data_sync.sqlite_snapshot_readahead import prime
                    prime(state_root, seconds=min(3, left))
                    # A starved return cannot use a brief lease opening if
                    # transport startup consumes that opening. Only warm an
                    # empty original session; no object is sent before admission.
                    prior = receipt.get("last_verified_epoch")
                    if (warmed is None and admitted_session is not None and type(prior) in (int, float)
                            and now-prior >= 120 and demand["runway_shortfall_bytes"] >= wave//2):
                        try:
                            warmed = admitted_session()
                        except (OSError, ValueError, SnapshotError, subprocess.SubprocessError):
                            return report(db, state_root, demand, "retry_scheduled", blocker="windows_transport",
                                          next_retry_epoch=time.time()+15)
                        # The next acquisition is the real encoding turn. Keep
                        # the first kernel-granted lease instead of probing it,
                        # closing it and racing another version capture again.
                        break
                    left = deadline-time.monotonic()
                    if left <= 0:
                        return receipt
                busy.wait_for_release(min(15,left))
        try:
            # The Windows owner has loaded the codec before any D publication lock is acquired.
            session = (warmed if warmed is not None else admitted_session() if admitted_session is not None
                       else handles.enter_context(tiers.capacity_session(diagnostic_root=state_root/"diagnostics")))
            admitted = True
            deadline = time.monotonic() + 30
            # fund_returns keeps one warm Windows session, not one 120s
            # publication window. Keep the ranked cursor and maintenance
            # owner, but lend every higher-order lock back between objects.
            # A direct single-turn caller without a session keeps its batch.
            def take_fences(stack, rows, *, first):
                if coordinate_retirement:
                    turn = (retirement_turn.wait_for_writer(
                        turn_root, waiting=waiting_for_retirement, timeout_seconds=45)
                        if first else retirement_turn.turn(turn_root, retirement=False))
                    stack.enter_context(turn)
                stack.enter_context(tiers.publication_window(
                    rows, wait_for_dataset_turn=first and warmed is not None))
                stack.enter_context(packed_snapshots._try_publication_lock(write_owner))

            advanced = False
            while True:
                try:
                    with ExitStack() as fences:
                        take_fences(fences, wave_rows, first=True)
                        end = time.monotonic() + policy["maximum_cycle_seconds"]
                        logical = 0
                        last_seconds_per_byte=0
                        next_source_check = 0.0
                        phase = "runway_funded"
                        for position, item in enumerate(wave_rows):
                            if position and admitted_session is not None:
                                # _encode_under_owner has already journalled its
                                # result, including verify-only or excluded rows.
                                # Never retry a stale wave from its start.
                                advanced = True
                                fences.close()
                                if time.monotonic() >= end or (
                                        coordinate_retirement and retirement_turn.retirement_requested(turn_root)):
                                    break
                                row = item
                                take_fences(fences, [item], first=False)
                                if (tiers.AUTHORITY.stat().st_dev != device
                                        or placement.load_policy() != enrolled
                                        or places._reader() is None):
                                    return report(db, state_root, demand, "waiting_owner",
                                                  blocker="placement_changed")
                                # The installed generation, registration, active
                                # readers and free disk are checked again below.
                                next_source_check = 0.0
                            if (
                                time.monotonic() >= end
                                or logical + item["bytes"] > wave
                                or logical and time.monotonic()+last_seconds_per_byte*item["bytes"]>end
                                or (logical and coordinate_retirement
                                    and retirement_turn.retirement_requested(turn_root))
                            ):
                                break
                            available = shutil.disk_usage(tiers.AUTHORITY).free
                            if (complete and placement_root == placement.STATE and not demand.get('prepared_E_only_priority')
                                    and time.monotonic() >= next_source_check):
                                next_source_check = time.monotonic()+3
                                grant = funded_source_writer(available,time.time())
                                if grant:
                                    # Release every owner at this object
                                    # boundary. The writer is already queued
                                    # on the original kernel lock.
                                    return report(db,state_root,{**grant,'requested_at_epoch':epoch},'runway_funded')
                            if available >= free + demand["runway_shortfall_bytes"]:
                                break
                            row = item
                            started_item=time.monotonic()
                            try:
                                phase = _encode_under_owner(
                                    db,
                                    row,
                                    policy,
                                    demand,
                                    state_root,
                                    places,
                                    floor,
                                    session=session,
                                )
                            except BlockingIOError:
                                with db:
                                    db.execute(
                                        "UPDATE objects SET retry=? WHERE rowid=?",
                                        (time.time() + 30, row["rowid"]),
                                    )
                                phase = "waiting_owner"
                                report(
                                    db,
                                    state_root,
                                    demand,
                                    phase,
                                    blocker="active_object_reader",
                                )
                                continue
                            if phase not in {'stable_skipped', 'excluded'}:
                                logical += row["bytes"]
                            if phase=="verified":
                                last_seconds_per_byte=(time.monotonic()-started_item)/row["bytes"]
                            if phase == "temporary_space_in_use":
                                break
                            report(db, state_root, demand, phase)
                            if phase == "verified":
                                try:
                                    current = placement.regular_document(placement_root / "workspace-headroom.json")
                                except (OSError, ValueError, SnapshotError):
                                    # The completed compression is already durable. Give up this lock
                                    # turn if the other owner just replaced its observation.
                                    break
                                if return_can_take_turn(current, epoch, shutil.disk_usage(tiers.AUTHORITY).free, wave, time.time()):
                                    notify_return = True
                                    break
                                if drained(current, epoch, time.time()):
                                    next_prepared = read_prepared_requirement(workspace, free=shutil.disk_usage(tiers.AUTHORITY).free,
                                                                             wave=wave, now=time.time(),
                                                                             holding_private=domain == "private")
                                    if next_prepared and (next_prepared["prepared_install_ready"]
                                                          or next_prepared["prepared_relief_turn"]):
                                        break
                    break
                except packed_snapshots.PackedPublicationBusy as exc:
                    if exc.lock_path == write_owner:
                        return report(db, state_root, demand, 'waiting_owner', blocker='prepared_writer')
                    if coordinate_retirement and exc.lock_path in (
                            turn_root/retirement_turn.INTENT_LOCK_NAME, turn_root/retirement_turn.LOCK_NAME):
                        return report(db, state_root, demand, 'waiting_owner', blocker='retirement_turn')
                    raise
                except tiers.ColdTierOwnerBusy as exc:
                    if advanced:
                        return report(db, state_root, demand, "waiting_owner", blocker=exc.owner,
                                      eligible_D_object_bytes=row["bytes"])
                    if time.monotonic() >= deadline:
                        raise
                    if other_domain_turn(exc):
                        continue
                    if extra.get("blocker") != exc.owner:
                        extra["blocker"] = exc.owner
                        report(db, state_root, demand, "waiting_owner", eligible_D_object_bytes=row["bytes"], **extra)
                    # publication_window has already released every partial lease.
                    exc.wait_for_release(min(15,max(0,deadline-time.monotonic())))
            extra.clear()
            if notify_return and placement_root==placement.STATE:
                # The disk leases have been released. The receiving unit keeps
                # its existing ExecCondition, date window, queue and byte reserve.
                wake_consumer("stockagent-packed-object-placement.service")
            if next_prepared and next_prepared["prepared_install_ready"]:
                demand = {**next_prepared, "requested_at_epoch": epoch}
                phase = "runway_funded"
                if placement_root == placement.STATE:
                    wake_consumer("stockagent-prepared-stream-install.service")
            elif next_prepared:
                demand = {**next_prepared, "requested_at_epoch": epoch}
        except BlockingIOError as exc:
            extra["blocker"] = getattr(exc, "owner", "active_object_reader")
            if not isinstance(exc,tiers.ColdTierOwnerBusy):
                with db:
                    db.execute("UPDATE objects SET retry=? WHERE rowid=?",(time.time()+10,row["rowid"]))
            phase = "waiting_owner"
        except (
            OSError,
            ValueError,
            SnapshotError,
            subprocess.SubprocessError,
        ) as error:
            if not admitted:
                # No object identity crossed the wire. Preserve its queue
                # position and retry the host prerequisite independently.
                return report(
                    db,
                    state_root,
                    demand,
                    "retry_scheduled",
                    blocker="windows_transport",
                    next_retry_epoch=time.time() + 15,
                )
            attempts = row["attempts"] + 1
            with db:
                db.execute(
                    "UPDATE objects SET attempts=?,retry=?,detail=? WHERE rowid=?",
                    (
                        attempts,
                        time.time() + min(3600, 30 * 2 ** min(attempts - 1, 7)),
                        str(error)[:600],
                        row["rowid"],
                    ),
                )
            phase = "retry_scheduled"
            extra["blocker"] = (
                "windows_transport"
                if "interop" in str(error).lower()
                else "native_readback"
            )
        return report(db, state_root, demand, phase, **extra)


def fund_returns(policy, *, state_root=STATE):
    """Reuse a qualified Windows process across short, separately fenced HDD turns."""
    session_budget = min(360, 3 * policy["maximum_cycle_seconds"])
    deadline = time.monotonic() + session_budget
    with ExitStack() as handles:
        session = None
        funded = False

        def admission():
            nonlocal session
            if session is None:
                session = handles.enter_context(tiers.capacity_session(diagnostic_root=state_root / "diagnostics"))
            return session

        while True:
            result = run(policy, state_root=state_root, admitted_session=admission)
            if result and result.get('state') == 'verified' and 'benchmark_report_saved_bytes' in result:
                # The benchmark transaction already released the physical writer.
                # Keep only the warm codec while the exact install is still unfunded.
                target = result.get('prepared_required_free_bytes') or result.get('D_source_target_bytes')
                if type(target) is int and target > shutil.disk_usage(tiers.AUTHORITY).free:
                    if not funded:
                        deadline = time.monotonic() + session_budget
                        funded = True
                    if session is not None and time.monotonic() < deadline:
                        continue
            if result and result["state"] == "verified" and result.get("prepared_relief_turn"):
                # The original exact E-first owner can release more than one
                # codec wave. Give it a real turn after closing all D leases.
                if state_root == STATE:
                    wake_consumer("stockagent-prepared-stream-install.service")
                return result
            if not funded and session is not None and result is not None and result["state"] == "verified":
                # Waiting for the first HDD lease must not consume the
                # proven bridge's reuse window. Start that window once.
                deadline = time.monotonic() + session_budget
                funded = True
            if (session is None or result is None or result["state"] not in {"verified", "waiting_owner", "stable_skipped"}
                    or result.get("blocker") == "prepared_writer"
                    or time.monotonic() >= deadline):
                return result
            # run() has released the tier, version, catalog, replication and
            # publication leases. Give the original E owner a turn while the
            # idle native process retains no source handle or disk lease.
            enrolled = placement.load_policy()
            if not enrolled or enrolled.get("cold_residency") != "D":
                return result
            status = Path(enrolled["state_root"]) / "workspace-headroom.json"
            wave = min(policy["maximum_cycle_bytes"], D_RESERVE_BYTES // 4)
            until = min(deadline, time.monotonic() + 40)
            old = None
            while time.monotonic() < until:
                try:
                    q = placement.regular_document(status)
                except (OSError, ValueError, SnapshotError):
                    return result  # A new timer turn will independently requalify the queue.
                completed = q.get("completed_objects")
                if old is not None and completed != old:
                    break
                old = completed
                if not return_can_take_turn(q, result.get("requested_at_epoch"),
                                            shutil.disk_usage(tiers.AUTHORITY).free, wave, time.time()):
                    break
                time.sleep(min(2, max(0, until - time.monotonic())))
            if time.monotonic() >= deadline:
                return result
