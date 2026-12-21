#!/usr/bin/env python3
"""Refresh the local private Drive retrieval pointer from the original spool."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import run_drive_migration_spool as owner
from stockagent.data_sync import drive_daily_index as daily
from stockagent.data_sync.desync_snapshots import SnapshotError

ROOT = owner.STATE/'daily-index'
DIRECT = owner.STATE/'direct-packs'
INTERVAL = 6 * 3600
UPSTREAM = {'caught_up', 'waiting_turn', 'waiting_retry', 'waiting_drive', 'waiting_evidence',
            'uploading', 'transferring', 'waiting_capacity'}


def authorized(drive):
    active = owner.spool.document(owner.STATE/'oauth-dedicated/active.json', maximum=16384)
    daily.check_destination(drive, active)
    policy = owner.history_policy()
    mode = owner.local_migration_window.policy()
    daily.require(policy.get('direct_verified_packs') is True
                  and mode['mode'] in ('continuous', 'incremental_only')
                  and not mode.get('drive_return_only')
                  and mode.get('request_sha256') == policy['request_sha256']
                  and not owner.drive_oauth_cutover.handoff_wait(owner.STATE))
    return policy['request_sha256']


def refresh():
    path = ROOT/'status.json'
    now = time.time()
    status = owner.spool.document(path) if path.exists() else {}
    record = {key: status.get(key, 0) for key in (
        'last_success_at_epoch', 'eligible', 'verified', 'pending', 'retained', 'excluded',
        'verified_bytes', 'verified_objects', 'verified_history', 'pending_history',
        'cloud_payloads', 'cloud_payload_bytes', 'cloud_indexes', 'provider_checked_at_epoch')}
    record.update(contract=daily.CONTRACT + '.status', stage='checking', observed_at_epoch=now,
                  next_check_at_epoch=now + INTERVAL, remote_readback=False, new_objects=0,
                  reused_objects=0, upstream_stage='unknown', excluded_subsets=len(daily.EXCLUDED))
    daily.write_private(path, record)
    failure = 'waiting_private_destination'
    try:
        drive = owner.transport()
        request = authorized(drive)
        failure = 'waiting_evidence'
        upstream = owner.spool.document(DIRECT/'status.json')
        phase = upstream.get('stage')
        if phase in UPSTREAM:
            record['upstream_stage'] = phase
        daily.require(upstream.get('drive_generation') == drive.generation)
        if upstream.get('next_retry_at_epoch', 0) > now:
            record.update(stage='waiting_transfer')
        else:
            # The metadata-only service runs with the native spool and its credentials read-only.
            owner._check_d_primary_mount(owner.COLD)
            failure = 'retry'
            def recheck():
                daily.require(authorized(drive) == request)

            result = daily.reconcile(owner.COLD, DIRECT, owner.CATALOG, ROOT, drive, recheck=recheck,
                                     retired_reference_evidence=True)
            record.update(result)
            if result['stage'] == 'caught_up':
                record['last_success_at_epoch'] = time.time()
                daily.write_private(ROOT/'enrolled.json', {
                    'contract': daily.CONTRACT + '.enrolled', 'request_sha256': request,
                    'destination_sha256': daily.ROOT_SHA256,
                    'generation': result['generation'], 'observed_at_epoch': time.time()})
    except (OSError, SnapshotError, TypeError, ValueError, KeyError, AttributeError) as error:
        # Provider messages can contain paths and account details. Never export them.
        record.update(stage=failure, reason=type(error).__name__)
    record['observed_at_epoch'] = time.time()
    record['next_check_at_epoch'] = record['observed_at_epoch'] + INTERVAL
    daily.write_private(path, record)
    print('Drive daily index', record['stage'], record['verified'], record['verified_objects'])


def reconcile_historical_reference_evidence(*, publish):
    """Single narrow initial readback/test; the native daily run reuses its one listing."""
    from stockagent.data_sync import reference_archive_evidence as retired

    drive = owner.transport()
    request = authorized(drive)
    owner._check_d_primary_mount(owner.COLD)
    pointer = ROOT / "current.json"
    source = owner.spool.document(owner.CATALOG)
    public = {r["dataset"] for r in source["datasets"] if r.get("publish") is True}
    old = daily.previous(pointer)
    listing = daily.cloud_metadata(drive)
    approved, objects, report = retired.collect(owner.COLD, DIRECT, drive, listing, public, old)
    daily.require(authorized(drive) == request and daily.previous(pointer) == old
                  and owner.spool.document(owner.CATALOG) == source
                  and not (approved.keys() & old["heads"].values()))
    fresh = {**old, "versions": {**old["versions"], **approved},
             "objects": sorted(set(old["objects"]) | objects.keys())}
    if publish:
        if fresh != old:
            daily.write_private(pointer, {**fresh, "sha256": owner.spool.identity(fresh)})
        retired.receipt(ROOT, report, fresh)
    print("Historical reference evidence", len(approved), sum(v.get("members", 0) for v in report.values()),
          "published" if publish else "preview", "no payload readback")
    return 0 if approved else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--status-retired-evidence", action="store_true")
    modes.add_argument("--preview-retired-evidence", action="store_true")
    modes.add_argument("--verify-retired-evidence", action="store_true")
    options = parser.parse_args()
    if options.status_retired_evidence:
        import json
        from stockagent.data_sync.reference_archive_evidence import checked_public
        try:
            print(json.dumps(checked_public(ROOT), sort_keys=True))
        except (OSError, SnapshotError, ValueError, KeyError, TypeError, AttributeError):
            print(json.dumps({"state": "unavailable"}))
            return 1
        return 0
    ROOT.mkdir(mode=0o700, exist_ok=True)
    info = ROOT.lstat()
    daily.require(ROOT.resolve(strict=True) == ROOT and info.st_uid == os.geteuid()
                  and not info.st_mode & 0o077)
    try:
        with owner._try_publication_lock(ROOT/'writer.lock'):
            if options.preview_retired_evidence or options.verify_retired_evidence:
                return reconcile_historical_reference_evidence(publish=options.verify_retired_evidence)
            refresh()
            return 0
    except owner.PackedPublicationBusy:
        return


if __name__ == '__main__':
    raise SystemExit(main())
