#!/usr/bin/env python3
"""Classify the canonical backup catalog without scanning or moving D data."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import hashlib
import re
import sqlite3
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.data_sync.d_backup_inventory import CLASSIFIER_REVISION, CONTRACT, classify
from stockagent.data_sync.desync_snapshots import atomic_write_bytes
from stockagent.service_layout import service_path


def repack_publication_identity(workspace: Path):
    """Cheap E-only invalidation hint from closed publication identities.

    History/heartbeat edits to a receipt do not mean another head was published.
    This token requests a real census; it proves no layout or object presence.
    """
    root = workspace/'migration/source-local-exact-repack'
    try:
        if not root.exists():
            return hashlib.sha256(b'[]').hexdigest()
        if root.is_symlink() or root.resolve(strict=True) != root:
            return None
        names, count = [], 0
        with os.scandir(root) as directories:
            for directory in directories:
                count += 1
                if count > 16384 or directory.is_symlink():
                    return None
                if not directory.is_dir(follow_symlinks=False):
                    continue
                with os.scandir(directory.path) as entries:
                    for entry in entries:
                        count += 1
                        if count > 16384 or entry.is_symlink():
                            return None
                        if re.fullmatch(r'[a-f0-9]{64}\.json', entry.name):
                            if not entry.is_file(follow_symlinks=False):
                                return None
                            names.append([directory.name, entry.name])
        return hashlib.sha256(json.dumps(sorted(names),separators=(',',':')).encode()).hexdigest()
    except OSError:
        return None


def priority_wait(error):
    from stockagent.data_sync.desync_snapshots import SnapshotError
    return isinstance(error,SnapshotError) and str(error)=='Taiwan day-trade priority window; maintenance deferred'


def resume_time():
    from scripts.check_outside_tw_opening_resource_window import TAIPEI
    local=datetime.now(TAIPEI)
    return local.replace(hour=13,minute=30,second=0,microsecond=0).astimezone(timezone.utc).isoformat()


def attach_complete_budget(output, prior):
    """Reuse the last completed capacity receipt while holding only the local projection lock."""
    from stockagent.data_sync.archive_footprint import previous_complete_model, public_footprint
    model = prior.get('encoded_footprint') or {}
    if not model.get('incomplete_datasets') or model.get('previous_complete'):
        return
    if public_footprint(model, observed_at=prior.get('layout_observed_at_utc'),
                        incomplete=prior.get('incomplete_datasets')) is None:
        return
    try:
        older = previous_complete_model(model, read_small(output.with_name('last_complete_archive_footprint.json')))
    except (OSError, ValueError):
        return
    if older is not None:
        model['previous_complete'] = older
        write_private(output, prior)


def _exclusive_publications():
    """An active writer is only a reason to defer. No admission or release follows."""
    owners = set()
    with Path('/proc/locks').open() as locks:
        for line in locks:
            fields = line.split()
            # DrvFS maps the publication owner's flock into a POSIX lock.
            # Never count blocked waiters, shared readers, or partial ranges.
            if (len(fields) != 8 or fields[1] not in ('FLOCK','POSIX')
                    or fields[2:4] != ['ADVISORY','WRITE'] or fields[6:] != ['0','EOF']):
                continue
            major, minor, inode = fields[5].split(':')
            owners.add((os.makedev(int(major, 16), int(minor, 16)), int(inode)))
    return owners


def _same_partial_wait(prior, cold, *, now, validator, publications, guard):
    """Retry just the missing lock set before repeating a whole D census.

    Missing, changing, malformed or partly unlocked rows always fall back to
    normal collection. A wait neither renews the partial census nor advances
    any presence or recovery proof. Keep the original full-census deadline.
    """
    from stockagent.data_sync import d_pack_layout_inventory as layout
    from stockagent.data_sync.desync_snapshots import validate_slug
    import stat
    missing = prior.get('incomplete_datasets')
    rows = prior.get('dataset_inventory')
    count = prior.get('dataset_count')
    # Empty namespaces count as admitted datasets without a manifest row.
    if (type(missing) is not int or missing <= 0 or not isinstance(rows, list)
            or type(count) is not int or not missing <= len(rows) <= count <= layout.MAX_DATASETS
            or publications is None or prior.get('source_publication_identity') != publications
            or prior.get('classifier_identity_sha256') != validator):
        return False
    clean = layout.public_status(prior, now=now)
    if not clean or not 300 <= now - datetime.fromisoformat(clean['observed_at_utc']).timestamp() < 6*3600:
        return False
    targets = set()
    for row in rows:
        if not isinstance(row, dict):
            return False
        if row.get('current_layout') != 'unobserved':
            continue
        name, authority = row.get('dataset'), row.get('authority')
        if (row.get('remaining_reason') != 'observation_busy' or authority not in ('public','private')
                or not isinstance(name, str) or not re.fullmatch('[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}', name)
                or validate_slug(name, 'inventory dataset') != name):
            return False
        root = cold if authority == 'public' else cold/'.local-state/private-history'
        targets.add(root/'.local-state/locks'/f'publish-{name}.lock')
    if len(targets) != missing:
        return False
    def identity(path):
        try:
            value = path.lstat()
            if not stat.S_ISREG(value.st_mode) or value.st_nlink != 1 or path.resolve(strict=True) != path:
                return None
            return value.st_dev, value.st_ino
        except (OSError, ValueError, RuntimeError):
            return None

    before = {}
    for index, path in enumerate(targets):
        if index % 16 == 0:
            guard()
        before[path] = identity(path)
    if None in before.values() or len(set(before.values())) != missing:
        return False
    try:
        if not set(before.values()).issubset(_exclusive_publications()):
            return False
    except (OSError, ValueError, RuntimeError, OverflowError, IndexError):
        return False
    for index, (path, expected) in enumerate(before.items()):
        if index % 16 == 0:
            guard()
        if identity(path) != expected:
            return False
    return True


def observe_layout(output, *, cold=Path('/srv/stockagent-packed'),
                   workspace=Path('/srv/stockagent-workspace'), force=False,
                   now=None, guard=lambda:None, authority_wait_seconds=60):
    """Cache a bounded metadata-only classification under the same observer."""
    from stockagent.data_sync import d_pack_layout_inventory as layout, workspace_volume, packed_snapshots
    from stockagent.data_sync.archive_footprint import EncodedFootprint, previous_complete_model, record_complete_census
    now=time.time() if now is None else now
    classifier_identity = layout._cache_validator_identity()
    publications = repack_publication_identity(workspace)
    if output.exists() and not force:
        if output.is_symlink():
            raise ValueError('redirected_layout_projection')
        try:
            prior=read_small(output)
        except (OSError,ValueError):
            prior={}  # A disposable damaged cache is rebuilt from the owners.
        clean=layout.public_status(prior,now=now)
        # A partial census is not a six-hour completed inventory. Retry it
        # through this same bounded owner after busy datasets have a turn.
        partial = type(prior.get('incomplete_datasets')) is int and prior['incomplete_datasets'] > 0
        cache_seconds = 300 if partial else 6*3600
        age = (now-datetime.fromisoformat(clean['observed_at_utc']).timestamp()) if clean else None
        publication_changed = (publications is None
                               or prior.get('source_publication_identity') != publications)
        needs_complete_budget = (partial and not (prior.get('encoded_footprint') or {}).get('previous_complete')
                                 and output.with_name('last_complete_archive_footprint.json').is_file())
        if (clean is not None and not needs_complete_budget and prior.get('classifier_identity_sha256') == classifier_identity
                and age < cache_seconds and not (publication_changed and age >= 300)):
            return 'current'
    output.parent.mkdir(parents=True,exist_ok=True)
    fd=os.open(output.with_suffix('.lock'),os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC,0o600)
    with os.fdopen(fd,'a+') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return 'already_running'
        progress_path=output.with_name(output.stem+'_progress.json')
        started=utc()
        last=0.0
        phase='metadata'
        last_counts={}
        turn_root=workspace/'migration/source-local-exact-repack'
        progress_lock = threading.Lock()
        retirement_wait = threading.Lock()
        retirement_deadline = None
        def admission_guard():
            nonlocal retirement_deadline
            if turn_root.is_dir():
                # Stop new dataset readers at the fair-turn boundary. An
                # already-admitted finite read must release its owners before
                # waiting; progress never throws away completed observations.
                from stockagent.data_sync import retirement_turn
                try:
                    with retirement_turn.turn(turn_root,retirement=False):
                        return
                except packed_snapshots.PackedPublicationBusy:
                    if force or authority_wait_seconds != 60 or not last_counts.get('completed_items'):
                        raise
                # Already classified namespaces are expensive to start over.
                # Share one bounded retirement wait across the observer, while
                # holding neither the D global lock nor a dataset lock. Each
                # reader must still obtain its own normal admission afterwards.
                with retirement_wait:
                    guard()
                    if retirement_deadline is None:
                        retirement_deadline = time.monotonic() + retirement_turn.WRITER_WAIT_SECONDS
                    with retirement_turn.wait_for_writer(turn_root,
                            waiting=lambda: progress({'waiting_owner': True, 'retirement': True}),
                            timeout_seconds=max(0, retirement_deadline - time.monotonic())):
                        pass
        def progress(row,*,force=False):
            if phase!='completed':
                guard()
            with progress_lock:
                publish(row, force)
        def publish(row, force):
            nonlocal last,last_counts
            if not row.get('retirement'):
                last_counts={'completed_items':row.get('datasets_completed',row.get('objects_completed')),
                    'total_items':row.get('datasets_total',row.get('objects_total')),
                    'metadata_cache_hits':row.get('metadata_cache_hits',last_counts.get('metadata_cache_hits'))}
            current=time.monotonic()
            if not force and current-last<5:
                return
            last=current
            write_private(progress_path,{'contract':layout.CONTRACT+'.progress',
                'state':'waiting_owner' if row.get('waiting_owner') else phase,
                **({'waiting_on':'retirement_turn'} if row.get('retirement') else {}),
                'phase':phase,'started_at_utc':started,'observed_at_utc':utc(),**last_counts})
        try:
            guard();workspace_volume.check()
            # Older completed receipts have no byte model. Bootstrap a
            # separately dated estimate from the already checked SSD metadata
            # even when the original D inventory subsequently waits on a lock.
            try:
                prior = read_small(output)
            except (OSError, ValueError):
                prior = {}
            attach_complete_budget(output, prior)
            if not force and _same_partial_wait(prior, cold, now=now, validator=classifier_identity,
                                                publications=publications, guard=guard):
                progress({'waiting_owner': True}, force=True)
                return 'waiting_owner'
            projection_path = output.with_name('cached_archive_footprint.json')
            previous_model = layout.public_status(prior, now=now)
            needs_model = previous_model and (not previous_model['encoded_footprint'] or previous_model['stale'])
            if (needs_model and prior.get('dataset_inventory')
                    and (not projection_path.exists() or now-projection_path.stat().st_mtime >= 1800)):
                try:
                    projected = layout.cached_encoded_footprint(prior, workspace/'verify/d-pack-layout-metadata-v1',
                                                                cold, now=now)
                    if projected:
                        write_private(projection_path, projected)
                except (ValueError, OSError, KeyError, TypeError, packed_snapshots.SnapshotError):
                    pass  # Keep the actual authority inventory independent of this projection.
            progress({},force=True)
            footprint = EncodedFootprint()
            observed=layout.collect(cold,workspace,workers=4,progress=progress,guard=guard,
                cache_root=workspace/'verify/d-pack-layout-metadata-v1',
                authority_wait_seconds=authority_wait_seconds, authority_retry_passes=2,
                admission_guard=admission_guard,observe_namespace=footprint.observe_namespace)
            phase='presence'
            progress({'objects_completed':0,'objects_total':len(observed['objects'])},force=True)
            measured=layout.object_presence(cold,observed['objects'],workers=4,progress=progress,guard=guard)
            measured['dataset_inventory'] = layout.dataset_inventory(observed, measured)
            measured['encoded_footprint'] = footprint.summary(observed_at=observed['observed_at_utc'],
                incomplete=len(observed['errors']))
            try:
                model = measured['encoded_footprint']
                model['since_last_complete_census'] = record_complete_census(
                    output.with_name('encoded_footprint_history.sqlite3'), footprint, model)
            except (OSError, ValueError, sqlite3.Error) as error:
                measured['encoded_footprint']['history_error'] = type(error).__name__
            model = measured['encoded_footprint']
            complete_path = output.with_name('last_complete_archive_footprint.json')
            if not model['incomplete_datasets']:
                write_private(complete_path, model)
            else:
                prior_model = prior.get('encoded_footprint') or {}
                baseline = previous_complete_model(model, prior_model) or previous_complete_model(
                    model, prior_model.get('previous_complete'))
                if baseline is None:
                    try:
                        baseline = previous_complete_model(model, read_small(complete_path))
                    except (OSError, ValueError):
                        pass
                if baseline is not None:
                    model['previous_complete'] = baseline
            for dataset in measured['dataset_inventory']:
                dataset.update(footprint.namespaces.get((dataset['authority'], dataset['dataset']), {}))
            measured['classifier_identity_sha256'] = classifier_identity
            measured.pop('objects',None)
            measured.update(dataset_count=observed['dataset_count'],incomplete_datasets=len(observed['errors']),
                            layout_observed_at_utc=observed['observed_at_utc'])
            # A publication that races this non-atomic census must not acquire
            # six hours of cache validity from a later token.
            measured['source_publication_identity'] = (publications if publications is not None
                and repack_publication_identity(workspace) == publications else None)
            write_private(output,measured)
            phase='completed'
            progress({'objects_completed':len(observed['objects']),'objects_total':len(observed['objects'])},force=True)
            return 'completed'
        except Exception as error:
            write_private(progress_path,{'contract':layout.CONTRACT+'.progress',
                'state':'waiting_priority' if priority_wait(error) else
                        'waiting_owner' if isinstance(error,packed_snapshots.PackedPublicationBusy) else 'failed',
                'phase':phase,'observed_at_utc':utc(),'started_at_utc':started,**last_counts,
                'work_not_before_utc':resume_time() if priority_wait(error) else None,
                'error_type':type(error).__name__})
            raise


def utc():
    return datetime.now(timezone.utc).isoformat()


def read_small(path):
    if path.is_symlink():
        raise ValueError("redirected_metadata")
    with path.open("rb") as stream:
        raw = stream.read(8 * 1024 * 1024 + 1)
    if len(raw) > 8 * 1024 * 1024:
        raise ValueError("metadata_too_large")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("metadata_not_object")
    return value


def write_private(path, value):
    atomic_write_bytes(path, json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode(), mode=0o600)


def observe(catalog, status, output, progress_path, *, force=False, guard=lambda:None):
    """One owner at a time; an unchanged identity reuses its bounded result."""
    output.parent.mkdir(parents=True, exist_ok=True)
    lock_path = output.with_suffix(".lock")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    with os.fdopen(fd, "a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return "already_running"
        before = read_small(status)
        identity = before.get("catalog_identity_sha256")
        expected_files, expected_bytes = before.get("available_file_count"), before.get("available_bytes")
        if type(expected_files) is not int or type(expected_bytes) is not int:
            raise ValueError("catalog_owner_counts_unknown")
        try:
            cached = read_small(output)
        except (OSError, ValueError):
            cached = {}
        if (not force and cached.get("contract") == CONTRACT and cached.get("classifier_revision") == CLASSIFIER_REVISION
                and cached.get("catalog_identity_sha256") == identity
                and cached.get("total_files") == expected_files and cached.get("total_bytes") == expected_bytes):
            write_private(progress_path, {"contract": CONTRACT, "state": "current", "observed_at_utc": utc(),
                "catalog_observed_at_utc": before.get("catalog_observed_at_utc")})
            return "current"
        started = time.monotonic()
        last = 0.0
        def progress(stream, size):
            nonlocal last
            guard()
            now = time.monotonic()
            if now - last < 5:
                return
            last = now
            processed = min(stream.tell(), max(0, size - 1))
            elapsed = now - started
            remaining = ((size - processed) * elapsed / processed) if processed > 0 and elapsed >= 3 else None
            eta = (datetime.now(timezone.utc) + timedelta(seconds=remaining)).isoformat() if remaining is not None else None
            write_private(progress_path, {"contract": CONTRACT, "state": "scanning", "observed_at_utc": utc(),
                "started_at_utc": (datetime.now(timezone.utc) - timedelta(seconds=elapsed)).isoformat(),
                "processed_bytes": processed, "total_bytes": size, "completion_at_utc": eta,
                "scope": "catalog_classification_only"})
        try:
            guard()
            value = classify(catalog, expected_identity=identity, expected_files=expected_files,
                             expected_bytes=expected_bytes, progress=progress)
            after = read_small(status)
            if after.get("catalog_identity_sha256") != identity:
                raise ValueError("catalog_owner_changed")
            value["catalog_observed_at_utc"] = after.get("catalog_observed_at_utc")
            value["duration_seconds"] = round(time.monotonic() - started, 3)
            write_private(output, value)
            write_private(progress_path, {"contract": CONTRACT, "state": "current", "observed_at_utc": utc(),
                "catalog_observed_at_utc": after.get("catalog_observed_at_utc")})
            return "completed"
        except Exception as exc:
            write_private(progress_path, {"contract": CONTRACT,
                "state": "waiting_priority" if priority_wait(exc) else "failed", "observed_at_utc": utc(),
                "work_not_before_utc":resume_time() if priority_wait(exc) else None,
                "error_code": type(exc).__name__, "scope": "catalog_classification_only"})
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    output = service_path("data_monitor/d_backup_inventory.json", root=ROOT)
    from scripts.run_bounded_storage_maintenance import TradingPriorityGuard, GUARD_ENV
    previous=os.environ.get(GUARD_ENV)
    os.environ[GUARD_ENV]='1'
    try:
        guard=TradingPriorityGuard().check
        try:
            from scripts.report_local_storage_capacity import refresh_daily_indicators
            guard()
            refresh_daily_indicators(ROOT, output.with_name('source_daily_capacity.json'), now=datetime.now(timezone.utc))
        except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error) as error:
            print(json.dumps({'source_daily_capacity':'deferred', 'error_type':type(error).__name__}))
        try:
            state = observe(Path("/var/lib/stockagent/backup-stream/catalog.json"),
                Path("/var/lib/stockagent/backup-stream/status.json"), output,
                output.with_name("d_backup_inventory_progress.json"),force=args.force,guard=guard)
        except Exception as error:
            if not priority_wait(error):
                raise
            print(json.dumps({'state':'waiting_priority','observed_at_utc':utc()}))
            return
        try:
            layout_state=observe_layout(output.with_name('d_pack_layout.json'),force=args.force,
                                        guard=guard)
        except (OSError,ValueError,RuntimeError) as error:
            # Keep the last measured generation; a busy or protected scan
            # cannot become an empty inventory or a failure of the old catalog.
            layout_state='deferred_'+type(error).__name__
    finally:
        if previous is None:
            os.environ.pop(GUARD_ENV,None)
        else:
            os.environ[GUARD_ENV]=previous
    print(json.dumps({"state": state, "layout_state":layout_state,"observed_at_utc": utc()}))


if __name__ == "__main__":
    main()
