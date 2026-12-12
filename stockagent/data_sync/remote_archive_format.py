"""Select new dataset packages for lab203 without changing local retention.

The existing senders, ledgers and receiver remain authoritative. Selection is
metadata only; it does not prove delivery, NAS readback or permission to remove
an existing remote archive. Historical catalogs and source objects stay intact.
"""
from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes

CONTRACT = 'stockagent.lab203_archive_format_policy.v1'
ROOT = Path(__file__).resolve().parents[2]
POLICY = ROOT/'configs/data_sync/lab203_archive_format.json'
AUTHORITY = Path('/srv/stockagent-packed')


def validate_policy(value):
    expected = {'contract': CONTRACT, 'enabled': True, 'receiver': 'lab203',
        'new_deliveries': 'verified_source_dataset_packages_only',
        'legacy_remote_archives': 'retain_until_complete_migration_and_paired_NAS_acceptance',
        'delete_legacy_remote_archives': False, 'penguin_local_retirement': 'unchanged',
        'existing_deliveries': 'retain_original_identity_and_receipts', 'control_and_SQL_backups': 'unchanged'}
    if not isinstance(value, dict) or any(type(value.get(k)) is not type(v) or value[k] != v
                                          for k, v in expected.items()):
        raise SnapshotError('remote archive format policy scope differs')
    return value


def policy_identity(value):
    return hashlib.sha256(json.dumps(validate_policy(value),sort_keys=True,separators=(',', ':')).encode()).hexdigest()


def for_root(cold):
    """Other authorities/isolated tests do not inherit host-private settings."""
    if Path(cold).absolute() not in {AUTHORITY, AUTHORITY/'.local-state/private-history'}:
        return None
    value=json.loads(read_stable_bytes(POLICY,maximum=64*1024))
    return None if isinstance(value,dict) and value.get('enabled') is False else validate_policy(value)


def eligible(cold, manifest, *, layout_check=None):
    """Use the same confirmed new-encoding definition as the layout census."""
    from stockagent.data_sync import d_pack_layout_inventory, workspace_volume
    if layout_check is not None:
        return layout_check(Path(cold), manifest)
    if manifest.get('archive', {}).get('new_pack_layout') != 'source-dataset-v1':
        return False
    workspace = Path(workspace_volume.configuration()['mount_point'])
    return d_pack_layout_inventory._direct_layout(Path(cold), workspace, manifest['dataset'], manifest)


def summary(policy, *, eligible_releases, legacy_releases):
    return {'contract': CONTRACT, 'policy_identity_sha256':policy_identity(policy),
        'eligible_new_format_releases':eligible_releases, 'legacy_releases_not_rescheduled':legacy_releases,
        'new_format_only':True, 'legacy_remote_deletion_enabled':False,
        'penguin_local_retirement_changed':False, 'receiver_policy_adopted':False,
        'all_remote_migration_complete':False, 'NAS_accepted':False}


def adoption(config,policy):
    """A policy adoption is separate from data delivery or NAS acceptance."""
    expected=policy_identity(policy)
    try:
        if any(not isinstance(config.get(k),str) or not config[k] for k in
               ('receipt_root','producer_device_id','receiver_device_id','repository_id')):
            return {'receiver_policy_adopted':False}
        path=Path(config['receipt_root'])/('lab203-archive-format-adoption-'+expected+'.json')
        value=json.loads(read_stable_bytes(path,maximum=64*1024))
        if (value.get('contract')!='stockagent.lab203_archive_format_adoption.v1'
                or value.get('identity_sha256')!=_identity(value) or value.get('state')!='adopted'
                or value.get('policy_identity_sha256')!=expected
                or value.get('legacy_remote_deletion_enabled') is not False
                or value.get('penguin_local_retirement_changed') is not False
                or any(value.get(k)!=config.get(k) for k in ('producer_device_id','receiver_device_id','repository_id'))):
            return {'receiver_policy_adopted':False}
        stamp=datetime.fromisoformat(value['observed_at_utc'])
        if stamp.tzinfo is None or stamp.timestamp()>datetime.now(timezone.utc).timestamp()+120:
            return {'receiver_policy_adopted':False}
        return {'receiver_policy_adopted':True,'receiver_policy_observed_at_utc':stamp.isoformat(),
                'receiver_policy_receipt_identity':value['identity_sha256']}
    except (OSError,ValueError,KeyError,TypeError,SnapshotError):
        return {'receiver_policy_adopted':False}


def select_metadata(cold, metadata, rows, head_bindings, policy, *, layout_check=None, eligible_names=None):
    """Exclude old references before source-object stat/hash/copy work.

    ``metadata``/``rows`` are this capture's owned working maps, never the
    persisted source catalog or NAS index. Original files are untouched.
    """
    validate_policy(policy)
    selected = set(eligible_names) if eligible_names is not None else {
        relative for relative, manifest in metadata.items() if eligible(cold, manifest, layout_check=layout_check)}
    if not selected.issubset(metadata):
        raise SnapshotError('remote-format eligibility leaves its captured metadata')
    legacy = set(metadata)-selected
    for relative in legacy:
        rows.pop(relative,None)
    for relative, manifest_relative in head_bindings.items():
        if manifest_relative not in selected:
            rows.pop(relative,None)
    return selected, summary(policy,eligible_releases=len(selected),legacy_releases=len(legacy))


def filter_registered_objects(connection, rows, cold, state, *, policy=None, layout_check=None):
    """Project current registry membership without deleting historical rows.

    A cache is bound to the exact DuckLake snapshot, policy and validator. It
    selects transfer candidates only; the original copier rechecks each byte
    and its source generation. It never authorizes cleanup.
    """
    policy = policy if policy is not None else for_root(cold)
    if policy is None:
        return rows,None
    from stockagent.data_sync import packed_snapshots as packed, d_pack_layout_inventory
    epoch = connection.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]
    binding = {'policy':policy_identity(policy),'snapshot':epoch,'cold':str(cold),
        'validator':hashlib.sha256(Path(__file__).read_bytes()+Path(d_pack_layout_inventory.__file__).read_bytes()).hexdigest()}
    path = Path(state)/'remote-new-format-selection.json'
    cached = json.loads(read_stable_bytes(path,maximum=64*1024**2)) if path.exists() else {}
    if cached.get('binding') == binding and cached.get('identity_sha256') == _identity(cached):
        refs = {tuple(v) for v in cached['references']}
        report = cached['report']
    else:
        refs, accepted, legacy = set(),0,0
        # Only live retained releases participate. Historical source_metadata
        # remains append-only and must not resurrect already retired objects.
        records = connection.execute('SELECT DISTINCT m.relative,m.sha256,m.content_utf8 '
            'FROM lake.source_metadata m JOIN lake.dataset_releases r '
            'ON m.relative=r.manifest_relative AND m.sha256=r.manifest_sha256 WHERE r.available').fetchall()
        for relative, digest, raw in records:
            if hashlib.sha256(raw.encode()).hexdigest()!=digest:
                raise SnapshotError('registered remote-format manifest SHA differs')
            manifest=json.loads(raw)
            packed._validate_manifest(manifest)
            expected=f'manifests/{manifest["dataset"]}/{manifest["snapshot_id"]}.json'
            if relative!=expected:
                raise SnapshotError('registered remote-format manifest scope differs')
            if not eligible(cold,manifest,layout_check=layout_check):
                legacy+=1
                continue
            accepted+=1
            for item in [manifest['archive']['inventory'],*manifest['archive']['objects']]:
                refs.add((item['relpath'],item['sha256'],item['bytes']))
        report=summary(policy,eligible_releases=accepted,legacy_releases=legacy)
        cached={'binding':binding,'references':sorted(refs),'report':report}
        cached['identity_sha256']=_identity(cached)
        atomic_write_json(path,cached,durable=True)
    selected=[row for row in rows if tuple(row) in refs]
    return selected,{**report,'eligible_object_count':len(selected),
        'eligible_object_bytes':sum(row[2] for row in selected),'legacy_objects_not_rescheduled':len(rows)-len(selected)}


def _identity(value):
    return hashlib.sha256(json.dumps({k:v for k,v in value.items() if k!='identity_sha256'},
        sort_keys=True,separators=(',', ':')).encode()).hexdigest()


def hold_legacy_source_journal(path):
    """Park uncommitted Penguin control state, retaining every source/payload."""
    from downloader.artifact_io import atomic_write_bytes
    path=Path(path)
    if not path.exists():
        return {'state':'legacy_redelivery_not_rescheduled','payloads_deleted':False}
    raw=read_stable_bytes(path,maximum=16*1024**2)
    digest=hashlib.sha256(raw).hexdigest()
    directory=path.parent/'remote-format-held-source-waves'
    directory.mkdir(mode=0o700,exist_ok=True)
    if directory.resolve(strict=True)!=directory:
        raise SnapshotError('held remote-format journal namespace redirected')
    target=directory/(digest+'.json')
    if target.exists():
        if read_stable_bytes(target,maximum=16*1024**2)!=raw:
            raise SnapshotError('held remote-format control identity collision')
    else:
        atomic_write_bytes(target,raw,durable=True,mode=0o600)
    if read_stable_bytes(path,maximum=16*1024**2)!=raw:
        raise SnapshotError('legacy source-wave control changed before handoff')
    path.unlink()
    for folder in (directory,path.parent):
        fd=os.open(folder,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)
    return {'state':'legacy_source_wave_control_held','control_sha256':digest,'payloads_deleted':False}
