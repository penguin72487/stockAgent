"""Protect exact physical successors without publishing old values as latest.

Called under the existing packed publication owners. These are retained source
versions, not new observations or research performance claims.
"""
from __future__ import annotations

import hashlib
import json
import gzip
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from stockagent.data_sync import packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

CONTRACT = 'stockagent.historical_source_repack.v1'
RECEIPT_STATE = 'historical_D_version_committed_from_exact_E_source'


def compare(cold: Path, source, current, stage: Path, *, guard=lambda: None,
            progress=lambda _event: None) -> dict:
    """Compare complete inventories using bounded E metadata, never raw extraction.

    The caller holds the original shared global owner and dataset owner. Payload
    identity and portable metadata are reported separately; modes are not values.
    """
    stage.mkdir(mode=0o700, parents=True, exist_ok=True)
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('historical comparison stage is redirected')
    bindings = {'source_manifest_sha256': source.manifest_sha256,
                'current_manifest_sha256': current.manifest_sha256}
    report = stage/'historical-comparison.json'
    changes = stage/'historical-differences.jsonl.gz'
    for path in (report, changes, stage/'historical-compare.sqlite'):
        if path.is_symlink():
            raise SnapshotError('historical comparison member is redirected')
    if report.is_file():
        previous = json.loads(report.read_bytes())
        signature = [getattr(changes.stat(), key) for key in ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns')] if changes.is_file() else None
        if (previous.get('contract') == CONTRACT+'.comparison' and previous.get('bindings') == bindings
                and previous.get('differences_signature') == signature):
            return previous
    db = sqlite3.connect(stage/'historical-compare.sqlite')
    started = time.monotonic()
    counts = dict(unchanged=0, metadata_only=0, changed_payload=0, old_only=0, current_only=0,
                  source_members=0, current_members=0, old_only_files=0, old_only_bytes=0)
    top_levels = {}
    total = sum(m.manifest['source'].get(k, 0) for m in (source,current) for k in ('files','directories','symlinks'))
    def report_progress():
        progress({'stage':'comparing_historical_inventory', **counts,
                  'items_completed':counts['source_members']+counts['current_members'], 'items_total':total})
    def portable(row):
        return json.dumps({k:v for k,v in row.items() if k != 'storage'}, sort_keys=True, separators=(',',':'))
    def payload(row):
        return tuple(row.get(key) for key in ('kind','size','sha256','target'))
    try:
        db.execute('PRAGMA cache_size=-16384')
        db.execute('DROP TABLE IF EXISTS members')
        db.execute('CREATE TABLE members(path TEXT PRIMARY KEY, body TEXT NOT NULL, seen INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID')
        with closing(p._iter_inventory(cold, source.manifest)) as rows:
            for row in rows:
                db.execute('INSERT INTO members(path,body) VALUES(?,?)', (row['path'], portable(row)))
                counts['source_members'] += 1
                if counts['source_members'] % 4096 == 0:
                    guard(); report_progress()
        db.commit()
        # Most current paths cannot occur in the much smaller old version.
        # A bounded membership filter avoids millions of pointless SQL seeks;
        # positive matches still use the complete original metadata rows.
        old_paths = ({row[0] for row in db.execute('SELECT path FROM members')}
                     if counts['source_members'] <= 100000 and
                     (db.execute('SELECT coalesce(sum(length(CAST(path AS BLOB))),0) FROM members').fetchone()[0] <= 32*1024**2)
                     else None)
        with gzip.open(changes, 'wt', encoding='utf-8') as output:
            with closing(p._iter_inventory(cold, current.manifest)) as rows:
                for row in rows:
                    counts['current_members'] += 1
                    original = (None if old_paths is not None and row['path'] not in old_paths else
                                db.execute('SELECT body FROM members WHERE path=?', (row['path'],)).fetchone())
                    if original is None:
                        counts['current_only'] += 1
                    else:
                        db.execute('UPDATE members SET seen=1 WHERE path=?', (row['path'],))
                        before = json.loads(original[0])
                        category = ('unchanged' if original[0] == portable(row) else
                                    'metadata_only' if payload(before) == payload(row) else 'changed_payload')
                        counts[category] += 1
                        if category != 'unchanged':
                            output.write(json.dumps({'category':category,'path':row['path'],
                                'source':before,'current':json.loads(portable(row))}, ensure_ascii=False)+'\n')
                    if counts['current_members'] % 4096 == 0:
                        guard(); report_progress()
            for name, body in db.execute('SELECT path,body FROM members WHERE seen=0 ORDER BY path'):
                row = json.loads(body)
                counts['old_only'] += 1
                top = name.split('/')[0]; top_levels[top] = top_levels.get(top, 0)+1
                if row['kind'] == 'file':
                    counts['old_only_files'] += 1; counts['old_only_bytes'] += row['size']
                output.write(json.dumps({'category':'old_only','path':name,'source':row}, ensure_ascii=False)+'\n')
        with changes.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
            os.fsync(stream.fileno())
        result = {'contract':CONTRACT+'.comparison','bindings':bindings, **counts,
                  'old_only_top_levels':top_levels, 'preservation_policy':'retain_complete_source_version',
                  'differences_sha256':digest,
                  'differences_signature':[getattr(changes.stat(), k) for k in
                      ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns')],
                  'elapsed_seconds':round(time.monotonic()-started, 3),
                  'observed_at_epoch':time.time(), 'raw_extraction_tree_created':False,
                  'payload_values_verified_by_comparison':False}
        atomic_write_json(report, result, durable=True)
        return result
    finally:
        db.close()


def pin_path(state: Path, dataset: str, source_sha: str) -> Path:
    p.validate_slug(dataset, 'historical dataset')
    p._validate_hash(source_sha, 'historical source SHA')
    key = hashlib.sha256((dataset+'\0'+source_sha).encode()).hexdigest()
    return state/'research-pins'/key/'source-history.pin.json'


def protect(cold: Path, state: Path, resolved, source_sha: str, *, shared_readback=None) -> dict:
    from stockagent.data_sync.packed_retention import RESEARCH_PIN_CONTRACT, RESEARCH_PIN_MARKER
    state = state.absolute()
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    if state.is_symlink() or state.resolve(strict=True) != state:
        raise SnapshotError('historical protection state is redirected')
    marker = state/RESEARCH_PIN_MARKER
    marker_value = {'contract': RESEARCH_PIN_CONTRACT, 'schema_version': 1}
    parent = state/'research-pins'
    if marker.exists() or marker.is_symlink():
        if (marker.is_symlink() or not marker.is_file() or marker.stat().st_size > 4096
                or json.loads(marker.read_bytes()) != marker_value or not parent.is_dir()):
            raise SnapshotError('historical research protection marker differs')
    elif parent.exists() and any(parent.iterdir()):
        raise SnapshotError('historical research protection root lacks marker')
    parent.mkdir(mode=0o700, exist_ok=True)
    if parent.is_symlink() or parent.resolve(strict=True) != parent:
        raise SnapshotError('historical research protection root is redirected')
    if not marker.exists():
        atomic_write_json(marker, marker_value, durable=True)
    manifest = resolved.manifest
    if (manifest.get('metadata', {}).get('historical_repack_contract') != CONTRACT
            or manifest['metadata'].get('physical_repack_original_manifest_sha256') != source_sha):
        raise SnapshotError('historical protected successor binding differs')
    original_sha = manifest.get('metadata',{}).get('historical_source_manifest_sha256', source_sha)
    p._validate_hash(original_sha, 'original historical source SHA')
    target = pin_path(state, manifest['dataset'], original_sha)
    target.parent.mkdir(mode=0o700, exist_ok=True)
    if target.parent.is_symlink() or target.parent.resolve(strict=True) != target.parent:
        raise SnapshotError('historical research pin is redirected')
    if target.exists() or target.is_symlink():
        previous = p.resolve_packed_pin(cold, target, expected_dataset=manifest['dataset'])
        if previous.manifest_sha256 != resolved.manifest_sha256:
            # Only this owner's preservation pin may move to a fully verified
            # same-source physical successor. Independent research pins remain
            # untouched and will still prevent the original retirement owner.
            from stockagent.data_sync.historical_shared_repack import CONTRACT as shared_contract
            from stockagent.data_sync import stream_repack as stream
            if (manifest.get('metadata',{}).get('historical_shared_contract') != shared_contract
                    or previous.manifest_sha256 != source_sha
                    or previous.manifest['source'] != manifest['source']
                    or previous.manifest.get('metadata',{}).get('historical_repack_contract') != CONTRACT
                    or previous.manifest.get('metadata',{}).get('historical_source_manifest_sha256',
                        previous.manifest['metadata'].get('physical_repack_original_manifest_sha256')) != original_sha
                    or not isinstance(shared_readback,dict)
                    or shared_readback.get('contract') != shared_contract+'.readback'
                    or shared_readback.get('identity_sha256') != stream._identity(shared_readback)
                    or shared_readback.get('manifest_sha256') != resolved.manifest_sha256
                    or shared_readback.get('source') != manifest['source']):
                raise SnapshotError('historical research pin already binds another version')
            # Install and stream readback are checked by the original publisher
            # before calling us. Keep the exact prior pin and a durable CAS
            # intent so a crash before/after the atomic pin write is replayable.
            transition = target.parent/(source_sha+'-'+resolved.manifest_sha256+'.handoff.json')
            value = {'contract':CONTRACT+'.pin-handoff','source_manifest_sha256':original_sha,
                'old_manifest_sha256':source_sha,'new_manifest_sha256':resolved.manifest_sha256,
                'old_pin':json.loads(target.read_bytes()),'new_snapshot_id':manifest['snapshot_id'],
                'source':manifest['source']}
            if transition.exists():
                if transition.is_symlink() or json.loads(transition.read_bytes()) != value:
                    raise SnapshotError('historical pin handoff changed')
            else:
                atomic_write_json(transition,value,durable=True)
            p.write_packed_pin(target, resolved)
    else:
        p.write_packed_pin(target, resolved, exclusive=True)
    return {'contract': CONTRACT, 'snapshot_id': manifest['snapshot_id'],
            'manifest_sha256': resolved.manifest_sha256, 'source_manifest_sha256': original_sha,
            'pin_path': str(target), 'moving_head_updated': False}


def require_protection(cold: Path, state: Path, dataset: str, source_sha: str,
                       successor_sha: str, successor_id: str) -> None:
    from stockagent.data_sync.packed_retention import RESEARCH_PIN_CONTRACT, RESEARCH_PIN_MARKER
    marker = state/RESEARCH_PIN_MARKER
    successor = p.resolve_packed_snapshot_id(cold,dataset,successor_id,require_objects=False)
    original_sha = successor.manifest.get('metadata',{}).get('historical_source_manifest_sha256', source_sha)
    target = pin_path(state, dataset, original_sha)
    if (state.is_symlink() or state.resolve(strict=True) != state
            or marker.is_symlink() or not marker.is_file() or marker.stat().st_size > 4096
            or json.loads(marker.read_bytes()) != {'contract': RESEARCH_PIN_CONTRACT, 'schema_version': 1}
            or target.parent.is_symlink() or target.parent.resolve(strict=True) != target.parent
            or target.is_symlink()):
        raise SnapshotError('historical successor protection is unavailable')
    fixed = p.resolve_packed_pin(cold, target, expected_dataset=dataset)
    if (fixed.manifest_sha256 != successor_sha or fixed.manifest['snapshot_id'] != successor_id
            or fixed.manifest.get('metadata', {}).get('historical_repack_contract') != CONTRACT
            or source_sha not in {fixed.manifest['metadata'].get('physical_repack_original_manifest_sha256'),original_sha}):
        raise SnapshotError('historical successor protection binding differs')
