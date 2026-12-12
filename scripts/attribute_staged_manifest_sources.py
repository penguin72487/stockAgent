#!/usr/bin/env python3
"""Find staged CAS provenance in exact local and closed-transport manifests.

Runs within the original attribution owner. A source manifest is not a current
NAS readback, an independently reconstructed dataset, or deletion permission.
"""
from __future__ import annotations

import hashlib
import json
import base64
from pathlib import Path
import re
import time
from datetime import datetime

from scripts.verify_backup_delivery import CONTRACT as ENVELOPE, identity
from stockagent.data_sync import packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.packed_backup import signature

CONTRACT = 'stockagent.staged_manifest_source_attribution.v1'
MAX_METADATA = 32*1024**2
MAX_SOURCES = 20000
CODE_SHA = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
OBJECT_REF = re.compile(rb'objects/(?:blobs|packs|inventories)/[0-9a-f]{2}/([0-9a-f]{64})')
LOOKUP_CONTRACT = 'stockagent.staged_object_source_lookup.v1'
REPLY_CONTRACT = 'stockagent.lab203_staged_object_sources.v1'


def source_request(root: Path, objects: dict, known: set[str], primary: dict) -> dict:
    """Bind each source generation to its own immutable metadata query."""
    from scripts.attribute_staged_recovery_index import RECEIPT, RECEIPT_ID

    scope = {
        'primary_input_identity_sha256': primary['input_identity_sha256'],
        'objects': [{'sha256': sha, 'bytes': objects[sha]['bytes'], 'relative': objects[sha]['relative']}
                    for sha in sorted(objects.keys() - known)],
    }
    def read_request(path):
        try:
            value = json.loads(read_stable_bytes(path, maximum=2*1024**2))
        except FileNotFoundError:
            return None
        if (not isinstance(value, dict) or value.get('contract') != LOOKUP_CONTRACT
                or value.get('identity_sha256') != identity({k:v for k,v in value.items() if k != 'identity_sha256'})
                or value.get('deletion_authorized') is not False):
            raise SnapshotError('orphan lookup request identity differs')
        return value

    path = root/'orphan-source-lookup-request-v1.json'
    previous = read_request(path)
    if previous is not None:
        if all(previous.get(key) == value for key, value in scope.items()):
            return previous
        # Keep the originally issued path and identity available for receivers
        # pinned to it. A later local cohort must still be able to advance.
        path = root/f'orphan-source-lookup-request-v1-{identity(scope)}.json'
        current = read_request(path)
        if current is not None:
            if any(current.get(key) != value for key, value in scope.items()):
                raise SnapshotError('orphan lookup generation identity differs')
            return current
    anchor = json.loads(read_stable_bytes(RECEIPT, maximum=2*1024**2))
    if (anchor.get('identity_sha256') != RECEIPT_ID or anchor['identity_sha256'] != identity(
            {k:v for k,v in anchor.items() if k != 'identity_sha256'})):
        raise SnapshotError('orphan lookup pairing anchor differs')
    pairing = {k:anchor[k] for k in ('paired_producer_device_id','paired_receiver_device_id','repository_id')}
    request = {'contract':LOOKUP_CONTRACT, **scope, **pairing,
        'observed_at_epoch':time.time(),'source_data_requested':False,'deletion_authorized':False,
        'requested_evidence':'exact original manifest bytes and fixed repository/snapshot identity; report unresolved scope explicitly',
        'reply_contract':REPLY_CONTRACT}
    request['identity_sha256'] = identity(request)
    atomic_write_json(path, request, durable=True)
    return request


def peer_sources(request: dict, *, receipts=Path('/srv/stockagent-backup-receipts-lab203'),
                 observations=None, manifest_documents=None) -> tuple[dict,list]:
    """Accept source metadata only after pairing, exact query and all rows agree."""
    matches, errors = {}, []
    paths = sorted(receipts.glob('lab203-staged-object-sources-v1-*.json'))
    if len(paths) > 128:
        raise SnapshotError('orphan source reply scope exceeds its bound')
    expected = {row['sha256']:row for row in request['objects']}
    for path in paths:
        try:
            raw = read_stable_bytes(path, maximum=MAX_METADATA); value=json.loads(raw)
            if not isinstance(value,dict):
                raise SnapshotError('orphan source reply is not an object')
            digest=value.get('identity_sha256')
            if (path.name != 'lab203-staged-object-sources-v1-'+str(digest)+'.json'
                    or digest != identity({k:v for k,v in value.items() if k != 'identity_sha256'})
                    or value.get('contract') != REPLY_CONTRACT
                    or value.get('request_identity_sha256') != request['identity_sha256']
                    or any(value.get(k) != request[k] for k in ('paired_producer_device_id','paired_receiver_device_id','repository_id'))
                    or value.get('not_NAS_or_recovery_ACK') is not True or value.get('deletion_authorized') is not False):
                raise SnapshotError('orphan source reply pairing or identity differs')
            manifests={}
            for item in value.get('manifests',[]):
                body=base64.b64decode(item['raw_base64'],validate=True)
                manifest_sha=hashlib.sha256(body).hexdigest()
                if (len(body)>MAX_METADATA or manifest_sha != item['manifest_sha256']
                        or manifest_sha in manifests or not re.fullmatch('[0-9a-f]{64}',item.get('nas_snapshot_id',''))):
                    raise SnapshotError('orphan source reply manifest commitment differs')
                manifest=json.loads(body);p._validate_manifest(manifest)
                refs={(r['sha256'],r['bytes'],r['relpath']) for r in
                      [manifest['archive']['inventory'],*manifest['archive']['objects']]}
                manifests[manifest_sha]=(manifest,refs,item['nas_snapshot_id'])
            rows=value['source_records']
            if (not isinstance(rows,list) or len(rows)!=len(expected) or any(not isinstance(r,dict) for r in rows)
                    or {r.get('sha256') for r in rows} != expected.keys()):
                raise SnapshotError('orphan source reply member set differs')
            accepted={}
            for row in rows:
                sha=row['sha256']; original=expected[sha]
                if any(row.get(k)!=original[k] for k in ('sha256','bytes','relative')) or row.get('state') not in ('matched','unresolved'):
                    raise SnapshotError('orphan source reply member identity differs')
                if row['state']=='unresolved':
                    continue
                manifest_sha=row['manifest_sha256']; manifest,refs,snapshot=manifests[manifest_sha]
                if (sha,row['bytes'],row['relative']) not in refs:
                    raise SnapshotError('orphan source reply does not bind the exact object')
                accepted.setdefault(sha,[]).append({'dataset':manifest['dataset'],'snapshot_id':manifest['snapshot_id'],
                    'manifest_sha256':manifest_sha,'source_root':manifest['source']['snapshot_root_name'],
                    'source_fingerprint_sha256':manifest['source']['portable_fingerprint_sha256'],
                    'evidence_kind':'peer_fixed_manifest','peer_receipt_identity_sha256':digest,
                    'nas_snapshot_id':snapshot,'envelope_identity_sha256':None})
            for sha,sources in accepted.items():
                matches.setdefault(sha,[]).extend(sources)
            if manifest_documents is not None:
                accepted_manifests={row['manifest_sha256'] for rows in accepted.values() for row in rows}
                for item in value.get('manifests',[]):
                    if item['manifest_sha256'] in accepted_manifests:
                        manifest_documents[item['manifest_sha256']]={**item,'peer_receipt_identity_sha256':digest}
            if observations is not None:
                stamp=value.get('observed_at_utc')
                try:
                    epoch=datetime.fromisoformat(stamp.replace('Z','+00:00')).timestamp() if isinstance(stamp,str) else None
                except ValueError:
                    epoch=None
                observations.append({'identity_sha256':digest,'observed_at_epoch':epoch,
                    'matched_objects':len(accepted),'unresolved_objects':sum(row['state']=='unresolved' for row in rows),
                    'search_scope':value.get('search_scope'),'resume_cursor':value.get('resume_cursor'),
                    'current_NAS_readback':False,'deletion_authorized':False})
        except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
            errors.append({'source':path.name,'error':type(error).__name__})
    return matches,errors


def _closed_lineage(root: Path,objects: dict,known: set) -> dict:
    try:
        from scripts.staged_source_lineage import CONTRACT as lineage_contract
        value=json.loads(read_stable_bytes(root/'closed-owner-lineage-v1.json',maximum=MAX_METADATA))
        if (value.get('contract')==lineage_contract+'.lineage'
                and value.get('identity_sha256')==identity({k:v for k,v in value.items() if k!='identity_sha256'})):
            result={}
            for sha,records in value['matches'].items():
                rows=[row for row in records if row.get('evidence_kind') in {
                    'closed_owner_history', 'closed_local_transaction'}]
                if (sha in objects and sha not in known and rows
                        and all(r.get('sha256')==sha and r.get('bytes')==objects[sha]['bytes']
                                and r.get('relative')==objects[sha]['relative'] for r in rows)):
                    result[sha]=rows
            return result
    except FileNotFoundError:
        pass
    return {}


def refresh(root: Path, objects: dict, primary: dict, *,
            cold=Path('/srv/stockagent-packed'), transport=Path('/srv/stockagent-backup-ingress-lab203'),
            progress=lambda _event: None,local_scan_interval_seconds=0,local_only=False) -> dict:
    if type(local_only) is not bool:
        raise SnapshotError('source lookup scope must be explicit')
    if type(local_scan_interval_seconds) is not int or not 0<=local_scan_interval_seconds<=3600:
        raise SnapshotError('source metadata scan interval is outside its bound')
    started=time.monotonic()
    from scripts.attribute_staged_recovery_index import _validate_primary
    known = _validate_primary(primary, objects, primary.get('deferred_batches', []))
    request = source_request(root, objects, known, primary)
    # Receive control evidence before the potentially slow HDD namespace scan.
    # A valid unresolved reply must not remain labelled "reply not received".
    peer_observations=[]
    peer,peer_errors=({}, []) if local_only else peer_sources(request,observations=peer_observations)
    latest=max(peer_observations,key=lambda row:row.get('observed_at_epoch') or 0,default={})
    reply_status={'contract':CONTRACT+'.peer-status','request_identity_sha256':request['identity_sha256'],
        'primary_input_identity_sha256':primary['input_identity_sha256'],
        'peer_replies_validated':len(peer_observations),'peer_latest_reply_epoch':latest.get('observed_at_epoch'),
        'peer_latest_unresolved_objects':latest.get('unresolved_objects'),
        'peer_manifest_matched_objects':len(peer),'errors':peer_errors,
        'peer_resume_cursor':latest.get('resume_cursor'),
        'state':'deferred_local_only' if local_only else 'matched' if peer else 'unresolved' if peer_observations else 'awaiting_reply',
        'lookup_scope':'local_only' if local_only else 'local_and_paired_receipts',
        'current_NAS_readback':False,'deletion_authorized':False,
        'observed_at_epoch':time.time(),'next_reply_check_epoch':time.time()+60}
    reply_status['identity_sha256']=identity(reply_status)
    atomic_write_json(root/'orphan-source-reply-status-v1.json',reply_status,durable=True)
    target = root/'orphan-manifest-sources-v1.json'
    cache_path = root/'orphan-manifest-source-cache-v1.json'
    for path in (cold, transport, target, cache_path):
        if path.is_symlink() or (path in (cold,transport) and path.resolve(strict=True) != path):
            raise SnapshotError('orphan manifest attribution authority is redirected')
    object_id = identity(sorted((sha,row['bytes'],row['E_signature']) for sha,row in objects.items()))
    lineage_matches=_closed_lineage(root,objects,known)
    try:
        previous=json.loads(read_stable_bytes(target,maximum=MAX_METADATA))
    except (OSError,ValueError,SnapshotError):
        previous={}
    if not isinstance(previous,dict):previous={}
    last_scan=previous.get('local_full_scan_epoch',previous.get('observed_at_epoch'))
    if (local_scan_interval_seconds and isinstance(previous,dict) and previous.get('contract')==CONTRACT
            and previous.get('identity_sha256')==identity({k:v for k,v in previous.items() if k!='identity_sha256'})
            and previous.get('implementation_sha256')==CODE_SHA and previous.get('objects_identity_sha256')==object_id
            and previous.get('lookup_scope', 'local_and_paired_receipts') == (
                'local_only' if local_only else 'local_and_paired_receipts')
            and previous.get('primary_input_identity_sha256')==primary['input_identity_sha256']
            and type(last_scan) in (int,float) and 0<=time.time()-last_scan<local_scan_interval_seconds
            and isinstance(previous.get('records'),list)
            and all(source.get('evidence_kind')=='peer_fixed_manifest' for row in previous['records'] for source in row['sources'])):
        # No local positive binding is reused. Only the earlier bounded search
        # scope/counts retain their old clock; peer bytes and closed owner
        # lineage are validated again now. An unresolved search is not absence.
        unresolved=objects.keys()-known-peer.keys()-lineage_matches.keys()
        result={**previous,'records':[{'sha256':sha,'bytes':objects[sha]['bytes'],
            'locally_inventory_referenced':sha in known,'sources':rows} for sha,rows in sorted(peer.items())],
            'manifest_mapped_objects':len(peer),'additional_source_mapped_objects':len(peer.keys()-known),
            'lineage_mapped_objects':len(lineage_matches),'lineage_mapped_bytes':sum(objects[sha]['bytes'] for sha in lineage_matches),
            'lineage_records':[{'sha256':sha,'sources':rows} for sha,rows in sorted(lineage_matches.items())],
            'source_unresolved_objects':len(unresolved),'source_unresolved_bytes':sum(objects[sha]['bytes'] for sha in unresolved),
            'peer_manifest_matched_objects':len(peer),'peer_replies_validated':len(peer_observations),
            'peer_latest_reply_epoch':latest.get('observed_at_epoch'),'peer_latest_unresolved_objects':latest.get('unresolved_objects'),
            'peer_search_observations':peer_observations,'next_reply_check_epoch':time.time()+60,
            'local_full_scan_epoch':last_scan,'next_local_scan_epoch':last_scan+local_scan_interval_seconds,
            'local_scan_reused':True,'observed_at_epoch':time.time(),
            'errors':previous.get('local_scan_errors',[])+peer_errors,
            'elapsed_seconds':round(time.monotonic()-started,3)}
        result.pop('identity_sha256',None);result['identity_sha256']=identity(result)
        atomic_write_json(target,result,durable=True)
        return result
    try:
        cache = json.loads(read_stable_bytes(cache_path, maximum=16*1024**2))
    except (OSError, ValueError, SnapshotError):
        cache = {}
    if not isinstance(cache,dict):
        cache={}
    old_env = cache.get('envelopes', {}) if cache.get('implementation_sha256') == CODE_SHA else {}
    old_sources = cache.get('sources', {}) if cache.get('implementation_sha256') == CODE_SHA else {}
    if not isinstance(old_env, dict) or not isinstance(old_sources, dict):
        raise SnapshotError('orphan manifest attribution cache is invalid')
    envelopes, sources, errors = {}, [], []
    # Enumerate only the existing cold manifest and closed batch namespaces.
    local_paths=set((cold/'manifests').glob('*/*.json'))
    local_paths.update((cold/'.local-state/private-history/manifests').glob('*/*.json'))
    # Only the fixed E metadata namespace, never recursive payload traversal.
    local_paths.update((root.parent/'stream-source-repack-v1').glob('*/*/manifests/*/*.json'))
    for path in sorted(local_paths):
        sources.append((path, None, None))
        if len(sources) > MAX_SOURCES:
            raise SnapshotError('orphan local manifest scope exceeds its bound')
    batches = sorted(transport.glob('batch-*'))
    if len(batches) > 8192:
        raise SnapshotError('orphan closed-envelope scope exceeds its bound')
    for batch in batches:
        if not re.fullmatch(r'batch-[0-9a-f]{64}', batch.name):
            continue
        path = batch/'backup-envelope.json'
        try:
            if batch.is_symlink() or batch.resolve(strict=True) != batch:
                raise SnapshotError('orphan closed batch is redirected')
            stamp = list(signature(path))
            ready = read_stable_bytes(batch/'READY', maximum=65)
            prior = old_env.get(batch.name, {})
            if prior.get('signature') == stamp and ready == (batch.name[6:]+'\n').encode():
                descriptors = prior['manifests']
            else:
                raw = read_stable_bytes(path, maximum=MAX_METADATA)
                env = json.loads(raw)
                if (not isinstance(env,dict) or env.get('contract') != ENVELOPE or env.get('identity_sha256') != batch.name[6:]
                        or identity({k:v for k,v in env.items() if k != 'identity_sha256'}) != env['identity_sha256']
                        or ready != (env['identity_sha256']+'\n').encode() or list(signature(path)) != stamp):
                    raise SnapshotError('orphan closed envelope identity differs')
                descriptors = []
                for row in env['files']:
                    relative = row.get('relative', '')
                    if relative.startswith(('cold/manifests/','cold/.local-state/private-history/manifests/')) and relative.endswith('.json'):
                        rel = p._safe_relative_path(relative, 'orphan source manifest')
                        expected_parts=6 if relative.startswith('cold/.local-state/private-history/') else 4
                        if len(rel.parts) != expected_parts or type(row.get('bytes')) is not int or not 0 < row['bytes'] <= MAX_METADATA:
                            raise SnapshotError('orphan source manifest descriptor differs')
                        p._validate_hash(row.get('sha256'), 'source manifest SHA')
                        descriptors.append({k:row[k] for k in ('relative','bytes','sha256')})
            if len(sources)+len(descriptors) > MAX_SOURCES:
                raise SnapshotError('orphan manifest source scope exceeds its bound')
            envelopes[batch.name] = {'signature':stamp, 'manifests':descriptors}
            sources.extend((batch/row['relative'], row, batch.name[6:]) for row in descriptors)
        except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
            errors.append({'source':batch.name,'error':type(error).__name__})
    cached, matches, checked, missing = {}, {}, 0, 0
    for path, descriptor, envelope in sources:
        key = str(path)
        try:
            if path.parent.is_symlink() or path.resolve(strict=True) != path:
                raise SnapshotError('orphan source manifest is redirected')
            stamp = list(signature(path)); prior = old_sources.get(key,{})
            if (prior.get('signature') == stamp and prior.get('objects_identity_sha256') == object_id
                    and prior.get('descriptor') == descriptor):
                records = prior['records']
            else:
                raw = read_stable_bytes(path, maximum=MAX_METADATA)
                if descriptor is not None and (len(raw) != descriptor['bytes']
                        or hashlib.sha256(raw).hexdigest() != descriptor['sha256']):
                    raise SnapshotError('orphan source manifest differs from closed envelope')
                if not (set(m.decode() for m in OBJECT_REF.findall(raw)) & objects.keys()):
                    records = []
                else:
                    manifest = json.loads(raw); p._validate_manifest(manifest)
                    if path.stem != manifest['snapshot_id'] or path.parent.name != manifest['dataset']:
                        raise SnapshotError('orphan manifest identity differs from path')
                    manifest_sha = hashlib.sha256(raw).hexdigest()
                    records = []
                    for item in [manifest['archive']['inventory'], *manifest['archive']['objects']]:
                        sha = item['sha256']
                        if sha in objects and objects[sha]['bytes'] == item['bytes'] and objects[sha]['relative'] == item['relpath']:
                            records.append({'sha256':sha, 'dataset':manifest['dataset'],
                                'snapshot_id':manifest['snapshot_id'], 'manifest_sha256':manifest_sha,
                                'source_root':manifest['source']['snapshot_root_name'],
                                'source_fingerprint_sha256':manifest['source']['portable_fingerprint_sha256']})
                if list(signature(path)) != stamp:
                    raise SnapshotError('orphan source manifest changed during attribution')
            cached[key] = {'signature':stamp,'objects_identity_sha256':object_id,'descriptor':descriptor,'records':records}
            for row in records:
                matches.setdefault(row['sha256'], []).append({k:v for k,v in row.items() if k != 'sha256'} |
                    {'evidence_kind':'closed_transport_manifest' if envelope else 'local_manifest',
                     'envelope_identity_sha256':envelope})
            checked += 1
        except FileNotFoundError:
            missing += 1
        except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
            errors.append({'source':hashlib.sha256(key.encode()).hexdigest(), 'error':type(error).__name__})
        if (checked+missing) % 128 == 0:
            progress({'manifests_checked':checked,'manifests_total':len(sources),'source_mapped_objects':len(matches)})
    local_errors=list(errors)
    errors.extend(peer_errors)
    for sha, rows in peer.items():
        matches.setdefault(sha,[]).extend(rows)
    records = [{'sha256':sha,'bytes':objects[sha]['bytes'], 'locally_inventory_referenced':sha in known,
                'sources':sorted(rows, key=lambda r:(r['manifest_sha256'],r['evidence_kind'],str(r['envelope_identity_sha256'])))}
               for sha, rows in sorted(matches.items())]
    additional = set(matches)-known
    unresolved=objects.keys()-known-matches.keys()-lineage_matches.keys()
    result = {'contract':CONTRACT, 'implementation_sha256':CODE_SHA,
        'lookup_scope':'local_only' if local_only else 'local_and_paired_receipts',
        'primary_input_identity_sha256':primary['input_identity_sha256'], 'objects_identity_sha256':object_id,
        'state':'metadata_sources_attributed','object_count':len(objects),'records':records,
        'source_lookup_request_identity_sha256':request['identity_sha256'],
        'source_lookup_requested_objects':len(request['objects']), 'peer_manifest_matched_objects':len(peer),
        'peer_replies_validated':len(peer_observations),'peer_latest_reply_epoch':latest.get('observed_at_epoch'),
        'peer_latest_unresolved_objects':latest.get('unresolved_objects'),'peer_search_observations':peer_observations,
        'next_reply_check_epoch':time.time()+60,
        'manifest_mapped_objects':len(matches),'additional_source_mapped_objects':len(additional),
        'lineage_mapped_objects':len(lineage_matches),
        'lineage_mapped_bytes':sum(objects[sha]['bytes'] for sha in lineage_matches),
        'lineage_records':[{'sha256':sha,'sources':rows} for sha,rows in sorted(lineage_matches.items())],
        'source_unresolved_objects':len(unresolved),
        'source_unresolved_bytes':sum(objects[sha]['bytes'] for sha in unresolved),
        'manifests_checked':checked,'manifests_total':len(sources),'source_files_not_local':missing,'errors':errors,
        'local_scan_errors':local_errors,
        'observed_at_epoch':time.time(),'elapsed_seconds':round(time.monotonic()-started,3),
        'local_full_scan_epoch':time.time(),'next_local_scan_epoch':time.time()+local_scan_interval_seconds,
        'local_scan_reused':False,
        'current_NAS_readback':False,'complete_dataset_reconstructed':False,'deletion_authorized':False}
    result['identity_sha256'] = identity(result)
    atomic_write_json(cache_path, {'implementation_sha256':CODE_SHA,'envelopes':envelopes,'sources':cached}, durable=True)
    atomic_write_json(target, result, durable=True)
    return result
