#!/usr/bin/env python3
"""Wait for one existing TEJ owner task; arm and audit one read-only capture.

This process never opens a vendor session, changes the task scheduler, or
submits Preview. It expires finite local intent rather than bypassing the
owner, capacity checks or original source scope.
"""
from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta
import hashlib
import json
from pathlib import Path
import re
import sys
import time
import uuid

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from downloader.artifact_io import atomic_write_json, sha256_file
from downloader.tej_capture_claims import find_capture_claim, verified_unsent_failure
from downloader.tej_history import DesktopBridge
from downloader.tej_startup import owner_alive
from scripts.audit_tej_large_axis_capture import audit
from scripts.register_tej_large_axis_capture import INTENT, SAMPLE, register

MAX_SAFE_FAILURE_RETRIES = 3


def latest_same_request_sample(root: Path, original: Path) -> Path:
    """Follow a newly observed menu count without changing the requested scope.

    The canonical registrar still verifies the chosen sample, immutable bridge
    and current request before arming. A new count is not permission to query
    market data or to replace the original evidence.
    """
    reference = json.loads(original.read_text(encoding='utf-8-sig'))
    selected = original
    latest = datetime.fromisoformat(reference['observed_at_utc'].replace('Z', '+00:00'))
    for path in (root / 'raw').glob(reference['task_id'] + '-*.json.company-axis-sample.json'):
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
            continue
        candidate = json.loads(path.read_text(encoding='utf-8-sig'))
        if any(candidate.get(key) != reference.get(key) for key in
               ('task_id', 'contract', 'type', 'smart_id', 'table', 'prepared_request_sha256')):
            continue
        observed = datetime.fromisoformat(candidate['observed_at_utc'].replace('Z', '+00:00'))
        if observed.tzinfo is None or observed > datetime.now(UTC) + timedelta(seconds=5):
            raise ValueError('native sample observation clock is invalid')
        if observed > latest:
            latest, selected = observed, path
    return selected


def retire_unclaimed_changed_sample(root: Path, task_id: str, armed: dict,
                                    intent_path: Path) -> tuple[Path,Path] | None:
    """Retain an unclaimed stale-count intent after this owner's new sample.

    The bridge still demands exact count equality. It gives this observer a
    bounded handoff window after publishing the new sample, before any capture.
    A claimed or unknown capture is never withdrawn by this path.
    """
    current = root/'raw'/(armed['attempt']+'.json.company-axis-sample.json')
    if not current.is_file() or not intent_path.is_file():
        return None
    if current.is_symlink() or intent_path.is_symlink() or current.stat().st_size>65536:
        raise ValueError('current native sample or intent is not a bounded original')
    if sha256_file(intent_path)!=armed['sha256']:
        raise ValueError('unclaimed capture intent changed')
    intent=json.loads(intent_path.read_text(encoding='utf-8-sig'))
    sample=json.loads(current.read_text(encoding='utf-8-sig'))
    if sample.get('available_count')==intent.get('expected_count'):
        return None
    observed=datetime.fromisoformat(sample['observed_at_utc'].replace('Z','+00:00'))
    created=datetime.fromisoformat(intent['created_at_utc'].replace('Z','+00:00'))
    if (sample.get('contract')!='large_company_axis_diagnostic_only_v1'
            or sample.get('query_attempt_id')!=armed['attempt'] or sample.get('task_id')!=task_id
            or any(sample.get(k)!=intent.get(k) for k in ('type','smart_id','table','prepared_request_sha256'))
            or sample.get('source_scope_proof',{}).get('binding_readback_verified') is not True
            or sample.get('source_scope_proof',{}).get('vendor_notices_absent') is not True
            or sample.get('market_data_query_submitted') is not False or sample.get('full_axis_admitted') is not False
            or type(sample.get('available_count')) is not int or not 150000<sample['available_count']<=2000000
            or observed.tzinfo is None or created.tzinfo is None
            or not created<=observed<=datetime.now(UTC)+timedelta(seconds=5)):
        raise ValueError('changed count lacks the exact newer native owner sample')
    if find_capture_claim(intent_path.parent/'claimed',task_id,armed['sha256'],armed['attempt']) is not None:
        return None
    retained=intent_path.parent/'superseded'
    retained.mkdir(mode=0o700,exist_ok=True)
    if retained.is_symlink():
        raise ValueError('superseded capture directory redirected')
    target=retained/(task_id+'-'+armed['sha256']+'-'+uuid.uuid4().hex+'.json')
    try:
        intent_path.rename(target)
    except FileNotFoundError:
        return None  # Re-read a concurrently claimed intent before any replacement.
    if sha256_file(target)!=armed['sha256']:
        raise ValueError('retained unclaimed intent differs')
    return current,target


def retain_expired_unclaimed_intent(intent_path: Path, task_id: str, priority_id: str,
                                   *, expected_sha: str | None = None) -> Path | None:
    """Resume after an observer restart without withdrawing a live capture."""
    if not intent_path.exists() and not intent_path.is_symlink():
        return None
    if (intent_path.parent.is_symlink() or intent_path.is_symlink() or not intent_path.is_file()
            or intent_path.stat().st_size > 65536):
        raise ValueError('Large-axis intent is not a bounded original')
    raw = intent_path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    intent = json.loads(raw)
    created = datetime.fromisoformat(intent['created_at_utc'])
    expiry = datetime.fromisoformat(intent['expires_at_utc'])
    if (expected_sha is not None and digest != expected_sha
            or intent.get('contract') != INTENT or intent.get('task_id') != task_id
            or intent.get('priority_request_id') != priority_id
            or intent.get('market_data_query_authorized') is not False
            or intent.get('provider_queries_by_registration') != 0
            or created.tzinfo is None or expiry.tzinfo is None
            or not created < expiry <= created + timedelta(minutes=12)):
        raise ValueError('Expired intent does not match the exact large-axis request')
    if datetime.now(UTC) <= expiry or find_capture_claim(intent_path.parent / 'claimed', task_id, digest):
        return None
    retired = intent_path.parent / 'expired'
    retired.mkdir(mode=0o700, exist_ok=True)
    if retired.is_symlink():
        raise ValueError('Expired capture directory redirected')
    target = retired / (task_id + '-' + digest + '.json')
    if target.exists() or target.is_symlink():
        raise FileExistsError('Expired intent evidence already exists')
    try:
        if sha256_file(intent_path) != digest:
            raise ValueError('Expired unclaimed capture intent changed')
        intent_path.rename(target)
    except FileNotFoundError:
        return None  # A concurrent native claim may have won the rename.
    if sha256_file(target) != digest:
        raise ValueError('Retained expired capture intent differs')
    return target


def wait(root: Path, sample: Path, priority_id: str, output: Path, hours: float,
         *, follow_source_samples: bool = False) -> int:
    if not 0 < hours <= 24 or output.exists():
        raise ValueError('Finite wait and new independent receipt required')
    root, sample = root.resolve(strict=True), sample.absolute()
    match = SAMPLE.fullmatch(sample.name)
    if not match:
        raise ValueError('Exact prior native sample required')
    task_id = match.group(1)
    tracked = [REPO / 'scripts/tej_smart_wizard_bridge.ps1',
               REPO / 'scripts/register_tej_large_axis_capture.py',
               REPO / 'scripts/audit_tej_large_axis_capture.py',
               REPO / 'downloader/tej_company_axis_snapshot.py',
               REPO / 'downloader/tej_capture_claims.py', sample]
    pins = {path: sha256_file(path) for path in tracked}
    deadline = datetime.now(UTC) + timedelta(hours=hours)
    intent_path = root / 'large_axis_capture_intents' / (task_id + '.json')
    if intent_path.exists() or intent_path.is_symlink():
        retained = retain_expired_unclaimed_intent(intent_path, task_id, priority_id)
        if retained is None:
            raise ValueError('An existing capture intent needs reconciliation')
        print(json.dumps({'state': 'expired_unclaimed_retained', 'intent': str(retained),
                          'source_queries': 0}), flush=True)
    armed = None
    failed_attempts = set()
    last_status = 0.0
    print(json.dumps({'state': 'waiting_for_exact_existing_owner', 'task_id': task_id,
                      'deadline_utc': deadline.isoformat(), 'source_queries': 0}), flush=True)
    while datetime.now(UTC) < deadline:
        if any(sha256_file(path) != digest for path, digest in pins.items()):
            raise ValueError('Pinned capture implementation or native sample changed')
        try:
            worker = json.loads((root / 'worker_status.json').read_text())
        except (OSError, ValueError):
            worker = {}
        attempt = worker.get('bridge_attempt_id')
        live = (worker.get('state') == 'running' and worker.get('kind') == 'discover'
                and worker.get('task_id') == task_id and isinstance(attempt, str)
                and re.fullmatch(re.escape(task_id) + r'-[0-9a-f]{32}', attempt)
                and owner_alive(worker))
        if armed is None and live and attempt not in failed_attempts:
            request = root / 'requests' / (attempt + '.json')
            try:
                _, release_sha = DesktopBridge.bound_script_release(root, attempt, request)
            except (OSError, ValueError):
                release_sha = None
            if release_sha == pins[tracked[0]]:
                try:
                    selected_sample = latest_same_request_sample(root, sample) if follow_source_samples else sample
                    kwargs = {'refresh_changed_sample': True} if follow_source_samples else {}
                    result = register(root, selected_sample, priority_id, **kwargs)
                except ValueError as exc:
                    print(json.dumps({'state': 'registration_deferred', 'reason': str(exc),
                                      'source_queries': 0}), flush=True)
                    time.sleep(30)
                    continue
                armed = {'sha256': result['intent_sha256'], 'expires': datetime.fromisoformat(result['expires_at_utc']),
                         'attempt': attempt}
                print(json.dumps({'state': 'armed_for_existing_owner', 'attempt_id': attempt,
                                  'expires_utc': armed['expires'].isoformat(), 'source_queries': 0,
                                  'source_sample': str(selected_sample),
                                  'source_sample_sha256': sha256_file(selected_sample)}), flush=True)
        if armed is not None:
            claim = find_capture_claim(intent_path.parent / 'claimed', task_id, armed['sha256'], armed['attempt'])
            if claim is None and follow_source_samples:
                refreshed=retire_unclaimed_changed_sample(root,task_id,armed,intent_path)
                if refreshed is not None:
                    print(json.dumps({'state':'unclaimed_intent_count_refreshed',
                        'source_sample':str(refreshed[0]),'retained_prior_intent':str(refreshed[1]),
                        'source_queries':0,'source_data_admitted':False}),flush=True)
                    armed=None
                    continue
            if claim is not None:
                claim_attempt = claim.stem
                manifest = root / 'raw' / (claim_attempt + '.json.company-axis.snapshot.json')
                if manifest.is_file():
                    receipt = audit(root, manifest)
                    atomic_write_json(output, receipt, durable=True)
                    print(json.dumps({'state': 'independently_read_back', 'receipt': str(output),
                                      'labels': receipt['source_proof']['count'], 'source_queries': 0,
                                      'training_admitted': False}), flush=True)
                    return 0
                try:
                    outcome = verified_unsent_failure(root, claim, 'large')
                except ValueError:
                    if manifest.is_file():
                        continue
                    raise
                if outcome is not None:
                    if manifest.is_file():
                        continue
                    failed_attempts.add(claim_attempt)
                    print(json.dumps({'state': 'capture_failed_before_preview_retained',
                                      'outcome': str(outcome), 'source_queries': 0,
                                      'source_data_admitted': False, 'safe_failures': len(failed_attempts)}), flush=True)
                    if len(failed_attempts) >= MAX_SAFE_FAILURE_RETRIES:
                        return 75
                    armed = None
                    continue
            elif datetime.now(UTC) > armed['expires'] and intent_path.is_file():
                target = retain_expired_unclaimed_intent(intent_path, task_id, priority_id,
                                                         expected_sha=armed['sha256'])
                if target is None:
                    continue
                print(json.dumps({'state': 'expired_unclaimed_retained', 'intent': str(target),
                                  'source_queries': 0}), flush=True)
                armed = None
        if time.monotonic() - last_status >= 60:
            print(json.dumps({'state': 'waiting_for_capture' if armed else 'waiting_for_owner',
                              'task_id': task_id, 'source_queries': 0}), flush=True)
            last_status = time.monotonic()
        time.sleep(5)
    print(json.dumps({'state': 'finite_wait_expired', 'source_queries': 0,
                      'source_data_admitted': False}), flush=True)
    return 75


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=REPO / 'data_tej')
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--priority-request-id', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--hours', type=float, default=6)
    parser.add_argument('--follow-source-samples', action='store_true',
                        help='Use newer native samples only for the identical task and prepared request')
    args = parser.parse_args()
    raise SystemExit(wait(args.root, args.sample, args.priority_request_id, args.output, args.hours,
                          follow_source_samples=args.follow_source_samples))


if __name__ == '__main__':
    main()
