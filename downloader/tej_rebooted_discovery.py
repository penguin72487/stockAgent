"""Quarantine one exact interrupted metadata plan after both hosts rebooted.

This never requeues the plan, adopts observations or repeats a source query.
Caller must hold the original TEJ dataset lock. An independently verified new
desktop is still required before the canonical scheduler may do source work.
"""
from __future__ import annotations

from contextlib import closing
from datetime import UTC, datetime, timedelta
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import uuid

from downloader.artifact_io import atomic_write_json


CONTRACT = 'tej_rebooted_metadata_plan_quarantine_v1'
# This retained immutable bridge was inspected: the plan branch captures only
# metadata, with Preview/export confined to the download branch. Other bridge
# generations need independent review before adding their exact digest.
REVIEWED_PLAN_BRIDGES = frozenset({'938fb5400b2a2c106ec019ca131a56e91f5e85ee6a7194bccd301330f0f28fbd'})
QUARANTINE = 'metadata_interrupted_host_reboot_requires_review'
REQUEUE_CONTRACT = 'explicit_exact_rebooted_metadata_requeue_v1'


def quarantined_plan_proof(root: Path, task: dict, prepared: Path, con) -> dict:
    """Read back the retained quarantine; never infer an unsent source action.

    This proof is only usable by an explicitly requested metadata retry. The
    automatic failed-plan recovery still requires its negative source outcome.
    The original unknown traffic and quarantine remain unchanged.
    """
    from downloader.tej_desktop_attempts import prepared_request_matches
    from downloader.tej_history import SOURCE_SCOPE_CONTRACT, task_request

    if (task['kind'] != 'discover' or task['state'] != 'blocked'
            or task['last_error_code'] != QUARANTINE
            or task['scope_contract'] != SOURCE_SCOPE_CONTRACT
            or task['active_attempt_id'] is not None
            or any(task[k] is not None for k in ('actual_rows', 'receipt_path', 'completed_at_utc'))
            or prepared.is_symlink() or prepared.parent.resolve() != (root/'requests').resolve()
            or not re.fullmatch(re.escape(task['task_id']) + r'-[0-9a-f]{32}\.json', prepared.name)):
        raise ValueError('Exact quarantined metadata plan required')
    attempt = prepared.stem
    row = con.execute('SELECT value FROM meta WHERE key=?',
                      ('rebooted_metadata_quarantine.' + attempt,)).fetchone()
    if row is None:
        raise ValueError('Retained host reboot quarantine required')
    saved = json.loads(row[0])
    relative = Path(saved['audit_path'])
    audit_path = root/relative
    if (relative.is_absolute() or len(relative.parts) != 2 or relative.parts[0] != 'diagnostics'
            or audit_path.is_symlink() or not audit_path.is_file() or audit_path.stat().st_size > 65536):
        raise ValueError('Exact bounded quarantine audit required')
    audit_raw = audit_path.read_bytes()
    audit = json.loads(audit_raw)
    if (saved != {'audit_path': str(relative), **audit}
            or audit.get('contract') != CONTRACT or audit.get('task_id') != task['task_id']
            or audit.get('attempt_id') != attempt or audit.get('original_outcome') != 'unknown_not_adopted'
            or audit.get('task_requeued') is not False or audit.get('source_rows_adopted') is not False
            or audit.get('provider_queries_sent') != 0 or audit.get('original_evidence_preserved') is not True):
        raise ValueError('Quarantine audit differs from its retained registration')
    worker, event = audit['original_worker'], audit['original_traffic']
    start = datetime.fromisoformat(worker['observed_at_utc'])
    deadline = datetime.fromisoformat(worker['deadline_at_utc'])
    boot = datetime.fromisoformat(audit['windows_boot_at_utc'])
    observed = datetime.fromisoformat(audit['observed_at_utc'])
    if (any(t.tzinfo is None for t in (start, deadline, boot, observed))
            or not 0 < (deadline-start).total_seconds() <= 900
            or not deadline + timedelta(seconds=5) < boot <= observed + timedelta(seconds=5)
            or observed > datetime.now(UTC) + timedelta(seconds=5)
            or worker.get('state') != 'running' or worker.get('kind') != 'discover'
            or worker.get('task_id') != task['task_id'] or worker.get('bridge_attempt_id') != attempt
            or worker['observed_at_utc'] != task['attempted_at_utc']
            or worker.get('linux_boot_id') != audit.get('previous_linux_boot_id')
            or audit.get('previous_linux_boot_id') == audit.get('current_linux_boot_id')
            or event.get('state') != 'running' or event.get('completed_at_utc') is not None
            or event.get('action') != 'discover' or event.get('started_at_utc') != task['attempted_at_utc']):
        raise ValueError('Exact pre-reboot metadata operation clock required')
    events = con.execute("SELECT * FROM traffic WHERE action='discover' AND started_at_utc=?",
                         (task['attempted_at_utc'],)).fetchall()
    if (len(events) != 1 or dict(events[0]) != {**event, 'state': 'unknown_after_worker_loss'}
            or con.execute('SELECT 1 FROM desktop_attempts WHERE task_id=?', (task['task_id'],)).fetchone()):
        raise ValueError('Original unknown metadata traffic must remain unchanged')
    launch_path = root/'launches'/(attempt+'.bridge.json')
    raw = root/'raw'/prepared.name
    if (not prepared.is_file() or prepared.stat().st_size > 2*1024**2
            or launch_path.is_symlink() or not launch_path.is_file() or launch_path.stat().st_size > 4096
            or any(p.exists() or p.is_symlink() for p in
                   (raw, raw.with_suffix('.json.stage.json'), raw.with_suffix('.json.outcome.json')))):
        raise ValueError('Reconcile existing source output before an explicit metadata retry')
    prepared_raw, launch_raw = prepared.read_bytes(), launch_path.read_bytes()
    original, launch = json.loads(prepared_raw), json.loads(launch_raw)
    digest = audit.get('bridge_script_sha256')
    release = root/'bridge_releases'/(str(digest)+'.ps1')
    request = task_request(root, task, connection=con)
    if (hashlib.sha256(prepared_raw).hexdigest() != audit['prepared_request_sha256']
            or hashlib.sha256(launch_raw).hexdigest() != audit['launch_manifest_sha256']
            or request.get('action') != 'plan' or original.get('action') != 'plan'
            or original.get('query_attempt_id') is not None
            or not prepared_request_matches(original, request, task)
            or launch.get('contract') != 'immutable_bridge_release_bound_to_prepared_request_v1'
            or launch.get('attempt_id') != attempt or launch.get('request_path') != str(prepared.relative_to(root))
            or launch.get('request_sha256') != audit['prepared_request_sha256']
            or launch.get('bridge_script_sha256') != digest or digest not in REVIEWED_PLAN_BRIDGES
            or launch.get('bridge_release_path') != str(release.relative_to(root))
            or release.is_symlink() or not release.is_file() or release.stat().st_size > 256*1024
            or hashlib.sha256(release.read_bytes()).hexdigest() != digest):
        raise ValueError('Original reviewed immutable metadata bridge and request required')
    return {'quarantine_audit_path': str(relative),
            'quarantine_audit_sha256': hashlib.sha256(audit_raw).hexdigest(),
            'original_event': dict(events[0]), 'original_outcome': 'unknown_not_adopted'}


def windows_boot_at() -> datetime:
    exe = shutil.which('powershell.exe')
    if not exe:
        raise ValueError('Windows boot evidence unavailable')
    result = subprocess.run([exe, '-NoProfile', '-NonInteractive', '-Command',
        '((Get-CimInstance Win32_OperatingSystem).LastBootUpTime).ToUniversalTime().ToString("o")'],
        capture_output=True, text=True, timeout=15, check=True)
    value = datetime.fromisoformat(result.stdout.strip().replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Windows boot clock lacks timezone')
    return value.astimezone(UTC)


def quarantine(root: Path, *, now: datetime | None = None, boot_at: datetime | None = None,
               dry_run: bool = False) -> bool:
    """Preserve the original incomplete task, freeing no unknown data Preview."""
    from downloader.tej_desktop_attempts import prepared_request_matches
    from downloader.tej_history import SOURCE_SCOPE_CONTRACT, connect, task_request
    from downloader.tej_startup import owner_alive

    now = now or datetime.now(UTC)
    if type(dry_run) is not bool:
        raise ValueError('dry_run must be boolean')
    root = root.resolve()
    worker_path = root / 'worker_status.json'
    worker_raw = worker_path.read_bytes()
    worker = json.loads(worker_raw)
    if (now.tzinfo is None or worker.get('state') != 'running'
            or worker.get('kind') != 'discover' or owner_alive(worker)):
        return False
    old_boot = worker.get('linux_boot_id')
    current_boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    if (not isinstance(old_boot, str) or not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', old_boot)
            or old_boot == current_boot):
        return False
    start = datetime.fromisoformat(worker['observed_at_utc'])
    deadline = datetime.fromisoformat(worker['deadline_at_utc'])
    if (start.tzinfo is None or deadline.tzinfo is None or not 0 < (deadline-start).total_seconds() <= 900
            or now < deadline):
        return False
    boot_at = boot_at or windows_boot_at()
    if boot_at.tzinfo is None or not deadline + timedelta(seconds=5) < boot_at <= now + timedelta(seconds=5):
        return False

    with closing(connect(root)) as con:
        rows = con.execute("SELECT * FROM tasks WHERE state='running' LIMIT 2").fetchall()
        if len(rows) != 1:
            return False
        task = dict(rows[0])
        task_id, attempt = task['task_id'], worker.get('bridge_attempt_id')
        if (task['kind'] != 'discover' or task_id != worker.get('task_id')
                or task['scope_contract'] != SOURCE_SCOPE_CONTRACT or task['active_attempt_id'] is not None
                or task['attempted_at_utc'] != worker['observed_at_utc']
                or any(task[k] is not None for k in ('actual_rows', 'receipt_path', 'completed_at_utc'))
                or not isinstance(attempt, str)
                or not re.fullmatch(re.escape(task_id) + r'-[0-9a-f]{32}', attempt)):
            return False
        events = con.execute("SELECT * FROM traffic WHERE action='discover' AND started_at_utc=?",
                             (task['attempted_at_utc'],)).fetchall()
        if (len(events) != 1 or events[0]['state'] != 'running' or events[0]['completed_at_utc'] is not None
                or con.execute('SELECT 1 FROM desktop_attempts WHERE task_id=?', (task_id,)).fetchone()):
            return False
        event = dict(events[0])
        request = task_request(root, task, connection=con)
    prepared = root / 'requests' / (attempt + '.json')
    manifest = root / 'launches' / (attempt + '.bridge.json')
    raw = root / 'raw' / (attempt + '.json')
    if (prepared.is_symlink() or manifest.is_symlink() or not prepared.is_file() or not manifest.is_file()
            or prepared.stat().st_size > 2*1024**2 or manifest.stat().st_size > 4096
            or not start.timestamp() <= prepared.stat().st_mtime <= deadline.timestamp() + 5
            or any(path.exists() or path.is_symlink() for path in
                   (raw, raw.with_suffix('.json.stage.json'), raw.with_suffix('.json.outcome.json')))):
        return False
    prepared_raw, manifest_raw = prepared.read_bytes(), manifest.read_bytes()
    original, launch = json.loads(prepared_raw), json.loads(manifest_raw)
    digest = launch.get('bridge_script_sha256')
    release = root / 'bridge_releases' / (str(digest) + '.ps1')
    if (request.get('action') != 'plan' or original.get('action') != 'plan'
            or original.get('query_attempt_id') is not None or not prepared_request_matches(original, request, task)
            or launch.get('contract') != 'immutable_bridge_release_bound_to_prepared_request_v1'
            or launch.get('attempt_id') != attempt or launch.get('request_path') != str(prepared.relative_to(root))
            or launch.get('request_sha256') != hashlib.sha256(prepared_raw).hexdigest()
            or digest not in REVIEWED_PLAN_BRIDGES or launch.get('bridge_release_path') != str(release.relative_to(root))
            or release.is_symlink() or not release.is_file() or release.stat().st_size > 256*1024
            or hashlib.sha256(release.read_bytes()).hexdigest() != digest):
        return False
    if dry_run:
        return True
    audit_path = root / 'diagnostics' / (attempt + '-host-reboot-quarantine-' + uuid.uuid4().hex + '.json')
    audit = {'contract': CONTRACT, 'task_id': task_id, 'attempt_id': attempt,
             'observed_at_utc': now.isoformat(), 'windows_boot_at_utc': boot_at.isoformat(),
             'previous_linux_boot_id': old_boot, 'current_linux_boot_id': current_boot,
             'original_worker': worker, 'original_traffic': event,
             'prepared_request_sha256': hashlib.sha256(prepared_raw).hexdigest(),
             'launch_manifest_sha256': hashlib.sha256(manifest_raw).hexdigest(),
             'bridge_script_sha256': digest, 'original_outcome': 'unknown_not_adopted',
             'task_requeued': False, 'provider_queries_sent': 0, 'source_rows_adopted': False,
             'original_evidence_preserved': True}
    atomic_write_json(audit_path, audit, durable=True)
    with closing(connect(root)) as con, con:
        current = con.execute('SELECT * FROM tasks WHERE task_id=?', (task_id,)).fetchone()
        current_event = con.execute('SELECT * FROM traffic WHERE event_id=?', (event['event_id'],)).fetchone()
        if (current is None or dict(current) != task or current_event is None or dict(current_event) != event
                or worker_path.read_bytes() != worker_raw or prepared.read_bytes() != prepared_raw
                or manifest.read_bytes() != manifest_raw
                or any(path.exists() or path.is_symlink() for path in
                       (raw, raw.with_suffix('.json.stage.json'), raw.with_suffix('.json.outcome.json')))):
            raise ValueError('Interrupted metadata evidence changed before quarantine')
        con.execute("UPDATE tasks SET state='blocked',last_error_code=? WHERE task_id=?", (QUARANTINE, task_id))
        con.execute("UPDATE traffic SET state='unknown_after_worker_loss' WHERE event_id=?", (event['event_id'],))
        con.execute('INSERT INTO meta VALUES (?,?)', ('rebooted_metadata_quarantine.' + attempt,
                    json.dumps({'audit_path': str(audit_path.relative_to(root)), **audit})))
    atomic_write_json(worker_path, {'contract_version': 4, 'state': QUARANTINE, 'task_id': task_id,
                      'observed_at_utc': now.isoformat(), 'audit_path': str(audit_path.relative_to(root))}, durable=True)
    return True
