"""Attempt-scoped evidence; authorized replay never proves an unsent query.

The canonical task/source ABI is unchanged. Each actual Preview has its own
private prepared request/stage, including a failed attempt retained by an
operator replay. Recovery must not choose an arbitrary historical stage.
"""
from contextlib import closing
from datetime import UTC, datetime, timedelta
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import uuid

from downloader.artifact_io import atomic_write_bytes, atomic_write_json
from downloader.tej_operation_clock import source_operation_clock

ATTEMPT_CONTRACT = 'attempt_scoped_preview_v1'
ANNOTATION_RECONCILIATION_CONTRACT = 'exact_unsent_attempt_annotation_reconciliation_v1'
OPERATOR_REPLAY_CONTRACT = 'exact_unknown_download_operator_replay_v1'
AUTHORIZED_REPLAY_CONTRACT = 'exact_unknown_download_user_authorized_replay_v1'
INTERRUPTED_STAGE_CONTRACT = 'exact_interrupted_stage_write_authorized_replay_v1'
NATIVE_PREVIEW_STAGE_RELEASE = 'daec305e48193ed053acc7ac814750672ad01570b2e18617a59867073a1acbd9'


def authorized_replay_policy(config: dict) -> dict | None:
    """Resolve a separate, explicit standing grant, not unconditional retry.

    Limits are local recovery guardrails, NOT an assertion about TEJ quotas.
    Revocation/absence disables this path without changing source receipts.
    """
    value = config.get('automation', {}).get('authorized_unknown_replay')
    if value is None:
        return None
    if not isinstance(value, dict) or type(value.get('enabled')) is not bool:
        raise ValueError('Explicit authorized replay enablement required')
    if not value['enabled']:
        return None
    required = {'enabled', 'contract', 'authorization_basis', 'authorized_at_utc',
                'cooldown_base_seconds', 'cooldown_max_seconds',
                'max_replays_per_task_hour', 'max_replays_per_hour'}
    if (set(value) != required or value.get('contract') != AUTHORIZED_REPLAY_CONTRACT
            or value.get('authorization_basis') != 'explicit_user_permission_to_requeue_unfinished_tej'):
        raise ValueError('Unreviewed standing replay authorization')
    try:
        granted = datetime.fromisoformat(value['authorized_at_utc'].replace('Z', '+00:00'))
    except (TypeError, ValueError, AttributeError) as exc:
        raise ValueError('Explicit replay authorization clock required') from exc
    if granted.tzinfo is None or granted > datetime.now(UTC) + timedelta(seconds=5):
        raise ValueError('Replay authorization must be an observed aware clock')
    integer_keys = ('cooldown_base_seconds', 'cooldown_max_seconds',
                    'max_replays_per_task_hour', 'max_replays_per_hour')
    if (any(type(value[k]) is not int for k in integer_keys)
            or not 5 <= value['cooldown_base_seconds'] <= value['cooldown_max_seconds'] <= 300
            or not 1 <= value['max_replays_per_task_hour'] <= value['max_replays_per_hour'] <= 30):
        raise ValueError('Invalid bounded authorized replay limits')
    return {**value, 'authorized_at_utc': granted.astimezone(UTC).isoformat()}


def authorized_replay_window(con, task: dict, policy: dict, observed: datetime) -> dict:
    """Indexed, persistent rolling budget, including manual consumed grants.

    No source request, historical request blobs or reset-on-restart counter.
    Unknown attempts that finished recently get time for retained readback.
    """
    cutoff = (observed - timedelta(hours=1)).isoformat()
    rows = con.execute('SELECT task_id,consumed_at_utc FROM desktop_replays '
                       'WHERE consumed_at_utc>? ORDER BY consumed_at_utc', (cutoff,)).fetchall()
    stamps = []
    own = []
    for row in rows:
        stamp = datetime.fromisoformat(row['consumed_at_utc'].replace('Z', '+00:00'))
        if stamp.tzinfo is None or stamp > observed:
            raise ValueError('Invalid durable replay budget clock')
        stamps.append(stamp)
        if row['task_id'] == task['task_id']:
            own.append(stamp)
    attempt = con.execute('SELECT task_id,state,started_at_utc,finished_at_utc FROM desktop_attempts WHERE attempt_id=?',
                          (task['active_attempt_id'],)).fetchone()
    if (attempt is None or attempt['task_id'] != task['task_id'] or attempt['state'] != 'unknown_outcome'
            or not attempt['finished_at_utc']):
        raise ValueError('Finished original attempt required for authorized replay')
    finished = datetime.fromisoformat(attempt['finished_at_utc'].replace('Z', '+00:00'))
    started = datetime.fromisoformat(attempt['started_at_utc'].replace('Z', '+00:00'))
    if finished.tzinfo is None or started.tzinfo is None or not started <= finished <= observed:
        raise ValueError('Invalid original attempt completion clock')
    cooldown = min(policy['cooldown_max_seconds'], policy['cooldown_base_seconds'] * 2**min(len(own), 6))
    due = max(finished, own[-1] if own else finished) + timedelta(seconds=cooldown)
    reason = 'authorized_replay_cooldown'
    if len(own) >= policy['max_replays_per_task_hour']:
        due = max(due, own[-policy['max_replays_per_task_hour']] + timedelta(hours=1))
        reason = 'authorized_replay_task_budget'
    if len(stamps) >= policy['max_replays_per_hour']:
        due = max(due, stamps[-policy['max_replays_per_hour']] + timedelta(hours=1))
        reason = 'authorized_replay_global_budget'
    return {'allowed': observed >= due, 'next_check_at_utc': due.isoformat(),
            'reason': reason, 'task_replays_in_hour': len(own), 'replays_in_hour': len(stamps)}


def recover_unlaunched_metadata_claim(root: Path, task_id: str, prepared: Path | None = None) -> bool:
    """Reconcile a local claim that never passed canonical begin_attempt.

    The v4 DesktopBridge commits begin_attempt before starting PowerShell.
    Its exact prepared request plus a current metadata failure, and no attempt
    registration or source artifact, prove a failed local launch. A bare NULL
    attempt, dead process, or missing response alone is never sufficient.
    Caller owns .download.lock; this function never invokes the desktop.
    """
    from downloader.tej_history import (
        CONTRACT_VERSION, DESKTOP_INPUT_CONTRACT, SOURCE_SCOPE_CONTRACT, DesktopBridge, connect, task_request,
    )
    from downloader.artifact_io import sha256_file
    import inspect
    worker_path = root / 'worker_status.json'
    if not worker_path.is_file():
        return False
    worker = json.loads(worker_path.read_text())
    if worker.get('state') != 'waiting_metadata':
        return False
    with closing(connect(root)) as con, con:
        row = con.execute('SELECT * FROM tasks WHERE task_id=?', (task_id,)).fetchone()
        if row is None:
            return False
        task = dict(row)
        if (task['state'] != 'running' or task['kind'] != 'download'
                or task['scope_contract'] != SOURCE_SCOPE_CONTRACT or task.get('active_attempt_id') is not None
                or any(task.get(k) is not None for k in ('actual_rows', 'receipt_path', 'completed_at_utc'))):
            return False
        if con.execute("SELECT count(*) FROM tasks WHERE state='running'").fetchone()[0] != 1:
            raise ValueError('Metadata failure has ambiguous queue ownership')
        if con.execute('SELECT 1 FROM desktop_attempts WHERE task_id=? LIMIT 1', (task_id,)).fetchone():
            raise ValueError('A registered desktop action must use attempt recovery')
        started = datetime.fromisoformat(task['attempted_at_utc'])
        failed = datetime.fromisoformat(worker['observed_at_utc'])
        if (started.tzinfo is None or failed.tzinfo is None or failed > datetime.now(UTC)
                or not 0 <= (failed - started).total_seconds() <= 60):
            raise ValueError('Exact local metadata failure clock required')
        candidates = [p for p in (root / 'requests').glob(task_id + '-*.json')
                      if started.timestamp() <= p.stat().st_mtime <= failed.timestamp()]
        if len(candidates) != 1 or prepared is not None and prepared.resolve() != candidates[0].resolve():
            raise ValueError('Exactly one current canonical prepared request required')
        prepared = candidates[0]
        original = _read_private(prepared, root / 'requests', task_id)
        attempt = prepared.stem
        if (not re.fullmatch(re.escape(task_id) + r'-[0-9a-f]{32}', attempt)
                or original.get('query_attempt_id') != attempt
                or original.get('desktop_input_contract') != DESKTOP_INPUT_CONTRACT):
            raise ValueError('Exact v4 prelaunch request identity required')
        request = task_request(root, task)
        if (request.get('action') != 'download' or request.get('contract_version') != CONTRACT_VERSION
                or not prepared_request_matches(original, request, {**task, 'active_attempt_id': attempt})):
            raise ValueError('Unlaunched claim source scope differs')
        # Any older stage/response/progress for this task makes the claim
        # ambiguous too. Retain it for explicit reconciliation, never delete it.
        if (list((root / 'raw').glob(task_id + '-*')) or list((root / 'progress').glob(task_id + '-*'))
                or con.execute("SELECT 1 FROM desktop_replays WHERE task_id=? LIMIT 1", (task_id,)).fetchone()):
            raise ValueError('Source stage, response, progress or operator replay prevents local requeue')
        traffic = con.execute("SELECT event_id FROM traffic WHERE action='download' AND state='running' "
                              "AND started_at_utc=?", (task['attempted_at_utc'],)).fetchall()
        if len(traffic) != 1:
            raise ValueError('Exact unlaunched claim traffic event required')
        audit = {'contract': 'canonical_v4_metadata_failure_before_desktop_launch_v1',
                 'task_id': task_id, 'unlaunched_attempt_id': attempt,
                 'claim_started_at_utc': task['attempted_at_utc'], 'metadata_failed_at_utc': worker['observed_at_utc'],
                 'prepared_request_path': str(prepared.relative_to(root)), 'prepared_request_sha256': sha256_file(prepared),
                 'bridge_launch_order_sha256': hashlib.sha256(inspect.getsource(DesktopBridge.execute).encode()).hexdigest(),
                 'proof': 'canonical_begin_attempt_commits_before_subprocess_no_registration_or_source_artifacts',
                 'provider_queries_sent': 0, 'unknown_source_actions_retried': 0, 'source_rows_adopted': False,
                 'observed_at_utc': datetime.now(UTC).isoformat()}
        path = root / 'operator_replays' / (attempt + '-unlaunched-metadata.json')
        if path.exists():
            # The audit is durably published before the database transaction.
            # A failed commit can therefore leave it behind with the claim still
            # running. Reuse only the exact same proof after rechecking every
            # prelaunch gate above; never rewrite or weaken the original audit.
            previous = _read_private(path, root / 'operator_replays', task_id)
            clock_keys = {'metadata_failed_at_utc', 'observed_at_utc'}
            if (not isinstance(previous, dict) or set(previous) != set(audit)
                    or any(type(previous[k]) is not type(v) or previous[k] != v
                           for k, v in audit.items() if k not in clock_keys)):
                raise ValueError('Prior unlaunched recovery proof differs')
            try:
                prior_failed = datetime.fromisoformat(previous['metadata_failed_at_utc'])
                prior_observed = datetime.fromisoformat(previous['observed_at_utc'])
            except (TypeError, ValueError) as exc:
                raise ValueError('Prior unlaunched recovery clock invalid') from exc
            if (prior_failed.tzinfo is None or prior_observed.tzinfo is None
                    or not started <= prior_failed <= failed
                    or not prior_failed <= prior_observed <= datetime.now(UTC)
                    or (prior_failed - started).total_seconds() > 60):
                raise ValueError('Prior unlaunched recovery clock differs')
        else:
            atomic_write_json(path, audit)
        recovered_at = datetime.now(UTC).isoformat()
        task_update = con.execute("UPDATE tasks SET state='pending',last_error_code='local_metadata_before_launch_recovered' "
                                  "WHERE task_id=? AND state='running' AND active_attempt_id IS NULL", (task_id,))
        traffic_update = con.execute("UPDATE traffic SET state='failed_before_desktop_launch',completed_at_utc=? "
                                     "WHERE event_id=? AND state='running'", (recovered_at, traffic[0]['event_id']))
        if task_update.rowcount != 1 or traffic_update.rowcount != 1:
            raise ValueError('Unlaunched claim changed during reconciliation')
    atomic_write_json(worker_path, {'contract_version': CONTRACT_VERSION, 'state': 'prequery_retry_scheduled',
                                   'task_id': task_id, 'observed_at_utc': recovered_at})
    return True


def prepared_request_matches(original: dict, request: dict, task: dict) -> bool:
    """Only reviewed execution metadata may supplement the exact source scope."""
    from downloader.tej_history import DESKTOP_INPUT_CONTRACT
    expected={**request,'contract_version':4,'task_id':task['task_id']}
    candidate=dict(original)
    contract=candidate.pop('desktop_input_contract',None)
    if contract not in (None, DESKTOP_INPUT_CONTRACT, 'native_control_events_guarded_date_focus_no_mouse_v1',
                        'native_control_events_guarded_date_focus_acknowledged_chars_no_mouse_v2',
                        'owned_control_date_events_exact_readback_no_global_input_v3',
                        'native_acknowledged_date_model_commit_no_mouse_v4',
                        'native_acknowledged_date_model_commit_blank_mask_no_mouse_v5'):
        return False
    attempt=candidate.pop('query_attempt_id',None)
    if attempt is not None and attempt!=task.get('active_attempt_id'):
        return False
    return candidate==expected


def _connect(root):
    from downloader.tej_history import connect
    return connect(root)


def _read_private(path: Path, parent: Path, task_id: str) -> dict:
    path = path.resolve()
    if (path.parent != parent.resolve() or not path.name.startswith(task_id + '-')
            or not path.is_file() or path.stat().st_size > 2 * 1024 ** 2):
        raise ValueError('Exact bounded private task evidence required')
    return json.loads(path.read_text(encoding='utf-8-sig'))


def query_stage(root: Path, task: dict, request: dict, prepared: Path | None = None) -> tuple[dict, Path]:
    """Exact active attempt, or the single unambiguous pre-attempt legacy stage."""
    active = task.get('active_attempt_id')
    if active:
        if not re.fullmatch(re.escape(task['task_id']) + r'-[0-9a-f]{32}', active):
            raise ValueError('Invalid active desktop attempt identity')
        paths = [root / 'raw' / (active + '.json.stage.json')]
        if prepared is not None and prepared.resolve() != (root / 'requests' / (active + '.json')).resolve():
            raise ValueError('Operator evidence is not the current unresolved attempt')
    else:
        paths = list((root / 'raw').glob(task['task_id'] + '-*.json.stage.json'))
        if len(paths) != 1:
            raise ValueError('Exact original prepreview scope proof required; no new query')
        if prepared is not None and paths[0].name != prepared.name + '.stage.json':
            raise ValueError('Operator evidence is not the unique original stage')
    stage = _read_private(paths[0], root / 'raw', task['task_id'])
    if (stage.get('contract_version') != 4 or stage.get('task_id') != task['task_id']
            or stage.get('stage') != 'prepreview_verified'
            or any(stage.get(k) != request.get(k) for k in ('type', 'smart_id', 'table', 'fields'))
            or any(not isinstance(stage.get(k), list) or len(stage[k]) != len(request[k])
                   or set(stage[k]) != set(request[k]) for k in ('company_labels', 'date_labels'))
            or active and stage.get('query_attempt_id') != active):
        raise ValueError('Original query-stage scope differs from recovery')
    proof = stage.get('source_scope_proof', {})
    snapshot = request.get('source_key_mode')==1
    if (proof.get('contract') != 'editable_source_scope_v1'
            or any(proof.get(k) is not True for k in (('company_group_enabled', 'vendor_notices_absent', 'binding_readback_verified')
                                                      if snapshot else ('company_group_enabled', 'date_group_enabled', 'vendor_notices_absent', 'binding_readback_verified')))
            or snapshot and (proof.get('source_key_mode')!=1 or proof.get('date_axis_not_used') is not True)):
        raise ValueError('Exact original editable query proof required')
    if prepared is not None:
        original = _read_private(prepared, root / 'requests', task['task_id'])
        if (original.get('contract_version') != 4 or original.get('action') != 'download'
                or original.get('task_id') != task['task_id']
                or active and original.get('query_attempt_id')!=active
                or any(original.get(k) != request.get(k) for k in
                       ('type', 'smart_id', 'table', 'fields', 'company_labels', 'date_labels', 'start', 'end',
                        'source_key_mode', 'key_layout_contract'))):
            raise ValueError('Exact original prepared download scope required')
    return stage, paths[0]


def begin_attempt(root: Path, task: dict, attempt_id: str, request_path: Path, output: Path) -> None:
    with closing(_connect(root)) as con, con:
        row = con.execute('SELECT active_attempt_id FROM tasks WHERE task_id=?', (task['task_id'],)).fetchone()
        if row is None:
            raise ValueError('Desktop acquisition requires a registered task')
        con.execute('INSERT INTO desktop_attempts VALUES(?,?,?,?,?,?,?,?)',
                    (attempt_id, task['task_id'], str(request_path.relative_to(root)), str(output.relative_to(root)),
                     datetime.now(UTC).isoformat(), 'prepared', row[0], None))
        con.execute('UPDATE tasks SET active_attempt_id=? WHERE task_id=?', (attempt_id, task['task_id']))


def finish_attempt(root: Path, attempt_id: str, state: str) -> None:
    finished = datetime.now(UTC).isoformat()
    try:
        with closing(_connect(root)) as con, con:
            con.execute('UPDATE desktop_attempts SET state=?,finished_at_utc=? WHERE attempt_id=?',
                        (state, finished, attempt_id))
    except sqlite3.OperationalError as exc:
        if not metadata_busy(exc):
            raise
        # The task/active attempt remains unresolved. The already durable raw
        # response or exact negative prequery outcome drives reconciliation;
        # this secondary DB annotation must not hide that stronger evidence.
        atomic_write_json(root/'diagnostics'/(attempt_id+'-attempt_state_deferred.json'),{
            'contract':ATTEMPT_CONTRACT,'attempt_id':attempt_id,'requested_state':state,
            'requested_finished_at_utc':finished,
            'state':'metadata_busy_annotation_deferred','observed_at_utc':datetime.now(UTC).isoformat(),
            'provider_queries_sent':0,'automatic_query_replay':False})


def metadata_busy(exc: sqlite3.OperationalError) -> bool:
    code = getattr(exc,'sqlite_errorcode',None)
    return ((code & 255) in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED) if type(code) is int else
            str(exc) in ('database is locked','database table is locked'))


def proved_unsent_prequery(root: Path, con, task: dict, *, finished: bool = False) -> dict:
    """One exact negative-proof validator shared by reconciliation and retries."""
    from downloader.tej_history import CONTRACT_VERSION, PREQUERY_FAILURES, SOURCE_SCOPE_CONTRACT, task_request
    task_id=task['task_id'];attempt=task.get('active_attempt_id')
    if (task.get('kind')!='download' or task.get('scope_contract')!=SOURCE_SCOPE_CONTRACT
            or not isinstance(attempt,str) or not re.fullmatch(re.escape(task_id)+r'-[0-9a-f]{32}',attempt)):
        raise ValueError('Exact active editable download attempt required')
    response=root/'raw'/(attempt+'.json');outcome=root/'raw'/(attempt+'.json.outcome.json')
    prepared=root/'requests'/(attempt+'.json')
    if (response.exists() or response.with_suffix('.json.stage.json').exists()
            or outcome.resolve().parent!=(root/'raw').resolve() or not outcome.is_file()
            or outcome.stat().st_size>4096
            or any(task.get(k) is not None for k in ('actual_rows','receipt_path','completed_at_utc'))):
        raise ValueError('Ambiguous/adopted prequery outcome; no automatic recovery')
    body=outcome.read_bytes();proof=json.loads(body.decode('utf-8-sig'))
    original=_read_private(prepared,root/'requests',task_id)
    request=task_request(root,task,connection=con)
    if not isinstance(proof, dict) or not isinstance(original, dict):
        raise ValueError('Exact prequery proof and prepared request objects required')
    if (request.get('action')!='download' or request.get('contract_version')!=CONTRACT_VERSION
            or original.get('query_attempt_id')!=attempt or not prepared_request_matches(original,request,task)
            or proof.get('contract_version')!=CONTRACT_VERSION or proof.get('provider')!='tej_smart_wizard'
            or proof.get('action')!='download' or proof.get('task_id')!=task_id
            or proof.get('market_data_query_submission_possible') is not False
            or proof.get('error_code') not in PREQUERY_FAILURES
            or any(proof.get(k)!=request.get(k) for k in ('type','smart_id','table'))):
        raise ValueError('Exact current-attempt proved-unsent prequery scope required')
    registered=con.execute('SELECT * FROM desktop_attempts WHERE attempt_id=?',(attempt,)).fetchone()
    if (registered is None or registered['task_id']!=task_id
            or registered['request_path']!=str(prepared.relative_to(root))
            or registered['raw_path']!=str(response.relative_to(root))
            or finished and (registered['state']!='proven_not_submitted' or registered['finished_at_utc'] is None)):
        raise ValueError('Registered active prequery attempt differs or is unfinished')
    if proof['error_code'] == 'desktop_transport_unavailable_before_preview':
        from downloader.tej_windows_transport import validate_unpermitted
        evidence = root/'launches'/(attempt+'-unpermitted.json')
        if proof.get('launch_admission_path') != str(evidence.relative_to(root)):
            raise ValueError('Exact launch admission evidence required')
        validate_unpermitted(root, prepared, evidence)
    try:
        started=datetime.fromisoformat(registered['started_at_utc'])
        if started.tzinfo is None:
            raise ValueError('Exact aware local prequery deadline required')
        if finished:
            end=datetime.fromisoformat(registered['finished_at_utc'])
            if end.tzinfo is None or not started <= end <= started+timedelta(seconds=900):
                raise ValueError('Prequery attempt finished outside its exact deadline')
        else:
            end=min(datetime.now(UTC),started+timedelta(seconds=900))
        clock_evidence=source_operation_clock(proof['observed_at_utc'],started,end)
    except (KeyError,TypeError) as exc:
        raise ValueError('Exact aware prequery outcome clock required') from exc
    return {'attempt_id':attempt,'request':request,'outcome':proof,
            'prepared_path':prepared,'outcome_path':outcome,
            'prepared_request_sha256':hashlib.sha256(prepared.read_bytes()).hexdigest(),
            'prequery_outcome_sha256':hashlib.sha256(body).hexdigest(),
            'source_clock_evidence':clock_evidence}


def recover_prequery_outcome(root: Path, task_id: str) -> bool:
    """Reconcile a DB interruption only from the exact proved-unsent attempt.

    Called under .download.lock; no desktop interaction or provider request.
    Unknown/foreign/changed proof remains a barrier. This uses the same bounded
    local-input retry budget as run_one, not a second retry/scheduling policy.
    """
    from downloader.tej_history import CONTRACT_VERSION, SOURCE_SCOPE_CONTRACT, _mark_prequery_failure

    with closing(_connect(root)) as con,con:
        row=con.execute('SELECT * FROM tasks WHERE task_id=?',(task_id,)).fetchone()
        if (row is None or row['kind']!='download' or row['scope_contract']!=SOURCE_SCOPE_CONTRACT
                or not (row['state']=='running' or row['state']=='blocked' and row['last_error_code'] in {
                    'unknown_outcome_no_auto_retry', 'source_validation_failed'})):
            return False
        task=dict(row);attempt=task['active_attempt_id']
        if not isinstance(attempt,str) or not re.fullmatch(re.escape(task_id)+r'-[0-9a-f]{32}',attempt):
            return False
        outcome=root/'raw'/(attempt+'.json.outcome.json')
        launch_recovered_at = None
        if row['last_error_code'] == 'source_validation_failed':
            from downloader.tej_history import DesktopBridge
            from downloader.tej_windows_transport import validate_unpermitted

            evidence = root/'launches'/(attempt+'-unpermitted.json')
            if not evidence.exists():
                return False
            prepared = root/'requests'/(attempt+'.json')
            response = root/'raw'/(attempt+'.json')
            registered = con.execute('SELECT * FROM desktop_attempts WHERE attempt_id=?', (attempt,)).fetchone()
            if (registered is None or registered['task_id'] != task_id or registered['state'] != 'prepared'
                    or registered['finished_at_utc'] is not None
                    or registered['request_path'] != str(prepared.relative_to(root))
                    or registered['raw_path'] != str(response.relative_to(root))
                    or any(path.exists() or path.is_symlink() for path in (response, response.with_suffix('.json.stage.json')))
                    or any(task[key] is not None for key in ('actual_rows', 'receipt_path', 'completed_at_utc'))):
                raise ValueError('Only an exact unadopted prelaunch attempt may be reconciled')
            DesktopBridge.bound_script_release(root, attempt, prepared)
            admission = validate_unpermitted(root, prepared, evidence)
            # A one-shot permit is authoritative even if it is absent from a
            # malformed negative-proof list. The prefix is the active attempt.
            if next((root/'launches').glob(attempt+'-*.permit'), None) is not None:
                raise ValueError('A retained launch permit prevents prequery recovery')
            from downloader.tej_history import task_request
            request = task_request(root, task, connection=con)
            original = _read_private(prepared, root/'requests', task_id)
            started = datetime.fromisoformat(registered['started_at_utc'])
            launch_end = datetime.fromisoformat(admission['observed_at_utc'])
            if (not prepared_request_matches(original, request, task) or not started.tzinfo or not launch_end.tzinfo
                    or not started <= launch_end <= min(datetime.now(UTC), started+timedelta(seconds=900))):
                raise ValueError('Retained launch admission does not match the exact request and attempt clock')
            launch_recovered_at = launch_end.isoformat()
            reconstructed = {'contract_version': CONTRACT_VERSION, 'provider': 'tej_smart_wizard', 'action': 'download',
                'task_id': task_id, 'query_attempt_id': attempt, 'observed_at_utc': launch_recovered_at,
                **{key: request[key] for key in ('type', 'smart_id', 'table')},
                'market_data_query_submission_possible': False, 'bridge_invoked': False,
                'launch_admission_path': str(evidence.relative_to(root)),
                'error_code': 'desktop_transport_unavailable_before_preview'}
            if outcome.is_symlink() or (outcome.exists() and _read_private(outcome, root/'raw', task_id) != reconstructed):
                raise ValueError('Retained prequery outcome differs from the launch admission')
            if not outcome.exists():
                atomic_write_json(outcome, reconstructed, durable=True)
        if not outcome.is_file():
            return False
        verified=proved_unsent_prequery(root,con,task)
        prepared=verified['prepared_path'];proof=verified['outcome']
        audit_path=root/'local_prequery_recovery'/(attempt+'.json')
        audit={'contract':'exact_unsent_prequery_db_reconciliation_v1','state':'prepared','task_id':task_id,
               'query_attempt_id':attempt,'observed_at_utc':datetime.now(UTC).isoformat(),
               'prepared_request_path':str(prepared.relative_to(root)),
               'prepared_request_sha256':hashlib.sha256(prepared.read_bytes()).hexdigest(),
               'prequery_outcome_path':str(outcome.relative_to(root)),
               'prequery_outcome_sha256':hashlib.sha256(outcome.read_bytes()).hexdigest(),
               'provider_queries_sent':0,'source_rows_adopted':False,'automatic_unknown_replay':False,
               'original_attempt_preserved':True}
        atomic_write_json(audit_path,audit,durable=True)
        state=_mark_prequery_failure(con,task,proof['error_code'])
        con.execute("UPDATE desktop_attempts SET state='proven_not_submitted',finished_at_utc=? WHERE attempt_id=?",
                    (launch_recovered_at or audit['observed_at_utc'],attempt))
        original_traffic = 'failed' if launch_recovered_at else 'running'
        con.execute("UPDATE traffic SET state='failed_before_preview',completed_at_utc=? WHERE state=? "
                    "AND action='download' AND started_at_utc=?",
                    (launch_recovered_at or audit['observed_at_utc'], original_traffic, task['attempted_at_utc']))
        if launch_recovered_at and not con.execute("SELECT 1 FROM tasks WHERE table_id=? AND state='blocked' LIMIT 1",
                                                 (task['table_id'],)).fetchone():
            con.execute("UPDATE tables SET state='backfilling',last_error_code=NULL WHERE table_id=? "
                        "AND last_error_code='source_validation_failed'", (task['table_id'],))
    audit.update(state='committed',worker_state=state)
    try:
        atomic_write_json(audit_path,audit,durable=True)
    except OSError:
        pass  # Durable intent + committed DB suffice; never repeat the retry-budget mutation.
    atomic_write_json(root/'worker_status.json',{'contract_version':CONTRACT_VERSION,'state':state,
        'task_id':task_id,'observed_at_utc':datetime.now(UTC).isoformat()})
    return True


PREQUERY_RETRY_CONTRACT='exact_unsent_table_retry_window_v1'
PREQUERY_DEFERRED='prequery_failure_deferred'
EXHAUSTED_PREQUERY_ERRORS=frozenset({'date_input_prequery_needs_review',
    'list_selection_prequery_needs_review','query_activation_prequery_needs_review',
    'source_binding_prequery_needs_review','query_preparation_prequery_needs_review'})


def deferred_unsent_annotation_proof(root: Path, con, task: dict) -> dict | None:
    """Prove a committed failure whose secondary attempt annotation rolled back.

    Read-only: no query, retry-budget mutation, deadline renewal or inferred
    success. A bare prepared attempt is insufficient; its original busy note,
    unique committed negative traffic and immutable source release must agree.
    """
    from downloader.tej_history import PREQUERY_FAILURES
    if (task['state'] != 'blocked' or task['last_error_code'] not in EXHAUSTED_PREQUERY_ERRORS
            or task['safe_prequery_retries'] < 2):
        return None
    attempt = task.get('active_attempt_id')
    registered = con.execute('SELECT * FROM desktop_attempts WHERE attempt_id=?', (attempt,)).fetchone()
    if registered is None or registered['state'] not in {'prepared', 'unknown_outcome'}:
        return None
    note_path = root/'diagnostics'/(attempt+'-attempt_state_deferred.json')
    if not note_path.is_file():
        return None
    if note_path.is_symlink() or note_path.stat().st_size > 16384:
        raise ValueError('Bounded original deferred annotation required')
    negative = proved_unsent_prequery(root, con, task)
    note = _read_private(note_path, root/'diagnostics', task['task_id'])
    events = con.execute("SELECT * FROM traffic WHERE action='download' AND started_at_utc=?",
        (task['attempted_at_utc'],)).fetchall()
    if (not isinstance(note, dict) or note.get('contract') != ATTEMPT_CONTRACT
            or note.get('attempt_id') != attempt or note.get('requested_state') != 'proven_not_submitted'
            or note.get('state') != 'metadata_busy_annotation_deferred'
            or type(note.get('provider_queries_sent')) is not int or note['provider_queries_sent'] != 0
            or note.get('automatic_query_replay') is not False or len(events) != 1
            or events[0]['state'] != 'failed_before_preview'
            or PREQUERY_FAILURES[negative['outcome']['error_code']] != task['last_error_code']):
        raise ValueError('Exact classified unsent failure and original busy annotation required')
    try:
        values = [task['attempted_at_utc'], registered['started_at_utc'],
            note.get('requested_finished_at_utc', note['observed_at_utc']),
            note['observed_at_utc'], events[0]['completed_at_utc']]
        started, registered_start, finished, deferred, committed = [datetime.fromisoformat(v) for v in values]
        if (any(v.tzinfo is None for v in (started, registered_start, finished, deferred, committed))
                or not started <= registered_start <= finished <= deferred <= committed <= started+timedelta(seconds=900)
                or committed > datetime.now(UTC)):
            raise ValueError('Original finite local completion window required')
        clock = source_operation_clock(negative['outcome']['observed_at_utc'], registered_start, finished)
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError('Original aware annotation and committed failure clocks required') from exc
    if any(p.is_symlink() or not started.timestamp() <= p.stat().st_mtime <= committed.timestamp()
           for p in (negative['prepared_path'], negative['outcome_path'], note_path)):
        raise ValueError('Original negative artifacts must precede the committed failure')
    manifest_path = root/'launches'/(attempt+'.bridge.json')
    if manifest_path.is_symlink() or not manifest_path.is_file() or manifest_path.stat().st_size > 4096:
        raise ValueError('Bounded original immutable bridge manifest required')
    manifest = _read_private(manifest_path, root/'launches', task['task_id'])
    if not isinstance(manifest, dict):
        raise ValueError('Original immutable bridge manifest object required')
    script_digest = manifest.get('bridge_script_sha256', '')
    if not isinstance(script_digest, str) or not re.fullmatch(r'[0-9a-f]{64}', script_digest):
        raise ValueError('Original immutable bridge identity required')
    release = root/'bridge_releases'/(script_digest+'.ps1')
    if (manifest.get('contract') != 'immutable_bridge_release_bound_to_prepared_request_v1'
            or manifest.get('attempt_id') != attempt
            or manifest.get('request_path') != str(negative['prepared_path'].relative_to(root))
            or manifest.get('request_sha256') != negative['prepared_request_sha256']
            or manifest.get('bridge_release_path') != str(release.relative_to(root))
            or release.is_symlink() or not release.is_file() or release.stat().st_size > 256*1024
            or hashlib.sha256(release.read_bytes()).hexdigest() != script_digest):
        raise ValueError('Exact immutable bridge binding required for annotation reconciliation')
    return {**negative, 'annotation_path': note_path,
        'annotation_sha256': hashlib.sha256(note_path.read_bytes()).hexdigest(),
        'bridge_manifest_path': manifest_path, 'bridge_script_sha256': script_digest,
        'failed_event_id': events[0]['event_id'], 'finished_at_utc': values[2],
        'source_clock_evidence': clock}


def reconcile_unsent_attempt_annotation(root: Path, task_id: str) -> bool:
    """Finish only the original annotation under .download.lock, exactly once."""
    with closing(_connect(root)) as con, con:
        row = con.execute('SELECT * FROM tasks WHERE task_id=?', (task_id,)).fetchone()
        if row is None:
            return False
        proof = deferred_unsent_annotation_proof(root, con, dict(row))
        if proof is None:
            return False
        audit_path = root/'local_prequery_recovery'/(proof['attempt_id']+'-annotation-'+uuid.uuid4().hex+'.json')
        audit = {'contract': ANNOTATION_RECONCILIATION_CONTRACT, 'state': 'prepared', 'task_id': task_id,
            'query_attempt_id': proof['attempt_id'], 'observed_at_utc': datetime.now(UTC).isoformat(),
            'original_finished_at_utc': proof['finished_at_utc'],
            'prepared_request_sha256': proof['prepared_request_sha256'],
            'prequery_outcome_sha256': proof['prequery_outcome_sha256'],
            'annotation_sha256': proof['annotation_sha256'], 'bridge_script_sha256': proof['bridge_script_sha256'],
            'failed_event_id': proof['failed_event_id'], 'source_clock_evidence': proof['source_clock_evidence'],
            'provider_queries_sent': 0, 'source_rows_adopted': False, 'retry_budget_changed': False,
            'query_deadline_renewed': False, 'automatic_query_replay': False}
        atomic_write_json(audit_path, audit, durable=True)
        con.execute("UPDATE desktop_attempts SET state='proven_not_submitted',finished_at_utc=? WHERE attempt_id=?",
            (proof['finished_at_utc'], proof['attempt_id']))
    audit['state'] = 'committed'
    try:
        atomic_write_json(audit_path, audit, durable=True)
    except OSError:
        pass  # Durable intent and committed annotation; no retry budget was consumed.
    return True


def defer_unsent_prequery(root: Path, task_id: str, bridge, *, base_seconds: int = 60,
                         max_seconds: int = 900, allow_company_partition: bool = False,
                         acknowledge_known_notices: bool = False) -> dict:
    """Retry one proved-unsent fragment after a durable per-table backoff.

    Caller holds .download.lock. Only a finished exact negative proof and a
    fresh normal interface check authorize this state transition. An empty
    source catalog may be repaired with one bounded metadata binding action;
    never submit Preview or adopt the failed query's axes during that repair.
    The two immediate retries stay exhausted; subsequent probes are bounded
    by this one shared table window, including after service/host restarts.
    """
    from downloader.tej_history import CONTRACT_VERSION
    if type(base_seconds) is not int or type(max_seconds) is not int or not 5 <= base_seconds <= max_seconds <= 3600:
        raise ValueError('Invalid bounded proved-unsent backoff')
    if type(acknowledge_known_notices) is not bool:
        raise ValueError('Explicit boolean notice acknowledgement policy required')
    reconcile_unsent_attempt_annotation(root, task_id)

    def verified_task(con):
        row=con.execute('SELECT * FROM tasks WHERE task_id=?',(task_id,)).fetchone()
        exhausted=(row is not None and row['state']=='blocked' and row['safe_prequery_retries']>=2
                   and row['last_error_code'] in EXHAUSTED_PREQUERY_ERRORS)
        partition_candidate=(allow_company_partition and row is not None and row['state']=='pending'
                             and row['last_error_code']=='local_list_selection_failed_before_preview')
        if not exhausted and not partition_candidate:
            raise ValueError('Only an exhausted proved-unsent local input task may be deferred')
        if (con.execute("SELECT 1 FROM tasks WHERE state='running' OR "
                "(state='blocked' AND last_error_code='unknown_outcome_no_auto_retry') LIMIT 1").fetchone()
                or con.execute("SELECT 1 FROM meta WHERE key IN ('desktop_interface_recovery_required',"
                    "'source_period_replan_required')").fetchone()):
            raise ValueError('Unresolved shared source action remains a barrier')
        task=dict(row);proof=proved_unsent_prequery(root,con,task,finished=True)
        from downloader.tej_history import PREQUERY_FAILURES
        if not partition_candidate and PREQUERY_FAILURES[proof['outcome']['error_code']]!=task['last_error_code']:
            raise ValueError('Current task classification differs from exact negative proof')
        from downloader.tej_planning import company_membership_failure
        membership=company_membership_failure(root,task,proof)
        if partition_candidate and membership is None:
            raise ValueError('Immediate partition requires complete company-membership evidence')
        proof['company_membership']=membership
        return task,proof

    with closing(_connect(root)) as con:
        task,verified=verified_task(con)
    request={**verified['request'],'action':('repair_source_binding'
        if task['last_error_code']=='source_binding_prequery_needs_review' else 'confirm_metadata_error_cleared')}
    check_started=datetime.now(UTC)
    interface_evidence = []
    restored_codes = []
    try:
        # Keep the one-call fast path. Only a failed interface check needs
        # inspection; source preparation/Preview is never retried here.
        try:
            payload,readback,_=bridge.execute(root,{**task,'request_json':json.dumps(request)})
        except (RuntimeError,OSError,subprocess.SubprocessError):
            if not acknowledge_known_notices:
                raise
            from downloader.tej_history import restore_owned_metadata_interface
            payload,readback,interface_evidence,restored_codes=restore_owned_metadata_interface(
                root,task,verified['request'],bridge,acknowledge_known_notices=True,
                check_action=request['action'])
    except (ValueError,RuntimeError,OSError,subprocess.SubprocessError,KeyError,TypeError) as exc:
        # Callers used to silently swallow this cause on every poll. Keep it
        # private without changing original evidence or granting any retry.
        note={'contract':PREQUERY_RETRY_CONTRACT,'state':'waiting_prequery_interface',
              'task_id':task_id,'attempt_id':verified['attempt_id'],
              'observed_at_utc':datetime.now(UTC).isoformat(),
              'prepared_request_sha256':verified['prepared_request_sha256'],
              'prequery_outcome_sha256':verified['prequery_outcome_sha256'],
              'exception_type':type(exc).__name__,'private_diagnostic':str(exc)[:4096],
              'provider_queries_sent':0,'source_rows_adopted':False,'retry_budget_changed':False}
        diagnostic=root/'local_prequery_recovery'/(verified['attempt_id']+'-interface-'+uuid.uuid4().hex+'.json')
        atomic_write_bytes(diagnostic,json.dumps(note,ensure_ascii=False).encode(),durable=True,mode=0o600)
        atomic_write_json(root/'prequery_recovery_status.json',{
            k:v for k,v in note.items() if k!='private_diagnostic'})
        raise
    try:
        source_operation_clock(payload['observed_at_utc'],check_started,datetime.now(UTC))
    except (KeyError,TypeError,AttributeError) as exc:
        raise ValueError('Fresh aware interface readback required') from exc
    if (payload.get('contract_version')!=CONTRACT_VERSION or payload.get('provider')!='tej_smart_wizard'
            or payload.get('action')!=request['action'] or payload.get('task_id')!=task_id
            or any(payload.get(k)!=request.get(k) for k in ('type','smart_id','table'))
            or any(payload.get(k) is not True for k in
                ('source_binding_stable','vendor_notices_absent','source_selectors_enabled','company_group_enabled'))
            or any(payload.get(k) is not False for k in ('market_data_query_submitted','source_axes_adopted','credentials_read'))
            or (request['action']=='repair_source_binding' and payload.get('binding_matches_failed_plan') is not True)
            or readback.resolve().parent!=(root/'raw').resolve() or not readback.name.startswith(task_id+'-')
            or not readback.is_file() or readback.stat().st_size>2*1024**2
            or json.loads(readback.read_text(encoding='utf-8-sig'))!=payload):
        raise ValueError('Fresh shared interface is not independently verified usable')
    with closing(_connect(root)) as con,con:
        current,rechecked=verified_task(con)
        if (current!=task or any(rechecked[k]!=verified[k] for k in
                ('attempt_id','prepared_request_sha256','prequery_outcome_sha256'))):
            raise ValueError('Current unsent task/evidence changed during interface verification')
        previous=con.execute('SELECT * FROM desktop_retry_windows WHERE table_id=?',(task['table_id'],)).fetchone()
        failures=previous['consecutive_failures']+1 if previous else 1
        seconds=min(max_seconds,base_seconds*2**min(failures-1,12))
        now=datetime.now(UTC);due=(now+timedelta(seconds=seconds)).isoformat()
        if rechecked['company_membership']!=verified['company_membership']:
            raise ValueError('Company-membership evidence changed during interface acknowledgement')
        if verified['company_membership'] is not None:
            from downloader.tej_planning import repartition_missing_companies
            partition_path=root/'selector_replanning'/(verified['attempt_id']+'-company-membership.json')
            partition_proof={**verified,'interface_readback_path':str(readback.relative_to(root)),
                'interface_readback_sha256':hashlib.sha256(readback.read_bytes()).hexdigest()}
            return repartition_missing_companies(con,root,task,partition_proof,verified['company_membership'],
                due=due,failures=failures,audit_path=partition_path)
        audit_path=root/'local_prequery_recovery'/(verified['attempt_id']+'-table_retry.json')
        result={'state':PREQUERY_DEFERRED,'task_id':task_id,'table_id':task['table_id'],
                'next_attempt_at_utc':due,'backoff_seconds':seconds,'consecutive_failures':failures,
                'provider_queries_sent':0,'source_rows_adopted':False,'data_query_repeated':False,
                'audit':str(audit_path.relative_to(root))}
        audit={'contract':PREQUERY_RETRY_CONTRACT,'state':'prepared','observed_at_utc':now.isoformat(),
               'query_attempt_id':verified['attempt_id'],'original_error':task['last_error_code'],
               'prepared_request_sha256':verified['prepared_request_sha256'],
               'prequery_outcome_sha256':verified['prequery_outcome_sha256'],
               'interface_readback_path':str(readback.relative_to(root)),
               'interface_readback_sha256':hashlib.sha256(readback.read_bytes()).hexdigest(),
               'restored_source_error_codes':restored_codes,
               'interface_recovery_evidence_sha256':[
                   hashlib.sha256(p.read_bytes()).hexdigest() for p in interface_evidence],
               'original_evidence_preserved':True,'unknown_outcome_auto_retry':False,'result':result}
        atomic_write_json(audit_path,audit,durable=True)
        con.execute('INSERT OR REPLACE INTO desktop_retry_windows VALUES(?,?,?,?,?,?,?)',
            (task['table_id'],task_id,verified['attempt_id'],failures,due,task['last_error_code'],str(audit_path.relative_to(root))))
        con.execute("UPDATE tasks SET state='pending',last_error_code=?,next_attempt_at_utc=? WHERE task_id=?",
            (PREQUERY_DEFERRED,due,task_id))
        con.execute("UPDATE tables SET state='waiting_local_retry',last_error_code=? WHERE table_id=?",
            (PREQUERY_DEFERRED,task['table_id']))
    audit['state']='committed'
    try:
        atomic_write_json(audit_path,audit,durable=True)
    except OSError:
        result={**result,'audit_commit_marker_pending':True}
    try:
        atomic_write_json(root/'prequery_recovery_status.json',{
            'contract':PREQUERY_RETRY_CONTRACT,'state':result['state'],'task_id':task_id,
            'attempt_id':verified['attempt_id'],'observed_at_utc':datetime.now(UTC).isoformat(),
            'restored_source_error_codes':restored_codes,'provider_queries_sent':0,
            'source_rows_adopted':False,'next_attempt_at_utc':due})
    except OSError:
        pass  # Display failure cannot repeat a committed state transition.
    return result


def validate_active_attempt(root: Path, task: dict, payload: dict) -> None:
    with closing(_connect(root)) as con:
        row = con.execute('SELECT active_attempt_id FROM tasks WHERE task_id=?', (task['task_id'],)).fetchone()
    active = row[0] if row else None
    if not active:
        return  # Legacy source receipts retain their actual original contract.
    from downloader.tej_history import task_request
    task = {**task, 'active_attempt_id':active}
    request = task_request(root, task)
    stage, _ = query_stage(root, task, request)
    if payload.get('query_attempt_id') != active:
        raise ValueError('Source response belongs to a different desktop attempt')
    if (stage.get('preview_submission_contract') != payload.get('preview_submission_contract')
            or payload.get('source_outcome') != 'explicit_empty_scope'
            and payload.get('fresh_preview_transition_verified') is not True):
        raise ValueError('Fresh desktop query outcome proof required')


def receipt_attempt_evidence(root: Path, task: dict, request: dict, payload: dict) -> dict:
    """Bind new receipts to immutable prepared/stage bytes; legacy stays legacy."""
    active = payload.get('query_attempt_id')
    if not active:
        return {}
    prepared = root / 'requests' / (active + '.json')
    _, stage_path = query_stage(root, {**task, 'active_attempt_id': active}, request, prepared)
    return {'desktop_attempt_contract': ATTEMPT_CONTRACT, 'query_attempt_id': active,
            'preview_submission_contract': payload.get('preview_submission_contract'),
            'prepared_request_path': str(prepared.relative_to(root)),
            'prepared_request_sha256': hashlib.sha256(prepared.read_bytes()).hexdigest(),
            'query_stage_path': str(stage_path.relative_to(root)),
            'query_stage_sha256': hashlib.sha256(stage_path.read_bytes()).hexdigest()}


def _preboot_transport_timeout(root: Path, attempt: dict) -> dict:
    """A verified Windows reboot retires a timed-out pre-stage transport.

    Timeout alone cannot exclude a late native worker. Keep the outcome unknown;
    only a newer, fresh native boot observation plus normal replay authorization
    and idle UI readback can admit another attempt.
    """
    from downloader.tej_startup import CONTRACT, _read, desktop_ready, valid_session
    status_path = root / 'desktop_startup_status.json'
    status = _read(status_path)
    relative = Path(str(status.get('private_evidence_path', '')))
    if relative.is_absolute() or '..' in relative.parts or relative.parent != Path('desktop_startup'):
        raise ValueError('Exact startup boot evidence required')
    evidence = root / relative
    if evidence.is_symlink() or not evidence.is_file() or evidence.stat().st_size > 16384:
        raise ValueError('Bounded original startup boot evidence required')
    raw = evidence.read_bytes()
    proof = json.loads(raw.decode('utf-8-sig'))
    session = _read(root / 'desktop_session.json')
    if (not desktop_ready(root) or status.get('contract') != CONTRACT
            or status.get('private_evidence_sha256') != hashlib.sha256(raw).hexdigest()
            or proof.get('contract') != CONTRACT or proof.get('state') != 'desktop_ready'
            or not valid_session(session) or proof.get('new_session') != session):
        raise ValueError('Fresh exact replacement desktop boot required')
    try:
        boot = datetime.fromisoformat(proof['windows_boot_at_utc'].replace('Z', '+00:00'))
        started = datetime.fromisoformat(attempt['started_at_utc'])
        finished = datetime.fromisoformat(attempt['finished_at_utc'])
        observed = datetime.fromisoformat(proof['observed_at_utc'].replace('Z', '+00:00'))
        if (any(value.tzinfo is None for value in (boot, started, finished, observed))
                or not started <= finished < boot <= observed <= datetime.now(UTC) + timedelta(seconds=5)):
            raise ValueError('Original unknown timeout must precede the verified Windows boot')
    except (KeyError, TypeError, AttributeError) as error:
        raise ValueError('Explicit aware boot and attempt clocks required') from error
    return {'contract': 'preboot_unknown_transport_timeout_v1',
            'windows_boot_at_utc': boot.isoformat(),
            'original_finished_at_utc': finished.isoformat(),
            'startup_evidence_path': str(relative), 'startup_evidence_sha256': hashlib.sha256(raw).hexdigest(),
            'original_outcome': 'unknown_not_proven_unsent'}


def unstaged_interop_diagnostic(root: Path, task: dict, request: dict, prepared: Path, *,
                               script_preparation: bool = False) -> Path:
    """Bind a known WSL launch diagnostic; NOT evidence the query was unsent.

    Only an explicit one-shot or standing user grant uses this. Missing
    stage/response alone never licenses a replay or adopting an old Preview.
    """
    active = task.get('active_attempt_id')
    if (not isinstance(active, str) or not re.fullmatch(re.escape(task['task_id']) + r'-[0-9a-f]{32}', active)
            or prepared.resolve() != (root / 'requests' / (active + '.json')).resolve()):
        raise ValueError('Exact active interop attempt required')
    original = _read_private(prepared, root / 'requests', task['task_id'])
    if not prepared_request_matches(original, request, task):
        raise ValueError('Original interop request scope differs')
    raw = root / 'raw' / (active + '.json')
    if any(p.exists() or p.is_symlink() for p in
           (raw, raw.with_suffix('.json.stage.json'), raw.with_suffix('.json.outcome.json'))):
        raise ValueError('Source/stage evidence exists; use exact original result recovery')
    diagnostic = root / 'diagnostics' / (active + '.txt')
    if diagnostic.is_symlink() or not diagnostic.is_file() or diagnostic.stat().st_size > 4096:
        raise ValueError('Bounded original WSL diagnostic required')
    text=diagnostic.read_text(encoding='utf-8-sig')
    lines=text.splitlines()
    known=(len(lines)>=5 and lines[0]=='Script copy mismatch'
           and re.fullmatch(r'At line:1 char:[1-9][0-9]*',lines[1])
           and "throw 'Script copy mismatch'" in lines[2]
           and sum('FullyQualifiedErrorId' in line for line in lines)==1
           and any(re.fullmatch(r'\s*\+ FullyQualifiedErrorId : Script copy mismatch\s*',line) for line in lines)) if script_preparation else bool(
           re.fullmatch(r'<3>WSL \([0-9]+ - \) ERROR: UtilAcceptVsock:[0-9]+: accept4 failed 110\s*',text))
    preboot_timeout = not script_preparation and text.strip() == 'finite_desktop_deadline_exceeded; no data query retry'
    if not known and not preboot_timeout:
        raise ValueError('Unreviewed unstaged error; operator replay refused')
    with closing(_connect(root)) as con:
        attempt = con.execute('SELECT * FROM desktop_attempts WHERE attempt_id=?', (active,)).fetchone()
    if (attempt is None or attempt['task_id'] != task['task_id'] or attempt['state'] != 'unknown_outcome'
            or not attempt['finished_at_utc']
            or attempt['request_path'] != str(prepared.resolve().relative_to(root.resolve()))
            or attempt['raw_path'] != str(raw.relative_to(root))):
        raise ValueError('Exact registered unknown interop attempt required')
    progress = root / 'progress' / (active + '.json.progress.json')
    if progress.exists() or progress.is_symlink():
        if progress.is_symlink() or not progress.is_file() or progress.stat().st_size > 4096:
            raise ValueError('Bounded original initialization progress required')
        value = _read_private(progress, root / 'progress', task['task_id'])
        # DesktopBridge writes this display-only placeholder BEFORE launching
        # Windows. Its presence cannot make every WSL launch failure permanently
        # unrecoverable. Later native progress remains a reconciliation barrier;
        # even this placeholder does not prove the original query was unsent.
        if (set(value) != {'contract', 'task_id', 'attempt_id', 'stage', 'observed_at_utc'}
                or value.get('contract') != 'tej_native_readback_progress_v1'
                or value.get('task_id') != task['task_id'] or value.get('attempt_id') != active
                or value.get('stage') != 'initializing_runtime'):
            raise ValueError('Native or unreviewed progress requires original result recovery')
        source_operation_clock(value['observed_at_utc'],
            datetime.fromisoformat(attempt['started_at_utc']), datetime.fromisoformat(attempt['finished_at_utc']))
    if preboot_timeout:
        _preboot_transport_timeout(root, dict(attempt))
    return diagnostic


def interrupted_stage_write_proof(root: Path, task: dict, request: dict, prepared: Path) -> dict:
    """Recognize a failed legacy stage write without rewriting unknown evidence.

    This is eligibility for an explicitly authorized replay, NOT a new negative
    source receipt. Bind the diagnostic callsite to the attempt's immutable
    script, rather than today's checkout or merely an empty JSON document.
    """
    from downloader.tej_history import DesktopBridge
    active = task.get('active_attempt_id')
    if (not isinstance(active, str)
            or not re.fullmatch(re.escape(task['task_id']) + r'-[0-9a-f]{32}', active)
            or prepared.resolve() != (root / 'requests' / (active + '.json')).resolve()):
        raise ValueError('Exact interrupted stage attempt required')
    original = _read_private(prepared, root / 'requests', task['task_id'])
    if (not prepared_request_matches(original, request, task)
            or original.get('query_attempt_id') != active):
        raise ValueError('Interrupted stage request scope differs')
    raw = root / 'raw' / (active + '.json')
    stage = raw.with_suffix('.json.stage.json')
    if (stage.is_symlink() or not stage.is_file() or stage.stat().st_size != 0
            or any(p.exists() for p in (raw, raw.with_suffix('.json.outcome.json')))):
        raise ValueError('Exact empty failed stage and no source result required')
    diagnostic = root / 'diagnostics' / (active + '.txt')
    if diagnostic.is_symlink() or not diagnostic.is_file() or diagnostic.stat().st_size > 4096:
        raise ValueError('Bounded interrupted write diagnostic required')
    lines = diagnostic.read_text(encoding='utf-8-sig').splitlines()
    match = re.fullmatch(
        r'at <ScriptBlock>, [A-Za-z]:\\Users\\[^\\\r\n]+\\AppData\\Local\\StockAgent\\'
        r'TEJSmartWizard\\worker-[0-9a-f]{32}\\bridge\.ps1: line ([1-9][0-9]*)',
        lines[1] if len(lines) == 3 else '')
    if (not match or lines[0] != 'Exception calling "WriteAllText" with "3" argument(s): "The operation was canceled."'
            or lines[2] != 'at <ScriptBlock>, <No file>: line 1'):
        raise ValueError('Unreviewed interrupted write diagnostic')
    manifest = root / 'launches' / (active + '.bridge.json')
    if not manifest.is_file():
        raise ValueError('Original immutable bridge manifest required')
    # Existing-manifest branch is read-only and validates both SHA256 bindings.
    release, digest = DesktopBridge.bound_script_release(root, active, prepared)
    code = release.read_text(encoding='utf-8-sig').splitlines()
    index = int(match[1]) - 1
    legacy_write = "[IO.File]::WriteAllText(($Output+'.stage.json'),($stage|ConvertTo-Json -Depth 5 -Compress),[Text.UTF8Encoding]::new($false))"
    preview = '[TejBridgeNative]::BeginPreviewDefaultAction($ExpectedWindow,$previewButton)'
    if (not 0 <= index < len(code) or code[index].strip() != legacy_write
            or sum(line.strip() == preview for line in code) != 1):
        raise ValueError('Diagnostic is not the original pre-Preview stage writer')
    following = [line.strip() for line in code[index+1:index+9]
                 if line.strip() and not line.lstrip().startswith('#')]
    if following[:4] != ['$querySubmissionPossible=$true',
            '$flowTimings.scope_preparation_seconds=$scopeClock.Elapsed.TotalSeconds',
            '$queryClock=[Diagnostics.Stopwatch]::StartNew()', preview]:
        raise ValueError('Unreviewed original stage/submission boundary')
    with closing(_connect(root)) as con:
        attempt = con.execute('SELECT * FROM desktop_attempts WHERE attempt_id=?', (active,)).fetchone()
    if (attempt is None or attempt['task_id'] != task['task_id'] or attempt['state'] != 'unknown_outcome'
            or not attempt['finished_at_utc']
            or attempt['request_path'] != str(prepared.relative_to(root))
            or attempt['raw_path'] != str(raw.relative_to(root))):
        raise ValueError('Exact finished interrupted attempt required')
    progress = root / 'progress' / (active + '.json.progress.json')
    progress_digest = None
    if progress.exists():
        value = _read_private(progress, root / 'progress', task['task_id'])
        if (set(value) != {'contract', 'task_id', 'attempt_id', 'stage', 'observed_at_utc'}
                or value.get('contract') != 'tej_native_readback_progress_v1'
                or value.get('task_id') != task['task_id'] or value.get('attempt_id') != active
                or value.get('stage') != 'preparing_scope'):
            raise ValueError('Post-submission or unreviewed progress requires retained result recovery')
        source_operation_clock(value['observed_at_utc'],
            datetime.fromisoformat(attempt['started_at_utc']), datetime.fromisoformat(attempt['finished_at_utc']))
        progress_digest = hashlib.sha256(progress.read_bytes()).hexdigest()
    return {'contract': INTERRUPTED_STAGE_CONTRACT,
            'original_stage_path': str(stage.relative_to(root)),
            'original_stage_sha256': hashlib.sha256(stage.read_bytes()).hexdigest(),
            'original_diagnostic_path': str(diagnostic.relative_to(root)),
            'original_diagnostic_sha256': hashlib.sha256(diagnostic.read_bytes()).hexdigest(),
            'original_bridge_sha256': digest, 'original_callsite_line': index + 1,
            'original_preparation_progress_sha256': progress_digest}


def unstaged_native_exit_proof(root: Path, task: dict, request: dict, prepared: Path) -> dict:
    """Bind a completed transport and the original atomic pre-Preview boundary."""
    from downloader.tej_history import DesktopBridge
    from downloader.tej_windows_transport import CONTRACT as TRANSPORT_CONTRACT

    active = task.get('active_attempt_id')
    task_id = task['task_id']
    if (not isinstance(active, str) or not re.fullmatch(re.escape(task_id) + r'-[0-9a-f]{32}', active)
            or prepared != root / 'requests' / (active + '.json') or task.get('receipt_path')):
        raise ValueError('Exact unadopted native attempt required')
    original = _read_private(prepared, root / 'requests', task_id)
    if not prepared_request_matches(original, request, task) or original.get('query_attempt_id') != active:
        raise ValueError('Original native request scope differs')
    _, bridge_sha = DesktopBridge.bound_script_release(root, active, prepared)
    # This release atomically publishes the stage before its only Preview call,
    # and never removes the published stage. Empty stderr alone proves nothing.
    if bridge_sha != NATIVE_PREVIEW_STAGE_RELEASE:
        raise ValueError('Native release has no reviewed durable Preview boundary')
    raw = root / 'raw' / prepared.name
    diagnostic = root / 'diagnostics' / (active + '.txt')
    if (any(p.exists() or p.is_symlink() for p in
            (raw, raw.with_suffix('.json.stage.json'), raw.with_suffix('.json.outcome.json')))
            or diagnostic.is_symlink() or not diagnostic.is_file() or diagnostic.stat().st_size != 0):
        raise ValueError('Native exit requires the original empty diagnostic and no source artifacts')

    progress_path = root / 'progress' / (prepared.name + '.progress.json')
    transport_path = root / 'progress' / (prepared.name + '.transport.json')
    progress = _read_private(progress_path, root / 'progress', task_id)
    transport = _read_private(transport_path, root / 'progress', task_id)
    request_sha = hashlib.sha256(prepared.read_bytes()).hexdigest()
    if (progress.get('contract') != 'tej_native_readback_progress_v1'
            or progress.get('stage') != 'preparing_scope'
            or progress.get('scope_phase') != 'date_selection_and_verification'
            or transport.get('contract') != 'tej_monotonic_guarded_transport_timing_v1'
            or transport.get('request_sha256') != request_sha or transport.get('launches') != 1
            or any(record.get('task_id') != task_id or record.get('attempt_id') != active
                   for record in (progress, transport))):
        raise ValueError('Original date preparation and single completed transport required')

    launches = root / 'launches'
    permits = list(launches.glob(active + '-*.permit'))
    if len(permits) != 1 or permits[0].is_symlink() or not permits[0].is_file() or permits[0].stat().st_size != 32:
        raise ValueError('Single exact original transport permit required')
    permit = permits[0]
    prefix = re.fullmatch(re.escape(active) + r'-0-([0-9a-f]{32})', permit.stem)
    ready = permit.with_suffix('.ready.json')
    if (prefix is None or permit.read_bytes() != prefix[1].encode('ascii')
            or _read_private(ready, launches, task_id) != {
                'contract': TRANSPORT_CONTRACT, 'token': prefix[1], 'request_sha256': request_sha}):
        raise ValueError('Original launch admission does not match the request')

    with closing(_connect(root)) as con:
        attempt = con.execute('SELECT * FROM desktop_attempts WHERE attempt_id=?', (active,)).fetchone()
        traffic = con.execute('SELECT action,state FROM traffic WHERE started_at_utc=? LIMIT 2',
                              (task['attempted_at_utc'],)).fetchall()
    if (attempt is None or attempt['task_id'] != task_id or attempt['state'] != 'unknown_outcome'
            or not attempt['finished_at_utc'] or attempt['request_path'] != str(prepared.relative_to(root))
            or attempt['raw_path'] != str(raw.relative_to(root))
            or [tuple(row) for row in traffic] != [('download', 'failed')]):
        raise ValueError('Exact finished failed transport attempt required')
    started = datetime.fromisoformat(attempt['started_at_utc'])
    finished = datetime.fromisoformat(attempt['finished_at_utc'])
    transport_finished = datetime.fromisoformat(transport['observed_at_utc'])
    if not started <= transport_finished <= finished <= datetime.now(UTC):
        raise ValueError('Completed native transport clock differs from the attempt')
    source_operation_clock(progress.get('observed_at_utc'), started, transport_finished)

    return {'contract': 'exact_unstaged_native_exit_authorized_replay_v1', 'bridge_sha256': bridge_sha,
            'original_evidence_sha256': {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in (prepared, diagnostic, progress_path, transport_path, ready, permit)},
            'original_outcome': 'unknown_retained_not_claimed_unsent'}


def retry_unknown_download(root: Path, task_id: str, bridge, prepared: Path, *,
                           allow_unstaged_interop: bool = False,
                           allow_unstaged_script_preparation: bool = False,
                           allow_orphaned_desktop_loss: bool = False,
                           allow_orphaned_worker_loss: bool = False,
                           allow_retained_preview_preservation: bool = False,
                           allow_interrupted_stage_write: bool = False,
                           allow_unstaged_native_exit: bool = False,
                           standing_authorization: dict | None = None) -> dict:
    """Canonical one-shot replay, with manual or bounded standing user authority.

    Caller owns the canonical dataset lock. Standing authority must match the
    installed runtime policy and persistent budget. A stable UI never proves
    that the original request was uncharged. New results require new receipts.
    """
    from downloader.tej_history import connect, run_one, task_request
    with closing(connect(root)) as con:
        row = con.execute('SELECT * FROM tasks WHERE task_id=?', (task_id,)).fetchone()
        if (row is None or row['kind'] != 'download' or row['state'] != 'blocked'
                or row['last_error_code'] != 'unknown_outcome_no_auto_retry'
                or con.execute("SELECT 1 FROM tasks WHERE state='running' OR (state='blocked' AND "
                               "last_error_code='unknown_outcome_no_auto_retry' AND task_id!=?) LIMIT 1",
                               (task_id,)).fetchone()):
            raise ValueError('One exact quiescent unknown download required')
    task = dict(row)
    request = task_request(root, task)
    automatic = standing_authorization is not None
    snapshot = request.get('source_key_mode') == 1
    if automatic:
        with closing(connect(root)) as con:
            saved = con.execute("SELECT value FROM meta WHERE key='runtime_policy'").fetchone()
            installed = json.loads(saved[0]).get('authorized_unknown_replay') if saved else None
            if (installed is None or installed != standing_authorization
                    or authorized_replay_policy({'automation': {'authorized_unknown_replay': installed}}) != installed):
                raise ValueError('Current standing replay grant required')
            window = authorized_replay_window(con, task, installed, datetime.now(UTC))
            if not window['allowed']:
                raise ValueError('Standing replay cooldown/budget not due')
        original = _read_private(prepared, root / 'requests', task_id)
        if (not prepared_request_matches(original, request, task)
                or original.get('query_attempt_id') != task.get('active_attempt_id')
                or (root / 'raw' / (task['active_attempt_id'] + '.json')).exists()):
            raise ValueError('Reconcile exact saved response before any authorized replay')
    modes = (allow_unstaged_interop, allow_unstaged_script_preparation,
             allow_orphaned_desktop_loss, allow_orphaned_worker_loss, allow_interrupted_stage_write,
             allow_unstaged_native_exit)
    if any(type(mode) is not bool for mode in modes) or sum(modes) > 1:
        raise ValueError('Explicit operator replay mode required')
    if allow_unstaged_native_exit and not automatic:
        raise ValueError('Unstaged native exit requires the standing replay authority')
    if (type(allow_retained_preview_preservation) is not bool
            or allow_retained_preview_preservation and not allow_orphaned_worker_loss):
        raise ValueError('Retained Preview preservation requires explicit worker-loss replay')
    unstaged=any(modes)
    interrupted = native_exit = diagnostic = None
    if allow_interrupted_stage_write:
        interrupted = interrupted_stage_write_proof(root, task, request, prepared)
        diagnostic = root / interrupted['original_diagnostic_path']
    elif allow_orphaned_desktop_loss:
        from downloader.tej_startup import orphan_desktop_loss_proof
        diagnostic = orphan_desktop_loss_proof(root, task, request, prepared)
    elif allow_orphaned_worker_loss:
        from downloader.tej_startup import surviving_desktop_worker_loss_proof
        diagnostic = surviving_desktop_worker_loss_proof(root, task, request, prepared)
    elif allow_unstaged_native_exit:
        native_exit = unstaged_native_exit_proof(root, task, request, prepared)
    else:
        diagnostic = unstaged_interop_diagnostic(root, task, request, prepared,
            script_preparation=allow_unstaged_script_preparation) if unstaged else None
    stage_path = None
    if not unstaged:
        _, stage_path = query_stage(root, task, request, prepared)
    checked = datetime.now(UTC)
    payload, output, _ = bridge.execute(root, {**task, 'request_json':json.dumps({**request, 'action':'inspect_query_runtime'})})
    if automatic:
        source_operation_clock(payload.get('observed_at_utc'),checked,datetime.now(UTC))
        if (_read_private(output, root / 'raw', task_id) != payload):
            raise ValueError('Fresh exact owned no-query readback required for standing replay')
    expected_true = ('vendor_notices_absent', 'source_binding_stable', 'source_selectors_enabled',
                     'company_group_enabled', 'source_binding_unchanged')
    if not snapshot and not unstaged:
        expected_true += ('date_group_enabled',)
    if not unstaged:
        expected_true += ('binding_matches_failed_plan',)
    expected_false = ('market_data_query_submitted', 'date_text_input_sent', 'query_button_invoked',
                      'source_rows_adopted', 'credentials_read')
    if (payload.get('contract_version') != 4 or payload.get('action') != 'inspect_query_runtime'
            or payload.get('task_id') != task_id or payload.get('provider') != 'tej_smart_wizard'
            or any(payload.get(k) != request.get(k) for k in ('type', 'smart_id', 'table'))
            or any(payload.get(k) is not True for k in expected_true)
            or any(payload.get(k) is not False for k in expected_false)):
        raise ValueError('Unverified current desktop context; unknown barrier preserved')
    fields = payload.get('current_field_lists', [])
    axes = payload.get('current_query_axes', [])
    button = payload.get('preview_button', {})
    role_state = button.get('accessible_role_state')
    texts = [x.get('native_text') for x in payload.get('date_input_controls', [])
             if re.fullmatch(r'\d{4}/\d{2}/\d{2}', str(x.get('native_text')))]
    if not unstaged and (len(fields) != 2 or fields[-1].get('items') != request['fields'] or len(axes) != 6
            or axes[3].get('items') != request['company_labels']
            or payload.get('source_key_mode') != request.get('source_key_mode', 2)
            or not snapshot and (axes[-1].get('items') != request['date_labels']
                or sorted(texts) != sorted([request['start'].replace('-', '/'), request['end'].replace('-', '/')]))
            or button.get('enabled') is not True or button.get('visible') is not True
            or not isinstance(role_state, list) or len(role_state) != 2
            or role_state[0] != 43 or button.get('default_action') != 'Press'):
        raise ValueError('Exact current query axes/button required; unknown barrier preserved')
    if unstaged and (button.get('enabled') is not True or button.get('visible') is not True
            or not isinstance(role_state, list) or len(role_state) != 2 or role_state[0] != 43
            or button.get('default_action') != 'Press' or payload.get('source_key_mode') not in (1, 2, 3)):
        raise ValueError('Exact idle owned query button required; unknown barrier preserved')
    preservation = None
    if allow_orphaned_worker_loss:
        # A missing stage cannot bind an existing Preview to this attempt.
        # Never overwrite retained source values to manufacture liveness.
        original_owner = json.loads(diagnostic.read_text(encoding='utf-8-sig'))['worker']
        original_start = datetime.fromisoformat(original_owner['observed_at_utc'])
        process_start = datetime.fromisoformat(payload['owned_desktop_process_start_utc'].replace('Z','+00:00'))
        if process_start.tzinfo is None or original_start.tzinfo is None or process_start > original_start:
            raise ValueError('Surviving desktop birth must predate the original worker claim')
        grids = payload.get('current_preview_grids')
        if (not isinstance(grids, list) or len(grids) > 16
                or any(not isinstance(grid, dict)
                       or not isinstance(grid.get('native_shape'), list)
                       or len(grid['native_shape']) != 2
                       or any(type(n) is not int or n < 0 for n in grid['native_shape']) for grid in grids)):
            raise ValueError('Retained or unverified Preview requires reconciliation before worker-loss replay')
        if any(grid['native_shape'][0] > 1 for grid in grids):
            if not allow_retained_preview_preservation:
                raise ValueError('Retained or unverified Preview requires reconciliation before worker-loss replay')
            from downloader.tej_unbound_preview import preserve_surviving_preview
            try:
                preservation = preserve_surviving_preview(root, task, request, bridge, payload)
            except ValueError as exc:
                raise ValueError(f'Retained Preview requires reconciliation: {exc}') from exc
        surviving_desktop_worker_loss_proof(root, task, request, prepared)
    if interrupted is not None and interrupted_stage_write_proof(root, task, request, prepared) != interrupted:
        raise ValueError('Interrupted stage evidence changed during fresh readback')
    if native_exit is not None and (payload.get('current_preview_grids') != []
            or unstaged_native_exit_proof(root, task, request, prepared) != native_exit):
        raise ValueError('Retained Preview or changed native exit evidence requires review')
    initialization_progress = preboot_timeout = None
    if allow_unstaged_interop or allow_unstaged_script_preparation:
        # Recheck after native inspection, keeping the original telemetry and
        # diagnostic immutable and independently bound to the replay audit.
        unstaged_interop_diagnostic(root, task, request, prepared,
            script_preparation=allow_unstaged_script_preparation)
        progress = root / 'progress' / (task['active_attempt_id'] + '.json.progress.json')
        if progress.exists():
            initialization_progress = {'path': str(progress.relative_to(root)),
                'sha256': hashlib.sha256(progress.read_bytes()).hexdigest(),
                'basis': 'prelaunch_display_telemetry_not_unsent_proof'}
        if diagnostic.read_text(encoding='utf-8-sig').strip() == 'finite_desktop_deadline_exceeded; no data query retry':
            with closing(connect(root)) as con:
                attempt = dict(con.execute('SELECT * FROM desktop_attempts WHERE attempt_id=?',
                                           (task['active_attempt_id'],)).fetchone())
            preboot_timeout = _preboot_transport_timeout(root, attempt)
    authorization = uuid.uuid4().hex
    audit_path = root / 'operator_replays' / (task_id + '-' + authorization + '.json')
    audit = {'contract':AUTHORIZED_REPLAY_CONTRACT if automatic else OPERATOR_REPLAY_CONTRACT,
             'authorization_id':authorization, 'task_id':task_id,
             'observed_at_utc':datetime.now(UTC).isoformat(), 'original_attempted_at_utc':task['attempted_at_utc'],
             'original_request_path':str(prepared.resolve().relative_to(root.resolve())),
             'original_request_sha256':hashlib.sha256(prepared.read_bytes()).hexdigest(),
             'original_stage_path':str(stage_path.relative_to(root)) if stage_path else None,
             'original_stage_sha256':hashlib.sha256(stage_path.read_bytes()).hexdigest() if stage_path else None,
             'unstaged_interop_replay_explicitly_authorized':allow_unstaged_interop,
             'unstaged_script_preparation_replay_explicitly_authorized':allow_unstaged_script_preparation,
             'orphaned_desktop_loss_replay_authorized':allow_orphaned_desktop_loss,
             'surviving_desktop_dead_worker_replay_authorized':allow_orphaned_worker_loss,
             'retained_unbound_preview_preservation':preservation,
             'interrupted_stage_write_replay_proof':interrupted,
             'unstaged_native_exit_replay_proof':native_exit,
             'original_initialization_progress':initialization_progress,
             'original_preboot_transport_timeout':preboot_timeout,
             'original_launch_diagnostic_path':str(diagnostic.relative_to(root)) if diagnostic else None,
             'original_launch_diagnostic_sha256':hashlib.sha256(diagnostic.read_bytes()).hexdigest() if diagnostic else None,
             'readback_path':str(output.relative_to(root)), 'readback_sha256':hashlib.sha256(output.read_bytes()).hexdigest(),
             'original_outcome':'unknown_retained_not_claimed_unsent', 'automatic_retry':automatic,
             'standing_authorization':standing_authorization,
             'possible_additional_provider_usage':True, 'source_rows_adopted':False}
    atomic_write_json(audit_path, audit)
    with closing(connect(root)) as con, con:
        current = dict(con.execute('SELECT * FROM tasks WHERE task_id=?', (task_id,)).fetchone())
        if current != task:
            raise ValueError('Task changed during operator inspection; no new query')
        con.execute('INSERT INTO desktop_replays VALUES(?,?,?,?,?,?,?)',
                    (authorization, task_id, task['attempted_at_utc'], str(audit_path.relative_to(root)),
                     hashlib.sha256(audit_path.read_bytes()).hexdigest(), None, None))
    result = run_one(root, bridge, retry_authorization_id=authorization)
    with closing(connect(root)) as con, con:
        con.execute('UPDATE desktop_replays SET outcome=? WHERE authorization_id=?', (result, authorization))
    return {'state':result, 'operator_replay':not automatic, 'automatic_retry':automatic,
            'original_unknown_evidence_retained':True, 'authorization_id':authorization}
