"""Authorize a private rclone candidate and verify old recovery files before promotion."""

from __future__ import annotations

from base64 import urlsafe_b64encode
from configparser import ConfigParser
from contextlib import ExitStack
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
from io import StringIO
import json
import os
from pathlib import Path
import re
import secrets
import stat
import time
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen

from stockagent.data_sync import drive_migration_spool as spool
from stockagent.data_sync.desync_snapshots import SnapshotError, _canonical_json_bytes, atomic_write_bytes
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.packed_snapshots import PackedPublicationBusy, _try_publication_lock, _validate_hash

CONTRACT = 'stockagent.drive_oauth_cutover.v1'
SCOPES = 'drive.readonly,drive.file'
CLIENT_JSON = Path('/mnt/c/Users/agari/Downloads/stockagent-drive-oauth.json')
CLIENT_ID = re.compile(r'[a-zA-Z0-9_-]+\.apps\.googleusercontent\.com')
IDENTIFIER = re.compile(r'[a-zA-Z0-9_-]{10,160}')
SCOPES_HTTPS = tuple('https://www.googleapis.com/auth/'+scope for scope in SCOPES.split(','))
PORT = 53682


def _write(path, value):
    atomic_write_bytes(path, _canonical_json_bytes(value), mode=0o600)


def _directory(state):
    root = state/'oauth-dedicated'
    root.mkdir(mode=0o700, exist_ok=True)
    info = root.lstat()
    if root.resolve() != root or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise SnapshotError('Dedicated OAuth state is not private')
    return root


def status(root, stage, **fields):
    _write(root/'status.json', {'contract':CONTRACT+'.status','stage':stage,
                               'observed_at_epoch':time.time(), **fields})


def _anchor(root, name):
    value = spool.document(root/'folder.json', maximum=4096)
    folder = value.get('folder_id')
    if (value.get('contract') != CONTRACT+'.folder' or value.get('name') != name
            or not isinstance(folder, str) or not IDENTIFIER.fullmatch(folder)):
        raise SnapshotError('Dedicated OAuth staging folder anchor differs')
    return folder


def candidate(root, alias, name):
    path = root/'candidate.conf'
    if not path.is_file() and not path.is_symlink():
        return None
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1
            or info.st_mode & 0o077 or path.resolve() != path):
        raise SnapshotError('Dedicated Drive credential is not private')
    parser = ConfigParser(interpolation=None)
    parser.read_string(read_stable_bytes(path, maximum=64*1024).decode())
    if parser.defaults() or parser.sections() != [alias]:
        raise SnapshotError('Dedicated Drive credential contains unexpected remotes')
    cfg = parser[alias]
    if (set(cfg)-{'type','scope','client_id','client_secret','root_folder_id','token','team_drive'}
            or cfg.get('type') != 'drive' or cfg.get('scope') != SCOPES
            or cfg.get('root_folder_id') != _anchor(root, name) or cfg.get('team_drive')
            or not CLIENT_ID.fullmatch(cfg.get('client_id',''))
            or not re.fullmatch(r'[a-zA-Z0-9_-]+', cfg.get('client_secret',''))):
        raise SnapshotError('Dedicated Drive credential differs from the pinned OAuth request')
    return path,cfg


def _fingerprint(cfg):
    token = json.loads(cfg.get('token','{}'))
    refresh = token.get('refresh_token') if isinstance(token, dict) else None
    if not isinstance(refresh,str) or not refresh:
        return None
    return spool.identity([cfg[key] for key in ('client_id','client_secret','scope','root_folder_id')]+[refresh])


def approved_config(path, alias):
    if not path.is_file():
        return None
    info = path.lstat()
    if (path.resolve() != path or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or info.st_uid != os.geteuid() or info.st_mode & 0o077):
        raise SnapshotError('Drive OAuth configuration is not an enrolled private file')
    parser = ConfigParser(interpolation=None)
    parser.read_string(read_stable_bytes(path, maximum=64*1024).decode())
    if (parser.defaults() or parser.sections() != [alias]
            or parser[alias].get('type') != 'drive' or parser[alias].get('scope') != 'drive.file'):
        raise SnapshotError('Drive enrollment is outside the staging-only configuration')
    cfg = parser[alias]
    return (path, cfg) if cfg.get('token') else None


def enroll_quota_project(state, name, project):
    """Keep the approved OAuth client and nominate a project for formal verification."""
    if not isinstance(project, str) or not spool.QUOTA_PROJECT_ID.fullmatch(project):
        raise SnapshotError('Invalid Google Cloud quota project')
    root = _directory(state)
    with _try_publication_lock(root/'verification.lock'):
        if (root/'active.json').exists():
            raise SnapshotError('A verified Drive transport is already active')
        _write(root/'quota-project.json', {'contract':CONTRACT+'.quota_project',
            'project_id':project, 'folder_id':_anchor(root, name)})


def _candidate_drive(state, root, alias, name, binary, mode):
    if mode == 'client':
        options = candidate(root, alias, name)
        if options is None:
            return None
        path, cfg = options
        identity = _fingerprint(cfg)
        if not identity:
            return None
        return spool.RcloneDrive(binary, path, alias, name, pinned_root=True, generation=identity)
    if mode != 'quota_project':
        raise SnapshotError('Unknown Drive credential transport mode')
    intent = spool.document(root/'quota-project.json', maximum=4096)
    folder = _anchor(root, name)
    project = intent.get('project_id')
    if (intent.get('contract') != CONTRACT+'.quota_project' or intent.get('folder_id') != folder
            or not isinstance(project, str) or not spool.QUOTA_PROJECT_ID.fullmatch(project)):
        raise SnapshotError('Drive quota project enrollment differs from its original folder')
    options = approved_config(state/'rclone-drive.conf', alias)
    if options is None:
        raise SnapshotError('The approved Drive credential is unavailable')
    path, cfg = options
    token = json.loads(cfg['token'])
    refresh = token.get('refresh_token') if isinstance(token, dict) else None
    if not isinstance(refresh, str) or not refresh or cfg.get('team_drive'):
        raise SnapshotError('The approved My Drive credential cannot refresh')
    identity = spool.identity([mode, project, folder, cfg.get('client_id'), cfg.get('client_secret'), refresh])
    return spool.RcloneDrive(binary, path, alias, name, pinned_root=True, generation=identity,
                            root_folder_id=folder, quota_project=project)


def active(state, alias, name, binary):
    root = state/'oauth-dedicated'
    receipt = root/'active.json'
    if not receipt.is_file():
        return None
    observed = spool.document(receipt, maximum=16384)
    if observed.get('contract') != CONTRACT+'.active':
        raise SnapshotError('Active dedicated OAuth receipt lost its configuration')
    drive = _candidate_drive(state, root, alias, name, binary, observed.get('mode','client'))
    if (drive is None or observed.get('credential_identity') != drive.generation
            or observed.get('folder_id') != _anchor(root, name)):
        raise SnapshotError('Active dedicated OAuth credential generation changed')
    return drive


def handoff_wait(state):
    root = state/'oauth-dedicated'
    path = root/'status.json'
    if not path.is_file() or (root/'active.json').is_file():
        return False
    data = spool.document(path,maximum=4096)
    stamp = data.get('observed_at_epoch')
    return (data.get('contract') == CONTRACT+'.status' and data.get('stage') == 'waiting_handoff'
            and type(stamp) in {int,float} and 0 <= time.time()-stamp < 150)


def _google_token(cfg, code, verifier, redirect):
    form = urlencode({'client_id':cfg['client_id'],'client_secret':cfg['client_secret'],
                       'code':code,'code_verifier':verifier,'redirect_uri':redirect,
                       'grant_type':'authorization_code'}).encode()
    with urlopen(Request('https://oauth2.googleapis.com/token',data=form),timeout=25) as response:
        value = json.loads(response.read(64*1024+1))
    scopes = value.get('scope')
    expires = value.get('expires_in')
    if (not all(isinstance(value.get(key),str) and value[key] for key in ('access_token','refresh_token','token_type'))
            or value.get('token_type','').lower() != 'bearer' or type(expires) is not int or expires <= 0
            or scopes is not None and (not isinstance(scopes,str) or set(scopes.split()) != set(SCOPES_HTTPS))):
        raise SnapshotError('Google did not grant both requested Drive permissions and offline access')
    return {**{key:value[key] for key in ('access_token','refresh_token','token_type')},
            'expiry':datetime.fromtimestamp(time.time()+expires,timezone.utc).isoformat()}


def _loopback_token(cfg):
    nonce = secrets.token_urlsafe(32)
    verifier = secrets.token_urlsafe(64)
    challenge = urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b'=').decode()
    redirect = f'http://127.0.0.1:{PORT}/'
    query = urlencode({'client_id':cfg['client_id'], 'redirect_uri':redirect, 'response_type':'code',
        'scope':' '.join(SCOPES_HTTPS),'access_type':'offline','prompt':'consent','state':nonce,
        'code_challenge':challenge,'code_challenge_method':'S256'})
    login = 'https://accounts.google.com/o/oauth2/v2/auth?'+query
    result = {}

    class Callback(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass  # Never log the authorization code or state from the request URL.

        def reply(self, code, message):
            body = message.encode()
            self.send_response(code)
            self.send_header('Content-Type','text/plain; charset=utf-8')
            self.send_header('Cache-Control','no-store')
            self.send_header('Referrer-Policy','no-referrer')
            self.send_header('Content-Length',str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            target = urlsplit(self.path)
            if self.headers.get('Host') not in {f'127.0.0.1:{PORT}',f'localhost:{PORT}'}:
                self.reply(400,'Invalid local callback')
                return
            try:
                params = parse_qs(target.query,max_num_fields=12)
                state, = params.get('state',[])
            except ValueError:
                self.reply(404,'Unknown authorization request')
                return
            if not secrets.compare_digest(state,nonce):
                self.reply(400,'Invalid authorization state')
                return
            if target.path == '/auth':
                self.send_response(302)
                self.send_header('Location',login)
                self.send_header('Cache-Control','no-store')
                self.send_header('Referrer-Policy','no-referrer')
                self.end_headers()
                return
            if target.path != '/':
                self.reply(404,'Unknown authorization request')
                return
            try:
                code, = params.get('code',[])
                result['token'] = _google_token(cfg,code,verifier,redirect)
            except (OSError, ValueError, SnapshotError):
                result['denied'] = True
                self.reply(400,'Google Drive 授權未完成。請回到 StockAgent 重試。')
                return
            self.reply(200,'Google Drive 已授權。StockAgent 正在檢查原資料夾和還原索引。')

    with HTTPServer(('127.0.0.1',PORT),Callback) as server:
        server.timeout = 1
        end = time.monotonic()+15*60
        print(redirect+'auth?state='+nonce,flush=True)
        while not result and time.monotonic()<end:
            server.handle_request()
    if 'token' not in result:
        raise SnapshotError('Google authorization did not return a reusable credential')
    return result['token']


def authorize(state, alias, name, credentials=CLIENT_JSON):
    """Enroll the Desktop app through Google PKCE without writing secrets to logs."""
    root = _directory(state)
    with _try_publication_lock(root/'authorization.lock'):
        if (root/'active.json').is_file():
            raise SnapshotError('Dedicated OAuth is already active')
        document = json.loads(read_stable_bytes(credentials, maximum=64*1024))
        installed = document.get('installed') if isinstance(document,dict) else None
        if (not isinstance(installed,dict) or not CLIENT_ID.fullmatch(str(installed.get('client_id','')))
                or not re.fullmatch(r'[a-zA-Z0-9_-]+',str(installed.get('client_secret','')))):
            raise SnapshotError('Use the downloaded Google Desktop app OAuth JSON')
        path = root/'candidate.conf'
        options = candidate(root, alias, name)
        if options is not None and options[1].get('client_id') == installed['client_id'] and _fingerprint(options[1]):
            print('StockAgent dedicated OAuth is already authorized and awaiting verification.', flush=True)
            return
        parser = ConfigParser(interpolation=None)
        parser[alias] = {'type':'drive','scope':SCOPES,'client_id':installed['client_id'],
                         'client_secret':installed['client_secret'],'root_folder_id':_anchor(root,name)}
        def save_config():
            output = StringIO()
            parser.write(output)
            atomic_write_bytes(path, output.getvalue().encode(), mode=0o600)

        save_config()
        status(root, 'waiting_login')
        try:
            parser[alias]['token'] = json.dumps(_loopback_token(parser[alias]),separators=(',',':'))
        except (OSError,SnapshotError):
            status(root, 'login_incomplete')
            raise
        save_config()
        status(root, 'authorized')
        print('StockAgent dedicated OAuth authorized. The migration owner will verify the original folder.', flush=True)


def recovery_objects(state, base, folder, folder_id=None):
    """Union exact committed IDs, including uploaded bytes whose version index is pending."""
    rows = {}

    def add(value, *, readback=False, carrier=False, by_id=False):
        remote, identifier = value.get('remote'),value['file_id']
        fixed = value.get('carrier') or value
        length = fixed['bytes']
        if (not by_id and (not isinstance(remote,str) or not remote.startswith(folder+'/'))
                or not isinstance(identifier,str) or not IDENTIFIER.fullmatch(identifier)
                or type(length) is not int or length < 0):
            raise SnapshotError('OAuth cutover recovery evidence scope differs')
        digest = _validate_hash(fixed['sha256'],'Drive recovery object')
        if readback and length > spool.MAX_CONTROL_BYTES:
            raise SnapshotError('OAuth cutover recovery index exceeds its review bound')
        name = 'file-id:'+identifier if by_id else remote
        row = {'remote':remote,'file_id':identifier,'bytes':length,'sha256':digest}
        if name in rows and any(rows[name][key] != value for key,value in row.items()):
            raise SnapshotError('OAuth cutover recovery evidence has conflicting file IDs')
        prior = rows.get(name,{})
        rows[name] = {**row,'readback':readback or prior.get('readback',False),
                      'carrier':carrier or prior.get('carrier',False)}

    for entry in sorted(base.glob('*/plan.json')):
        remote = entry.with_name('remote.json')
        if remote.is_file():
            proof = spool.document(remote)
            legacy = (folder_id is not None and proof.get('parent_id') == folder_id
                      and proof.get('independent_full_download') is True and 'remote' not in proof)
            if (proof.get('contract') != spool.CONTRACT+'.remote'
                    or not (legacy or spool.cloud_proof(proof,allow_provider_sha256=True))):
                raise SnapshotError('OAuth cutover encountered an unproved original carrier')
            alias = spool.recovery_alias(entry.parent, proof) if legacy else None
            add(alias or proof, carrier=True, by_id=legacy and alias is None)
        handoff = entry.with_name('D-handoff-remote.json')
        if handoff.is_file():
            add(spool.document(handoff), readback=True)
    direct = state/'direct-packs'
    for path in sorted((direct/'objects').glob('*/*.json')):
        proof = spool.document(path)
        if proof.get('contract') != 'stockagent.drive_direct_packs.v1.object' or proof.get('verification') != spool.PROVIDER_SHA256:
            raise SnapshotError('OAuth cutover encountered an unproved direct pack')
        add(proof)
    for path in sorted((direct/'completed').glob('*.json')):
        proof = spool.document(path)
        if proof.get('contract') != 'stockagent.drive_direct_packs.v1.complete':
            raise SnapshotError('OAuth cutover encountered an unproved restore index')
        add(proof, readback=True)
        index = spool.document(direct/'versions'/path.name)
        if index.get('manifest_sha256') != proof.get('manifest_sha256'):
            raise SnapshotError('OAuth cutover local restore index differs')
        for row in index['members']:
            add(row)
    if not any(row['readback'] for row in rows.values()):
        raise SnapshotError('OAuth cutover found no existing restore indexes')
    return rows


def _verify_objects(drive, rows, cached, report):
    raw = json.loads(drive._run('lsjson',drive.remote,'--recursive','--files-only','--fast-list',
                               '--hash','--hash-type','SHA-256','--drive-skip-shortcuts',timeout=120))
    if not isinstance(raw,list):
        raise SnapshotError('Drive candidate did not list the pinned staging folder')
    keys = {drive.remote_path(row['remote']).removeprefix(drive.remote): name
            for name,row in rows.items() if row['remote'] is not None}
    old_ids = {row['file_id']:name for name,row in rows.items() if row['remote'] is None}
    found = {}
    for item in raw:
        name = keys.get(item.get('Path')) or old_ids.get(item.get('ID'))
        if name is not None:
            if name in found:
                raise SnapshotError('Drive candidate found duplicate names for a fixed restore object')
            found[name] = item
    for name,row in rows.items():
        if name not in found:
            raise SnapshotError('Drive candidate cannot see every existing recovery file')
        if drive.verify_metadata(found[name],row) != row['file_id']:
            raise SnapshotError('Drive candidate found a different recovery file ID')
    complete = 0
    for name,row in rows.items():
        identity = spool.identity(row)
        if row['readback']:
            if identity not in cached:
                drive.readback(row['remote'],row)
                cached.add(identity)
            complete += 1
            report(len(rows),complete)
        elif row['carrier'] and identity not in cached:
            target = row['remote'] or drive.folder+'/'+found[name]['Path']
            path = drive.remote_path(target)
            if not drive._run('cat',path,'--head','1',timeout=45):
                raise SnapshotError('Drive candidate cannot read an existing archive')
            cached.add(identity)
    return complete


def advance(state, base, alias, name, binary):
    root = _directory(state)
    if (root/'active.json').is_file():
        current = active(state,alias,name,binary)
        accepted = spool.document(root/'active.json', maximum=16384)
        stage = 'active_quota_project' if accepted.get('mode') == 'quota_project' else 'active'
        if spool.document(root/'status.json', maximum=4096).get('stage') != stage:
            status(root, stage, verified_objects=accepted['verified_objects'],
                   verified_indexes=accepted['verified_indexes'])
        return current is not None
    with _try_publication_lock(root/'verification.lock'):
        mode = 'quota_project' if (root/'quota-project.json').is_file() else 'client'
        drive = _candidate_drive(state, root, alias, name, binary, mode)
        if drive is None:
            if not (root/'candidate.conf').exists():
                status(root,'waiting_credentials')
            elif not (root/'status.json').exists():
                status(root,'waiting_login')
            return False
        identity = drive.generation
        journal_path = root/'verification.json'
        prior = spool.document(journal_path) if journal_path.is_file() else {}
        same = prior.get('credential_identity') == identity
        if same and prior.get('retry_at_epoch',0) > time.time():
            return False
        cached = set(prior.get('readbacks',()) if same else ())
        canary = prior.get('canary') if same else None
        total = verified = 0

        def report(count, indexes):
            nonlocal total,verified
            total,verified = count,indexes
            status(root,'verifying',verified_objects=count,verified_indexes=indexes)

        try:
            folder_id = _anchor(root,name)
            rows = recovery_objects(state,base,drive.folder,folder_id)
            closure = spool.identity(rows)
            proof_at = prior.get('verified_at_epoch',0) if same else 0
            if same and prior.get('objects_sha256') == closure and time.time()-proof_at < 300:
                total,verified = len(rows),prior['verified_indexes']
            else:
                status(root,'verifying',total_objects=len(rows))
                verified = _verify_objects(drive,rows,cached,report)
                total,proof_at = len(rows),time.time()
            if canary is None:
                # A single owned test file confirms create permission at the
                # same parent. Keep a tiny checked receipt marker for recovery.
                payload = _canonical_json_bytes({'contract':CONTRACT+'.canary','request':identity})
                file = root/'write-probe.json'
                atomic_write_bytes(file,payload,mode=0o600)
                sealed = {'bytes':len(payload),'sha256':hashlib.sha256(payload).hexdigest()}
                target = drive.folder+'/stockagent-oauth-check-'+identity[:16]+'.json'
                status(root,'testing_write',verified_objects=len(rows),verified_indexes=verified)
                file_id = drive.upload_batch_member(file,target,sealed,pace_requests=True)
                canary = {'file_id':file_id,'sha256':sealed['sha256']}
            _write(journal_path,{'credential_identity':identity,'readbacks':sorted(cached),'canary':canary,
                                 'objects_sha256':closure,'verified_at_epoch':proof_at,'verified_indexes':verified})
            with ExitStack() as locks:
                if mode == 'client':
                    locks.enter_context(_try_publication_lock(root/'authorization.lock'))
                for lease in (state/'owner.lock',state/'direct-packs/owner.lock'):
                    locks.enter_context(_try_publication_lock(lease))
                current = _candidate_drive(state, root, alias, name, binary, mode)
                if (current is None or current.generation != identity
                        or recovery_objects(state,base,drive.folder,folder_id) != rows):
                    status(root,'waiting_handoff',verified_objects=len(rows),verified_indexes=verified)
                    return False
                accepted = {'contract':CONTRACT+'.active','credential_identity':identity, 'mode':mode,
                            'folder_id':_anchor(root,name),'objects_sha256':closure,
                            'verified_objects':len(rows),'verified_indexes':verified,'canary':canary,
                            'activated_at_epoch':time.time()}
                _write(root/'active.json',accepted)
            status(root, 'active_quota_project' if mode == 'quota_project' else 'active',
                   verified_objects=len(rows),verified_indexes=verified)
            return True
        except PackedPublicationBusy:
            status(root,'waiting_handoff',verified_objects=total,verified_indexes=verified)
        except (OSError, ValueError, KeyError, SnapshotError) as error:
            retry_at = time.time()+120
            reason = 'provider_limit' if isinstance(error,spool.DriveDeferred) else 'verification_pending'
            _write(journal_path,{'credential_identity':identity,'readbacks':sorted(cached),'canary':canary,
                                 'retry_at_epoch':retry_at,'last_error_type':type(error).__name__})
            status(root,'waiting_verification',verified_objects=total,verified_indexes=verified,
                   reason=reason,next_retry_at_epoch=retry_at)
        return False
