"""Two-phase Windows launch admission, before any TEJ/Excel interaction.

No launch receives a permit until its exact readiness acknowledgement arrives.
An unpermitted worker exits after its deadline and can safely be replaced. Once
a permit is durable, every error is an unknown outcome: never launch it again.
This is transport recovery, not a second data collector or a source retry.
"""
from __future__ import annotations

from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import uuid

from downloader.artifact_io import atomic_write_bytes, atomic_write_json

CONTRACT = 'windows_ready_then_durable_bridge_permit_v1'
POWERSHELL = '/mnt/c/WINDOWS/System32/WindowsPowerShell/v1.0/powershell.exe'
MAX_RELAY_CANDIDATES = 32
# Each launch retains its own paths and hash, even when no permit was issued.
MAX_NEGATIVE_PROOF_BYTES = 32 * 1024


class UnpermittedWindowsLaunch(RuntimeError):
    def __init__(self, evidence: Path):
        super().__init__('windows_transport_not_admitted_before_bridge')
        self.evidence = evidence


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _excel_prelude(context: dict) -> str:
    """Read-only exact Excel ROT/workbook check, before any source permit."""
    if (not isinstance(context, dict) or set(context) != {'workbook', 'window'}
            or not isinstance(context['workbook'], str) or not 0 < len(context['workbook']) <= 1024
            or '\x00' in context['workbook'] or type(context['window']) is not int or context['window'] <= 0):
        raise ValueError('Exact Excel workbook/window required')
    name = _quote(context['workbook'])
    return ("try{$stockagentExcel=[Runtime.InteropServices.Marshal]::GetActiveObject('Excel.Application');"
            "$stockagentBook=$stockagentExcel.Workbooks.Item("+name+");"
            "if($null -eq $stockagentBook -or $stockagentBook.Name -cne "+name+
            " -or $stockagentBook.Windows.Count -ne 1 -or $stockagentBook.Windows.Item(1).Hwnd -ne "
            +str(context['window'])+"){exit 78};"
            "$stockagentBook=$null;$stockagentExcel=$null}catch{exit 79};")


def _excel_relay_candidates(owned: str) -> list[str]:
    """Socket presence is only a candidate, never desktop or COM proof."""
    candidates = [owned]
    paths = sorted(Path('/run/WSL').glob('*_interop'),
                   key=lambda p: int(p.name.removesuffix('_interop')) if p.name.removesuffix('_interop').isdigit() else -1,
                   reverse=True)
    for path in paths:
        value = str(path)
        if re.fullmatch(r'/run/WSL/[0-9]+_interop', value) and value not in candidates and path.is_socket():
            candidates.append(value)
    return candidates[:MAX_RELAY_CANDIDATES]


def verified_excel_relay(owned: str, windows_session_id: int, context: dict) -> str:
    """Select a live same-session relay with read-only exact Excel evidence."""
    if (not re.fullmatch(r'/run/WSL/[0-9]+_interop', owned) or not Path(owned).is_socket()
            or type(windows_session_id) is not int or windows_session_id <= 0):
        raise ValueError('Exact owned interactive relay required')
    command = ("$ErrorActionPreference='Stop';if([Diagnostics.Process]::GetCurrentProcess().SessionId -ne "
               + str(windows_session_id) + "){exit 77};" + _excel_prelude(context)
               + "[Console]::Write('owned-excel-ok')")
    deadline = time.monotonic() + 45
    for candidate in _excel_relay_candidates(owned):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            result = subprocess.run([POWERSHELL,'-NoProfile','-NonInteractive','-Command',command],
                env={**os.environ,'WSL_INTEROP':candidate},capture_output=True,timeout=min(8,remaining))
        except (OSError,subprocess.TimeoutExpired):
            continue
        if result.returncode == 0 and result.stdout == b'owned-excel-ok':
            return candidate
    raise ValueError('No same-session relay can read the exact owned Excel workbook')


def _command(command: str, ready: str, permit: str, token: str, digest: str, wait_seconds: float,
             windows_session_id: int | None = None, excel_context: dict | None = None) -> str:
    """The reviewed bridge command is unreachable until the exact permit exists."""
    acknowledgement = json.dumps({'contract':CONTRACT, 'token':token, 'request_sha256':digest}, separators=(',', ':'))
    return (
        "$ErrorActionPreference='Stop';" + ("if([Diagnostics.Process]::GetCurrentProcess().SessionId -ne " +
        str(windows_session_id) + "){exit 77};" if windows_session_id is not None else "") +
        (_excel_prelude(excel_context) if excel_context is not None else '') +
        "$ready="+_quote(ready)+";$permit="+_quote(permit)+";"
        "$token="+_quote(token)+";$tmp=$ready+'.tmp';"
        "[IO.File]::WriteAllText($tmp,"+_quote(acknowledgement)+",[Text.UTF8Encoding]::new($false));"
        "Move-Item -LiteralPath $tmp -Destination $ready;"
        "$deadline=[DateTime]::UtcNow.AddSeconds("+str(wait_seconds)+");"
        "while(-not (Test-Path -LiteralPath $permit)){"
        "if([DateTime]::UtcNow -ge $deadline){exit 75};Start-Sleep -Milliseconds 50};"
        "if([IO.File]::ReadAllText($permit) -cne $token){exit 76};" + command)


def _ready(path: Path, token: str, digest: str) -> bool:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 2048:
        return False
    try:
        value = json.loads(path.read_text(encoding='utf-8-sig'))
    except (OSError, ValueError):
        return False
    return value == {'contract':CONTRACT, 'token':token, 'request_sha256':digest}


def _stop_unpermitted(process) -> bytes:
    # Even if terminating the Linux relay doesn't kill Windows, its unique
    # permit was NEVER published; its bounded gate cannot invoke the bridge.
    if process.poll() is None:
        process.terminate()
    try:
        _, stderr = process.communicate(timeout=2)
    except subprocess.TimeoutExpired:
        process.kill()
        _, stderr = process.communicate(timeout=2)
    return (stderr or b'')[:32768]


def run_guarded_windows(command: str, *, request: Path, windows_path, timeout: float = 900,
                        readiness_seconds: float = 20,
                        windows_session_id: int | None = None,
                        interop_socket: str | None = None,
                        excel_context: dict | None = None) -> subprocess.CompletedProcess:
    transport_started = time.monotonic()
    request = request.resolve()
    if not re.fullmatch(r'[0-9a-f]{24}-[0-9a-f]{32}\.json', request.name):
        raise ValueError('Exact canonical bridge request required')
    if not 0 < readiness_seconds <= 30 or timeout < readiness_seconds:
        raise ValueError('Bounded Windows admission deadline required')
    if windows_session_id is not None and (type(windows_session_id) is not int or windows_session_id <= 0):
        raise ValueError('Exact interactive Windows session required')
    if interop_socket is not None and (windows_session_id is None or
            not re.fullmatch(r'/run/WSL/[0-9]+_interop', interop_socket) or not Path(interop_socket).is_socket()):
        raise ValueError('Exact live interactive WSL relay required')
    if excel_context is not None:
        _excel_prelude(excel_context)
        if interop_socket is None or windows_session_id is None:
            raise ValueError('Excel preflight requires an owned interactive relay')
    root = request.parent.parent
    digest = hashlib.sha256(request.read_bytes()).hexdigest()
    gates = root/'launches'
    gates.mkdir(mode=0o700, exist_ok=True)
    attempts = []
    # Prefer the WSL instance-owned relay instead of a short-lived interactive
    # shell relay. It is a candidate, never considered healthy without an ACK.
    stable = Path('/run/WSL/1_interop')
    environments = [None]
    if excel_context is not None:
        # Every alternative must independently prove the exact Windows
        # session and Excel workbook BEFORE it can receive the durable permit.
        environments = [{**os.environ,'WSL_INTEROP':candidate}
                        for candidate in _excel_relay_candidates(interop_socket)]
    elif interop_socket is not None:
        environments = [{**os.environ, 'WSL_INTEROP': interop_socket}]
        # A socket and its Linux owner may remain alive even when that WSL
        # relay no longer launches Windows processes. Only try the instance
        # relay if the owned relay never received a permit. The wrapper checks
        # the exact interactive Windows session *before* its readiness ACK;
        # a Session-0 (or any other) fallback therefore cannot reach the UI.
        if stable.is_socket() and str(stable) != interop_socket:
            environments.append({**os.environ, 'WSL_INTEROP': str(stable)})
    elif stable.is_socket() and os.environ.get('WSL_INTEROP') != str(stable):
        # GUI startup must prefer its logged-in scheduled task's own relay.
        # The stable boot relay may belong to a noninteractive Session 0.
        environments.insert(len(environments) if windows_session_id is not None else 0,
                            {**os.environ, 'WSL_INTEROP':str(stable)})
    for slot, environment in enumerate(environments):
        token = uuid.uuid4().hex
        prefix = request.stem+'-'+str(slot)+'-'+token
        ready, permit = gates/(prefix+'.ready.json'), gates/(prefix+'.permit')
        argv = [POWERSHELL, '-NoProfile', '-NonInteractive', '-Command',
                _command(command, windows_path(ready), windows_path(permit), token, digest,
                         readiness_seconds+2, windows_session_id, excel_context)]
        started = time.monotonic()
        process = None
        try:
            process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=environment)
        except OSError:
            # No child was created, and no permit was written.
            pass
        if process is not None:
            deadline = min(started+readiness_seconds, transport_started+timeout)
            while time.monotonic() < deadline and process.poll() is None:
                if _ready(ready, token, digest):
                    # This is the irrevocable submission boundary. Everything
                    # after it, including a communicate timeout, is unknown.
                    acknowledged = time.monotonic()
                    atomic_write_bytes(permit, token.encode('ascii'))
                    permitted = time.monotonic()
                    try:
                        stdout, stderr = process.communicate(timeout=max(1, timeout-(time.monotonic()-transport_started)))
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.communicate(timeout=2)
                        raise  # Durable permit means unknown, never another launch.
                    completed = subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)
                    completed.windows_interop_socket = (environment or os.environ).get('WSL_INTEROP')
                    # Optional diagnostics, never a permission/submission proof.
                    # Separate process startup/ACK from admitted execution; an
                    # active process alone cannot explain a bridge-entry gap.
                    completed.bridge_launch_timing = {
                        'contract': 'tej_monotonic_guarded_transport_timing_v1',
                        'request_sha256': digest, 'launches': slot+1,
                        'admission_seconds': acknowledged-started,
                        'permit_write_seconds': permitted-acknowledged,
                        'admitted_execution_seconds': time.monotonic()-permitted,
                        'total_transport_seconds': time.monotonic()-transport_started,
                    }
                    return completed
                time.sleep(.05)
        stderr = _stop_unpermitted(process) if process is not None else b''
        diagnostic = root/'diagnostics'/(prefix+'-unpermitted.txt')
        atomic_write_bytes(diagnostic, stderr)
        attempts.append({'ready_path':str(ready.relative_to(root)), 'permit_path':str(permit.relative_to(root)),
                         'permit_published':False, 'diagnostic_path':str(diagnostic.relative_to(root)),
                         'wrapper_sha256':hashlib.sha256(argv[-1].encode()).hexdigest()})
        if time.monotonic()-transport_started >= timeout:
            break
    evidence = gates/(request.stem+'-unpermitted.json')
    atomic_write_json(evidence, {'contract':CONTRACT, 'request_path':str(request.relative_to(root)),
        'request_sha256':digest, 'attempt_id':request.stem, 'observed_at_utc':datetime.now(UTC).isoformat(),
        'bridge_invocation_permitted':False, 'market_data_query_submission_possible':False, 'launches':attempts})
    raise UnpermittedWindowsLaunch(evidence)


def validate_unpermitted(root: Path, request: Path, evidence: Path) -> dict:
    if evidence.is_symlink():
        raise ValueError('Exact bounded launch admission evidence required')
    root, request, evidence = root.resolve(), request.resolve(), evidence.resolve()
    if (evidence.parent != root/'launches' or evidence.name != request.stem+'-unpermitted.json'
            or not evidence.is_file() or evidence.stat().st_size > MAX_NEGATIVE_PROOF_BYTES):
        raise ValueError('Exact bounded launch admission evidence required')
    body = json.loads(evidence.read_text())
    if (body.get('contract') != CONTRACT or body.get('request_path') != str(request.relative_to(root))
            or body.get('attempt_id') != request.stem
            or body.get('request_sha256') != hashlib.sha256(request.read_bytes()).hexdigest()
            or body.get('bridge_invocation_permitted') is not False
            or body.get('market_data_query_submission_possible') is not False
            or not isinstance(body.get('launches'), list)
            or not 1 <= len(body['launches']) <= MAX_RELAY_CANDIDATES):
        raise ValueError('Launch admission identity/proof differs')
    for slot, entry in enumerate(body['launches']):
        permit = root/entry.get('permit_path','')
        if (permit.parent != root/'launches' or not re.fullmatch(re.escape(request.stem)+
                '-'+str(slot)+r'-[0-9a-f]{32}\.permit', permit.name)
                or entry.get('permit_published') is not False or permit.exists() or permit.is_symlink()):
            raise ValueError('A durable launch permit prevents automatic replay')
    return body
