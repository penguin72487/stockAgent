#!/usr/bin/env python3
"""Adopt verified migration code at the existing SDK checkpoint; never migrate data."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
UNIT = 'stockagent-offline-replay-pair-migration.service'
GROUP = '/system.slice/' + UNIT
CONTRACT = 'stockagent.offline_migration_checkpoint_rollout.v1'
SDK_SOURCE = Path('/srv/stockagent-c-retirement-root/.shioaji/data')


def prior_rollout(output, plan, identity):
    """Preserve a finished adoption before one explicitly bound successor."""
    from downloader.artifact_io import atomic_write_bytes
    if not output.exists():
        return {}
    raw=output.read_bytes();prior=json.loads(raw)
    if prior.get('plan_sha256')==identity:
        return prior
    previous=prior.get('plan_sha256')
    done=(prior.get('state')=='new_owner_adopted' and type(prior.get('new_python_pid')) is int
          and prior['new_python_pid']>0)
    untouched=(prior.get('state')=='blocked_code_changed' and prior.get('graceful_stop_requested') is False)
    if (prior.get('contract')!=CONTRACT or not (done or untouched)
            or prior.get('force_kill') is not False or not isinstance(previous,str) or len(previous)!=64
            or any(c not in '0123456789abcdef' for c in previous)
            or plan.get('supersedes_plan_sha256')!=previous):
        raise ValueError('another rollout journal is active or not explicitly superseded')
    history=output.with_name(('completed-' if done else 'rejected-')+previous+'.json')
    if history.exists():
        if history.is_symlink() or history.read_bytes()!=raw:
            raise ValueError('completed rollout evidence differs; retain both plans')
    else:
        atomic_write_bytes(history,raw,durable=True)
    return {}


def checkpoint(queue, *, allow_readonly_recheck=False, allow_readonly_census=False,
               allow_native_wait=False, expected_owner=None, completed_before_signal=(),
               require_sealed_sdk_preparation=False):
    """A status label alone never authorizes cancellation of the current copy."""
    if completed_before_signal:
        from stockagent.data_sync import offline_replay_policy as worker, research_hardlink_generation as research
        if (not isinstance(completed_before_signal, (list, tuple)) or len(completed_before_signal)>5
                or any(name not in research.DATASETS for name in completed_before_signal)):
            raise ValueError('rollout handoff prerequisites are outside the reviewed research set')
        for name in completed_before_signal:
            path=Path(queue)/name/'status.json'
            if (path.is_symlink() or not path.is_file() or path.stat().st_size>256*1024
                    or not worker.completed(json.loads(path.read_bytes()),name)):
                return None
    root = Path(queue)/'offline-workset-shioaji-sdk'
    value = json.loads((root/'status.json').read_bytes())
    if (value.get('dataset')!='offline-workset-shioaji-sdk'
            or value.get('contract')!='stockagent.offline_replay_pair_migration.v1'):
        return None
    if type(require_sealed_sdk_preparation) is not bool:
        raise ValueError('sealed SDK checkpoint selection must be boolean')
    if require_sealed_sdk_preparation:
        # Delay an execution-budget adoption until all pack and source-census
        # work is sealed. Existing full-E proof and cooperative-stop gates
        # still follow; this hint never authorizes publication or retirement.
        identity=value.get('source_identity')
        digest=value.get('prepared_sha256')
        valid_hash=lambda text:isinstance(text,str) and len(text)==64 and all(c in '0123456789abcdef' for c in text)
        if not valid_hash(identity) or not valid_hash(digest) or value.get('C_payload_retired') is True:
            return None
        from stockagent.data_sync import stream_repack
        prepared=stream_repack._prepared_metadata(root/'archive'/identity,value['dataset'],identity)
        if prepared.get('identity_sha256')!=digest:
            raise ValueError('sealed SDK checkpoint differs from original preparation')
    seed = value.get('verified_E_seed')
    if not isinstance(seed, dict):
        if allow_native_wait is True:
            ready=native_wait_checkpoint(root,value,expected_owner)
            if ready is not None:return ready
        if allow_readonly_census is True:
            ready=readonly_census(root,value,expected_owner)
            if ready is not None:return ready
        if allow_readonly_recheck is True:
            return readonly_recheck(root,value,expected_owner)
        return None
    proof_path = root/'source-index/copy-result.json'
    if proof_path.is_symlink() or not proof_path.is_file() or proof_path.stat().st_size > 128*1024:
        return None
    raw = proof_path.read_bytes()
    proof = json.loads(raw)
    if (value.get('dataset') != 'offline-workset-shioaji-sdk'
            or value.get('contract') != 'stockagent.offline_replay_pair_migration.v1'
            or seed.get('copy_result_sha256') != hashlib.sha256(raw).hexdigest()
            or proof.get('contract') != 'workspace_exact_relocation_v1'
            or proof.get('state') != 'exact_destination_readback_verified'
            or proof.get('all_source_sha256_and_destination_readback_verified') is not True
            or proof.get('source_namespace_unchanged') is not True
            or proof.get('source_files_deleted') != 0):
        return None
    return {'checkpoint_kind':'full_E_readback','copy_result_sha256': seed['copy_result_sha256'],
            'source_identity': value.get('source_identity'),
            'files': proof.get('files'), 'logical_bytes': proof.get('logical_bytes')}


def native_wait_checkpoint(root,value,expected_owner):
    """Reload the archive owner while SDK native writers continue undisturbed."""
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    from stockagent.data_sync.workspace_source_handoff import _canonical_c_source
    source=Path(value.get('source',''));stamp=value.get('observed_at_epoch')
    if (type(expected_owner) is not int or expected_owner<=0 or value.get('state')!='waiting_retry'
            or value.get('source_identity') or value.get('D_archive_committed') or value.get('C_payload_retired')
            or (value.get('progress') or {}).get('stage')!='waiting_SDK_native_history_batch'
            or value.get('error_type')!='BlockingIOError'
            or not str(value.get('error','')).startswith('native Shioaji history batch is active;')
            or type(stamp) not in (int,float) or not 0<=time.time()-stamp<=90
            or source!=SDK_SOURCE or not _canonical_c_source(source,source.stat().st_dev)
            or lock_owner_pid(root.parent/'owner.lock')!=expected_owner
            or lock_owner_pid(source/'.download.lock')==expected_owner):
        return None
    # Do not cancel another long materialization just to reload an idle SDK.
    for path in root.parent.glob('offline-workset-*/status.json'):
        if path.is_symlink() or path.stat().st_size>256*1024:
            return None
        observed=json.loads(path.read_bytes())
        if observed.get('state')=='completed':continue
        if (observed.get('state')=='preparing_working_set_reader'
                or (observed.get('progress') or {}).get('stage') in {
                    'preparing_E_working_copy','restoring_E_file_clocks',
                    'reclaiming_abandoned_E_copies','handing_off_SDK_writer_to_E'}):
            return None
    return {'checkpoint_kind':'waiting_native_writer','source_files_deleted':0,'data_acceptance':False,
            'native_writers_signalled':False,'full_E_recheck_required_after_restart':True}


def readonly_census(root,value,expected_owner):
    """Reload a metadata-only scan while all original SDK writer fences remain.

    This cancels no API call and grants no source/readback/deletion proof. The
    new owner repeats the census and follows the original beforeimage journal.
    """
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    from stockagent.data_sync.workspace_source_handoff import _canonical_c_source
    from stockagent.data_sync.shioaji_sdk_migration import LOGIN,MINUTE
    progress=value.get('progress') or {}
    done,total=progress.get('inventory_items_completed'),progress.get('inventory_items_total')
    stamp=value.get('observed_at_epoch');source=Path(value.get('source',''))
    if (type(expected_owner) is not int or expected_owner<=0 or value.get('state')!='running'
            or value.get('source_identity') or value.get('D_archive_committed') or value.get('C_payload_retired')
            or progress.get('stage')!='reconciling_SDK_changed_files'
            or type(stamp) not in (int,float) or not 0<=time.time()-stamp<=20
            or type(done) is not int or type(total) is not int or not 0<=done<=total or total<=0
            or source!=SDK_SOURCE or not _canonical_c_source(source,source.stat().st_dev)
            or any(lock_owner_pid(path)!=expected_owner for path in
                   (root.parent/'owner.lock',source/'.download.lock',LOGIN,MINUTE))):
        return None
    return {'checkpoint_kind':'read_only_sdk_census','entries_checked':done,'entries_total':total,
            'source_files_deleted':0,'data_acceptance':False,'full_census_required_after_restart':True}


def readonly_recheck(root,value,expected_owner):
    """Cancellation checkpoint only: it never grants readback/deletion proof."""
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    from stockagent.data_sync.workspace_source_handoff import _canonical_c_source
    if (type(expected_owner) is not int or expected_owner<=0
            or value.get('state')!='indexing' or value.get('source_identity')
            or value.get('D_archive_committed') or value.get('C_payload_retired')):
        return None
    source=Path(value.get('source',''))
    if (source!=SDK_SOURCE
            or lock_owner_pid(root.parent/'owner.lock')!=expected_owner
            or lock_owner_pid(source/'.download.lock')!=expected_owner
            or not _canonical_c_source(source,source.stat().st_dev)):
        return None
    path=root/'source-index/progress.json'
    if path.is_symlink() or not path.is_file() or path.stat().st_size>128*1024:
        return None
    raw=path.read_bytes();progress=json.loads(raw)
    stamp=progress.get('observed_at_epoch')
    done,total=progress.get('files_completed'),progress.get('files_total')
    if (progress.get('state')!='verifying_previously_copied_files'
            or progress.get('source_files_deleted')!=0 or type(stamp) not in (int,float)
            or not 0<=time.time()-stamp<=20 or type(done) is not int or type(total) is not int
            or not 0<=done<=total or total<=0):
        return None
    return {'checkpoint_kind':'read_only_retained_recheck','progress_sha256':hashlib.sha256(raw).hexdigest(),
            'files_rechecked':done,'files_total':total,'source_files_deleted':0,
            'full_E_recheck_required_after_restart':True,'data_acceptance':False}


def owner():
    text = subprocess.check_output(['systemctl', 'show', UNIT, '--property=MainPID,ActiveState'], text=True)
    return dict(line.split('=', 1) for line in text.splitlines() if '=' in line)


def verified_new_owner(queue):
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    pid = lock_owner_pid(Path(queue)/'owner.lock')
    if pid is None:
        return None
    process = Path('/proc')/str(pid)
    cmd = process.joinpath('cmdline').read_bytes().split(b'\0')[:-1]
    if (len(cmd) == 2 and cmd[1] in {b'scripts/run_offline_replay_pair_migration.py',
            b'/root/stockAgent/scripts/run_offline_replay_pair_migration.py'}
            and Path(os.readlink(process/'exe')).name.startswith('python')
            and any(line.partition('::')[2] == GROUP for line in (process/'cgroup').read_text().splitlines())):
        return pid
    return None


def signal_python(expected_pid, expected_start):
    from scripts.reload_finmind_at_idle import _pidfd_open, _pidfd_signal
    process = Path('/proc')/str(expected_pid)
    fd = _pidfd_open(expected_pid)
    try:
        cmd = (process/'cmdline').read_bytes().split(b'\0')[:-1]
        if (process.joinpath('stat').read_text().split(') ', 1)[1].split()[19] != expected_start
                or len(cmd) != 2 or cmd[1] not in {
                    b'scripts/run_offline_replay_pair_migration.py',
                    b'/root/stockAgent/scripts/run_offline_replay_pair_migration.py'}
                or not Path(os.readlink(process/'exe')).name.startswith('python')
                or not any(line.partition('::')[2] == GROUP
                           for line in (process/'cgroup').read_text().splitlines())):
            raise ValueError('original migration Python identity changed; no signal sent')
        _pidfd_signal(fd, signal.SIGTERM)
    finally:
        os.close(fd)


def main():
    from downloader.artifact_io import atomic_write_json
    from stockagent.data_sync import workspace_volume
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    raw = args.plan.read_bytes()
    identity = hashlib.sha256(raw).hexdigest()
    plan = json.loads(raw)
    if plan.get('contract') != CONTRACT or plan.get('boot_id') != Path('/proc/sys/kernel/random/boot_id').read_text().strip():
        raise ValueError('rollout plan or boot changed')
    workspace_volume.check()
    lock = os.open(args.output.with_suffix('.owner.lock'), os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC, 0o600)
    fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
    queue = Path(workspace_volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'
    prior = prior_rollout(args.output, plan, identity)
    requested = prior.get('graceful_stop_requested') is True
    checkpoint_kind=prior.get('checkpoint_kind')
    deadline = time.monotonic() + 8*3600
    last_start = 0.
    last_state = None
    last_saved = 0.
    def save(state, **extra):
        nonlocal last_state, last_saved
        if state == last_state and time.monotonic()-last_saved < 60:
            return
        value = {'contract':CONTRACT, 'state':state, 'observed_at_epoch':time.time(),
                 'next_check_at_epoch':time.time()+60, 'force_kill':False,
                 'graceful_stop_requested':requested, 'plan_sha256':identity,
                 'checkpoint_kind':checkpoint_kind, **extra}
        atomic_write_json(args.output, value, durable=True)
        last_state, last_saved = state, time.monotonic()
    while time.monotonic() < deadline:
        for name, digest in plan['source_sha256'].items():
            path = ROOT/name
            if path.is_symlink() or path.resolve(strict=True) != path or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                save('blocked_code_changed')
                raise ValueError('planned migration code changed; original owner retained')
        state = owner()
        pid = int(state['MainPID'])
        if pid and pid != plan['original_main_pid']:
            native = verified_new_owner(queue)
            if native is not None:
                save('new_owner_adopted', new_owner_pid=pid, new_python_pid=native,
                     checkpoint_kind=checkpoint_kind or 'natural_owner_exit')
                return 0
            save('waiting_new_owner_lock')
            time.sleep(1)
            continue
        if pid == 0 and state['ActiveState'] in {'inactive', 'failed'}:
            if time.monotonic()-last_start >= 60:
                save('starting_original_owner')
                subprocess.run(['systemctl', '--no-block', 'start', UNIT], check=True, timeout=10)
                last_start = time.monotonic()
            time.sleep(1)
            continue
        if pid == plan['original_main_pid']:
            process = Path('/proc')/str(pid)
            if process.joinpath('stat').read_text().split(') ',1)[1].split()[19] != plan['original_main_start_ticks']:
                raise ValueError('migration service PID was reused; no signal sent')
        ready = checkpoint(queue,allow_readonly_recheck=plan.get('allow_readonly_recheck_checkpoint') is True,
                           allow_readonly_census=plan.get('allow_readonly_census_checkpoint') is True,
                           allow_native_wait=plan.get('allow_native_wait_checkpoint') is True,
                           completed_before_signal=plan.get('completed_before_signal',()),
                           require_sealed_sdk_preparation=plan.get('require_sealed_sdk_preparation',False),
                           expected_owner=plan['original_python_pid'])
        if not requested and ready:
            requested = True
            checkpoint_kind=ready['checkpoint_kind']
            save('graceful_stop_requested', verified_checkpoint=ready)
            try:
                signal_python(plan['original_python_pid'], plan['original_python_start_ticks'])
            except ProcessLookupError:
                pass  # Its natural exit is observed through the original unit.
        else:
            save('waiting_owner_exit' if requested else 'waiting_sdk_checkpoint')
        time.sleep(1 if requested else 60)
    save('waiting_timeout')
    return 75


if __name__ == '__main__':
    raise SystemExit(main())
