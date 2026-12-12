"""Measure the reviewed five-candidate retirement and qualify one native observer replacement.

No financial writes, source deletion, forced lock acquisition or broker access.
The original migration and Discord services exclusively own their transactions.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import closing
from datetime import datetime,timedelta
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from stockagent.data_sync import offline_replay_policy as policy, workspace_volume, windows_cold_io
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.live import source_event_bootstrap as bootstrap, source_event_index as source_index

ZONE=ZoneInfo('Asia/Taipei')
UNIT='stockagent-monitor-source-events.service'
DB=ROOT/'artifacts/live/data_monitor/source_events.sqlite3'
PHYSICAL_SCRIPT=ROOT/'scripts/measure_stockagent_wsl_space.ps1'
SPACE_SCRIPT_SHA='e0d7a1c0c30ff886725827cd6c090d0cdb37a3f24278b249e4a6297f2ec634d8'


def doc(path):
    return json.loads(read_stable_bytes(path,maximum=4<<20))


def now():
    return datetime.now(ZONE)


def space():
    distro=doc(ROOT/'configs/training_rescue.json')['windows_distribution']
    if not isinstance(distro,str) or "'" in distro:raise SnapshotError('unexpected WSL distribution')
    code=read_stable_bytes(PHYSICAL_SCRIPT,maximum=8192)
    if hashlib.sha256(code).hexdigest()!=SPACE_SCRIPT_SHA:raise SnapshotError('native free-space collector changed')
    command="& {\n"+code.decode()+"\n} -DistroName '"+distro+"'"
    values={'observed_at':now().isoformat(),'guest':{}}
    for key,path in [('C','/'),('E','/srv/stockagent-workspace'),('D','/srv/stockagent-packed')]:
        fs=os.statvfs(path)
        values['guest'][key]={'available_bytes':fs.f_bavail*fs.f_frsize,'total_bytes':fs.f_blocks*fs.f_frsize}
    native=subprocess.run([workspace_volume.POWERSHELL,'-NoProfile','-NonInteractive','-EncodedCommand',
        base64.b64encode(command.encode('utf-16le')).decode()],env=windows_cold_io._windows_process_environment(),
        capture_output=True,check=True,timeout=25)
    values['native']=json.loads(native.stdout.decode('utf-8-sig'))
    return values


def measure(out,rows):
    # Measure once per *identity set*, not on every timer wake or status poll.
    done=sorted(k for k,v in rows.items() if v['retired'])
    target=out/('space-after-'+str(len(done))+'.json')
    if target.exists():
        old=doc(target)
        if old['retired']!=done:raise SnapshotError('retirement roster regressed or changed')
        return old
    baseline=doc(out/'space-before.json')
    observed=space()
    def delta(key):return observed['native'][key]-baseline['native'][key]
    result={'retired':done,'space':observed,
        'candidate_estimated_blocks_bytes':sum(v['estimated_blocks'] for v in rows.values() if v['retired']),
        'WSL_guest_net_available_bytes':observed['guest']['C']['available_bytes']-baseline['guest']['C']['available_bytes'],
        'Windows_C_net_available_bytes':observed['native']['windows_volume_free_bytes']['C:']-baseline['native']['windows_volume_free_bytes']['C:'],
        'VHDX_allocation_change_bytes':delta('vhdx_allocated_bytes'),'volume_changes_include_other_writers':True}
    atomic_write_json(target,result,durable=True)
    return result


def candidates(queue,release):
    rows={}
    for dataset in sorted(policy.APPROVED_PAPER_REPAIR_CANDIDATES):
        status=doc(queue/dataset/'status.json')
        proof=status.get('D_full_source_readback') or {}
        verified=(status['index_sha256']==release['indexes'][dataset] and proof.get('physical_D_only') is True
            and proof.get('source_index_sha256')==status['index_sha256'] and policy.paper_candidate_full_readback_matches(status))
        retired=verified and policy.completed(status,dataset)
        journal=status.get('C_retirement_progress') or {}
        rows[dataset]={'verified':verified,'retired':retired,'stage':(status.get('progress') or {}).get('stage'),
            'member':(status.get('progress') or {}).get('member'),'state':status.get('state'),
            'reconstructed_files':proof.get('independently_reconstructed_files') if verified else None,
            'reconstructed_bytes':proof.get('independently_reconstructed_bytes') if verified else None,
            'journalled_removed_files':(status.get('C_retirement') or {}).get('files_removed',journal.get('files_completed',0)),
            'journalled_removed_blocks_bytes':(status.get('C_retirement') or {}).get('estimated_allocated_bytes_reclaimed',
                journal.get('allocated_bytes_reclaimed',0)),
            'error':status.get('error'),'estimated_blocks':(status.get('C_retirement') or {}).get('estimated_allocated_bytes_reclaimed',0)}
    return rows


def observer():
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True,timeout=1)) as db:
        raw,digest=db.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
    if hashlib.sha256(raw).hexdigest()!=digest:raise SnapshotError('observer head checksum differs')
    head=json.loads(raw)
    return {k:head[k] for k in ('epoch','observer','implementation','valid','reason')}


def classify(entries,epoch):
    rows=[]; last=0
    for entry in entries:
        try:event=json.loads(entry['MESSAGE'])
        except (KeyError,ValueError,TypeError):continue
        if not isinstance(event,dict) or event.get('event') not in {'data_monitor_timing','provider_progress_refreshed_inventory_retained'}:continue
        bar=event.get('bar_publication') or {};ack=event.get('source_event_consumers') or {}
        ns=bar.get('source_observed_at_ns')
        try:
            entered=int(datetime.fromisoformat(event['observed_at_utc']).timestamp()*1_000_000_000)
            published=int(entry['__REALTIME_TIMESTAMP'])*1000+999
        except (ValueError,TypeError,KeyError):entered,published=1,0
        ok=(event['event']=='data_monitor_timing' and bar.get('fresh') is True and bar.get('state')=='verified'
            and bar.get('source_epoch')==epoch and type(ns) is int and ns>last and entered<=ns<=published
            and bar.get('source_errors')==0
            and ack.get('state')=='acknowledged' and {'dates','record'}<=set(ack.get('consumers') or ())
            and type(ack.get('sequence')) is int and ack['sequence']==bar.get('source_sequence'))
        clocks=event.get('publication_clocks') or {}
        visible,acked=clocks.get('public_status_replaced_ns'),clocks.get('source_ack_completed_ns')
        wall_ok=(clocks.get('contract')=='data_monitor_atomic_publication_v1' and type(visible) is int
                 and entered<=visible<=published)
        clock_ok=wall_ok and type(acked) is int and type(ns) is int and entered<=ns<=visible<=acked<=published
        if ok:last=ns
        rows.append({'fresh':ok,'epoch':bar.get('source_epoch'),'observed_ns':ns,'sequence':bar.get('source_sequence'),
            'reason':event.get('reason'),'logged_at_us':int(entry['__REALTIME_TIMESTAMP']),
            'source_barrier_diagnostic':event.get('source_barrier_diagnostic'),
            'public_status_replaced_ns':visible if wall_ok else None,'source_ack_completed_ns':acked if clock_ok else None,
            'public_summary_replaced_ns':clocks.get('public_summary_replaced_ns') if wall_ok else None,
            'entered_at':event.get('observed_at_utc'),'date_column_reads':bar.get('date_column_reads'),
            'reply_ms':(event.get('source_observer_transport') or {}).get('observer_reply_ms'),
            'public_aux_read_policy':event.get('public_aux_read_policy'),
            'independent_reads_wall_ms':(event.get('public_projection_stages_ms') or {}).get('independent_reads_wall'),
            'entered_to_replacement_ms':round((visible-entered)/1e6,3) if wall_ok else None})
    logged=[round((b['logged_at_us']-a['logged_at_us'])/1e6,6) for a,b in zip(rows,rows[1:])]
    measured=bool(rows) and all(r['public_status_replaced_ns'] is not None for r in rows)
    gaps=([round((b['public_status_replaced_ns']-a['public_status_replaced_ns'])/1e9,6)
           for a,b in zip(rows,rows[1:])] if measured else [])
    qualified=[r for r in rows if r['fresh'] and r['source_ack_completed_ns'] is not None]
    complete=measured and len(qualified)==len(rows)
    return {'clock_contract':'data_monitor_atomic_publication_v1','rows':rows,'fresh':sum(r['fresh'] for r in rows),
        'attempts':len(rows),'publication_gaps_s':gaps,'worker_log_gaps_s':logged,'all_publication_clocks_present':measured,
        'fresh_publication_gaps_s':[round((b['public_status_replaced_ns']-a['public_status_replaced_ns'])/1e9,6)
                                    for a,b in zip(qualified,qualified[1:])],
        'all_new_on_30s_schedule':complete and len(rows)>=6 and all(25<=g<=35 for g in gaps),
        'all_publication_gaps_at_most_30s':bool(gaps) and complete and 0<min(gaps)<=max(gaps)<=30,
        'unchanged_dates_not_rescanned':bool(rows) and all(r['date_column_reads']==0 for r in rows)}


def sample(epoch,since,until=None):
    lines=subprocess.check_output(['journalctl','-u','stockagent-data-refresh-status-snapshot.service',
        '--since',since,*(('--until',until) if until else ()),'--all','--output-fields=MESSAGE',
        '-o','json','--no-pager'],text=True,timeout=25).splitlines()
    events=[json.loads(raw) for raw in lines]
    result=classify(events,epoch);result['journal_transport']='complete-json-fields-v1'
    if until:
        def stamp(value):
            t=datetime.fromisoformat(value);return (t if t.tzinfo else t.replace(tzinfo=ZONE)).timestamp()
        start,end=stamp(since),stamp(until)
        rows=result['rows']
        # A handful of timely observations from one part of a five-minute
        # window cannot certify the missing prefix/suffix or a dead worker.
        coverage=(bool(rows) and len(rows)>=max(1,int((end-start)/30)-1)
            and rows[0]['logged_at_us']/1e6-start<=38 and end-rows[-1]['logged_at_us']/1e6<=38
            and all(isinstance(e.get('MESSAGE'),str) for e in events))
        result['full_window_covered']=coverage
        # A late timeout at the end of the window does not appear in the gaps
        # *between successes*. Count both edges, without inventing a qualifying
        # observation before the window or an eventual recovery after it.
        times=[r['public_status_replaced_ns']/1e9 for r in rows if r['fresh']
               and r['source_ack_completed_ns'] is not None and r['public_status_replaced_ns'] is not None
               and start<=r['public_status_replaced_ns']/1e9<=end]
        points=[start,*times,end]
        gap=max((b-a for a,b in zip(points,points[1:])),default=end-start)
        result.update(fresh_edges_contract='actual_replacements_with_window_edges_v1',
                      fresh_publications_in_window=len(times),max_observed_interval_without_fresh_seconds=round(gap,6),
                      last_fresh_to_window_end_seconds=round(end-(times[-1] if times else start),6))
        if not coverage or gap>35:
            result['all_new_on_30s_schedule']=False;result['all_publication_gaps_at_most_30s']=False
        elif gap>30:
            result['all_publication_gaps_at_most_30s']=False
    return result


def completed_cadence_window(out,name,epoch,attested,start,end,observed):
    """One fixed window, including failures; never substitute a later quiet interval."""
    report={'start':start.isoformat(),'end':end.isoformat(),'epoch':epoch}
    if attested>start:return {**report,'state':'new_owner_not_attested_by_start'}
    if observed<end:return {**report,'state':'scheduled'}
    target=out/f'new-observer-{name}.json'
    if target.exists():
        body=doc(target)
        if any(body.get(key)!=value for key,value in report.items()):
            raise SnapshotError('retained cadence receipt belongs to another window or owner')
    else:
        body={**sample(epoch,start.isoformat(),end.isoformat()),**report}
        atomic_write_json(target,body,durable=True)
    summary={**report,'state':'measured','attempts':body['attempts'],'fresh':body['fresh'],
            'full_window_covered':body['full_window_covered'],
            'all_new_on_30s_schedule':body['all_new_on_30s_schedule'],
            'all_publication_gaps_at_most_30s':body['all_publication_gaps_at_most_30s'],
            'max_fresh_gap_seconds':max(body['fresh_publication_gaps_s'],default=None),
            'max_interval_without_fresh_seconds':body.get('max_observed_interval_without_fresh_seconds')}
    if name.startswith('reader-trial-'):
        summary['timings']=trial_observations(body['rows'],name.removeprefix('reader-trial-'),
                        interval_ns=(int(start.timestamp()*1e9),int(end.timestamp()*1e9)))
        summary['fresh_publications_in_window']=body.get('fresh_publications_in_window')
    return summary


def trial_observations(rows,expected_policy,*,interval_ns=None):
    """Report failures and real work clocks together; never time retained output as new work."""
    import math
    qualified=[r for r in rows if r['fresh'] and r['source_ack_completed_ns'] is not None]
    in_window=[r for r in qualified if interval_ns is None or
               (type(r.get('public_status_replaced_ns')) is int and interval_ns[0] <= r['public_status_replaced_ns'] < interval_ns[1])]
    selected=[r for r in in_window if r.get('public_aux_read_policy')==expected_policy]
    def distribution(key):
        values=sorted(r[key] for r in selected if type(r.get(key)) in (int,float)
                      and math.isfinite(r[key]) and r[key]>=0)
        if not values:return {'n':0}
        return {'n':len(values),'p50_ms':values[math.ceil(.5*len(values))-1],
                'p95_ms':values[math.ceil(.95*len(values))-1],'max_ms':values[-1]}
    return {'policy':expected_policy,'logged_cycles':len(rows),'not_qualified':len(rows)-len(qualified),
            'qualified_outside_window':len(qualified)-len(in_window),'qualified_other_policy':len(in_window)-len(selected),
            'qualified_policy_matches':len(selected),
            'independent_reads':distribution('independent_reads_wall_ms'),
            'refresh_start_to_public_replacement':distribution('entered_to_replacement_ms'),
            'source_reply':distribution('reply_ms')}


def captured_minute_image_proofs(catalog, proofs, boot):
    """Count exact hash receipts already produced, without touching data or triggering autofs."""
    from stockagent.data_sync.minute_cache_archive import CONTRACT
    matched=[]
    for im in catalog['images']:
        sha=im['sha_from_pinned_inventory']
        body=dict(contract=CONTRACT+'.full_content_on_remount_v1',boot=boot,
                  path=im['image_path'],original_signature=im['original'],
                  physical_signature=im['current'],sha256=sha)
        key=hashlib.sha256(json.dumps(body,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        receipt=proofs/(key+'.json')
        if receipt.is_file() and not receipt.is_symlink() and doc(receipt)==body:
            matched.append((sha,im['current'][3]))
    return {'scope':'completed original image SHA receipts for this boot; not mount, missing tape, or V8 report readiness',
            'expected':len(catalog['images']),'complete':len(matched),'encoded_bytes_proved':sum(size for _,size in matched)}


def run(out,apply):
    if out.parent!=ROOT/'artifacts/operations' or out.resolve(strict=True)!=out:raise SnapshotError('unexpected rollout evidence root')
    plan=doc(out/'operations-plan.json')
    queue=Path(workspace_volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'
    release=doc(queue/'paper-parts-release.json')
    if (release['indexes']!=plan['indexes'] or release['implementation_sha256']!=plan['parts_sha']
            or release.get('require_physical_D_only') is not True):raise SnapshotError('paper release changed since plan')
    rows=candidates(queue,release);metrics=measure(out,rows)
    head=observer();status={'observed':now().isoformat(),'candidates':rows,'space':metrics,'source_observer':head}
    baseline_path=out/'old-observer-instrumented-full-journal.json'
    window=plan.get('instrumented_baseline')
    if window and now()>=datetime.fromisoformat(window['until']) and not baseline_path.exists():
        old=sample(plan['observer_before']['epoch'],window['since'],window['until'])
        old.update(scope='predeclared old observer, actual panel replacement clocks',window=window)
        atomic_write_json(baseline_path,old,durable=True)
    guest=os.statvfs('/');capacity_ok=100*guest.f_bavail>=5*guest.f_blocks
    status['current_WSL_available_percent']=100*guest.f_bavail/guest.f_blocks
    threshold=out/'first-observed-WSL-five-percent.json'
    if capacity_ok and not threshold.exists():
        observation=space()
        if observation['guest']['C']['available_bytes']*100>=observation['guest']['C']['total_bytes']*5:
            before=doc(out/'space-before.json')
            atomic_write_json(threshold,{'space':observation,'candidates':rows,
                'WSL_guest_net_available_bytes':observation['guest']['C']['available_bytes']-before['guest']['C']['available_bytes'],
                'Windows_C_net_available_bytes':observation['native']['windows_volume_free_bytes']['C:']-before['native']['windows_volume_free_bytes']['C:'],
                'VHDX_allocation_change_bytes':observation['native']['vhdx_allocated_bytes']-before['native']['vhdx_allocated_bytes'],
                'volume_changes_include_other_writers':True},durable=True)
    status['window_state']='awaiting_five_D_restores_C_retirements_and_5_percent_free'
    if head['implementation']==plan['observer_target'] and head['epoch']!=plan['observer_before']['epoch']:
        try:att=doc(bootstrap.physical_boot_receipt(DB))
        except FileNotFoundError:att={}
        rec=att.get('body') or {}
        if (att.get('sha256')!=hashlib.sha256(bootstrap._encode(rec)).hexdigest() or
                any(head[k]!=rec.get(k) for k in ('observer','epoch','implementation')) or not bootstrap.active_owner(DB)):
            status['window_state']='enrolling_new_observer'
        else:
            # Enrollment identity and the validity of the *current* barrier
            # are different facts. Record failed cycles on time instead of
            # hiding a timeout window behind a new "enrolling" status.
            status['current_source_barrier']={'qualified':head.get('valid') is True,'reason':head.get('reason')}
            anchor=out/'new-observer-attested.json'
            if not anchor.exists():atomic_write_json(anchor,{'epoch':head['epoch'],'since':now().strftime('%Y-%m-%d %H:%M:%S')},durable=True)
            stamp=doc(anchor)
            if stamp['epoch']!=head['epoch']:raise SnapshotError('observer changed again during acceptance')
            end=datetime.fromisoformat(stamp['since']).replace(tzinfo=ZONE)+timedelta(minutes=5)
            sample_path=out/'new-observer-cadence.json'
            samples=doc(sample_path) if sample_path.exists() else {}
            if (samples.get('epoch')!=head['epoch'] or samples.get('window_complete') is not True
                    or samples.get('journal_transport')!='complete-json-fields-v1'
                    or samples.get('fresh_edges_contract')!='actual_replacements_with_window_edges_v1'):
                samples=sample(head['epoch'],stamp['since'],end.strftime('%Y-%m-%d %H:%M:%S'))
                # Keep the entire predeclared interval, including timeouts, not a best-of subsequence.
                samples.update(epoch=head['epoch'],end=end.isoformat(),window_complete=now()>=end)
                atomic_write_json(sample_path,samples,durable=True)
            status['window_state']='new_observer_cadence_not_yet_qualified'
            if samples['window_complete'] and samples['all_new_on_30s_schedule']:
                status['window_state']=('new_observer_verified_with_30s_max_gap' if samples['all_publication_gaps_at_most_30s']
                                        else 'new_observer_fresh_but_publication_exceeded_30s')
            elif samples['window_complete']:
                status['window_state']='new_observer_fixed_window_failed'
            status['max_measured_interval_without_fresh_s']=samples.get('max_observed_interval_without_fresh_seconds')
            status['max_publication_gap_seconds']=max(samples['publication_gaps_s'],default=None)
            status['qualified_new_samples']=samples['fresh'];status['attempts']=samples['attempts']
            since=datetime.fromisoformat(stamp['since']).replace(tzinfo=ZONE)
            # The 15-minute window includes the original five and observes its
            # boundaries; the trading window is fixed independently of service health.
            opening=datetime(2026,11,30,8,25,tzinfo=ZONE)
            status['continued_source_cadence']={
                'first_15_minutes':completed_cadence_window(out,'first-15m',head['epoch'],since,
                    since,since+timedelta(minutes=15),now()),
                'next_trading_open':completed_cadence_window(out,'20261130-opening',head['epoch'],since,
                    opening,opening+timedelta(minutes=50),now())}
            trial=out/'native-aux-trial-plan.json'
            if trial.is_file():
                experiment=doc(trial)
                if experiment['epoch']!=head['epoch']:raise SnapshotError('reader trial source epoch changed')
                for label in ('serial','overlap_v1'):
                    start,stop=(datetime.fromisoformat(value) for value in experiment[label])
                    status['continued_source_cadence'][label]=completed_cadence_window(
                        out,'reader-trial-'+label,head['epoch'],since,start,stop,now())
    elif all(x['retired'] for x in rows.values()) and capacity_ok:
        status['window_state']='ready_for_controlled_reenrollment'
        if apply and not (out/'cutover-attempt.json').exists():
            if not (now().hour>=14 or now().hour<6):status['window_state']='waiting_for_safe_offhours'
            elif (head.get('valid') is True and all(head[k]==plan['observer_before'][k] for k in ('observer','epoch','implementation'))
                    and source_index.IMPLEMENTATION==plan['observer_target'] and bootstrap.active_owner(DB)
                    and plan['launcher_sha']==hashlib.sha256((ROOT/'scripts/observe_monitor_sources.py').read_bytes()).hexdigest()
                    and plan['bootstrap_sha']==hashlib.sha256(Path(bootstrap.__file__).read_bytes()).hexdigest()):
                current=subprocess.check_output(['systemctl','show',UNIT,'-p','MainPID','--value'],text=True).strip()
                if current!=str(head['observer'][0]):raise SnapshotError('systemd actor differs from source head')
                ticket={'contract':'source_observer_graceful_transition_v1','boot':bootstrap.boot_id(),'database':str(DB),
                    'target':plan['observer_target'],'issued_at':time.time(),**{k:head[k] for k in ('epoch','observer','implementation')}}
                atomic_write_json(bootstrap.PLANNED_TRANSITION,ticket,durable=True)
                atomic_write_json(out/'cutover-attempt.json',ticket,durable=True)
                subprocess.run(['systemctl','try-restart','--no-block',UNIT],check=True,timeout=10)
                status['window_state']='original_systemd_reenrollment_started'
    status['discord']={}
    live=doc(ROOT/'service_data/discord_bot/service_status.json')
    maintenance=doc(ROOT/'service_data/discord_bot/artifact_backfill_status.json')
    from scripts.observe_tw_day_trade_signal_phases import EXPECTED
    from scripts.tw_signal_phase_evidence import native_discord_warmup_evidence,through_clock
    warm=native_discord_warmup_evidence(ROOT,EXPECTED,now=now())
    if (warm.get('status')=='accepted_all_current_resident_modes'
            and through_clock(warm['completed_at']).date()==now().date()):
        first=out/('native-warmup-first-'+now().date().isoformat()+'.json')
        if not first.exists():atomic_write_json(first,warm,durable=True)
    close=doc(ROOT/'artifacts/data_refresh/tw_public/completed_session/latest.json')
    status['discord']={'gateway':live.get('discord_connected'),'postclose_fast_ready':(live.get('postclose_fast_cache') or {}).get('cache_ready_count'),
        'native_warmup':live.get('startup_inference_warmup'),'native_residency_check':warm,
        'source_close':{'session':close.get('expected_date'),'status':close.get('status'),
            'current':(close.get('after') or {}).get('current'),'issues_per_layer':{k:len(v) for k,v in
            ((close.get('after') or {}).get('derived_errors') or {}).items() if isinstance(v,list)}},
        'maintenance':maintenance.get('maintenance_run'),
        'signal_cache_maintenance':maintenance.get('signal_cache_maintenance_run')}
    admission=out/'discord-qualification-latest.json'
    if admission.is_file():status['discord']['qualified_release_check']=doc(admission)
    days=sorted(out.glob('discord-formal-after-*.json'),key=lambda p:p.stat().st_mtime_ns)
    reference=days[-1] if days else out/'discord-formal-dates-before.json'
    if reference.is_file():
        observed=doc(reference)
        status['discord']['last_formal_readback']={k:observed[k] for k in ('at','release','target','complete_count','modes')}
        status['discord']['last_formal_readback']['evidence']=reference.name
    minute_catalog=out/'v8-fixed-D-catalog-identity.json'
    if minute_catalog.is_file():
        from stockagent.data_sync.minute_cache_archive import _MEDIA_PROOFS
        status['discord']['V8_minute_reader']=captured_minute_image_proofs(
            doc(minute_catalog),_MEDIA_PROOFS,Path('/proc/sys/kernel/random/boot_id').read_text().strip())
    atomic_write_json(out/'rollout-status.json',status,durable=True)
    return status['window_state']


if __name__=='__main__':
    parse=argparse.ArgumentParser(description=__doc__)
    parse.add_argument('--evidence',type=Path,required=True);parse.add_argument('--apply',action='store_true')
    args=parse.parse_args();print(run(args.evidence.absolute(),args.apply))
