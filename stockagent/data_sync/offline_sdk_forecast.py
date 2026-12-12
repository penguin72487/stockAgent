"""Read-only, scoped SDK lifecycle estimates from bound component measurements.

These projections never authorize work or retirement. Actual milestones come
only from the original owner; future stages carry explicit low confidence.
"""
from __future__ import annotations

from datetime import datetime, timezone
import math


CONTRACT = 'stockagent.sdk_lifecycle_calibration.v1'
SCOPE = 'shioaji_sdk_remaining_lifecycle'
BASIS = 'current_phase_and_measured_components_v1'
STAGES = (
    ('e_copy', 'candidate_sdk_writer_ready'),
    ('index', 'candidate_source_indexed'),
    ('repack', 'candidate_E_sealed'),
    ('d_new', 'candidate_D_published'),
    ('reader', 'candidate_reader_ready'),
    ('e_handoff', 'candidate_original_reader_ready'),
    ('old_gc', 'candidate_E_clean'),
    ('retire', 'candidate_C_retired'),
)
PHASES = {'repack': {'offline_replay_pack','offline_working_inventory','offline_working_index_metadata',
                    'offline_working_namespace_recheck','offline_working_archive_inventory'},
          'd_new': {'offline_replay_publish'}, 'e_handoff': {'offline_working_reader','offline_working_clocks'},
          'old_gc': {'offline_archive_cleanup'}, 'retire': {'offline_replay_retire','offline_retirement_recheck'}}


def positive(value):
    return float(value) if type(value) in (int,float) and math.isfinite(value) and value>0 else None


def nonnegative(value):
    return float(value) if type(value) in (int,float) and math.isfinite(value) and value>=0 else None


def stamp(value):
    try:
        result = datetime.fromisoformat(value.replace('Z','+00:00'))
        return result.timestamp() if result.tzinfo is not None else None
    except (ValueError,TypeError,AttributeError,OverflowError):
        return None


def iso(value):
    return datetime.fromtimestamp(value,timezone.utc).isoformat().replace('+00:00','Z')


def bound_model(model, owner, *, boot_id, now):
    """A new boot/source/index or expired measurement invalidates calibration."""
    if (not isinstance(model,dict) or model.get('contract')!=CONTRACT
            or model.get('boot_id')!=boot_id or owner.get('dataset')!='offline-workset-shioaji-sdk'
            or model.get('source_identity')!=owner.get('source_identity')
            or model.get('index_sha256')!=owner.get('index_sha256')
            or not positive(model.get('measured_at_epoch'))
            or not 0<=now-model['measured_at_epoch']<=min(86400,positive(model.get('valid_for_seconds')) or 0)
            or not positive(model.get('sample_count'))):
        return None
    for key in ('files','logical_bytes','encoded_upper_bytes'):
        if positive(model.get(key)) is None:return None
    if (type(model.get('sealed_pack_files')) is not int
            or not 0<=model['sealed_pack_files']<=model['files']):return None
    if (type(owner.get('files')) is not int or model['files']!=owner['files']+1
            or model['logical_bytes']!=owner.get('logical_bytes')):
        return None
    rates=model.get('rates',{})
    normalized={}
    for key in ('pack','namespace','metadata','inventory','d_bytes','c_plan','c_retire'):
        band=rates.get(key,{}) if isinstance(rates,dict) else {}
        if not isinstance(band,dict):return None
        values=[positive(band.get(x)) for x in ('slow','typical','fast')]
        if any(x is None for x in values) or values!=sorted(values):
            return None
        normalized[key]=dict(zip(('slow','typical','fast'),values))
    fixed={}
    for key in ('reader_seconds','handoff_seconds','cleanup_seconds'):
        value=positive(model.get(key))
        if value is None or value>86400:return None
        fixed[key]=value
    return {**model,'rates':normalized,**fixed}


def estimate(row, model, *, owner_stage, now):
    base={'scope':SCOPE,'basis':BASIS,'confidence':'low','state':'sampling','stages':[],
          'generated_at_utc':iso(now),'sample_count':model.get('sample_count',0) if model else 0}
    if row.get('complete_evidence') is True:
        return {**base,'state':'completed','remaining_seconds':0}
    observed=stamp(row.get('observed_at_utc'))
    if observed is None or not -120<=now-observed<=300:
        return {**base,'state':'stale','reason':'receipt_stale'}
    if row.get('state')!='running':
        return {**base,'state':'blocked' if row.get('state')=='blocked' else 'waiting','reason':'owner_not_running'}
    eta=row.get('eta') or {}
    if eta.get('state') in {'stalled','stale','blocked'}:
        return {**base,'state':eta['state'],'reason':'phase_not_progressing'}
    metrics=row.get('metrics',{})
    if owner_stage in {'checking_C_retirement_dependencies', 'waiting_C_inode_references'}:
        return {**base,'reason':'retirement_dependency_not_validated'}
    live_seconds = nonnegative(eta.get('remaining_seconds'))
    measured_eta = eta.get('state') == 'estimated' and live_seconds is not None
    if model is None and owner_stage == 'retiring_C_payload' and measured_eta and all(
            metrics.get(flag) == 1 for _, flag in STAGES[:-1]):
        # A fresh unlink rate still answers the final stage after historic
        # calibration expires. Every preceding stage has actual acceptance.
        fast = nonnegative(eta.get('fastest_seconds'))
        slow = nonnegative(eta.get('slowest_seconds'))
        ending = {'completion_at_utc':iso(now+live_seconds),
                  'fastest_completion_at_utc':iso(now+min(live_seconds, fast if fast is not None else live_seconds)),
                  'slowest_completion_at_utc':iso(now+max(live_seconds, slow if slow is not None else live_seconds))}
        return {**base, **ending, 'state':'estimated', 'remaining_seconds':math.ceil(live_seconds),
                'uses_current_phase_rate':True,
                'stages':[{'id':key,'state':'completed'} for key,_ in STAGES[:-1]]
                         + [{'id':'retire','state':'running',**ending}]}
    if model is None:
        return {**base,'reason':'calibration_missing'}
    files=positive(model.get('files'))
    payload=positive(model.get('logical_bytes'))
    if files is None or payload is None:
        return {**base,'reason':'calibration_missing'}
    remaining_files=max(0,files-min(files,model.get('sealed_pack_files',0)))
    if owner_stage=='streaming_source_into_E_packs':
        remaining_files=max(0,files-(row.get('completed_items') or 0))
    elif owner_stage in {'rechecking_source_namespace','writing_E_inventory'}:
        remaining_files=0
    # ZIP framing and metadata have a bounded explicit allowance until the
    # owner's encoded-byte denominator arrives. No compression ratio promise.
    encoded=positive(model.get('encoded_upper_bytes')) or payload+files*1024
    if row.get('phase')=='offline_replay_publish' and positive(row.get('total_bytes')):
        encoded=max(0,row['total_bytes']-(row.get('completed_bytes') or 0))
    retired_files = nonnegative(metrics.get('candidate_C_files_reclaimed'))
    retirement_total = nonnegative(metrics.get('candidate_C_files_total'))
    to_retire = (retirement_total-retired_files if retired_files is not None
                 and retirement_total is not None and retired_files <= retirement_total <= files else files)
    bands=[]
    for speed in ('fast','typical','slow'):
        rates={key:value[speed] for key,value in model['rates'].items()}
        current_seconds=nonnegative(eta.get('fastest_seconds' if speed=='fast' else
            'slowest_seconds' if speed=='slow' else 'remaining_seconds'))
        if current_seconds is None:current_seconds=nonnegative(eta.get('remaining_seconds'))
        pack=remaining_files/rates['pack']
        current_actual=measured_eta and row.get('phase')=='offline_replay_pack'
        if current_actual:
            pack=current_seconds
        namespace=0 if owner_stage=='writing_E_inventory' else files/rates['namespace']
        inventory=files/rates['inventory']
        initial_check=0
        index_metadata=0
        if owner_stage=='checking_source_namespace':
            initial_check=(current_seconds if measured_eta else files/rates['namespace'])
            index_metadata=files/rates['metadata']
        elif owner_stage=='indexing_source_inventory':
            index_metadata=(current_seconds if measured_eta else files/rates['metadata'])
        if owner_stage=='rechecking_source_namespace' and measured_eta:
            namespace=current_seconds
        if owner_stage=='writing_E_inventory' and measured_eta:
            inventory=current_seconds
        retire_namespace=(0 if owner_stage in {'retirement_planning','retirement_plan_recheck',
                                               'retiring_C_payload','retiring_C_pair'} else files/rates['namespace'])
        retire_plan=(0 if owner_stage in {'retiring_C_payload','retiring_C_pair'} else files/rates['c_plan'])
        if measured_eta:
            if owner_stage=='retirement_source_namespace':
                retire_namespace=current_seconds
            elif owner_stage in {'retirement_planning','retirement_plan_recheck'}:
                retire_plan=current_seconds
        costs={'e_copy':0,'index':0,'repack':initial_check+index_metadata+pack+namespace+inventory,
               'd_new':encoded/rates['d_bytes']+files/rates['inventory'],
               'reader':model.get('reader_seconds',30),'e_handoff':model.get('handoff_seconds',60),
               'old_gc':model.get('cleanup_seconds',60),
               'retire':retire_namespace+retire_plan+to_retire/rates['c_retire']}
        active=next((key for key,_flag in STAGES if row.get('phase') in PHASES.get(key,set())),None)
        if active not in {'repack',None} and measured_eta:
            # Retirement recheck/planning is not the subsequent unlink phase.
            if active!='retire' or row.get('phase')=='offline_replay_retire':
                costs[active]=current_seconds+(files/rates['inventory'] if active=='d_new'
                    and owner_stage!='validating_D_inventory' else 0)
        cursor=now;ends=[]
        for key,flag in STAGES:
            done=metrics.get(flag)==1
            seconds=0 if done else costs[key]
            cursor+=seconds
            ends.append((key,done,seconds,cursor))
        bands.append(ends)
    # Noisy recent per-phase bounds must not invert whole-life intervals.
    for i,(key,flag) in enumerate(STAGES):
        fast,mid,slow=(bands[x][i][3] for x in range(3))
        base['stages'].append({'id':key,'state':'completed' if metrics.get(flag)==1 else
            'running' if row.get('phase') in PHASES.get(key,set()) else 'queued',
            'completion_at_utc':None if metrics.get(flag)==1 else iso(mid),
            'fastest_completion_at_utc':None if metrics.get(flag)==1 else iso(min(fast,mid)),
            'slowest_completion_at_utc':None if metrics.get(flag)==1 else iso(max(slow,mid)),
            'remaining_seconds':math.ceil(max(0,mid-now))})
    fast,mid,slow=(band[-1][3] for band in bands)
    return {**base,'state':'estimated','remaining_seconds':math.ceil(mid-now),
            'completion_at_utc':iso(mid),'fastest_seconds':math.ceil(min(fast,mid)-now),
            'slowest_seconds':math.ceil(max(slow,mid)-now),
            'fastest_completion_at_utc':iso(min(fast,mid)),
            'slowest_completion_at_utc':iso(max(slow,mid)),
            'uses_current_phase_rate':measured_eta}


def public(value, *, now, stale=False, blocked=False):
    """Independent public whitelist: no calibration paths, source IDs or PIDs."""
    if not isinstance(value,dict) or value.get('scope')!=SCOPE or value.get('basis')!=BASIS:
        return None
    state=value.get('state')
    if state not in {'estimated','completed','sampling','waiting','blocked','stale','stalled'}:
        return None
    generated=stamp(value.get('generated_at_utc'))
    if stale or generated is None or not -120<=now-generated<=300:state='stale'
    elif blocked:state='blocked'
    result={'scope':SCOPE,'basis':BASIS,'confidence':'low','state':state,'stages':[],
            'generated_at_utc':iso(generated) if generated is not None else None,
            'uses_current_phase_rate':value.get('uses_current_phase_rate') is True}
    end=stamp(value.get('completion_at_utc'))
    fast=stamp(value.get('fastest_completion_at_utc'))
    slow=stamp(value.get('slowest_completion_at_utc'))
    if fast is None and positive(value.get('fastest_seconds')) is not None and generated is not None:
        fast=generated+value['fastest_seconds']
    if slow is None and positive(value.get('slowest_seconds')) is not None and generated is not None:
        slow=generated+value['slowest_seconds']
    if state=='estimated' and (end is None or end<=now or fast is None or slow is None
                               or not fast<=end<=slow):
        result['state']='sampling'
    if result['state']!='estimated':return result
    result.update(completion_at_utc=iso(end),remaining_seconds=math.ceil(end-now),
        fastest_completion_at_utc=iso(fast),slowest_completion_at_utc=iso(slow),
        fastest_seconds=math.ceil(max(0,fast-now)),slowest_seconds=math.ceil(max(0,slow-now)))
    stages=value.get('stages')
    if not isinstance(stages,list) or len(stages)!=len(STAGES):return None
    for entry,(key,_flag) in zip(stages,STAGES):
        if not isinstance(entry,dict) or entry.get('id')!=key:return None
        selected={'id':key,'state':entry['state'] if entry.get('state') in {'completed','running','queued'} else 'queued'}
        for name in ('completion_at_utc','fastest_completion_at_utc','slowest_completion_at_utc'):
            clock=stamp(entry.get(name));selected[name]=iso(clock) if clock is not None and clock>now else None
        result['stages'].append(selected)
    return result
