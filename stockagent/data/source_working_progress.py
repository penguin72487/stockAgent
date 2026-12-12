"""Fixed-cohort progress for local source conversions, separate from downloads."""
from __future__ import annotations

import csv
from datetime import UTC,datetime,timedelta
import hashlib
import io
import json
import math
from pathlib import Path
from zoneinfo import ZoneInfo


def load_cohort(path,repo,*,previous=None):
    from stockagent.data.source_working_inventory import SOURCES
    raw = Path(path).read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    census = json.loads(raw)
    if census.get('contract') != 'all_source_working_storage_census_v1' or census.get('code_stable') is not True:
        raise ValueError('a completed stable source census is required')
    prior = (previous.get('resume',{}) if previous
             and previous.get('contract')=='source_working_fixed_cohort_progress_v1'
             and previous.get('cohort_sha256')==digest else {})
    roots = {}
    for row in census['roots']:
        name = row['root']
        if name not in SOURCES or name in roots:
            raise ValueError('unknown or duplicate source in cohort')
        legacy_paths = row.get('legacy_mutable_heads',[])
        checkpoint = prior.get(name,{}) if name!='data_finmind' else {}
        offset = checkpoint.get('offset',0)
        retries = {int(index) for index in checkpoint.get('retry',{})}
        observed_prefix = offset - sum(index < offset for index in retries)
        if not 0 <= offset <= len(legacy_paths) or observed_prefix != checkpoint.get('completed',0):
            offset = 0
        accounted_bytes = checkpoint.get('completed_input_bytes',0) if offset else 0
        items = []
        for index,value in enumerate(legacy_paths):
            if index < offset and index not in retries:
                # The same census and committed cursor bind these completed
                # logical keys. Only unresolved items need live path checks.
                items.append({'path':value,'bytes':0})
                continue
            relative = Path(value)
            if relative.is_absolute() or '..' in relative.parts or relative.as_posix()!=value:
                raise ValueError('unsafe cohort source path')
            source = Path(repo)/name/relative
            if not source.resolve().is_relative_to((Path(repo)/name).resolve()):
                raise ValueError('cohort source escaped registered root')
            try:
                size = source.stat().st_size
            except OSError:
                size = None
            items.append({'path':value,'bytes':size})
        receipt = row.get('receipt_census',{})
        if name=='data_finmind':
            for entry in receipt.get('legacy_receipts',[]):
                relative = Path(entry['receipt'])
                if relative.is_absolute() or '..' in relative.parts or relative.as_posix()!=entry['receipt']:
                    raise ValueError('unsafe original receipt in source cohort')
                items.append({'path':entry['receipt'],'bytes':entry['bytes'],'kind':'finmind_receipt'})
        pending = receipt.get('legacy_mutable_head_count',len(items))
        roots[name] = {'root':name,'observed_at_utc':row.get('observed_at_utc',census['observed_at_utc']),
            'baseline_incremental':row.get('incremental_heads',0),
            'baseline_total':row.get('mutable_heads',0),'baseline_remaining':pending,
            'baseline_remaining_bytes':receipt.get('legacy_mutable_bytes',
                accounted_bytes+sum(x['bytes'] or 0 for x in items)),
            'items':items,'census_state':row['state'],
            'census_issues':row.get('issues',[])+receipt.get('issues',[])+(
                [{'error_type':row.get('error_type','workspace_unavailable')}]
                if row['state'] in {'workspace_unavailable','workspace_or_receipt_unavailable'} else [])}
    return digest,roots


def estimate(remaining_bytes,samples,*,blocked=False,now=None,remaining_items=None):
    """Empirical service-time range; waiting is explicitly never invented."""
    rates = [s['input_bytes']/s['elapsed_seconds'] for s in samples
             if s.get('input_bytes',0)>0 and s.get('elapsed_seconds',0)>0
             and math.isfinite(s['elapsed_seconds'])]
    if remaining_bytes==0 and not remaining_items:
        return {'state':'complete','active_seconds':{'fast':0,'central':0,'slow':0},
                'wall_completion_utc':None,'sample_count':len(rates)}
    minimum = 8 if remaining_items is not None else 3
    if remaining_bytes is None or len(rates)<minimum:
        return {'state':'awaiting_representative_samples','active_seconds':None,
                'wall_completion_utc':None,'sample_count':len(rates)}
    # Include admission, locks and validation in each measurement. These are
    # observed bounds, not a confidence interval or guaranteed worst case.
    usable = [s for s in samples if s.get('input_bytes',0)>0 and s.get('elapsed_seconds',0)>0]
    mean_rate = sum(s['input_bytes'] for s in usable)/sum(s['elapsed_seconds'] for s in usable)
    seconds = {'fast':remaining_bytes/max(rates),'central':remaining_bytes/mean_rate,
               'slow':remaining_bytes/min(rates)}
    basis = 'current cohort compressed input bytes / observed full-turn throughput'
    if remaining_items is not None:
        n = len(usable)
        sx = sum(s['input_bytes'] for s in usable)
        sy = sum(s['elapsed_seconds'] for s in usable)
        sxx = sum(s['input_bytes']**2 for s in usable)
        sxy = sum(s['input_bytes']*s['elapsed_seconds'] for s in usable)
        candidates = [(sy/n,0.),(0.,sxy/sxx)]
        denominator = n*sxx-sx*sx
        if denominator>0:
            beta = (n*sxy-sx*sy)/denominator
            alpha = (sy-beta*sx)/n
            if alpha>=0 and beta>=0:candidates.append((alpha,beta))
        alpha,beta = min(candidates,key=lambda p:sum(
            (s['elapsed_seconds']-p[0]-p[1]*s['input_bytes'])**2 for s in usable))
        central = alpha*remaining_items+beta*remaining_bytes
        ratios = [s['elapsed_seconds']/(alpha+beta*s['input_bytes']) for s in usable]
        seconds = {'fast':central*min(ratios),'central':central,'slow':central*max(ratios)}
        basis = 'nonnegative fit: per-file overhead + compressed input bytes; full measured turns'
    now = now or datetime.now(UTC)
    wall_seconds = seconds
    wall_samples = [{'input_bytes':sample['input_bytes'],
                     'elapsed_seconds':sample['wall_interval_seconds']}
                    for sample in usable if sample.get('wall_interval_seconds',0)>0]
    if len(wall_samples)>=minimum:
        projected = estimate(remaining_bytes,wall_samples,remaining_items=remaining_items,
                             blocked=blocked,now=now)['active_seconds']
        # Independently fitted models can cross outside the sampled sizes.
        # Queue/yield time cannot make any completion scenario faster than
        # the corresponding time spent actually processing those same files.
        wall_seconds = {key:max(seconds[key],projected[key]) for key in seconds}
    return {'state':'waiting_external_condition' if blocked else 'measured_projection',
        'active_seconds':seconds,'wall_seconds':wall_seconds,'wall_completion_utc':None if blocked else {
            key:(now+timedelta(seconds=value)).isoformat() for key,value in wall_seconds.items()},
        'sample_count':len(rates),'basis':basis,
        'unknown_future_waits_included':False}


def summarize(cohort,state):
    rows = []
    for name,base in cohort.items():
        value = state.get(name,{})
        completed = value.get('completed',0)
        remaining = max(0,base['baseline_remaining']-completed)
        byte_known = all(item['bytes'] is not None for item in base['items'])
        left_bytes = max(0,base['baseline_remaining_bytes']-value.get('completed_input_bytes',0))
        if remaining and not base['items'] and not left_bytes:
            byte_known = False
        status = value.get('state','pending')
        if base['census_issues']:
            status = 'census_needs_repair'
        elif not base['baseline_remaining']:
            status = 'immutable_period_owner' if not base['baseline_total'] else 'cohort_complete'
        elif remaining==0:
            status = 'cohort_complete_needs_final_readback'
        elif not base['items']:
            status = 'original_receipt_owner_pending'
        if name=='data_finmind' and status=='bounded_conversion_observed':
            # A successful receipt readback proves that one head was converted,
            # not that the original account owner is still converting now.
            status='original_receipt_owner_pending'
        producer=value.get('producer') or {}
        if status=='original_receipt_owner_pending' and producer.get('migrated_items',0)>0:
            try:age=(datetime.now(UTC)-datetime.fromisoformat(producer['observed_at_utc'])).total_seconds()
            except (ValueError,TypeError,KeyError):age=float('inf')
            fresh=max(60.,3*float(producer.get('elapsed_seconds') or 0))
            if (0<=age<=fresh and not producer.get('deferred') and not producer.get('yielded_to_priority')
                    and not producer.get('waiting_for_longer_idle') and not producer.get('retryable_migration_issues')):
                # These samples describe actual original-owner conversions;
                # counters still advance only after exact cohort readback.
                status='original_owner_conversion_observed'
        retries = value.get('retry',{})
        owner_waits = sum(entry.get('wait_state')=='original_owner_busy' for entry in retries.values())
        source_waits = sum('legacy_generation' in entry for entry in retries.values())
        failures = sum('legacy_generation' not in entry
                       and (bool(entry.get('issues')) or entry.get('wait_state')!='original_owner_busy')
                       for entry in retries.values())
        blocker = value.get('deferred') or value.get('error_type')
        blocked = bool(retries) or status not in {'bounded_conversion_observed','original_owner_conversion_observed',
                                 'cohort_complete','cohort_complete_needs_final_readback'}
        if remaining and source_waits == remaining and not base['census_issues']:
            status = 'waiting_verified_source'
            blocker = 'legacy_parquet_bytes_need_verified_replacement'
            eta = {'state':status,'active_seconds':None,'wall_completion_utc':None,'sample_count':0}
        else:
            eta = estimate(left_bytes if byte_known else None,value.get('samples',[]),
                           blocked=blocked,remaining_items=remaining)
        rows.append({'root':name,'cohort_observed_at_utc':base['observed_at_utc'],
            'total':base['baseline_total'],'incremental':base['baseline_incremental']+completed,
            'remaining':remaining,'remaining_input_bytes':left_bytes if byte_known else None,
            'progress_percent':100*(base['baseline_incremental']+completed)/base['baseline_total']
                if base['baseline_total'] else None,
            'state':status,'blocker':blocker,
            'failed_items':failures,'owner_wait_items':owner_waits,'source_wait_items':source_waits,
            'producer':value.get('producer'),
            'estimate':eta,
            'last_turn_observed_at_utc':value.get('observed_at_utc')})
    return rows


def write_summary(path,*,cohort_sha256,cohort,state,finished=False):
    from downloader.artifact_io import atomic_write_bytes,atomic_write_json
    path = Path(path)
    rows = summarize(cohort,state)
    report = {'contract':'source_working_fixed_cohort_progress_v1',
        'observed_at_utc':datetime.now(UTC).isoformat(),'cohort_sha256':cohort_sha256,
        'provider_calls':0,'source_files_removed':0,'finished_invocation':finished,
        'cohort_complete':all(row['remaining']==0 and not row['failed_items'] and not row['owner_wait_items']
                             and not row['source_wait_items']
                             and row['state']!='census_needs_repair' for row in rows),
        'source_history_complete':False,'roots':rows,'resume':state}
    atomic_write_json(path,report,durable=True)
    out = io.StringIO()
    columns = ('root','cohort_observed_at_utc','total','incremental','remaining','remaining_input_bytes',
               'progress_percent','state','failed_items','owner_wait_items','source_wait_items',
               'fast_seconds','central_seconds','slow_seconds',
               'fast_wall_seconds','central_wall_seconds','slow_wall_seconds','central_completion_utc','eta_state')
    writer = csv.DictWriter(out,fieldnames=columns);writer.writeheader()
    for row in rows:
        seconds = row['estimate']['active_seconds'] or {}
        wall_seconds = row['estimate'].get('wall_seconds') or seconds
        writer.writerow({**{key:row[key] for key in columns if key in row},
            **{f'{key}_seconds':seconds.get(key) for key in ('fast','central','slow')},
            **{f'{key}_wall_seconds':wall_seconds.get(key) for key in ('fast','central','slow')},
            'central_completion_utc':(row['estimate'].get('wall_completion_utc') or {}).get('central'),
            'eta_state':row['estimate']['state']})
    atomic_write_bytes(path.with_suffix('.csv'),out.getvalue().encode('utf-8-sig'),durable=True)
    def duration(value):
        if value<60:return f'{value:.0f} 秒'
        if value<3600:return f'{value/60:.1f} 分'
        if value<86400:return f'{value/3600:.1f} 小時'
        return f'{value/86400:.1f} 天'
    lines = ['# 來源舊工作檔轉換進度','',
        f"觀測時間：{datetime.fromisoformat(report['observed_at_utc']).astimezone(ZoneInfo('Asia/Taipei')).isoformat()}。分母固定於各來源清點時間；新資料追新另由原下載器執行。",
        '數量為現行工作表，不是歷史下載完成度。處理時間依實測逐檔開銷與 bytes 估算；日期另計入已觀測的排隊與讓鎖時間。未來容量／來源等待未知時不填日期。','',
        '|來源|已增量／合計|剩餘|剩餘原檔 GiB|狀態|處理時間（快／中／慢）|預計完成（台北，中估）|',
        '|---|---:|---:|---:|---|---|---|']
    labels = {'pending':'待轉換','bounded_conversion_observed':'轉換中',
        'capacity_deferred':'等待容量驗證','original_owner_busy':'優先讓下載器執行',
        'original_receipt_owner_pending':'原帳號工作者接續處理',
        'original_owner_conversion_observed':'已觀測原帳號轉換',
        'cohort_complete':'這批已增量','cohort_complete_needs_final_readback':'這批已轉換',
        'immutable_period_owner':'既有不可變分段','protected_opening':'開盤保護暫停',
        'deferred':'待重試','census_needs_repair':'清點異常待修',
        'waiting_verified_source':'等待可驗證來源'}
    for row in rows:
        seconds = row['estimate']['active_seconds']
        eta = ('／'.join(duration(seconds[key]) for key in ('fast','central','slow')) if seconds
               else '待取得資料' if row['state']=='waiting_verified_source' else '待實測／等待原執行者')
        size = f"{row['remaining_input_bytes']/1024**3:.3f}" if row['remaining_input_bytes'] is not None else '未知'
        completion = (row['estimate'].get('wall_completion_utc') or {}).get('central')
        completion = datetime.fromisoformat(completion).astimezone(ZoneInfo('Asia/Taipei')).strftime('%m/%d %H:%M') if completion else '待定' if row['remaining'] else '已轉換'
        lines.append(f"|{row['root']}|{row['incremental']:,}／{row['total']:,}|{row['remaining']:,}|{size}|{labels.get(row['state'],row['state'])}|{eta}|{completion}|")
    atomic_write_bytes(path.with_suffix('.md'),('\n'.join(lines)+'\n').encode(),durable=True)
    return report
