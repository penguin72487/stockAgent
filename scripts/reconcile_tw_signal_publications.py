#!/usr/bin/env python3
"""Separate overwritten TW publication heads using acknowledged original facts.

No inference, quote acquisition, order, fill or financial-ledger write. Plan is
read-only. Apply requires the deployed channel-aware producer and exact source
generation, then retains the original reference head and restores an opening
index with its original artifact clocks plus an explicit new index-rebuild clock.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from datetime import datetime, time
import hashlib
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from downloader.artifact_io import atomic_write_json  # noqa: E402
from stockagent.live.signal_artifacts import (  # noqa: E402
    read_execution_weight_rows,signal_publication_lease,signal_publication_pointer)

CONTRACT='acknowledged_opening_publication_channel_reindex_v1'
TAIPEI=ZoneInfo('Asia/Taipei')


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def stable(path):
    path=Path(path)
    before=path.stat()
    signature=lambda st:(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
    if before.st_size > 16*1024**2:
        raise ValueError('publication member oversized')
    raw=path.read_bytes()
    if signature(before)!=signature(path.stat()):
        raise ValueError('publication member changed')
    return raw,{'path':str(path),'generation':list(signature(before)),'sha256':sha(raw)}


def opening_pointer(mode,root,repo=ROOT):
    market,identity,day=mode['market'],mode['signal_id'],mode['session_date']
    path=Path(mode['signal_source_path'])
    path=(path if path.is_absolute() else repo/path).resolve(strict=True)
    root=root.resolve(strict=True)
    if not path.is_relative_to(root) or path.name!='summary.json' or path.parent.name!=identity:
        raise ValueError('acknowledged signal source is outside the exact model root')
    raw,proof=stable(path)
    summary=json.loads(raw)
    if (summary.get('market')!=market or summary.get('signal_id')!=identity
            or str(summary.get('asof_date',''))[:10]!=day
            or signal_publication_pointer(summary)!='latest_signal.json'
            or identity not in mode.get('processed_signal_ids',[])):
        raise ValueError('not an acknowledged original opening signal')
    ready,published,written,accepted=[datetime.fromisoformat(str(value).replace('Z','+00:00'))
        for value in (summary['signal_ready_at'],summary['artifact_published_at'],
            summary['execution_pointer_written_at'],mode['signal_at'])]
    if (any(value.utcoffset() is None or value.astimezone(TAIPEI).date().isoformat()!=day
            for value in (ready,published,written,accepted)) or not ready<=published<=written<=accepted):
        raise ValueError('opening publication/acknowledgement clocks disagree')
    weights=path.parent/'execution_weights.json'
    _,weight_proof=stable(weights)
    rows=read_execution_weight_rows(weights,market=market,signal_id=identity)
    if stable(weights)[1]!=weight_proof:
        raise ValueError('execution weights changed')
    pointer={'schema_version':2,'market':market,'signal_id':identity,
        'signal_started_at':summary['signal_started_at'],'signal_ready_at':summary['signal_ready_at'],
        'artifact_published_at':summary['artifact_published_at'],
        'artifact_complete':bool(summary.get('artifact_completed_at')),
        'summary_path':str(path),'weights_path':str(path.parent/'target_weights.parquet'),
        'execution_weights_path':str(weights)}
    return pointer,[proof,weight_proof],len(rows)


def state_anchor(state):
    return {market:{name:mode.get(name) for name in ('signal_id','session_date','signal_at','signal_source_path',
        'processed_signal_ids','positions','pending_entry_orders','pending_reduction_orders')}
        for market,mode in state['modes'].items()}


def prepare(repo=ROOT):
    from stockagent.live.market_config import load_market_configs,resolved_live_output_dir
    from stockagent.live.tw_day_trade_service_sync import captured_paper_read_guard,captured_paper_object
    book=repo/'artifacts/live/tw_day_trade_simulation'
    configs=load_market_configs(repo/'services/discord_bot/markets')
    with captured_paper_read_guard(book,projection_names=('state.json','status.json'),reads_journals=False) as receipt:
        state=captured_paper_object(book/'state.json')
        if state.get('production_order_possible') is not False:
            raise ValueError('explicit paper-only state required')
        entries=[]
        for market in state['enabled_markets']:
            mode=state['modes'][market]
            cfg=configs[market]
            if not cfg.enabled or not cfg.day_trade_simulation_enabled:
                raise ValueError('enabled roster disagrees')
            root=resolved_live_output_dir(cfg)
            root=(root if root.is_absolute() else repo/root).resolve(strict=True)
            original,original_proof=stable(root/'latest_signal.json')
            pointer=json.loads(original)
            if pointer.get('signal_id')==mode['signal_id']:
                continue
            from stockagent.live.tw_day_trade_published_signals import _read_pointer
            detail,_,_= _read_pointer(repo,root,market,'latest_signal.json',datetime.now(TAIPEI))
            if detail['publication_channel']!='reference' or not detail['completed_session_calculation']:
                raise ValueError('refuse to replace a newer or unknown opening decision')
            candidate,sources,count=opening_pointer(mode,root,repo)
            refpath=root/'latest_reference.json'
            if refpath.exists():
                existing,ref_proof=stable(refpath)
                reference,_,_=_read_pointer(repo,root,market,'latest_reference.json',datetime.now(TAIPEI))
                if (reference['publication_channel']!='reference' or not reference['completed_session_calculation']
                        or datetime.fromisoformat(reference['artifact_published_at'])
                        < datetime.fromisoformat(detail['artifact_published_at'])):
                    raise ValueError('independent reference is older or unverified')
            else:ref_proof=None
            entries.append({'market':market,'root':str(root),'opening_pointer':candidate,
                'original_pointer':pointer,'original_pointer_bytes':original.decode(),
                'original_pointer_proof':original_proof,'existing_reference_proof':ref_proof,
                'artifact_sources':sources,'complete_target_count':count})
        anchor=sha(json.dumps(state_anchor(state),sort_keys=True,separators=(',',':')).encode())
    return {'contract':CONTRACT,'prepared_at':datetime.now(TAIPEI).isoformat(),'repo_root':str(repo),
        'state_anchor_sha256':anchor,'engine_run_id':receipt['engine_run_id'],'entries':entries,
        'ledger_writes':0,'broker_orders':0,'original_artifact_clocks_preserved':True}


def apply(plan,output,producer_release,repo=ROOT):
    from stockagent.live.day_trade_maintenance import control_lease
    from stockagent.live.service_code_release import configured_release,native_owner_pid,verify_mounted_source
    from stockagent.live.tw_day_trade_service_sync import read_service_ack_pair
    now=datetime.now(TAIPEI)
    if time(8,30)<=now.time().replace(tzinfo=None)<time(13,40):
        raise ValueError('publication reindex requires off-session window')
    if plan.get('contract')!=CONTRACT or plan.get('repo_root')!=str(repo):
        raise ValueError('foreign publication repair plan')
    report={'contract':CONTRACT,'stage':'preparing','plan_sha256':sha(json.dumps(plan,sort_keys=True).encode()),
        'entries':[],'ledger_writes':0,'broker_orders':0}
    with control_lease(owner='tw-publication-channel-reindex',timeout_seconds=10), ExitStack() as locks:
        if configured_release(repo,role='discord')!=producer_release:
            raise ValueError('unexpected producer release')
        pid=native_owner_pid(repo,role='discord')
        verify_mounted_source(producer_release,repo,pid,role='discord')
        native_source=producer_release.parent/'source/stockagent/live/signal_engine.py'
        if '_publish_signal_pointer(output_root,result.summary,pointer_payload)' not in native_source.read_text():
            raise ValueError('producer does not hold the channel-aware publication lease')
        for root in sorted({row['root'] for row in plan['entries']}):
            locks.enter_context(signal_publication_lease(Path(root)))
        current=prepare(repo)
        if (current['state_anchor_sha256']!=plan['state_anchor_sha256'] or current['entries']!=plan['entries']
                or current['engine_run_id']!=plan['engine_run_id']):
            raise ValueError('publication/acknowledged source changed since plan')
        sync,bot,ack=read_service_ack_pair(repo/'artifacts/live/tw_day_trade_simulation/service_sync.json',
            repo/'artifacts/discord_bot/service_status.json',timeout_seconds=3)
        if not ack['matched'] or not bot['discord_connected'] or not sync.get('ledger_integrity_ready'):
            raise ValueError('native acknowledgement/integrity is not accepted')
        report.update(stage='applying',producer_pid=pid,producer_release=str(producer_release),ack=ack)
        atomic_write_json(output,report,durable=True)
        for entry in plan['entries']:
            root=Path(entry['root'])
            # A durable copy of the complete original head precedes replacement.
            backup=output.parent/'original-heads'/entry['market']/'latest_signal.json'
            from downloader.artifact_io import atomic_write_bytes
            atomic_write_bytes(backup,entry['original_pointer_bytes'].encode(),durable=True)
            if entry['existing_reference_proof'] is None:
                atomic_write_json(root/'latest_reference.json',entry['original_pointer'],durable=True)
            restored={**entry['opening_pointer'],'publication_reindex_contract':CONTRACT,
                'publication_reindexed_at':datetime.now(TAIPEI).isoformat(),
                'publication_reindex_source':'already_acknowledged_original_artifact_not_new_decision'}
            atomic_write_json(root/'latest_signal.json',restored,durable=True)
            from stockagent.live.tw_day_trade_published_signals import _read_pointer
            opening,rows,day=_read_pointer(repo,root,entry['market'],'latest_signal.json',datetime.now(TAIPEI))
            reference,_,_=_read_pointer(repo,root,entry['market'],'latest_reference.json',datetime.now(TAIPEI))
            if opening['publication_channel']!='opening' or reference['publication_channel']!='reference':
                raise ValueError('independent channel readback failed; original head retained for recovery')
            report['entries'].append({'market':entry['market'],'session_date':day,
                'opening_public_key':opening['public_signal_key'],'reference_public_key':reference['public_signal_key'],
                'opening_targets':len(rows),'original_head_backup':str(backup)})
            atomic_write_json(output,report,durable=True)
        report['stage']='verified_applied'
        report['completed_at']=datetime.now(TAIPEI).isoformat()
        atomic_write_json(output,report,durable=True)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=('plan','apply'))
    p.add_argument('--plan',type=Path,required=True)
    p.add_argument('--output',type=Path)
    p.add_argument('--producer-release',type=Path)
    args=p.parse_args()
    if args.action=='plan':
        if args.plan.exists():raise ValueError('use a new plan path')
        result=prepare();atomic_write_json(args.plan,result,durable=True)
    else:
        if args.output is None or args.output.exists() or args.producer_release is None:
            raise ValueError('new output and exact producer release required')
        result=apply(json.loads(args.plan.read_bytes()),args.output,args.producer_release)
    print(json.dumps({'entries':len(result['entries']),'stage':result.get('stage','planned'),
        'ledger_writes':0,'broker_orders':0}))


if __name__=='__main__':
    main()
