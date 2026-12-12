from datetime import datetime,timezone
import json

from scripts.audit_paper_candidate_rollout import classify,sample


def event(i,*,delta=0,old=False,epoch='new',retained=False,missing_ack=False):
    start=1700000000+30*i+delta; stamp=start-60 if old else start+.1
    return {'__REALTIME_TIMESTAMP':str((start+1)*1000000),'MESSAGE':json.dumps({
        'event':'provider_progress_refreshed_inventory_retained' if retained else 'data_monitor_timing',
        'observed_at_utc':datetime.fromtimestamp(start,timezone.utc).isoformat(),
        'publication_clocks':{'contract':'data_monitor_atomic_publication_v1',
            'public_status_replaced_ns':start*10**9+800000000,'source_ack_completed_ns':start*10**9+900000000},
        'bar_publication':{'fresh':True,'state':'verified','source_epoch':epoch,'source_errors':0,
            'source_observed_at_ns':int(stamp*1e9),'source_sequence':7,'date_column_reads':0},
        'source_event_consumers':{'state':'acknowledged','consumers':['dates'] if missing_ack else ['record','dates'],'sequence':7}})}


def test_same_sequence_can_be_reverified_but_old_epoch_timestamp_retention_or_missing_ack_cannot():
    rows=[event(i) for i in range(6)]
    assert classify(rows,'new')['all_new_on_30s_schedule']
    for options in ({'epoch':'other'},{'old':True},{'retained':True},{'missing_ack':True}):
        s=classify([*rows[:3],event(3,**options),*rows[4:]],'new')
        assert s['fresh']==5 and not s['all_new_on_30s_schedule']
    assert not classify([*rows[:3],*rows[4:],event(6)],'new')['all_new_on_30s_schedule']
    tail=classify([*rows[:-1],event(5,delta=2)],'new')
    assert tail['all_new_on_30s_schedule'] and not tail['all_publication_gaps_at_most_30s']


def test_slow_trend_log_is_not_publication_time_and_an_old_log_cannot_prove_it():
    rows=[event(i) for i in range(6)]
    rows[-1]['__REALTIME_TIMESTAMP']=str(int(rows[-1]['__REALTIME_TIMESTAMP'])+4000000)
    observed=classify(rows,'new')
    assert observed['publication_gaps_s'][-1]==30 and observed['worker_log_gaps_s'][-1]==34
    last=json.loads(rows[-1]['MESSAGE']);del last['publication_clocks'];rows[-1]['MESSAGE']=json.dumps(last)
    legacy=classify(rows,'new')
    assert legacy['fresh']==6 and not legacy['publication_gaps_s'] and not legacy['all_new_on_30s_schedule']


def test_journal_requires_full_fields_and_no_unobserved_end_of_declared_window(monkeypatch):
    from scripts import audit_paper_candidate_rollout as audit
    def history(args,**_):
        assert '--all' in args and '--output-fields=MESSAGE' in args
        return '\n'.join(json.dumps(event(i)) for i in range(6))
    monkeypatch.setattr(audit.subprocess,'check_output',history)
    origin=datetime.fromtimestamp(1700000000,timezone.utc)
    from datetime import timedelta
    bounded=sample('new',origin.isoformat(),(origin+timedelta(seconds=300)).isoformat())
    assert bounded['fresh']==6 and not bounded['full_window_covered'] and not bounded['all_new_on_30s_schedule']


def test_fixed_long_window_preserves_failures_and_rejects_late_or_changed_epoch(tmp_path,monkeypatch):
    import pytest
    from datetime import timedelta
    from scripts import audit_paper_candidate_rollout as audit
    start=datetime.fromtimestamp(1700000000,timezone.utc); end=start+timedelta(minutes=15)
    def measure(epoch,since,until):
        assert (epoch,since,until)==('original',start.isoformat(),end.isoformat())
        result=classify([event(0,epoch=epoch),event(1,epoch=epoch,retained=True),event(2,epoch=epoch)],epoch)
        return {**result,'full_window_covered':False}
    monkeypatch.setattr(audit,'sample',measure)
    def read(epoch='original',attested=start,at=end):
        return audit.completed_cadence_window(tmp_path,'first-15m',epoch,attested,start,end,at)
    assert read(at=end-timedelta(microseconds=1))['state']=='scheduled'
    assert read(attested=start+timedelta(seconds=1))['state']=='new_owner_not_attested_by_start'
    assert not list(tmp_path.iterdir())
    first=read()
    assert (first['fresh'],first['attempts'],first['max_fresh_gap_seconds'])==(2,3,60.0)
    assert not first['all_new_on_30s_schedule'] and not first['full_window_covered']
    monkeypatch.setattr(audit,'sample',lambda *_: pytest.fail('failed observation must remain immutable'))
    assert read(at=end+timedelta(minutes=5))==first
    with pytest.raises(audit.SnapshotError,match='another window or owner'):read(epoch='new')


def test_failed_tail_cannot_disappear_from_fresh_gap_measurement(monkeypatch):
    from datetime import timedelta
    from scripts import audit_paper_candidate_rollout as audit
    origin=datetime.fromtimestamp(1700000000,timezone.utc)
    rows=[event(i,retained=i>=7) for i in range(10)]
    monkeypatch.setattr(audit.subprocess,'check_output',lambda *_a,**_k:'\n'.join(map(json.dumps,rows)))
    result=sample('new',origin.isoformat(),(origin+timedelta(minutes=5)).isoformat())
    assert max(result['fresh_publication_gaps_s'])==30
    assert result['fresh_publications_in_window']==7
    assert result['max_observed_interval_without_fresh_seconds']==119.2
    assert result['last_fresh_to_window_end_seconds']==119.2 and not result['all_new_on_30s_schedule']


def test_observer_post_failure_hint_never_qualifies_a_failed_read(tmp_path):
    import sqlite3,hashlib
    from scripts.snapshot_data_refresh_services import _rejected_observer_context as hint
    db=tmp_path/"source.sqlite3"
    assert hint(db)=={"state":"unverified","fresh":False} and not db.exists()
    seen=json.dumps({"epoch":"a"*32,"valid":True,"reason":None}).encode()
    with sqlite3.connect(db) as conn:
        conn.execute("create table source_head(id integer,body blob,sha256 text)")
        conn.execute("insert into source_head values(1,?,?)",(seen,hashlib.sha256(seen).hexdigest()))
    observed=hint(db)
    assert observed["head_marked_valid"] and not observed["fresh"]
    with sqlite3.connect(db) as conn:conn.execute("update source_head set sha256='wrong'")
    assert hint(db)=={"state":"unverified","fresh":False}


def test_independent_public_reads_overlap_but_bar_frame_never_moves_and_errors_propagate():
    import threading
    import pytest
    from scripts.snapshot_data_refresh_services import _public_inventory_inputs as read
    original=threading.get_ident();sync=threading.Barrier(3)
    rows=[{"type":"provider"},{"type":"ticks"},{"type":"bars"}]
    def reader(index):
        def take():
            assert (threading.get_ident()==original)==(index==2)
            sync.wait(timeout=3);return rows[index]
        return take
    result=read(*(reader(i) for i in range(3)),overlap=True)
    assert [r[0] for r in result]==rows and all(r[1]>=0 for r in result)
    assert [r[0] for r in read(*(lambda row=row:row for row in rows),overlap=False)]==rows
    def failed():raise ValueError("invalid source")
    with pytest.raises(ValueError,match="invalid source"):read(failed,lambda:None,lambda:None,overlap=True)


def test_reader_trial_expires_and_never_parallelizes_a_retained_observation():
    from scripts.snapshot_data_refresh_services import _overlap_inventory_reads
    settings = {"STOCKAGENT_MONITOR_AUX_READS":"overlap_v1", "STOCKAGENT_MONITOR_AUX_FROM":"2026-11-30T00:09:00+08:00",
                "STOCKAGENT_MONITOR_AUX_UNTIL":"2026-11-30T00:17:00+08:00"}
    def enabled(time,retained=False,cfg=settings):
        return _overlap_inventory_reads(datetime.fromisoformat(time),retained=retained,settings=cfg)
    assert not enabled("2026-11-29T16:08:59+00:00")
    assert enabled("2026-11-29T16:09:00+00:00")
    assert not enabled("2026-11-30T00:17:00+08:00")
    assert not enabled("2026-11-30T00:12:00+08:00",retained=True)
    for bad in ("", "2026-11-30T01:10:00+08:00","2026-11-30T00:17:00","invalid"):
        assert not enabled("2026-11-30T00:12:00+08:00",cfg={**settings,"STOCKAGENT_MONITOR_AUX_UNTIL":bad})


def test_minute_image_progress_counts_real_complete_original_sha_receipt_not_locks_or_old_boot(tmp_path,monkeypatch):
    import hashlib
    from stockagent.data_sync import minute_cache_archive as media
    from scripts.audit_paper_candidate_rollout import captured_minute_image_proofs
    from stockagent.data_sync import workspace_relocation as relocation
    target=tmp_path/(hashlib.sha256(b"fixed data").hexdigest()+".blob")
    target.write_bytes(b"fixed data")
    current=relocation.signature(target);original=list(current);original[0]+=1
    directory=tmp_path/"private"
    monkeypatch.setattr(media,"_MEDIA_PROOFS",directory)
    from pathlib import Path
    boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    catalog={'images':[dict(sha_from_pinned_inventory=target.stem,image_path=str(target),current=current,original=original)]}
    assert not captured_minute_image_proofs(catalog,directory,boot)['complete']
    media._verified_image_signature(target,original)
    assert captured_minute_image_proofs(catalog,directory,boot)['encoded_bytes_proved']==len(b"fixed data")
    assert not captured_minute_image_proofs(catalog,directory,'another-boot')['complete']
    receipt,=directory.glob('*.json')
    receipt.write_text('{}')
    assert not captured_minute_image_proofs(catalog,directory,boot)['complete']


def test_trial_stage_quantiles_preserve_failure_and_other_policy_denominators():
    from scripts.audit_paper_candidate_rollout import trial_observations
    one=dict(fresh=True,source_ack_completed_ns=4,public_aux_read_policy='overlap_v1',
             independent_reads_wall_ms=2,entered_to_replacement_ms=8,reply_ms=1)
    rows=[one,{**one,'independent_reads_wall_ms':6},
          {**one,'public_aux_read_policy':'serial'},{**one,'fresh':False},{**one,'source_ack_completed_ns':None}]
    x=trial_observations(rows,'overlap_v1')
    assert (x['logged_cycles'],x['qualified_policy_matches'],x['not_qualified'],x['qualified_other_policy'])==(5,2,2,1)
    assert x['independent_reads']==dict(n=2,p50_ms=2,p95_ms=6,max_ms=6)
    assert trial_observations(rows,'untested')['source_reply']=={'n':0}
    edges=trial_observations([{**one,'public_status_replaced_ns':n} for n in (9,10,19,20)],
                             'overlap_v1',interval_ns=(10,20))
    assert edges['qualified_outside_window']==edges['qualified_policy_matches']==2


def test_tick_timing_is_advisory_and_does_not_replace_verified_cache(tmp_path):
    from scripts.snapshot_data_refresh_services import _catalog_snapshot
    previous_states=[]
    def build(_root,*,previous,now,audit_seconds):
        previous_states.append(previous)
        return {"observed":"independent"}, {"version":"tested"}
    def invoke(timing):
        return _catalog_snapshot(tmp_path/"public.json",name="tick",builder=build,observed=None,
                                 audit_seconds=2,timing_sink=timing)
    assert invoke(None)=={"observed":"independent"}
    cache=tmp_path/"tick_inventory_cache.json";old_stamp=cache.stat().st_mtime_ns
    timings={}
    assert invoke(timings)=={"observed":"independent"} and cache.stat().st_mtime_ns==old_stamp
    assert previous_states==[{},{"version":"tested"}]
    assert set(timings)=={"lock_wait","cache_read","build","compare_and_publish"}
    assert all(t>=0 for t in timings.values())
