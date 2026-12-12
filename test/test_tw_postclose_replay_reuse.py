from datetime import date, datetime
from pathlib import Path
import json

import pytest

from scripts import prepare_tw_day_trade_recovery_batch as batch
from scripts import prepare_tw_day_trade_scoped_repair_batch as scoped
from stockagent.data_sync import closed_opening_replay as retention


def fixture(root):
    session = root / "2026-11-27"
    run = session / "attempt-second"
    market = "tw_paper"
    p = session / "attempt-first" / "candidate" / market / "replay/ledger_repair_manifest.json"
    p.parent.mkdir(parents=True); p.write_text('{"prior":1}')
    digest = batch.repair._sha256(p)
    (run / "candidate").mkdir(parents=True)
    prep, app = run/"candidate/batch_receipt.json", run/"application.json"
    base = dict(session_date=session.name, simulation_only=True, broker_orders=0)
    prep.write_text(json.dumps({**base,"ledger_modified":False,"modes":{
        market:{"status":"candidate_validated_not_applied","candidate_manifest":str(p)},
        "missing":{"status":"waiting_canonical_download"}}}))
    app.write_text(json.dumps({**base,"production_order_possible":False,"status":"blocked_not_applied",
        "live_ledger_replaced":False,"verified":{market:{"manifest_sha256":digest}}}))
    prior={**base,"status":"postclose_recovery_deferred","valuation_only":False,"production_order_possible":False,
        "attempt":str(run),"candidate_receipt":str(prep),"candidate_receipt_sha256":batch.repair._sha256(prep),
        "application_receipt":str(app)}
    return session, market, p, digest, prior


def test_candidate_scoped_to_original_attempt_in_same_session(tmp_path):
    session, m, path, digest, prior = fixture(tmp_path)
    assert batch._blocked_retry_replays(prior,session,{m,"missing"}) == {m:(path,digest)}
    assert batch._blocked_retry_replays(prior,session,{"missing"}) == {}
    assert batch._blocked_retry_replays({**prior,"valuation_only":True},session,{m}) == {}
    assert batch._blocked_retry_replays({**prior,"candidate_receipt_sha256":"0"*64},session,{m}) == {}
    path.write_text('different')
    assert batch._blocked_retry_replays(prior,session,{m}) == {}


@pytest.mark.parametrize("change", [{"live_ledger_replaced":True},{"status":"applied_native_readback_pending"},
    {"production_order_possible":True},{"simulation_only":False},{"broker_orders":1},
    {"session_date":"2026-11-26"},{"verified":{}}])
def test_ineligible_prior_io_never_reused(tmp_path,change):
    session,m,path,digest,prior=fixture(tmp_path)
    app=Path(prior["application_receipt"])
    app.write_text(json.dumps({**json.loads(app.read_text()),**change}))
    assert batch._blocked_retry_replays(prior,session,{m}) == {}


@pytest.mark.parametrize("valid",[True,False])
def test_retry_skips_rebuild_only_after_current_pin_and_keeps_other_market_running(tmp_path,monkeypatch,valid):
    session,m,p,digest,prior=fixture(tmp_path)
    day=date.fromisoformat(session.name);live=tmp_path/"live";live.mkdir()
    (live/"state.json").write_text(json.dumps({"modes":{m:{}, "other":{}}}))
    monkeypatch.setattr(batch,"enabled_day_trade_markets",lambda _: {m,"other"})
    monkeypatch.setattr(batch,"latest_postclose_recovery_session",lambda _:day)
    monkeypatch.setattr(batch.repair,"_has_live_fill",lambda *a:False)
    monkeypatch.setattr(scoped,"_read_committed_state",lambda p:{"modes":{m:{}}})
    built=[]
    def pin(path,root,markets,*,day):
        assert path==p and root==live and str(day)==session.name
        if not valid:raise ValueError("candidate bytes or sources changed")
        return {"manifest_sha256":digest,"manifest":{"market":m,"anchor":batch.repair._anchor({}),"minute_curves":{"original":True}}}
    monkeypatch.setattr(scoped,"pin_strict_candidate",pin)
    def check(a):
        built.append(a.market)
        return {"unverified_official_open_symbols":[],"missing_minute_symbols":1}
    monkeypatch.setattr(batch.repair,"plan_published_revisions",check)
    report=batch.prepare_batch(day,tmp_path/"next",tmp_path,live,{m,"other"},scheduled_recovery=True,
        now=datetime.fromisoformat(session.name+"T18:00:00+08:00"),retry_replays={m:(p,digest)})
    assert report["modes"]["other"]["status"]=="waiting_canonical_download"
    assert set(built)==({"other"} if valid else {m,"other"})
    assert report["modes"][m].get("reused_verified_candidate",False)==valid
    assert report["ledger_modified"] is False and report["broker_orders"]==0


def test_retirement_cannot_mark_a_reused_candidate_superseded(tmp_path,monkeypatch):
    s,m,p,sha,_=fixture(tmp_path)
    fake=dict(source=str(tmp_path),inode=24,manifest=str(p),manifest_sha256=sha,
        application=str(s/"attempt-first/application.json"),application_sha256="2"*64,
        session=s.name,market=m,expected={})
    monkeypatch.setattr(retention,"binding",lambda *a:fake)
    monkeypatch.setattr(retention,"control",lambda *a:({"active_retry_replay_hashes":{m:sha}},None))
    with pytest.raises(ValueError,match="retains this replay"):retention.current_binding(tmp_path,fake)


def test_valuation_only_retry_preserves_original_clock_and_cannot_request_fills(tmp_path,monkeypatch):
    session,m,_,_,prior=fixture(tmp_path)
    day=date.fromisoformat(session.name)
    path=session/"attempt-first"/"candidate"/m/"valuation/retained_minute_curve.json"
    path.parent.mkdir();path.write_text(json.dumps({"market":m,"created_at":"original","proof":{"retained_fills":3}}))
    digest=batch.repair._sha256(path)
    prep,app=Path(prior["candidate_receipt"]),Path(prior["application_receipt"])
    data=json.loads(prep.read_text());data["modes"][m].update(status="retained_curve_candidate_validated_not_applied",candidate_manifest=str(path))
    prep.write_text(json.dumps(data))
    a=json.loads(app.read_text());a["verified"][m]={"kind":"retained_valuation","manifest_sha256":digest};app.write_text(json.dumps(a))
    prior.update(valuation_only=True,candidate_receipt_sha256=batch.repair._sha256(prep))
    pins=batch._blocked_retry_replays(prior,session,{m},valuation_only=True)
    assert pins=={m:(path,digest)}
    assert not batch._blocked_retry_replays(prior,session,{m},valuation_only=False)
    live=tmp_path/"live";live.mkdir();checks=[]
    monkeypatch.setattr(batch,"enabled_day_trade_markets",lambda _: {m})
    monkeypatch.setattr(batch,"latest_postclose_recovery_session",lambda _: day)
    monkeypatch.setattr(batch.repair,"_has_live_fill",lambda *a:True)
    def pin(p,ledger,*,day,manifest):
        assert p==path and ledger==live and manifest["created_at"]=="original"
        return {"manifest_sha256":digest,"source_revalidate":lambda:checks.append("checked")}
    monkeypatch.setattr(batch,"_pin_retained_curve",pin)
    monkeypatch.setattr(batch.repair,"prepare",lambda *a:pytest.fail("valuation retry must never build fills"))
    monkeypatch.setattr(batch,"prepare_retained_curve",lambda *a:pytest.fail("unexpected second output"))
    result=batch.prepare_batch(day,tmp_path/"next",tmp_path,live,{m},valuation_only=True,repair_retained_curves=True,
        scheduled_recovery=True,now=datetime.fromisoformat(session.name+"T18:00:00+08:00"),retry_replays=pins)
    assert checks==["checked"] and result["broker_orders"]==0 and result["ledger_modified"] is False
    assert result["modes"][m]=={"status":"retained_curve_candidate_validated_not_applied","retained_fills":3,
                               "candidate_manifest":str(path),"reused_verified_candidate":True}


def test_scheduled_capacity_failure_retries_same_manifest_then_rebuilds_on_new_evidence(tmp_path,monkeypatch):
    from contextlib import nullcontext
    from stockagent.live import day_trade_maintenance
    from scripts import replay_tw_day_trade_interrupted_session as interrupted

    day=date(2026,11,27);m="paper";live=tmp_path/"live";live.mkdir()
    mono={"data":"first"};calls=[]
    monkeypatch.setattr(batch,"service_path",lambda _:live)
    monkeypatch.setattr(batch,"enabled_day_trade_markets",lambda _: {m})
    monkeypatch.setattr(batch,"recovery_source_generation",lambda _:mono["data"])
    monkeypatch.setattr(batch,"recovery_financial_generation",lambda *_:"same-book")
    monkeypatch.setattr(batch,"recovery_opening_scope_confirmed",lambda *a,**k:True)
    monkeypatch.setattr(batch,"latest_postclose_recovery_session",lambda _:day)
    monkeypatch.setattr(day_trade_maintenance,"control_lease",lambda:nullcontext({"acquired":True}))
    monkeypatch.setattr(interrupted,"stage_for_postclose_owner",lambda *a,**k:{})
    def prepare(d,root,*a,**kw):
        pins=kw.get("retry_replays",{});calls.append(dict(pins))
        root.mkdir()
        if pins:p=pins[m][0]
        else:
            p=root/m/"replay/ledger_repair_manifest.json";p.parent.mkdir(parents=True)
            p.write_text(json.dumps({"model":m,"generation":mono["data"]}))
        out=dict(simulation_only=True,broker_orders=0,ledger_modified=False,session_date=str(d),
            modes={m:dict(status="candidate_validated_not_applied",candidate_manifest=str(p),reused_verified_candidate=bool(pins))})
        (root/"batch_receipt.json").write_text(json.dumps(out))
        return out
    def apply(d,path,*,manifests,**kw):
        path.write_text(json.dumps(dict(session_date=str(d),simulation_only=True,production_order_possible=False,
            broker_orders=0,live_ledger_replaced=False,status="blocked_not_applied",
            verified={m:{"manifest_sha256":batch.repair._sha256(manifests[0])}})))
        raise RuntimeError("capacity deferred")
    monkeypatch.setattr(batch,"prepare_batch",prepare);monkeypatch.setattr(batch,"apply_verified_batch",apply)
    def invoke(t):
        return batch.run_automatic_postclose_recovery(live_dir=live,markets_dir=tmp_path,receipt_root=tmp_path/"queue",
            expected_markets={m},target_markets={m},observed=datetime.fromisoformat(str(day)+"T"+t+"+08:00"))
    first=invoke("18:00:00");second=invoke("18:20:00")
    assert first["status"]==second["status"]=="postclose_recovery_deferred"
    assert not calls[0] and calls[1][m][0].is_relative_to(Path(first["attempt"]))
    assert second["active_retry_replay_hashes"]=={m:calls[1][m][1]}
    assert first["attempt"]!=second["attempt"] and first["application_receipt"]!=second["application_receipt"]
    assert len(list((tmp_path/"queue").rglob("ledger_repair_manifest.json")))==1
    mono["data"]="new";third=invoke("18:21:00")
    assert third["status"]=="postclose_recovery_deferred" and not calls[2]
    assert len(list((tmp_path/"queue").rglob("ledger_repair_manifest.json")))==2
