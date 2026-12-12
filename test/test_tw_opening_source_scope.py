import csv
import json
from datetime import datetime, timedelta

import pytest

from scripts import activate_tw_public_opening_data as activate
from scripts import update_tw_day_trade_factorized_live as projection
from scripts.watch_tw_public_publication_group import opening_retry_deferral
from stockagent.live import tw_opening_source_scope as scope
from stockagent.training.checkpoint_transport import encode_checkpoint_manifest


NOW = datetime.fromisoformat("2026-12-11T09:00:00+08:00")
NAMES = {"mof_customs_trade", "twse_daily_ohlcv", "tpex_daily_ohlcv"}
UNUSED = {"mof_customs_trade"}


def test_checkpoint_axes_not_family_or_config_name(tmp_path):
    import torch
    path = tmp_path/"selected.pt"
    def save(names):
        torch.save(encode_checkpoint_manifest({"experiment_manifest":{"contracts":{
            "data":{"feature_names":list(names)}, "model":{"feature_names":list(names),"num_features":len(names)}}}}), path)
    save(scope.PRICE_AXES)
    assert set(scope.checkpoint_dependencies(scope.PRICE_ONLY_MODE, path)["unused_collector_sources"]) == scope.PRICE_UNUSED
    assert not scope.checkpoint_dependencies("different-model", path)["unused_collector_sources"]
    save([*scope.PRICE_AXES, "twcad_mof_import_raw"])
    dep = scope.checkpoint_dependencies(scope.PRICE_ONLY_MODE, path)
    assert dep["customs_6053_axes"] == ["twcad_mof_import_raw"] and not dep["unused_collector_sources"]


def event():
    return dict(updated_at_taipei=NOW.isoformat(), registered_dataset_count=3, monitored_dataset_count=3,
                observed_dataset_count=3, registry=[{"dataset":n} for n in NAMES], coverage_complete=True,
                status="degraded", failed_probe_count=1, failed_probe_datasets=list(UNUSED),
                blocking_unapplied_event_count=0, blocking_unapplied_event_datasets=[],
                datasets={n:dict(applied_version="v1", observed_version="v1",
                                 last_probe_status="failed" if n in UNUSED else "ok") for n in NAMES})


def test_unrelated_http_failure_never_means_global_success():
    source = event()
    assert set(scope.scoped_event_versions(source, roster=NAMES, unused=UNUSED, now=NOW)) == NAMES-UNUSED
    assert source["status"] == "degraded" and source["failed_probe_count"] == 1


@pytest.mark.parametrize("failure", ["stale","future","extra_failure","changed","bad_roster","concealed","missing"])
def test_scoped_events_fail_closed(failure):
    source = event()
    if failure == "stale": source["updated_at_taipei"] = (NOW-timedelta(seconds=181)).isoformat()
    if failure == "future": source["updated_at_taipei"] = (NOW+timedelta(seconds=1)).isoformat()
    if failure == "changed": source["datasets"]["twse_daily_ohlcv"]["observed_version"] = "v2"
    if failure == "concealed": source["datasets"]["tpex_daily_ohlcv"]["last_probe_status"] = "failed"
    if failure == "bad_roster": source["registry"][-1] = source["registry"][0]
    if failure == "extra_failure": source["failed_probe_datasets"].append("twse_daily_ohlcv")
    if failure == "missing": source["datasets"].pop("tpex_daily_ohlcv")
    with pytest.raises(ValueError): scope.scoped_event_versions(source, roster=NAMES, unused=UNUSED, now=NOW)


@pytest.mark.parametrize("damage", [None, "clock", "duplicate", "missing_days", "second_failure", "wrong_summary"])
def test_publication_requires_real_complete_row_level_coverage(tmp_path, damage):
    at = NOW-timedelta(minutes=3)
    run = tmp_path/"download_runs"/at.strftime("%Y%m%dT%H%M%S%f")
    run.mkdir(parents=True)
    summary = dict(end_date="2026-12-10", dataset_count=3, failed_count=1,
                   output_dir=str(tmp_path),run_metadata_dir=str(run))
    (run/"download_summary.json").write_text(json.dumps(summary))
    publication = dict(started_at_taipei=at.isoformat(),completed_at_taipei=NOW.isoformat(), phase="preopen_all",
        status="failed", download_end_date="2026-12-10",live_root=str(tmp_path),selected_dataset_count=3,
        selected_datasets=sorted(NAMES),download_metadata_dir=str(run),download_summary=summary,failed_datasets=[{"dataset":next(iter(UNUSED))}])
    rows = [dict(dataset=n,status="failed" if n in UNUSED else "ok",missing_dates_after="0",failed_dates="0",
            coverage_complete="true",rows="2",requested_dates="1",source_unavailable_dates="0",
            output_path=str(tmp_path/f"{n}.parquet")) for n in sorted(NAMES)]
    if damage=="clock": publication["completed_at_taipei"]=(NOW+timedelta(minutes=1)).isoformat()
    if damage=="duplicate": rows[-1]=rows[-2]
    if damage=="missing_days": rows[-1]["missing_dates_after"]="1"
    if damage=="second_failure": rows[-1]["status"]="failed"
    if damage=="wrong_summary": summary["failed_count"]=0
    with (run/"download_report.csv").open("w", newline="") as f:
        writer=csv.DictWriter(f,fieldnames=rows[0]); writer.writeheader(); writer.writerows(rows)
    def verify():
        return scope.scoped_publication(publication,directory=tmp_path,live_root=tmp_path,roster=NAMES,unused=UNUSED,
                                        session="2026-12-11",prior="2026-12-10",now=NOW)
    if damage is None: assert verify()==NOW
    else:
        with pytest.raises(ValueError): verify()


def test_completed_projection_still_requires_eligibility_date_and_real_clock(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from stockagent.live import tw_public_source_guard
    monkeypatch.setattr(tw_public_source_guard,"live_tw_public_source_read_guard",lambda *a, **kw:nullcontext())
    data=dict(status="already_current",source_built_at_utc=(NOW-timedelta(days=1)).isoformat(),
              decision_session=NOW.date().isoformat(),completed_session="2026-12-10",manifest_sha256="a"*64)
    monkeypatch.setattr(projection,"verify_preopen_projection",lambda **kw:data.copy())
    def missing(*a,**kw): raise ValueError("unverified current eligibility")
    monkeypatch.setattr(activate,"exact_opening_context",missing)
    with pytest.raises(ValueError,match="eligibility"):
        projection.verified_projected_opening_inputs(repo=tmp_path,public=tmp_path,observed=NOW)
    monkeypatch.setattr(activate,"exact_opening_context",lambda *a,**kw:{"source_ready_at":NOW.isoformat(),"close_source_ready_at":(NOW-timedelta(days=2)).isoformat(),"close_sha256":"d"*64,"eligible_source_sha256":{"twse":"e"*64,"tpex":"f"*64}})
    out=projection.verified_projected_opening_inputs(repo=tmp_path,public=tmp_path,observed=NOW)
    assert out["fresh_raw_download_claimed"] is False and out["source_generation"]
    data["source_built_at_utc"]=(NOW+timedelta(seconds=1)).isoformat()
    with pytest.raises(ValueError,match="later"): projection.verified_projected_opening_inputs(repo=tmp_path,public=tmp_path,observed=NOW)


def test_writer_yields_only_a_real_failed_same_session_retry():
    prior=dict(phase="preopen_all",status="failed",selected_datasets=sorted(NAMES),
               failed_datasets=[{"dataset":"mof_customs_trade"}], completed_at_taipei=(NOW-timedelta(minutes=36)).isoformat())
    assert opening_retry_deferral(prior, observed=NOW,selected=NAMES)["accepted"] is False
    for case, t in [(dict(prior,status="ok"),NOW), (dict(prior,completed_at_taipei=(NOW-timedelta(days=1)).isoformat()),NOW),
                    (prior,NOW.replace(minute=10)),(dict(prior,selected_datasets=[]),NOW)]:
        assert opening_retry_deferral(case,observed=t,selected=NAMES) is None


def test_revised_official_close_cannot_use_a_stale_same_date_projection(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from scripts import prepare_tw_day_trade_factorized_live as producer
    from stockagent.live import tw_public_source_guard
    monkeypatch.setattr(tw_public_source_guard, "live_tw_public_source_read_guard", lambda *a, **k:nullcontext())
    (tmp_path/"features").mkdir()
    (tmp_path/"features/tw_public_stock_daily.summary.json").write_text('{"output_receipt":{}}')
    monkeypatch.setattr(projection,"verify_preopen_projection",lambda **k:dict(manifest_sha256="m",completed_session="2026-12-10",
        source_built_at_utc=(NOW-timedelta(hours=12)).isoformat(),source_identity={"public_sha":"p","base_source_sha":"old"}))
    monkeypatch.setattr(activate,"exact_opening_context",lambda *a,**k:dict(source_ready_at=NOW.isoformat(),
        close_source_ready_at=(NOW-timedelta(hours=11)).isoformat(),close_sha256="v",eligible_source_sha256={"twse":"s","tpex":"t"}))
    monkeypatch.setattr(producer,"_verified_public_feature_receipt",lambda *a:"p")
    monkeypatch.setattr(producer,"_base_source_identity",lambda *a:"new")
    with pytest.raises(projection.FactorizedPreopenProjectionPending,match="revision"):
        projection.verified_projected_opening_inputs(repo=tmp_path,public=tmp_path,observed=NOW)
    monkeypatch.setattr(producer,"_base_source_identity",lambda *a:"old")
    assert projection.verified_projected_opening_inputs(repo=tmp_path,public=tmp_path,observed=NOW)["source_generation"]
