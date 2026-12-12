"""A live catalogue is not a live (or even parseable) customs distribution."""
from datetime import datetime
import hashlib
import json
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from downloader import download_tw_public_data as owner
from scripts import watch_tw_public_source_events as observer


SPEC = owner.DEFAULT_DATASETS["mof_customs_trade"]
AT = datetime(2026, 12, 11, 8, 25, tzinfo=ZoneInfo("Asia/Taipei"))
URL = "https://official.example/data/6053/csv.csv?ticket=do-not-log"
HEAD = "年度,月份,出口總值(新臺幣千元),進口總值(新臺幣千元),出入超(新臺幣千元),備註\n"
ROW = '115,9,"1,100",1500,-400,\n'
CSV = (HEAD + ROW).encode("utf-8-sig")
SHA = hashlib.sha256(CSV).hexdigest()


def catalog(identity=6053):
    body = json.dumps({"result":{"datasetId":identity, "distribution":[{"resourceDownloadUrl":URL}]}}).encode()
    return {"content":body, "http_status":200, "version":"catalog-version", "body_sha256":hashlib.sha256(body).hexdigest()}


def probe(monkeypatch, request, prior=None):
    monkeypatch.setattr(observer, "_request", request)
    return observer._probe_one(SPEC, observed=AT, previous=prior or {}, limiter=None, args=SimpleNamespace())


@pytest.mark.parametrize("bad", [
    "<html>maintenance</html>", HEAD, HEAD.replace("(新臺幣千元)", "(美元)") + ROW, HEAD+ROW+ROW,
    HEAD+ROW.replace("115,9", "115,13"), HEAD+ROW.replace("1500",""),
    HEAD+ROW.replace("-400","N/A"), HEAD+ROW.replace("115,9","115,9,9"),
])
def test_checked_6053_requires_usable_physical_observations(bad):
    with pytest.raises(ValueError): owner.validate_customs_trade_monthly(bad.encode())


def test_6053_wire_proof_retains_real_month_and_raw_identity(monkeypatch):
    calls=[]
    def first(_session, *, url, previous, **kw):
        if url != URL: return catalog()
        calls.append(previous)
        return {"http_status":200, "content":CSV, "body_sha256":SHA, "version":SHA, "etag":"good"}
    old = {"resources":{URL:{"version":SHA, "etag":"legacy","body_sha256":SHA}}}
    result = probe(monkeypatch, first, old)
    assert calls==[{}] and result.status=="ok"
    resource = result.resources[URL]
    assert resource["wire_proof"]=={"wire_contract":owner.CUSTOMS_TRADE_WIRE_CONTRACT,
                                   "months":1, "latest_period":"2026-09", "sha256":SHA}
    def unchanged(_session, *, url, previous, **kw):
        if url != URL: return catalog()
        assert previous["etag"]=="good"
        return {"http_status":304, "not_modified":True, "body_sha256":SHA, "version":SHA}
    monkeypatch.setattr(observer,"validate_customs_trade_monthly",lambda *_:pytest.fail("304 reparsed"))
    repeat=probe(monkeypatch,unchanged,{"resources":{URL:resource}})
    assert repeat.status=="ok" and repeat.version==result.version
    assert repeat.resources[URL]["wire_proof"]==resource["wire_proof"]


def test_resource_failure_names_actual_leg_without_changing_accepted_version(monkeypatch):
    def reset(_session, *, url, **kw):
        if url != URL:return catalog()
        raise observer.SourceProbeError("TLS reset", evidence={"error_kind":"request_error"})
    result=probe(monkeypatch,reset)
    assert result.status=="failed" and result.http_status is None and result.version is None
    assert result.failed_leg=={"stage":"resource","resource_index":0,"target_host":"official.example",
        "target_path":"/data/6053/csv.csv","catalog_http_status":200,
        "catalog_body_sha256":catalog()["body_sha256"],"all_resources_verified":False}
    state={"datasets":{SPEC.name:{"observed_version":"v1","applied_version":"v1","http_status":304}}}
    changed=observer._apply_probe_results(state,[result],specs_by_name={SPEC.name:SPEC},
        args=SimpleNamespace(slow_interval_seconds=300,medium_interval_seconds=300,fast_interval_seconds=60))
    row=state["datasets"][SPEC.name]
    assert changed==[] and row["observed_version"]==row["applied_version"]=="v1"
    assert row["last_probe_failed_leg"]==result.failed_leg and "ticket" not in json.dumps(result.failed_leg)
    assert row["last_probe_http_status"] is None and row["http_status"]==304

    from scripts.tw_day_trade_guardian_evidence import publication_source_diagnostics
    events = dict(state, updated_at_taipei=AT.isoformat(), failed_probe_datasets=[SPEC.name])
    def diagnosis():
        return publication_source_diagnostics({}, events, known={SPEC.name},
            session_date=AT.date().isoformat(), observed=AT)["by_dataset"][SPEC.name]
    # A failed CSV must be diagnosed even before the day's first group download.
    assert diagnosis() == {"probe_failed":True, "customs_attempt":{
        "stage":"resource", "catalog_http":200, "checked_at":row["last_checked_at_taipei"]}}
    row["last_probe_http_status"] = 502
    assert diagnosis()["customs_attempt"]["request_http"] == 502
    row["last_checked_at_taipei"] = AT.replace(day=10).isoformat()
    assert diagnosis() == {"probe_failed":True}


def test_wrong_catalog_identity_or_html_resource_cannot_ack(monkeypatch):
    bad=probe(monkeypatch,lambda *a,**k:catalog(identity=99))
    assert bad.status=="failed" and bad.failed_leg["stage"]=="catalog" and bad.http_status==200
    page=b"<html>maintenance</html>"
    def page_instead(_session,*,url,**kw):
        return catalog() if url!=URL else {"content":page,"body_sha256":hashlib.sha256(page).hexdigest(),"http_status":200}
    bad=probe(monkeypatch,page_instead)
    assert bad.status=="failed" and bad.failed_leg["stage"]=="resource" and bad.http_status==200
    assert bad.response_sha256==hashlib.sha256(page).hexdigest() and bad.version is None


def test_downloader_does_not_publish_invalid_6053(monkeypatch,tmp_path):
    body=b"<html>temporary upstream message</html>"
    ok=SimpleNamespace(json=lambda:json.loads(catalog()["content"]))
    monkeypatch.setattr(owner,"_http_get",lambda url,**kw:SimpleNamespace(content=body,headers={}) if url==URL else ok)
    result=owner._download_data_gov(SPEC,SimpleNamespace(timeout=5,verify_ssl=True,retries=0,retry_backoff=0,skip_raw=True),tmp_path)
    assert result.status=="failed" and "6053" in result.message and not (tmp_path/(SPEC.name+".parquet")).exists()


@pytest.mark.parametrize("url", [owner.DATA_GOV_DATASET_API.format(dataset_id=6053),
                                "https://opendata.customs.gov.tw/data/6053/csv.csv"])
def test_customs_transport_cannot_fall_back_to_unverified_connection(monkeypatch,url):
    strict_calls=[]
    def fail(_url, **kw):
        strict_calls.append(kw["verify"])
        raise observer.requests.exceptions.SSLError("test issuer not trusted")
    with pytest.raises(observer.SourceProbeError):
        observer._request(SimpleNamespace(get=fail),url=url,previous={},expected_json=True,
                          limiter=SimpleNamespace(wait=lambda:None),args=SimpleNamespace(retries=0,timeout=1))
    assert strict_calls==[True]
    with pytest.raises(ValueError,match="verified HTTPS"):
        owner._http_get(url,timeout=1,verify_ssl=False,retries=0)
