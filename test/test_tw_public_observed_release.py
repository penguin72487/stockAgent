from hashlib import sha256
from types import SimpleNamespace
from datetime import date, datetime
from pathlib import Path

import pytest

from scripts import tw_public_observed_release as report


PAGE = "https://test.invalid/tw-day-trade/"
PATH = "/dashboard-core.js"
DIGEST = sha256(b"delivered-js").hexdigest()
PIN = {"commit":"1"*40, "ui":"2"*64, "code":"3"*64, "assets":{PATH:DIGEST}}
HEADER = {"x-stockagent-ui-version":PIN["ui"], "x-stockagent-public-version":PIN["code"]}


def test_real_browser_fragment_history_and_iframe_are_not_reload_but_same_url_reload_is():
    from scripts.probe_browser_runtime import browser_profile_launch_options
    api = pytest.importorskip('playwright.sync_api')
    with api.sync_playwright() as runtime:
        if not Path(runtime.chromium.executable_path).is_file():
            pytest.skip('Chromium is not installed')
        browser = runtime.chromium.launch(**browser_profile_launch_options('cpu-2d'))
        try:
            page = browser.new_page()
            page.route('**/*',lambda route:route.fulfill(status=200,content_type='text/html',
                body='<a href="#details" id="link">Details</a>'))
            default_events,changes = [],[]
            page.on('framenavigated',lambda frame: default_events.append(frame.url) if frame==page.main_frame else None)
            monitor=report.TopDocumentWatch(page,changes.append)
            page.goto(PAGE)
            monitor.arm_current()
            original=monitor.evidence()['armed_loader']
            page.locator('#link').click()
            page.evaluate("history.pushState({x:1}, '', '#view')")
            page.evaluate('() => new Promise(r => {const f=document.createElement("iframe");f.onload=r;f.src="/aux";document.body.append(f)})')
            assert len(default_events) >= 2 and changes==[0]
            assert monitor.evidence()=={'contract':'chromium_top_document_loader_v1', 'armed_loader':original,
                'last_loader':original,'replacements_after_arm':0}
            old_url=page.url
            page.reload()
            assert page.url==old_url and monitor.evidence()['last_loader']!=original and changes==[0,1]
        finally:
            browser.close()


def response(url, kind, headers=HEADER, body=lambda: b"delivered-js"):
    return SimpleNamespace(url=url, request=SimpleNamespace(resource_type=kind), headers=headers,status=200,body=body)


@pytest.mark.parametrize("case", ["valid","mixed-api","missing-status","extraneous-origin","wrong-url-digest","wrong-body",
                                  "moving-ref","mixed-ui","navigation","missing-asset","missing-shell"])
def test_same_document_release_never_substitutes_a_followup_fetch(case, monkeypatch):
    monkeypatch.setattr(report,"accepted_commit",lambda root:"4"*40 if case=="moving-ref" else PIN["commit"])
    witness=report.SameDocumentRelease(None,PAGE,PIN,require_status=True)
    witness.observe(response(PAGE+"api/published-signals?version=x","fetch"))
    if case!="missing-status":
        witness.observe(response(PAGE+"api/status","fetch", {} if case=="mixed-api" else HEADER))
    body_reads=[]
    def body():
        body_reads.append(1)
        return b"wrong" if case=="wrong-body" else b"delivered-js"
    if case!="missing-asset":
        url=("https://other.invalid" if case=="extraneous-origin" else "https://test.invalid")+PATH+"?v=core-"+(
            "wrong" if case=="wrong-url-digest" else DIGEST)
        witness.observe(response(url,"script",body=body))
    assert not body_reads  # HTTP body inspection is deliberately after the measured paint.
    visible_ui=SimpleNamespace(evaluate=lambda _:"4"*64 if case=="mixed-ui" else PIN["ui"])
    value=witness.finish(None if case=="missing-shell" else response(PAGE,"document"), visible_ui, int(case=="navigation"))
    assert value["verified"] is (case=="valid")
    assert report.verified_commit(value)==(PIN["commit"] if case=="valid" else None)


@pytest.mark.parametrize("case", ["valid","unknown","other-document","no-execution-api","bad-asset-query","replaced-asset",
                                  "duplicate-events","navigation","version-changed"])
def test_independent_execution_browser_must_match_its_own_document(case):
    launch={"accepted_public_release_at_arm":PIN,"accepted_public_commit_at_finish":PIN["commit"] if case!="version-changed" else "8"*40}
    row={"contract":"observed_opening_cdp_release_v1", "document_id":"opening-A", "reasons":[],
         "shell":[PIN["code"],PIN["ui"]], "api_versions":[[PIN["code"],PIN["ui"]]], "meta_ui":PIN["ui"],
         "api_endpoints":["published-signals"] if case=="no-execution-api" else ["status","published-signals"],
         "assets":{PATH:("9"*64 if case=="replaced-asset" else DIGEST)}, "navigations":int(case=="navigation"),
         "queries":{PATH:"bad" if case=="bad-asset-query" else "v=core-"+DIGEST}}
    proof=report.opening_cdp_release(launch, [] if case=="unknown" else [row]*(2 if case=="duplicate-events" else 1),
                                          "another-tab" if case=="other-document" else "opening-A")
    assert report.verified_commit(proof)==(PIN["commit"] if case=="valid" else None)


@pytest.mark.parametrize("case", ["valid","moved_between_phases","unversioned_receipt","slow","no_clock"])
def test_four_original_arms_and_time_bases_without_reopening_receipts(monkeypatch, tmp_path, case):
    from scripts import tw_day_trade_guardian_evidence as guardian
    from scripts.audit_tw_broker_first_trial import public_four_phase_readback
    from scripts.observe_tw_day_trade_signal_phases import EXPECTED
    monkeypatch.setattr(report,"read_release_at_commit",lambda root,commit:PIN|{"commit":commit})

    def gate(phase, source_proofs):
        version=PIN if case!="moved_between_phases" or phase!="preopen" else PIN|{"commit":"9"*40}
        release=report.compare_release(version,version["commit"],shell=[PIN["code"],PIN["ui"]],
            api_versions={(PIN["code"],PIN["ui"])},meta_ui=PIN["ui"],assets=PIN["assets"],problems=[],navigations=0)
        if case=="unversioned_receipt" and phase=="opening": release=None
        source_proofs[phase]={"public_release_readback":release, "latency_target":{"target_ms":1000,"diagnostic_only":False,
            "data_ready_to_visible_ms":{("over_target" if case=="slow" and phase=="futures_preopen" else
                "unverified" if case=="no_clock" and phase=="opening" else "within_target"):list(EXPECTED)}}}
        return {"ready":True,"state":"complete","receipt":phase+".json", "rollover_to_mode_visible_ms":dict.fromkeys(EXPECTED,200)}
    monkeypatch.setattr(guardian,"scheduled_phase_evidence",lambda source_proofs,**_: {
        p:gate(p,source_proofs) for p in ("opening","preopen","futures_preopen")})
    monkeypatch.setattr(guardian,"scheduled_rollover_evidence",lambda source_proofs,**_:gate("rollover",source_proofs))
    result=public_four_phase_readback(date(2026,12,14),directory=tmp_path,calendar_state="open",
        observed=datetime.fromisoformat("2026-12-14T09:19:00+08:00"))
    assert result["all_phases_verified"] is (case in {"valid","slow","no_clock"})
    assert result["all_four_display_stages_within_one_second"] is (case=="valid")
    assert result["phases"]["rollover"]["ledger_execution_applicable"] is False
    assert result["phases"]["opening"]["ledger_execution_applicable"] is True
    assert (result["phases"]["opening"]["state"]=="release_unverified") is (case=="unversioned_receipt")
