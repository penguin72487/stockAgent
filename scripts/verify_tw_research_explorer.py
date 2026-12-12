"""Read-only Chromium acceptance of the deployed stock and macro read models."""
from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path
from time import monotonic
from urllib.parse import urlencode, urlsplit

from playwright.sync_api import expect, sync_playwright

from downloader.artifact_io import atomic_write_json


def reading_layout(page,base,scope):
    registry=page.request.get(base+"/tw-day-trade/api/research-library?kind=topics&scope="+scope)
    assert registry.status==200
    keys=[r["key"] for r in registry.json()["topics"]]
    panels=page.locator("#research-library details[data-topic]");expect(panels).to_have_count(len(keys))
    rendered=panels.evaluate_all("items=>items.map(e=>({key:e.dataset.topic,open:e.open}))")
    assert {p["key"] for p in rendered}==set(keys) and all(p["open"] for p in rendered)
    expect(page.locator("#research-library .rs-overview .rs-preview")).to_have_count(len(keys))
    traps=page.locator(".rs-table,.rl-scroll").evaluate_all("""items=>items.filter(e=>
      e.clientHeight>0 && e.scrollHeight>e.clientHeight+2 && ['auto','scroll'].includes(getComputedStyle(e).overflowY)
    ).map(e=>e.className)""")
    assert not traps,("nested vertical reading scroll",traps)
    return {"declared_topics":len(keys),"simultaneously_open":len(rendered),"vertical_table_traps":len(traps)}


def native_archive_read(page):
    """No clicks: verify a real official scalar, not merely the list of source names."""
    stream=page.locator("#research-raw-stream")
    def approach(item):
        item.evaluate("e=>e.scrollIntoView({block:'start',behavior:'instant'})")
    approach(stream)
    catalog=stream.locator('[data-archive-level="dataset"]')
    target=catalog.filter(has=page.get_by_text("tw-public:twse_api_holidayschedule_holidayschedule",exact=True))
    target.wait_for(state="attached");approach(target)
    member=target.locator('[data-archive-level="member"]').first;member.wait_for(state="attached");approach(member)
    col=member.locator('[data-archive-level="field"][data-archive-key="Name"]')
    col.wait_for(state="attached");approach(col)
    row=col.locator("tbody tr").first;row.wait_for(state="attached")
    assert row.inner_text().strip() and col.evaluate("e=>e.open")
    return {"catalogued":catalog.count(),"checked_field":"TWSE holiday Name","rows":col.locator("tbody tr").count()}


def check(base: str, day: str, *, owner: bool, shots: Path | None):
    u=urlsplit(base)
    private_edge=(u.scheme=="https" and u.netloc=="penguin72487.ddnsgeek.com" and not u.path and not u.query and not u.fragment)
    if owner and u.hostname not in {"127.0.0.1", "::1", "localhost"} and not private_edge:
        raise ValueError("owner acceptance uses the dedicated loopback listener or the declared private HTTPS edge")
    report, problems = {"scope":"owner" if owner else "public","date":day,"stocks":[],"widths":[]}, []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width":1366,"height":850},locale="zh-TW",timezone_id="Asia/Taipei")
        page.set_default_timeout(25000)
        page.on("pageerror", lambda exc: problems.append(str(exc)))
        if not owner:
            # The page shell and each backing API are personal, not a public
            # redacted variant. Reachability alone cannot pass this oracle.
            protected=("/tw-day-trade/stock/","/tw-day-trade/market/",
                "/tw-day-trade/api/research-library?kind=datasets",
                "/tw-day-trade/api/stock-signal-versions","/tw-day-trade/api/stock-score-attribution",
                "/tw-day-trade/api/stock-official-history?symbol=2330")
            report["denied"]={}
            for path in protected:
                res=page.request.get(base+path,timeout=15000)
                body=res.json()
                assert (res.status==403 and "no-store" in {c.strip() for c in res.headers.get("cache-control","").split(",")} and
                        body.get("error") in {"access_denied","personal_research_denied"}),path
                report["denied"][path.split("?")[0]]=res.status
            browser.close()
            return report
        start = monotonic()
        if private_edge:
            edge=page.request.get(base+"/_vpn/identity")
            lane=edge.json()
            if edge.status!=200 or lane.get("role")!="owner":
                raise ValueError("not in the private owner lane")
            report["edge"]={"role":"owner","authentication":lane.get("authentication")}
        page.goto(f"{base}/tw-day-trade/stock/?{urlencode({'symbol':'2330','date':day})}", wait_until="domcontentloaded")
        page.evaluate("window.researchCheck = 'same-document'")
        for i,(symbol,name,expected_group) in enumerate((("2330","台積電","本益比"),("0050","元大台灣50","追蹤指數"),
                                                          ("6488","環球晶","本益比"))):
            if i:
                start=monotonic()
                if not page.locator("#stock-examples").evaluate("d=>d.open"):
                    page.locator("#stock-examples summary").click()
                page.locator("#stock-examples").get_by_role("link",name=f"{symbol} ",exact=False).click()
            expect(page.locator("#native-facts")).to_contain_text(name,timeout=25000)
            expect(page.locator("#native-facts")).to_contain_text(expected_group,timeout=25000)
            profile_ms=round((monotonic()-start)*1000,2)
            page.locator("#stock-chart svg").first.wait_for(state="attached")
            page.locator("#mode-coverage li").first.wait_for(state="attached")
            expect(page.locator("#decision-status")).not_to_contain_text("正在",timeout=25000)
            assert day==page.locator("#research-date").input_value() and page.evaluate("window.researchCheck")=="same-document"
            if symbol=="0050":
                assert "本益比" not in page.locator("#native-facts dt").all_text_contents()
            modes=page.locator("#mode-coverage li")
            assert modes.count()==8
            report["stocks"].append({"symbol":symbol,"visible_profile_ms":profile_ms,"fields":page.locator("#native-facts dt").count(),
                "configured_modes":modes.count(),"target_cards":page.locator("#decision-models .research-card").count(),
                "price_charts":page.locator("#stock-chart svg").count(),"same_document":True})
            if i==0:
                report["reading"]={"stock":reading_layout(page,base,"stock")}
                report["live_score_evidence"]={"verified_links":page.locator(".at-study").count(),
                    "missing_label":page.get_by_text("缺原版輸入證據",exact=False).count()}
                if owner:
                    page.locator("#feature-browser").evaluate("e=>e.scrollIntoView({block:'start',behavior:'instant'})")
                    field=page.get_by_label("搜尋所有特徵");field.fill("每股盈餘")
                    group=page.locator('[data-feature-group="financials"]');group.evaluate("e=>e.scrollIntoView({block:'start',behavior:'instant'})")
                    group.locator("table tbody tr:not([hidden])").first.wait_for(state="attached")
                    chart=page.locator('[data-feature="twpub_financial_eps"]')
                    chart.evaluate("e=>e.scrollIntoView({block:'start',behavior:'instant'})");chart.locator(".research-chart").wait_for(state="attached")
                    field.fill("")
                    report["owner_feature_history"]=True
                    catalogue=page.locator("#raw-field-directory details").filter(has=page.get_by_text("跨資料表：查看全庫已登錄的來源與原始欄位",exact=True))
                    catalogue.evaluate("e=>e.scrollIntoView({block:'start',behavior:'instant'})")
                    catalogue.locator("table tbody tr").first.wait_for(state="attached")
                    report["owner_source_page"]=catalogue.locator("table tbody tr").count()
                    assert report["owner_source_page"]>0
                    more=catalogue.get_by_role("button",name="繼續讀取原始欄位")
                    if more.count():
                        old=catalogue.locator("table tbody tr").first.inner_text()
                        more.first.evaluate("b=>b.scrollIntoView({block:'center'})")
                        page.wait_for_function("""([box,count])=>box.querySelectorAll('table tbody tr').length>count||
                          box.dataset.directoryState==='source_changed'""",arg=[catalogue.element_handle(),report["owner_source_page"]])
                        assert catalogue.locator("table tbody tr").first.inner_text()==old
                        if catalogue.get_attribute("data-directory-state")=="source_changed":
                            expect(catalogue.get_by_role("button",name="從新版清冊重新讀")).to_have_count(1)
                            report["field_continuation"]="source_changed_original_rows_retained"
                        else:report["field_continuation"]="appended_same_generation"
                    report["archive_without_clicks"]=native_archive_read(page)
                if shots:
                    page.evaluate("window.scrollTo(0,0)")
                    page.screenshot(path=str(shots/"stock-desktop.png"))
        page.goto(f"{base}/tw-day-trade/market/?date={day}",wait_until="domcontentloaded")
        page.locator("#market-trends svg").first.wait_for(state="attached")
        report["reading"]["market"]=reading_layout(page,base,"market")
        cards=page.locator(".research-macro-card")
        cards.first.wait_for()
        # Panels use content-visibility. Inspect actually painted contents,
        # not innerText of a below-the-fold box the browser hasn't rendered.
        page.locator("#economy-title").evaluate("el=>el.scrollIntoView({behavior:'instant',block:'start'})")
        assert cards.count()>=6 and "失業率" in page.locator("#native-facts").inner_text()
        card=cards.filter(has_text="失業率")
        assert card.evaluate("d=>d.open")
        card.evaluate("e=>e.scrollIntoView({block:'start',behavior:'instant'})")
        card.locator("svg").wait_for(state="attached")
        assert card.locator("figcaption a").get_attribute("href").startswith("https://data.gov.tw/dataset/")
        report["macro"]={"cards":cards.count(),"unemployment_value":card.locator(".research-macro-value").inner_text(),
                         "daily_charts":page.locator("#market-trends svg").count()}
        for width in (320,390,768,1366,1920):
            page.set_viewport_size({"width":width,"height":850})
            for route in ("market","stock"):
                target=f"{base}/tw-day-trade/{route}/?date={day}"+("&symbol=2330" if route=="stock" else "")
                page.goto(target,wait_until="domcontentloaded")
                page.locator("#native-facts dt" if route=="stock" else ".research-macro-card").first.wait_for()
                if route=="stock":
                    page.locator("#stock-chart svg").first.wait_for(state="attached")
                    assert page.locator("#mode-coverage details").evaluate("d=>d.open")
                else:
                    assert page.locator(".research-macro-card").first.evaluate("d=>d.open")
                page.evaluate("window.scrollTo(0,0)")
                measured=page.evaluate("({scroll:document.documentElement.scrollWidth, viewport:document.documentElement.clientWidth})")
                if measured["scroll"]>measured["viewport"]+1:
                    raise AssertionError(f"horizontal overflow {route} {width}: {measured}")
                report["widths"].append({"page":route,"width":width,**measured})
                if shots and width==390:
                    page.screenshot(path=str(shots/f"{route}-mobile.png"))
        browser.close()
    if problems:
        raise ValueError(f"page errors: {problems}")
    return report


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base",required=True)
    parser.add_argument("--date",type=date.fromisoformat,required=True)
    parser.add_argument("--owner",action="store_true")
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--shots",type=Path)
    args=parser.parse_args()
    if args.output.exists():
        parser.error("use a new readback receipt path")
    if args.shots:
        args.shots.mkdir(parents=True,exist_ok=True)
    receipt=check(args.base.rstrip("/"),args.date.isoformat(),owner=args.owner,shots=args.shots)
    atomic_write_json(args.output,receipt,durable=True)
    if args.owner:
        print(f"owner: {len(receipt['stocks'])} stocks, {receipt['macro']['cards']} macro series, {len(receipt['widths'])} layout checks")
    else:
        print(f"private research withheld on {len(receipt['denied'])} public routes")
