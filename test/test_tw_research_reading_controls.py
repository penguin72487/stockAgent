"""Reading state controls only presentation, not source scope or data authority."""
import os
from pathlib import Path
from urllib.parse import urlsplit,parse_qs

from playwright.sync_api import expect, sync_playwright

ROOT=Path(__file__).resolve().parents[1]


def test_defaults_manual_collapse_replacement_and_keyboard_in_a_private_tab():
    assets=Path(os.getenv("TW_RESEARCH_UI_DIR",ROOT/"services/tw_day_trade_dashboard"))
    doc="""<body data-research-page="market"><main class="research-main">
    <div id="reading-controls"><button data-read-all>展開</button><button data-read-none>收合</button></div>
    <section class="panel" id="first"><h2>行情</h2><p>資料一</p></section>
    <section class="panel" id="last"><h2>新聞</h2><details id="child"><summary>來源</summary><p>明細</p></details></section></main>"""
    with sync_playwright() as api:
        browser=api.chromium.launch();page=browser.new_page()
        page.route("http://reading.test/",lambda r:r.fulfill(body=doc,content_type="text/html"))
        def launch():
            page.goto("http://reading.test/");page.add_script_tag(path=str(assets/"research-library.js"))
        launch()
        expect(page.locator("main details[open]")).to_have_count(3)
        last=page.locator("#last > details");last.locator(":scope > summary").focus();page.keyboard.press("Space")
        expect(last).not_to_have_attribute("open","");expect(page.locator("#first > details")).to_have_attribute("open","")
        launch();expect(last).not_to_have_attribute("open","")
        page.locator("[data-read-none]").click();expect(page.locator("details[open]")).to_have_count(0)
        page.evaluate("""()=>{const g=StockAgentResearchReading.group('late','晚到分類'); document.querySelector('main').append(g.el);g.el.id='late'}""")
        expect(page.locator("#late")).not_to_have_attribute("open","")
        page.locator("[data-read-all]").click();expect(page.locator("details:not([open])")).to_have_count(0)
        assert page.locator("#last h2").count()==1
        browser.close()


def test_visible_work_does_not_fetch_closed_or_detached_sections():
    assets=Path(os.getenv("TW_RESEARCH_UI_DIR",ROOT/"services/tw_day_trade_dashboard"))
    with sync_playwright() as api:
        browser=api.chromium.launch();page=browser.new_page(viewport={"width":390,"height":700})
        page.set_content('<main class="research-main"><div style="height:2200px"></div><div id="root"></div></main>')
        page.add_script_tag(path=str(assets/"research-library.js"))
        page.evaluate("""()=>{const R=StockAgentResearchReading,g=R.group('one','稍後讀取');g.el.id='one';g.body.textContent='尚未讀取';
          document.querySelector('#root').append(g.el);g.el.open=false;window.receipts=0;
          R.near(g.body,()=>{window.receipts++;g.body.textContent='來源已讀'});
          const dead=document.createElement('div');document.querySelector('main').append(dead);R.near(dead,()=>window.receipts+=100);dead.remove();
        }""")
        page.locator("#one").evaluate("e=>e.scrollIntoView()")
        assert page.evaluate("window.receipts")==0
        page.locator("#one summary").click();expect(page.locator("#one .rs-body")).to_have_text("來源已讀")
        assert page.evaluate("window.receipts")==1
        browser.close()


def test_draft_date_is_not_applied_and_changed_cursor_keeps_already_read_news():
    assets=Path(os.getenv("TW_RESEARCH_UI_DIR",ROOT/"services/tw_day_trade_dashboard"))
    day="2026-11-25";captured=[]
    with sync_playwright() as api:
        browser=api.chromium.launch();page=browser.new_page()
        def serve(route):
            u=urlsplit(route.request.url)
            if u.path=="/":
                return route.fulfill(content_type="text/html",body='<body data-research-page="market"><main class="research-main"><div id="research-library"></div><div style="height:3500px"></div><div id="reading-observations"></div><div id="reading-instruments"></div></main></body>')
            if u.path!="/tw-day-trade/api/research-library":return route.abort()
            q={k:v[0] for k,v in parse_qs(u.query).items()};captured.append(q)
            dto=dict(contract="tw_research_library_v1",kind=q["kind"],scope="market",read_only=True)
            if q["kind"]=="topics":dto.update(topics=[dict(key="news",label="新聞",view="events",group="事件")])
            else:
                next_page="cursor" in q
                dto.update(topic="news",view="events",label="新聞",asof=q["asof"],start=q.get("start"),end=q.get("end",q["asof"]),
                    sections=[dict(status="source_changed" if next_page else "verified",next_cursor=None if next_page else "old",
                                   rows=[] if next_page else [dict(date=day,label="已核對的原標題")])])
            return route.fulfill(json=dto)
        page.route("http://reading.test/**",serve);page.goto("http://reading.test/")
        page.add_script_tag(path=str(ROOT/"services/public_dashboards/dashboard-core.js"))
        for f in ["research-archive.js","research-visuals.js","research-library.js"]:page.add_script_tag(path=str(assets/f))
        page.evaluate("(day)=>StockAgentResearchLibrary.context({page:'market',day,plainTable:()=>document.createElement('table'),timeChart:()=>document.createElement('div')})",day)
        expect(page.locator("#topic-news [data-read-status]").first).to_have_attribute("data-read-status","ready")
        page.get_by_label("觀測起始日").fill("2026-11-01")
        page.locator("#records-news").evaluate("e=>e.scrollIntoView({block:'start'})")
        expect(page.locator("#records-news")).to_contain_text("不與新版混接")
        expect(page.locator("#records-news")).to_contain_text("已核對的原標題")
        assert any(q.get("cursor")=="old" and "start" not in q for q in captured)
        page.get_by_role("button",name="套用期間").click()
        expect(page.locator("#topic-news [data-read-status]").first).to_have_attribute("data-read-status","ready")
        assert any(q.get("start")=="2026-11-01" for q in captured)
        browser.close()


def test_visible_topic_recovers_without_click_but_forbidden_source_is_not_retried():
    assets=Path(os.getenv("TW_RESEARCH_UI_DIR",ROOT/"services/tw_day_trade_dashboard"))
    day="2026-11-25";calls={"news":0,"calendar":0}
    with sync_playwright() as api:
        browser=api.chromium.launch();page=browser.new_page()
        def serve(route):
            url=urlsplit(route.request.url)
            if url.path=="/":
                return route.fulfill(content_type="text/html",body='<body data-research-page="market"><main class="research-main"><div id="research-library"></div><div id="reading-observations"></div><div id="reading-instruments"></div></main></body>')
            if url.path!="/tw-day-trade/api/research-library":return route.abort()
            q=parse_qs(url.query)
            dto=dict(contract="tw_research_library_v1",scope="market",kind=q["kind"][0])
            if q["kind"]==["topics"]:
                dto.update(topics=[dict(key=k,label=v,group="事件",view="events") for k,v in [("news","新聞"),("calendar","行事曆")]])
            else:
                k=q["topic"][0];calls[k]+=1
                if k=="calendar":return route.fulfill(status=403,json={"error":"private source denied"})
                if calls[k]==1:return route.fulfill(status=503,body="Service Unavailable",content_type="text/plain")
                dto.update(topic=k,asof=q["asof"][0],start=None,end=q["end"][0],label="新聞",view="events",
                    sections=[dict(status="verified",rows=[dict(date=day,label="已核對的原標題")])])
            return route.fulfill(json=dto)
        page.route("http://reading.test/**",serve);page.goto("http://reading.test/")
        page.add_script_tag(path=str(ROOT/"services/public_dashboards/dashboard-core.js"))
        for f in ["research-archive.js","research-visuals.js","research-library.js"]:page.add_script_tag(path=str(assets/f))
        page.evaluate("(day)=>StockAgentResearchLibrary.context({page:'market',day,plainTable:()=>document.createElement('table'),timeChart:()=>document.createElement('div')})",day)
        expect(page.locator("#topic-news [data-read-status]").first).to_have_attribute("data-read-status","ready")
        expect(page.locator("#topic-calendar [data-read-status]").first).to_have_attribute("data-read-status","error")
        assert calls=={"news":2,"calendar":1}
        browser.close()


def test_native_archive_is_readable_end_to_end_by_scrolling_without_leaking_private_columns():
    assets=Path(os.getenv("TW_RESEARCH_UI_DIR",ROOT/"services/tw_day_trade_dashboard"))
    calls=[];dataset="tw-public:test"
    with sync_playwright() as api:
        browser=api.chromium.launch();page=browser.new_page()
        def serve(route):
            u=urlsplit(route.request.url)
            if u.path=="/":
                return route.fulfill(content_type="text/html",body='<body data-research-page="market"><main class="research-main"><div id="research-library"></div><div id="reading-instruments"></div><div id="reading-observations"></div><div id="research-archive" style="margin-top:2000px"></div><div id="raw-field-directory"></div></main></body>')
            q={k:v[0] for k,v in parse_qs(u.query).items()};calls.append(q);kind=q["kind"]
            if kind=="topics":return route.fulfill(json=dict(contract="tw_research_library_v1",scope="market",kind=kind,topics=[]))
            dto=dict(contract="tw_research_archive_v1",kind=kind,status="observed")
            if kind=="datasets":dto["datasets"]=[dict(id=dataset,label="原表甲",family="tw-public")]
            else:
                assert q["dataset"]==dataset;dto.update(dataset=dataset,members_revision="A")
                if kind=="members":dto.update(offset=0,total=1,members=[dict(index=0,label="資料表甲")])
                else:
                    assert q["members_revision"]=="A" and q["member"]=="0";dto.update(member=0,version="vA")
                    if kind=="columns":dto.update(offset=0,total=2,columns=[dict(key="公告",can_read=True),dict(key="密鑰",can_read=False)])
                    elif kind=="records":
                        assert q["field"]=="公告" and q["version"]=="vA";dto.update(field="公告",source_rows=2,dimensions=[])
                        if q["position"]=="0":dto.update(rows=[dict(row=0,date="2026-11-25",state="observed",value="舊版真實公告")],next_position=1)
                        else:dto.update(status="source_changed",version="vB",rows=[dict(row=1,value="不可混入")])
                    else:raise AssertionError(q)
            return route.fulfill(json=dto)
        page.route("http://reading.test/**",serve);page.goto("http://reading.test/")
        page.add_script_tag(path=str(ROOT/"services/public_dashboards/dashboard-core.js"))
        for f in ["research-archive.js","research-visuals.js","research-library.js"]:page.add_script_tag(path=str(assets/f))
        page.evaluate("""()=>StockAgentResearchLibrary.context({page:'market',day:'2026-11-25',timeChart:()=>document.createElement('div'),
          plainTable:(_,rows)=>{const t=document.createElement('table');for(const row of rows){const tr=t.insertRow();for(const x of row)tr.insertCell().textContent=x;}return t;}})""")
        archive=page.locator("#research-raw-stream");archive.wait_for(state="attached")
        assert archive.evaluate("e=>e.previousElementSibling.id==='raw-field-directory'")
        assert not any(c.get("kind") in ("members","columns","records") for c in calls)
        archive.evaluate("e=>e.scrollIntoView({block:'start'})")
        col=archive.locator('[data-archive-level=field]');expect(col).to_contain_text("舊版真實公告")
        col.locator(".rs-raw-sentinel").last.evaluate("e=>e.scrollIntoView({block:'center'})")
        expect(col).to_contain_text("不與新版混接")
        expect(archive).to_contain_text("敏感欄位，不展示原值")
        assert "不可混入" not in col.inner_text()
        assert len([c for c in calls if c["kind"]=="datasets"])==1
        assert col.evaluate("e=>e.open") and len([c for c in calls if c.get("field")=="公告"])==2
        browser.close()


def test_custom_range_older_plot_and_raw_rows_follow_same_original_cursor():
    assets=Path(os.getenv("TW_RESEARCH_UI_DIR",ROOT/"services/tw_day_trade_dashboard"))
    reads=[]
    with sync_playwright() as api:
        browser=api.chromium.launch();page=browser.new_page()
        def serve(route):
            u=urlsplit(route.request.url)
            if u.path=="/":
                return route.fulfill(content_type="text/html",body='<body data-research-page="market"><main class="research-main"><div id="research-period"></div><div id="research-library"></div><div style="height:1800px"></div><div id="reading-observations"></div><div id="reading-instruments"></div><div id="research-archive"></div></main></body>')
            q={k:v[0] for k,v in parse_qs(u.query).items()};reads.append(q);kind=q["kind"]
            if kind=="datasets":return route.fulfill(json=dict(contract="tw_research_archive_v1",kind=kind,datasets=[]))
            base=dict(contract="tw_research_library_v1",scope="market",kind=kind)
            if kind=="topics":base.update(topics=[dict(key="global_indices",label="海外指數",group="行情",view="trends")])
            else:
                older=q.get("cursor")=="older"
                value=11. if older else 21.
                date="2024-01-02" if older else ("2024-01-25" if q.get("start") else q["end"])
                base.update(topic=q["topic"],asof=q["asof"],start=q.get("start"),end=q["end"],view="trends",
                    sections=[dict(status="verified",next_cursor="older" if q.get("start") and not older else None,
                        series=[dict(key="a",label="行情",unit="點",series=[dict(date=date,value=value)])])])
            return route.fulfill(json=base)
        page.route("http://reading.test/**",serve);page.goto("http://reading.test/")
        page.add_script_tag(path=str(ROOT/"services/public_dashboards/dashboard-core.js"))
        for f in ["research-archive.js","research-visuals.js","research-library.js"]:page.add_script_tag(path=str(assets/f))
        page.evaluate("""()=>StockAgentResearchLibrary.context({page:'market',day:'2024-01-25',
            plainTable:()=>document.createElement('table'),timeChart:x=>{const f=document.createElement('figure');
            f.textContent=x.rows[0].date+' '+x.rows[0].value;return f;}})""")
        p=page.locator("#topic-global_indices .rs-chart-batch")
        expect(p.first).to_contain_text("21")
        page.get_by_label("觀測起始日").fill("2024-01-01");page.get_by_label("觀測終止日").fill("2024-01-31")
        page.get_by_role("button",name="套用期間").click()
        expect(p.first).to_contain_text("2024-01-25 21")
        expect(p.nth(1)).to_contain_text("2024-01-02 11")
        assert any(q.get("cursor")=="older" and q.get("start")=="2024-01-01" and q["end"]=="2024-01-31" for q in reads)
        page.get_by_label("資料時鐘").select_option("then")
        expect(page.locator("#research-period [role=status]")).to_contain_text("截止 2024-01-25")
        expect(p.first).to_contain_text("2024-01-25 21")
        assert any(q.get("asof")=="2024-01-25" and q.get("end")=="2024-01-25" for q in reads)
        browser.close()


def test_delta_returns_to_full_range_even_when_other_greek_source_is_unavailable():
    assets=Path(os.getenv("TW_RESEARCH_UI_DIR",ROOT/"services/tw_day_trade_dashboard"))
    requested=[]
    series=[
        {"key":"model_straddle_delta","label":"策略 Delta"},
        {"key":"official_contract_delta","label":"官方 Delta"},
        {"key":"option_chain_analytics","label":"模型希臘字母"},
    ]
    with sync_playwright() as api:
        browser=api.chromium.launch()
        page=browser.new_page()
        def serve(route):
            uri=urlsplit(route.request.url)
            if uri.path=="/":
                return route.fulfill(content_type="text/html",body=
                    '<body data-research-page="market"><main class="research-main">'
                    '<div id="research-period"></div><div id="research-library"></div>'
                    '<div id="reading-observations"></div><div id="reading-instruments"></div></main>')
            q={k:v[0] for k,v in parse_qs(uri.query).items()}
            out=dict(contract="tw_research_library_v1",scope="market",kind=q["kind"])
            if q["kind"]=="topics":
                out["topics"]=[dict(key="greeks",label="敏感度",group="衍生品",view="sensitivities",available_series=series)]
            else:
                variant=q.get("series")
                requested.append((variant,q.get("start")))
                section=dict(status="unavailable",rows=[])
                if variant=="official_contract_delta":
                    section=dict(status="verified",rows=[dict(date=q.get("start","2026-11-25"),
                        value=0.0000123456,product="TXO",series="202612",expiry="2026-12-16",strike=33000,right="買權")])
                out.update(topic="greeks",asof=q["asof"],start=q.get("start"),end=q["end"],
                           view="sensitivities",sections=[section])
            return route.fulfill(json=out)
        page.route("http://reading.test/**",serve);page.goto("http://reading.test/")
        page.add_script_tag(path=str(ROOT/"services/public_dashboards/dashboard-core.js"))
        for f in ("research-archive.js","research-visuals.js","research-library.js"):
            page.add_script_tag(path=str(assets/f))
        page.evaluate("""()=>StockAgentResearchLibrary.context({page:'market',day:'2026-11-25',
          plainTable:()=>{const t=document.createElement('table');t.createTBody();return t;}})""")
        a=page.locator("[data-variant=official_contract_delta]")
        a.evaluate("e=>e.scrollIntoView()")
        expect(a.locator("[data-read-status]")).to_have_attribute("data-source-status","verified")
        original=a.element_handle()
        page.get_by_label("觀測起始日").fill("2026-11-20")
        page.get_by_label("觀測終止日").fill("2026-11-22")
        page.get_by_role("button",name="套用期間").click()
        a.evaluate("e=>e.scrollIntoView()")
        expect(a).to_contain_text("2026-11-20")
        page.get_by_role("button",name="所有可用期間").click()
        a.evaluate("e=>e.scrollIntoView()")
        expect(a).to_contain_text("2026-11-25")
        expect(a).not_to_contain_text("2026-11-20")
        assert original.evaluate("el=>el.isConnected")
        assert ("official_contract_delta","2026-11-20") in requested
        assert requested.count(("official_contract_delta",None))==2
        browser.close()
