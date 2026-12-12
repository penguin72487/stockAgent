"""Offline browser oracle for a fully evidenced *fixture*, never a public result."""
import os
from pathlib import Path

from playwright.sync_api import sync_playwright, expect
import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_complete_ig_ranking_global_denominator_and_revision_boundary():
    assets = Path(os.environ.get("TW_RESEARCH_UI_DIR", ROOT / "services/tw_day_trade_dashboard"))
    key = "a" * 32
    values = [6., -6.] + [0.] * 23 + [3.]
    value = {
        "contract":"tw_score_attribution_v1","read_only":True,"symbol":"0050","market":"m","key":key,
        "session_date":"2026-11-25","view":"opening","status":"ready","reference_score":2.,"score":5.,
        "reference_day":"2026-11-24","window_dates":["2026-11-25"],"groups":["Price / Return","Macro"],
        "features":[f"axis_{i}" for i in range(len(values))],"feature_group":[i%2 for i in range(len(values))],
        "feature_labels":{"axis_25":"匯率軸"},"methods":{"integrated_gradients":{"status":"verified",
        "feature_effects":values,"signed_time_matrix":[values],"residual":0,"scope_effects":{"stock":6.,"peers":-6.,"shared":3.}},
        "group_shap":{"exact":True,"paths":2,"coalitions":4,"effects":[6.,-3.]},
        "replacement":{"scores":[-1.,8.],"effects":[6.,-3.]}}}
    with sync_playwright() as api:
        browser=api.chromium.launch(headless=True)
        page=browser.new_page(viewport={"width":390,"height":844})
        page.route("http://research.test/",lambda route:route.fulfill(body="<body data-research-page='stock'><main class='research-main'><article id='a'></article></main></body>",content_type="text/html"))
        page.route("**/stock-score-attribution?*",lambda route:route.fulfill(json=value))
        page.goto("http://research.test/")
        page.add_script_tag(path=str(ROOT/"services/public_dashboards/dashboard-core.js"))
        page.add_script_tag(path=str(assets/"research-library.js"))
        page.add_script_tag(path=str(assets/"score-attribution.js"))
        page.evaluate("""(key)=>window.StockAgentScoreAttribution.attach(document.querySelector('#a'),
          {symbol:'0050',session_date:'2026-11-25',view:'opening'},
          {market:'m',key,score_attribution:{status:'ready'}})""",key)
        expect(page.locator(".at-study")).to_have_attribute("open","")
        page.locator('[data-method="rank"]').wait_for(state="attached")
        page.locator(".at-heat").evaluate("n=>n.scrollIntoView({block:'start'})")
        rows=page.locator(".at-rank-row")
        rows.first.wait_for(state="attached")
        sentinel=page.locator(".at-heat .rs-sentinel")
        if sentinel.count():sentinel.evaluate("n=>n.scrollIntoView({block:'center'})")
        expect(rows).to_have_count(26)
        assert rows.first.get_attribute("data-rank")=="1" and rows.first.locator(".at-share").inner_text()=="40%"
        assert "axis_0" in rows.first.inner_text()  # absolute tie stays in native order
        search=page.get_by_label("查找特徵")
        search.fill("匯率軸")
        expect(rows).to_have_count(1)
        assert rows.first.get_attribute("data-rank")=="3"
        assert rows.first.locator(".at-share").inner_text()=="20%"
        search.fill("absent")
        assert rows.count()==0 and "完整軸 26" in page.locator(".at-page").inner_text()
        search.fill("")
        page.get_by_label("影響方向").select_option("zero")
        expect(rows).to_have_count(23)
        assert rows.first.get_attribute("data-rank")=="4"
        assert rows.first.locator(".at-share").inner_text()=="0%"
        assert "SHAP" in page.locator('[data-method="shap"] figcaption').inner_text()
        assert "不保證每一項貢獻或排名已收斂" in page.locator('[data-method="ig"]').inner_text()
        assert "不是可相加" in page.locator('[data-method="replace"] .at-figure').inner_text()
        expect(page.locator("details:not([open])")).to_have_count(0)
        fold=page.locator('[data-method="shap"]')
        fold.locator("summary").focus();page.keyboard.press("Space");expect(fold).not_to_have_attribute("open","")
        assert page.locator('[data-method="replace"]').evaluate("d=>d.open")
        assert page.evaluate("window.StockAgentScoreAttribution.featureRanking(['a'],[0])[0].share") is None
        with pytest.raises(Exception,match="unequal or invalid"):
            page.evaluate("window.StockAgentScoreAttribution.featureRanking(['a'],[null])")
        browser.close()
