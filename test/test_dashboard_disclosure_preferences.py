"""Real browser tests for page-local reading preferences; no live data or external requests."""

from html.parser import HTMLParser
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

import pytest

from scripts.probe_browser_runtime import browser_profile_launch_options

ROOT = Path(__file__).resolve().parents[1]
ASSETS = Path(os.environ.get("STOCKAGENT_DISCLOSURE_ASSET_ROOT", ROOT)) / "services"
HOST = "http://dashboard.test"
STORE = "stockagent.disclosures.v1:"
CORE = ASSETS / "public_dashboards/dashboard-core.js"


@pytest.fixture(scope="module")
def chromium():
    api = pytest.importorskip("playwright.sync_api")
    with api.sync_playwright() as runtime:
        if not Path(runtime.chromium.executable_path).is_file():
            pytest.skip("Chromium is not installed")
        browser = runtime.chromium.launch(**browser_profile_launch_options("cpu-2d"))
        yield browser
        browser.close()


def page_session(browser, html, files=None, **context_options):
    context = browser.new_context(**context_options)
    context.set_default_timeout(5000)
    resources = {"/dashboard-core.js": CORE, **(files or {})}
    def reply(route):
        path = urlsplit(route.request.url).path
        if path in resources:
            route.fulfill(status=200, content_type="text/javascript", body=resources[path].read_text())
        elif route.request.resource_type == "document":
            route.fulfill(status=200, content_type="text/html", body=html(path))
        else:
            route.fulfill(status=404, body="")
    context.route("**/*", reply)
    return context


DEMO = """<!doctype html><html><body>
<header><nav data-dashboard-nav="tw-day-trade"></nav></header>
<main id="fixture">
  <details data-disclosure-key="section/one" open>
    <summary><span>First section</span><button type="button">Inline action</button></summary>
    <div>Body</div>
  </details>
  <details id="two"><summary>Second section</summary><p>Body</p></details>
  <details id="gated" hidden><summary>Not admitted</summary><p>Body</p></details>
</main>
<script src="/dashboard-core.js"></script></body></html>"""


def is_open(locator):
    return locator.evaluate("el => el.open")


def test_reload_new_tab_redraw_keyboard_and_temporary_reveal(chromium):
    with page_session(chromium, lambda _: DEMO) as context:
        page = context.new_page()
        page.goto(HOST + "/tw-day-trade/?date=2026-11-30")
        a = page.locator('[data-disclosure-key="section/one"]')
        b = page.locator("#two")
        assert is_open(a) and not is_open(b)
        a.get_by_text("Inline action").click()
        assert is_open(a)  # interacting inside a summary isn't a disclosure choice
        a.locator("summary").press("Space")
        assert not is_open(a)
        # Rebuild before the native toggle callback would have observed the click.
        page.locator("#fixture").evaluate("""el => {
            el.innerHTML = '<details data-disclosure-key="section/one" open>' +
              '<summary>New title / count 37</summary><p>New version</p></details>' + el.children[1].outerHTML;
        }""")
        assert not is_open(a)
        b.locator("summary").press("Enter")
        assert is_open(b)
        page.evaluate("StockAgentDashboard.disclosures.reveal(document.querySelector('[data-disclosure-key]'))")
        assert is_open(a)  # navigation reveal is not saved
        page.goto(HOST + "/tw-day-trade/index.html?date=2026-12-01")
        assert not is_open(a) and is_open(b)
        other = context.new_page()
        other.goto(HOST + "/tw-day-trade/")
        assert not is_open(other.locator('[data-disclosure-key="section/one"]')) and is_open(other.locator("#two"))
        other.locator("#two summary").click()
        page.wait_for_function("!document.getElementById('two').open")
        assert page.locator("#gated").get_attribute("hidden") is not None
        # Identical HTML, independent presentation preference.
        other.goto(HOST + "/tw-overnight/")
        assert is_open(other.locator('[data-disclosure-key="section/one"]'))
        assert not is_open(other.locator("#two"))


def test_touch_and_mobile_menu_preference_survive_reopen(chromium):
    with page_session(chromium, lambda _: DEMO, has_touch=True, viewport={"width": 390, "height": 800}) as context:
        page = context.new_page()
        page.goto(HOST + "/tw-day-trade/")
        page.locator("#two summary").tap()
        page.locator(".dashboard-nav-toggle").tap()
        page.reload()
        assert is_open(page.locator("#two"))
        assert page.locator(".dashboard-nav-toggle").get_attribute("aria-expanded") == "true"
        page.locator(".dashboard-nav-toggle").press("Escape")
        page.reload()
        assert page.locator(".dashboard-nav-toggle").get_attribute("aria-expanded") == "false"


@pytest.mark.parametrize("fragment", ["two", "two-body"])
def test_fragment_reload_keeps_explicit_choice_but_links_can_still_reveal(chromium, fragment):
    html = DEMO.replace("<p>Body</p></details>", '<p id="two-body">Body</p></details>', 1)
    html = html.replace("</body>", """
        <script>
        const show = initial => StockAgentDashboard.disclosures.reveal(location.hash, {initial});
        addEventListener("hashchange", () => show(false));
        show(true);
        </script></body>""")
    with page_session(chromium, lambda _: html) as context:
        page = context.new_page()
        page.goto(HOST + "/finmind/#" + fragment)
        details = page.locator("#two")
        assert is_open(details)
        details.locator("summary").click()
        assert not is_open(details)
        page.reload()
        assert not is_open(details)
        page.evaluate("StockAgentDashboard.disclosures.reveal(location.hash)")
        assert is_open(details)
        page.reload()
        assert not is_open(details)


@pytest.mark.parametrize("blocked", [True, False])
def test_unavailable_or_corrupt_storage_keeps_native_controls_working(chromium, blocked):
    with page_session(chromium, lambda _: DEMO) as context:
        if blocked:
            context.add_init_script("Object.defineProperty(window,'localStorage',{get(){throw new Error('unavailable')}})")
        else:
            context.add_init_script(f"localStorage.setItem('{STORE}/tw-day-trade','not JSON')")
        page = context.new_page()
        page.goto(HOST + "/tw-day-trade/")
        assert not is_open(page.locator("#two"))
        page.locator("#two summary").click()
        assert is_open(page.locator("#two"))
        page.locator("#two").evaluate("el => el.replaceWith(el.cloneNode(true))")
        assert is_open(page.locator("#two"))
        page.locator("#two summary").click()
        assert not is_open(page.locator("#two"))


def test_real_research_reading_preserves_legacy_and_bulk_choices_without_eager_work(chromium):
    research = ASSETS / "tw_day_trade_dashboard"
    def html(path):
        name = "market.html" if path.endswith("/market/") else "stock.html"
        # Exercise the actual reading-mode layer without any market/API data.
        return re.sub(r'<script[^>]*src="[^"]+"[^>]*></script>',
                      lambda m: m[0] if any(s in m[0] for s in ("dashboard-core.js", "research-library.js")) else "",
                      (research / name).read_text())
    with page_session(chromium, html, {"/tw-day-trade/research-library.js": research / "research-library.js"}) as context:
        page = context.new_page()
        page.add_init_script("""sessionStorage.setItem("stockagent.research.read.v1.stock",
            JSON.stringify({base:true,exceptions:[["main/快速選股",false]]}));""")
        page.goto(HOST + "/tw-day-trade/stock/?symbol=2330")
        page.wait_for_function("!!window.StockAgentResearchReading")
        assert not is_open(page.locator("#stock-examples"))
        assert page.locator("main section.panel > details[open]").count() > 0
        page.locator("[data-read-none]").click()
        assert not is_open(page.locator("main section.panel > details").first)
        # New lazy sections inherit that choice; work in a collapsed
        # container is not scheduled just because a node was mounted.
        evaluated = page.evaluate("""() => {
          const r = StockAgentResearchReading, g = r.group("smoke/lazy", "Lazy");
          document.querySelector("main").prepend(g.el); g.body.textContent = "body";
          window.executed = 0; r.near(g.body, () => window.executed++);
          return g.el.open;
        }""")
        assert evaluated is False
        page.wait_for_function("new Promise(r => requestAnimationFrame(() => requestAnimationFrame(() => r(true))))")
        assert page.evaluate("window.executed") == 0
        page.locator('[data-read-key="smoke/lazy"] summary').click()
        page.wait_for_function("window.executed === 1")
        second = context.new_page()
        second.goto(HOST + "/tw-day-trade/stock/?symbol=0050&date=2026-12-01")
        assert not is_open(second.locator("#stock-examples"))
        second.locator("[data-read-all]").click()
        assert is_open(second.locator("#stock-examples"))
        second.reload()
        assert is_open(second.locator("#stock-examples"))
        second.goto(HOST + "/tw-day-trade/market/")
        assert second.locator("main section.panel > details[open]").count() > 0


@pytest.mark.parametrize(("path", "file"), [
    ("/", "public_dashboards/index.html"),
    ("/tw-day-trade/", "tw_day_trade_dashboard/index.html"),
    ("/tw-overnight/", "tw_day_trade_dashboard/index.html"),
    ("/taifex/", "taifex_dashboard/index.html"),
    ("/shioaji/", "shioaji_api_dashboard/index.html"),
    ("/finlab/", "finlab_dashboard/index.html"),
    ("/finmind/", "finmind_dashboard/index.html"),
    ("/news/", "news_dashboard/index.html"),
    ("/tej/", "tej_dashboard/index.html"),
    ("/openbb/", "openbb_archive_dashboard/index.html"),
    ("/data-monitor/", "data_monitor_dashboard/index.html"),
    ("/data-monitor/providers/testing/", "data_monitor_dashboard/provider.html"),
    ("/training/", "training_dashboard/index.html"),
    ("/training/history/", "training_dashboard/history.html"),
    ("/training/experiment/", "training_dashboard/experiment.html"),
    ("/traffic/", "traffic_dashboard/index.html"),
])
def test_real_page_shells_restore_a_disclosure(path, file, chromium):
    html = re.sub(r'<script[^>]*src="[^"]+"[^>]*></script>',
        lambda m: m[0] if any(s in m[0] for s in ("dashboard-core.js", "dashboard-acquisition.js")) else "",
        (ASSETS / file).read_text())
    acquisition = ASSETS / "public_dashboards/dashboard-acquisition.js"
    files = {
        "/dashboard-acquisition.js": acquisition,
        "/data-monitor/providers/dashboard-acquisition.js": acquisition,
        "/data-monitor/providers/dashboard-core.js": CORE,
        "/training/dashboard-core.js": CORE,
    }
    with page_session(chromium, lambda _: html, files) as context:
        page = context.new_page()
        page.goto(HOST + path)
        page.wait_for_function("!!window.StockAgentDashboard?.disclosures")
        assert page.locator("details:not([data-disclosure-key])").count() == 0
        details = page.locator('details:not([hidden], .hidden) > summary').first
        if details.count():
            was = details.evaluate("el => el.parentElement.open")
            details.evaluate("el => StockAgentDashboard.disclosures.reveal(el.parentElement.parentElement)")
            details.click()
            page.reload()
            assert details.evaluate("el => el.parentElement.open") != was
        else:
            menu = page.locator(".dashboard-nav-toggle").first
            menu.click()
            page.reload()
            assert menu.get_attribute("aria-expanded") == "true"


def test_all_maintained_static_details_have_stable_unique_identifiers():
    class Details(HTMLParser):
        def __init__(self):
            super().__init__()
            self.keys = []
        def handle_starttag(self, tag, attrs):
            if tag == "details":
                fields = dict(attrs)
                self.keys.append(fields.get("data-disclosure-key") or fields.get("id"))
    for path in sorted(ASSETS.glob("*dashboard*/*.html")):
        parser = Details()
        parser.feed(path.read_text())
        assert all(parser.keys) and len(set(parser.keys)) == len(parser.keys), path
