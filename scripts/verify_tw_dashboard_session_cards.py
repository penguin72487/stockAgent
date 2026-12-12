"""Verify the three latest-session panels against an independently captured paper read."""
from __future__ import annotations

import argparse
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import sys
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json
from playwright.sync_api import sync_playwright


def verify(origin, day, expected_dir, *, staged=False, watch=False):
    """Staging may intercept only local requests; a public verification never routes a response."""
    expected_live = json.loads((expected_dir / "candidate-live.json").read_bytes())
    expected_status = json.loads((expected_dir / "candidate-status.json").read_bytes())
    if staged and urlsplit(origin).hostname not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError("staged fixtures are loopback-only")
    if date.fromisoformat(day).isoformat() != day or expected_live["display_session_date"] != day:
        raise ValueError("candidate read is for a different session")
    def mode_value(m):
        return (m["session_date"], m["open_position_count"], m.get("session_valuation"))
    def inventories(rows):
        return sorted((r["market"], r["symbol"], r["session_date"], r["signed_shares"]) for r in rows)
    expected = {m["market"]:mode_value(m) for m in expected_live["modes"]}
    rates = {r["benchmark_id"]:(r["daily_return_pct"],r["last_quote_at"]) for r in expected_status["benchmarks"]}
    if len(expected) != 8 or len(rates) != 3 or not all(t.startswith(day) for _,t in rates.values()):
        raise ValueError("candidate lacks dated benchmarks or an eight-mode roster")
    with sync_playwright() as p:
        browser = p.chromium.launch(args=["--no-sandbox"])
        page = browser.new_page(viewport={"width":1440,"height":900}, timezone_id="Asia/Taipei")
        errors = []
        page.on("pageerror", lambda err: errors.append(str(err)))
        if staged:
            assets = expected_dir / "static" / "tw_day_trade_dashboard"
            def route_hit(route):
                path = urlsplit(route.request.url).path
                name = path.rsplit("/",1)[-1]
                if path == "/tw-day-trade/":
                    return route.fulfill(path=assets/"index.html",content_type="text/html")
                if path in ("/tw-day-trade/api/status","/tw-day-trade/api/live-snapshot"):
                    payload = expected_live if name == "live-snapshot" else expected_status
                    return route.fulfill(json=payload)
                if path.startswith("/tw-day-trade/") and name in {"app.js","live-snapshot.js","presentation.js","detail-components.js"}:
                    return route.fulfill(path=assets/name,content_type="text/javascript")
                return route.continue_()
            page.route("**/*", route_hit)
        url = origin.rstrip("/") + "/tw-day-trade/"
        page.goto(url,wait_until="domcontentloaded",timeout=45000)
        page.locator("#live-paper-status [data-live-mode]").first.wait_for(timeout=45000)
        page.locator("[data-benchmark-session]").first.wait_for(timeout=45000)
        # The four modules are served with immutable caching. A correct DOM
        # in a fresh browser alone does not prove repeat visitors get the patch.
        assets = expected_dir / "static" / "tw_day_trade_dashboard"
        for name in ("app.js","presentation.js","detail-components.js","live-snapshot.js"):
            digest = hashlib.sha256((assets/name).read_bytes()).hexdigest()[:12]
            assert page.locator(f'script[src="{name}?v={digest}"]').count() == 1, name
        def fetch(name):
            return page.evaluate("""async name => {const r=await fetch('api/'+name,{cache:'no-store'});
                if (!r.ok) throw Error(name+' '+r.status);return r.json()}""",name)
        live, status = fetch("live-snapshot"), fetch("status")
        assert live["display_session_date"] == status["session_date"] == live["close_reference_session"] == day
        assert {m["market"]:mode_value(m) for m in live["modes"]} == expected
        assert inventories(live["rows"]) == inventories(expected_live["rows"])
        assert live["session_close_references"] == expected_live["session_close_references"]
        assert live["session_no_trade_symbols"] == expected_live["session_no_trade_symbols"]
        assert not set(live["session_no_trade_symbols"]).intersection(live["session_close_references"])
        assert {b["benchmark_id"]:(b["daily_return_pct"],b["last_quote_at"]) for b in status["benchmarks"]} == rates
        assert all(b.get("valuation_read_model") == "verified_session_benchmark" for b in status["benchmarks"])
        doc = page.evaluate("performance.timeOrigin")
        cards = page.locator("#mode-cards .mode-card[data-market]")
        cards.first.scroll_into_view_if_needed()
        assert cards.count() == len(expected)
        for card in cards.all():
            market = card.get_attribute("data-market")
            content = card.text_content()
            assert day in content and market in expected
            valuation = expected[market][2]
            if valuation:
                assert card.locator("[data-session-valuation]").get_attribute("data-session-valuation") == valuation["state"]
        bc = page.locator("#benchmark-cards .benchmark-card")
        bc.first.scroll_into_view_if_needed()
        assert bc.count() == len(rates)
        for i,b in enumerate(status["benchmarks"]):
            assert bc.nth(i).locator("[data-benchmark-session]").get_attribute("data-benchmark-session") == day
            assert f"{b['daily_return_pct']:.2f}%" in bc.nth(i).text_content()
            daily = b.get("official_daily_quote") or {}
            if b.get("instrument_type") == "stock_buy_and_hold" and daily.get("session_date") == day:
                value = float(daily["close"])
                assert "官方收盤價" in bc.nth(i).text_content()
                assert f"{value:,.2f}".rstrip("0").rstrip(".") in bc.nth(i).text_content()
        hc = page.locator("#live-paper-status [data-live-mode]")
        hc.first.scroll_into_view_if_needed()
        assert hc.count() == len(expected)
        for item in hc.all():
            d,n,v = expected[item.get_attribute("data-live-mode")]
            assert item.get_attribute("data-ledger-session") == d
            assert item.get_attribute("data-open-position-count") == str(n)
            if v:
                assert day in item.text_content()
                assert ("收盤估值（非成交）" if v["state"]=="verified" else "收盤估值待核") in item.text_content()
        if live["rows"]:
            first=page.locator("#live-paper-body tr").first
            first.scroll_into_view_if_needed()
            assert day+" 官方收盤參考" in first.text_content()
        auto_update = None
        if watch:
            if staged:
                raise ValueError("automatic-update proof requires the unrouted service")
            first = page.evaluate("StockAgentTwLivePaper.getSnapshot().data.state_revision")
            page.wait_for_function("""previous => {
                const r = window.StockAgentTwLivePaper?.getSnapshot()?.data?.state_revision;
                return r > previous && document.querySelector('#live-paper-status')?.textContent.includes('版本 '+r)
            }""",arg=first,timeout=130000)
            auto_update = [first,page.evaluate("StockAgentTwLivePaper.getSnapshot().data.state_revision")]
        assert page.evaluate("performance.timeOrigin") == doc and not errors, errors
        browser.close()
    symbols = {r["symbol"] for r in live["rows"]}
    return {"status":"passed","scope":"staged_browser" if staged else "unrouted_browser_and_api",
            "origin":origin,"session_date":day,"observed_at":datetime.now(ZoneInfo("Asia/Taipei")).isoformat(),
            "modes":{k:{"ledger_date":d,"positions":n,"session_valuation":v} for k,(d,n,v) in expected.items()},
            "benchmarks":rates,"positions":len(live["rows"]),"symbols":len(symbols),
            "official_closes":len(live["session_close_references"]),
            "official_zero_trades":live["session_no_trade_symbols"],
            "no_same_day_reference":sorted(symbols-live["session_close_references"].keys()),
            "state_revision":live["state_revision"],"automatic_revisions":auto_update,
            "single_document":True,"page_errors":errors}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origin",required=True)
    parser.add_argument("--session",required=True)
    parser.add_argument("--expected-dir",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--staged",action="store_true")
    parser.add_argument("--watch-auto",action="store_true")
    args=parser.parse_args()
    result=verify(args.origin,args.session,args.expected_dir,staged=args.staged,watch=args.watch_auto)
    atomic_write_json(args.output,result,durable=True)
    print(result["scope"], result["session_date"], result["positions"], result["official_closes"])
