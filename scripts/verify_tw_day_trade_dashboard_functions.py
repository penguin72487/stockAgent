#!/usr/bin/env python3
"""Read-only browser acceptance for the TW financial dashboards.

Checks what a visitor can see and operate, using the real APIs. Unavailable
phase evidence is not a pass. Run after a release or at a named market phase;
do not use this full browser suite as a high-frequency health check.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import re
import sys
from time import perf_counter
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from scripts.probe_browser_runtime import browser_profile_launch_options
from scripts.tw_day_trade_guardian_evidence import PUBLIC_BENCHMARK_SERIES, _public_summary, visible_return

TAIPEI = ZoneInfo("Asia/Taipei")
TIMEOUT_MS = 22_000
ARCHIVE_TIMEOUT_MS = 87_000
ASSETS = {"app.js", "detail-components.js", "index.html", "styles.css"}
OPTIONAL_PAPER_ASSETS = {"live-snapshot.js", "published-signals.js"}
HASHED_TW_ASSETS = frozenset({"app.js","detail-components.js","presentation.js","chart-renderer.js",
                              "execution-notifications.js","published-signals.js","live-snapshot.js","styles.css"})
PRIVATE_RESEARCH_ROUTES = ("stock/", "market/", "api/research-library", "api/stock-signal-versions",
                           "api/stock-score-attribution", "api/stock-official-history")


class NotObserved(Exception):
    """No qualifying data or market transition was observed in this run."""


class ClosedGridRejected(ValueError):
    """An incomplete browser grid with per-series evidence retained."""

    def __init__(self, detail: dict):
        super().__init__("closed-session minute grid or browser continuity not verified")
        self.detail = detail


def empty_reference_readback(*, channel, mode_count, count_text, body_text,
                             payload_rows, rendered_rows, can_page):
    """A working empty UI is evidence of neither publication nor a fill."""
    expected = {
        "completed-reference": "等待正式收盤資料或模型計算",
        "preopen-reference": "此交易日尚無通過驗收的 08:30 重算",
    }[channel]
    if (mode_count <= 0 or f"已更新 0/{mode_count} 模式 · 0 筆" not in count_text
            or expected not in body_text or payload_rows or rendered_rows or can_page):
        raise ValueError("phase has no source reference but the rendered empty state is not truthful")
    return {"ui_state": "explicit_source_unavailable", "modes": 0, "rows": 0,
            "source_publication_verified": False}


def closed_minute_grid_census(day: str, result: dict, expected: set[str]) -> dict:
    """Count every series independently; a readable curve is not a complete grid."""
    start = int(datetime.fromisoformat(day + "T09:01:00+08:00").timestamp() // 60)
    grid = list(range(start, start + 270))
    axis = result["axis"]
    observed, invalid = {}, {}
    ids = Counter(series["id"] for series in result["series"])
    for series in result["series"]:
        series_id, indexes, values = series["id"], series["idx"], series["values"]
        if ids[series_id] > 1:
            invalid[series_id] = "duplicate_series"
            continue
        if (not isinstance(indexes, list) or not isinstance(values, list) or len(indexes) != len(values)
                or not all(type(i) is int and 0 <= i < len(axis) for i in indexes)
                or indexes != sorted(set(indexes))):
            invalid[series_id] = "invalid_indexes_or_values"
            continue
        minutes = [axis[i] for i in indexes]
        if not all(type(minute) is int for minute in minutes):
            invalid[series_id] = "invalid_minute_axis"
            continue
        selected = [minute for minute, value in zip(minutes, values)
                    if start <= minute <= grid[-1] and visible_return(value)]
        observed[series_id] = len(selected)
        if selected != grid:
            invalid[series_id] = "wrong_or_incomplete_clock_grid"
    return {"date": day, "required_points_per_series": len(grid),
            "minutes_by_series": {series_id: observed.get(series_id, 0)
                                  for series_id in sorted(expected | ids.keys())},
            "verified_series": sorted((expected & observed.keys()) - invalid.keys()),
            "missing_series": sorted(expected - ids.keys()), "unexpected_series": sorted(ids.keys() - expected),
            "invalid_series": invalid}


def need(condition: bool, why: str) -> None:
    if not condition:
        raise ValueError(why)


def checked_due_series(grid, expected, key, *, strict):
    due = grid["expected_minutes_through_cut"]
    if not due:
        raise NotObserved("no regular minutes due for this session")
    counts = grid[key]
    missing = {name:due-counts.get(name,0) for name in sorted(expected) if counts.get(name,0)<due}
    if missing:
        message = f"missing priced minutes per series (of {due}): {missing}"
        if strict:
            raise ValueError(message)  # Data absent past its deadline, not an unexercised UI control.
        raise NotObserved(message)
    need(set(counts)==expected,"unexpected minute series in selected roster")
    return {"expected_regular_minutes":due,"observed":counts,"revision":grid["history_revision"]}


def closed_grid_scope(args) -> str:
    """Keep the cheap scheduled grid probe, never swallow an explicitly requested full check."""
    if not getattr(args, "closed_curve_date", None):
        return "none"
    if getattr(args, "event_history_date", None):
        raise ValueError("run the isolated historical-event cold timing separately from the minute grid")
    full_checks = ("annual", "detail_control_date", "screenshot_dir", "expect_phase", "expect_preview")
    return "combined" if any(getattr(args, key, None) for key in full_checks) else "grid_only"


def denial_observation(status,cache_control):
    if status == 403:
        directives = {v.strip().lower() for v in cache_control.split(",")}
        return "denied_no_store" if "no-store" in directives else "denial_missing_no_store"
    return "availability_failure" if status >= 500 else "unexpected_public_response"


def check_public_denials(get, base):
    # Only status and cache policy, never a body. Preserve every failed route,
    # including transient upstream failures; a later sample cannot erase it.
    checks = {}
    for suffix in PRIVATE_RESEARCH_ROUTES:
        try:
            response = get(base + suffix, max_redirects=0)
            state = denial_observation(response.status,response.headers.get("cache-control",""))
            checks[suffix] = {"status":response.status,"state":state}
        except Exception as error:
            checks[suffix] = {"status":None,"state":type(error).__name__}
    bad = {k:v for k,v in checks.items() if v["state"] != "denied_no_store"}
    need(not bad,f"public research readback: {bad}")
    return {"expected_denials":{k:v["status"] for k,v in checks.items()}}

def checked_asset_versions(origin, responses):
    """Prove bytes of the first document's own responses, not another download."""
    base = urlparse(origin)
    paths = {base.path + name for name in HASHED_TW_ASSETS} | {"/dashboard-core.js"}
    seen = {}
    for response in responses:
        url = urlparse(response.url)
        if (url.scheme,url.netloc) != (base.scheme,base.netloc) or url.path not in paths:
            continue
        token = parse_qs(url.query).get("v", [])
        need(response.status == 200 and len(token) == 1, "missing versioned asset: "+url.path)
        actual = hashlib.sha256(response.body()).hexdigest()
        expected = ("core-"+actual if url.path == "/dashboard-core.js" and token[0].startswith("core-")
                    else actual[:12])
        need(token == [expected], "HTML asset version differs from delivered bytes: "+url.path)
        need(url.path not in seen or seen[url.path] == expected, "asset changed while loading: "+url.path)
        seen[url.path] = expected
    need(seen.keys() == paths, "incomplete versioned asset readback: "+", ".join(sorted(paths-seen.keys())))
    return seen


def staged_asset_route(product, names=ASSETS):
    # Do not pause API, event-stream or vendor requests just to replace a few
    # static files. Full release acceptance uses a real origin and no interception.
    pattern = "|".join(re.escape(name) for name in sorted(names))
    return re.compile(rf"^http://(?:127\.0\.0\.1|localhost):\d+/{re.escape(product)}/(?:{pattern})?(?:\?[^#]*)?$")


def identity(rows: list[dict]) -> set[str]:
    return {row["market"] for row in rows}


def ready_stage(value: dict, expected: set[str], date: str | None = None,
                phase: str | None = None) -> dict:
    """Distinguish an on-time reference from stale fallback or zero targets."""
    need(value["roster"] == sorted(expected), "preview roster differs from the accepted mode roster")
    need(value["phase"] == value["rendered_phase"], "preview header disagrees with source phase")
    if phase:
        need(value["phase"] == phase, f"expected {phase}, observed {value['phase']}")
    if date:
        need(value["expected_date"] == date, f"expected {date}, observed {value['expected_date']}")
    ready = value.get("ready_markets")
    need(isinstance(ready, list) and all(isinstance(m, str) for m in ready)
         and type(value["ready"]) is int and len(ready) == len(set(ready)) == value["ready"]
         and set(ready) <= expected, "current preview identities differ from its ready count or formal roster")
    if value["ready"] < len(expected):
        missing = ", ".join(sorted(expected.difference(ready)))
        message = f"{value['ready']}/{len(expected)} ready, {value['expected_date']} {value['phase']}; missing: {missing}"
        if date or phase:
            raise ValueError(message)
        raise NotObserved(message)
    return value


def retained_preview(value: dict, expected: set[str]) -> dict:
    """Retained references are useful during a failure but are not new signals."""
    fallback = value["fallback"]
    markets = [entry["market"] for entry in fallback]
    count = len(markets)
    need(set(markets) <= expected and len(set(markets)) == count
         and value["ready"] + count <= len(expected), "reference overlaps the ready mode roster")
    for entry in fallback:
        limit = value["expected_date"] if value["phase"] == "close" else value["previous_price_date"]
        need(entry["phase"] in {"close", "preopen", "futures_preopen"}
             and bool(entry["price_date"] and limit and entry["price_date"] <= limit)
             and entry["executable"] is False, "retained reference has no verified prior price date")
    if count:
        need("非本階段新訊號" in value["display"] and all(
             entry["price_date"] in value["display"] for entry in fallback),
             "retained reference is not visibly distinguished from this phase")
        if value["fallback_rows"] and not value["current_or_calculated_rows"]:
            need(value["visible_reference_rows"] > 0, "retained targets were not rendered")
    else:
        need(value["visible_reference_rows"] == 0, "unexpected prior-stage targets in the preview")
    calculations = value.get("calculations", [])
    seen = set(markets)
    for entry in calculations:
        market = entry["market"]
        try:
            computed = datetime.fromisoformat(entry["computed_at"])
            day = computed.astimezone(TAIPEI).date().isoformat() if computed.utcoffset() is not None else None
        except (TypeError, ValueError, OverflowError):
            day = None
        need(value["phase"] == "opening" and market in expected and market not in seen
             and entry["executable"] is False and day == value["expected_date"]
             and type(entry["opening_count"]) is int and entry["opening_count"] > 0,
             "intraday calculation lacks same-session evidence or appears as a duplicate mode")
        seen.add(market)
    need(value["ready"] + len(seen) <= len(expected), "preview channels overlap")
    need(value.get("visible_calculations_marked", True), "calculation rows do not disclose no order was sent")
    return {"phase": value["phase"], "expected_date": value["expected_date"], "ready": value["ready"],
            "fallback_markets": sorted(markets), "fallback_price_dates": sorted({x["price_date"] for x in fallback}),
            "visible_reference_rows": value["visible_reference_rows"],
            "intraday_calculations": calculations,
            "visible_calculation_rows": value.get("visible_calculation_rows", 0), "executable": False}


def visible_holding_identity(label: str) -> list[str]:
    """Read the displayed original-day line, never the separate valuation date."""
    match = re.fullmatch(r"(?:原交易日 )?(\d{4}-\d{2}-\d{2}) · ([^\s·]+)(?:\s+.*)?", label.strip())
    return list(match.groups()) if match else ["", ""]


def verify_paper_surfaces(value: dict, roster: set[str]) -> dict:
    """One browser observation: transport, live rows and each mode's exact ACK."""
    modes = value["modes"]
    need(identity(modes) == roster and len(modes) == len(roster) and value["as_of"],
         "recent committed snapshot roster or clock mismatch")
    if value["error"]:
        raise NotObserved("live reader is displaying a retained or failed snapshot")
    observed = Counter(row["market"] for row in value["rows"])
    need(set(observed) <= roster and all(observed[m["market"]] == m["count"] for m in modes),
         "live position rows do not reconcile to committed counts")
    shown = {m["market"]: m for m in value["live_cards"]}
    need(len(value["live_cards"]) == len(roster) and shown.keys() == roster,
         "live mode status cards are missing or duplicated")
    dates = {market: set() for market in roster}
    for row in value["rows"]:
        day = row["date"] or ""
        need(re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) is not None, "holding lacks original trading date")
        dates[row["market"]].add(day)
    for mode in modes:
        card = shown[mode["market"]]
        need((card["count"], card["date"], card["status"]) == (mode["count"], mode["date"], mode["status"])
             and all(day in card["visible"] for day in dates[mode["market"]]),
             "live mode card does not show the committed state and original holding dates")
    need(value["visible_positions"] == value["expected_visible_positions"],
         "live position table omitted or displayed a different original date or symbol")
    preview = value["preview"]
    need(identity(preview) == roster and len(preview) == len(roster), "preview mode cards are missing or duplicated")
    stamp = datetime.fromisoformat(value["as_of"])
    now = datetime.fromtimestamp(value["observed_ms"] / 1_000, TAIPEI)
    fresh = (stamp.astimezone(TAIPEI).date().isoformat() == value["session"]
             and 0 <= (now - stamp).total_seconds() <= 120)
    if value["phase"] == "opening" and not fresh:
        raise NotObserved("intraday ledger snapshot is not current; display is not a fresh readback")
    mode_by_id = {m["market"]: m for m in modes}
    registered = {}
    for row in preview:
        market = row["market"]
        mode = mode_by_id[market]
        expected = "not_applicable"
        if row["published_open"]:
            expected = "unverified"
            if fresh and mode["date"] and mode["date"] < value["session"]:
                expected = "different_commit"
            if fresh and mode["date"] == value["session"] and mode["key"]:
                expected = "confirmed" if mode["key"] == row["key"] else "different_commit"
            need(row["key"] and re.fullmatch(r"[a-f0-9]{32}", row["key"]) is not None,
                 "opening publication has no qualifying version")
        need(row["rendered"] == expected, f"{market}: preview misreported the exact opening registration")
        registered[market] = expected
    return {"as_of": value["as_of"], "ledger_fresh": fresh, "counts": dict(observed), "total": len(value["rows"]),
            "visible_rows": len(value["visible_positions"]), "registered": registered,
            "ledger_sessions": {m["market"]: m["date"] for m in modes},
            "mode_states": {m["market"]: m["status"] for m in modes}}


def browser_checks(page, args, run: Callable) -> None:
    opening = not args.url.endswith("/tw-overnight/")
    errors = []
    network = []
    document_id = None
    page.on("pageerror", lambda error: errors.append(str(error)[:220]))

    def transport(response):
        parsed = urlparse(response.url)
        path = parsed.path
        if getattr(args,"verify_assets",False) and response.request.resource_type in {"script","stylesheet"}:
            asset_responses.append(response)
        if "/api/" in path:
            timing = response.request.timing
            active_scope = {k: v[0] for k, v in parse_qs(parsed.query).items()
                            if k in {"date", "start_date", "end_date"}
                            and len(v) == 1 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", v[0])}
            network.append({"path": path, **active_scope, "status": response.status,
                            "headers_ms": round(timing["responseStart"], 1)})

    asset_responses = []
    page.on("response", transport)
    page.set_default_timeout(TIMEOUT_MS)

    run_check = run

    if args.asset_dir:
        members = ASSETS | {name for name in OPTIONAL_PAPER_ASSETS if (args.asset_dir / name).is_file()}

        def override(route):
            path = urlparse(route.request.url).path.rsplit("/", 1)[-1] or "index.html"
            if path in members:
                route.fulfill(path=str(args.asset_dir / path))
            else:
                route.continue_()
        product = "tw-day-trade" if opening else "tw-overnight"
        page.route(staged_asset_route(product, members), override)

    def status():
        nonlocal document_id
        response = page.goto(args.url, wait_until="domcontentloaded", timeout=TIMEOUT_MS)
        need(response is not None and response.ok, "dashboard document unavailable")
        document_id = page.evaluate("() => performance.timeOrigin")
        page.wait_for_function("() => snapshot?.simulation_only === true && Array.isArray(snapshot.modes)")
        data = page.evaluate("""() => ({day:snapshot.session_date, health:snapshot.health,
          simulation:snapshot.simulation_only, real_orders:snapshot.production_order_possible,
          expected:snapshot.modes.map(x=>x.market), actual:[...document.querySelectorAll('.mode-card[data-market]')]
            .map(x=>x.dataset.market), freshness:document.querySelector('#freshness').textContent})""")
        need(data["simulation"] is True and data["real_orders"] is False, "paper-only contract missing")
        need(data["expected"] == data["actual"] and len(set(data["actual"])) == len(data["actual"]),
             "mode cards differ from canonical status")
        need(bool(data["actual"]) or (not opening and data["health"] == "waiting"), "unexpected empty mode roster")
        if args.mode_count is not None:
            need(len(data["actual"]) == args.mode_count, f"visible mode count != {args.mode_count}")
        expected_dashboard_day = getattr(args, "expect_dashboard_day", None)
        if expected_dashboard_day is not None:
            need(data["day"] == expected_dashboard_day,
                 f"expected dashboard day {expected_dashboard_day}, observed {data['day']}")
        need(data["health"] and data["freshness"] not in {"", "—"}, "health/freshness did not render")
        return data

    data = run_check("01.shell_health_clock_roster", status)
    if not data:
        return
    if getattr(args,"verify_assets",False):
        run_check("01b.loaded_asset_version_matches_bytes", lambda: checked_asset_versions(args.url,asset_responses))
    mode_roster = set(data["actual"])
    grid_scope = closed_grid_scope(args)
    if grid_scope != "none":
        day = args.closed_curve_date
        def closed_grid():
            # The execution-date catalog may omit an independently accepted
            # valuation-only session. Select the date using the real UI and
            # require its actual history payload, never ledger membership.
            page.wait_for_function("""() => availableDetailDates.length > 0
                && selectedDetailStartDate() && selectedDetailEndDate()""")
            page.locator("#detail-start-date").fill(day)
            page.locator("#detail-end-date").fill(day)
            try:
                page.locator("#equity-chart").evaluate("el => el.scrollIntoView({block:'center',behavior:'instant'})")
                page.wait_for_function("""day => selectedDetailStartDate() === day && selectedDetailEndDate() === day
                    && !followLatestSession && chartHistory?.start_date === day && chartHistory?.end_date === day
                    && chartHistoryMatchesSelection() && chartHistoryKey === chartRequestKey()
                    && document.querySelector('#equity-chart canvas')""", arg=day, timeout=ARCHIVE_TIMEOUT_MS)
            except Exception as error:
                ui = page.evaluate("""() => ({selection:[selectedDetailStartDate(),selectedDetailEndDate()],
                    selected_status_day: selectedDate(), rendered_status_day:snapshot?.session_date,
                    follows_latest:followLatestSession, history_loading:historyInFlight,
                    history_range:[chartHistory?.start_date,chartHistory?.end_date],
                    history_points:chartHistory?.returned_points??null,
                    matches_range:chartHistoryMatchesSelection(),matches_revision:chartHistoryKey===chartRequestKey(),
                    canvas:!!document.querySelector('#equity-chart canvas'),history_error:!!historyLoadError})""")
                raise ClosedGridRejected({"date":day, "stage":"dated_chart_render", "ui":ui,
                    "failed_api_sample":[r for r in network if r["status"]>=400][:5]}) from error
            result = page.evaluate("""() => ({axis:chartHistory.minute_axis, series:chartHistory.minute_series
              .map(s=>({id:s.series_id, idx:s.minute_indexes, values:s.return_pct})), sources:chartHistory.historical_minute_valuation_sources,
              navigations:performance.getEntriesByType('navigation').length})""")
            expected = mode_roster | set(PUBLIC_BENCHMARK_SERIES)
            detail = closed_minute_grid_census(day, result, expected)
            disclosure = "not_applicable"
            if "paper_carried_book_minute_valuation_without_execution_v1" in (result["sources"] or []):
                page.locator("#equity-chart").scroll_into_view_if_needed()
                try:
                    page.wait_for_function("""() => document.querySelector('#equity-range-note')
                      ?.textContent.includes('前期未平持倉的盤後重建估值')""", timeout=10000)
                    disclosure = "visible"
                except Exception:
                    disclosure = "missing"
            same_document = page.evaluate("() => performance.timeOrigin") == document_id and result["navigations"] == 1
            failed = [r for r in network if r["status"] >= 500]
            detail.update(valuation_sources=result["sources"], valuation_disclosure=disclosure,
                          same_document=same_document, http_5xx=len(failed), failed_api_sample=failed[:3],
                          browser_error_count=len(errors))
            if (set(detail["verified_series"]) != expected or detail["unexpected_series"]
                    or disclosure == "missing" or not same_document or failed or errors):
                raise ClosedGridRejected(detail)
            return {**detail, "navigations_after_load":0}
        if grid_scope == "grid_only":
            run_check("closed_session_exact_minute_grid", closed_grid)
            return

    def dom_panels():
        result = page.evaluate("""() => Object.fromEntries([
          'overview-kpis','mode-cards','workflow-progress','opening-stage-progress','opening-latency-trend',
          'preopen-progress','audit-grid','benchmark-cards','clock'
        ].map(id=>[id,document.getElementById(id)?.textContent?.trim() || null]))""")
        if not mode_roster:
            raise NotObserved("no overnight mode is enabled on this origin")
        need(all(result.values()), f"empty panels: {[key for key, value in result.items() if not value]}")
        if mode_roster:
            page.locator("#mode-cards details summary").first.click()
            need(page.locator("#mode-cards details[open]").count() > 0, "mode detail did not expand")
        return {"panels": list(result)}

    run_check("02.overview_modes_operations_latency_audit", dom_panels)

    def jump():
        page.locator('.jump-nav a[href="#details"]').click()
        need(urlparse(page.url).fragment == "details", "section link did not work")
        return {}

    run_check("03.section_navigation", jump)

    if opening:
        def live():
            page.wait_for_function("""() => !!StockAgentTwLivePaper.getSnapshot().data
              && document.querySelectorAll('#live-paper-status [data-live-mode]').length
              && document.querySelector('#live-events-count').textContent.startsWith('最近 ')
              && document.querySelector('#live-events-status').textContent.includes('版本')""")
            value = page.evaluate("""() => {
              const {data,error}=StockAgentTwLivePaper.getSnapshot();
              const publication=StockAgentPublishedSignals.getSnapshot().data;
              const phase=StockAgentPublishedSignals.selectPreview(publication)?.phase;
              const opening = new Map(publication?.modes.map(m=>[m.market,m]));
              const key=v=>/^[a-f0-9]{32}$/.test(v || '') ? v : null;
              return {as_of:data.as_of,error,phase,observed_ms:Date.now(),session:publication?.session_date,
                modes:data.modes.map(m=>({market:m.market,count:m.open_position_count,date:m.session_date || '',
                  status:m.engine_status || '',key:key(m.public_signal_key)})),
                rows:data.rows.map(r=>({market:r.market,date:r.session_date})),
                live_cards:[...document.querySelectorAll('#live-paper-status [data-live-mode]')].map(el=>({
                  market:el.dataset.liveMode,count:Number(el.dataset.openPositionCount),date:el.dataset.ledgerSession,
                  status:el.dataset.engineStatus,visible:getComputedStyle(el).display==='none' ? '' : el.textContent})),
                preview:[...document.querySelectorAll('#published-signal-status [data-preview-market]')].map(el=>{
                  const market=el.dataset.previewMarket, m=opening.get(market);
                  return {market, published_open:phase==='opening' && m?.status==='published' && !m.stale,
                    key:key(m?.public_signal_key),rendered:el.dataset.paperRegistration};
                }),
                original_labels:[...document.querySelectorAll('#live-paper-body tr')].filter(r=>r.cells.length > 1)
                  .map(r=>r.cells[0].querySelector('small')?.textContent || ''),
                expected_visible_positions:data.rows.slice().sort((a,b)=>Math.abs(Number(b.target_weight)||0)-Math.abs(Number(a.target_weight)||0))
                  .slice(0,50).map(r=>[r.session_date,r.symbol]),
                overview:[...document.querySelectorAll('#mode-cards [data-market]')].map(card=>{
                  const el=card.querySelector('[data-mode-retained-inventory]');
                  return {market:card.dataset.market,visible:el && getComputedStyle(el).display!=='none' ? el.textContent : ''};
                }),
                overview_today:snapshot.session_date===publication?.session_date,
                overview_fence:{owner_match:data.engine_generation===appliedStatusRevision?.engine_generation,
                  live_state:data.state_revision, status_state:appliedStatusRevision?.state_revision,
                  live_content:data.content_revision, status_content:appliedStatusRevision?.content_revision,
                  date_filter:selectedDate(), latest_session:StockAgentTwExecutionUpdates?.getSnapshot()?.session_date
                    || appliedStatusRevision?.session_clock?.display_session_date},
                eventLabel:document.querySelector('#live-events-count').textContent,
                eventStatus:document.querySelector('#live-events-status').textContent};
            }""")
            value["visible_positions"] = [visible_holding_identity(label) for label in value.pop("original_labels")]
            proof = verify_paper_surfaces(value, mode_roster)
            if value["overview_today"]:
                by_market = {card["market"]: card["visible"] for card in value["overview"]}
                for mode in value["modes"]:
                    if mode["count"] > 0 and mode["date"] and mode["date"] < value["session"]:
                        need(mode["date"] in by_market.get(mode["market"], ""),
                             f"{mode['market']}: today's card hid the prior ledger session ({value['overview_fence']})")
            need(value["eventLabel"] not in {"", "讀取中"} and not any(x in value["eventStatus"] for x in ("失敗", "無法核對", "暫不可讀")),
                 "recent events have no verified readback")
            if page.locator("#live-paper-more").is_visible():
                before = page.locator("#live-paper-body tr").count()
                page.locator("#live-paper-more").click()
                need(before == 50 and page.locator("#live-paper-body tr").count() == min(100, proof["total"]),
                     "recent positions paging did not reveal the expected committed rows")
            return proof

        def observe_preview():
            page.wait_for_function("() => !!StockAgentPublishedSignals.getSnapshot().data && !!document.querySelector('#published-signal-phase')?.dataset.previewPhase")
            need(page.locator("#published-signals").is_visible(), "validated preview is not visible")
            return page.evaluate("""() => {
              const api=StockAgentPublishedSignals, data=api.getSnapshot().data, p=api.selectPreview(data);
              const selections=Array.from(p.selected, ([market, v]) => ({market, ...v}));
              const prior=selections.filter(v=>!v.ready && !['opening','calculated'].includes(v.channel));
              const calculations=selections.filter(v=>!v.ready && v.channel==='calculated');
              const calculationRows=[...document.querySelectorAll('#published-signal-body tr[data-model-observation]')];
              const markets=new Set(prior.map(v=>v.market));
              return {roster:data.modes.map(x=>x.market).sort(), phase:p.phase, ready:p.readyCount,
                ready_markets:selections.filter(item=>item.ready).map(item=>item.market).sort(),
                expected_date:p.expectedDate, render:document.querySelector('#published-signal-phase').textContent,
                rendered_phase:document.querySelector('#published-signal-phase').dataset.previewPhase,
                count:p.rows.length, visible:document.querySelectorAll('#published-signal-body tr[data-preview-current]').length,
                previous_price_date:data.reference_schedule?.previous_price_date,
                fallback:prior.map(v=>({market:v.market,phase:v.channel,price_date:v.mode.price_data_date,
                    executable:v.mode.opening_execution_eligible})),
                calculations:calculations.map(v=>({market:v.market,computed_at:v.mode.computed_at,
                    opening_count:v.mode.opening_count,executable:v.mode.executable})),
                visible_calculation_rows:calculationRows.length,
                visible_calculations_marked:calculationRows.every(row=>row.innerText.includes('尚未送出模擬委託')),
                display:document.querySelector('#published-signal-count').textContent,
                fallback_rows:p.rows.filter(row=>markets.has(row.market)).length,
                current_or_calculated_rows:p.rows.some(row=>!markets.has(row.market)),
                visible_reference_rows:document.querySelectorAll('#published-signal-body tr[data-reference-signal-key]:not([data-preview-current])').length};
            }""")

        def preview():
            value = observe_preview()
            need(f"{value['ready']}/{len(mode_roster)}" in value["render"], "preview readiness label differs")
            if page.locator("#published-signal-more").is_visible():
                before = page.locator("#published-signal-body tr").count()
                page.locator("#published-signal-more").click()
                need(page.locator("#published-signal-body tr").count() > before, "preview paging did not reveal rows")
            return ready_stage(value, mode_roster, args.expect_preview, args.expect_phase)

        run_check("04.preview_current_phase_and_paging", preview)
        run_check("04b.preview_retained_reference_not_counted", lambda: retained_preview(observe_preview(), mode_roster))
        if getattr(args, "preview_only", False) or getattr(args, "opening_surfaces_only", False):
            if getattr(args, "opening_surfaces_only", False):
                run_check("07.latest_positions_and_events", live)

            def check_preview_transport():
                paths = ("/api/published-signals",)
                if getattr(args, "opening_surfaces_only", False):
                    paths += ("/api/live-snapshot", "/api/live-events", "/api/status")
                failures = [row for row in network if row["path"].endswith(paths) and row["status"] >= 400]
                need(not failures, f"preview transport request failed: {failures[:3]}")
                need(page.evaluate("() => performance.timeOrigin") == document_id, "preview reloaded the document")
                need(not errors, f"uncaught preview browser error: {errors[:3]}")
                return {"same_document": True}
            run_check("04c.preview_transport_and_document", check_preview_transport)
            return

        def reference(channel, key):
            panel = page.locator(f"#{channel}")
            panel.locator("summary").click()
            need(panel.locator("summary").is_visible() and panel.get_attribute("open") is not None,
                 "phase reference did not expand")
            accepted = page.evaluate("""key => {
              const ref=StockAgentPublishedSignals.getSnapshot().data[key];
              const modes=ref.modes.filter(x=>key!=='preopen_reference'||x.reference_phase==='preopen');
              const renderedMarkets=new Set(modes.map(x=>x.market));
              return {modes:modes.map(x=>({market:x.market,stale:x.stale,price_data_date:x.price_data_date})),
                rows:key==='preopen_reference'?ref.rows.filter(row=>renderedMarkets.has(row.market)).length:ref.rows.length};
            }""", key)
            need(identity(accepted["modes"]) <= mode_roster, "phase reference contains a retired mode")
            if not accepted["modes"]:
                return empty_reference_readback(channel=channel, mode_count=len(mode_roster),
                    count_text=panel.locator(f"#{channel}-count").inner_text(),
                    body_text=panel.locator(f"#{channel}-body").inner_text(), payload_rows=accepted["rows"],
                    rendered_rows=panel.locator("tr[data-reference-signal-key]").count(),
                    can_page=panel.get_by_role("button", name="載入更多參考").is_visible())
            if accepted["rows"]:
                rows = panel.locator("tr[data-reference-signal-key]")
                need(rows.count() > 0, "reference rows did not render")
                if panel.get_by_role("button", name="載入更多參考").is_visible():
                    before = rows.count()
                    panel.get_by_role("button", name="載入更多參考").click()
                    need(rows.count() > before, "reference paging did not reveal rows")
            return {"ui_state": "reference_present", "modes": len(accepted["modes"]), "rows": accepted["rows"],
                    "stale": sum(bool(x["stale"]) for x in accepted["modes"])}

        run_check("05.completed_close_reference", lambda: reference("completed-reference", "completed_reference"))
        run_check("06.preopen_0830_reference", lambda: reference("preopen-reference", "preopen_reference"))

        run_check("07.latest_positions_and_events", live)

    def detail(kind, *, timeout=TIMEOUT_MS):
        revisions = {"signals": "signalDataRevision", "positions": "positionDataRevision", "events": "eventRecordRevision"}
        errors_for = {"signals": "signalLoadError", "positions": "positionLoadError", "events": "eventLoadError"}
        bindings = {"signals": ("signalRows", "signalTotal", "signalHasMore"),
                    "positions": ("positionRows", "positionTotal", "positionHasMore"),
                    "events": ("eventRows", "eventTotal", "eventHasMore")}
        page.wait_for_function(f"() => !!{errors_for[kind]} || {revisions[kind]} === detailDataRevision('{kind}')", timeout=timeout)
        rows, total, more = bindings[kind]
        value = page.evaluate(f"""() => ({{count:{rows}.length,total:{total},more:{more},error:{errors_for[kind]},
          start:selectedDetailStartDate(),end:selectedDetailEndDate(),mode:selectedMode(),
          first:{rows}.length?{{market:{rows}[0].market,symbol:{rows}[0].symbol}}:null,
          scoped:{rows}.every(x=>x.session_date>=selectedDetailStartDate()&&x.session_date<=selectedDetailEndDate()
            &&(selectedMode()==='all'||x.market===selectedMode())),
          symbols:{rows}.length ? [...new Set({rows}.map(x=>x.symbol))].slice(0,8) : []}})""")
        need(not value["error"], value["error"])
        need(value["scoped"] and 0 <= value["count"] <= value["total"], "detail shows rows from a different selection")
        return value

    def events():
        page.locator("#event-body").scroll_into_view_if_needed()
        return detail("events", timeout=ARCHIVE_TIMEOUT_MS)

    def independent_event_paging(before):
        next_button, previous = page.locator("#load-more-events"), page.locator("#previous-events")
        need(not previous.is_visible(), "legacy events should start on the first verified page")
        next_button.click()
        page.wait_for_function("offset => !eventLoading && eventPageOffset===offset", arg=before["count"],
                               timeout=ARCHIVE_TIMEOUT_MS)
        advanced = detail("events", timeout=ARCHIVE_TIMEOUT_MS)
        need(0 < advanced["count"] <= before["count"] and advanced["start"] == before["start"]
             and advanced["end"] == before["end"], "event page did not preserve its selected session and bounded size")
        need(previous.is_visible(), "legacy events cannot navigate to the previous verified page")
        previous.click()
        page.wait_for_function("() => !eventLoading && eventPageOffset===0", timeout=ARCHIVE_TIMEOUT_MS)
        restored = detail("events", timeout=ARCHIVE_TIMEOUT_MS)
        need(restored["count"] == before["count"] and not previous.is_visible(),
             "legacy event navigation did not restore the first page")
        return {"before": before["count"], "expanded": restored["count"], "second_page": advanced["count"],
                "page_contract": "independent_verified_pages"}

    if getattr(args, "event_history_date", None):
        def select_closed_day():
            day = args.event_history_date
            page.wait_for_function("day => availableDetailDates.includes(day)", arg=day)
            page.locator("#detail-start-date").fill(day)
            page.locator("#detail-end-date").fill(day)
            page.wait_for_function(
                "day => selectedDetailStartDate()===day && selectedDetailEndDate()===day && !followLatestSession",
                arg=day)
            return {"start": day, "end": day, "mode": "all"}

        if run_check("closed_event_history_selection", select_closed_day):
            def historical_events():
                result = events()
                need(result["start"] == result["end"] == args.event_history_date
                     and result["mode"] == "all", "historical event sample changed scope")
                need(page.evaluate("() => performance.timeOrigin") == document_id,
                     "historical event sample reloaded the document")
                event_http = [item for item in network if item["path"].endswith("/api/events")]
                need(bool(event_http) and event_http[-1]["status"] == 200,
                     "historical event request did not complete on the wire")
                if result["more"] and page.locator("#load-more-events").text_content().strip() == "下一頁":
                    result["navigation"] = independent_event_paging(result)
                return {**result, "event_http": event_http, "same_document": True}

            run_check("12.event_history_lazy_load", historical_events)
        return

    curve_read_error = None

    def chart(timeout=TIMEOUT_MS):
        nonlocal curve_read_error
        scope = page.evaluate("() => chartReadScopeKey()")
        if curve_read_error is not None and curve_read_error[0] == scope and not page.evaluate(
            "() => !historyLoadError && chartHistoryMatchesSelection() && chartHistoryKey===chartRequestKey()"
        ):
            raise ValueError(curve_read_error[1])
        # A rolling writer may return a retained view before a current one.
        # Let the page recover *in place* within the same acceptance budget;
        # neither transport 200 nor the retained chart is an exact-grid pass.
        from playwright.sync_api import TimeoutError as BrowserTimeout
        try:
            page.wait_for_function(
                "() => !historyLoadError && chartHistoryMatchesSelection() && chartHistoryKey===chartRequestKey()",
                timeout=timeout,
            )
        except BrowserTimeout as error:
            state = page.evaluate("""() => ({error:historyLoadError, matched:chartHistoryMatchesSelection(),
                  current_revision:chartHistoryKey===chartRequestKey(), in_flight:historyInFlight})""")
            message = f"minute curve did not converge to the selected revision: {state}"
            curve_read_error = (scope, message)
            raise ValueError(message) from error
        value = page.evaluate("""() => {
          const h=chartHistory;
          return {error:historyLoadError,points:h?.returned_points,series:h?.minute_series?.length,
            axes:h?.minute_axis?.length, start:h?.start_date,end:h?.end_date,
            baselines:snapshot.benchmarks.map(x=>x.symbol||x.benchmark_id||x.series_id),
            legend:document.querySelectorAll('#chart-legend button[data-series-id]').length,
            canvas:document.querySelectorAll('#equity-chart canvas').length,
            summary:h?.range_summary?.length};
        }""")
        need(not value["error"], value["error"])
        if not value["points"]:
            raise NotObserved("no verified minute points for selected period")
        need(value["axes"] > 0 and value["series"] > 0 and value["legend"] > 0 and value["canvas"] > 0,
             "minute data exists but chart did not render")
        if opening:
            need({"0050", "2330", "benchmark_tx_continuous"} <= set(value["baselines"]), "one of the three baselines is missing")
        return value

    drawn_chart = run_check("08.minute_curve_and_benchmarks", chart)

    # Read one copy of the actual selected day already rendered by the page.
    # The 33-case nightly run must not certify a series just from its name.
    selected_grid = None
    def opening_grid():
        nonlocal selected_grid
        if selected_grid is None:
            chart()
            raw = page.evaluate("""() => {
              const {simulation_only,production_order_possible,start_date,end_date,history_revision,curve_granularity,
                history_encoding,minute_axis,minute_series}=chartHistory;
              return {simulation_only,production_order_possible,start_date,end_date,history_revision,curve_granularity,
                history_encoding,minute_axis,minute_series:minute_series.map(({series_id,series_type,minute_indexes,return_pct})=>
                  ({series_id,series_type,minute_indexes,return_pct}))};
            }""")
            selected_grid = _public_summary("history",raw,raw["end_date"])
        return selected_grid

    def checked_grid(expected, key):
        return checked_due_series(opening_grid(), expected, key, strict=getattr(args,"require_complete",False))

    def curve_roster():
        if opening:
            return checked_grid(mode_roster, "observed_minutes_through_cut")
        chart()
        coverage = page.evaluate("""() => ({strategy:chartHistory.minute_series.filter(x=>x.series_type==='strategy')
          .map(x=>x.series_id), benchmarks:chartHistory.minute_series.filter(x=>x.series_type==='benchmark')
          .map(x=>x.series_id), date:selectedDetailEndDate()})""")
        need(set(coverage["strategy"]) <= mode_roster, "minute curve has an unknown strategy")
        missing = sorted(mode_roster - set(coverage["strategy"]))
        if missing:
            raise NotObserved(f"{coverage['date']} has no verified curve for: {', '.join(missing)}")
        return coverage

    run_check("08b.minute_curve_all_strategy_coverage", curve_roster)

    if opening:
        def benchmark_curve_coverage():
            return checked_grid(set(PUBLIC_BENCHMARK_SERIES), "benchmark_minutes_through_cut")

        run_check("08c.minute_curve_all_benchmark_coverage", benchmark_curve_coverage)

    def legend():
        if not drawn_chart:
            raise NotObserved("no verified chart to toggle")
        button = page.locator("#chart-legend button[data-series-id]").first
        initial = button.get_attribute("aria-pressed")
        button.click()
        need(button.get_attribute("aria-pressed") != initial, "chart series did not toggle")
        button.click()
        need(button.get_attribute("aria-pressed") == initial, "chart series did not restore")
        return {}

    run_check("09.chart_series_visibility", legend)
    if control_day := getattr(args,"detail_control_date",None):
        def select_positive_detail_control():
            page.wait_for_function("day => availableDetailDates.includes(day)",arg=control_day)
            page.locator("#detail-start-date").fill(control_day)
            page.locator("#detail-end-date").fill(control_day)
            page.wait_for_function(
                "day => selectedDetailStartDate()===day && selectedDetailEndDate()===day && !followLatestSession",
                arg=control_day)
            return {"detail_control_date":control_day,"observed_live_session":data["day"],
                    "scope":"historical UI controls only; not evidence of today's orders or signals"}
        if not run_check("09b.historical_positive_detail_control",select_positive_detail_control):
            return
    logged_signals = run_check("10.signal_details", lambda: detail("signals"))
    run_check("11.position_lifecycle", lambda: detail("positions"))

    run_check("12.event_history_lazy_load", events)

    def feature_summary():
        if not logged_signals or not logged_signals["count"]:
            raise NotObserved("no accepted signal rows to select")
        item = page.locator("#signal-body button[data-signal-feature-toggle]").first
        # Native button keyboard activation. No forced/synthetic DOM click.
        item.focus(timeout=2500)
        page.keyboard.press("Space")
        need(item.get_attribute("aria-pressed") == "true" and item.evaluate("el => el === document.activeElement"),
             "feature summary keyboard activation lost selection or focus")
        need((page.locator("#signal-feature-scope").text_content() or "").strip(), "selected feature scope is blank")
        page.keyboard.press("Space")
        need(item.get_attribute("aria-pressed") == "false", "feature summary did not close by keyboard")
        return {}

    run_check("13.feature_summary_keyboard", feature_summary)

    def paging(kind):
        timeout = ARCHIVE_TIMEOUT_MS if kind == "events" else TIMEOUT_MS
        value = detail(kind, timeout=timeout)
        if not value["more"]:
            raise NotObserved(f"only {value['count']} rows; no next page")
        control = page.locator(f"#load-more-{kind}")
        if kind == "events" and control.text_content().strip() == "下一頁":
            return independent_event_paging(value)
        before = value["count"]
        # Exercise at least one real transition even if the initial page is
        # already large. Stop after the bounded expanded window, not before a click.
        while value["more"] and (value["count"] == before or value["count"] <= 250):
            prior = value["count"]
            control.click()
            page.wait_for_function(f"""() => document.getElementById('load-more-{kind}').disabled === false""", timeout=timeout)
            value = detail(kind, timeout=timeout)
            need(value["count"] > prior, "loading the next page lost or repeated the current window")
        return {"before": before, "expanded": value["count"]}

    expanded = {kind: run_check(f"14.page_{kind}", lambda kind=kind: paging(kind))
                for kind in ("signals", "positions", "events")}

    def refresh():
        with page.expect_response(lambda response: urlparse(response.url).path.endswith("/api/status")) as observed:
            page.locator("#force-refresh").click()
        need(observed.value.ok, "manual status refresh unavailable")
        page.wait_for_function("() => !refreshInFlight")
        for kind, visible in expanded.items():
            if visible:
                value = detail(kind, timeout=ARCHIVE_TIMEOUT_MS if kind == "events" else TIMEOUT_MS)
                need(value["count"] >= min(visible["expanded"], value["total"]), f"manual refresh shrank {kind}")
        need(page.evaluate("() => performance.timeOrigin") == document_id, "manual refresh reloaded the document")
        return {"same_document": True}

    run_check("15.refresh_preserves_paged_window", refresh)

    def filtering():
        if not logged_signals or not logged_signals["first"]:
            raise NotObserved("no verified signal to use as a positive filter control")
        candidate = logged_signals["first"]
        page.locator("#mode-filter").select_option(candidate["market"])
        modes = detail("signals")
        need(modes["mode"] == candidate["market"] and modes["count"] > 0, "mode filter lost matching signals")
        page.locator("#symbol-filter").fill(candidate["symbol"])
        symbols = detail("signals")
        need(candidate["symbol"] in symbols["symbols"], "symbol filter lost the expected signal")
        page.locator("#status-filter").select_option("closed")
        positions = detail("positions")
        need(page.evaluate("() => positionRows.every(row => Number(row.signed_shares || 0) === 0)"),
             "closed filter shows open positions")
        if opening:
            page.locator("#signal-revision-filter").select_option("all")
            detail("signals", timeout=ARCHIVE_TIMEOUT_MS)
            page.locator("#signal-revision-filter").select_option("latest")
            detail("signals")
        page.locator("#reset-filters").click()
        need(page.locator("#mode-filter").input_value() == "all" and not page.locator("#symbol-filter").input_value(),
             "clear filters did not restore all modes")
        return {"matched_mode_rows": modes["total"], "closed_rows": positions["total"]}

    run_check("16.mode_symbol_status_revision_reset", filtering)

    def date_scope():
        start = page.locator("#detail-start-date")
        end = page.locator("#detail-end-date")
        prior = page.evaluate("() => availableDetailDates.find(x => x < selectedDetailEndDate())")
        if not prior:
            raise NotObserved("only one confirmed trading session is available")
        start.fill(prior)
        end.fill(prior)
        page.wait_for_function("day => selectedDate()===day && !followLatestSession", arg=prior)
        try:
            page.wait_for_function("day => snapshot?.session_date===day", arg=prior)
            value = chart()
        except NotObserved:
            raise
        except Exception as error:
            selection = page.evaluate("""() => ({dates:detailRangeKey(),status_date:snapshot?.session_date,
              chart_start:chartHistory?.start_date,chart_end:chartHistory?.end_date,
              in_flight:historyInFlight, error:historyLoadError, match:chartHistoryKey===chartRequestKey()})""")
            raise ValueError(f"historical chart did not settle: {selection}") from error
        need(value["start"] == value["end"] == prior, "chart tied to the wrong historical session")
        need(detail("signals")["start"] == prior, "signal dates did not follow calendar")
        page.locator("#follow-latest-session").click()
        page.wait_for_function("day => followLatestSession && selectedDetailEndDate()===day && snapshot?.session_date===day", arg=data["day"])
        return {"historic_session": prior, "minute_points": value["points"]}

    run_check("17_calendar_historical_and_follow_latest", date_scope)

    if args.annual:
        def annual_range():
            page.locator("#performance-range").click()
            page.wait_for_function("() => followPerformanceRange && selectedDetailStartDate()<selectedDetailEndDate()")
            return {"range": page.evaluate("() => detailRangeKey()")}

        if run_check("18.year_to_date_range", annual_range):
            run_check("18.year_to_date_curve", lambda: chart(ARCHIVE_TIMEOUT_MS))
            for kind in ("signals", "positions", "events"):
                run_check(f"18.year_to_date_{kind}", lambda kind=kind: detail(kind, timeout=ARCHIVE_TIMEOUT_MS))
            def archive_coverage():
                limited = page.evaluate("""() => ({signals:signalLoadNotice.includes('掃描上限'),
                  events:eventLoadNotice.includes('較早紀錄未計入')})""")
                if any(limited.values()):
                    raise NotObserved(f"older records outside the gateway scan cap: {limited}")
                if not all(page.evaluate(f"() => {key}===detailDataRevision('{kind}')") for key, kind in
                           (("signalDataRevision", "signals"), ("eventRecordRevision", "events"))):
                    raise NotObserved("annual signal/event readback not verified")
                return limited

            run_check("18b.year_to_date_archive_coverage", archive_coverage)

    def provenance():
        page.locator("#price-reference-details > summary").click()
        need(page.locator("#price-reference-details").get_attribute("open") is not None,
             "official price references did not expand")
        if opening:
            page.wait_for_function("() => !!twPublicMonitorData && document.querySelector('#tw-public-monitor-summary').textContent !== '0 / 0 來源可顯示'")
        return {"official_reference_display": page.locator("#price-reference-count").inner_text(),
                "tw_public_source_display": page.locator("#tw-public-monitor-summary").inner_text()}

    run_check("19_official_source_progress_and_price_provenance", provenance)

    def layout():
        measures = []
        for width, height in ((390, 844), (768, 1024), (1366, 768), (2560, 1440)):
            page.set_viewport_size({"width": width, "height": height})
            result = page.evaluate("""() => ({body:document.documentElement.scrollWidth,
              viewport:document.documentElement.clientWidth,
              laptop_overflow:[...document.querySelectorAll('#signal-body,#position-body,#event-body')]
                .map(x=>x.closest('.table-scroll')).filter(x=>x.scrollWidth>x.clientWidth+2).length})""")
            need(result["body"] <= result["viewport"] + 2, f"page overflows horizontally at {width}px")
            if width >= 1366:
                need(result["laptop_overflow"] == 0, f"financial table requires horizontal scrolling at {width}px")
            if getattr(args,"screenshot_dir",None) and width in (390,1366):
                page.evaluate("() => window.scrollTo({top:0,behavior:'instant'})")
                args.screenshot_dir.mkdir(parents=True,exist_ok=True,mode=0o700)
                page.screenshot(path=str(args.screenshot_dir/f"public-{width}x{height}.png"),animations="disabled")
            measures.append({"width": width, **result})
        return {"viewports": measures}

    run_check("20_phone_tablet_laptop_2k_layout", layout)

    if opening and not args.owner:
        run_check("21_public_research_expected_denials",lambda:check_public_denials(page.request.get,args.url))

    if grid_scope == "combined":
        # The dated grid changes the selected session. Exercise latest-session
        # functionality first, then verify the archive in the *same document*.
        run_check("closed_session_exact_minute_grid", closed_grid)

    def delivery():
        need(not errors, f"uncaught page errors: {errors}")
        need(page.evaluate("() => performance.timeOrigin") == document_id, "main document reloaded during in-place interactions")
        api_errors = [item for item in network if item["status"] >= 400]
        need(not api_errors, f"browser observed API errors: {api_errors[:10]}")
        return {"transport": network, "same_document": True}

    run_check("22_no_document_reload_uncaught_error_or_api_failure", delivery)


def main() -> int:
    from playwright.sync_api import sync_playwright

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="full /tw-day-trade/ or /tw-overnight/ URL")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--mode-count", type=int)
    parser.add_argument("--expect-preview", type=lambda value: date.fromisoformat(value).isoformat(),
                        help="require a complete preview for this phase's signal date; close uses the prior session")
    parser.add_argument("--expect-dashboard-day", type=lambda value: date.fromisoformat(value).isoformat(),
                        help="require this dashboard display date, independent of the preview signal date")
    parser.add_argument("--expect-phase", choices=("close", "preopen", "futures_preopen", "opening"))
    parser.add_argument("--preview-only", action="store_true", help="check the browser's signal preview without fetching other dated views")
    parser.add_argument("--opening-surfaces-only", action="store_true",
                        help="verify same-document preview, mode status, current committed positions and recent events")
    parser.add_argument("--annual", action="store_true", help="exercise expensive year-to-date archive reads")
    parser.add_argument("--verify-assets", action="store_true", help="verify content keys against bytes loaded by this browser")
    parser.add_argument("--screenshot-dir",type=Path,help="Capture the public desktop and phone viewport during the existing layout check")
    parser.add_argument("--detail-control-date", type=lambda value:date.fromisoformat(value).isoformat(),
                        help="Also exercise paging, filters and keyboard on an explicitly observed non-empty historical session.")
    parser.add_argument("--event-history-date", type=lambda value: date.fromisoformat(value).isoformat(),
                        help="Reproduce the historical event cold page for one exact YYYY-MM-DD")
    parser.add_argument("--closed-curve-date", type=lambda value: date.fromisoformat(value).isoformat(),
                        help="Exact same-tab 270-point grid for every mode and benchmark. Alone: grid only; "
                             "with --annual, --detail-control-date, --screenshot-dir or preview expectations: also run the full suite.")
    parser.add_argument("--require-complete", action="store_true",
                        help="also return nonzero when a case lacked qualifying evidence")
    parser.add_argument("--owner", action="store_true", help="skip anonymous-only checks on the owner origin")
    parser.add_argument("--asset-dir", type=Path, help="test staged static assets; loopback HTTP only")
    args = parser.parse_args()
    if args.screenshot_dir and (args.owner or args.asset_dir):
        parser.error("viewport evidence is for an anonymous, non-overridden page")
    if args.event_history_date and args.annual:
        parser.error("run closed-event timing separately from the annual workload")
    try:
        closed_grid_scope(args)
    except ValueError as error:
        parser.error(str(error))
    url = urlparse(args.url)
    if url.path not in {"/tw-day-trade/", "/tw-overnight/"} or url.query or url.fragment or url.username or not url.hostname:
        parser.error("use a clean dashboard origin and product path")
    loopback = url.scheme == "http" and url.hostname in {"127.0.0.1", "localhost"} and url.port
    if url.scheme != "https" and not loopback:
        parser.error("use HTTPS or a loopback HTTP server")
    if args.asset_dir and (not loopback or not all((args.asset_dir / asset).is_file() for asset in ASSETS)):
        parser.error("asset override requires a complete staged asset directory and loopback HTTP")
    if url.path == "/tw-overnight/" and (args.expect_preview or args.expect_phase or args.preview_only or args.opening_surfaces_only):
        parser.error("the stock day-trade preview does not apply to overnight")
    if (args.preview_only or args.opening_surfaces_only) and (
        args.annual or args.detail_control_date or args.event_history_date or args.closed_curve_date or args.screenshot_dir
    ):
        parser.error("short opening checks cannot run archive or viewport checks")

    checks = []
    # Keep wire timing even when the last assertion fails: failure is exactly
    # when an origin restart must be distinguished from HTML/JSON/render work.
    wire_timing = []

    def run(name, action):
        start = perf_counter()
        result = None
        try:
            details = result = action()
            state = "passed"
        except NotObserved as error:
            details, state = {"reason": str(error)}, "not_observed"
        except ClosedGridRejected as error:
            details, state = {**error.detail, "reason": str(error)}, "failed"
        except Exception as error:
            details, state = {"reason": str(error).split("Call log:")[0][:600]}, "failed"
        checks.append({"id": name, "state": state, "ms": round((perf_counter()-start)*1000, 1), "detail": details})
        reason = f" · {details['reason']}" if state != "passed" else ""
        print(f"{state:14} {name} {checks[-1]['ms']:9.1f} ms{reason}", flush=True)
        return result

    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(**browser_profile_launch_options("cpu-2d"))
            try:
                page = browser.new_page(viewport={"width": 1366, "height": 768})
                try:
                    browser_checks(page, args, run)
                finally:
                    if not page.is_closed():
                        try:
                            wire_timing = page.evaluate("""() => performance.getEntriesByType('resource')
                              .filter(r=>new URL(r.name).pathname.includes('/api/')).slice(-256).map(r=>({
                                path:new URL(r.name).pathname, status:r.responseStatus??null,
                                ...Object.fromEntries([...new URL(r.name).searchParams].filter(([k,v])=>
                                  (['date','start_date','end_date'].includes(k) && /^[0-9]{4}-[0-9]{2}-[0-9]{2}$/.test(v))
                                  || (k==='range' && ['1h','1d','1w','1mo','1q','1y','all'].includes(v))
                                  || (k==='resolution' && ['1m','sampled'].includes(v)) || (k==='encoding' && ['v1','v2'].includes(v)))),
                                origin_ms:Object.fromEntries((r.serverTiming||[]).filter(x=>
                                  ['app','build','cache_wait'].includes(x.name) && Number.isFinite(x.duration) && x.duration>=0)
                                  .map(x=>[x.name,x.duration])),
                                start_ms:Math.round(r.startTime), ttfb_ms:r.responseStart>0?Math.round(r.responseStart-r.startTime):null,
                                duration_ms:Math.round(r.duration), encoded_bytes:r.encodedBodySize,
                                decoded_bytes:r.decodedBodySize
                              }))""")
                        except Exception:
                            pass  # Retain the original page/runtime failure.
            finally:
                browser.close()
    except Exception as error:
        checks.append({"id": "browser_runtime", "state": "failed", "detail": {"reason": str(error)[:600]}})
    counts = Counter(check["state"] for check in checks)
    report = {"origin": args.url, "observed_at": datetime.now(TAIPEI).isoformat(), "checks": checks,
              "counts": dict(counts), "browser_profile": "cpu-2d", "covers_actual_phase_transition": False,
              "wire_timing": wire_timing,
              "status": "failed" if counts["failed"] or not counts["passed"] else
                        "partial_evidence" if counts["not_observed"] else "passed"}
    atomic_write_json(args.output, report)
    print(json.dumps({"counts": report["counts"], "status": report["status"]}, ensure_ascii=False), flush=True)
    if report["status"] == "failed":
        return 1
    return 2 if args.require_complete and report["status"] == "partial_evidence" else 0


if __name__ == "__main__":
    raise SystemExit(main())
