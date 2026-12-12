import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {readFileSync} from "node:fs";
import test from "node:test";
import vm from "node:vm";

const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
const html = readFileSync(new URL("../services/tw_day_trade_dashboard/index.html", import.meta.url), "utf8");
test("immutable first-party script and style URLs identify their actual bytes", () => {
  const members = [...html.matchAll(/(?:src|href)="([a-z0-9-]+\.(?:js|css))\?v=([^"]+)"/g)];
  assert.ok(members.some(([, name]) => name === "app.js"));
  for (const [, name, version] of members) {
    const bytes = readFileSync(new URL("../services/tw_day_trade_dashboard/" + name, import.meta.url));
    assert.equal(version, createHash("sha256").update(bytes).digest("hex").slice(0, 12), name);
  }
});
function harness({overnight = false, latestOnly = true} = {}) {
  const nodes = new Map();
  const timers = new Map();
  let timerId = 0;
  const byId = (id) => {
    if (!nodes.has(id)) nodes.set(id, {value: "", options: [], setAttribute() {}, classList: {remove() {}}});
    return nodes.get(id);
  };
  const context = vm.createContext({
    IS_OVERNIGHT: overnight, SIGNAL_PAGE_SIZE: 100, POSITION_PAGE_SIZE: 100,
    DETAIL_PAGE_LIMIT: 250, DETAIL_REFRESH_WINDOW_LIMIT: 1000,
    ARCHIVE_READ_TIMEOUT_MS: Number(app.match(/const ARCHIVE_READ_TIMEOUT_MS = (\d+);/)[1]),
    $, performance: {now: () => 0}, document: {hidden: false},
    window: {setTimeout: (fn, ms) => { timers.set(++timerId, {fn, ms}); return timerId; }, clearTimeout: (id) => timers.delete(id)},
    setHtml: () => {}, esc: String, strategyLabel: (row) => row.label,
    renderPriceSources: () => {},
    recoveryRequests: 0, scheduleStatusRecovery: () => { context.recoveryRequests++; },
    detailRecoveryRequests: [], scheduleDetailRecovery: (view) => context.detailRecoveryRequests.push(view),
    resetDetailRecovery() {},
    Dashboard: {},
    Date, Map, Set, URLSearchParams, AbortController, console,
  });
  function $(id) { return byId(id); }
  vm.runInContext(app.slice(app.indexOf("let snapshot = null;"), app.indexOf("try {\n  const storedHiddenSeries")), context);
  vm.runInContext(app.slice(app.indexOf("function measureRevisionPaint("), app.indexOf("function renderPositions()")), context);
  if (latestOnly) vm.runInContext("followLatestSession = true; followPerformanceRange = false", context);
  if (latestOnly === false) vm.runInContext("followLatestSession = false; followPerformanceRange = true", context);
  vm.runInContext(app.slice(app.indexOf("function selectedMode()"), app.indexOf("function chartWindowLabel()")), context);
  vm.runInContext(app.slice(app.indexOf("function validateDetailPage"), app.indexOf("function healthPresentation")), context);
  vm.runInContext(app.slice(app.indexOf("async function fetchDetailPage("), app.indexOf("function prefetchInitialDaySignals(")), context);
  vm.runInContext(app.slice(app.indexOf("function matchesStatusContent("), app.indexOf("async function refresh({")), context);
  vm.runInContext(app.slice(app.indexOf("function performanceYear(data)"), app.indexOf("function renderModes(data)")), context);
  const run = (code) => vm.runInContext(code, context);
  const data = (day) => ({session_date: day, available_session_dates: [day, "2026-09-08"], modes: []});
  return {context, run, byId, timers, data};
}

test("refreshed detail window uses one committed response, including a racing append", async () => {
  const {context, run} = harness();
  const seen = [], day = "2026-12-01";
  Object.assign(context, {URLSearchParams, params:new URLSearchParams({start_date:day,end_date:day,offset:"0"}),
    read:async p => {
      const offset=Number(p.get("offset")), limit=Number(p.get("limit"));
      seen.push([offset,limit,p.get("window")]);
      return {start_date:day,end_date:day,offset,rows:Array.from({length:limit},(_,i)=>offset+i),
        returned:limit,total:450,has_more:offset+limit<450,detail_read_revision:"b".repeat(64)};
    }});
  const fresh=await run("readDetailWindow(params,{kind:'訊號',size:300,read})");
  assert.equal(fresh.rows.length,300);
  assert.deepEqual(seen.splice(0),[[0,300,"1"]]);
  context.params.set("offset","200");
  const rebased=await run("readDetailWindow(params,{kind:'訊號',size:100,read,previous:{total:450,detail_read_revision:'a'.repeat(64)}})");
  assert.equal(rebased.replacesWindow,true);
  assert.equal(rebased.rows.length,300);
  assert.deepEqual(seen,[[200,100,null],[0,300,"1"]]);
});

test("only an unsupported atomic window falls back; corrupt, retained or failed reads never replace rows", async () => {
  for(const fault of ["unsupported","504","empty","short","no-proof","retained"]) {
    const {context,run}=harness(),seen=[],day="2026-12-01";
    Object.assign(context,{URLSearchParams,params:new URLSearchParams({start_date:day,end_date:day,offset:"0"}),
      read:async p => {
        const limit=Number(p.get("limit")),offset=Number(p.get("offset")),atomic=p.has("window");
        seen.push([offset,limit,atomic]);
        if(atomic && fault==="empty") return null;
        if(atomic && (fault==="unsupported"||fault==="504")) throw Object.assign(new Error(fault),{httpStatus:fault==="unsupported"?400:504});
        const returned=fault==="short"?10:limit;
        return {start_date:day,end_date:day,offset,returned,total:380,has_more:true,rows:Array(returned).fill("ok"),
          detail_read_revision:fault==="no-proof"?null:"a".repeat(64),retainedPaperView:fault==="retained"};
      }});
    const read=run("readDetailWindow(params,{kind:'持倉',size:300,read})");
    if(fault==="unsupported") {
      assert.equal((await read).rows.length,300);
      assert.deepEqual(seen,[[0,300,true],[0,250,false],[250,50,false]]);
    } else {
      await assert.rejects(read);
      assert.deepEqual(seen,[[0,300,true]]);
    }
  }
});

test("legacy origins never receive a window query; a regular verified response negotiates support", async()=>{
  const {context,run}=harness(),day="2026-12-01",calls=[];
  context.params=new URLSearchParams({start_date:day,end_date:day,offset:"0",limit:"300",window:"1"});
  context.fetchWithTimeout=async(...args)=>{calls.push(args[0]);return new Response("{}",{headers:{"X-StockAgent-Detail-Window":"1000"}})};
  context.Dashboard={readJsonResponse:async()=>({})};
  await assert.rejects(run("fetchDetailPage('events', params)"), e=>e.unsupportedDetailWindow===true);
  assert.equal(calls.length,0);
  context.params.delete("window");
  await run("fetchDetailPage('events', params)");
  context.params.set("window","1");
  await run("fetchDetailPage('events', params)");
  assert.equal(calls.length,2);
});

test("initial accessible button state agrees with the latest-session default before data arrives", () => {
  assert.match(html, /id="performance-range"[^>]*aria-pressed="false"/);
  assert.match(html, /id="follow-latest-session"[^>]*aria-pressed="true"/);
});

test("day-trade page consumes the latest version once per minute without revision-triggered full reloads", () => {
  const source = app.slice(app.indexOf("Dashboard.scheduleRefresh(updateClock"), app.indexOf("installTwPublicMonitorActivation();"));
  function observe(overnight) {
    const intervals = [], streams = [];
    const context = vm.createContext({IS_OVERNIGHT: overnight, PRICE_REFRESH_MS: 60000,
      TW_PUBLIC_STATUS_REFRESH_MS: 60000, SERVICE_REVISION_REFRESH_MS: 1000,
      window: {},
      Dashboard: {scheduleRefresh: (_fn, options) => intervals.push(options.intervalMs),
        subscribeRevisions: (...args) => streams.push(args[0])},
      updateClock() {}, refresh() {}, loadTwPublicMonitor() {}, acceptServiceRevision() {},
      refreshServiceRevision() {}, acceptServiceStatus() {}});
    vm.runInContext(source, context);
    return {intervals, streams};
  }
  assert.deepEqual(observe(false), {intervals: [1000, 60000], streams: []});
  assert.deepEqual(observe(true), {intervals: [1000, 60000, 60000], streams: ["api/updates"]});
});

test("new visits default to the latest session in both dashboards without loading all history", () => {
  for (const overnight of [false, true]) {
    const {context, run, byId, data} = harness({overnight, latestOnly: null});
    context.data = data("2026-10-20"); run("syncFilters(data)");
    assert.equal(run("followLatestSession"), true);
    assert.equal(run("followPerformanceRange"), false);
    assert.equal(byId("detail-start-date").value, "2026-10-20");
    assert.equal(byId("detail-end-date").value, "2026-10-20");
    assert.equal(run("selectedDate()"), "");
    context.data = data("2026-10-21"); run("syncFilters(data)");
    assert.equal(byId("detail-start-date").value, "2026-10-21");
    assert.equal(byId("detail-end-date").value, "2026-10-21");
  }
});

test("signal revision selection is scoped and never changes positions or overnight semantics", () => {
  const {run, byId} = harness();
  const initialSignals = run("detailSelectionKey('signals')");
  const initialPositions = run("detailSelectionKey('positions')");
  assert.equal(run("selectedSignalRevisionScope()"), "latest");
  byId("signal-revision-filter").value = "all";
  assert.equal(run("selectedSignalRevisionScope()"), "all");
  assert.notEqual(run("detailSelectionKey('signals')"), initialSignals);
  assert.equal(run("detailSelectionKey('positions')"), initialPositions);
  const overnight = harness({overnight: true});
  overnight.byId("signal-revision-filter").value = "latest";
  assert.equal(overnight.run("selectedSignalRevisionScope()"), "all");
});

test("optional year-to-date starts at 2026-01-01 and follows new sessions without fabricating earlier data", () => {
  for (const overnight of [false, true]) {
    const {context, run, byId, data} = harness({overnight, latestOnly: false});
    context.data = data("2026-10-16"); run("syncFilters(data)");
    assert.equal(byId("detail-start-date").value, "2026-01-01");
    assert.equal(byId("detail-start-date").min, "2026-01-01");
    assert.equal(byId("detail-end-date").value, "2026-10-16");
    assert.equal(run("selectedDate()"), "2026-10-16");
    assert.equal(run("availableDetailDates.length"), 2);
    context.data = data("2026-10-19"); run("syncFilters(data)");
    assert.equal(byId("detail-start-date").value, "2026-01-01");
    assert.equal(byId("detail-end-date").value, "2026-10-19");
    run("followPerformanceRange = false");
    byId("detail-start-date").value = "2026-09-08";
    byId("detail-end-date").value = "2026-10-16";
    context.data = data("2026-10-20"); run("syncFilters(data)");
    assert.equal(byId("detail-start-date").value, "2026-09-08");
    assert.equal(byId("detail-end-date").value, "2026-10-16");
  }
});

test("current-year filters use the server's Taipei year and cannot select an old session", () => {
  for (const overnight of [false, true]) {
    for (const latestOnly of [true, false]) {
      const {context, run, byId} = harness({overnight, latestOnly});
      // Still 2026 UTC, already 2027 in Taiwan; no 2027 session exists yet.
      context.data = {session_date: "2026-12-31", available_session_dates: ["2026-12-31", "2025-12-31"],
        generated_at_utc: "2026-12-31T16:00:00Z", modes: []};
      run("syncFilters(data)");
      assert.equal(byId("detail-start-date").min, "2027-01-01");
      assert.equal(byId("detail-start-date").value, "2027-01-01");
      assert.equal(byId("detail-end-date").value, "2027-01-01");
      assert.equal(byId("performance-range").textContent, "2027 年至今");
      assert.equal(run("selectedDate()"), "2027-01-01");
      // The full list remains available for determining whether an unbounded
      // response would accidentally include an earlier year.
      assert.equal(run("availableDetailDates.at(-1)"), "2025-12-31");

      context.data = {session_date: "2027-01-04", available_session_dates: ["2027-01-04", "2026-12-31"],
        generated_at_utc: "2027-01-04T01:00:00Z", modes: []};
      run("syncFilters(data)");
      assert.equal(byId("detail-start-date").value, latestOnly ? "2027-01-04" : "2027-01-01");
      assert.equal(byId("detail-end-date").value, "2027-01-04");
      assert.equal(run("selectedDate()"), latestOnly ? "" : "2027-01-04");
      run("followLatestSession = false; followPerformanceRange = false");
      byId("detail-start-date").value = "2025-12-31";
      byId("detail-end-date").value = "2026-12-31";
      run("syncFilters(data)");
      assert.equal(byId("detail-start-date").value, "2027-01-01");
      assert.equal(byId("detail-end-date").value, "2027-01-01");
    }
  }
});

test("a missing full status displays only the verified live projection, not fabricated history", () => {
  const {context, run} = harness();
  let html = "";
  context.setHtml = (id, value) => { if (id === "mode-cards") html = value; };
  context.summaryMoney = value => value == null ? "—" : `NT$ ${value}`;
  context.number = value => value == null ? "—" : String(value);
  context.engineStatusLabel = value => value || "未知";
  context.window.StockAgentTwLivePaper = {getSnapshot: () => ({error: "更新失敗，保留上次已確認快照",
    data: {as_of: "2026-11-09T09:22:00+08:00", modes: [{market: "m", label: "模型",
      engine_status: "active", total_equity_twd: 2010000, open_position_count: 2,
      entry_filled_shares: 1000, entry_unfilled_shares: 2000}]}})};
  run("renderLiveModeFallback()");
  assert.match(html, /模型/);
  assert.match(html, /已提交快照/);
  assert.match(html, /完整面板、歷史與曲線尚未取得/);
  assert.match(html, /更新失敗，保留上次已確認快照/);
  assert.match(html, /NT\$ 2010000/);
  assert.doesNotMatch(html, /期間報酬/);
  class NextYear extends Date {
    constructor(...args) { super(...(args.length ? args : ["2026-12-31T16:00:00Z"])); }
  }
  context.Date = NextYear;
  run("renderLiveModeFallback()");
  assert.match(html, /今年尚無已確認快照/);
  assert.doesNotMatch(html, /2010000/);
  run("snapshot = {modes: []}");
  context.window.StockAgentTwLivePaper.getSnapshot = () => { throw new Error("must preserve full snapshot"); };
  assert.doesNotThrow(() => run("renderLiveModeFallback()"));
});

test("overnight performance keeps the server-clock rollover observer", () => {
  const {context, run, timers} = harness({overnight: true, latestOnly: false});
  let refreshed = 0;
  context.refresh = () => { refreshed++; };
  context.sync = {generated_at_utc: "2026-10-19T00:29:59Z", session_clock: {next_rollover_at: "2026-10-19T08:30:00+08:00"}};
  run("scheduleSessionRollover(sync)");
  assert.equal([...timers.values()][0].ms, 1000);
  [...timers.values()][0].fn();
  assert.equal(refreshed, 1);
});

test("year-to-date reuses full history but preserves requested boundaries and observed points", async () => {
  const {context, run, data} = harness({latestOnly: false});
  context.data = data("2026-10-16"); run("syncFilters(data)");
  const requested = [];
  const payload = {history_encoding: "minute_columns_v2", start_date: null, end_date: null,
    minute_axis: ["2026-09-08T09:01:00+08:00"], history: [], range_summary: [], returned_points: 1,
    minute_series: [{series_id: "mode", minute_indexes: [0], return_pct: [0],
      cumulative_return_pct: [12], quality_flags: [0]}]};
  Object.assign(context, {
    HISTORY_CLIENT_CACHE_MAX_ENTRIES: 3, URLSearchParams,
    renderChart: () => {},
    chartRequestKey: () => run("detailRangeKey()"),
    chartHistoryMatchesSelection: () => false,
    fetchMinuteHistory: async (url) => { requested.push(url); return new Response("{}"); },
    Dashboard: {readJsonResponse: async () => payload},
    decodeChartHistory: (value) => value,
    applyChartHistory: (value) => { context.observed = value; },
  });
  run(app.slice(app.indexOf("function validateMinuteHistory("), app.indexOf("function applyChartHistory(")));
  run(app.slice(app.indexOf("async function loadChartHistory({"), app.indexOf("function renderPriceSources(")));
  await run("loadChartHistory()");
  const query = new URL(requested[0], "https://example.test/").searchParams;
  assert.equal(query.get("start_date"), null);
  assert.equal(query.get("end_date"), null);
  assert.equal(context.observed.start_date, "2026-01-01");
  assert.equal(context.observed.end_date, "2026-10-16");
  assert.deepEqual(context.observed.minute_axis, payload.minute_axis);
  assert.equal(context.observed.returned_points, 1);
  assert.deepEqual(context.observed.minute_series[0].cumulative_return_pct, [12]);

  run("followPerformanceRange = false");
  context.$("detail-start-date").value = "2026-10-01";
  await run("loadChartHistory()");
  assert.equal(new URL(requested.at(-1), "https://example.test/").searchParams.get("start_date"), "2026-10-01");
});

test("year-to-date never reuses an unbounded response containing an earlier year", async () => {
  const {context, run, data} = harness({latestOnly: false});
  context.data = {...data("2026-10-16"), available_session_dates: ["2026-10-16", "2025-12-31"]};
  run("syncFilters(data)");
  const requested = [];
  const payload = {history_encoding: "minute_columns_v2", start_date: "2026-01-01", end_date: "2026-10-16",
    minute_axis: ["2026-10-16T09:01:00+08:00"], history: [], range_summary: [], returned_points: 1,
    minute_series: [{series_id: "mode", minute_indexes: [0], return_pct: [0],
      cumulative_return_pct: [12], quality_flags: [0]}]};
  Object.assign(context, {HISTORY_CLIENT_CACHE_MAX_ENTRIES: 3, URLSearchParams,
    renderChart: () => {}, chartRequestKey: () => run("detailRangeKey()"),
    chartHistoryMatchesSelection: () => false,
    fetchMinuteHistory: async (url) => { requested.push(url); return new Response("{}"); },
    Dashboard: {readJsonResponse: async () => payload}, decodeChartHistory: (value) => value,
    applyChartHistory: (value) => { context.observed = value; }});
  run(app.slice(app.indexOf("function validateMinuteHistory("), app.indexOf("function applyChartHistory(")));
  run(app.slice(app.indexOf("async function loadChartHistory({"), app.indexOf("function renderPriceSources(")));
  await run("loadChartHistory()");
  const query = new URL(requested[0], "https://example.test/").searchParams;
  assert.equal(query.get("start_date"), "2026-01-01");
  assert.equal(query.get("end_date"), "2026-10-16");
  assert.equal(context.observed.start_date, "2026-01-01");
});

test("automatic day follows status, manual history stays pinned", () => {
  const {context, run, byId, data} = harness();
  context.data = data("2026-09-08"); run("syncFilters(data)");
  assert.equal(run("selectedDate()"), "");
  context.data = data("2026-09-09"); run("syncFilters(data)");
  assert.equal(byId("detail-start-date").value, "2026-09-09");
  assert.equal(byId("detail-end-date").value, "2026-09-09");
  run("followLatestSession = false");
  byId("detail-start-date").value = byId("detail-end-date").value = "2026-09-08";
  context.data = data("2026-09-11"); run("syncFilters(data)");
  assert.equal(run("selectedDate()"), "2026-09-08");
  run("followLatestSession = true; syncFilters(data)");
  assert.equal(byId("detail-end-date").value, "2026-09-11");
});

test("date transition clears stale rows and invalidates decoded old requests", () => {
  const {run} = harness();
  run("signalRows = [{symbol:'yesterday'}]; positionRows = [{}]; chartHistory = {}; signalDataRevision = 'old'; positionDataRevision = 'old'; clearDateScopedViews()");
  assert.equal(run("signalRows.length + positionRows.length"), 0);
  assert.equal(run("signalDataRevision"), null);
  assert.equal(run("positionDataRevision"), null);
  assert.equal(run("chartHistory"), null);
  assert.equal(run("signalRequestSequence"), 1);
  assert.equal(run("historyRequestSequence"), 1);
});

test("overnight rollover timer uses server clock, fresh revisions advance a stale timer", () => {
  const {context, run, timers} = harness({overnight: true});
  let refreshed = 0;
  context.refresh = () => { refreshed++; };
  context.sync = {generated_at_utc: "2026-09-09T00:29:00Z", session_clock: {next_rollover_at: "2026-09-09T08:30:00+08:00"}};
  run("scheduleSessionRollover(sync)");
  assert.equal([...timers.values()][0].ms, 60000);
  context.sync.generated_at_utc = "2026-09-09T00:29:59Z";
  run("scheduleSessionRollover(sync)");
  assert.equal(timers.size, 1);
  assert.equal([...timers.values()][0].ms, 1000);
  [...timers.values()][0].fn();
  assert.equal(refreshed, 1);
  run("followLatestSession = false; scheduleSessionRollover(sync)");
  assert.equal(timers.size, 1);
});

test("day-trade session rollover waits for the ordinary minute refresh", () => {
  const {context, run, timers} = harness();
  let refreshed = 0;
  context.refresh = () => { refreshed++; };
  context.sync = {generated_at_utc: "2026-09-09T00:29:59Z", session_clock: {next_rollover_at: "2026-09-09T08:30:00+08:00"}};
  run("scheduleSessionRollover(sync)");
  assert.equal(timers.size, 0);
  assert.equal(refreshed, 0);
});

test("a never-finishing history cannot delay core details and events stay deferred", async () => {
  const {context, run, data} = harness();
  const started = [];
  Object.assign(context, {
    fetchWithTimeout: async () => ({}),
    Dashboard: {readJsonResponse: async () => data("2026-09-09")},
    revisionOf: () => "new", render: () => {},
    loadSignals: () => { started.push("signals"); return new Promise(() => {}); },
    loadPositions: () => { started.push("positions"); return new Promise(() => {}); },
    loadEvents: () => { started.push("events"); return new Promise(() => {}); },
    loadChartHistory: () => { started.push("history"); return new Promise(() => {}); },
  });
  run(app.slice(app.indexOf("async function refresh({"), app.indexOf("function activateTwPublicMonitor()")));
  await run("refresh()");
  assert.deepEqual(started, ["signals", "positions", "history"]);
  assert.equal(run("refreshInFlight"), false);

  run("eventViewActivated = true");
  await run("refresh({force: true})");
  assert.deepEqual(started, [
    "signals", "positions", "history",
    "signals", "positions", "events", "history",
  ]);
});

test("a failed first status recovers without a new source revision or page reload", async () => {
  for (const overnight of [false, true]) {
    const {context, run, data, byId, timers} = harness({overnight});
    let requests = 0;
    const timeout = Object.assign(new Error("Request timed out"), {name: "TimeoutError"});
    Object.assign(context, {
      fetchWithTimeout: async () => { requests++; return {}; },
      Dashboard: {readJsonResponse: async () => { if (requests === 1) throw timeout; return data("2026-09-09"); }},
      revisionOf: () => "unchanged", render: () => {},
      loadSignals: () => {}, loadPositions: () => {}, loadEvents: () => {}, loadChartHistory: () => {},
    });
    run(app.slice(app.indexOf("async function refresh({"), app.indexOf("function activateTwPublicMonitor()")));
    await run("refresh()");
    assert.equal(requests, 1);
    assert.equal(run("snapshot"), null);
    assert.equal(byId("health").textContent, "UNAVAILABLE");
    assert.match(byId("alert").textContent, /TimeoutError/);
    assert.equal(timers.size, 1);
    const [id, timer] = [...timers][0];
    assert.equal(timer.ms, 250);
    timers.delete(id); timer.fn();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(requests, 2);
    assert.equal(run("snapshot.session_date"), "2026-09-09");
    assert.equal(run("statusRecoveryAttempts"), 0);
    assert.equal(run("statusRecoveryTimer"), null);
    assert.equal(timers.size, 0);
  }
});

test("changing calendar scope cancels a slow status fetch without treating the cancel as an outage", async () => {
  const {context, run, data, byId, timers} = harness();
  const calls = [], oldDay = "2026-09-09", newDay = "2026-09-08";
  let scope = oldDay, accepted;
  Object.assign(context, {
    selectedDate: () => scope,
    fetchWithTimeout: async (url, {signal}) => {
      calls.push({url, signal});
      if (calls.length > 1) return {day: newDay};
      return new Promise((_resolve, reject) => signal.addEventListener("abort", () => reject(signal.reason), {once:true}));
    },
    Dashboard: {readJsonResponse: async response => data(response.day)},
    revisionOf: value => value.session_date, render: () => {accepted = run("snapshot.session_date");},
    loadSignals() {}, loadPositions() {}, loadEvents() {}, loadChartHistory() {},
  });
  run(app.slice(app.indexOf("async function refresh({"), app.indexOf("function activateTwPublicMonitor()")));
  const pending = run("refresh()");
  scope = newDay;
  await run("refresh()");
  assert.equal(calls[0].signal.aborted, true);
  await pending;
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(calls.map(item=>item.url), [`api/status?date=${oldDay}`, `api/status?date=${newDay}`]);
  assert.equal(accepted, newDay);
  assert.notEqual(byId("health").textContent, "UNAVAILABLE");
  assert.equal(timers.size,0);
});

test("range changes still load details from the newer verified snapshot when a status cache has an older same-content commit", async () => {
  for (const overnight of [false, true]) {
    const {context, run, data, byId} = harness({overnight});
    const sync = {engine_generation:"engine", revision_token:"financial:history:quotes", state_revision:7, content_revision:3};
    context.trusted = {...data("2026-09-09"), service_sync:sync, marker:"newer-verified"};
    const stale = {...data("2026-09-09"), service_sync:{...sync,state_revision:6}, marker:"older-cache"};
    const started = [];
    Object.assign(context, {
      fetchWithTimeout:async () => ({}), Dashboard:{readJsonResponse:async () => stale},
      revisionOf:() => "same-content", render:() => {},
      loadSignals:() => started.push("signals"), loadPositions:() => started.push("positions"),
      loadEvents:() => started.push("events"), loadChartHistory:() => started.push("history"),
    });
    run("snapshot=trusted; appliedStatusRevision={...trusted.service_sync}; followLatestSession=false; followPerformanceRange=false");
    byId("detail-start-date").value="2026-01-01";
    byId("detail-end-date").value="2026-09-09";
    run("clearDateScopedViews()");
    run(app.slice(app.indexOf("async function refresh({"), app.indexOf("function activateTwPublicMonitor()")));
    await run("refresh()");
    assert.deepEqual(started,["signals","positions","history"]);
    assert.equal(run("snapshot.marker"),"newer-verified");
    assert.equal(run("appliedStatusRevision.state_revision"),7);
    assert.equal(byId("detail-start-date").value,"2026-01-01");
  }
});

test("retained-snapshot range recovery never crosses a changed financial, quote, owner or session scope", async () => {
  for (const defect of ["content","quotes","owner","session","requested-date"]) {
    const {context, run, data, byId, timers} = harness();
    const sync={engine_generation:"engine",revision_token:"financial:history:quotes",state_revision:7,content_revision:3};
    context.trusted={...data("2026-09-09"),service_sync:sync};
    const stale={...data("2026-09-09"),service_sync:{...sync,state_revision:6}};
    if(defect==="content") stale.service_sync.content_revision=2;
    if(defect==="quotes") stale.service_sync.revision_token="financial:history:older-quotes";
    if(defect==="owner") stale.service_sync.engine_generation="old-engine";
    if(defect==="session") stale.session_date="2026-09-08";
    let builds=0;
    Object.assign(context, {
      fetchWithTimeout:async () => ({}),Dashboard:{readJsonResponse:async () => stale},
      revisionOf:() => "same",render:() => {builds++;},
      loadSignals:() => {builds++;},loadPositions:() => {builds++;},
      loadEvents:() => {builds++;},loadChartHistory:() => {builds++;},
    });
    run("snapshot=trusted; appliedStatusRevision={...trusted.service_sync}; latestServiceNotice={...trusted.service_sync}; followLatestSession=false; followPerformanceRange=false");
    byId("detail-start-date").value=defect==="requested-date" ? "2026-09-08" : "2026-01-01";
    byId("detail-end-date").value=defect==="requested-date" ? "2026-09-08" : "2026-09-09";
    run(app.slice(app.indexOf("async function refresh({"), app.indexOf("function activateTwPublicMonitor()")));
    await run("refresh()");
    assert.equal(builds,0,defect);
    assert.equal(run("snapshot===trusted"),true,defect);
    assert.equal(run("appliedStatusRevision.state_revision"),7,defect);
    assert.equal(timers.size,1,defect);
  }
});

test("overnight recovery is bounded, hidden-aware and cannot erase retained data with an invalid snapshot", async () => {
  const {context, run, data, timers} = harness({overnight: true});
  context.retained = data("2026-09-09");
  Object.assign(context, {
    fetchWithTimeout: async () => ({}), Dashboard: {readJsonResponse: async () => ({})},
    revisionOf: () => "unchanged", render: () => {},
  });
  run("snapshot = retained; signalRows = [{symbol:'2330'}]; positionRows = [{symbol:'0050'}]");
  run(app.slice(app.indexOf("async function refresh({"), app.indexOf("function activateTwPublicMonitor()")));
  for (let attempt = 0; attempt < 8; attempt++) {
    await run("refresh()");
    assert.equal(timers.size, 1);
    assert.equal([...timers.values()][0].ms, Math.min(250 * (2 ** attempt), 30000));
    assert.equal(run("snapshot === retained"), true);
    assert.equal(run("signalRows[0].symbol"), "2330");
    assert.equal(run("positionRows[0].symbol"), "0050");
  }
  run("document.hidden = true; cancelStatusRecovery(); scheduleStatusRecovery()");
  assert.equal(timers.size, 0);
  assert.equal(run("statusRecoveryTimer"), null);
});

test("a coherent notice recovers a missing snapshot without duplicating its in-flight or pushed fetch", () => {
  const {context, run} = harness();
  let refreshes = 0;
  context.refresh = () => { refreshes++; };
  context.notice = {revision_token:"same", engine_generation:"engine", state_revision:1, content_revision:1};
  run(app.slice(app.indexOf("function acceptServiceRevision("), app.indexOf("function acceptServiceStatus(")));
  run("refreshInFlight = true; acceptServiceRevision(notice)");
  assert.equal(refreshes, 0);
  run("refreshInFlight = false; acceptServiceRevision(notice, {statusExpected:true})");
  assert.equal(refreshes, 0);
  assert.equal(context.recoveryRequests, 1);
  run("acceptServiceRevision(notice)");
  assert.equal(refreshes, 1);
});

test("an initial legacy notice without a generation cannot dereference the absent previous notice", () => {
  const {context, run} = harness();
  let refreshes = 0;
  context.refresh = () => { refreshes++; };
  context.notice = {revision_token:"legacy", state_revision:1, content_revision:1};
  run(app.slice(app.indexOf("function acceptServiceRevision("), app.indexOf("function acceptServiceStatus(")));
  assert.doesNotThrow(() => run("acceptServiceRevision(notice)"));
  assert.equal(refreshes, 1);
});

test("a light status apply rearms visible revision paint without rebuilding unchanged cards", () => {
  const {context, run} = harness();
  const calls = [];
  for (const name of ["renderHeader", "renderOverview", "renderOperations", "renderModes"]) {
    context[name] = () => calls.push(name);
  }
  context.measureRevisionPaint = (action, rows, root) => calls.push([action, rows.length, root]);
  run("snapshot = {modes: [{market:'one'}]}");
  run(app.slice(app.indexOf("function render({"), app.indexOf("async function loadSignals({")));
  run("render({heavy:false})");
  assert.deepEqual(calls, ["renderHeader", "renderOverview", ["status_revision_paint", 1, "mode-cards"]]);
});

test("empty compact status cannot erase a loaded position page or suppress its refresh", async () => {
  const {context, run, data} = harness();
  const day = "2026-09-16";
  context.initial = {...data(day), service_sync: {content_revision: 1}, positions: []};
  run("snapshot = initial; syncFilters(snapshot); positionRows = [{symbol: '2330'}]; positionTotal = 95; positionDataRevision = detailDataRevision('positions')");
  const started = [];
  Object.assign(context, {
    fetchWithTimeout: async () => ({}),
    Dashboard: {readJsonResponse: async () => ({...data(day), service_sync: {content_revision: 2}, positions: [], payload_window: {positions: 0}})},
    revisionOf: () => "new", render: () => {},
    loadSignals: () => {},
    loadPositions: () => { started.push("positions"); },
    loadEvents: () => {},
    loadChartHistory: () => {},
  });
  run(app.slice(app.indexOf("async function refresh({"), app.indexOf("function activateTwPublicMonitor()")));
  await run("refresh()");
  assert.equal(run("positionRows.length"), 1);
  assert.equal(run("positionTotal"), 95);
  assert.deepEqual(started, ["positions"]);
});

test("position table distinguishes pending data from an authoritative empty page", () => {
  const {context, run} = harness();
  const rendered = [];
  context.detailComponents = {pagedTable: (options) => rendered.push(options), positionRow: () => ""};
  run(app.slice(app.indexOf("function renderPositions()"), app.indexOf("function renderSignals()")));
  run("renderPositions()");
  assert.equal(rendered.at(-1).emptyText, "正在讀取符合篩選的持倉…");
  run("positionSelectionKey = detailSelectionKey('positions'); positionDataRevision = detailDataRevision('positions'); renderPositions()");
  assert.equal(rendered.at(-1).emptyText, "目前沒有符合篩選的持倉");
});

test("position page replaces rows only after its scope and counts validate", async () => {
  const {context, run, data} = harness();
  context.initial = {...data("2026-09-16"), service_sync: {content_revision: 2}};
  run("snapshot = initial; syncFilters(snapshot); positionRows = [{symbol: 'old'}]; positionTotal = 95");
  let page = {start_date: "2026-09-16", end_date: "2026-09-16", offset: 0,
    returned: 95, total: 95, has_more: false, rows: Array.from({length:95}, (_,i) => ({symbol:i ? String(2330+i) : "2330"}))};
  Object.assign(context, {
    POSITION_PAGE_SIZE: 100,
    URLSearchParams,
    fetchWithTimeout: async () => new Response("{}"),
    Dashboard: {readJsonResponse: async () => page},
    beginSilentTableUpdate: () => {},
    renderPositions: () => {}, renderSignals: () => {}, renderSignalFeaturePanel: () => {},
  });
  run(app.slice(app.indexOf("async function loadPositions({"), app.indexOf("async function loadEvents({")));
  await run("loadPositions({force: true})");
  assert.equal(run("positionRows[0].symbol"), "2330");
  assert.equal(run("positionTotal"), 95);
  assert.equal(run("positionDataRevision === detailDataRevision('positions')"), true);
  assert.equal(run("positionSelectionKey === detailSelectionKey('positions')"), true);

  page = {...page, rows: [], returned: 0, total: 95, has_more: true};
  await run("loadPositions({force: true})");
  assert.equal(run("positionRows[0].symbol"), "2330");
  assert.match(run("positionLoadError"), /持倉分頁範圍或筆數不完整/);
});

test("signal and event pages keep prior rows when an incomplete page arrives", async () => {
  for (const overnight of [false, true]) {
    const {context, run, data} = harness({overnight});
    context.initial = {...data("2026-09-16"), service_sync: {content_revision: 2}};
    run("snapshot = initial; syncFilters(snapshot); signalRows = [{symbol: 'old'}]; eventRows = [{symbol: 'old'}]");
    let page = {start_date: "2026-09-16", end_date: "2026-09-16", offset: 0,
      returned: 0, total: 0, has_more: false, rows: [], revision_scope: overnight ? "all" : "latest"};
    Object.assign(context, {
      SIGNAL_PAGE_SIZE: 100, EVENT_PAGE_SIZE: 100, URLSearchParams,
      fetchWithTimeout: async () => new Response("{}"),
      Dashboard: {readJsonResponse: async () => page},
      beginSilentTableUpdate: () => {}, compareByAbsoluteWeight: () => 0,
      syncFeaturePanelSelection: () => {}, renderSignals: () => {},
      renderSignalFeaturePanel: () => {}, renderEvents: () => {},
    });
    run(app.slice(app.indexOf("function signalPageParams("), app.indexOf("async function loadPositions({")));
    run(app.slice(app.indexOf("async function loadEvents({"), app.indexOf("async function refresh({")));

    page = {...page, rows: undefined};
    await run("loadSignals({force: true})");
    assert.equal(run("signalRows[0].symbol"), "old");
    assert.match(run("signalLoadError"), /訊號分頁範圍或筆數不完整/);
    assert.deepEqual(context.detailRecoveryRequests, ["signals"]);
    assert.equal(context.recoveryRequests, 0);
    page = {...page, rows: []};
    await run("loadSignals({force: true})");
    assert.equal(run("signalRows.length"), 0);
    assert.equal(run("signalDataRevision === detailDataRevision('signals')"), true);

    page = {...page, order_total: 1, fill_total: 0};
    await run("loadEvents({force: true})");
    assert.equal(run("eventRows[0].symbol"), "old");
    assert.match(run("eventLoadError"), /事件分頁統計不完整/);
    assert.deepEqual(context.detailRecoveryRequests, ["signals", "events"]);
    assert.equal(context.recoveryRequests, 0);
    page = {...page, order_total: 0};
    await run("loadEvents({force: true})");
    assert.equal(run("eventRows.length"), 0);
    assert.equal(run("eventRecordRevision === detailDataRevision('events')"), true);
  }
});

test("a single historical day uses archive deadlines without slowing live reads", async () => {
  for (const overnight of [false, true]) {
    const {context, run, data} = harness({latestOnly:true, overnight});
    const seen=[];
    Object.assign(context,{URLSearchParams,
      fetchWithTimeout:async (_url,options)=>{seen.push(options.timeoutMs); return new Response("{}");},
      Dashboard:{readJsonResponse:async()=>({})}});
    // The user can have a historical snapshot selected while the official
    // session clock still points at today's trading date.
    context.view={...data("2026-10-15"),session_clock:{display_session_date:"2026-10-16"}};
    run("snapshot=view");
    run(app.slice(app.indexOf("async function fetchDetailPage("),app.indexOf("function ",app.indexOf("async function fetchDetailPage(")+20)));
    for (const kind of ["signals","positions"]) {
      for (const day of ["2026-10-15","2026-10-16"]) {
        context.params=new URLSearchParams({start_date:day,end_date:day,revision_scope:"latest"});
        await run(`fetchDetailPage('${kind}', params)`);
      }
    }
    assert.deepEqual(seen,[context.ARCHIVE_READ_TIMEOUT_MS,15000,context.ARCHIVE_READ_TIMEOUT_MS,15000]);
  }
});

test("only long ranges and complete intraday revisions need the archive deadline", async () => {
  for (const [latestOnly, revision, overnight, archive] of [
    [true, "latest", false, false],
    [true, "all", false, true],
    [false, "latest", false, true],
    [true, "all", true, false],
    [false, "all", true, true],
  ]) {
    const {context, run, byId, data} = harness({latestOnly, overnight});
    context.initial = {...data("2026-10-16"), service_sync: {content_revision: 2}};
    run("snapshot = initial; syncFilters(snapshot)");
    byId("signal-revision-filter").value = revision;
    const start = latestOnly ? "2026-10-16" : "2026-01-01";
    const page = {start_date: start, end_date: "2026-10-16", offset: 0,
      returned: 0, total: 0, has_more: false, rows: [], revision_scope: revision};
    const timeouts = [];
    Object.assign(context, {
      SIGNAL_PAGE_SIZE: 100, URLSearchParams,
      fetchWithTimeout: async (_url, options) => { timeouts.push(options.timeoutMs); return new Response("{}"); },
      Dashboard: {readJsonResponse: async () => page},
      beginSilentTableUpdate: () => {}, compareByAbsoluteWeight: () => 0,
      syncFeaturePanelSelection: () => {}, renderSignals: () => {}, renderSignalFeaturePanel: () => {},
    });
    run(app.slice(app.indexOf("function signalPageParams("), app.indexOf("async function loadPositions({")));
    await run("loadSignals({force: true})");
    assert.deepEqual(timeouts, [archive ? context.ARCHIVE_READ_TIMEOUT_MS : 15000]);
    assert.equal(run("signalLoadError"), "");
  }
});

test("status failures coalesce a bounded retry of the current selection without a new revision", () => {
  for (const overnight of [false, true]) {
    const {context, run, byId, timers} = harness({overnight});
    const refreshed = [];
    context.refresh = () => refreshed.push(run("detailRangeKey()"));
    run(app.slice(app.indexOf("function cancelStatusRecovery()"), app.indexOf("function activateTwPublicMonitor()")));
    run("scheduleStatusRecovery(); scheduleStatusRecovery(); scheduleStatusRecovery()");
    assert.equal(timers.size, 1);
    assert.equal([...timers.values()][0].ms, 250);
    byId("detail-start-date").value = "2026-10-01";
    byId("detail-end-date").value = "2026-10-22";
    [...timers.values()][0].fn();
    assert.deepEqual(refreshed, ["2026-10-01|2026-10-22"]);
    timers.clear();
    run("scheduleStatusRecovery()");
    assert.equal([...timers.values()][0].ms, 500);
    run("statusRecoveryAttempts = 100; cancelStatusRecovery(); scheduleStatusRecovery()");
    assert.equal([...timers.values()][0].ms, 30000);
    run("cancelStatusRecovery(); document.hidden = true; scheduleStatusRecovery()");
    assert.equal(timers.size, 0);
  }
});

test("detail retry is per view, does not refresh status, and drops an outdated date/owner", () => {
  const {context, run, timers} = harness();
  const reads = [];
  context.refresh = () => reads.push("status");
  context.retry = () => reads.push("signals");
  context.scope = "old-owner";
  run(app.slice(app.indexOf("function cancelStatusRecovery()"), app.indexOf("function activateTwPublicMonitor()")));
  run("snapshot = {}; scheduleDetailRecovery('signals', () => scope, retry); scheduleDetailRecovery('signals', () => scope, retry)");
  assert.equal(timers.size, 1);
  assert.equal([...timers.values()][0].ms, 250);
  const fire = () => {
    const [id, timer] = [...timers][0];
    timers.delete(id);
    timer.fn();
  };
  fire();
  assert.deepEqual(reads, ["signals"]);
  run("scheduleDetailRecovery('signals', () => scope, retry)");
  assert.equal([...timers.values()][0].ms, 500);
  context.scope = "new-owner";
  fire();
  assert.deepEqual(reads, ["signals"]);
  assert.equal(run("detailRecoveries.size"), 0);
});

test("changed filters hide old rows and reject a late response from the old scope", async () => {
  const {context, run, data, byId} = harness();
  context.initial = {...data("2026-09-16"), service_sync: {content_revision: 2}};
  run("snapshot = initial; syncFilters(snapshot); positionRows = [{symbol: '2330'}]; positionTotal = 1; positionSelectionKey = detailSelectionKey('positions'); positionDataRevision = detailDataRevision('positions')");
  const rendered = [];
  context.detailComponents = {pagedTable: (options) => rendered.push(options), positionRow: () => ""};
  run(app.slice(app.indexOf("function renderPositions()"), app.indexOf("function renderSignals()")));
  run("renderPositions()");
  assert.equal(rendered.at(-1).rows.length, 1);
  byId("symbol-filter").value = "0050";
  run("renderPositions()");
  assert.equal(rendered.at(-1).rows.length, 0);
  assert.match(rendered.at(-1).emptyText, /正在讀取/);

  let release;
  Object.assign(context, {
    POSITION_PAGE_SIZE: 100, URLSearchParams,
    fetchWithTimeout: () => new Promise((resolve) => { release = resolve; }),
    Dashboard: {readJsonResponse: async () => ({start_date: "2026-09-16", end_date: "2026-09-16",
      offset: 0, returned: 1, total: 1, has_more: false, rows: [{symbol: "2330"}]})},
    beginSilentTableUpdate: () => {}, renderSignals: () => {}, renderSignalFeaturePanel: () => {},
  });
  run(app.slice(app.indexOf("async function loadPositions({"), app.indexOf("async function loadEvents({")));
  const pending = run("loadPositions({force: true})");
  byId("symbol-filter").value = "1101";
  release(new Response("{}"));
  await pending;
  assert.equal(run("positionRows[0].symbol"), "2330");
  assert.notEqual(run("positionSelectionKey"), run("detailSelectionKey('positions')"));
  run("renderPositions()");
  assert.equal(rendered.at(-1).rows.length, 0);
  assert.equal(run("positionLoadError"), "");
});

test("minute history rejects an incomplete curve instead of replacing the displayed one", () => {
  const {context, run} = harness();
  context.Chart = {decodeHistory: (payload) => payload};
  run(app.slice(app.indexOf("function decodeChartHistory("), app.indexOf("function applyChartHistory(")));
  const page = {history_encoding: "minute_columns_v2", start_date: "2026-09-16", end_date: "2026-09-16",
    minute_axis: [1], history: [], range_summary: [], returned_points: 1,
    minute_series: [{minute_indexes: [0], return_pct: [0], cumulative_return_pct: [0], quality_flags: [0]}]};
  context.page = page;
  run("validateMinuteHistory(page, {startDate: '2026-09-16', endDate: '2026-09-16', unbounded: false})");
  context.badPage = {...page, minute_series: [{...page.minute_series[0], return_pct: []}]};
  assert.throws(() => run("validateMinuteHistory(badPage, {startDate: '2026-09-16', endDate: '2026-09-16', unbounded: false})"), /分鐘曲線範圍或點數不完整/);
  context.badPage = {...page, start_date: "2026-09-15"};
  assert.throws(() => run("validateMinuteHistory(badPage, {startDate: '2026-09-16', endDate: '2026-09-16', unbounded: false})"), /分鐘曲線範圍或點數不完整/);
});

test("all detail tables reject mixed page totals during append", () => {
  const {context, run, data} = harness();
  context.initial = data("2026-09-16");
  run("snapshot = initial; syncFilters(snapshot)");
  const page = {start_date: "2026-09-16", end_date: "2026-09-16", offset: 1,
    returned: 1, total: 3, has_more: true, rows: [{symbol: "2330"}],
    order_total: 2, fill_total: 1};
  context.page = page;
  context.params = new URLSearchParams({offset:"1",limit:"100",start_date:"2026-09-16",end_date:"2026-09-16"});
  for (const kind of ["訊號", "持倉", "事件"]) {
    context.kind = kind;
    assert.throws(() => run("validateDetailPage(page, {kind, params, expectedTotal: 2})"), /分頁範圍或筆數不完整/);
  }
});

test("official source monitor retains last success and marks a failed refresh stale", async () => {
  const {context, run, byId} = harness();
  byId("tw-public-monitor-list").html = "<article>既有官方來源</article>";
  byId("tw-public-monitor-summary").textContent = "1 / 1 來源完成";
  Object.assign(context, {
    loadTwPublicMonitorWithFallback: async () => ({}),
    shortDateTime: () => "09/16 20:00",
    setHtml: (id, html) => { byId(id).html = html; },
    renderTwPublicMonitor: () => { throw new Error("unexpected render"); },
  });
  run("twPublicMonitorActivated = true; twPublicMonitorData = {sources: [{id: 'twse'}]}; twPublicMonitorLastUpdated = '2026-09-16T12:00:00Z'");
  run(app.slice(app.indexOf("async function loadTwPublicMonitor()"), app.indexOf("function renderChart(data)")));
  await run("loadTwPublicMonitor()");
  assert.equal(byId("tw-public-monitor-list").html, "<article>既有官方來源</article>");
  assert.equal(byId("tw-public-monitor-summary").textContent, "1 / 1 來源完成");
  assert.match(byId("tw-public-monitor-fetch-state").textContent, /更新失敗.*最後成功資料/);
});

test("chart note exposes refresh failure while keeping the last valid selected history", () => {
  const chartCode = readFileSync(new URL("../services/tw_day_trade_dashboard/chart-renderer.js", import.meta.url), "utf8");
  const nodes = new Map();
  const byId = (id) => {
    if (!nodes.has(id)) nodes.set(id, {
      textContent: "", classList: {add() {}, remove() {}, toggle() {}},
      replaceChildren() {}, setAttribute() {},
    });
    return nodes.get(id);
  };
  const context = vm.createContext({document: {getElementById: byId}, performance: {now: () => 0}});
  vm.runInContext(chartCode, context);
  const history = {minute_axis: [], minute_series: [], range_summary: []};
  const input = {data: {modes: [], benchmarks: []}, history, historyMatchesSelection: true,
    historyLoadError: "", historyInFlight: false, hiddenSeries: new Set(), selectedMode: "all",
    detailRangeKey: "2026-09-16|2026-09-16", isOvernight: false,
    strategyLabel: String, chartWindowLabel: "09/16", formatNumber: String,
    formatCount: String, pnlClass: () => ""};
  context.input = input;
  context.StockAgentTwChart.render(input);
  assert.match(byId("equity-range-note").textContent, /沒有可繪製資料/);
  input.historyLoadError = "更新請求失敗";
  context.StockAgentTwChart.render(input);
  assert.match(byId("equity-range-note").textContent, /更新請求失敗.*保留上次成功資料/);
});

test("minute chart labels carried valuation instead of presenting it as fresh", () => {
  const chartCode = readFileSync(new URL("../services/tw_day_trade_dashboard/chart-renderer.js", import.meta.url), "utf8");
  const nodes = new Map();
  const byId = (id) => {
    if (!nodes.has(id)) nodes.set(id, {
      textContent: "", classList: {add() {}, remove() {}, toggle() {}},
      replaceChildren() {}, setAttribute() {}, getBoundingClientRect: () => ({width: 500}),
    });
    return nodes.get(id);
  };
  const context = vm.createContext({
    document: {
      getElementById: byId,
      createElement: () => ({dataset: {}, append() {}, setAttribute() {}}),
      createTextNode: (value) => value,
      hidden: false,
    },
    performance: {now: () => 0},
    matchMedia: () => ({matches: false}),
    requestAnimationFrame: (callback) => callback(),
    uPlot: class {
      constructor(options) { this.width = options.width; this.height = options.height; }
      destroy() {}
    },
  });
  vm.runInContext(chartCode, context);
  const history = {
    minute_axis: [29_828_220, 29_828_221],
    minute_series: [{series_id: "m", series_type: "strategy", minute_indexes: [0, 1],
      return_pct: [0, 1], cumulative_return_pct: [0, 1], quality_flags: [0, 1]}],
    range_summary: [{series_id: "m", point_count: 2, expected_minute_points: 2, minute_coverage_ratio: 1}],
  };
  context.StockAgentTwChart.render({
    data: {modes: [{market: "m", label: "M"}], benchmarks: []}, history,
    historyMatchesSelection: true, historyLoadError: "", historyInFlight: false,
    hiddenSeries: new Set(), selectedMode: "all", detailRangeKey: "today",
    isOvernight: false, strategyLabel: (row) => row.label,
    chartWindowLabel: "今日", formatNumber: String, formatCount: String, pnlClass: () => "",
  });
  assert.match(byId("equity-range-note").textContent, /1 個顯示點使用延用估值或缺價，非即時可成交報價/);
});
