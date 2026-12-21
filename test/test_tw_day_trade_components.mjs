import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import test from "node:test";
import vm from "node:vm";

test("inventory note keeps dated marks, later ledger state and paper-only exits separate", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const engine = vm.createContext({number: String, shortTime: String});
  vm.runInContext(app.slice(app.indexOf("function inventoryReconciliationLabel("), app.indexOf("function renderCommittedModeExecution(")), engine);
  const data = {contract:"paper_mark_and_current_inventory_v1", session_date:"2026-11-27",
    mark_count:630, ledger_count:440, mark_at:"11-27 13:30", ledger_mark_at:"12-18 23:59",
    mark_stale:true, same_time_paper_exits:190, count_difference_matches:true};
  const view = {session_date:data.session_date, open_position_count:630, inventory_reconciliation:data};
  assert.match(engine.inventoryReconciliationLabel(view), /11-27 13:30.*630.*過期.*190.*非成交.*12-18 23:59.*440.*原日/);
  assert.match(engine.inventoryReconciliationLabel({...view,inventory_reconciliation:{...data,same_time_paper_exits:189}}), /待核對/);
  assert.equal(engine.inventoryReconciliationLabel({...view,session_date:"2026-12-18"}),"");
  assert.equal(engine.inventoryReconciliationLabel({...view,open_position_count:440}),"");
  assert.equal(engine.inventoryReconciliationLabel({...view,inventory_reconciliation:null}),"");
});

test("an old guardian success cannot stay green or advertise a fixed official roster", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const code = app.slice(app.indexOf("  const guardian = data.unattended_guardian"),app.indexOf("  const openingModes ="));
  for (const [age, expected] of [[3,"good"],[421,"bad"],[-5,"bad"],[null,"bad"]]) {
    const ctx = vm.createContext({data:{unattended_guardian:{ready:true,status:"ready",age_seconds:age,
      components:{source_events:true,public_dashboard:false}}},duration:()=>"—"});
    vm.runInContext(code,ctx);
    assert.equal(vm.runInContext("guardianKind",ctx),expected);
    assert.match(vm.runInContext("guardianNote",ctx),/官方來源 OK.*網站讀回 FAIL/);
    assert.doesNotMatch(vm.runInContext("guardianNote",ctx),/\d+來源/);
  }
});

function pendingDetailHarness(kind) {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const requests = [];
  let release;
  const page = {rows: [{symbol: "2330", target_weight: .1}], total: 1, has_more: false, revision_scope: "latest",
    returned: 1, offset: 0, start_date:"2026-11-02", end_date:"2026-11-02", order_total:1, fill_total:0,
    ok: true, headers: {get: () => null}};
  const context = vm.createContext({
    snapshot: {session_date: "2026-11-02", service_sync: {engine_generation: "owner-a", content_revision: 1}},
    selection: "scope-a", URLSearchParams, AbortController, initialSignalRead: null,
    Dashboard: {readJsonResponse: async response => response, cancelResponse() {}},
    fetchWithTimeout: async (url, options) => {
      requests.push({url, options});
      if (requests.length === 1) return new Promise(resolve => { release = () => resolve(page); });
      return page;
    },
    $: () => ({value: ""}),
    detailSelectionKey: () => context.selection, detailRangeKey: () => "range",
    selectedDetailStartDate: () => "2026-11-02", selectedDetailEndDate: () => "2026-11-02",
    selectedMode: () => "all", selectedSignalRevisionScope: () => "latest",
    IS_OVERNIGHT: false,
    SIGNAL_PAGE_SIZE: 100, POSITION_PAGE_SIZE: 100, EVENT_PAGE_SIZE: 100,
    DETAIL_PAGE_LIMIT: 250, DETAIL_REFRESH_WINDOW_LIMIT: 1000, detailPageRevisions: new Map(),
    ARCHIVE_READ_TIMEOUT_MS: Number(app.match(/const ARCHIVE_READ_TIMEOUT_MS = (\d+);/)[1]),
    beginSilentTableUpdate() {}, compareByAbsoluteWeight: () => 0,
    syncFeaturePanelSelection() {}, renderSignals() {}, renderPositions() {}, renderEvents() {},
    renderSignalFeaturePanel() {}, scheduleDetailRecovery() {}, resetDetailRecovery() {},
  });
  for (const prefix of ["signal", "position", "event"]) {
    Object.assign(context, {[`${prefix}Loading`]: false, [`${prefix}Rows`]: [],
      [`${prefix}RequestRevisionInFlight`]: "", [`${prefix}RequestScopeInFlight`]: "",
      [`${prefix}RequestSequence`]: 0, [`${prefix}AbortController`]: null,
      [`${prefix}DataRevision`]: null, [`${prefix}SelectionKey`]: null,
      [`${prefix}LoadError`]: "", [`${prefix}Total`]: 0, [`${prefix}HasMore`]: false});
  }
  Object.assign(context, {eventRecordRevision: null, eventOrderTotal:0, eventFillTotal:0, eventPageOffset:0,
    eventAtomicWindowSupported:null, signalFeatureDrivers: {}, positionLoadNotice:"",
    signalDirectionSummary: {}, signalOpeningExecutionAudit: {}});
  vm.runInContext(app.slice(app.indexOf("function validateDetailPage("), app.indexOf("function healthPresentation(")), context);
  vm.runInContext(app.slice(app.indexOf("function detailDataRevision("), app.indexOf("function chartWindowLabel(")), context);
  vm.runInContext(app.slice(app.indexOf("function signalPageParams("), app.indexOf("async function refresh(")), context);
  const loader = {signals: "loadSignals", positions: "loadPositions", events: "loadEvents"}[kind];
  return {context, page, requests, release: () => release(), load: options => context[loader](options)};
}

test("legacy event navigation replaces each independently verified page and preserves it on refresh", async () => {
  const h = pendingDetailHarness("events"), c = h.context;
  const offsets = [];
  c.fetchWithTimeout = async url => {
    const params = new URLSearchParams(url.split("?")[1]), offset = Number(params.get("offset"));
    offsets.push(offset);
    const total = 235, count = Math.min(total - offset, Number(params.get("limit")));
    return {...h.page, offset, total, order_total:200, fill_total:35, returned:count, has_more:offset+count<total,
      detail_read_revision:String(offsets.length).repeat(64), rows:Array.from({length: count}, (_,i)=>({id:offset+i}))};
  };
  await h.load({force:true});
  assert.equal(c.usesIndependentEventPages(), true);
  await h.load({pageDelta:1});
  assert.equal(c.eventPageOffset, 100);
  assert.equal(c.eventRows.length, 100);
  assert.equal(c.eventRows[0].id, 100);
  await h.load({force:true});
  assert.equal(c.eventPageOffset, 100);
  await h.load({pageDelta:-1});
  assert.deepEqual(offsets, [0, 100, 100, 0]);
  assert.equal(c.eventPageOffset, 0);
  assert.equal(c.eventRows[0].id, 0);
});

for (const [kind,prefix,rev] of [["signals","signal","signalDataRevision"],
    ["positions","position","positionDataRevision"],["events","event","eventRecordRevision"]]) {
  for (const fault of ["revision change", "retained response", "failed request"]) {
  test(`${kind}: ${fault} atomically recovers the whole requested window`,async()=>{
    const h=pendingDetailHarness(kind), c=h.context, calls=[];
    c[prefix+"Rows"]=Array.from({length:100},()=>({symbol:"stale"}));
    c[prefix+"SelectionKey"]=c.selection;
    c[rev]=c.detailDataRevision(kind);
    c[prefix+"Total"]=500; c[prefix+"HasMore"]=true;
    c.eventOrderTotal=500; c.eventFillTotal=0;
    c.detailPageRevisions.set(kind,"a".repeat(64));
    let retry;
    c.scheduleDetailRecovery=(_view,_scope,callback)=>{retry=callback;};
    c.fetchWithTimeout=async url=>{
      const qs=new URLSearchParams(url.split("?")[1]), n=Number(qs.get("limit")), o=Number(qs.get("offset"));
      calls.push([o,n]);
      if(fault==="failed request" && calls.length===1) throw new Error("temporarily unavailable");
      return {...h.page,rows:Array.from({length:n},(_,i)=>({symbol:"new-"+(o+i)})),returned:n,
        headers:{get:name=>fault==="retained response" && o && name==="X-StockAgent-Paper-View"?"retained":null},
        offset:o,total:480,has_more:true,order_total:480,fill_total:0,detail_read_revision:"b".repeat(64)};
    };
    await h.load({append:true});
    if(fault==="failed request"){
      assert.equal(c[prefix+"Rows"].length,100);
      assert.deepEqual(calls,[[100,100]]);
      await retry();
    }
    assert.deepEqual(calls,fault==="failed request"?[[100,100],[100,100],[0,200]]:[[100,100],[0,200]]);
    assert.equal(c[prefix+"Rows"].length,200);
    assert.equal(c[prefix+"Rows"].filter(r=>r.symbol==="stale").length,0);
    assert.equal(c[prefix+"LoadError"],"");
    assert.equal(c.detailPageRevisions.get(kind),"b".repeat(64));
  });
  }
}

for (const [kind,prefix,revision] of [["signals","signal","signalDataRevision"],["positions","position","positionDataRevision"],["events","event","eventRecordRevision"]]) {
  test(`${kind}: an arriving or just-arrived notification cannot cancel an accepted next page`, async()=>{
    const h=pendingDetailHarness(kind), c=h.context, requests=[];
    c[prefix+"Rows"]=Array.from({length:100},(_,i)=>({symbol:"S"+i}));
    c[prefix+"SelectionKey"]=c.selection;c[prefix+"Total"]=500;c[prefix+"HasMore"]=true;
    c[revision]=c.detailDataRevision(kind);c.detailPageRevisions.set(kind,"a".repeat(64));
    c.eventOrderTotal=500;c.eventFillTotal=0;
    c.snapshot.service_sync.content_revision=2; // notice before click
    c.fetchWithTimeout=async url=>{
      const p=new URLSearchParams(url.split("?")[1]),o=Number(p.get("offset")),n=Number(p.get("limit"));
      requests.push([o,n]);
      if(requests.length===1)c.snapshot.service_sync.content_revision=3; // notice while the request is pending
      return {...h.page,offset:o,total:500,returned:n,has_more:true,order_total:500,fill_total:0,
        headers:{get:name=>name==="X-StockAgent-Detail-Window" ? "1000" : null},
        rows:Array.from({length:n},(_,i)=>({symbol:"S"+(o+i)})),detail_read_revision:"a".repeat(64)};
    };
    await h.load({append:true});await new Promise(resolve=>setImmediate(resolve));
    assert.deepEqual(requests,[[100,100],[0,200]]);
    assert.equal(c[prefix+"Rows"].length,200);assert.equal(c[prefix+"LoadError"],"");
    assert.equal(c[revision],c.detailDataRevision(kind));
  });
}

test("a late identical execution notice is covered by the already requested verified signal page", async () => {
  for (const stale of [false, true]) {
    const h = pendingDetailHarness("signals");
    const engine = "a".repeat(32), token = "b".repeat(64);
    Object.assign(h.context.snapshot.service_sync, {engine_generation: engine, public_quote_revision: "quotes"});
    h.page.paper_view = {contract: "durable_captured_paper_detail_v1", as_of_committed_version: true,
      engine_generation: engine.slice(0, 16), content_revision: 1, public_quote_revision: "quotes",
      execution_revision: stale ? "c".repeat(64) : token};
    const pending = h.load();
    h.context.StockAgentTwExecutionUpdates = {getSnapshot: () => ({
      session_date:"2026-11-02", execution_available:true, execution_revision:token,
    })};
    h.release();
    await pending;
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(h.requests.length, stale ? 2 : 1);
  }
});

test("prefetched rows are only admitted for the accepted query, ledger owner, content and public quotes", async () => {
  for (const changed of ["none", "date", "engine", "content", "quotes"]) {
    const h = pendingDetailHarness("signals");
    const engine = "a".repeat(32);
    Object.assign(h.context.snapshot.service_sync, {engine_generation: engine, public_quote_revision: "quotes-a"});
    const page = {...h.page, rows: [{symbol: "prefetched"}],
      paper_view: {contract: "durable_captured_paper_detail_v1", as_of_committed_version: true,
        engine_generation: engine.slice(0, 16), content_revision: 1, public_quote_revision: "quotes-a"}};
    if (changed === "engine") page.paper_view.engine_generation = "b".repeat(16);
    if (changed === "content") page.paper_view.content_revision = 0;
    if (changed === "quotes") page.paper_view.public_quote_revision = "quotes-b";
    const controller = new AbortController();
    const day = changed === "date" ? "2026-11-01" : "2026-11-02";
    h.context.initialSignalRead = {
      query: String(h.context.signalPageParams(day, day)), controller, page: Promise.resolve(page),
    };
    let regularReads = 0;
    h.context.fetchWithTimeout = async () => {
      ++regularReads;
      return {...page, rows: [{symbol: "current"}]};
    };
    await h.load();
    assert.equal(regularReads, changed === "none" ? 0 : 1, changed);
    assert.equal(h.context.signalRows[0]?.symbol, changed === "none" ? "prefetched" : "current", changed);
    assert.equal(controller.signal.aborted, changed === "date", changed);
  }
});

for (const [kind,prefix] of [["signals","signal"],["positions","position"],["events","event"]]) {
  test(`${kind}: an execution hint alone coalesces into a catch-up read, without a minute status or cancellation`,async()=>{
    const h=pendingDetailHarness(kind);
    let revision="a".repeat(64);
    h.context.StockAgentTwExecutionUpdates={getSnapshot:()=>({session_date:"2026-11-02",
      execution_available:true,execution_revision:revision})};
    const first=h.load();
    const before=h.context.detailDataRevision(kind);
    revision="b".repeat(64);
    assert.notEqual(h.context.detailDataRevision(kind),before);
    await h.load();
    assert.equal(h.requests.length,1);
    assert.equal(h.requests[0].options.signal.aborted,false);
    h.release();await first;await new Promise(resolve=>setImmediate(resolve));
    assert.equal(h.requests.length,2);
    assert.equal(h.context.snapshot.service_sync.content_revision,1);
    assert.equal(h.context[`${prefix}LoadError`],"");
    const key=kind==="events"?"eventRecordRevision":`${prefix}DataRevision`;
    assert.equal(h.context[key],h.context.detailDataRevision(kind));
  });
  test(`${kind}: refresh preserves an expanded window with bounded verified pages`,async()=>{
    const h=pendingDetailHarness(kind);
    const rows=Array.from({length:500},(_,i)=>({symbol:String(2000+i),target_weight:.1}));
    h.context[`${prefix}Rows`]=rows.slice(0, 300);
    h.context[`${prefix}SelectionKey`]=h.context.selection;
    const seen = [];
    h.context.fetchWithTimeout=async url=>{
      const params = new URLSearchParams(url.split("?")[1]);
      const offset = Number(params.get("offset")), limit = Number(params.get("limit"));
      seen.push([offset, limit]);
      return {...h.page, rows:rows.slice(offset, offset+limit), total:500,returned:limit,offset,has_more:true,
        order_total:500, detail_read_revision:"a".repeat(64)};
    };
    await h.load({force:true});
    assert.deepEqual(seen, [[0, 250], [250, 50]]);
    assert.equal(h.context[`${prefix}Rows`].length,300);
    assert.equal(h.context[`${prefix}LoadError`],"");
  });
  test(`${kind}: mixed revision or retained page never replaces the previous window`,async()=>{
    for (const fault of ["version", "retained", "wrong-date"]) {
      const h=pendingDetailHarness(kind);
      const previous=Array.from({length:300},(_,i)=>({symbol:String(i)}));
      h.context[`${prefix}Rows`]=previous;
      h.context[`${prefix}SelectionKey`]=h.context.selection;
      h.context.fetchWithTimeout=async url=>{
        const params=new URLSearchParams(url.split("?")[1]);
        const offset=Number(params.get("offset")), limit=Number(params.get("limit"));
        return {...h.page, rows:Array.from({length:limit},()=>({symbol:"new"})), returned:limit, offset,
          total:500, has_more:true, order_total:500,
          end_date:offset && fault==="wrong-date" ? "2026-11-01" : h.page.end_date,
          detail_read_revision:(offset && fault==="version" ? "b" : "a").repeat(64),
          headers:{get:()=>offset && fault==="retained" ? "retained" : null}};
      };
      await h.load({force:true});
      assert.equal(h.context[`${prefix}Rows`],previous);
      assert.match(h.context[`${prefix}LoadError`],/暫時無法更新/);
    }
  });
}

for (const kind of ["signals", "positions", "events"]) {
  test(`${kind}: detail reads use the scoped budget without relaxing the latest-signal deadline`, async () => {
    const day = pendingDetailHarness(kind);
    const dayRead = day.load();
    assert.equal(day.requests[0].options.timeoutMs, kind === "events" ? 90000 : 15000);
    day.release(); await dayRead;
    const year = pendingDetailHarness(kind);
    year.context.selectedDetailStartDate = () => "2026-01-01";
    year.context.selectedDetailEndDate = () => "2026-11-10";
    Object.assign(year.page,{start_date:"2026-01-01",end_date:"2026-11-10"});
    const yearRead = year.load();
    assert.equal(year.requests[0].options.timeoutMs, 90000);
    assert.equal(year.requests[0].options.signal.aborted, false);
    year.release(); await yearRead;
  });
}

test("proxy HTML diagnostics do not masquerade as a corrupt financial DTO", async () => {
  const h = pendingDetailHarness("events");
  h.context.fetchWithTimeout = async () => ({ok:false, status:504});
  h.context.Dashboard.readJsonResponse = async () => assert.fail("must not decode proxy error as a page");
  await h.load();
  assert.match(h.context.eventLoadError, /HTTP 504/);
});

for (const [kind, prefix] of [["signals", "signal"], ["positions", "position"], ["events", "event"]]) {
  test(`${kind}: new revisions coalesce without aborting a valid in-flight selection`, async () => {
    const h = pendingDetailHarness(kind);
    const first = h.load();
    h.context.snapshot.service_sync.content_revision = 2;
    await h.load();
    assert.equal(h.requests.length, 1);
    assert.equal(h.requests[0].options.signal.aborted, false);
    h.release();
    await first;
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(h.requests.length, 2, "one catch-up request follows successful older data");
    assert.equal(h.context[`${prefix}Rows`].length, 1);
    const revision = prefix === "event" ? "eventRecordRevision" : `${prefix}DataRevision`;
    assert.equal(h.context[revision], h.context.detailDataRevision(kind));
    assert.equal(h.context[`${prefix}LoadError`], "");
  });
  for (const change of ["selection", "owner"]) {
    test(`${kind}: ${change} changes still cancel and fence stale responses`, async () => {
      const h = pendingDetailHarness(kind);
      const first = h.load();
      if (change === "selection") h.context.selection = "scope-b";
      else h.context.snapshot.service_sync.engine_generation = "owner-b";
      await h.load();
      assert.equal(h.requests.length, 2);
      assert.equal(h.requests[0].options.signal.aborted, true);
      const rows = h.context[`${prefix}Rows`];
      h.release();
      await first;
      assert.equal(h.context[`${prefix}Rows`], rows);
      assert.equal(h.context[`${prefix}LoadError`], "");
    });
  }
}

test("minute history finishes a same-selection read before fetching the latest revision", async () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const calls = [], applied = [];
  let release;
  const context = vm.createContext({
    document: {hidden: false}, snapshot: {service_sync: {engine_generation: "owner-a"}},
    historyRevision: "history-a", chartHistory: null, chartHistoryKey: "", chartHistoryCache: new Map(),
    historyInFlight: false, historyRequestKeyInFlight: "", historyRequestScopeInFlight: "",
    historyRequestSequence: 0, historyAbortController: null, historyLoadError: "",
    availableDetailDates: ["2026-11-02"], HISTORY_CLIENT_CACHE_MAX_ENTRIES: 3,
    selectedDetailStartDate: () => "2026-11-02", selectedDetailEndDate: () => "2026-11-02",
    detailRangeKey: () => "range", chartRequestKey: () => context.historyRevision,
    chartHistoryMatchesSelection: () => true, AbortController, URLSearchParams,
    fetchMinuteHistory: async (url, options) => {
      calls.push({url, options});
      const response = {ok: true, headers: {get: () => null}};
      if (calls.length === 1) return new Promise(resolve => { release = () => resolve(response); });
      return response;
    },
    Dashboard: {readJsonResponse: async () => ({history: []}), cancelResponse() {}},
    decodeChartHistory: value => value, validateMinuteHistory() {}, renderChart() {}, scheduleDetailRecovery() {},
    resetDetailRecovery() {},
    applyChartHistory(payload, key) { context.chartHistory = payload; context.chartHistoryKey = key; applied.push(key); },
  });
  vm.runInContext(app.slice(app.indexOf("function chartReadScopeKey("), app.indexOf("function chartWindowLabel(")), context);
  vm.runInContext(app.slice(app.indexOf("async function loadChartHistory("), app.indexOf("function renderPriceSources(")), context);
  const pending = context.loadChartHistory({preferCache: true});
  context.historyRevision = "history-b";
  await context.loadChartHistory({preferCache: true});
  assert.equal(calls.length, 1);
  assert.equal(calls[0].options.signal.aborted, false);
  release();
  await pending;
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(calls.length, 2);
  assert.deepEqual(applied, ["history-a", "history-b"]);
  assert.equal(context.chartHistoryKey, "history-b");
  assert.equal(context.historyLoadError, "");
});

test("historical calendar accepts the exact selected view despite an older operational clock", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const context = vm.createContext({});
  const guard = app.slice(app.indexOf("    const sync = nextSnapshot.service_sync || {};"),
    app.indexOf("    if (!Array.isArray(nextSnapshot.modes))"));
  vm.runInContext(app.slice(app.indexOf("function matchesStatusContent("), app.indexOf("async function refresh("))
    + `function admit(snapshot, nextSnapshot, date, pushedSnapshot) {
      const appliedStatusRevision = snapshot.service_sync;
      const latestServiceNotice = appliedStatusRevision;
      const scheduleStatusRecovery = () => {};
      ${guard}
      return nextSnapshot;
    }`, context);
  const latest = {session_date:"2026-11-30", service_sync:{engine_generation:"a", revision_token:"verified",
    content_revision:5, state_revision:21}};
  const historical = {session_date:"2026-11-27", service_sync:{...latest.service_sync, state_revision:19}};
  assert.equal(context.admit(latest, historical, historical.session_date, false), historical);
  assert.equal(context.admit(historical, latest, "", false), latest);
  assert.equal(context.admit(latest, {...historical, session_date:latest.session_date}, "", false), latest);
  assert.equal(context.admit(latest, historical, historical.session_date, true), undefined);
  assert.equal(context.admit(latest, historical, "2026-11-26", false), undefined);
  for (const change of [{content_revision:4}, {revision_token:"not-verified"}, {engine_generation:"b"}]) {
    assert.equal(context.admit(latest, {...historical, service_sync:{...historical.service_sync,...change}},
      historical.session_date, false), undefined);
  }
});

test("selected date edits coalesce before dispatch, without waiting for unrelated status", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const start = {value:"2026-11-27"}, end = {value:"2026-11-27"}, calls = [];
  let debounce, delay;
  const pending = new Map();
  const context = vm.createContext({
    snapshot:{}, document:{hidden:false}, eventViewActivated:true, DATE_FILTER_DEBOUNCE_MS:180,
    $: id => id === "detail-start-date" ? start : end,
    window:{clearTimeout(key){pending.delete(key);},setTimeout(fn,ms){
      debounce=fn; delay=ms; pending.set(fn,ms); return fn;
    }},
    sessionRolloverTimer:null,dateFilterTimer:null,signalAbortController:null,eventAbortController:null,
    positionAbortController:null,historyAbortController:null,
    clearDateScopedViews(){context.window.clearTimeout(context.dateFilterTimer); context.dateFilterTimer=null;},
    ...Object.fromEntries(["syncFilters","beginSilentTableUpdate","renderPositions",
      "renderSignals","renderChart"].map(name=>[name,()=>{}])),
    refresh: () => {calls.push("status"); return new Promise(()=>{});},
    loadSignals:()=>calls.push("signals"),loadPositions:()=>calls.push("positions"),
    loadEvents:()=>calls.push("events"),loadChartHistory:()=>calls.push("history"),
  });
  vm.runInContext(app.slice(app.indexOf("function detailDateChanged("),
    app.indexOf('$("detail-start-date").addEventListener("change", detailDateChanged)')),context);
  end.value="2026-12-11";
  context.detailDateChanged({target:start});
  assert.ok(delay>211,"intermediate wide query fired before the observed second edit");
  end.value=start.value;
  context.detailDateChanged({target:end});
  assert.deepEqual([...pending.values()],[0]);
  assert.deepEqual(calls,[]);
  debounce();
  assert.deepEqual(calls,["status","signals","positions","events","history"]);
});

test("strategy curve coverage uses the expected roster rather than the response series", () => {
  const context = vm.createContext({});
  vm.runInContext(readFileSync(new URL("../services/tw_day_trade_dashboard/chart-renderer.js", import.meta.url), "utf8"), context);
  const day = "2026-11-20";
  const history = {start_date:day,end_date:day,minute_series:[
    {series_id:"only",series_type:"strategy",minute_indexes:[0,1],quality_flags:[8,2]},
    {series_id:"bench",series_type:"benchmark",minute_indexes:[0,1,2],quality_flags:[0,0,0]},
  ]};
  const roster = ["only", "absent"];
  assert.deepEqual(structuredClone(context.StockAgentTwChart.selectedStrategyCoverage(history, roster, {expectedSessionDay:true})), [
    {market:"only", count:2, regular:2, cashOnly:1, expected:270},
    {market:"absent", count:0, regular:0, cashOnly:0, expected:270},
  ]);
  assert.equal(context.StockAgentTwChart.selectedStrategyCoverage(history, ["absent"])[0].expected, null);
});

test("a missing current strategy may render an explicitly separate reference, never replace the selected read", async () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const today = "2026-11-20", yesterday = "2026-11-19";
  const available = {start_date:yesterday,end_date:yesterday,minute_series:[{series_id:"mode",series_type:"strategy",minute_indexes:[0]}]};
  const requests = [], values = [];
  const context = vm.createContext({
    chartReference:null, snapshot:{session_date:today,modes:[{market:"mode"}],service_sync:{engine_generation:"owner"}},
    IS_OVERNIGHT:false, selectedDetailStartDate:() => today, selectedDetailEndDate:() => today, selectedMode:() => "mode",
    historyLoadError:"", availableDetailDates:[today,yesterday], URLSearchParams, PRICE_REFRESH_MS:60000,
    fetchWithTimeout:async url => {requests.push(url); return {};}, Dashboard:{readJsonResponse:async () => available},
    validateMinuteHistory(payload, opts) { assert.equal(opts.startDate, yesterday); assert.equal(payload.end_date, yesterday); },
    decodeChartHistory:x => x, renderChart:() => values.push("draw"),
  });
  vm.runInContext(app.slice(app.indexOf("function lastSessionReference("), app.indexOf("function renderChart(")), context);
  const actual = {start_date:today,end_date:today,minute_series:[]};
  assert.equal(context.lastSessionReference(context.snapshot, actual), null);
  assert.equal(context.lastSessionReference(context.snapshot, actual), null);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(requests.length,1);
  assert.match(requests[0], /start_date=2026-11-19&end_date=2026-11-19/);
  assert.equal(context.lastSessionReference(context.snapshot, actual).payload, available);
  assert.equal(actual.start_date,today);
  assert.equal(context.lastSessionReference(context.snapshot, {...actual, minute_series:available.minute_series}), null);
  assert.deepEqual(values,["draw"]);
});

test("verified history refreshes signals when selected-period accounting arrives later", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const calls = [];
  const context = vm.createContext({snapshot: {modes: []}, chartHistory: null,
    chartHistoryKey: "", historyLoadError: "old failure", resetDetailRecovery() {}, IS_OVERNIGHT: false,
    ...Object.fromEntries(["renderOverview", "renderModeRangeMetrics", "renderBenchmarks", "renderChart", "renderSignals"]
      .map(name => [name, () => calls.push(name)]))});
  vm.runInContext(app.slice(app.indexOf("function applyChartHistory("), app.indexOf("async function loadChartHistory(")), context);
  const payload = {range_summary: [{series_id: "unit-mgda-2m", end_equity_twd: 2000000}]};
  context.applyChartHistory(payload, "verified-year-revision");
  assert.equal(context.chartHistory, payload);
  assert.equal(context.chartHistoryKey, "verified-year-revision");
  assert.equal(context.historyLoadError, "");
  assert.deepEqual(calls, ["renderOverview", "renderModeRangeMetrics", "renderBenchmarks", "renderChart", "renderSignals"]);
});

test("minute pulses only fetch the selected current session and cannot label a stale curve as new", async () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const old = "a".repeat(16), next = "b".repeat(16), day = "2026-11-20", applied = [], requests = [];
  const owner = "d".repeat(32);
  const notice = {session_date: day, valuation_revision: "1".repeat(64), history_revision: next,
    valuation_engine_generation: owner, valuation_state_revision: 11};
  let start = day, reply = old, retry = null;
  const context = vm.createContext({
    IS_OVERNIGHT:false, document:{hidden:false}, snapshot:{service_sync:{engine_generation:owner,state_revision:10,history_revision:old}},
    window:{StockAgentTwExecutionUpdates:{getSnapshot:()=>notice}}, availableDetailDates:[day],
    chartHistory:{history:[],start_date:day,end_date:day}, chartHistoryKey:"", chartHistoryCache:new Map(),
    HISTORY_CLIENT_CACHE_MAX_ENTRIES:3, historyInFlight:false, historyRequestKeyInFlight:"", historyRequestScopeInFlight:"",
    historyRequestSequence:0, historyAbortController:null, historyLoadError:"",
    selectedDetailStartDate:()=>start, selectedDetailEndDate:()=>day, detailRangeKey:()=>`${start}|${day}`,
    AbortController, URLSearchParams, fetchMinuteHistory:async url=>{requests.push(url);return {ok:true,headers:{get:()=>null}};},
    Dashboard:{readJsonResponse:async ()=>({history:[],start_date:day,end_date:day,history_revision:reply})},
    decodeChartHistory:v=>v, validateMinuteHistory() {}, renderChart(){}, scheduleDetailRecovery(_name,_scope,fn){retry=fn;},
    resetDetailRecovery() {},
    applyChartHistory(payload,key){context.chartHistory=payload;context.chartHistoryKey=key;applied.push(key);},
  });
  vm.runInContext(app.slice(app.indexOf("function chartReadScopeKey("), app.indexOf("function compareByAbsoluteWeight(")),context);
  vm.runInContext(app.slice(app.indexOf("async function loadChartHistory("), app.indexOf("function renderPriceSources(")),context);
  assert.ok(context.currentMinuteNotice());
  context.chartHistoryKey=context.chartRequestKey(old);
  await context.loadChartHistory({preferCache:true});
  assert.equal(context.chartHistoryKey,context.chartRequestKey(old));
  assert.deepEqual(applied,[]);
  assert.match(requests[0],/start_date=2026-11-20&end_date=2026-11-20/);
  assert.ok(retry);
  reply=next;
  await retry();
  assert.deepEqual(applied,[context.chartRequestKey(next)]);
  await context.loadChartHistory({preferCache:true});
  assert.equal(requests.length,2);
  start="2026-11-19";
  assert.equal(context.currentMinuteNotice(),null);
  start=day;context.snapshot.service_sync.engine_generation="previous-owner";
  assert.equal(context.currentMinuteNotice(),null);
});

test("counterfactual prefix clocks are not presented as original historical signals", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const context = vm.createContext({});
  vm.runInContext(app.slice(app.indexOf("const shortTime ="), app.indexOf("const signalReasonLabel ="))
    + ";globalThis.timing = replayTimingText;", context);
  const at = "2026-01-02T09:01:00+08:00";
  const replay = {signal_id: "tw_day_trade_100m-counterfactual-official-open-2026-01-02",
    signal_at: at, source_signal_at: at, open_reconstructed_at: at};
  assert.match(context.timing(replay), /目前模型反事實回放（非當時訊號）/);
  assert.doesNotMatch(context.timing(replay), /原始訊號/);
  assert.match(context.timing({...replay, signal_id: undefined,
    replay_signal_origin: "current_model_counterfactual"}), /目前模型反事實回放（非當時訊號）/);
  assert.doesNotMatch(context.timing({...replay, signal_id: "retained"}), /原始訊號/);
  assert.match(context.timing({...replay, signal_id: "retained", source_signal_at: "2026-01-02T09:00:12+08:00"}),
    /原始訊號 01-02 09:00:12/);
  const delayed = {signal_id: "retained", counterfactual_open_replay: true,
    open_reconstructed_at: at, entry_at: "2026-01-02T09:03:00+08:00",
    source_signal_at: "2026-01-02T11:01:51+08:00"};
  const delayedLabel = context.timing(delayed);
  assert.match(delayedLabel, /^01-02 09:03:00 · 首個符合價量限制的分鐘模擬進場/);
  assert.match(delayedLabel, /開盤目標 01-02 09:01:00 重建/);
  assert.match(delayedLabel, /原始訊號 01-02 11:01:51/);
  assert.doesNotMatch(delayedLabel, /^01-02 09:01:00/);
  assert.match(context.timing({...delayed, entry_at: "2026-01-02T09:01:00.000000+08:00"}),
    /^01-02 09:01:00 · 開盤價重建/);
});

test("minute chart axis labels scale to phone width without removing source points", () => {
  const renderer = readFileSync(new URL("../services/tw_day_trade_dashboard/chart-renderer.js", import.meta.url), "utf8");
  const context = vm.createContext({});
  vm.runInContext(renderer.slice(renderer.indexOf("  function taipeiDayNumber("),
    renderer.indexOf("  function formatMinute(")), context);
  const first = Date.UTC(2026, 1, 25, 1, 1) / 60000;
  const minutes = Array.from({length: 156 * 270}, (_, index) => (
    first + Math.floor(index / 270) * 1440 + index % 270
  ));
  const phone = context.tickPlan(minutes, 3);
  const desktop = context.tickPlan(minutes, 10);
  assert.equal(phone.positions.length, 3);
  assert.equal(desktop.positions.length, 10);
  assert.equal(phone.positions[0], 0);
  assert.equal(phone.positions.at(-1), 155 * 270);
  assert.equal(minutes.length, 42120);
  const oneSession = context.tickPlan(minutes.slice(0, 270), 3);
  assert.equal(oneSession.positions.length, 3);
  assert.equal(oneSession.positions.at(-1), 269);
});

function components(options = {}) {
  const context = vm.createContext({});
  for (const file of ["presentation.js", "detail-components.js"]) {
    vm.runInContext(readFileSync(new URL(`../services/tw_day_trade_dashboard/${file}`, import.meta.url), "utf8"), context);
  }
  const presentation = context.StockAgentTwPresentation;
  const modes = [{market: "old_account_id", label: "LayerNorm v12 當沖"}];
  const escapeHtml = (value) => String(value ?? "—").replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll('"', "&quot;");
  const nodes = new Map();
  const byId = (id) => {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: "", attrs: {}, classes: {},
      setAttribute(k, v) { this.attrs[k] = v; },
      classList: {toggle(k, v) { nodes.get(id).classes[k] = v; }},
    });
    return nodes.get(id);
  };
  const format = Object.fromEntries(["number", "pct", "money", "sourceNumber", "summaryMoney", "displayPct", "shortTime", "replayTimingText", "signalTimingText"].map((key) => [key, () => "0"]));
  format.badge = (text) => `<span>${escapeHtml(text)}</span>`;
  format.pnlClass = () => "positive";
  format.signalReasonLabel = presentation.signalReasonLabel;
  Object.assign(format, options.formatOverrides || {});
  const view = context.StockAgentTwDetailComponents.create({
    Dashboard: {byId, escapeHtml, setTrustedHtml: (id, html) => { byId(id).html = html; }},
    strategyLabel: (row) => presentation.strategyLabel(row, modes),
    signalRowKey: (row) => `stable-key-${row.symbol}`,
    resolvedPositionPnl: (row) => ({signedShares: row.signed_shares ?? 1000, realized: 0, unrealized: 100, total: 100}),
    format,
    product: options.product || "tw_day_trade",
  });
  return {view, presentation, modes, byId};
}

test("fallback targets never claim a fill and respect date, mode, symbol and status", () => {
  const {view} = components();
  const key = "a".repeat(32);
  const data = {session_date: "2026-10-29", modes: [
    {market: "m", label: "模型", revision_index: 2, signal_ready_at: "2026-10-29T09:00:04+08:00"},
    {market: "n", label: "另一模式", stale: true, revision_index: 1}], rows: [
    {market: "m", symbol: "2330", name: "台積電", target_weight: 0.1, side: "long", public_signal_key: key},
    {market: "n", symbol: "2317", name: "鴻海", target_weight: -0.2, side: "short", public_signal_key: key}]};
  const selection = {start: "2026-10-29", end: "2026-10-29", mode: "all", symbol: "", status: "all"};
  assert.equal(view.publishedSignalFallback(data, {...selection, end: "2026-10-28"}), null);
  assert.equal(view.publishedSignalFallback(data, {...selection, mode: "m"}).rows.length, 1);
  assert.equal(view.publishedSignalFallback(data, {...selection, symbol: "鴻海"}).rows.length, 1);
  const filtered = view.publishedSignalFallback(data, {...selection, status: "closed"});
  assert.equal(filtered.rows.length, 0);
  assert.match(filtered.note, /無法套用/);
  const fallback = view.publishedSignalFallback(data, selection);
  assert.match(fallback.note, /非完整交易紀錄/);
  const html = view.publishedSignalFallbackRow(fallback.rows[0]);
  assert.match(html, /模擬委託及成交待核對/);
  assert.doesNotMatch(html, /0 股|已成交|不可當沖/);
  assert.match(view.publishedSignalFallbackRow(fallback.rows[1]), /上一版/);
});

test("newer published identity is not falsely paired with an older committed signal", () => {
  const {view} = components();
  const key = "a".repeat(32), old = "b".repeat(32);
  const data = {session_date: "2026-10-29", modes: [{market: "m", status: "published", stale: false,
    public_signal_key: key, signal_ready_at: "2026-10-29T09:00:06+08:00"}], rows: []};
  const selection = {start: "2026-10-29", end: "2026-10-29", mode: "all", symbol: "", status: "all"};
  const row = {session_date: "2026-10-29", market: "m", symbol: "2330", public_signal_key: old,
    signal_at: "2026-10-29T09:00:05+08:00"};
  assert.equal(view.publishedSignalAhead(data, selection, [row]), true);
  assert.equal(view.publishedSignalFallback(data, selection, {ledgerReady: true}), null,
    "a newer model preview cannot hide successful committed ledger details");
  assert.ok(view.publishedSignalFallback(data, selection, {ledgerReady: false}),
    "keep the independent target fallback while the ledger is unavailable");
  assert.equal(view.publishedSignalAhead(data, selection, [{...row, public_signal_key: key}]), false);
  assert.equal(view.publishedSignalAhead(data, selection, [{...row, signal_at: "2026-10-29T09:00:07+08:00"}]), false);
  assert.equal(view.publishedSignalAhead(data, selection, [{...row, signal_at: null}]), false);
  assert.equal(view.publishedSignalAhead({...data, modes: [{...data.modes[0], stale: true}]}, selection, [row]), false);
  assert.equal(view.publishedSignalAhead(data, {...selection, status: "closed"}, [row]), false);
  assert.equal(view.publishedSignalAhead(data, {...selection, end: "2026-10-28"}, [row]), false);
});

test("fallback positions are scoped to a committed open snapshot, never closed history", () => {
  const {view} = components();
  const data = {as_of: "2026-10-29T02:01:00Z", state_revision: 7, modes: [{market: "m", label: "模型"}],
    rows: [{market: "m", symbol: "2330", name: "台積電", session_date: "2026-10-29", signed_shares: 1000, target_weight: 0.1},
      {market: "m", symbol: "2317", session_date: "2026-10-28", signed_shares: -1000, target_weight: -0.3}]};
  const selection = {start: "2026-10-29", end: "2026-10-29", mode: "all", symbol: "", status: "all"};
  const current = view.livePositionFallback(data, selection);
  assert.equal(current.rows.length, 1);
  assert.equal(current.rows[0].symbol, "2330");
  assert.equal(current.rows[0].label, "模型");
  assert.match(current.note, /不含完整生命週期/);
  assert.equal(view.livePositionFallback(data, {...selection, end: "2026-10-28"}), null);
  assert.equal(view.livePositionFallback(data, {...selection, status: "open"}).rows.length, 1);
  const closed = view.livePositionFallback(data, {...selection, status: "closed"});
  assert.equal(closed.rows.length, 0);
  assert.match(closed.note, /無法查詢已平倉/);
});

test("entry bracket rejections are explicit and never called a fill", () => {
  const {presentation} = components();
  const limitLabel = presentation.signalReasonLabel("price_limit_unavailable");
  assert.match(limitLabel, /未提供或不適用/);
  assert.match(limitLabel, /不進場/);
  assert.doesNotMatch(limitLabel, /已成交|已補齊/);
  for (const [reason, boundary] of [
    ["entry_price_at_or_beyond_take_profit", "TP"],
    ["entry_price_at_or_beyond_stop_loss", "SL"],
  ]) {
    const label = presentation.signalReasonLabel(reason);
    assert.match(label, new RegExp(boundary));
    assert.match(label, /不進場/);
    assert.doesNotMatch(label, /已成交|已補齊/);
  }
});

test("shared day-trade and overnight signal requests hide zero targets on the server before pagination", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const signalLoader = app.slice(app.indexOf("function signalPageParams("), app.indexOf("async function loadPositions("));
  const positionLoader = app.slice(app.indexOf("async function loadPositions("), app.indexOf("async function loadEvents("));
  assert.match(signalLoader, /hide_zero_targets: "1"/);
  assert.doesNotMatch(positionLoader, /hide_zero_targets/);
  assert.match(app, /product: IS_OVERNIGHT \? "tw_overnight" : "tw_day_trade"/);
  const html = readFileSync(new URL("../services/tw_day_trade_dashboard/index.html", import.meta.url), "utf8");
  assert.match(html, /隱藏目標為 0 的訊號/);
  assert.match(html, /非零目標但 0 股未成交的股票仍保留/);
  assert.match(app, /隱藏目標為 0 的訊號，非零目標但 0 股未成交的股票仍保留/);
  assert.doesNotMatch(app, /保留所有模型目標/);
});

test("owner prices are labelled private observations without claiming public-feed permission", () => {
  const {view} = components();
  const data = {price_display_policy: {private_view: true, message: "本人私人檢視"}};
  const row = {symbol: "2330", last_mark_price: 123.456789,
    public_price_display: {withheld_fields: [], visible_fields: {
      last_mark_price: {source: "本人私人檢視", publication_basis: "owner_private_view"},
    }}};
  assert.equal(view.priceNoticeText(data), "本人私人檢視");
  const html = view.priceSources({data, positions: [row]}).sourcesHtml;
  assert.match(html, /本人私人檢視/);
  assert.doesNotMatch(html, /已驗證可公開行情/);
});

test("withheld public quotes remain pending without inventing zero notional or unfilled trades", () => {
  const {view} = components({formatOverrides: {money: (value) => value == null ? "—" : `NT$ ${value}`}});
  const hidden = {withheld_fields: ["entry_price", "execution_price", "sizing_open_price", "last_mark_price", "bid", "ask"]};
  const html = view.signalRow({symbol: "2330", target_weight: 0.1, requested_shares: 1000, filled_shares: 1000,
    execution_price: null, sizing_open_price: null, public_price_display: hidden,
    position: {filled_shares: 1000, signed_shares: 1000, entry_price: null, last_mark_price: null,
      public_price_display: hidden}}, {});
  assert.match(html, /等待可公開來源/);
  assert.match(html, /名目 —/);
  assert.doesNotMatch(html, /名目 NT\$ 0|未成交不納入|0 股紙上成交/);
  assert.doesNotMatch(html, /class="negative">開盤計價/);
});

test("progressive targets show actual inventory without attributing old fills to the new decision", () => {
  const {view} = components({formatOverrides: {number: (value) => String(value ?? 0)}});
  const row = {symbol: "2330", target_weight: .2, requested_shares: 0, filled_shares: 0,
    reduction_filled_shares: 2000, current_target_inventory: {
      signed_shares: 2000, target_signed_shares: 2000, signal_revision: 3, cohort_count: 1}};
  const html = view.signalRow(row);
  assert.match(html, /版本 3 · 庫存 2000 股／目標 2000 股/);
  assert.match(html, /本版增倉成交 0 股 · 減倉成交 2000 股/);
  assert.match(html, /本版無增倉成交；既有成交與費用另行保留/);
  assert.doesNotMatch(html, /未成交不納入|0 股紙上成交/);
  assert.match(view.signalRow({...row, target_weight: 0}), /零目標・減倉至零/);
  assert.match(view.signalRow({...row, current_target_inventory: {
    ...row.current_target_inventory, target_signed_shares: null}}), /目標 待取價/);
});

test("progressive completion follows inventory deltas rather than addition-only fill counts", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const start = app.indexOf("  const revisionHtml =");
  const source = app.slice(start, app.indexOf('  setHtml("signal-direction-summary"', start));
  const row = {market: "unit", day_trade_signal_update_policy: "progressive_open_reference_rebalance_v1",
    opening_signal_revision: {index: 2}, inventory_rebalance: {
      contract_valid: true, target_complete: false, remaining_delta_shares: 2000, unresolved_symbol_count: 1}};
  const context = vm.createContext({snapshot: {modes: [row]}, publishedAhead: false, esc: String, strategyLabel: String,
    number: String, shortTime: String});
  vm.runInContext(`function render() { ${source}\n return revisionHtml; }`, context);
  assert.match(context.render(), /庫存仍差 2000 股 · 1 檔待取價/);
  row.inventory_rebalance.target_complete = "not-a-boolean";
  assert.doesNotMatch(context.render(), /實際庫存已達本版完整目標/);
  row.inventory_rebalance.target_complete = true;
  assert.match(context.render(), /實際庫存已達本版完整目標/);
});

test("price withholding does not turn a closed day-trade or overnight position into an open position", () => {
  for (const product of ["tw_day_trade", "tw_overnight"]) {
    const {view} = components({product});
    const html = view.positionRow({symbol: "2330", status: "closed", filled_shares: 1000,
      entry_price: null, exit_price: null, last_exit_price: null,
      public_price_display: {withheld_fields: ["entry_price", "exit_price", "last_exit_price"]}});
    assert.match(html, /已平倉・等待可公開來源/);
    assert.doesNotMatch(html, /持倉中|等待實際開盤/);
  }
});

test("a delayed closing replay is labeled as simulated and retains its 13:33 clock", () => {
  const {view} = components({product: "tw_day_trade", formatOverrides: {shortTime: value => value || "—"}});
  const html = view.positionRow({symbol: "6516", status: "closed", signed_shares: 0, filled_shares: 1000,
    exit_reason: "13_33_delayed_close_paper_settlement", exit_at: "2026-11-04T13:33:00+08:00"});
  assert.match(html, /13:33 延後收盤紙上結算（非券商成交）/);
  assert.match(html, /2026-11-04T13:33:00\+08:00/);
  assert.doesNotMatch(html, /持倉中/);
});

test("source-recovered model targets never pretend missing execution fields were recorded zero", () => {
  const {view} = components();
  const html = view.signalRow({symbol: "1802", target_weight: -.2, requested_shares: null,
    filled_shares: 0, status: "recovered_unexecuted", reason: "original_published_targets_recovered_unexecuted"});
  assert.match(html, /原始模型輸出已找回；未重播委託或成交/);
  assert.match(html, /原始委託數量未記錄，不視為零目標/);
  assert.match(html, /原始資格欄位未記錄/);
  assert.match(html, /未執行/);
  assert.doesNotMatch(html, /不可當沖|模型目標 0|L1 0|因果報價紙上模擬/);
  const oldPosition = {filled_shares: 1000, signed_shares: 0, exit_price: 3955,
    exit_simulation_replay: true, exit_replay_contract: "post_interruption_retained_inventory_minute_replay_v1"};
  const unexecuted = {symbol: "1802", target_weight: -.2, filled_shares: 0,
    reason: "original_published_targets_recovered_unexecuted", position: oldPosition};
  for (const input of [unexecuted, {...unexecuted, position: undefined}]) {
    const guarded = view.signalRow(input, {position: oldPosition});
    assert.doesNotMatch(guarded, /已平倉價|出場修復回放|估值新鮮/);
    assert.match(guarded, /不計盈虧/);
  }
});

test("public and private position fallback requires exact signal identity, never blank IDs or arbitrary cohorts", () => {
  const {presentation: p} = components();
  const base = {market: "m", session_date: "2026-11-11", symbol: "2454"};
  const old = {...base, public_signal_key: "published-old"};
  const newer = {...base, public_signal_key: "published-new"};
  const index = p.uniqueSignalPositionMap([old]);
  assert.equal(index.get(p.signalPositionKey(old)), old);
  assert.equal(index.get(p.signalPositionKey(newer)), undefined);
  assert.equal(p.signalPositionKey(base), "");
  assert.equal(p.uniqueSignalPositionMap([base]).size, 0);
  assert.equal(p.uniqueSignalPositionMap([old, {...old}]).get(p.signalPositionKey(old)), null);
  const privateRow = {...base, signal_id: "private-id"};
  assert.equal(p.uniqueSignalPositionMap([privateRow]).get(p.signalPositionKey(privateRow)), privateRow);
  assert.notEqual(p.signalPositionKey(old), p.signalPositionKey({...old, session_date: "2026-11-10"}));
});

test("recovered exits show their real recording clock without relabeling original entries", () => {
  const {view} = components({formatOverrides: {shortTime: value => value || "—"}});
  const position = {symbol: "2330", status: "closed", filled_shares: 1000,
    simulation_replay: false, entry_at: "2026-11-11T09:00:11+08:00",
    exit_at: "2026-11-11T13:21:00+08:00", exit_simulation_replay: true,
    exit_replay_contract: "post_interruption_retained_inventory_minute_replay_v1",
    exit_reconstructed_at: "2026-11-11T15:20:01.123456Z"};
  for (const html of [view.positionRow(position), view.signalRow({symbol: "2330", position})]) {
    assert.match(html, /出場修復回放（非券商成交）/);
    assert.match(html, /修復記錄 11-11 23:20:01（臺北） · 原始進場保留/);
  }
  assert.match(view.positionRow(position), /2026-11-11T09:00:11\+08:00/);
  assert.match(view.positionRow(position), /2026-11-11T13:21:00\+08:00/);
  assert.doesNotMatch(view.positionRow({...position, exit_simulation_replay: false}), /出場修復回放/);
  assert.doesNotMatch(view.positionRow({...position, exit_replay_contract: "unknown"}), /出場修復回放/);
  assert.doesNotMatch(view.positionRow({...position, exit_reconstructed_at: '<img onerror="x">'}), /<img/);
  const event = view.eventRow({simulation_replay: true, fill_at: position.exit_at,
    recorded_at: position.exit_reconstructed_at});
  assert.match(event, /模擬回放（非券商成交） · 記錄 11-11 23:20:01/);
  assert.match(event, /2026-11-11T13:21:00\+08:00/);
});

test("nontrade book settlement is never displayed as a closing fill", () => {
  const {view} = components({formatOverrides: {shortTime: value => value || "—"}});
  const row = {symbol: "5906", status: "nontrade_book_settled", filled_shares: 1000,
    nontrade_settlement_contract: "last_observed_trade_nonexecution_book_settlement_v1",
    nontrade_settlement_shares: 1000, nontrade_reference_before_entry: true,
    nontrade_reference_observed_at: "2026-11-04T09:40:46+08:00"};
  const html = view.positionRow(row);
  assert.match(html, /假設帳面結算（非成交）/);
  assert.match(html, /參考成交早於回放進場時間/);
  assert.match(html, /2026-11-04T09:40:46\+08:00/);
  assert.doesNotMatch(html, /清算（已平倉）|>已實現 0/);
  const signal = view.signalRow({symbol: "5906", filled_shares: 1000, position: row});
  assert.match(signal, /假設帳面結算（非成交）/);
  assert.match(signal, /非成交帳面估算/);
  assert.doesNotMatch(signal, /已平倉價/);
  const event = view.eventRow({purpose: "nontrade_last_observed_accounting_settlement", quantity: 1000});
  assert.match(event, /假設帳面結算/);
  assert.match(event, /非成交/);
  assert.doesNotMatch(event, /nontrade_last_observed/);
});

test("unlimited paper close is a book event, never a broker confirmation", () => {
  const {view} = components();
  const row = {symbol: "2330", status: "closed", filled_shares: 1000, signed_shares: 0, exit_price: 995,
    closing_auction_order_status: "paper_settled_not_exchange_fill",
    exit_reason: "13_30_unlimited_close_paper_settlement"};
  const wording = /紙上收盤結算（非券商成交）/;
  const position = view.positionRow(row);
  assert.match(position, wording);
  assert.match(position, /收盤帳面價/);
  assert.doesNotMatch(position, /paper_settled|13_30_unlimited/);
  const signal = view.signalRow({symbol: "2330", filled_shares: 1000, position: row});
  assert.match(signal, wording);
  assert.doesNotMatch(signal, /已平倉價/);
  const event = view.eventRow({purpose: row.exit_reason, order_type: "PAPER_CLOSE_SETTLEMENT",
    event_kind: "fill", price: row.exit_price, quantity: 1000});
  assert.match(event, wording);
  assert.match(event, /帳務事件/);
  assert.doesNotMatch(event, /\bfill\b|PAPER_CLOSE_SETTLEMENT/);
  assert.match(view.eventRow({purpose: "13_33_delayed_close_paper_settlement"}),
    /13:33 延後收盤紙上結算（非券商成交）/);
  assert.doesNotMatch(view.eventRow({purpose: "13_30_closing_auction_fill"}), wording);
});

test("broker-first details separate confirmed simulated, paper, pending and missing shares", () => {
  const {view} = components({formatOverrides: {number: (value) => String(value)}});
  const row = {symbol: "2330", signed_shares: 0, broker_first_execution: {
    contract: "shioaji_stock_simulation_first_paper_residual_v1", phase: "closing_auction",
    status: "partial_broker_report_by_deadline", broker_confirmed_shares: 1000,
    paper_fallback_shares: 1000, paper_fallback_basis: "official_close",
    unresolved_broker_order_shares: 2000, late_broker_shares: 500, unpriced_shares: 1000,
    order_id: "private-native-id", broker_average_price: "41234.56",
  }};
  for (const html of [view.positionRow(row), view.signalRow({symbol: "2330", position: row})]) {
    assert.match(html, /收盤集合競價 · 時限內只收到部分回報 · 確認 1000 股/);
    assert.match(html, /紙上回補 1000 股 · 官方收盤價（非永豐成交）/);
    assert.match(html, /原單 2000 股待對帳/);
    assert.match(html, /1000 股尚無可核對結果/);
    assert.match(html, /含晚到回報 500 股/);
    assert.doesNotMatch(html, /private-native-id|41234\.56/);
  }
  const overnight = components({product: "tw_overnight"}).view.positionRow(row);
  assert.doesNotMatch(overnight, /永豐|待對帳/);
});

test("public source clocks are escaped in the footer, not repeated beside event prices", () => {
  const {view} = components({formatOverrides: {sourceNumber: (value) => String(value ?? "—")}});
  const row = {price: 112.5, public_price_display: {visible_fields: {
    price: {source: '<img onerror="x">', observed_at: "2026-10-13T09:00:01+08:00"}}}};
  const visible = view.eventRow(row);
  assert.match(visible, /112.5/);
  assert.doesNotMatch(visible, /公開行情|onerror/);
  const footer = view.priceSources({events: [row]}).sourcesHtml;
  assert.match(footer, /&lt;img/);
  assert.match(footer, /10-13 09:00:01/);
  assert.doesNotMatch(footer, /<img/);
  assert.doesNotMatch(visible, /<img/);
  const hidden = view.eventRow({price: 12345.67, public_price_display: {withheld_fields: ["price"]}});
  assert.match(hidden, /等待可公開來源/);
  assert.doesNotMatch(hidden, /12345.67/);
});

test("all detail rows use the active strategy label, not the immutable account ID", () => {
  const {view, modes} = components();
  const row = {market: "old_account_id", symbol: "2330", name: "<script>alert(1)</script>", status: "hold"};
  for (const render of [view.signalRow, view.positionRow, view.eventRow]) {
    const html = render(row);
    assert.match(html, /LayerNorm v12/);
    assert.doesNotMatch(html, /old_account_id|<script>/);
  }
  modes[0].label = "下一版策略";
  assert.match(view.signalRow(row), /下一版策略/);
  assert.doesNotMatch(view.signalRow(row), /LayerNorm/);
});

test("unknown strategy or policy never silently claims another deployment", () => {
  const {presentation} = components();
  assert.equal(presentation.strategyLabel("missing", []), "策略名稱未提供");
  assert.match(presentation.entryPolicy({entry_fill_policy: "new_policy"}), /未辨識成交規則/);
  assert.match(presentation.entryPolicy({entry_fill_policy: "constructor"}), /未辨識成交規則/);
  assert.match(presentation.entryPolicy({entry_fill_policy: "official_open_signal_0900_execute_0901_vwap"}), /09:01/);
});

test("every signal row has an explicit dated futures badge, including unknown", () => {
  const {view, presentation} = components();
  for (const [status, label] of [["listed", "有期貨"], ["not_listed", "無期貨"], ["unknown", "期貨未確認"]]) {
    const html = view.signalRow({symbol: "2330", stock_futures: {status, products: ["CD"], as_of: "2026-09-06T13:00:00Z"}});
    assert.match(html, new RegExp(label));
    assert.match(html, /2026-09-06/);
    assert.match(html, new RegExp(`data-futures-status="${status}"`));
  }
  assert.match(view.signalRow({symbol: "1101"}), /期貨未確認/);
  assert.match(view.futuresBadge({status: "listed", products: ['<img src=x onerror="alert(1)">']}), /&lt;img/);
  assert.equal(presentation.futuresPresentation({status: "constructor"}).status, "unknown");
});

test("missed opening replay is not labelled as a live market-order fill", () => {
  const {view} = components();
  const html = view.signalRow({
    symbol: "2330", market: "old_account_id", side: "long", target_weight: 0.1,
    requested_shares: 17000, filled_shares: 1000,
    counterfactual_0901_price_fill: true,
    entry_fill_policy: "official_open_signal_0900_execute_0901_vwap",
    minute_kbar_capacity_shares: 1000, execution_price: 100,
  });
  assert.match(html, /09:01 首分鐘價反事實模擬/);
  assert.match(html, /容量限制未建立委託/);
  assert.doesNotMatch(html, /市價成交/);
});

test("official-open fallback visibly discloses assumed timing and quantity", () => {
  const {view, presentation} = components();
  assert.match(presentation.signalReasonLabel("counterfactual_official_open_when_0901_unavailable"), /開盤價假設進場/);
  const html = view.signalRow({symbol: "2330", side: "long", target_weight: 0.1,
    requested_shares: 1000, filled_shares: 1000, execution_price: 100,
    historical_open_fallback_fill: true,
    entry_fill_policy: "official_open_signal_0900_execute_0901_vwap"});
  assert.match(html, /09:01 假設進場/);
  assert.match(html, /首筆時間、成交量未確認/);
  assert.match(html, /數量為假設，非券商或交易所成交/);
  assert.doesNotMatch(html, /首分鐘價反事實模擬/);
  const position = view.positionRow({symbol: "2330", side: "long", target_weight: 0.1,
    filled_shares: 1000, signed_shares: 1000, historical_open_fallback_fill: true});
  assert.match(position, /開盤價假設進場/);
  const event = view.eventRow({symbol: "2330", purpose: "entry", event_kind: "fill",
    quantity: 1000, historical_open_fallback_fill: true});
  assert.match(event, /開盤價假設進場/);
  assert.match(event, /非實際成交/);
});

test("filled signals use their exact embedded valuation independently of position pagination", () => {
  const {view} = components();
  const html = view.signalRow({symbol: "2330", filled_shares: 1000,
    position: {filled_shares: 1000, signed_shares: 1000, last_mark_price: 103}}, {});
  assert.match(html, /現在可清算價/);
  assert.match(html, /估值新鮮/);
  assert.doesNotMatch(html, /未成交不納入|估值資料未取得/);
});

test("missing valuation never rewrites a recorded paper fill as unfilled", () => {
  const {view} = components();
  const filled = view.signalRow({symbol: "2330", filled_shares: 1000});
  assert.match(filled, /紙上已成交・估值未取得/);
  assert.match(filled, /估值資料未取得/);
  assert.doesNotMatch(filled, /未成交不納入|不計盈虧/);
  const unfilled = view.signalRow({symbol: "2330", filled_shares: 0});
  assert.match(unfilled, /未成交不納入/);
  assert.doesNotMatch(unfilled, /紙上已成交/);
});

test("Snapshot valuation is not described as an executable liquidation quote", () => {
  const {view} = components();
  const html = view.signalRow({symbol: "2330", filled_shares: 1000,
    position: {filled_shares: 1000, signed_shares: 1000, last_mark_price: 103,
      last_mark_quote_source: "shioaji:stock_snapshot+prepared_limits"}});
  assert.match(html, /參考快照估值（非成交證據）/);
  assert.doesNotMatch(html, /現在可清算價/);
});

test("one paged-table shell preserves rows during errors and owns loading/count state", () => {
  const {view, byId} = components();
  view.pagedTable({id: "signal", rows: [1], total: 30, loading: true, hasMore: true, error: "<bad>",
    renderRow: () => "<tr>existing row</tr>", emptyText: "empty"});
  assert.equal(byId("signal-body").attrs["aria-busy"], "true");
  assert.match(byId("signal-body").html, /existing row/);
  assert.match(byId("signal-body").html, /&lt;bad>/);
  assert.equal(byId("load-more-signals").disabled, true);
  assert.equal(byId("load-more-signals").classes.hidden, false);
  view.pagedTable({id: "signal", rows: [], total: 0, loading: false, hasMore: false, error: "讀取失敗",
    renderRow: () => "", emptyText: "目前沒有訊號"});
  assert.match(byId("signal-body").html, /讀取失敗/);
  assert.doesNotMatch(byId("signal-body").html, /目前沒有訊號/);
});

test("mode card keeps filtered returns separate from the shared Discord account DTO", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const source = app.slice(app.indexOf("function modeCardExecution("), app.indexOf("function renderCommittedModeExecution("))
    + app.slice(app.indexOf("function modeRangeMetrics("), app.indexOf("function renderBenchmarks(data)"));
  let output = "";
  let selectedReturn = 2;
  const formatters = Object.fromEntries(["esc", "strategyLabel", "engineStatusShortLabel", "badge", "pnlClass", "summaryMoney", "number", "money", "shortTime", "sourceNumber"].map((key) => [key, String]));
  const context = vm.createContext({...formatters, IS_OVERNIGHT: false,
    rangeSummaryFor: () => ({return_pct: selectedReturn, end_equity_twd: 1250, cumulative_net_pnl_twd: 250, initial_capital_twd: 1000}),
    executionStatusPresentation: () => ({kind: "good", label: "done"}),
    fillOutcomePresentation: () => ({kind: "good", label: "done"}),
    renderCommittedModeExecution() {},
    renderCommittedModeValuation() {}, $: () => ({querySelectorAll: () => []}),
    Presentation: {entryPolicy: () => "causal"}, displayPct: (value) => `${Number(value).toFixed(2)}%`,
    setHtml: (_id, html) => { output = html; },
  });
  vm.runInContext(source, context);
  const mode = {market: "unit", account_performance: {status: "available", return_pct: 25, asof: "2026-09-09", state_revision: 10}};
  context.renderModes({modes: [mode]});
  assert.match(output, />\+2\.00%</);
  assert.match(output, /帳戶累積報酬（Discord 同口徑）/);
  assert.match(output, />\+25\.00%</);
  selectedReturn = 3;
  context.renderModes({modes: [mode]});
  assert.match(output, />\+3\.00%</);
  assert.match(output, />\+25\.00%</);
  mode.account_performance = {status: "unavailable"};
  context.renderModes({modes: [mode]});
  assert.match(output, /資料不可用/);
  assert.doesNotMatch(output, />\+25\.00%</);
  mode.indicative_valuation_position_count = 7;
  context.renderModes({modes: [mode]});
  assert.match(output, /參考快照估值（非成交證據）/);
  assert.match(output, />7 個持倉</);
  assert.match(output, />\+3\.00%</);
  mode.indicative_valuation_position_count = 0;
  context.renderModes({modes: [mode]});
  assert.doesNotMatch(output, /參考快照估值（非成交證據）/);
  assert.match(output, /最新訊號目標／成交／缺口/);
  assert.match(output, /最新訊號紙上成交/);
  assert.match(output, /等待成交資訊/);
  mode.provisional_minute_source_coverage = true;
  context.renderModes({modes: [mode]});
  assert.match(output, /暫定回放：分鐘資料可能不完整/);
  assert.match(output, /並非券商成交/);
  mode.provisional_minute_source_coverage = false;
  context.renderModes({modes: [mode]});
  assert.doesNotMatch(output, /暫定回放：分鐘資料可能不完整/);
  mode.cumulative_provisional_minute_source_coverage = true;
  context.renderModes({modes: [mode]});
  assert.match(output, /累積績效包含分鐘資料可能不完整的暫定歷史/);
  assert.match(output, /並非券商成交/);
  mode.cumulative_provisional_minute_source_coverage = false;
  assert.doesNotMatch(output, /data-paper-entry-counts/);
  Object.assign(mode, {entry_requested_shares: 1000, entry_filled_shares: 500, entry_unfilled_shares: 500});
  context.renderModes({modes: [mode]});
  assert.match(output, /data-paper-entry-counts data-requested="1000" data-filled="500" data-unfilled="500"/);
  assert.match(output, /1000／500／500 股/);
  mode.entry_filled_shares = null;
  context.renderModes({modes: [mode]});
  assert.match(output, /等待成交資訊/);
  assert.doesNotMatch(output, /data-paper-entry-counts/);
});

test("both TW charts key large history by date and source revision only", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const source = app.slice(app.indexOf("function currentMinuteNotice()"), app.indexOf("function chartHistoryMatchesSelection()"));
  const context = vm.createContext({
    snapshot: {service_sync: {content_revision: 7, history_revision: "history-a"}}, IS_OVERNIGHT: true,
    detailRangeKey: () => "2026-09-01|2026-09-22",
  });
  vm.runInContext(source, context);
  const first = context.chartRequestKey();
  assert.equal(first, context.chartRequestKey());
  assert.doesNotMatch(source, /selectedMode|textFilter|status-filter/);
  context.snapshot.service_sync.content_revision = 8;
  context.snapshot.service_sync.revision_token = "status-only-change";
  context.snapshot.historical_replay = {generated_at: "status-only-change"};
  assert.equal(context.chartRequestKey(), first);
  context.snapshot.service_sync.history_revision = "history-b";
  assert.notEqual(context.chartRequestKey(), first);
  context.snapshot.service_sync.history_revision = "history-a";
  context.detailRangeKey = () => "2026-09-03|2026-09-22";
  assert.notEqual(context.chartRequestKey(), first);
});

test("a previous curve stays visible but cannot supply current-period accounting", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const source = app.slice(app.indexOf("function chartHistoryMatchesSelection()"), app.indexOf("function compareByAbsoluteWeight("));
  const context = vm.createContext({
    chartHistory: {
      history: [], start_date: "2026-09-01", end_date: "2026-09-22",
      range_summary: [{series_id: "strategy", cumulative_net_pnl_twd: 100}],
    },
    chartHistoryKey: "old-source",
    chartRequestKey: () => "new-source",
    selectedDetailStartDate: () => "2026-09-01",
    selectedDetailEndDate: () => "2026-09-22",
  });
  vm.runInContext(source, context);
  assert.equal(context.chartHistoryMatchesSelection(), true);
  assert.equal(context.rangeSummaryFor("strategy"), null);
  context.chartHistoryKey = "new-source";
  assert.equal(context.rangeSummaryFor("strategy").cumulative_net_pnl_twd, 100);
  const renderer = readFileSync(new URL("../services/tw_day_trade_dashboard/chart-renderer.js", import.meta.url), "utf8");
  assert.match(renderer, /資料更新中，暫顯示上一份已驗證曲線/);
});

test("overnight missing history cannot become a zero PnL", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const source = app.slice(app.indexOf("function totalModeNetPnl("), app.indexOf("function resolvedPositionPnl("));
  const context = vm.createContext({
    IS_OVERNIGHT: true,
    chartHistory: {range_summary: [{series_id: "one"}]},
    rangeSummaryFor: () => null,
  });
  vm.runInContext(source, context);
  assert.equal(context.totalModeNetPnl({modes: [{market: "one"}]}), null);
  context.rangeSummaryFor = () => ({cumulative_net_pnl_twd: 125});
  assert.equal(context.totalModeNetPnl({modes: [{market: "one"}]}), 125);
});

test("opening telemetry shows durable publication subphases without treating them as extra stages", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const source = app.slice(app.indexOf("function renderOperations(data)"), app.indexOf("function renderTwPublicMonitor(payload)"));
  const nodes = new Map();
  const byId = id => {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: ""});
    return nodes.get(id);
  };
  const context = vm.createContext({
    IS_OVERNIGHT: false, lastFetchMs: null, SERVICE_REVISION_REFRESH_MS: 1000, PRICE_REFRESH_MS: 60000,
    clampRatio: value => Math.max(0, Math.min(1, Number(value || 0))),
    number: (value, digits = 0) => Number(value || 0).toFixed(digits),
    duration: String, sourceNumber: String, shortTime: String, countdown: () => "—",
    esc: value => String(value ?? "—").replaceAll("<", "&lt;"),
    strategyLabel: () => "unit", badge: String, progress: () => "",
    $: byId, setHtml: (id, html) => { byId(id).html = html; },
  });
  vm.runInContext(app.slice(app.indexOf("function officialUniverseDescription("),
    app.indexOf("function renderOvernightOperations(")), context);
  vm.runInContext(source, context);
  const row = {market: "unit", ready_from_0900_ms: 2000, stages: {},
    state_publication: {total_ms: 12.3, projection_fingerprint_ms: 1.2, files: [
      {json_encode_ms: 1, file_write_fsync_ms: 2, replace_directory_fsync_ms: 0.5},
      {json_encode_ms: 2, file_write_fsync_ms: 3, replace_directory_fsync_ms: 1},
    ]}};
  const data = {modes: [], opening_signal_latency: {modes: [row]}};
  context.renderOperations(data);
  const html = byId("opening-stage-progress").html;
  assert.match(html, /帳本發布（帳本落盤內含分段，不可再相加）/);
  assert.match(html, /完整發布 12.3 ms/);
  assert.match(html, /JSON 編碼 3.0 ms/);
  assert.match(html, /檔案寫入／同步 5.0 ms/);
  assert.match(html, /替換／目錄同步 1.5 ms/);
  delete row.state_publication.files[1].json_encode_ms;
  context.renderOperations(data);
  assert.doesNotMatch(byId("opening-stage-progress").html, /JSON 編碼/);
  delete row.state_publication;
  context.renderOperations(data);
  assert.doesNotMatch(byId("opening-stage-progress").html, /帳本發布|JSON 編碼/);
});

test("corrupt opening diagnostic is visibly incomplete and never reported as a clean zero", () => {
  const app = readFileSync(new URL("../services/tw_day_trade_dashboard/app.js", import.meta.url), "utf8");
  const source = app.slice(app.indexOf("function renderOperations(data)"), app.indexOf("function renderTwPublicMonitor(payload)"));
  const nodes = new Map();
  const byId = id => {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: ""});
    return nodes.get(id);
  };
  const context = vm.createContext({
    IS_OVERNIGHT: false, lastFetchMs: null, SERVICE_REVISION_REFRESH_MS: 1000, PRICE_REFRESH_MS: 60000,
    clampRatio: value => Math.max(0, Math.min(1, Number(value || 0))),
    number: (value, digits = 0) => Number(value || 0).toFixed(digits),
    duration: String, sourceNumber: String, shortTime: String, countdown: () => "—",
    esc: value => String(value ?? "—").replaceAll("<", "&lt;"),
    strategyLabel: () => "unit", badge: String, progress: () => "",
    $: byId, setHtml: (id, html) => { byId(id).html = html; },
  });
  vm.runInContext(app.slice(app.indexOf("function officialUniverseDescription("),
    app.indexOf("function renderOvernightOperations(")), context);
  vm.runInContext(source, context);
  context.renderOperations({modes: [], opening_signal_latency: {
    modes: [], failure_count: 0, integrity: {state: "partial_corrupt", malformed_lines: 1},
  }});
  assert.match(byId("latency-kpis").html, /測速紀錄不完整/);
  assert.match(byId("latency-kpis").html, /至少 0/);
  assert.doesNotMatch(byId("latency-kpis").html, /所選日沒有測速失敗紀錄/);
  assert.match(byId("opening-stage-progress").html, /測速紀錄有損壞/);
});
