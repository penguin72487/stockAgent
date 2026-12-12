import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../services/tw_day_trade_dashboard/published-signals.js", import.meta.url), "utf8");
const key = "a".repeat(32);
const snapshot = (overrides = {}) => ({schema_version: 1, simulation_only: true,
  production_order_possible: false, session_date: "2026-10-28",
  modes: [{market: "m", label: "模型", status: "published", signal_ready_at: "2026-10-28T09:00:01+08:00",
    revision_index: 0, target_count: 1, public_signal_key: key}],
  rows: [{market: "m", symbol: "2330", name: "台積電", target_weight: 0.1, side: "long", public_signal_key: key}],
  ...overrides});

function contracts() {
  const context = vm.createContext({});
  vm.runInContext(source, context);
  return context.StockAgentPublishedSignals;
}

const datedModes = ["m", "other"];
function phaseSnapshot() {
  const day = "2026-11-20", previous = "2026-11-19";
  const ref = (phase, suffix, time, accepted) => {
    const close = phase === "close";
    const clock = close ? previous : day;
    const refKey = suffix.repeat(32);
    return {modes: datedModes.map(market => ({market, label: market, price_data_date: previous,
      reference_phase: phase, reference_session_date: clock, reference_only: true, opening_execution_eligible: false,
      completed_session_calculation: true, publication_channel: "reference", target_count: 1, public_signal_key: refKey,
      source_accepted_at: `${clock}T${accepted}+08:00`, signal_ready_at: `${clock}T${time}+08:00`,
      artifact_published_at: `${clock}T${time}+08:00`, reference_published_at: `${clock}T${time}+08:00`})),
    rows: datedModes.map(market => ({market, symbol: close ? "2317" : "0050", target_weight: .1, side: "long", public_signal_key: refKey}))};
  };
  return snapshot({session_date: day, modes: datedModes.map(market => ({market, label: market, status: "waiting"})),
    rows: [], reference_schedule: {expected_close_date: previous, expected_preopen_session: day, previous_price_date: previous},
    completed_reference: ref("close", "c", "14:10:00", "14:08:00"), preopen_reference: ref("preopen", "b", "08:31:01", "08:31:00")});
}

test("preview hands off by Taipei clock, source date and independently ready mode", () => {
  const {merge, selectPreview} = contracts();
  const incoming = phaseSnapshot();
  const onePreopen = {...incoming, preopen_reference: {modes: incoming.preopen_reference.modes.slice(0, 1),
    rows: incoming.preopen_reference.rows.slice(0, 1)}};
  const get = (data, when) => selectPreview(data, new Date(when));
  const first = merge(null, onePreopen);
  const overnight = get(first, "2026-11-20T00:29:59Z"); // Taipei 08:29:59
  assert.equal(overnight.phase, "close");
  assert.equal(overnight.readyCount, 2);
  assert.equal(overnight.expectedDate, "2026-11-19");
  const preopen = get(first, "2026-11-20T08:32:00+08:00");
  assert.equal(preopen.phase, "preopen");
  assert.match(preopen.referenceNote, /2026-11-19 盤後收盤參考：1 模式.*非本階段新訊號/);
  assert.equal(preopen.selected.get("m").channel, "preopen");
  assert.equal(preopen.selected.get("other").channel, "close");
  assert.equal(preopen.readyCount, 1);
  assert.equal(first.rows.length, 0);
  const live = {...onePreopen, modes: [{...snapshot().modes[0], signal_ready_at: "2026-11-20T09:00:01+08:00",
    target_count: 0}, onePreopen.modes[1]]};
  const opening = merge(first, live);
  const arrived = get(opening, "2026-11-20T09:00:02+08:00");
  assert.equal(arrived.phase, "opening");
  assert.equal(arrived.readyCount, 1);
  assert.equal(arrived.selected.get("m").mode.target_count, 0);
  assert.equal(arrived.rows.some(row => row.market === "m"), false);
  const closed = get(opening, "2026-11-20T13:30:00+08:00");
  assert.equal(closed.phase, "close");
  assert.equal(closed.expectedDate, "2026-11-20");
  assert.equal(closed.readyCount, 0);
  assert.equal(closed.rows.every(row => row.symbol === "2317"), true);
  assert.equal(get(opening, "2026-11-21T08:32:01+08:00").phase, "close");
});

test("prior inventory hint requires a fresh same-day committed paper snapshot", () => {
  const {priorPositionHints} = contracts(); const now=new Date("2026-11-30T09:02:00+08:00");
  const m={market:"m",session_date:"2026-11-27",open_position_count:9,engine_status:"margin_carried_waiting_next_signal"};
  const data={simulation_only:true,production_order_possible:false,modes:[m],as_of:"2026-11-30T09:01:50+08:00"};
  const hints=(d,error=null)=>priorPositionHints("2026-11-30",{data:d,error},now);
  assert.match(hints(data).get("m"),/11-27 未平 9 筆/);
  assert.match(hints({...data,modes:[{...m,engine_status:"critical_prior_inventory_liquidation"}]}).get("m"),/11-27 未平 9 筆/);
  assert.equal(hints({...data,modes:[{...m,open_position_count:0}]}).size,0);
  assert.equal(hints({...data,as_of:"2026-11-27T13:30:00+08:00"}).size,0);
  assert.equal(hints({...data,modes:[{...m,session_date:"2026-11-30"}]}).size,0);
  assert.equal(hints(data,"unverified").size,0);
});

test("a published opening version is only registered by the same current market, date and opaque key", () => {
  const {openingLedgerState} = contracts(), data = snapshot(), mode = data.modes[0], day = data.session_date;
  const committed = {market: mode.market, session_date: day, public_signal_key: mode.public_signal_key};
  assert.equal(openingLedgerState(mode, committed, day), "confirmed");
  assert.equal(openingLedgerState(mode, {...committed,public_signal_key:"b".repeat(32)}, day), "different_commit");
  assert.equal(openingLedgerState(mode, {...committed,session_date:"2026-10-27"}, day), "different_commit");
  assert.equal(openingLedgerState(mode, {...committed,session_date:"2026-10-29"}, day), "unverified");
  assert.equal(openingLedgerState(mode, {...committed,market:"other"}, day), "unverified");
  assert.equal(openingLedgerState(mode, {...committed,public_signal_key:""}, day), "unverified");
  assert.equal(openingLedgerState(mode, undefined, day), "unverified");
  assert.equal(openingLedgerState({...mode, stale: true}, committed, day), "not_applicable");
  assert.equal(openingLedgerState({...mode, status: "waiting"}, committed, day), "not_applicable");
});

test("intraday research is separate from formal rows and invalid optional rows cannot hide opening output", () => {
  const {merge,researchRecords}=contracts(),live=snapshot(),day=live.session_date;
  const research={market:"m",session_date:day,executable:false,proof:"c".repeat(64),
    rows:[{symbol:"9999",target_weight:-0.5}],opening_count:1,prior_count:0,unknown_count:0,axis_count:1,
    source_received_at:day+"T09:10:00+08:00",computed_at:day+"T09:10:01+08:00"};
  const evidence={...live,intraday_research:[research]};
  const v=merge(null,evidence);assert.equal(v.intradayResearch.length,1);
  assert.deepEqual([...v.rows].map(r=>r.symbol),["2330"]);
  for (const bad of [{...research,executable:true},{...research,market:"unregistered"},
    {...research,session_date:"2000-01-01"},{...research,source_received_at:day+"T18:12:59+08:00"}]) {
    assert.equal(researchRecords({...live,intraday_research:[bad]}).length,0);
    assert.equal(merge(null,{...live,intraday_research:[bad]}).modes[0].status,"published");
  }
});

test("one roster shows a calculated target, then replaces it only with the same strategy's published signal", () => {
  const {merge, selectPreview}=contracts(), starting=phaseSnapshot(), day=starting.session_date;
  const staged={market:"m",session_date:day,executable:false,proof:"c".repeat(64),
    rows:[{symbol:"9999",target_weight:-0.5}],opening_count:1,prior_count:0,unknown_count:0,axis_count:1,
    source_received_at:day+"T09:10:00+08:00",computed_at:day+"T09:10:01+08:00"};
  const value={...starting,intraday_research:[staged]};
  const earlier=selectPreview(merge(null,value),new Date(day+"T09:10:00+08:00"));
  assert.equal(earlier.calculatedCount,0);
  const current=selectPreview(merge(null,value),new Date(day+"T09:10:02+08:00"));
  assert.equal(current.selected.size,2);
  assert.equal(current.selected.get("m").channel,"calculated");
  assert.equal(current.selected.get("other").channel,"preopen");
  assert.equal(current.readyCount,0);
  assert.equal(current.calculatedCount,1);
  assert.equal(current.rows[0].symbol,"9999");
  const opened={...value,modes:[{...snapshot().modes[0],signal_ready_at:day+"T09:10:08+08:00"},value.modes[1]],
    rows:snapshot().rows};
  const next=selectPreview(merge(null,opened),new Date(day+"T09:10:09+08:00"));
  assert.equal(next.selected.size,2);
  assert.equal(next.selected.get("m").channel,"opening");
  assert.equal(next.readyCount,1);
  assert.equal(next.calculatedCount,0);
  assert.ok(!next.rows.some(row => row.symbol==="9999"));
});


test("same page counts only the expected close after a dated refresh", async () => {
  const nodes = new Map(), scheduled = [];
  const node = id => {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: "", classList: {remove() {}, toggle() {}}, addEventListener() {}});
    return nodes.get(id);
  };
  const phase = phaseSnapshot(), day = phase.session_date;
  let data = {...phase, reference_schedule: {...phase.reference_schedule, expected_close_date: day}};
  class Clock extends Date { constructor(...args) { super(...(args.length ? args : [day + "T17:00:00+08:00"])); } }
  const dashboard = {byId: node, escapeHtml: String, setTrustedHtml: (id, html) => {node(id).html = html;},
    createFetch: () => async () => ({status: 200, headers: {get: () => ""}, payload: data}),
    readJsonResponse: async response => response.payload,
    scheduleRefresh: callback => {scheduled.push(callback); return {run: callback};}};
  const context = vm.createContext({StockAgentDashboard: dashboard, Date: Clock, Intl,
    document: {getElementById: node}, location: {pathname: "/tw-day-trade/"}});
  vm.runInContext(source, context);
  await scheduled[0]();
  assert.match(node("completed-reference-count").textContent, /2026-11-20.*已更新 0\/2 模式.*暫顯 2 模式 2 筆舊參考/);
  assert.match(node("completed-reference-body").html, /上一版 · 2026-11-19/);
  const promote = (mode) => ({...mode, price_data_date: day, reference_session_date: day,
    source_accepted_at: day + "T16:00:00+08:00", signal_ready_at: day + "T16:10:00+08:00",
    artifact_published_at: day + "T16:10:00+08:00", reference_published_at: day + "T16:10:00+08:00"});
  data = {...data, completed_reference: {...data.completed_reference,
    modes: [promote(data.completed_reference.modes[0]), data.completed_reference.modes[1]]}};
  await scheduled[0]();
  assert.match(node("completed-reference-count").textContent, /已更新 1\/2 模式 · 1 筆 · 暫顯 1 模式 1 筆舊參考/);
  data = {...data, completed_reference: {...data.completed_reference,
    modes: data.completed_reference.modes.map(promote)}};
  await scheduled[0]();
  assert.match(node("completed-reference-count").textContent, /已更新 2\/2 模式 · 2 筆$/);
  assert.doesNotMatch(node("completed-reference-body").html, /上一版/);
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().data.rows.length, 0);
});

test("one open page switches reference and real opening rows in place, including on a 304 clock boundary", async () => {
  const nodes = new Map(), scheduled = [], timers = [], listeners = new Map(), requests = [];
  function node(id) {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: "", classList: {remove() {}, toggle() {}}, addEventListener() {}});
    return nodes.get(id);
  }
  let now = "2026-11-20T08:29:59+08:00", data = phaseSnapshot(), etag = '"references"', paper = null;
  class Clock extends Date { constructor(...args) { super(...(args.length ? args : [now])); } }
  const dashboard = {byId: node, escapeHtml: value => String(value ?? ""),
    setTrustedHtml: (id, html) => { node(id).html = html; },
    createFetch: () => async (url, options) => {
      requests.push(url);
      return options.headers["If-None-Match"] === etag ? {status: 304}
        : {status: 200, headers: {get: () => etag}, payload: data};
    },
    readJsonResponse: async response => response.payload,
    scheduleRefresh: callback => { scheduled.push(callback); return {run: callback}; }};
  const context = vm.createContext({StockAgentDashboard: dashboard,
    document: {getElementById: node}, location: {pathname: "/tw-day-trade/"}, Intl, Date: Clock,
    StockAgentTwLivePaper: {getSnapshot: () => paper}, addEventListener: (name, fn) => listeners.set(name, fn),
    setTimeout: (callback, delay) => { timers.push({callback, delay}); return timers.length; }});
  vm.runInContext(source, context);
  await scheduled[0]();
  assert.match(node("published-signal-phase").textContent, /盤後收盤參考.*2\/2/);
  assert.match(node("published-signal-body").html, /data-reference-signal-key.*2317/);
  assert.equal(timers[0].delay, 1000);
  now = "2026-11-20T08:32:00+08:00";
  timers[0].callback();
  await scheduled[0]();
  assert.match(node("published-signal-phase").textContent, /08:30 盤前參考.*2\/2/);
  assert.match(node("published-signal-body").html, /data-reference-signal-key.*0050/);
  assert.doesNotMatch(node("published-signal-body").html, /data-public-signal-key/);
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().data.rows.length, 0);
  now = "2026-11-20T08:45:00+08:00";
  await scheduled[0](); // No future use of a preview not yet published.
  assert.match(node("published-signal-phase").textContent, /08:45 個股期貨參考.*0\/2/);
  assert.match(node("published-signal-body").html, /暫列 · 08:30 盤前參考.*0050/);
  const ref = {...data.preopen_reference.modes[0], reference_phase: "futures_preopen",
    public_signal_key: "d".repeat(32), futures_input_count: 25,
    source_accepted_at: "2026-11-20T08:45:08+08:00", signal_ready_at: "2026-11-20T08:45:12+08:00",
    artifact_published_at: "2026-11-20T08:45:13+08:00", reference_published_at: "2026-11-20T08:45:14+08:00"};
  now = "2026-11-20T08:45:14+08:00";
  data = {...data, futures_preopen_reference: {modes: [ref], rows: [{...data.preopen_reference.rows[0],
    symbol: "2454", public_signal_key: ref.public_signal_key}]}};
  etag = '"futures-preview"';
  await scheduled[0]();
  assert.match(node("published-signal-phase").textContent, /08:45 個股期貨參考.*1\/2/);
  assert.match(node("published-signal-body").html, /期貨首筆參考 25 檔.*2454/);
  assert.doesNotMatch(node("published-signal-body").html, /data-public-signal-key/);
  now = "2026-11-20T09:00:03+08:00";
  data = {...data, modes: [{...snapshot().modes[0], signal_ready_at: "2026-11-20T09:00:01+08:00"}, data.modes[1]], rows: snapshot().rows};
  etag = '"opened"';
  await scheduled[0]();
  assert.match(node("published-signal-phase").textContent, /開盤／盤中訊號.*1\/2/);
  assert.match(node("published-signal-body").html, /data-public-signal-key.*2330/);
  assert.match(node("published-signal-body").html, /暫列 · 08:30 盤前參考.*0050/);
  assert.doesNotMatch(node("published-signal-body").html, /2454|08:45 個股期貨參考/);
  assert.match(node("published-signal-status").html, /data-preview-market="m" data-paper-registration="unverified"/);
  const beforeCommit = requests.length;
  const ledger = {market:"m",session_date:"2026-11-19",engine_status:"critical_prior_inventory_liquidation",open_position_count:2};
  paper = {data:{simulation_only:true,production_order_possible:false,as_of:now,modes:[ledger]},error:""};
  listeners.get("stockagent:live-paper")();
  assert.match(node("published-signal-status").html, /data-paper-registration="different_commit".*11-19 未平 2 筆/);
  paper.data.modes = [{...ledger,session_date:data.session_date,public_signal_key:data.modes[0].public_signal_key}];
  listeners.get("stockagent:live-paper")();
  assert.match(node("published-signal-status").html, /data-paper-registration="confirmed".*同版本已登帳/);
  paper.error = "retained";
  listeners.get("stockagent:live-paper")();
  assert.match(node("published-signal-status").html, /data-paper-registration="unverified".*登帳待核對/);
  assert.equal(requests.length, beforeCommit, "ledger acknowledgments do not trigger new requests");
  now = "2026-11-20T13:30:00+08:00";
  await scheduled[0](); // same ETag, but clock no longer belongs to opening
  assert.match(node("published-signal-phase").textContent, /盤後收盤參考.*0\/2/);
  assert.doesNotMatch(node("published-signal-body").html, /data-public-signal-key|2330/);
});

test("completed-close reference coexists without becoming an opening target or fill",()=>{
  const {validate,merge}=contracts();
  const referenceKey="c".repeat(32);
  const reference={modes:[{market:"m",label:"模型",price_data_date:"2026-10-28",
    signal_ready_at:"2026-10-31T14:00:01+08:00",artifact_published_at:"2026-10-31T14:00:02+08:00",
    reference_only:true,opening_execution_eligible:false,publication_channel:"reference",
    completed_session_calculation:true,target_count:1,public_signal_key:referenceKey}],
    rows:[{market:"m",symbol:"2317",target_weight:-.2,side:"short",public_signal_key:referenceKey}]};
  const incoming=snapshot({completed_reference:reference});
  validate(incoming);
  const next=merge(null,incoming);
  assert.equal(next.rows[0].symbol,"2330");
  assert.equal(next.completed_reference.rows[0].symbol,"2317");
  for(const damage of [{reference_only:false},{opening_execution_eligible:true},{publication_channel:"opening"},
      {target_count:2},{signal_ready_at:"invalid"},{artifact_published_at:"2026-10-31T13:00:00+08:00"}]){
    assert.throws(()=>validate(snapshot({completed_reference:{...reference,modes:[{...reference.modes[0],...damage}]}})));
  }
});

test("only independently published signal identities with complete target counts are accepted", () => {
  const {validate} = contracts();
  assert.equal(validate(snapshot()).rows.length, 1);
  for (const bad of [
    snapshot({simulation_only: false}), snapshot({production_order_possible: true}),
    snapshot({rows: []}), snapshot({rows: [{...snapshot().rows[0], public_signal_key: "b".repeat(32)}]}),
    snapshot({rows: [{...snapshot().rows[0], target_weight: 0}]}),
    snapshot({rows: [{...snapshot().rows[0], side: "short"}]}),
    ...[{completed_session_calculation: true}, {publication_channel: "reference"},
      {reference_only: true}, {opening_execution_eligible: false}, {signal_ready_at: "invalid"}]
      .map(damage => snapshot({modes: [{...snapshot().modes[0], ...damage}]})),
  ]) assert.throws(() => validate(bad));
});

test("a failed mode keeps its explicitly stale last good version; a new day never carries it", () => {
  const {merge} = contracts();
  const previous = merge(null, snapshot());
  const failed = snapshot({modes: [{market: "m", label: "模型", status: "unavailable"}], rows: []});
  const retained = merge(previous, failed);
  assert.equal(retained.modes[0].stale, true);
  assert.equal(retained.modes[0].status, "unavailable");
  assert.equal(retained.rows[0].symbol, "2330");
  const nextDay = merge(previous, {...failed, session_date: "2026-10-29"});
  assert.equal(nextDay.modes[0].stale, false);
  assert.equal(nextDay.rows.length, 0);
});

test("new versions and genuine zero-target revisions replace rather than invent old targets", () => {
  const {merge} = contracts();
  const previous = merge(null, snapshot());
  const updated = snapshot({modes: [{...snapshot().modes[0], revision_index: 1, public_signal_key: "b".repeat(32)}],
    rows: [{...snapshot().rows[0], symbol: "2317", public_signal_key: "b".repeat(32)}]});
  const next = merge(previous, updated);
  assert.equal(next.rows[0].symbol, "2317");
  assert.equal(next.modes[0].revision_index, 1);
  const empty = snapshot({modes: [{...snapshot().modes[0], target_count: 0}], rows: []});
  assert.equal(merge(next, empty).rows.length, 0);
});

test("an unverified calendar clears dated targets instead of carrying a previous session", () => {
  const {merge, validate} = contracts();
  const unverified = snapshot({session_date: null,
    modes: [{market: "m", label: "模型", status: "calendar_unverified"}], rows: []});
  const next = merge(merge(null, snapshot()), unverified);
  assert.equal(next.rows.length, 0);
  assert.equal(next.modes[0].stale, false);
  assert.throws(() => validate({...unverified, modes: snapshot().modes}));
  assert.throws(() => validate({...unverified, rows: snapshot().rows}));
});

test("empty preview distinguishes missing signals from a verified zero-target result", () => {
  const {merge, emptyMessage} = contracts();
  const waiting = merge(null, snapshot({modes: [{market: "m", label: "模型", status: "unavailable"}], rows: []}));
  assert.match(emptyMessage(waiting, ""), /尚未產生或無法核對/);
  const zero = merge(null, snapshot({modes: [{...snapshot().modes[0], target_count: 0}], rows: []}));
  assert.match(emptyMessage(zero, ""), /已發布.*沒有非零目標/);
  const mixed = {...zero, modes: [...zero.modes, {market: "other", label: "另一模式", status: "waiting"}]};
  assert.match(emptyMessage(mixed, ""), /其餘模式尚未可用/);
  assert.equal(emptyMessage(waiting, "更新失敗"), "更新失敗");
  assert.match(emptyMessage({...waiting, session_date: null}, ""), /交易日尚未驗收/);
});

test("preopen close references are validated and never become current signal rows", () => {
  const {validate, merge} = contracts();
  const mode = {market: "m", label: "模型", price_data_date: "2026-10-27",
    signal_ready_at: "2026-10-27T18:00:00+08:00", target_count: 1, public_signal_key: key};
  const reference = {modes: [mode], rows: snapshot().rows};
  const pending = snapshot({modes: [{market: "m", label: "模型", status: "waiting"}],
    rows: [], preopen_reference: reference});
  validate(pending);
  const merged = merge(null, pending);
  assert.equal(merged.rows.length, 0);
  assert.equal(merged.preopen_reference.rows[0].symbol, "2330");
  assert.throws(() => validate({...pending, preopen_reference: {...reference, rows: []}}));
  assert.throws(() => validate({...pending, modes: snapshot().modes}));
  const opened = merge(merged, snapshot());
  assert.equal(opened.rows[0].symbol, "2330");
  assert.equal(opened.preopen_reference.rows.length, 0);
});

test("close references stay in their own panel before and after opening signals arrive", async () => {
  const nodes = new Map(), scheduled = [];
  function node(id) {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: "", classList: {remove() {}, add() {}, toggle() {}}, addEventListener() {}});
    return nodes.get(id);
  }
  const reference = {modes: [{market: "m", label: "模型", price_data_date: "2026-10-27",
    signal_ready_at: "2026-10-27T18:00:00+08:00", target_count: 1, public_signal_key: key}], rows: snapshot().rows};
  const completed = {...reference, modes: [{...reference.modes[0],
    artifact_published_at: "2026-10-27T18:00:01+08:00", reference_only: true,
    opening_execution_eligible: false, publication_channel: "reference", completed_session_calculation: true}]};
  let data = snapshot({modes: [{market: "m", label: "模型", status: "waiting"}], rows: [],
    preopen_reference: reference, completed_reference: completed});
  const dashboard = {byId: node, escapeHtml: value => String(value ?? ""),
    setTrustedHtml: (id, html) => { node(id).html = html; },
    createFetch: () => async () => ({status: 200, headers: {get: () => ""}, payload: data}),
    readJsonResponse: async response => response.payload,
    scheduleRefresh: callback => { scheduled.push(callback); return {run: callback}; }};
  const context = vm.createContext({StockAgentDashboard: dashboard,
    document: {getElementById: node}, location: {pathname: "/tw-day-trade/"}, Intl, Date});
  vm.runInContext(source, context);
  await scheduled[0]();
  assert.doesNotMatch(node("published-signal-body").html, /2330/);
  assert.match(node("published-signal-status").html, /等待今日訊號/);
  assert.match(node("completed-reference-body").html, /2026-10-27 收盤價/);
  assert.match(node("completed-reference-body").html, /不是開盤訊號或成交/);
  assert.match(node("published-signal-count").textContent, /0 \/ 0 筆/);
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().data.rows.length, 0);
  const preopen = {...reference, modes: [{...completed.modes[0],
    reference_phase: "preopen", reference_session_date: "2026-10-28",
    source_accepted_at: "2026-10-28T08:31:00+08:00", signal_ready_at: "2026-10-28T08:33:00+08:00",
    artifact_published_at: "2026-10-28T08:33:00+08:00", reference_published_at: "2026-10-28T08:33:01+08:00"}]};
  data = snapshot({completed_reference: completed, preopen_reference: preopen,
    reference_schedule: {previous_price_date: "2026-10-27"}});
  await scheduled[0]();
  assert.doesNotMatch(node("published-signal-body").html, /非今日訊號/);
  assert.match(node("published-signal-body").html, /2330/);
  assert.match(node("preopen-reference-body").html, /08:33:00 計算/);
  assert.match(node("preopen-reference-body").html, /資料驗收 08:31:00/);
  assert.doesNotMatch(node("published-signal-body").html, /盤前參考|08:33:00/);
  assert.match(node("completed-reference-body").html, /2026-10-27 收盤價/);
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().data.rows.length, 1);
});

test("temporarily unavailable modes retry promptly without changing normal cadence", async () => {
  const nodes = new Map(), timers = [], scheduled = [];
  function node(id) {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: "", classList: {remove() {}, add() {}, toggle() {}}, addEventListener() {}});
    return nodes.get(id);
  }
  let data = snapshot({modes: [{market: "m", label: "模型", status: "unavailable"}], rows: []});
  let retried = null;
  const dashboard = {byId: node, escapeHtml: value => String(value ?? ""),
    setTrustedHtml: (id, html) => { node(id).html = html; },
    createFetch: () => async () => ({status: 200, headers: {get: () => ""}, payload: data}),
    readJsonResponse: async response => response.payload,
    scheduleRefresh: (callback, options) => {
      assert.equal(options.intervalMs, 60000);
      scheduled.push(callback);
      return {run: () => { retried = callback(); return retried; }};
    }};
  const context = vm.createContext({StockAgentDashboard: dashboard,
    document: {getElementById: node}, location: {pathname: "/tw-day-trade/"}, Intl, Date,
    setTimeout: (callback, delay) => { timers.push({callback, delay}); return timers.length; },
    clearTimeout() {}});
  vm.runInContext(source, context);
  await scheduled[0]();
  assert.equal(timers.length, 1);
  assert.equal(timers[0].delay, 2000);
  data = snapshot();
  timers[0].callback();
  await retried;
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().data.rows[0].symbol, "2330");
  assert.equal(timers.length, 1);
});

test("website paints published signals while no status or fill API has responded, then updates in place", async () => {
  const nodes = new Map(), requests = [], scheduled = [], optionsSeen = [];
  let tableWrites = 0, notifications = 0;
  function node(id) {
    if (!nodes.has(id)) nodes.set(id, {textContent: "", html: "", hidden: true, listeners: {},
      classList: {remove() {}, add() {}, toggle() {}}, addEventListener(k, fn) { this.listeners[k] = fn; }});
    return nodes.get(id);
  }
  let data = snapshot(), etag = '"first"', fail = false;
  const dashboard = {
    byId: node,
    escapeHtml: value => String(value ?? "").replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll('"', "&quot;"),
    setTrustedHtml: (id, html) => { tableWrites += 1; node(id).html = html; },
    createFetch: () => async (url, options) => {
      requests.push({url, headers: options.headers});
      if (fail) throw new Error("offline");
      if (options.headers["If-None-Match"] === etag) return {status: 304};
      return {status: 200, headers: {get: () => etag}, payload: data};
    },
    readJsonResponse: async response => response.payload,
    scheduleRefresh: (callback, options) => { optionsSeen.push(options); scheduled.push(callback); return {run: callback}; },
  };
  const context = vm.createContext({StockAgentDashboard: dashboard,
    document: {getElementById: node}, location: {pathname: "/tw-day-trade/"}, Intl, Date,
    dispatchEvent: () => { notifications += 1; }, CustomEvent: class {}});
  vm.runInContext(source, context);
  assert.equal(scheduled.length, 1);
  assert.equal(optionsSeen[0].intervalMs, 60000);
  assert.equal(optionsSeen[0].cadenceFromLastStart, true);
  assert.equal(optionsSeen[0].refreshOnVisible, "overdue");
  await scheduled[0]();
  assert.match(node("published-signal-body").html, /2330/);
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().data.rows[0].symbol, "2330");
  assert.doesNotMatch(node("published-signal-body").html, /成交/);
  assert.deepEqual(requests.map(r => r.url), ["api/published-signals"]);
  const writes = tableWrites;
  await scheduled[0]();
  assert.equal(requests[1].headers["If-None-Match"], '"first"');
  assert.equal(tableWrites, writes);
  assert.equal(notifications, 1);
  data = snapshot({modes: [{...snapshot().modes[0], revision_index: 1, public_signal_key: "b".repeat(32)}],
    rows: [{...snapshot().rows[0], symbol: "2317", public_signal_key: "b".repeat(32)}]});
  etag = '"second"';
  await scheduled[0]();
  assert.match(node("published-signal-body").html, /2317/);
  assert.doesNotMatch(node("published-signal-body").html, /2330/);
  data = {...data, modes: [{...data.modes[0], completed_session_calculation: true}]};
  etag = '"postclose"';
  await scheduled[0]();
  assert.doesNotMatch(node("published-signal-status").html, /盤後計算/);
  assert.doesNotMatch(node("published-signal-body").html, /盤後計算/);
  assert.match(context.StockAgentPublishedSignals.getSnapshot().error, /更新失敗/);
  fail = true;
  await scheduled[0]();
  assert.match(node("published-signal-body").html, /2317/);
  assert.match(node("published-signal-status").html, /更新失敗/);
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().data.rows[0].symbol, "2317");
  assert.match(context.StockAgentPublishedSignals.getSnapshot().error, /更新失敗/);
  fail = false;
  etag = '"second"';
  await scheduled[0](); // 304 still clears a real recovery banner
  assert.equal(context.StockAgentPublishedSignals.getSnapshot().error, "");
  assert.doesNotMatch(node("published-signal-status").html, /更新失敗/);
});

test("signal-first panel and detailed signals precede the lifecycle table", () => {
  const html = readFileSync(new URL("../services/tw_day_trade_dashboard/index.html", import.meta.url), "utf8");
  assert.ok(html.indexOf('id="published-signals"') < html.indexOf('id="signal-body"'));
  assert.ok(html.indexOf('id="signal-body"') < html.indexOf('id="position-body"'));
  assert.match(html, /不代表模擬委託已送出或已成交/);
});

test("overnight does not reveal day-trade opening or close-reference panels", () => {
  const shown = [];
  const node = id => ({classList: {remove: name => shown.push([id,name]), add() {}}});
  const context = vm.createContext({StockAgentDashboard: {},
    document: {getElementById: node, querySelector: node}, location: {pathname: "/tw-overnight/"}});
  vm.runInContext(source,context);
  assert.deepEqual(shown,[]);
  const html = readFileSync(new URL("../services/tw_day_trade_dashboard/index.html", import.meta.url), "utf8");
  assert.match(html, /id="completed-reference" class="[^"]*hidden/);
});
