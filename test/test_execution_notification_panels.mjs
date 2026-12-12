import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import test from "node:test";

const read = file => fs.readFileSync(new URL(`../services/tw_day_trade_dashboard/${file}`,import.meta.url),"utf8");
function harness(file,payloadFor) {
  const nodes = new Map(), scheduled = [], requests = [], listeners = {};
  const node = id => {
    if(!nodes.has(id))nodes.set(id,{textContent:"",html:"",classList:{remove(){},add(){},toggle(){}},addEventListener(){}});
    return nodes.get(id);
  };
  const library = {};
  vm.runInNewContext(read("execution-notifications.js"),library);
  const context = {Date,Intl,Promise,Map,location:{pathname:"/tw-day-trade/"},
    document:{getElementById:node},
    detailComponents:{positionRow:row=>JSON.stringify(row),eventRow:row=>JSON.stringify(row)},
    StockAgentTwExecutionUpdates:{latestTask:library.StockAgentTwExecutionUpdates.latestTask,
      subscribe:(kind,callback)=>(listeners[kind] ||= []).push(callback)},
    StockAgentDashboard:{byId:node,escapeHtml:value=>String(value ?? ""),
      setTrustedHtml:(id,html)=>{node(id).html=html;},
      createFetch:()=>async url=>{requests.push(url);return{status:200,headers:{get:()=>""},payload:payloadFor(url)};},
      readJsonResponse:async response=>response.payload,
      scheduleRefresh:(callback,options)=>{assert.equal(options.intervalMs,60000);scheduled.push(callback);return{run:callback};}}};
  vm.runInNewContext(read(file),context);
  return {context,node,scheduled,requests,listeners};
}

test("a signal notice replaces targets without waiting for the minute or querying prices",async()=>{
  const key = "a".repeat(32);
  let weight = .1, index = 0;
  const h = harness("published-signals.js",()=>({schema_version:1,simulation_only:true,production_order_possible:false,
    session_date:"2026-11-13",modes:[{market:"m",label:"模型",status:"published",revision_index:index,
      signal_ready_at:"2026-11-13T09:00:01+08:00",target_count:1,public_signal_key:key}],
    rows:[{market:"m",symbol:"2330",side:"long",target_weight:weight,public_signal_key:key}]}));
  await h.scheduled[0]();
  assert.match(h.node("published-signal-body").html,/10\.00%/);
  weight = .2; index = 1;
  await h.listeners.signals[0]();
  assert.match(h.node("published-signal-body").html,/20\.00%/);
  assert.equal(h.scheduled.length,1);
  assert.deepEqual(h.requests,["api/published-signals","api/published-signals"]);
});

test("a durable execution notice updates paper rows immediately but summary equity stays minute-owned",async()=>{
  let revision=1, equity=10000, quantity=1000;
  const h = harness("live-snapshot.js",url=> url === "api/live-snapshot" ? {
    schema_version:1,simulation_only:true,production_order_possible:false,scope:"committed_open_positions_only",
    state_revision:revision,as_of:"2026-11-13T09:00:01+08:00",
    modes:[{market:"m",label:"模式",open_position_count:1,total_equity_twd:equity}],
    rows:[{market:"m",symbol:"2330",signed_shares:quantity,target_weight:.1}]
  } : {schema_version:1,simulation_only:true,production_order_possible:false,scope:"recent_committed_events_only",
    state_revision:revision,as_of:"2026-11-13T09:00:01+08:00",rows:[]} );
  await Promise.all(h.scheduled.map(callback=>callback()));
  assert.match(h.node("live-paper-status").html,/10,000/);
  revision=2;equity=20000;quantity=2000;
  await Promise.all(h.listeners.execution.map(callback=>callback()));
  assert.match(h.node("live-paper-body").html,/2000/);
  assert.match(h.node("live-paper-status").html,/10,000/);
  assert.doesNotMatch(h.node("live-paper-status").html,/20,000/);
  await h.scheduled[0]();
  assert.match(h.node("live-paper-status").html,/20,000/);
  assert.equal(h.scheduled.length,2);
  assert.ok(h.requests.every(url=>["api/live-snapshot","api/live-events"].includes(url)));
});

test("the confirmed minute valuation refreshes without status or a poll, and a late snapshot cannot replace it",async()=>{
  let revision=1, equity=10000, realized=200, hash="a".repeat(64);
  const h = harness("live-snapshot.js",()=>({schema_version:1,simulation_only:true,production_order_possible:false,
    scope:"committed_open_positions_only",state_revision:revision,engine_generation:"b".repeat(32),
    valuation_revision:hash,as_of:"2026-11-13T09:03:01+08:00",
    modes:[{market:"m",label:"模式",session_date:"2026-11-13",open_position_count:0,total_equity_twd:equity,
      cumulative_realized_net_pnl_twd:realized,open_net_liquidation_pnl_twd:equity-10000-realized}],rows:[]}));
  await h.scheduled[0]();
  assert.match(h.node("live-paper-status").html,/10,000/);
  revision=2; equity=11000; realized=300; hash="e".repeat(64);
  await h.listeners.valuation[0]();
  assert.match(h.node("live-paper-status").html,/11,000/);
  assert.match(h.node("live-paper-status").html,/累積已實現 NT\$ 300/);
  revision=1; equity=99999;
  await h.listeners.valuation[0]();
  assert.match(h.node("live-paper-status").html,/保留上次已確認快照/);
  assert.match(h.node("live-paper-status").html,/11,000/);
  assert.doesNotMatch(h.node("live-paper-status").html,/99,999/);
  assert.deepEqual(h.requests,["api/live-snapshot","api/live-snapshot","api/live-snapshot"]);
});
