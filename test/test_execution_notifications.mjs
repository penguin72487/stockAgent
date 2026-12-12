import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import test from "node:test";

const source = fs.readFileSync(new URL("../services/tw_day_trade_dashboard/execution-notifications.js",import.meta.url),"utf8");
const context = {console,Promise};
vm.runInNewContext(source,context);
const api = context.StockAgentTwExecutionUpdates;
const notice = (changes = {}) => ({contract:"tw_signal_and_execution_notification_v1",
  simulation_only:true,production_order_possible:false,session_date:"2026-11-16",
  server_generation:"a".repeat(16),signal_revision:"b".repeat(64),execution_revision:"c".repeat(64),
  execution_available:true,observed_monotonic_ms:100,...changes});

test("hint subscribers deduplicate independently and reject out-of-order delivery",()=>{
  const controller = api.createController({});
  const signals = [], executions = [];
  controller.subscribe("signals",v=>signals.push(v.signal_revision));
  controller.subscribe("execution",v=>executions.push(v.execution_revision));
  controller.accept(notice());
  controller.accept(notice({observed_monotonic_ms:101}));
  controller.accept(notice({signal_revision:"d".repeat(64),observed_monotonic_ms:102}));
  assert.equal(controller.accept(notice({execution_revision:"e".repeat(64),observed_monotonic_ms:99})),false);
  assert.equal(signals.length,2);
  assert.equal(executions.length,1);
  controller.accept(notice({signal_revision:"d".repeat(64),execution_revision:"e".repeat(64),observed_monotonic_ms:103}));
  assert.equal(executions.length,2);
});

test("an unavailable commit never clears accepted executions or claims a fill",()=>{
  const controller = api.createController({});
  let calls = 0;
  controller.subscribe("execution",()=>{calls+=1;});
  controller.accept(notice());
  controller.accept(notice({execution_available:false,execution_revision:null,observed_monotonic_ms:101}));
  controller.accept(notice({observed_monotonic_ms:102}));
  assert.equal(calls,1);
  for (const changes of [{simulation_only:false},{production_order_possible:true},
    {execution_available:false},{signal_revision:"bad"},{observed_monotonic_ms:-1}]) {
    assert.throws(()=>controller.accept(notice(changes)));
  }
});

test("minute marks wake only valuation subscribers; heartbeat and ordinary fills do not",()=>{
  const controller = api.createController({});
  const signals = [], executions = [], values = [];
  controller.subscribe("signals",v=>signals.push(v.signal_revision));
  controller.subscribe("execution",v=>executions.push(v.execution_revision));
  controller.subscribe("valuation",v=>values.push(v.valuation_revision));
  const value={valuation_revision:"a".repeat(64),valuation_engine_generation:"c".repeat(32),
    valuation_state_revision:12,history_revision:"d".repeat(16)};
  controller.accept(notice(value));
  controller.accept(notice({...value, valuation_state_revision:13, observed_monotonic_ms:101}));
  controller.accept(notice({...value, execution_revision:"d".repeat(64), observed_monotonic_ms:102}));
  controller.accept(notice({...value, execution_revision:"d".repeat(64), valuation_revision:"e".repeat(64),
    valuation_state_revision:14, history_revision:"e".repeat(16), observed_monotonic_ms:103}));
  assert.equal(signals.length,1);
  assert.equal(executions.length,2);
  assert.deepEqual(values,["a".repeat(64),"e".repeat(64)]);
  assert.throws(()=>controller.accept(notice({...value, history_revision:"bad"})));
});

test("an arbitrary notification burst coalesces behind, never cancels, a running read",async()=>{
  let release, count = 0;
  const first = new Promise(resolve=>{release=resolve;});
  const run = api.latestTask(async()=>{count+=1;if(count===1)await first;});
  const pending = run();
  await Promise.resolve();
  for(let i=0;i<1000;i++)assert.equal(run(),pending);
  assert.equal(count,1);
  release();
  await pending;
  assert.equal(count,2);
  await run();
  assert.equal(count,3);
});

test("a failed read does not deadlock or discard a queued newer revision",async()=>{
  let release, count=0;
  const first=new Promise(resolve=>{release=resolve;});
  const run=api.latestTask(async()=>{count+=1;if(count===1){await first;throw Error("old failed");}});
  const pending=run();await Promise.resolve();run();release();await pending;
  assert.equal(count,2);
});

test("one shared subscription and an older HTTP fallback cannot rewind an SSE notice",async()=>{
  let receiver,reconcile,resolveRead,connections=0;
  const arrivals=[];
  const controller=api.createController({createFetch:()=>()=>new Promise(resolve=>{resolveRead=resolve;}),
    readJsonResponse:async value=>value,
    subscribeRevisions:(path,receive,fallback,options)=>{
      assert.equal(options.reconcileOnDisconnect,true);
      assert.equal(path,"api/updates?notifications=1");connections+=1;receiver=receive;reconcile=fallback;return{dispose(){}};
    }});
  controller.subscribe("signals",(_notice,arrival)=>arrivals.push(arrival));
  controller.start();controller.start();assert.equal(connections,1);
  const pending=reconcile();
  receiver(notice({observed_monotonic_ms:102}),{transport:"sse"});
  resolveRead(notice({observed_monotonic_ms:101,signal_revision:"e".repeat(64)}));
  await pending;
  assert.equal(controller.getSnapshot().observed_monotonic_ms,102);
  assert.deepEqual(arrivals.map(row=>row.transport),["sse"]);
  assert.ok(Number.isFinite(Date.parse(arrivals[0].received_at)));
  const fallback=reconcile();
  resolveRead(notice({observed_monotonic_ms:103,signal_revision:"e".repeat(64)}));
  await fallback;
  assert.deepEqual(arrivals.map(row=>row.transport),["sse","poll"]);
  controller.dispose();
});
