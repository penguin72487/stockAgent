import test from "node:test";
import assert from "node:assert/strict";
import view from "../services/tw_day_trade_dashboard/research-visuals.js";

const line=(label,values)=>({label,series:values.map(([date,value])=>({date,value}))});
const d=["2026-11-19","2026-11-20","2026-11-23"];

test("all sectors share the actual end date and both endpoints; absent is not zero",()=>{
  const m=view.sectorMatrix([line("a",[[d[0],100],[d[1],120],[d[2],150]]),line("b",[[d[0],100],[d[1],110]])],[1,2,60]);
  assert.deepEqual(m.columns.map(c=>c.start),[d[1],d[0]]);assert.deepEqual(m.rows[0].values,[25,50]);assert.deepEqual(m.rows[1].values,[null,null]);
});
test("conflicting duplicates and zero starting index are not tradable returns",()=>{
  const m=view.sectorMatrix([line("a",[[d[0],1],[d[0],2],[d[0],2],[d[1],3]]),line("b",[[d[0],0],[d[1],3]])],[1]);
  assert.deepEqual(m.rows.map(x=>x.values),[[null],[null]]);
});
test("holder totals and adjustments are not tiers, and missing differs from unchanged",()=>{
  assert.deepEqual(view.tierRows({tiers:[{level:0},{level:1,pct:0},{level:16},{level:17}]}).map(x=>x.pct),[0]);
  assert.notEqual(view.signClass(null),view.signClass(0));
});

test("risk charts use numeric strikes and do not replace missing/conflicting sensitivities",()=>{
  const chain=view.strikeSeries([
    {right:"P",strike:101,gamma:.000002,rho:0},
    {right:"C",strike:90,gamma:.000003},
    {right:"C",strike:90,gamma:.000004},
    {right:"C",strike:100,theta:-.7},
    {right:"C",strike:100,theta:-.7},
  ],["gamma","theta","rho"]);
  assert.deepEqual(chain.map(p=>p.strike),[90,100,101]);
  assert.equal(chain[0].values.get("C/gamma"),null);
  assert.equal(chain[1].values.get("C/theta"),-.7);
  assert.equal(chain[2].values.get("P/rho"),0);
  assert.equal(chain[2].values.get("P/gamma"),.000002);
});
