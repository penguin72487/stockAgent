import test from 'node:test';
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {createReleaseCapture} from '../scripts/observe_public_cdp_release.mjs';

const origin='https://dashboard.invalid', base=origin+'/tw-day-trade/', path='/dashboard-core.js';
const headers={'X-StockAgent-Public-Version':'v1','x-stockagent-ui-version':'ui'};
for (const scenario of ['valid','cached-body-unavailable','wrong-loader','different-document','wrong-origin','api-mixed','repeated-body']) {
  test(`actual CDP response capture: ${scenario}`,async () => {
    let body='first', calls=0;
    const tap=createReleaseCapture(base,[path],async (method,params)=>{
      assert.equal(method,'Network.getResponseBody'); assert.ok(params.requestId); calls++;
      return scenario==='cached-body-unavailable' ? {error:{}} : {result:{body,base64Encoded:false}};
    });
    const incoming=(url,type,requestId,loaderId='doc',h=headers)=>tap.network({method:'Network.responseReceived',
        params:{requestId,loaderId,type,response:{status:200,url,headers:h}}});
    incoming(base,'Document','main');
    incoming(base+'api/published-signals','Fetch','signals'); incoming(base+'api/status','Fetch','status');
    if(scenario==='api-mixed') incoming(base+'api/status','Fetch','new','doc',{});
    incoming((scenario==='wrong-origin'?'https://other.invalid':origin)+path+'?v=abc','Script','script',scenario==='wrong-loader'?'other':'doc');
    const finished=id=>tap.network({method:'Network.loadingFinished',params:{requestId:id,encodedDataLength:5}});
    finished('script');
    if (scenario==='repeated-body') {await new Promise(resolve=>setImmediate(resolve));body='other';incoming(origin+path+'?v=abc','Script','second');finished('second');}
    const result=await tap.finish('ui',scenario==='different-document'?'other':'doc',0);
    if (scenario==='valid') {
      assert.equal(calls,1);assert.deepEqual(result.shell,['v1','ui']);assert.deepEqual(result.api_endpoints,['published-signals','status']);
      assert.equal(result.assets[path],createHash('sha256').update('first').digest('hex'));assert.equal(result.queries[path],'v=abc');
      assert.deepEqual(result.reasons,[]);
    } else if(scenario==='cached-body-unavailable') assert.ok(result.reasons.includes('asset_body_unreadable'));
    else if(scenario==='wrong-loader') {assert.equal(calls,0);assert.ok(result.reasons.includes('asset_document_or_size'));}
    else if(scenario==='different-document') assert.ok(result.reasons.includes('document_assets_incomplete'));
    else if(scenario==='wrong-origin') {assert.equal(calls,0);assert.ok(!Object.hasOwn(result.assets,path));}
    else if(scenario==='api-mixed') assert.equal(result.api_versions.length,2);
    else assert.ok(result.reasons.includes('mixed_asset_generation'));
  });
}
