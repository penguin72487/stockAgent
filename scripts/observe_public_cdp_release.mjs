// Observe the existing CDP browser; never navigate or refetch a missed response.
import {createHash} from 'node:crypto';

export function createReleaseCapture(url, paths, send) {
  const base = new URL(url), wanted = new Set(paths), assets = {}, queries = {}, reasons = new Set();
  const pending = new Map(), hashing = new Set(), versions = new Set(), api = new Set();
  let shell = [], loader = null, count = 0;
  function network(msg) {
    if (!wanted.size) return;
    const p = msg.params;
    if (msg.method === 'Network.responseReceived') {
      const addr = new URL(p.response.url);
      if (addr.origin !== base.origin) return;
      const h = {};
      for (const [k,v] of Object.entries(p.response.headers || {})) {
        const key = k.toLowerCase();
        if (key === 'x-stockagent-public-version' || key === 'x-stockagent-ui-version') h[key] = v;
      }
      const identity = [h['x-stockagent-public-version'] ?? null,h['x-stockagent-ui-version'] ?? null];
      if (p.type === 'Document' && addr.href === url) {
        if (loader !== null || p.response.status !== 200) reasons.add('mixed_or_invalid_document');
        shell = identity; loader = p.loaderId;
      } else if (['Script','Stylesheet'].includes(p.type) && wanted.has(addr.pathname)) {
        if (++count > 128 || p.response.status !== 200) reasons.add('asset_count_or_status');
        else pending.set(p.requestId, [addr.pathname,addr.search.slice(1),p.loaderId]);
      } else if (['published-signals','status','live-snapshot','positions'].some(e => addr.pathname === base.pathname+'api/'+e)
          && p.response.status === 200) {
        if (p.loaderId !== loader) reasons.add('api_in_other_document');
        api.add(addr.pathname.split('/').at(-1));
        if (versions.size < 8) versions.add(JSON.stringify(identity)); else reasons.add('too_many_api_generations');
      }
    } else if (msg.method === 'Network.loadingFinished' && pending.has(p.requestId)) {
      const [path,query,id] = pending.get(p.requestId); pending.delete(p.requestId);
      if (id !== loader || p.encodedDataLength > 4194304) { reasons.add('asset_document_or_size'); return; }
      // Hash the browser's retained response when it arrives (normally before market open).
      // Its bytes are never written to the receipt; resolution does not delay paint events.
      const job = send('Network.getResponseBody',{requestId:p.requestId}).then(reply => {
        if (typeof reply.result?.body !== 'string') throw Error('not_retained');
        const bytes = Buffer.from(reply.result.body, reply.result.base64Encoded ? 'base64' : 'utf8');
        if (bytes.length > 4194304) throw Error('oversize');
        const digest = createHash('sha256').update(bytes).digest('hex');
        if (Object.hasOwn(assets,path) && (assets[path] !== digest || queries[path] !== query)) reasons.add('mixed_asset_generation');
        assets[path] = digest; queries[path] = query;
      }).catch(() => reasons.add('asset_body_unreadable')).finally(() => hashing.delete(job));
      hashing.add(job);
    }
  }
  async function finish(meta, documentId, nav) {
    if (!loader || loader !== documentId || pending.size) reasons.add('document_assets_incomplete');
    let timer;
    if (hashing.size) {
      try { await Promise.race([Promise.all([...hashing]), new Promise(resolve => {
        timer = setTimeout(() => {reasons.add('asset_hash_timeout');resolve();},2000); })]); }
      finally {clearTimeout(timer);}
    }
    return {shell, api_versions:[...versions].map(v => JSON.parse(v)), api_endpoints:[...api].sort(),
      meta_ui:meta, document_id:documentId, navigations:nav, assets, queries, reasons:[...reasons]};
  }
  return {network,finish};
}
