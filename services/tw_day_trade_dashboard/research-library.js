"use strict";
/* Reading mode owns lazy work; the shared dashboard owns preferences. */
((win)=>{
  const doc=win.document,main=doc?.querySelector("main.research-main");
  if(!main)return;
  const preferences=win.StockAgentDashboard?.disclosures,known=new WeakSet();
  preferences?.migrateResearch("stockagent.research.read.v1."+doc.body.dataset.researchPage);
  let fallbackOpen=true;
  const visible=el=>el.isConnected&&!doc.hidden&&!el.closest("details:not([open]),[hidden]");
  const waiting=new Map(),queued=new Set();let inFlight=0,frame=0;
  const io=win.IntersectionObserver?new win.IntersectionObserver(entries=>{
    for(const {target,isIntersecting} of entries){if(isIntersecting)queued.add(target);else queued.delete(target);}pump();
  },{rootMargin:"420px 0px"}):null;
  function drop(el){io?.unobserve(el);waiting.delete(el);queued.delete(el);el.removeAttribute("data-read-watch");}
  function pump(){if(frame||doc.hidden)return;frame=win.requestAnimationFrame(()=>{
    frame=0;let drawn=0,continuePaint=false;
    const ordered=[...queued].map(el=>[el,el.getBoundingClientRect()]).sort((a,b)=>
      Math.max(0,a[1].top-win.innerHeight,-a[1].bottom)-Math.max(0,b[1].top-win.innerHeight,-b[1].bottom));
    for(const [el,r] of ordered){
      const task=waiting.get(el);if(!task||!el.isConnected){drop(el);continue;}
      if(!visible(el))continue;
      if(io&&(r.bottom < -421||r.top>win.innerHeight+421)){queued.delete(el);continue;}
      if(task.local?drawn>=2:inFlight>=3){if(task.local)continuePaint=true;continue;}
      drop(el);if(task.local)drawn++;else inFlight++;
      Promise.resolve().then(()=>visible(el)?task.fn():el.isConnected?near(el,task.fn,task.local):undefined)
        .catch(e=>win.console.error("research section failed",e?.name)).finally(()=>{if(!task.local)inFlight--;pump();});
    }
    if(continuePaint)pump();
  });}
  function near(el,fn,local=false){if(!el)return ()=>{};drop(el);waiting.set(el,{fn,local});el.dataset.readWatch="";
    if(io)io.observe(el);else{queued.add(el);pump();}return ()=>drop(el);}
  const paintNear=(el,fn)=>near(el,fn,true);
  function bind(el,key=el.id){
    if(known.has(el))return el;
    if(!key)return el;
    el.dataset.readKey=key;known.add(el);
    if(preferences)preferences.bind(el,"read/"+key,true);else el.open=fallbackOpen;
    el.addEventListener("toggle",()=>{
      if(el.isConnected&&el.open)pump();
    });return el;
  }
  function group(key,title,css="rs-group"){
    const el=doc.createElement("details"),s=doc.createElement("summary"),body=doc.createElement("div");
    el.className=css;s.textContent=title;body.className="rs-body";el.append(s,body);bind(el,key);return {el,body,summary:s};
  }
  function reveal(el){
    if(!el)return;
    revealAncestors(el);
    const focus=el.tagName==="DETAILS"?el.querySelector(":scope > summary"):null;
    focus?.focus({preventScroll:true});el.scrollIntoView({block:"start",behavior:"instant"});pump();
  }
  function revealAncestors(el){
    if(preferences)preferences.reveal(el);
    else for(let p=el;p&&p!==main;p=p.parentElement)if(p.tagName==="DETAILS")p.open=true;
  }
  function all(open){
    if(preferences)preferences.setGroup("read",open);
    else{fallbackOpen=open;for(const el of main.querySelectorAll("details"))el.open=open;}
    pump();
  }
  // For long in-memory tables the browser mounts subsequent rows as they enter
  // the reading window; raw provider pages remain explicit, version-bound ranges.
  function chunks(host,items,paint,size=48,done=()=>{}) {
    if(!items.length){done();return;}let off=0;
    function append(){
      if(!host.isConnected)return;
      const start=off;off=Math.min(items.length,off+size);paint(items.slice(start,off),start);
      if(off<items.length){const sentinel=doc.createElement("div");sentinel.className="rs-sentinel";
        sentinel.textContent="向下閱讀其餘 "+(items.length-off)+" 筆";host.append(sentinel);
        paintNear(sentinel,()=>{sentinel.remove();append();});}else done();
    }
    // A decoded request must not wait behind other sources' network slots
    // just to display its first local rows. Only continuation stays lazy.
    if(host.isConnected)append();else paintNear(host,append);
  }
  // A section remains the same anchor and ARIA heading; inputs stay outside
  // the summary, so manipulating a date never accidentally collapses a group.
  for(const s of main.querySelectorAll(":scope > section.panel[id]")){
    const title=s.querySelector("h2");if(!title)continue;
    const parts=[...s.childNodes],g=group("section/"+s.id,"","rs-major"),eyebrow=s.querySelector(".research-index");
    if(eyebrow)g.summary.append(eyebrow);g.summary.append(title);
    for(const part of parts)if(part!==title&&part!==eyebrow)g.body.append(part);
    s.append(g.el);
  }
  const toolbar=doc.getElementById("reading-controls");
  if(toolbar){const l=doc.createElement("label"),s=doc.createElement("select");l.className="rs-locator";l.append("快速定位",s);
    s.add(new Option("跳至分類…",""));for(const panel of main.querySelectorAll(":scope > section.panel[id]")){
      const h=panel.querySelector("h2");if(h)s.add(new Option(h.textContent,panel.id));}
    s.addEventListener("change",()=>{const target=doc.getElementById(s.value);if(target)reveal(target.firstElementChild);s.value="";});toolbar.prepend(l);}
  toolbar?.querySelector("[data-read-all]")?.addEventListener("click",()=>all(true));
  toolbar?.querySelector("[data-read-none]")?.addEventListener("click",()=>all(false));
  main.querySelectorAll("details[id]").forEach(e=>bind(e));
  new MutationObserver(records=>{
    for(const r of records){
      for(const n of r.removedNodes)if(n.nodeType===1&&!n.isConnected){
        if(waiting.has(n))drop(n);
        for(const e of n.querySelectorAll("[data-read-watch]"))drop(e);
      }
    }
  }).observe(main,{childList:true,subtree:true});
  main.addEventListener("click",e=>{const a=e.target.closest?.('a[href^="#"]');
    if(a&&!e.ctrlKey&&!e.metaKey){const t=doc.getElementById(a.hash.slice(1));if(t)revealAncestors(t.matches("section")?t.firstElementChild:t);}});
  doc.addEventListener("visibilitychange",pump);
  win.StockAgentResearchReading={bind,group,near,paintNear,drop,reveal,all,chunks,visible};
})(window);
/* One read-only, versioned source explorer for both native research pages.
   No provider calls, client-supplied paths/SQL, model work or brokerage IO. */
(() => {
  const D=window.StockAgentDashboard;
  if (!D || !document.getElementById("research-library")) return;
  const $=id=>document.getElementById(id);
  const node=(tag,text,cls)=>{const n=document.createElement(tag); if(text!=null)n.textContent=text;if(cls)n.className=cls;return n;};
  const hint=t=>node("p",t,"research-note");
  const label=(t,control)=>{const l=node("label",t);l.append(control);return l;};
  const button=(t,fn)=>{const b=node("button",t,"secondary");b.type="button";b.addEventListener("click",fn);return b;};
  const select=(items,fn)=>{const n=node("select"); for(const [val,t] of items)n.add(new Option(t,val));n.addEventListener("change",fn);return n;};
  const field=(kind,value="")=>{const n=node("input");n.type=kind;n.value=value;return n;};
  const wrap=(...kids)=>{const n=node("div",null,"research-controls rl-controls");n.append(...kids);return n;};
  const tables=t=>{const n=node("div",null,"rl-scroll");n.tabIndex=0;n.setAttribute("aria-label","資料明細，可用鍵盤捲動");n.append(t);return n;};
  const safeLink=(title,url)=>{try{const u=new URL(url);if(u.protocol!=="https:" || u.username||u.password)throw Error();
    const a=node("a",title);a.href=u.href;a.target="_blank";a.rel="noopener noreferrer";a.referrerPolicy="no-referrer";return a;}catch{return node("span",title);}};
  const display=v=>v==null?"—":typeof v==="number"?D.formatNumber(v,{maximumFractionDigits:2}):Array.isArray(v)?v.join("、"):
    typeof v==="boolean"?(v?"是":"否"):typeof v==="object"?"—":String(v);
  const finite=v=>typeof v==="number"&&Number.isFinite(v);
  const stamp=new Intl.DateTimeFormat("zh-TW",{timeZone:"Asia/Taipei",year:"numeric",month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",hourCycle:"h23"});
  const receiptTime=value=>typeof value==="string"&&/(Z|[+-]\d{2}:\d{2})$/.test(value)&&Number.isFinite(Date.parse(value))?stamp.format(new Date(value)):value;
  const versionClock=new Intl.DateTimeFormat("zh-TW",{timeZone:"Asia/Taipei",year:"numeric",month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit",hourCycle:"h23"});
  async function request(q,slot,api="research-library"){
    // The private broker archive proves its source before decoding. Keep the
    // original cold read alive; do not start a second scan just because it is slow.
    let resp;
    try{resp=await D.fetchWithTimeout("/tw-day-trade/api/"+api+"?"+new URLSearchParams(q),
      {signal:slot.signal,timeoutMs:q.topic==="branches"?90000:45000});}
    catch(e){if(!slot.signal.aborted){e.readRetryable=true;e.readFailure=e.name==="TimeoutError"?"deadline":"transport";}throw e;}
    try{return await D.readJsonResponse(resp);}
    catch(e){e.readFailure="http-"+resp.status;e.readRetryable=!slot.signal.aborted&&(resp.status===408||resp.status===429||resp.status>=500||
      (resp.ok&&["TimeoutError","AbortError","TypeError"].includes(e.name)));
      throw e;}
  }
  const state={verified:"已核對來源",posthoc:"事後觀測",observed:"有觀測",available:"有觀測",partial:"部分資料可核對",not_observed:"此範圍無已核對觀測",
    unavailable:"來源暫不可核對",source_unavailable:"無法核對來源檔",source_changed:"來源已換版，請重新選擇",owner_only:"僅限本人",
    field_not_displayable:"此欄位不是可展示的研究數值",search_continues:"本批無符合列，可往下繼續",no_symbol_axis:"來源無股票代號軸",
    no_date_axis:"來源沒有可用的日期欄",redirected_member:"來源路徑尚未獲准",selection_changed:"原選擇已更換",
    receipt_mismatch:"原檔與取得收據不符",receipt_unavailable:"缺少可驗證的取得收據",cold_unavailable:"資料尚在冷儲層，本機無法讀取",
    member_missing:"目前版本沒有這份資料",unsupported_storage:"此封存格式尚不可讀"};
  const keys={date:"日期",period:"觀察期",source_time:"來源時間",observed_at:"取得時間",publisher:"媒體",symbols:"股票代號",value:"數值",
    label:"名稱",unit:"單位",series:"序列／到期別",model:"模型",strike:"履約價",right:"買／賣權",product:"商品",expiry:"結算日",contract:"合約",
    volume:"成交量",source_date:"資料日",date_basis:"日期定義",type:"類型",description:"內容",kind:"類別",close:"收盤價"};
  // Non-authoritative discovery only: match registered source IDs/labels. A
  // search hit is neither a data permission nor a claim of field coverage.
  const relatedSources={calendar:/holiday|calendar|release.date|dividend|除權|休市|股利/,news:/news|新聞|公告|cnyes/,
    institutions:/institut|foreign.invest|法人|投信/,sectors:/sector|industry|industries|index|產業|類股/,macro:/macro|cbc_|dgbas|mof_|經濟|匯率|利率/,
    futures_night:/futur|taifex|期交所|期貨/,global_indices:/index|indice|yahoo|國際指數/,greeks:/option|txo|greek|權證|選擇權|週選|月選/,
    breadth:/breadth|daily.ohlcv|highlight|company|市場現況|漲跌/,branches:/broker|branch|分點/,holders:/holder|holding.share|shareholding|集保|持股分級/,
    etf_nav:/etf|淨值|折溢價/,etf_composition:/etf|基金|成分/,governance:/governance|mops|xbrl|director|board|治理|董事/,futures_oi:/futur|open.interest|未平倉|期貨/};
  const reasons={observed_holdings_not_complete_weights:"有持股明細，但權重或資產身分不足以還原整份組合。",no_verified_composition_in_period:"此期間未找到可驗證的持股揭露。",
    source_missing_or_unverified:"缺少原始資料，或未通過來源核對。",source_unverified_retry:"原檔暫時無法核對。",release_origin_unverified:"本頁有公告未能對回原件，未列入已驗證事件。",
    archive_source_unverified:"無法核對當前封存及其驗收版本。",archive_not_yet_verified_at_cutoff:"所選觀察時點尚無這份已驗收封存；可改選較近觀察日，再篩選歷史期間。",
    restart_query_for_new_generation:"來源已換版，請從所選期間重新讀取。"};
  const R=window.StockAgentResearchReading;
  const todayTaipei=()=>new Date(Date.now()+8*3600000).toISOString().slice(0,10);
  let ctx={},scope="",periodView=null,bounds={start:"",end:"",clock:"review",stockOnly:true},panels=[],archiveClose=()=>{},versionsKey="",refreshVersions=null,versionAbort=()=>{};
  const menuLoad=D.createLatestRequest();
  const helpers={$,D,node,hint,field,select,label,button,wrap,display,tables,request,state,finite,receiptTime,safeLink,reading:R,
    plainTable:(...args)=>ctx.plainTable(...args),timeChart:(...args)=>ctx.timeChart(...args)};
  const visuals=window.StockAgentResearchViews.create(helpers);
  function activePeriod(){const asof=bounds.clock==="then"?ctx.day:todayTaipei();return {...bounds,asof,
    last:bounds.end&&bounds.end<asof?bounds.end:asof};}
  function dateControls(){
    const where=$("research-period");
    if(periodView&&where){periodView.describe();return null;}
    const from=field("date",bounds.start),to=field("date",bounds.end),out=hint("");
    const form=node("form",null,"research-controls rs-period");
    const basis=select([["review","用目前已核對資料回顧"],["then","只看觀察日已知資料"]],commit);basis.value=bounds.clock;
    const stockScope=field("checkbox");stockScope.checked=bounds.stockOnly;stockScope.addEventListener("change",commit);
    function describe(){
      const p=activePeriod();out.textContent=(p.start||"最早可用")+" ～ "+(p.end||"最新可用")+" · "+
        (p.clock==="then"?"主題證據截止 "+p.asof+"；":"主題使用截至 "+p.asof+" 已核對資料；")+
        "原值以觀測期篩選，並非當時已知。上方的訊號觀察日獨立。";
    }
    function commit({applyNews=false}={}){
      if(from.value&&to.value&&from.value>to.value){from.setCustomValidity("起始日不能晚於終止日");from.reportValidity();from.setCustomValidity("");return;}
      const n={start:from.value,end:to.value,clock:basis.value,stockOnly:stockScope.checked};
      if(Object.keys(n).every(k=>n[k]===bounds[k])){
        if(applyNews&&(n.start||n.end))stockNews?.update(true);
        return;
      }
      const rangeChanged=n.start!==bounds.start||n.end!==bounds.end;
      const viewChanged=rangeChanged||n.clock!==bounds.clock;
      bounds=n;describe();if(viewChanged)for(const p of panels)p.reset();archiveClose.period?.(activePeriod());
      if(viewChanged){stockNews?.update(rangeChanged);ctx.onPeriod?.(activePeriod());}
    }
    // Form submission also works with Enter; do not execute commit twice.
    const submit=node("button","套用期間");submit.type="submit";
    form.addEventListener("submit",e=>{e.preventDefault();commit({applyNews:true});});
    form.append(label("觀測起始日",from),label("觀測終止日",to),submit,
      button("所有可用期間",()=>{from.value=to.value="";commit();stockNews?.select("history");}),
      button("近一年",()=>{const end=activePeriod().asof;from.value=new Date(Date.parse(end)-365*86400000).toISOString().slice(0,10);to.value=end;commit();}),
      label("資料時鐘",basis),...(ctx.page==="stock"?[label("原表優先顯示這檔",stockScope)]:[]));
    const block=node("div",null,"rs-period-box");block.append(node("h2","自訂觀測期間"),form,out);
    out.setAttribute("role","status");describe();if(where){where.replaceChildren(block);periodView={describe};return null;}
    return block;
  }
  const onscreen=el=>{const b=el.getBoundingClientRect();return R.visible(el)&&b.bottom>=-400&&b.top<=innerHeight+400;};
  const cleanKey=s=>encodeURIComponent(s||"default");
  function chip(text,target){
    const a=node("a",text,"rs-jump");a.href="#"+target.id;a.addEventListener("click",e=>{
      if(e.metaKey||e.ctrlKey)return;e.preventDefault();R.reveal(target);
    });return a;
  }
  function rawTable(headers,items,host) {
    if(!items.length)return;
    const shell=node("div",null,"rs-table"),table=ctx.plainTable(headers,[]),body=table.tBodies[0];
    if(headers.length>5)table.classList.add("rs-stack");
    shell.append(table);host.append(shell);
    return new Promise(done=>R.chunks(shell,items,part=>{for(const row of part){const tr=body.insertRow();
      row.forEach((v,j)=>{const cell=tr.insertCell();cell.dataset.label=headers[j];if(v instanceof Node)cell.append(v);else cell.textContent=v??"—";});}},48,done));
  }
  function eventList(rows,host){
    const stream=node("div"),ol=node("ol",null,"rl-feed");stream.append(ol);host.append(stream);
    return new Promise(done=>R.chunks(stream,rows,part=>{for(const row of part){
      const li=node("li");li.append(node("time",row.source_time||row.date||row.event_date||"日期未核對"),
        row.url?safeLink(row.label||row.title,row.url):node("strong",row.label||row.title||row.description||row.event||"事件"),
        node("small",[row.publisher,row.symbols?.join("、"),row.note,row.observed_at?"取得 "+receiptTime(row.observed_at):null].filter(Boolean).join(" · ")));
      if(row.observed_at)li.lastChild.title=row.observed_at;ol.append(li);
    }},20,done));
  }
  function mountStockNews(){
    const host=$("stock-news-timeline");
    if(!host)return null;
    const status=$("stock-news-status"),feed=$("stock-news-items"),next=$("stock-news-next"),slot=D.createLatestRequest();
    const today=$("stock-news-today"),history=$("stock-news-history"),period=$("stock-news-period");
    const singleDayLabel=()=>bounds.clock==="then"?"觀察日":"今天";
    const clocks={source_local_unverified:"發稿時區未核實",date_only:"只有來源日期",
      metadata_date_not_verified_publication:"中繼資料日期，非發布日證明",naive_timezone_unverified:"發稿時區未核實"};
    const taipeiTime=value=>{
      if(typeof value!=="string"||!/(?:Z|[+-]\d{2}:?\d{2})$/.test(value))return null;
      const ms=Date.parse(value.replace(" ","T"));
      return Number.isFinite(ms)?versionClock.format(ms)+" UTC+8":null;
    };
    let view="today",filter=null,signature="",count=0,busy=false;
    const admitted=new Set();
    function reset(){
      slot.abort();R.drop(next);feed.replaceChildren();next.replaceChildren();admitted.clear();count=0;busy=false;
      host.dataset.newsStatus="waiting";status.textContent=filter?"捲動至此會自動讀取。":"請先選擇股票。";
      if(filter)R.near(next,()=>load());
    }
    function update(usePageRange=false){
      const p=activePeriod(),symbol=ctx.symbol;
      if(usePageRange)view=p.start||p.end?"custom":"history";
      if(today)today.textContent=singleDayLabel();
      today?.setAttribute("aria-pressed",String(view==="today"));
      history?.setAttribute("aria-pressed",String(view==="history"));
      const range=view==="today"?(p.asof||singleDayLabel()):view==="custom"?
        (p.start||"最早")+" ～ "+(p.last||"最新"):"所有可用日期";
      if(period)period.textContent=range+" · 台北時間（UTC+8）";
      const start=view==="today"?p.asof:view==="custom"?p.start:null;
      const end=view==="today"?p.asof:view==="custom"&&p.end?p.last:null;
      const q=ctx.page==="stock"&&/^[0-9]{4,6}[A-Z]?$/.test(symbol||"")&&p.asof?
        {kind:"stock_news",symbol,asof:p.asof,...(start?{start}:{}),...(end?{end}:{})}:null;
      const key=JSON.stringify(q);if(signature===key)return;
      signature=key;filter=q;reset();
    }
    async function load(cursor=null){
      if(!filter||busy||admitted.has(cursor))return;
      const q=filter;
      if(q.start&&q.start>(q.end||q.asof)){
        status.textContent="所選期間晚於可用觀察時點。";host.dataset.newsStatus="not_observed";return;
      }
      busy=true;const call=slot.begin();
      const current=()=>call.isCurrent()&&filter===q;
      const retry=button("重試這一批",()=>load(cursor));
      next.replaceChildren(hint("正在讀取新聞…"));
      if(!cursor)host.dataset.newsStatus="loading";
      try{
        const r=await request(cursor?{...q,cursor}:q,call);if(!current())return;
        const allowed=new Set(["verified","partial","not_observed","source_changed","unavailable"]);
        if(r.contract!=="tw_stock_news_v1"||r.symbol!==q.symbol||r.asof!==q.asof||
           (r.start||"")!==(q.start||"")||(r.end||"")!==(q.end||"")||!allowed.has(r.status)||
           !Array.isArray(r.items)||!Array.isArray(r.sources)||r.items.some(x=>typeof x?.title!=="string")||
           (r.next_cursor&&(!r.items.length||r.next_cursor===cursor||admitted.has(r.next_cursor))))throw Error("stock news scope");
        host.dataset.newsStatus=r.status;
        if(r.status==="unavailable")throw Error("news sources unavailable");
        if(r.status==="source_changed"){
          status.textContent="新聞索引已有新版；保留上方已讀內容。";
          next.replaceChildren(button("讀取新版",reset));return;
        }
        admitted.add(cursor);
        const sources=new Map(r.sources.map(x=>[x.key,x]));
        const partial=r.status==="partial";
        count+=r.items.length;
        const availability=partial?" · 部分來源尚未核對": "";
        status.textContent=count?"已顯示 "+display(count)+" 則"+availability:
          partial?"已可讀來源中沒有符合新聞 · 部分來源尚未核對":
          (view==="today"?singleDayLabel():"此期間")+"沒有收錄與 "+q.symbol+" 明確關聯的新聞。";
        const items=r.items.map(x=>({
          label:x.title,date:x.date,publisher:x.publisher,url:x.url,
          source_time:x.clock_basis==="source_timezone_aware"?taipeiTime(x.source_time):null,
          observed_at:taipeiTime(x.observed_at),
          note:[sources.get(x.source)?.label,clocks[x.clock_basis]].filter(Boolean).join(" · "),
        }));
        next.replaceChildren();
        const materialized=items.length?eventList(items,feed):Promise.resolve();
        if(r.next_cursor){
          const more=button("讀取下一批新聞",()=>load(r.next_cursor));
          next.append(more,hint("繼續往下捲會自動讀取。"));
          materialized.then(()=>{if(filter===q&&more.isConnected)R.near(next,()=>load(r.next_cursor));});
        }else if(count)next.append(hint("已讀完所選期間目前可核對的新聞。"));
      }catch(e){if(current()){
        host.dataset.newsStatus="unavailable";
        if(!count)status.textContent="新聞暫時無法讀取。";
        next.replaceChildren(retry);
      }}
      finally{if(current())busy=false;call.finish();}
    }
    function select(range){view=range;update();}
    today?.addEventListener("click",()=>select("today"));
    history?.addEventListener("click",()=>select("history"));
    // A tab left open across Taipei midnight moves the default forward, but
    // an explicit historical range remains where the reader left it.
    D.scheduleRefresh(()=>{if(view==="today")update();},{intervalMs:60000,immediate:false});
    return {update,select};
  }
  const stockNews=mountStockNews();
  function rawPage(host,s,r) {
    if(Array.isArray(s.days))host.classList.add("rs-option-values");
    const batches=[];
    for(const [rows,upcoming] of [[s.upcoming||[],true],[s.rows||[],false]]){
      if(!rows.length)continue;if(upcoming)host.append(node("h4","已公布的後續行事曆"));
      if(r.view==="events"&&!s.columns)batches.push(eventList(rows,host));
      else{const cols=s.columns||[...new Set(rows.flatMap(Object.keys))].filter(k=>k!=="url").map(k=>({key:k,label:keys[k]||k}));
        batches.push(rawTable(cols.map(x=>x.label+(x.unit?" ("+x.unit+")":"")),rows.map(x=>cols.map(c=>
          c.exact&&finite(x[c.key])?String(x[c.key]):display(x[c.key]))),host));}
    }
    if(Array.isArray(s.series)){
      const raw=s.series.flatMap(x=>(x.series||[]).map(p=>[x.label||x.title||x.key,p.period||p.date,display(p.value),x.unit||"—",p.observed_at||"—"]));
      if(raw.length){host.append(node("h4","本批 "+display(raw.length)+" 個序列觀測"));batches.push(rawTable(["序列","觀察期","值","單位","取得時間"],raw,host));}
    }
    return Promise.all(batches);
  }
  // Each simultaneously visible topic, origin and instrument owns its own
  // request, cursor, and retry. A slow source never cancels its neighbour.
  function glance(section,meta){
    const latest=xs=>(xs||[]).reduce((a,x)=>!a||String(x.date||x.period||"")>String(a.date||a.period||"")?x:a,null);
    const r=latest(section.rows),ss=section.summary;
    if(meta.key==="breadth"&&r)return (section.rows||[]).filter(x=>x.date===r.date).map(x=>x.label+" 漲 "+display(x.advances)+"／跌 "+display(x.declines)).join(" · ");
    if(ss?.holdings_date)return ss.holdings_date+" · "+display(ss.holding_count)+" 個部位；已揭露權重 "+(finite(ss.observed_weight_pct)?display(ss.observed_weight_pct)+"%":"未核對");
    if(meta.key==="branches"&&r){const x=(section.rows||[]).filter(x=>x.date===r.date&&finite(x.net))
      .reduce((a,b)=>!a||Math.abs(b.net)>Math.abs(a.net)?b:a,null);
      if(x)return r.date+" · 本批 "+(x.broker||x.broker_id)+" 淨 "+(x.net>0?"+":"")+display(x.net)+"（來源原單位）";}
    if(meta.key==="governance"&&r){const c=(section.columns||[]).find(c=>c.key!=="date"&&r[c.key]!=null);if(c)return r.date+" · "+c.label+"："+display(r[c.key]);}
    if(meta.key==="futures_oi"&&r&&finite(r.open_interest))return [r.date,r.product,r.contract_month,"未平倉 "+display(r.open_interest)+" 口"].filter(Boolean).join(" · ");
    if(meta.key==="liquidations")return r? "所選期間 "+display(section.event_count)+" 件公開個案；全市場總量未知" : section.status==="unavailable"?"證據索引尚不可用；全市場總量未知":"此期間無已核對個案；全市場總量未知";
    if(meta.key==="news"&&r)return (r.date||"日期未核對")+" · 本批 "+display(section.rows.length)+" 則標題";
    if(r?.label&&meta.view==="events")return (r.date||"")+" · "+r.label;
    if(r&&section.columns){const c=section.columns.find(x=>x.kind==="number"&&finite(r[x.key]));if(c)return [r.date,c.label,display(r[c.key])+(c.unit?" "+c.unit:"")].filter(Boolean).join(" ");}
    if(r&&finite(r.value))return [r.date,meta.key==="greeks"?(r.unit||"Delta"):r.label||r.product,display(r.value),meta.key==="greeks"?"":r.unit].filter(Boolean).join(" ");
    let choice=null;
    if(Array.isArray(section.series))for(const line of section.series){if(!Array.isArray(line.series))continue;
      const point=latest(line.series.filter(p=>finite(p.value)));
      if(point&&(!choice||String(point.date||point.period||"")>String(choice.point.date||choice.point.period||"")))choice={line,point};
    }
    if(choice){const {line,point}=choice;return [line.label||line.key,point.period||point.date,display(point.value)+(line.unit?" "+line.unit:"")].filter(Boolean).join(" ");}
    return reasons[section.reason]||state[section.status]||section.status;
  }
  function panel(meta,variant,title,group,rawGroup,register,preview=null){
    const slot=D.createLatestRequest(),first=group.body,raw=rawGroup.body,owner=scope;
    let busy=false,read=false,stamp="",lastAt=0,compare="",later=[],epoch=0,next=null,more=null,chartNav=null,plots=null,paged=false;
    let failures=0,retryId=0,retryTimer=0,retryPending=false,blocked=false;
    const current=()=>owner===scope&&group.el.isConnected;
    function clearRetry(){clearTimeout(retryTimer);retryPending=false;++retryId;}
    function ready(){if(!read&&!busy&&!retryPending&&!blocked&&current())return load();}
    function retryVisible(cursor,quiet){
      retryPending=true;const id=retryId;
      retryTimer=setTimeout(()=>{
        if(id!==retryId||!current())return;
        const run=()=>{if(id===retryId&&!busy&&current())return load(cursor,quiet);};
        if(cursor){if(more?.isConnected)R.near(more,run);if(chartNav?.isConnected)R.near(chartNav,run);return;}
        R.near(first,run);R.near(raw,run);
        if(preview)R.near(preview,()=>{if(R.visible(group.el))return run();});
      },failures===1?900:3500);
    }
    function watch(){
      // This bounded, in-memory case read (one small response per period)
      // should not wait behind archive scans in the shared scroll queue.
      if(meta.key==="liquidations"&&R.visible(first)){void ready();return;}
      R.near(first,ready);
      R.near(raw,ready);
      if(preview)R.near(preview,()=>{if(R.visible(group.el))return ready();preview.textContent="此分類已收合";});
    }
    function reset(){slot.abort();clearRetry();failures=0;++epoch;busy=read=paged=blocked=false;stamp="";later=[];next=null;more=chartNav=plots=null;
      first.dataset.readStatus="waiting";delete first.dataset.readFailure;delete first.dataset.sourceStatus;
      first.replaceChildren(hint("捲動至此會自動讀取。"));raw.replaceChildren(hint("捲動至此會自動讀取明細。"));if(preview)preview.textContent="等候來源觀測";watch();}
    function advance(cursor){
      if(busy||!cursor||later.includes(cursor))return;
      if(more)more.disabled=true;return load(cursor);
    }
    async function load(cursor=null,quiet=false){
      if(busy||!current())return;clearRetry();busy=true;lastAt=Date.now();const call=slot.begin(),generation=epoch;
      const valid=()=>call.isCurrent()&&generation===epoch&&current();
      const slow=setTimeout(()=>{if(valid()&&!cursor&&!read){first.dataset.readStatus="loading";
        first.replaceChildren(hint("仍在核對"+title+"的原始資料；這裡會自行顯示，可以先讀其他分類。"));}},8000);
      const p=activePeriod(),end=meta.key==="calendar"?(p.end||p.asof):p.last;
      const q={kind:"topic",scope:ctx.page,topic:meta.key,asof:p.asof,...(ctx.page==="stock"?{symbol:ctx.symbol}:{}),
        ...(p.start?{start:p.start}:{}),end,...(variant?{series:variant}:{}),...(compare?{compare}:{}),...(cursor?{cursor}:{})};
      function check(r){if(r.contract!=="tw_research_library_v1"||r.scope!==q.scope||r.topic!==q.topic||r.asof!==q.asof||
        (r.symbol||"")!==(q.symbol||"")||(r.start||"")!==(q.start||"")||r.end!==(q.end||q.asof)||r.sections?.length!==1)throw Error("scope");}
      try{
        if(q.start&&q.start>end){const message="所選期間晚於可用觀察時點；沒有可核對的觀測。";
          read=true;first.dataset.readStatus="ready";first.dataset.sourceStatus="not_observed";
          first.replaceChildren(hint(message));raw.replaceChildren(hint(message));if(preview)preview.textContent=message;return;}
        if(!cursor&&!read){first.dataset.readStatus="loading";first.replaceChildren(hint("正在核對"+title+"…"));}
        let r=await request(q,call);if(!valid())return;check(r);
        const seen=new Set();
        while(meta.key==="news"&&variant.startsWith("archive_")&&!document.hidden&&r.sections[0].status==="search_continues"&&r.sections[0].next_cursor&&
              seen.size<3&&(onscreen(first)||onscreen(raw))&&valid()){
          const onward=r.sections[0].next_cursor;if(seen.has(onward))throw Error("cursor");seen.add(onward);
          r=await request({...q,cursor:onward},call);if(!valid())return;check(r);
        }
        failures=0;blocked=false;delete first.dataset.readFailure;const s=r.sections[0],c=s.coverage||{},orig=s.origin||{},signature=JSON.stringify(s);
        if(!cursor&&read&&signature===stamp){first.querySelector(".rw-stale")?.remove();return;}
        if(cursor&&(s.status==="source_changed"||s.reason==="restart_query_for_new_generation")){
          paged=true;next=null;const note=hint("來源已換版；上方保留原先讀到的觀測，不與新版混接。");
          const restart=button("改讀新版",()=>{reset();void ready();});
          if(more?.parentElement)more.parentElement.replaceChildren(note,restart);else raw.append(note,restart);
          chartNav?.replaceChildren(hint(note.textContent),button("改讀新版",()=>{reset();void ready();}));
          more=null;return;
        }
        if(!cursor){
          read=true;stamp=signature;raw.replaceChildren();const content=node("div");
          if(meta.key==="etf_composition"){
            if((s.compare||"")!==compare)throw Error("comparison");
            const opts=[["","不比較"],...(s.available_compare||[]).map(x=>[x.key,x.key+" "+x.label])];
            if(compare&&!opts.some(([k])=>k===compare))opts.push([compare,compare+"（無同日揭露）"]);
            const sel=select(opts,()=>{compare=sel.value;reset();void ready();});sel.value=compare;content.append(label("比較同一持股日的 ETF",sel));
          }
          const source=hint("");source.append(safeLink(orig.label||s.source_label||r.label,orig.url||s.source_url));
          content.append(source,hint([state[s.status]||s.status,s.grain,c.source_start&&c.source_end?"來源 "+c.source_start+" ～ "+c.source_end:null,
            s.note,c.basis,reasons[s.reason]||s.reason].filter(Boolean).join(" · ")));
          if(r.view==="events"&&!s.columns){
            const sample=[...(s.upcoming||[]),...(s.rows||[])].slice(0,6);
            if(sample.length)eventList(sample,content);
          }
          plots=node("div",null,"rs-plots");content.append(plots);
          content.append(chip("往下看本主題原始明細",rawGroup.el));
          const links=wrap();if(relatedSources[meta.key])links.append(button("相關原始來源",()=>archiveClose.related?.(r.label,relatedSources[meta.key])));
          if(meta.key==="news")links.append(button("新聞原表",()=>archiveClose.open?.("news:manifest:articles")));
          content.append(links);first.replaceChildren(content);first.dataset.readStatus="ready";first.dataset.sourceStatus=s.status;
          if(preview)preview.textContent=glance(s,meta);
          if(register)register(s);
        }else{paged=true;later.push(cursor);more?.parentElement?.remove();chartNav?.remove();}
        const marks=node("div",null,"rs-chart-batch");
        // Both the chart and its evidence keep the same immutable history cursor.
        // Append the next window in place; a table-only page must never hide data.
        if(plots){plots.append(marks);
          const draw=()=>{const content=visuals.draw(s,r.view,meta.key,!!cursor);
            marks.replaceChildren(content);if(!content.textContent.trim()){
              if(r.view==="events"&&s.rows?.length)eventList(s.rows,marks);
              else marks.append(hint("本批可核對的資料列在原始觀測；不將不相容的值硬畫成曲線。"));}};
          // The near observer already admitted a first-page read. Mount its
          // chart headings now; a second observer here can be pushed out by
          // surrounding layout changes after a scope switch.
          if(!cursor)draw();
          else{marks.append(hint("此處會顯示本批圖表與數值。"));R.paintNear(marks,draw);}}
        const batch=node("div",null,"rs-batch");batch.append(hint([c.page_start&&c.page_end?c.page_start+" ～ "+c.page_end:null,
          state[s.status]||s.status,s.unverified_capture_dates?.length?"未通過快照核對："+s.unverified_capture_dates.join("、"):null].filter(Boolean).join(" · ")));
        raw.append(batch);const materialized=rawPage(batch,s,r);
        next=s.next_cursor||null;
        if(next&&!later.includes(next)){
          const nextValue=next;more=button("繼續讀取更早一批",()=>advance(nextValue));const nav=wrap(more,hint("捲到本批底部會自動續讀；也可直接跳至其他分類。"));raw.append(nav);
          materialized.then(()=>{if(nav.isConnected&&generation===epoch&&next===nextValue)R.near(nav,()=>advance(nextValue));});
          if(plots&&r.view!=="events"){chartNav=wrap(button("再讀一批歷史圖表",()=>advance(nextValue)));
            plots.append(chartNav);R.near(chartNav,()=>advance(nextValue));}
        }
      }catch(e){if(valid()){
        const recover=e?.readRetryable===true&&++failures<=2;
        blocked=!recover;
        const message=recover?"讀取暫時中斷；讀到此段時會自動重試。":"尚未能核對此來源；可單獨重試，其他分類與已讀觀測不受影響。";
        const warning=hint(message);
        if(quiet&&read){warning.classList.add("rw-stale");if(!first.querySelector(".rw-stale"))first.prepend(warning);}
        else if(cursor&&more){more.disabled=false;more.textContent=recover?"將自動重試這一批":"重試這一批";}
        else{first.dataset.readFailure=e?.readFailure||"contract";first.dataset.readStatus=recover?"retrying":"error";if(preview)preview.textContent=message;
          first.replaceChildren(warning,button("重試 "+title,()=>load()));raw.replaceChildren(hint(message),button("重試明細",()=>load()));}
        if(recover)retryVisible(cursor,quiet);
      }}
      finally{clearTimeout(slow);if(generation===epoch)busy=false;call.finish();}
    }
    const self={reset,ready,stop:()=>{++epoch;clearRetry();slot.abort();R.drop(first);R.drop(raw);if(preview)R.drop(preview);},refresh:()=>{
      if(read&&!paged&&!busy&&!retryPending&&!blocked&&Date.now()-lastAt>=60000&&(onscreen(first)||onscreen(raw)||preview&&R.visible(group.el)&&onscreen(preview)))void load(null,true);
    }};panels.push(self);reset();return self;
  }
  async function mount(){
    const call=menuLoad.begin();for(const p of panels)p.stop();panels=[];archiveClose();
    const base=$("research-library"),raw=$("reading-observations"),extra=$("reading-instruments");
    base.replaceChildren();raw.replaceChildren();extra.replaceChildren();
    if(!ctx.day||ctx.page==="stock"&&!ctx.symbol){base.append(hint("請先選擇標的及觀察日。"));return;}
    try{
      const r=await request({kind:"topics",scope:ctx.page},call);if(!call.isCurrent())return;
      if(r.scope!==ctx.page||r.contract!=="tw_research_library_v1")throw Error();
      const overview=node("div",null,"rs-overview");
      const controls=dateControls();if(controls)base.append(controls);base.append(overview);
      overview.setAttribute("aria-label","各主題最近觀測");const extraPrimaries=[];
      const groups=new Map(),topicNodes=new Map();
      for(const t of r.topics){
        if(!groups.has(t.group)){const g=R.group("family/"+t.group,t.group,"rs-family");groups.set(t.group,g);base.append(g.el);}
        const host=R.group("topic/"+t.key,t.label),records=R.group("records/"+t.key,t.label+" · 原始觀測");
        host.el.id="topic-"+t.key;host.el.dataset.topic=t.key;records.el.id="records-"+t.key;
        groups.get(t.group).body.append(host.el);raw.append(records.el);topicNodes.set(t.key,host.el);
        const quick=chip(t.label,host.el),card=node("div",null,"rs-preview"),reading=hint("等候來源觀測");
        quick.addEventListener("click",()=>ctx.setTopic?.(t.key));card.append(quick,reading);overview.append(card);
        const stack=node("div"),rs=node("div");host.body.append(stack);records.body.append(rs);
        if(t.key==="greeks"&&Array.isArray(t.available_series)){
          // Native snapshot clocks and model history are independent readers.
          // Open all sections, but put the two options-chain views first;
          // don't start indexing the strategy journal to discover either.
          const rank=new Map(["official_contract_delta","option_chain_analytics","model_straddle_delta"].map((x,i)=>[x,i]));
          const sorted=[...t.available_series].sort((a,b)=>(rank.get(a.key)??9)-(rank.get(b.key)??9));
          for(const [i,x] of sorted.entries()){
            const key=t.key+"/"+x.key,k=cleanKey(x.key),sub=R.group("sub/"+key,x.label),
              details=R.group("subrecords/"+key,x.label+" · 原始觀測"),view=node("div");
            sub.el.id="topic-"+t.key+"-"+k;sub.el.dataset.variant=x.key;
            details.el.id="records-"+t.key+"-"+k;
            stack.append(sub.el);rs.append(details.el);sub.body.append(view);
            panel(t,x.key,x.label,{...sub,body:view},details,null,i===0?reading:null);
          }
          continue;
        }
        // Source variants are siblings. Hundreds of alternatives go after all
        // main topics; scrolling to one hydrates only that instrument.
        let book="",added=[];const ext=R.group("instruments/"+t.key,t.label+" · 其他商品與指數");
        function variants(s){
          const many=["futures_night","global_indices"].includes(t.key);
          const def=typeof s.series==="string"?s.series:({calendar:"exchange_holidays",news:"finmind_headlines",greeks:"model_straddle_delta",
            holders:"tdcc_official",futures_night:"TX"}[t.key]||"");
          const represented=new Set([def,...(Array.isArray(s.series)?s.series.map(x=>x.key):[])]);
          const advertised=t.available_series||s.available_series;
          if(!Array.isArray(advertised))return; // an upstream error is not a changed series catalog
          const opts=advertised.filter(x=>!represented.has(x.key));
          const signature=JSON.stringify(opts);if(signature===book)return;book=signature;
          for(const p of added){p.stop();const i=panels.indexOf(p);if(i>=0)panels.splice(i,1);}added=[];
          stack.replaceChildren();rs.replaceChildren();ext.el.remove();ext.body.replaceChildren();
          if(!opts.length)return;
          if(many){extra.querySelector(".rs-instrument-note")?.remove();extra.append(ext.el);}
          for(const x of opts){const key=t.key+"/"+x.key,k=cleanKey(x.key),
            sub=R.group("sub/"+key,x.label),details=R.group("subrecords/"+key,x.label+" · 原始觀測");
            sub.el.id="topic-"+t.key+"-"+k;sub.el.dataset.variant=x.key;details.el.id="records-"+t.key+"-"+k;
            (many?ext.body:stack).append(sub.el);(many?sub.body:rs).append(details.el);
            const view=node("div");sub.body.prepend(view);added.push(panel(t,x.key,x.label,{...sub,body:view},details,null));
          }
        }
        const view=node("div"),table=node("div");host.body.prepend(view);records.body.prepend(table);
        const primary=panel(t,"",t.label,{...host,body:view},{...records,body:table},variants,reading);
        if(t.available_series)variants(t);
        if(["global_indices","futures_night"].includes(t.key))extraPrimaries.push(primary);
      }
      if(!extra.childElementCount)extra.append(node("p",ctx.page==="stock"?"這一頁以所選標的為範圍。":"捲到海外指數或期貨夜盤後，會依來源列出全部可選商品。","research-note rs-instrument-note"));
      if(extraPrimaries.length)R.near(extra,()=>Promise.all(extraPrimaries.map(p=>p.ready())));
      archiveClose=window.StockAgentResearchArchive.mount(helpers,ctx,visuals,activePeriod());
      const linked=ctx.selection?.get("topic");
      if(linked&&topicNodes.has(linked)&&location.hash==="#source-library")R.reveal(topicNodes.get(linked));
    }catch{if(call.isCurrent())base.replaceChildren(hint("研究資料目錄暫時無法讀取。"),button("重試",mount));}
    finally{call.finish();}
  }
  const phaseNames={preopen:"08:30 盤前",futures_preopen:"08:45 期貨",opening:"現股開盤與盤中",close:"盤後收盤"};
  function versions(){
    const target=$("research-versions");if(!target||!ctx.modes?.length||!ctx.day)return;
    const id=[scope,...ctx.modes.map(m=>m.market)].join("|");if(id===versionsKey){refreshVersions?.();return;}
    versionAbort();versionsKey=id;const list=[],stops=[];target.replaceChildren();
    for(const [phase,name] of Object.entries(phaseNames)){
      const section=R.group("versions/"+phase,name+" · 逐版發布","rs-family");target.append(section.el);
      for(const mode of ctx.modes){
        const key="versions/"+phase+"/"+mode.market,g=R.group(key,mode.label),slot=D.createLatestRequest();
        section.body.append(g.el);g.el.dataset.versionMode=mode.market;g.el.dataset.versionPhase=phase;
        const day=ctx.day,symbol=ctx.symbol,feed=node("ul",null,"rl-grid rs-editions"),info=hint("捲到此處會顯示已發布版本。"),end=node("div");
        g.body.append(info,feed,end);let stamp="",lastAt=0,loading=false,seen=new Set(),tails=[],ordered=[];
        async function load(before=null){
          if(loading||!g.el.isConnected)return;loading=true;const c=slot.begin();lastAt=Date.now();
          try{
            const q={mode:mode.market,view:phase,symbol,date:day,...(before?{before}:{})};
            const r=await request(q,c,"stock-signal-versions");
            if(!c.isCurrent()||!g.el.isConnected)return;
            if(r.contract!=="tw_stock_signal_versions_v1"||r.mode!==mode.market||r.symbol!==symbol||r.session_date!==day||r.view!==phase||!Array.isArray(r.rows))throw Error();
            if(r.status==="selection_changed"){stamp="";end.replaceChildren(button("重新核對此索引",()=>{
              seen.clear();ordered=[];tails=[];feed.replaceChildren();void load();}));info.textContent="來源已換版，已讀版本未與新版混接。";return;}
            if(!before){const sig=JSON.stringify(r);if(sig===stamp)return;stamp=sig;
              if(phase==="close"){seen.clear();ordered=[];tails=[];feed.replaceChildren();}}
            const overlaps=r.rows.some(row=>seen.has(row.key));if(before)tails=tails.filter(x=>x!==before);
            for(const row of r.rows){
              if(seen.has(row.key))continue;seen.add(row.key);const li=node("li"),a=node("a",(row.revision!=null?"第 "+row.revision+" 版 · ":"")+
                (Number.isFinite(Date.parse(row.published_at))?versionClock.format(new Date(row.published_at)):row.published_at));
              const q=new URLSearchParams({symbol,date:day,mode:mode.market,signal:row.key,view:phase});a.href="?"+q+"#signals";a.title=row.published_at;
              a.addEventListener("click",e=>{if(e.ctrlKey||e.metaKey)return;e.preventDefault();ctx.select(q);R.reveal($("signals").firstElementChild);});
              li.append(a);
              const at=Date.parse(row.published_at);
              const i=ordered.findIndex(x=>at>x.time||(at===x.time&&row.key>x.key));
              const entry={time:at,key:row.key,node:li};
              if(i===-1){ordered.push(entry);feed.append(li);}else{feed.insertBefore(li,ordered[i].node);ordered.splice(i,0,entry);}
            }
            info.textContent=r.total?(r.retention==="latest_only"?"盤後只留最新一版。":"已索引 "+r.total+" 版；已列 "+seen.size+" 版。"):"此階段沒有已核對的發布索引。";
            if(r.next&&!overlaps&&!tails.includes(r.next))tails.unshift(r.next);
            end.replaceChildren();const next=tails[0];
            if(next&&r.rows.length){const b=button("繼續列出更早版本",()=>load(next));end.append(b);R.near(b,()=>load(next));}
          }catch{if(c.isCurrent()){info.textContent="版本索引暫時無法核對。";end.replaceChildren(button("重試版本索引",()=>load(before)));}}
          finally{loading=false;c.finish();}
        }
        const initial=()=>load();
        R.near(g.body,initial);list.push(()=>{if(!loading&&lastAt&&onscreen(g.body)&&Date.now()-lastAt>=60000)return load();});
        stops.push(()=>{R.drop(g.body);slot.abort();});
      }
    }
    refreshVersions=()=>{if(!document.hidden)for(const tick of list)tick();};
    versionAbort=()=>{for(const stop of stops)stop();refreshVersions=null;};
  }
  window.StockAgentResearchLibrary={context(next){
    const id=[next.page,next.symbol||"",next.day||""].join("|");
    if(scope!==id){scope=id;ctx=next;versionAbort();versionsKey="";$("research-versions")?.replaceChildren();void mount();}
    else{ctx={...ctx,...next};const today=todayTaipei();
      if(activePeriod().asof===today&&(!bounds.end||bounds.end===today)&&!document.hidden)for(const p of panels)p.refresh();}
    stockNews?.update();
    versions();
  },period:activePeriod};
})();
