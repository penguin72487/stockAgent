"use strict";
/* Progressive discovery: the directory, exact raw rows and full-scope summaries
 * are separate views of the same version-fenced selections. */
((global)=>{
  const families={finmind:"FinMind",tej:"TEJ",news:"新聞封存",physical:"實際資料表","tw-public":"台股官方",group:"研究資料集",yahoo:"Yahoo 市場資料"};
  const textValue=(ui,v)=>typeof v==="number"?String(v):typeof v==="string"&&!v.trim()?(v.length?"（原表僅空白）":"（原表空字串）"):ui.display(v);
  // Exact lookup and continuous reading share the same native field/row contract.
  function valuesTable(ui,ctx,v,rows){const separateClock=rows.some(x=>x.capture_date);return ui.tables(ctx.plainTable(["原始列","觀測日／期","觀測值",...(separateClock?["原檔收錄日期"]:[]),...(v.dimensions||[])],
    rows.map(x=>[String(x.row),x.native_period||x.source_time||x.date||"未標日期",x.state==="null"?"缺值":x.state==="not_displayable"?"不展示":textValue(ui,x.value),
      ...(separateClock?[x.capture_date||"—"]:[]),
      ...(v.dimensions||[]).map(k=>ui.display(x.dimensions?.[k]))])));}
  function continuous(ui,ctx,place,catalog,period,visuals){
    const {node,hint,button,reading:R,D,state}=ui,active=new Set();let closed=false;
    const root=R.group("archive/inline","逐來源看原始觀測（直接往下滑）");root.el.id="research-raw-stream";place.append(root.el);
    // This view can grow by millions of native rows. Keep it after the stable
    // field directory, never insert its catalog above a reader of that directory.
    const fields=ui.$("raw-field-directory");
    if(fields?.parentElement===place.parentElement)fields.after(root.el);
    const dates=[period.start||"最早",period.end||"最新"].join(" ～ "),symbol=period.stockOnly&&ctx.page==="stock"?ctx.symbol:null;
    const dateQuery={...(period.start?{start:period.start}:{}),...(period.end?{end:period.end}:{})};
    root.body.append(hint("觀測範圍："+dates+(symbol?" · 可辨識股票的資料優先看 "+symbol:" · 全部標的")+
      "。來源表無日期或沒有這檔會直接註明。這不是訊號當時的已知資料。"));
    const index=new Map(),directory=node("div");directory.append(hint("目錄準備中；原表只在捲到時讀取。"));root.body.append(directory);
    const live=el=>!closed&&el.isConnected;
    function wholeRange(parent,v,q){
      // One bounded, viewport-gated profile for genuinely small logical tables.
      // Raw pages remain independent and work for tables of any size.
      if(!(v.source_rows>0&&v.source_rows<=16384&&v.date_field&&v.value_kind==="number"&&!v.identifier))return;
      const host=node("div",null,"rs-whole-range");parent.prepend(host);host.append(hint("捲到這裡會核對完整所選期間。"));
      let prior=-1,stalled=0,timer;
      async function run(){
        if(!live(host)||!R.visible(host))return;
        const owner=D.createLatestRequest(),c=owner.begin();active.add(owner);
        try{
          const r=await ui.request({...q,kind:"profile"},c);
          if(!live(host)||!c.isCurrent())return;
          if(r.contract!=="tw_research_archive_v1"||r.dataset!==q.dataset||r.kind!=="profile")throw Error();
          if(r.status==="scanning"){
            const n=r.scan?.processed_rows;if(!Number.isInteger(n))throw Error("progress");
            stalled=n===prior?stalled+1:0;prior=n;
            if(stalled>=4){host.replaceChildren(hint("完整區間仍待核對；下方原值與分批圖照常顯示。"));return;}
            host.textContent="全期核對 "+ui.display(n)+"／"+ui.display(r.scan.total_rows)+" 列";
            timer=setTimeout(()=>{if(live(host))R.near(host,run);},300);return;
          }
          clearTimeout(timer);
          host.replaceChildren(r.complete&&r.version===q.version&&r.members_revision===q.members_revision&&r.profile?
            visuals.profile(r,q.dataset+"/"+q.member+"/"+q.field):hint("完整區間尚未核對；下方仍保留這版的原值。"));
        }catch{if(live(host))host.replaceChildren(hint("完整區間暫未核對；可繼續看原值。"));}
        finally{active.delete(owner);c.finish();}
      }
      R.near(host,run);
    }
    function follow(parent,key,title,kind,tag){
      const group=R.group(key,title);group.el.dataset.archiveLevel=kind;group.el.dataset.archiveKey=tag;parent.append(group.el);return group;
    }
    function batch(parent,key,q,pos=0){
      const stage=q.kind,records=stage==="records",members=stage==="members",cursor=records?"position":"offset";
      const tail=node("div",null,"rs-raw-sentinel");tail.append(hint("讀到這裡會自動載入。"));parent.append(tail);
      let attempts=0,busy=false;
      async function load(){
        if(!live(tail)||busy)return;busy=true;const owner=D.createLatestRequest(),call=owner.begin();active.add(owner);
        try{
          const v=await ui.request({...q,[cursor]:pos},call);if(!live(tail)||!call.isCurrent())return;
          if(v.contract!=="tw_research_archive_v1"||v.kind!==stage||v.dataset!==q.dataset)throw Error("source");
          if(v.status==="source_changed"){tail.replaceChildren(hint("來源已換版；已讀原值保留，不與新版混接。"));return;}
          if(!["observed","not_observed","search_continues"].includes(v.status)){tail.replaceChildren(hint(state[v.status]||v.status||"來源未核對"));return;}
          if(!v.members_revision||(q.members_revision&&v.members_revision!==q.members_revision)||
             (!members&&(v.member!==q.member||!v.version))||(q.version&&v.version!==q.version)||(records&&v.field!==q.field)){
            tail.replaceChildren(hint("未能核對同一版資料；不接續下一批。"));return;}
          const rows=members?v.members:records?v.rows:v.columns;
          if(!Array.isArray(rows)||(!records&&v.offset!==pos))throw Error("rows");
          if(pos===0){
            const caption=records?"原表共 "+ui.display(v.source_rows)+" 列；依原序列出，缺值不是零。":
              (members?"資料表 ":"欄位 ")+ui.display(v.total)+" 項"+(v.available_dates?" · 原檔日期 "+v.available_dates.join(" ～ "):"");
            parent.insertBefore(hint(caption),tail);
          }
          const next=v[records?"next_position":"next_offset"],done=()=>{
            if(!live(tail))return;
            if(Number.isSafeInteger(next)&&next>pos)batch(parent,key,{...q,members_revision:v.members_revision,...(!members?{version:v.version}:{})},next);
            tail.remove();
          };
          const part=node("div",null,"rs-raw-part");parent.insertBefore(part,tail);
          if(!rows.length){if(next==null)part.append(hint(members&&v.member_count===0?"目前沒有已收錄資料表。":
            v.status==="not_observed"?"這個範圍沒有更多可列出的觀測。":"在原始來源找不到符合範圍的值。"));
            else part.append(hint("已核對這批原始列；繼續尋找下一批符合範圍的觀測。"));done();return;}
          tail.replaceChildren();
          if(records){
            if(pos===0)wholeRange(part,v,q);
            part.append(visuals.observations(v,rows));
            R.chunks(part,rows,chunk=>part.append(valuesTable(ui,ctx,v,chunk)),40,done);return;}
          if(!members&&pos===0){
            if(!v.date_field&&Object.keys(dateQuery).length)parent.insertBefore(hint("原表沒有可信的日期欄；附上未定期觀測，不把它算入所選期間。"),part);
            if(symbol&&v.symbol_mode==="row_axis")parent.insertBefore(hint("原表列只顯示 "+symbol+"。"),part);
            if(symbol&&v.symbol_mode==="wide_columns")parent.insertBefore(hint("股票各為一欄；已列出 "+symbol+" 及共用欄。"),part);
          }
          for(const x of rows){
            if(members){const child=follow(part,key+"/m/"+x.index,x.label,"member",String(x.index));
              batch(child.body,child.el.dataset.readKey,{kind:"columns",dataset:q.dataset,member:x.index,members_revision:v.members_revision});
            }else if(x.can_read===true){
              if(symbol&&v.symbol_mode==="wide_columns"&&x.symbol&&x.symbol!==symbol)continue;
              const child=follow(part,key+"/f/"+x.key,x.key,"field",x.key);
              batch(child.body,child.el.dataset.readKey,{kind:"records",dataset:q.dataset,member:q.member,members_revision:v.members_revision,version:v.version,field:x.key,
                ...(v.date_field?dateQuery:{}),...(symbol&&(v.symbol_mode==="row_axis"||x.symbol===symbol)?{symbol}:{})});
            }else{part.append(hint(x.key+" · 非研究純量或敏感欄位，不展示原值。"));}
          }done();
        }catch(e){if(live(tail)&&call.isCurrent()){
          tail.replaceChildren(hint("這批來源未能讀取；先前資料保留。"),button("單獨重試這一批",load));
          if(e?.readRetryable&&attempts++<1)setTimeout(()=>{if(live(tail))R.near(tail,load);},1200);
        }}finally{busy=false;active.delete(owner);call.finish();}
      }
      R.near(tail,load);
    }
    let built=false,pending;
    async function init(){
      if(built||closed)return;if(pending)return pending;
      pending=(async()=>{try{
        const result=await catalog();if(!live(directory))return;directory.replaceChildren();const groups=new Map();
        for(const x of result.datasets){if(!groups.has(x.family)){const g=R.group("archive/flow/"+x.family,families[x.family]||x.family);directory.append(g.el);groups.set(x.family,g.body);}
          const g=follow(groups.get(x.family),"archive/flow/source/"+x.id,x.label,"dataset",x.id);
          index.set(x.id,g.el);batch(g.body,g.el.dataset.readKey,{kind:"members",dataset:x.id,...dateQuery,...(symbol?{symbol}:{})});}
        built=true;
      }catch{if(live(directory))directory.replaceChildren(hint("來源目錄暫時無法核對。"),button("重試來源目錄",init));}
      finally{pending=null;}})();return pending;
    }
    R.near(directory,init);
    return {prime:init,go:async id=>{R.reveal(root.el);await init();if(index.has(id))R.reveal(index.get(id));},close:()=>{closed=true;for(const c of active)c.abort();active.clear();root.el.remove();}};
  }
  function mount(ui,ctx,visuals,period={start:"",end:"",stockOnly:false}){
    const {$,D,node,hint,field,select,label,button,wrap,display,tables,request,state,finite}=ui;
    const place=$("research-archive");if(!place)return ()=>{};const calls=D.createLatestRequest(),profiles=D.createLatestRequest();
    let timer,abandoned=false,resume=null,started=false;
    function stop(){clearTimeout(timer);profiles.abort();}
    const fold=node("details",null,"rl-archive"),body=node("div");fold.append(node("summary","全部已登錄來源：資料集 → 資料表 → 欄位原值"),body);place.replaceChildren(fold);
    ui.reading.bind(fold,"archive/catalogue");body.append(hint("此處將列出各分類的全部登錄來源。"));
    const catalogOwner=D.createLatestRequest();let catalogPromise;
    function catalog(){if(!catalogPromise){const one=catalogOwner.begin();catalogPromise=request({kind:"datasets"},one).then(v=>{
      if(v.contract!=="tw_research_archive_v1"||v.kind!=="datasets"||!Array.isArray(v.datasets))throw Error("catalog");return v;
    }).catch(e=>{catalogPromise=null;throw e;}).finally(one.finish);}return catalogPromise;}
    let flow=continuous(ui,ctx,place,catalog,period,visuals);
    let dataset,member,rev,version,name,term="",listPages=[],history=[],fieldName,filterSymbol=false,rawFrom=period.start,rawEnd=period.end,related=null;
    async function page(kind,pos=0){started=true;stop();resume=null;const call=calls.begin();body.replaceChildren(hint("正在查詢此來源…"));
      try{const q={kind,...(kind!=="datasets"?{dataset}:{}),...(["columns","records"].includes(kind)?{member,members_revision:rev}:{}),
        ...(["members","columns"].includes(kind)?{offset:pos,...(term?{q:term}:{})}:{}),
        ...(kind==="members"&&pos&&rev?{members_revision:rev}:{}),...(kind==="columns"&&pos&&version?{version}:{}),
        ...(kind==="records"?{field:fieldName,version,position:pos,...(filterSymbol&&ctx.symbol?{symbol:ctx.symbol}:{}),...(rawFrom?{start:rawFrom}:{}),...(rawEnd?{end:rawEnd}:{})}:{})};
        const r=kind==="datasets"?await catalog():await request(q,call);if(!call.isCurrent())return;
        if(r.contract!=="tw_research_archive_v1"||r.kind!==kind)throw Error();
        body.replaceChildren();
        if(kind!=="datasets")body.append(button("資料集清單",()=>page("datasets")));
        if(kind==="columns"||kind==="records")body.append(button("資料表清單",()=>{term="";page("members");}));
        if(kind==="records")body.append(button("欄位清單",()=>{term="";page("columns");}));
        if(kind==="datasets"){const filter=field("search"),directory=node("div"),openDataset=id=>{
          if(!id)return;dataset=id;rev=version=name=term="";listPages=[];page("members");
        },pick=select([],()=>openDataset(pick.value));
          const all=[...new Set(r.datasets.map(x=>x.family))];
          const family=select([["","全部來源"],...all.map(k=>[k,families[k]||k])],render);
          const info=hint(""),reset=button("取消主題篩選",()=>{related=null;render();});
          function render(){const q=filter.value.trim().toLowerCase();pick.replaceChildren(new Option("選擇資料來源",""));directory.replaceChildren();
            const panels=new Map();
            for(const x of r.datasets){const id=(x.id+" "+x.label).toLowerCase();
              if((!related||related.match.test(id))&&(!family.value||x.family===family.value)&&id.includes(q)){
                pick.add(new Option(x.label,x.id));
                if(!panels.has(x.family)){const group=ui.reading.group("archive/family/"+x.family,families[x.family]||x.family);
                  const ul=node("ul",null,"rs-catalog-list");group.body.append(ul);directory.append(group.el);panels.set(x.family,ul);}
                const li=node("li"),b=button(x.label,()=>flow.go(x.id));b.title=x.id;li.append(b);panels.get(x.family).append(li);
              }}
            info.textContent=(related?related.label+" 延伸來源":"全部研究來源")+" · 符合 "+(pick.options.length-1)+"／"+r.datasets.length+" 個已登錄來源族群。";reset.hidden=!related;}
          filter.addEventListener("input",render);render();body.append(info,wrap(label("來源分類",family),label("搜尋資料集",filter),label("精確查詢來源",pick),reset),directory,hint("下方會逐表、逐欄列出原值，不必先選。目錄有名稱，不代表每天都有值。"));void flow.prime();return;}
        body.append(node("h3",[dataset,name&&kind!=="members"?name:"",kind==="records"?fieldName:""].filter(Boolean).join(" ／ ")));
        if(!["observed","not_observed","search_continues"].includes(r.status)){body.append(hint(state[r.status]||r.status));return;}
        if(kind==="members"||kind==="columns"){
          rev=r.members_revision;if(kind==="columns")version=r.version;
          const search=field("search",term),doSearch=()=>{term=search.value.trim();listPages=[];page(kind);};
          search.addEventListener("keydown",e=>{if(e.key==="Enter"){e.preventDefault();doSearch();}});
          body.append(wrap(label(kind==="members"?"搜尋資料表":"搜尋欄位",search),button("搜尋",doSearch)),hint(`符合 ${r.total} 筆`
            +(r.available_dates?" · 原檔日期 "+r.available_dates.join(" ～ "):"")));
          const ul=node("ul",null,"rl-grid"),members=kind==="members",tail=node("div");
          function add(rows){for(const row of rows){const li=node("li");if(members||row.can_read){
            li.append(button(members?row.label:row.key,()=>{term="";listPages=[];if(members){member=row.index;name=row.label;version="";page("columns");}
              else{fieldName=row.key;history=[];page("records");}}));}
            else li.textContent=row.key+"（非研究純量或敏感欄位）";ul.append(li);}}
          add(members?r.members:r.columns);body.append(ul,tail);
          let last=pos,loading=false;const originalRev=rev,originalVersion=version;
          function onward(at){tail.replaceChildren();if(at==null||at<=last)return;
            const n=button("繼續讀取"+(members?"資料表":"欄位"),next);tail.append(n);ui.reading.near(n,next);
            async function next(){if(loading||!n.isConnected)return;loading=true;n.disabled=true;const c=calls.begin();
              try{const v=await request({...q,offset:at,members_revision:originalRev,...(members?{}:{version:originalVersion})},c);
                if(!c.isCurrent()||!n.isConnected)return;
                if(v.kind!==kind||v.dataset!==dataset||v.status==="source_changed"||v.members_revision!==originalRev||(!members&&v.version!==originalVersion)){
                  tail.replaceChildren(hint("來源清單已換版；不把新舊結果混接。"),button("重新查詢",()=>page(kind)));return;}
                if(v.offset!==at||!Array.isArray(members?v.members:v.columns))throw Error();
                add(members?v.members:v.columns);last=at;onward(v.next_offset);
              }catch{if(n.isConnected){n.disabled=false;n.textContent="重試這一批";}}finally{loading=false;c.finish();}}
          }onward(r.next_offset);
        }else{
          const fr=field("date",rawFrom),en=field("date",rawEnd),cb=field("checkbox");cb.checked=filterSymbol;const all=()=>{rawFrom=fr.value;rawEnd=en.value;filterSymbol=cb.checked;history=[];page(kind);};
          body.append(wrap(label("起日",fr),label("迄日",en),...(ctx.symbol?[label("只看 "+ctx.symbol,cb)]:[]),button("套用條件",all)),
            hint(`來源共 ${r.source_rows} 列 · ${state[r.status]||r.status}。列序與原檔一致；缺值並非零。`));
          const panel=node("section",null,"rw-profile-area");
          const profileQuery={...q,kind:"profile"};delete profileQuery.position;
          const attach=()=>{if(abandoned||!fold.open||!panel.isConnected)return;
            const call=profiles.begin(),caption=hint("正在核對整份資料表與所選範圍…"),progress=node("progress"),result=node("div");
            const cancel=button("暫停讀取",()=>{stop();caption.textContent="已暫停；原值明細仍可查閱。";cancel.replaceWith(button("繼續全期統計",attach));});
            caption.setAttribute("role","status");progress.setAttribute("aria-label","全期間讀取進度");
            panel.replaceChildren(node("h3","全期間涵蓋與分布"),caption,progress,cancel,result);
            async function next(){try{
              if(!call.isCurrent()||!panel.isConnected)return;
              if(!ui.reading.visible(panel)){call.finish();panel.replaceChildren(hint("回到此範圍會自動接續核對。"));ui.reading.near(panel,attach);return;}
              const value=await request(profileQuery,call);if(!call.isCurrent()||!panel.isConnected)return;
              if(value.contract!=="tw_research_archive_v1"||value.kind!=="profile"||value.dataset!==dataset)throw Error();
              if(value.status==="scanning"){progress.max=Math.max(1,value.scan.total_rows);progress.value=value.scan.processed_rows;
                caption.textContent="已核對 "+display(value.scan.processed_rows)+"／"+display(value.scan.total_rows)+" 列；完成後才顯示全期統計。";
                timer=setTimeout(next,100);return;}
              if(value.complete&&value.version===version&&value.profile){panel.replaceChildren(node("h3","全期間涵蓋與分布"),visuals.profile(value,dataset+"/"+member+"/"+fieldName));}
              else panel.replaceChildren(hint(state[value.status]||"無可核對的全期統計。"),button("重試全期統計",attach));
              call.finish();
            }catch{if(call.isCurrent()){panel.replaceChildren(hint("全期統計未完成。可重試，原值表不受影響。"),button("重試全期統計",attach));call.finish();}}}
            void next();};
          panel.append(button("查看此表全期間統計",attach));body.append(panel);resume=attach;
          const rows=node("div"),tail=node("div");body.append(rows,tail);
          function appendRecords(v){if(v.rows.length)rows.append(visuals.observations(v,v.rows),valuesTable(ui,ctx,v,v.rows));}
          let moreAt=pos,active=false;appendRecords(r);
          function continueAt(index){
            tail.replaceChildren();if(index==null||index<=moreAt)return;
            const n=button("繼續載入下一批原值",advance);tail.append(n);ui.reading.near(n,advance);
            async function advance(){if(active||!n.isConnected)return;active=true;n.disabled=true;const pending=calls.begin();
              try{const v=await request({...q,position:index},pending);if(!pending.isCurrent()||!n.isConnected)return;
                if(v.status==="source_changed"||v.version!==version||v.members_revision!==rev||v.dataset!==dataset||v.member!==member||v.field!==fieldName){
                  tail.replaceChildren(hint("原表已換版；保留已讀批次，不與新版混接。"),button("重新選擇原表",()=>page("members")));return;}
                if(v.kind!=="records"||!Array.isArray(v.rows))throw Error();
                moreAt=index;appendRecords(v);continueAt(v.next_position);
              }catch{if(n.isConnected){n.disabled=false;n.textContent="重試下一批原值";}}finally{active=false;pending.finish();}}
          }continueAt(r.next_position);
          if(pos===0)ui.reading.near(panel,attach);}
      }catch{if(call.isCurrent())body.replaceChildren(hint("來源或版本未能讀取。"),button("回資料集",()=>page("datasets")));}
      finally{call.finish();}}
    const menu=()=>{if(!abandoned&&!started&&ui.reading.visible(fold))return page("datasets");};
    // Build only the small names index, once and off the first paint. It is
    // shared with the stream. A jump anywhere in a long page should not
    // depend on observing a transient placeholder to discover the directory.
    if(global.requestIdleCallback)global.requestIdleCallback(menu,{timeout:1200});else setTimeout(menu,0);
    ui.reading.near(body,menu);
    fold.addEventListener("toggle",()=>{if(!fold.open)stop();else if(!started)ui.reading.near(body,()=>{if(!started)return page("datasets");});else if(resume)ui.reading.near(body,resume);});
    const close=()=>{abandoned=true;stop();calls.abort();catalogOwner.abort();flow.close();place.replaceChildren();};
    close.period=p=>{if(abandoned)return;rawFrom=p.start;rawEnd=p.end;flow.close();flow=continuous(ui,ctx,place,catalog,p,visuals);if(catalogPromise)void flow.prime();};
    close.open=id=>{if(abandoned)return;dataset=id;rev=version=name=term="";history=[];listPages=[];fold.open=true;
      void page("members");ui.reading.reveal(fold);};
    close.related=(label,match)=>{if(abandoned)return;related={label,match};fold.open=true;
      void page("datasets");ui.reading.reveal(fold);};
    return close;
  }
  global.StockAgentResearchArchive={mount};
})(window);
