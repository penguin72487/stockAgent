"use strict";
/* Native visual grammar shared by the stock, market and raw-field explorers.
 * Only change a chart's encoding here; acquisition and score math live upstream.
 * Pure transformations are also exercised with Node (no browser/network needed).
 */
((root, factory) => {
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.StockAgentResearchViews = api;
})(globalThis, () => {
  const finite = Number.isFinite;
  const iso = value => typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value);
  const signClass = value => !finite(value) ? "rw-missing" : value > 0 ? "rw-up" : value < 0 ? "rw-down" : "rw-flat";
  const rights = {C:"買權", P:"賣權"};
  const standard = new Intl.NumberFormat("zh-TW",{maximumSignificantDigits:5});
  const scientific = new Intl.NumberFormat("zh-TW",{maximumSignificantDigits:5,notation:"scientific"});
  const shortValue = value => !finite(value) ? "—" : (value!==0&&Math.abs(value)<.0001?scientific:standard).format(value);

  // Coordinates are numeric strikes, not evenly spaced categories. A missing
  // metric breaks only that series. Duplicate, conflicting cells stay missing.
  function strikeSeries(rows, metrics) {
    const x = new Map(), keys = new Set(metrics);
    for (const r of rows) {
      if (!finite(r.strike) || r.strike <= 0 || !Object.hasOwn(rights,r.right)) continue;
      if (!x.has(r.strike)) x.set(r.strike, new Map());
      const cell=x.get(r.strike);
      for (const key of keys) {
        const v=finite(r[key])?r[key]:null, id=r.right+"/"+key;
        cell.set(id,cell.has(id)&&cell.get(id)!==v?null:v);
      }
    }
    return [...x].sort(([a],[b])=>a-b).map(([strike,values])=>({strike,values}));
  }

  function sectorMatrix(lines, horizons = [1, 5, 20, 60]) {
    const dates = new Set();
    const series = lines.map((line, index) => {
      const observations = new Map();
      for (const point of line.series || []) {
        if (!iso(point.date)) continue;
        dates.add(point.date);
        // Two conflicting values for one coordinate are not an observation.
        const v = finite(point.value) && point.value > 0 ? point.value : null;
        observations.set(point.date, !observations.has(point.date) || observations.get(point.date) === v ? v : null);
      }
      return {label: line.label || line.key, index, observations};
    });
    const days = [...dates].sort(), end = days.at(-1);
    const columns = horizons.filter(n => Number.isInteger(n) && n > 0 && n < days.length)
      .map(n => ({n, start: days[days.length - 1 - n], end}));
    return {end, columns, rows: series.map(({label, index, observations}) => ({
      label, index, values: columns.map(({start}) => {
        const a = observations.get(start), b = observations.get(end);
        return finite(a) && finite(b) ? (b / a - 1) * 100 : null;
      })
    }))};
  }

  function tierRows(row) {
    return (row?.tiers || []).filter(x => Number.isInteger(x.level) && x.level >= 1 && x.level <= 15)
      .map(t => ({label: "第 " + t.level + " 級", pct: t.pct, people: t.people, shares: t.shares}));
  }

  function create(ui) {
    const {node, hint, label, select, button, wrap, display, tables, plainTable, timeChart, safeLink} = ui;
    const signed = v => !finite(v) ? "—" : (v > 0 ? "+" : "") + display(v);
    const titled = text => node("h3", text);
    const fig = title => {const f=node("figure",null,"research-chart rw-figure");f.append(titled(title));return f;};
    const baseName = s => s.label || s.title || s.key;
    const goodSeries = s => (Array.isArray(s.series) ? s.series : []).filter(x => Array.isArray(x.series) && x.series.length);
    const option = (t, v) => [String(v), t];
    function stat(parent, title, value, unit="") {
      const c=node("div",null,"research-stat");
      c.append(node("span",title,"research-note"),node("strong",value==null?"—":display(value)+(unit?" "+unit:"")));parent.append(c);
    }
    function bars(items, title, unit, quantity=false) {
      const f=fig(title), max=items.reduce((m,x)=>finite(x.v)?Math.max(m,Math.abs(x.v)):m,0)||1;
      const absolute=quantity&&items.every(x=>!finite(x.v)||x.v>=0);
      for(const {k,v} of items) {
        if(absolute){
          const row=node("div",null,"rl-bar rw-quantity"),meter=node("meter");
          meter.min=0;meter.max=max;meter.value=finite(v)?v:0;meter.setAttribute("aria-hidden","true");
          if(!finite(v))meter.hidden=true;
          row.append(node("span",k),meter,node("strong",finite(v)?display(v)+" "+unit:"—"));f.append(row);continue;
        }
        const row=node("div",null,"rl-bar"),a=node("meter",null,"research-short reverse"),b=node("meter",null,"research-long");
        for(const meter of [a,b]){meter.min=0;meter.max=max;meter.setAttribute("aria-hidden","true");}
        a.value=finite(v)?Math.max(-v,0):0;b.value=finite(v)?Math.max(v,0):0;
        row.append(node("span",k),a,b,node("strong",signed(v)+(finite(v)?" "+unit:"")));f.append(row);
      }
      return f;
    }
    function seriesPicker(lines, host, family) {
      if(!lines.length)return ()=>{};
      const pane=node("div",null,"rs-chart-grid"),slots=[];
      for(const x of lines){const box=node("div",null,"rs-chart-slot"), points=x.series||[];
        box.append(node("h4",baseName(x)),hint("最近觀測："+display(points.at(-1)?.value)+(x.unit?" "+x.unit:"")));
        pane.append(box);slots.push(box);ui.reading.paintNear(box,()=>box.replaceChildren(
          timeChart({title:baseName(x),unit:x.unit,rows:points,bars:family==="flows"})));}
      host.append(pane);
      return index=>ui.reading.reveal(slots[index]);
    }
    function rotation(lines, host, focus) {
      const m=sectorMatrix(lines);if(!m.columns.length)return;
      const f=fig("類股報酬熱圖"), pick=select(m.columns.map((c,i)=>option(c.n+" 個觀測日",i)),draw);
      const panel=node("div");f.append(hint("指數點數的變動率，不含股息。每欄使用相同起訖；缺任一端顯示 —。點類股可看原始點數。"),
        label("排名期間",pick),panel);
      function draw() {
        const i=Number(pick.value),rows=[...m.rows].sort((a,b)=>Number(finite(b.values[i]))-Number(finite(a.values[i]))
          || (finite(a.values[i])&&finite(b.values[i])?b.values[i]-a.values[i]:0) || a.index-b.index);
        const max=rows.reduce((v,r)=>r.values.reduce((s,x)=>finite(x)?Math.max(s,Math.abs(x)):s,v),0)||1;
        const body=rows.map(r=>[button(r.label,()=>focus(r.index)),...r.values.map((v,j)=>{
          const cell=node("span",finite(v)?signed(v)+"%":"—","rw-heat "+signClass(v));
          if(finite(v))cell.dataset.level=String(Math.ceil(Math.abs(v)/max*4));
          cell.title=r.label+" · "+m.columns[j].start+" → "+m.end+" · "+cell.textContent;return cell;
        })]);
        panel.replaceChildren(hint(m.columns.map(c=>c.n+" 日自 "+c.start).join(" ／ ")+"，同至 "+m.end),
          tables(plainTable(["類股",...m.columns.map(c=>c.n+" 日")],body)));
      }
      host.append(f);draw();
    }
    function breadth(s, host) {
      const rows=s.rows||[],days=[...new Set(rows.map(r=>r.date))].sort().reverse();
      const basis=k=>({official:"官方全市場",official_stock_column:"官方股票欄",official_company_counts:"官方公司家數",
        matched_dated_issuer_sample:"同日公司名單與行情配對樣本"}[k]||k||"");
      if(!days.length && !(s.heatmaps||[]).length)return;
      const f=fig("多少股票參與這波漲跌？"), pane=node("div",null,"rw-panels"),day=select(days.map(d=>[d,d]),draw);
      function draw(){pane.replaceChildren();for(const r of rows.filter(r=>r.date===day.value)){
        const h=node("section",null,"rw-slice"), head=titled(r.label||r.market);
        h.append(head,hint(r.basis_label||basis(r.basis)));
        const facts=node("div",null,"rw-stats");stat(facts,"上漲占可比股票",r.advance_pct,"%");stat(facts,"可比股票",r.eligible,"檔");h.append(facts);
        const labels=[["上漲",r.advances],["平盤",r.unchanged],["下跌",r.declines]];
        if(r.eligible>0 && labels.every(([,v])=>Number.isSafeInteger(v)&&v>=0) && labels.reduce((n,x)=>n+x[1],0)===r.eligible){
          const svg=barSvg(labels.map(([,v])=>v),r.eligible,["rw-gain","rw-equal","rw-loss"]);h.append(svg);
        }
        h.append(hint(labels.map(([k,v])=>k+" "+display(v)).join(" · ")+" 檔"),
          hint("全樣本 "+display(r.total)+" 檔 · 未成交 "+display(r.nontraded)+" · 無比價 "+display(r.no_comparison)+" · 未核對 "+display(r.unknown)));
        pane.append(h);
      }}
      if(days.length){f.append(label("廣度觀測日",day),pane);host.append(f);draw();}
      for(const matrix of s.heatmaps||[]){
        if(!matrix.categories?.length||!matrix.dates?.length)continue;
        const dates=matrix.dates,box=fig(matrix.label);
        function redraw(table,from,end){
          const obs=dates.slice(from,end+1);
          const body=matrix.categories.map((c,col)=>[c.label,...obs.map((d,j)=>{
            const i=from+j,v=matrix.values[i]?.[col],el=node("span",finite(v)?signed(v)+"%":"—","rw-heat "+signClass(v));
            if(finite(v))el.dataset.level=String(Math.min(4,Math.max(1,Math.ceil(Math.abs(v)/(matrix.denominators?25:2)))));
            const den=matrix.denominators?.[i]?.[col],n=matrix.totals?.[i]?.[col];
            el.title=[c.label,d,el.textContent,...(den!=null?["可比較 "+den+"／配對 "+display(n)+" 檔"]:[])].join(" · ");
            if(den!=null)el.append(node("small",den+"／"+display(n)));return el;
          })]);table.replaceChildren(tables(plainTable(["產業",...obs],body)));
        }
        box.append(hint(matrix.denominators?"下列為同日可辨識公司樣本，不是全市場指數。每格附可比較／樣本家數。":"交易所原生價格指數單日漲跌；不代表個股等權平均。"));
        for(let end=dates.length-1;end>=0;end-=5){const from=Math.max(0,end-4),g=ui.reading.group("heat/"+matrix.key+"/"+dates[end],dates[from]+" ～ "+dates[end]);
          g.body.append(hint("本窗含 "+(end-from+1)+" 個觀測日"));box.append(g.el);ui.reading.paintNear(g.body,()=>redraw(g.body,from,end));}
        host.append(box);
      }
      for(const [arr,key,title,cols] of [[s.cross_market,"cross-market","同日、同口徑的上市減上櫃",[["date","日期"],["basis","口徑"],["advance_pct_spread","上漲占比差（百分點）"],
        ["net_pct_spread","淨上漲率差（百分點）"],["listed_eligible","上市可比"],["otc_eligible","上櫃可比"]]],
        [s.sample_rows,"paired-sample","同日名單配對樣本（不等於官方全市場）",[["date","日期"],["label","市場"],["eligible","可比"],["total","樣本數"],["advance_pct","上漲占比 %"]]]]){
        if(!arr?.length)continue;const more=node("details");more.append(node("summary",title+" · "+arr.length+" 筆"));ui.reading.bind(more,"breadth/"+key);
        more.addEventListener("toggle",()=>{if(more.open&&more.childElementCount===1)more.append(tables(plainTable(cols.map(c=>c[1]),
          arr.map(r=>cols.map(([k])=>k==="basis"?basis(r[k]):display(r[k]))))));});host.append(more);
      }
    }
    function barSvg(values,total,classes) {
      const svg=document.createElementNS("http://www.w3.org/2000/svg","svg");
      svg.setAttribute("viewBox","0 0 100 5");svg.setAttribute("preserveAspectRatio","none");svg.setAttribute("aria-hidden","true");svg.setAttribute("class","rw-composition");
      let at=0;values.forEach((v,i)=>{const rect=document.createElementNS(svg.namespaceURI,"rect"),width=100*v/total;
        for(const [k,val] of Object.entries({x:at,y:0,width,height:5,class:classes[i]}))rect.setAttribute(k,val);
        svg.append(rect);at+=width;});return svg;
    }
    function groupedRows(rows,key,render,title,into) {
      const groups=new Map();for(const row of rows){const k=key(row);if(!k)continue;if(!groups.has(k))groups.set(k,[]);groups.get(k).push(row);}
      if(!groups.size)return;
      const stack=node("div",null,"rs-source-grid");
      for(const [k,part] of groups){
        const g=ui.reading.group("coordinate/"+title+"/"+k,k);g.el.title=title;
        g.body.append(hint(part.length+" 筆來源觀測"));stack.append(g.el);ui.reading.paintNear(g.body,()=>{
          const pane=node("div");render(part,pane);g.body.replaceChildren(pane);});
      }
      into.append(titled(title),stack);
    }
    function holdings(s,host) {
      const x=s.summary||{};if(!x.holdings_date)return;
      const f=fig("ETF 實際持股"),values=node("div",null,"rw-stats");
      stat(values,"持股基準日",x.holdings_date);stat(values,"報表列數",x.holding_count);
      stat(values,"有證據的權重合計",x.observed_weight_pct,"%");f.append(values);
      if(x.comparison_status && x.comparison_status!=="not_requested") {
        const comparisons=node("div",null,"rw-stats");
        stat(comparisons,"可識別共同持股",x.shared_count,"檔");stat(comparisons,"已揭露共同權重",x.shared_reported_weight_pct,"%");
        stat(comparisons,"完整組合重疊",x.weighted_overlap_pct,"%");f.append(comparisons);
        f.append(hint("同一持股基準日、同一身分的兩筆 NAV 權重取較小者再加總。若分母、完整性或身分未核實，只列可核對的交集；— 不是 0%。"));
      }
      if(x.source_available_at)f.append(hint("這份揭露的發布時刻："+ui.receiptTime(x.source_available_at)+"（台北時間），不是持股基準日。"));
      if(x.source_observed_at)f.append(hint("本機取得時刻："+ui.receiptTime(x.source_observed_at)+"（台北時間）。"));
      const list=(s.rows||[]).filter(r=>finite(r.weight_pct));
      if(list.length)f.append(bars(list.slice(0,12).map(r=>({k:r.component_name||r.component_id,v:r.weight_pct})),
        "本頁前 "+Math.min(list.length,12)+" 個有 NAV 權重部位","%",true));
      host.append(f);
    }
    function delta(s,host){
      const rows=s.rows||[];
      if(rows.some(r=>r.right&&finite(r.strike))) {
        groupedRows(rows,r=>[r.date,r.product,r.series,r.expiry].join(" · "),(part,pane)=>{
          const strikes=new Map(),rights=[...new Set(part.map(r=>r.right))].sort();
          for(const r of part){if(!finite(r.strike))continue;if(!strikes.has(r.strike))strikes.set(r.strike,new Map());
            const by=strikes.get(r.strike);by.set(r.right,by.has(r.right)&&by.get(r.right)!==r.value?null:r.value);}
          const f=fig("按履約價對照 Delta（本頁合約）");
          f.append(tables(plainTable(["履約價",...rights],[...strikes].sort(([a],[b])=>a-b).map(([k,m])=>[display(k),...rights.map(t=>{
            const v=m.get(t),cell=node("span",shortValue(v),"rw-heat "+signClass(v));
            if(finite(v))cell.title=String(v);return cell;})]))));pane.append(f);
        },"取得日期／商品／到期別",host);
      }else if(rows.length)host.append(bars(rows.slice(0,12).map(r=>({k:[r.date,r.label,r.strike].filter(Boolean).join(" · "),v:r.value})),
        "策略敏感度（本頁觀測，非逐契約官方 Delta）",rows[0].unit||"Delta"));
    }
    function strikePlot(title,unit,points,lanes,{stems=false,emphasis=[],zero=false}={}){
      const f=fig(title);
      const have=points.filter(p=>finite(p.strike)&&lanes.some(l=>finite(l.get(p))));
      if(!have.length){f.append(hint("沒有可核對的數值；未補零。"));return f;}
      const valueRange=have.flatMap(p=>lanes.map(l=>l.get(p)).filter(finite));
      const xmin=points[0].strike,xmax=points.at(-1).strike,
        min=Math.min(...valueRange,...(zero?[0]:[])),max=Math.max(...valueRange,...(zero?[0]:[]));
      const ns="http://www.w3.org/2000/svg",svg=document.createElementNS(ns,"svg");
      const add=(parent,tag,attrs,text)=>{const n=document.createElementNS(ns,tag);
        for(const [key,val] of Object.entries(attrs))n.setAttribute(key,val);
        if(text!=null)n.textContent=text;parent.append(n);return n;};
      const X=k=>xmax===xmin?225:70+310*(k-xmin)/(xmax-xmin),Y=v=>max===min?83:140-116*(v-min)/(max-min);
      svg.setAttribute("viewBox","0 0 404 180");svg.setAttribute("class","rw-strike-plot");
      svg.setAttribute("role","img");svg.setAttribute("aria-label",title+"，依履約價，"+unit);
      add(svg,"line",{x1:70,y1:140,x2:380,y2:140,class:"rw-plot-axis"});
      if(min<0&&max>0)add(svg,"line",{x1:70,y1:Y(0),x2:380,y2:Y(0),class:"rw-plot-zero"});
      for(const v of [...new Set([min,max])])add(svg,"text",{x:65,y:Y(v)+4,"text-anchor":"end"},shortValue(v));
      const ends=xmax===xmin?[xmin]:[xmin,xmax];
      ends.forEach((v,i)=>add(svg,"text",{x:X(v),y:157,"text-anchor":ends.length===1?"middle":i?"end":"start"},display(v)));
      add(svg,"text",{x:225,y:174,"text-anchor":"middle"},"履約價");
      for(const k of emphasis.filter(finite))if(k>=xmin&&k<=xmax)
        add(svg,"line",{x1:X(k),y1:18,x2:X(k),y2:140,class:"rw-plot-pain"});
      lanes.forEach((lane,laneIndex)=>{
        const cl=laneIndex===0?"rw-plot-first":"rw-plot-second";
        let path="",connected=false;
        for(const p of points){
          const v=lane.get(p);if(!finite(v)){connected=false;continue;}
          const px=X(p.strike)+(stems?(laneIndex===0?-1.2:1.2):0),py=Y(v);
          const mark=stems?add(svg,"line",{x1:px,y1:Y(0),x2:px,y2:py,class:cl}):
            add(svg,"circle",{cx:px,cy:py,r:have.length>100?1.05:1.6,class:cl});
          add(mark,"title",{},lane.label+" · 履約價 "+p.strike+"："+String(v)+" "+unit);
          path+=(connected?"L":"M")+px.toFixed(2)+" "+py.toFixed(2);connected=true;
        }
        if(!stems)add(svg,"path",{d:path,class:cl});
      });
      const key=node("figcaption",lanes.map(l=>l.label).join(" ／ ")+" · "+unit);
      f.append(svg,key);return f;
    }
    const metricDefinitions=[
      ["delta","Delta","點／標的點"],["gamma","Gamma","Delta／標的點"],
      ["theta","Theta","點／日"],["vega","Vega","點／波動率百分點"],
      ["rho","Rho","點／利率百分點"],["iv_pct","IV 隱含波動率","%"],
    ];
    const payoutLabel="到期內含價值總額";
    const coord=(date,x)=>[date,x.product||"TXO",x.series,x.expiry].join(" · ");
    function optionRisk(s,host){
      const rows=new Map();
      for(const item of s.rows||[]){const key=coord(item.date,item),v=rows.get(key);
        if(v)v.push(item);else rows.set(key,[item]);}
      host.dataset.optionAnalytics="";
      const unitOf=(key,fallback)=>s.units?.[key]||fallback;
      const assumptions=s.assumptions;
      if(assumptions)host.append(hint([
        "模型 "+(s.model||"Black–76"),assumptions.premium_basis,assumptions.forward_basis,
        assumptions.rate_basis,assumptions.time_basis,assumptions.rho_basis,
      ].filter(Boolean).join(" · ")));
      for(const d of s.days||[]){
        if(!iso(d.date))continue;
        const shell=ui.reading.group("option-risk/day/"+d.date,d.date+" · 一般交易時段結算與未平倉");
        shell.el.dataset.chainDate=d.date;host.append(shell.el);
        if(!Array.isArray(d.expiries)||!d.expiries.length){shell.body.append(hint(d.note||"這天沒有可核對的契約鏈。"));continue;}
        for(const x of d.expiries){
          const k=coord(d.date,x),g=ui.reading.group("option-risk/expiry/"+k,[x.product||"TXO",x.series,x.expiry||"到期日未核對"].join(" · "));
          g.el.dataset.chainExpiry=x.expiry||"";shell.body.append(g.el);
          const part=rows.get(k)||[];
          const paint=()=>{
            const grid=node("div",null,"rs-chart-grid rw-option-grid");
            const pain=x.max_pain||{},ties=Array.isArray(pain.strikes)?pain.strikes.filter(finite):[];
            const oi=(x.oi_by_strike||[]).filter(p=>finite(p.strike)).sort((a,b)=>a.strike-b.strike);
            const p0=node("div",null,"rw-stats");
            const box=node("div",null,"research-stat");
            box.append(node("span","最大痛點（完整到期別的全市場未平倉）","research-note"),
              node("strong",ties.length?ties.map(display).join("、"):"未能核對"));
            p0.append(box);
            if(finite(pain.payout_points_contracts))stat(p0,"最低到期內含價值",pain.payout_points_contracts,"點×口");
            const missing=part.filter(r=>!finite(r.gamma)).length;
            stat(p0,"可推算五項敏感度",part.length-missing,"／ "+part.length+" 契約");
            g.body.replaceChildren(p0,hint("模型值以結算行情估計，與官方 Delta 不混用。此圖是未平倉分布，不是強制平倉地圖。"));
            if(!ties.length)g.body.append(hint(pain.reason||"未平倉、契約到期日或契約乘數未能同時核對，不報最大痛點。"));
            if(oi.length){
              grid.append(strikePlot("履約價 × 未平倉分布","口",oi,[{label:"買權未平倉",get:p=>p.call_oi},{label:"賣權未平倉",get:p=>p.put_oi}],
                {stems:true,emphasis:ties,zero:true}));
              if(oi.some(p=>finite(p.payout_points_contracts)))grid.append(strikePlot(payoutLabel,"點×口",oi,
                [{label:payoutLabel,get:p=>p.payout_points_contracts}],{emphasis:ties}));
              g.body.append(hint("圖例：實線／實色為買權，虛線／次色為賣權；標線為最大痛點。未平倉不是成交量，也不揭露清算價。"));
            }
            const points=strikeSeries(part,metricDefinitions.map(x=>x[0]));
            if(points.length)for(const [key,title,unit] of metricDefinitions){
              grid.append(strikePlot(title,unitOf(key,unit),points,["C","P"].map(t=>({label:rights[t],get:p=>p.values.get(t+"/"+key)})),{zero:key==="delta"}));
            }
            g.body.append(grid);
          };
          g.body.append(hint("捲到此到期別會顯示結算原值與研究圖表。"));ui.reading.paintNear(g.body,paint);
        }
      }
    }
    function observedStockSeries(s) {
      const dims=s.chart?.series_dimensions||[],cols=s.columns||[],by=new Map();
      for(const col of cols.filter(c=>s.chart?.metrics?.includes(c.key))) for(const r of s.rows||[]){
        const k=[col.label,...dims.map(d=>r[d])].join(" · ");if(!by.has(k))by.set(k,{label:k,unit:col.unit,series:[]});
        by.get(k).series.push({date:r.date,value:r[col.key],observed_at:r.observed_at});
      }
      return [...by.values()].filter(x=>x.series.some(p=>finite(p.value))).map(x=>({...x,series:x.series.sort((a,b)=>a.date.localeCompare(b.date))}));
    }
    function liquidations(s,host) {
      host.append(node("h4","全市場資料缺口"),hint(s.market_wide.note),hint(s.case_note));
      if(s.sync){
        const state={checked:"已檢查",credentials_rejected:"平台帳密未通過",waiting_credentials:"等待平台帳密",waiting_window:"等待每日開放時段",catching_up:"回補中",waiting_capacity:"等待暫存空間",error:"本次檢查失敗"};
        const x=s.sync.sources, say=k=>state[x[k]]||"狀態未知";
        host.append(node("h4","資料檢查狀態"),hint("最近檢查："+s.sync.checked_at+"；評議中心："+say("foi")+
          (s.sync.foi_edition?"（官方版次 "+s.sync.foi_edition+"）":"")+"；裁判每日異動："+say("judicial_delta")+
          "；裁判歷史："+say("judicial_archives")+(s.sync.months_pending!=null?"，尚有 "+s.sync.months_pending+" 個月檔待核對":"")+
          "。另有 "+s.sync.unadmitted_documents+" 份關鍵字命中文件未列為已確認事件。"));
      }
      const cases=(s.rows||[]).filter(r=>Number.isSafeInteger(r.quantity)&&r.quantity>0);
      if(cases.length){
        // An option leg and a mini future are not interchangeable units of exposure.
        const groups=new Map();
        for(const r of cases){
          if(!groups.has(r.product))groups.set(r.product,[]);
          groups.get(r.product).push({k:r.date+" · "+r.label,v:r.quantity});
        }
        for(const [product,items] of groups)host.append(bars(items,product+"｜各個案確認沖銷口數","口",true));
        for(const r of cases){
          const block=node("div",null,"rs-chart-slot");
          block.dataset.liquidationCase=r.case_key||"";
          const title=node("h4");title.append(safeLink(r.label,r.url));
          const clock=r.time_note||(r.execution_start?r.execution_start+" 開始執行":"未揭露沖銷時刻");
          block.append(title,node("p",r.date+" · "+clock+"（臺北時間）"),hint("裁判／評議決定日 "+r.decision_date));
          if(r.evidence)block.append(hint(r.evidence));
          if(r.sources?.length>1){
            const sources=node("p");
            sources.append("同一事件，另見：");
            r.sources.slice(1).forEach((d,i)=>{if(i)sources.append(" · ");sources.append(safeLink(d.label,d.url));});
            block.append(sources);
          }
          if(r.parts?.length)block.append(tables(plainTable(
            ["契約期間","被沖銷部位","履約價（點）","沖銷口數","已揭露的成交價（點）"],
            r.parts.map(p=>[p.contract||"未列契約",p.position,display(p.strike),display(p.quantity),
              p.fills?.map(f=>(f.strike?"履約 "+display(f.strike)+"：":"")+display(f.price)+" 點"+
                (f.quantity==null?"（口數未列）":" × "+display(f.quantity)+" 口")).join("；")||"—"]))));
          host.append(block);
        }
      }
      const routes=node("div",null,"rs-chart-grid");
      for(const c of s.channels){
        const card=node("div",null,"rs-chart-slot"),links=node("p");
        c.links.forEach((l,i)=>{if(i)links.append(" · ");links.append(safeLink(l.label,l.url));});
        card.append(node("h4",c.label),node("strong",c.status),hint(c.note));
        if(links.childNodes.length)card.append(links);routes.append(card);
      }
      host.append(node("h4","免費查核管道"),routes);
    }
    function draw(s,family,topic) {
      const out=node("div",null,"rl-charts");out.dataset.view=family;
      const seq=goodSeries(s);if(!seq.length&&s.chart)seq.push(...observedStockSeries(s));
      const rows=s.rows||[],comparison=node("div"),detail=node("div");
      out.append(comparison,detail);const focus=seriesPicker(seq,detail,family);
      if(family==="rotation")rotation(seq,comparison,focus);
      if(family==="breadth")breadth(s,comparison);
      if(family==="holdings")holdings(s,comparison);
      if(family==="sensitivities"){
        if(Array.isArray(s.days))optionRisk(s,comparison);
        else delta(s,comparison);
      }
      if(family==="liquidations")liquidations(s,comparison);
      if(topic==="news"&&s.archive_summary){
        const a=s.archive_summary,f=fig("整份新聞封存的日期與資料品質"),facts=node("div",null,"rw-stats");
        stat(facts,"已驗收文章列",a.articles);stat(facts,"原始文章分區",a.parts);
        f.append(facts,hint("此概覽涵蓋整份已驗收封存，不是目前日期篩選的篇數。刊載日期、只有日期標籤、完全無日期三者分開；只顯示原標題。"),
          tables(plainTable(["原生類型","篇列數","缺標題","最早來源日期","最晚來源日期"],a.kinds.map(x=>[
            x.label,display(x.rows),display(x.missing_title),x.first||"—",x.last||"—"]))));
        const rows=new Map();for(const c of a.clocks)rows.set(c.label,(rows.get(c.label)||0)+c.rows);
        f.append(bars([...rows].map(([k,v])=>({k,v})).sort((a,b)=>b.v-a.v),"來源時間的可信程度","列",true));comparison.append(f);
      }
      if(family==="flows"&&seq.length) {
        const latest=seq.flatMap(l=>l.series.map(p=>p.date)).sort().at(-1);
        const units=new Set(seq.map(x=>x.unit));if(units.size===1)comparison.append(bars(seq.map(x=>({
          k:baseName(x),v:x.series.find(p=>p.date===latest)?.value})),latest+" · 各法人同日淨買賣",seq[0].unit));
      }
      if(topic==="branches")groupedRows(rows,r=>r.date,(part,pane)=>{
        const rank=part.filter(r=>finite(r.net)).sort((a,b)=>Math.abs(b.net)-Math.abs(a.net));
        if(rank.length)pane.append(bars(rank.map(r=>({k:r.broker||r.broker_id,v:r.net})),
          "本批 "+rank.length+" 個分點 · 按淨額絕對值","來源原單位"));
      },"分點觀測日",comparison);
      if(topic==="futures_oi")groupedRows(rows,r=>[r.date,r.product].join(" · "),(part,pane)=>
        pane.append(bars(part.map(r=>({k:r.contract_month,v:r.open_interest})),"各到期月未平倉（不跨月加總）","口",true)),"觀測日／期貨商品",comparison);
      if(topic==="holders")groupedRows(rows.filter(r=>tierRows(r).length),r=>r.date,(part,pane)=>{
        const tiers=tierRows(part[0]);pane.append(bars(tiers.map(x=>({k:x.label,v:x.pct})),"原生持股級距占比（不含調整及合計列）","%",true));
      },"持股分級觀測日",comparison);
      if(topic==="etf_nav"){
        const p=rows.find(r=>finite(r.premium_pct));
        if(p){const v=p.premium_pct;comparison.append(bars([{k:p.date,v}],v>0?"相對淨值為溢價":v<0?"相對淨值為折價":"相對淨值持平","%"));}
      }
      if(topic==="governance"){
        const labels=[["chair_ceo","董事長兼任總經理"],["meeting_type","股東會類別"],["election_method","選任方式"],["nomination_system","採提名制"]];
        const list=rows.filter(r=>r.meeting_date||labels.some(([k])=>r[k]!=null));
        groupedRows(list,r=>r.date,(part,pane)=>{const dl=node("dl",null,"research-info-grid");
          for(const r of part)for(const [k,title] of [["meeting_date","來源所載股東會日"],...labels]){
            if(r[k]==null)continue;const dd=node("div");dd.append(node("dt",title),node("dd",display(r[k])));dl.append(dd);
          }pane.append(hint("依資料觀測日選取。股東會日期另列；未記載不等於否。"),dl);
        },"治理資料觀測日",comparison);
      }
      return out;
    }
    function profile(output, key) {
      const p=output.profile, elem=node("div",null,"rw-profile");
      if(!p)return elem;
      const facts=node("div",null,"rw-stats");
      stat(facts,"篩選後列數",p.rows);stat(facts,"非空原值",p.nonblank_valid_rows??p.valid_rows);stat(facts,"原始缺值",p.null_rows);
      if(p.blank_string_rows)stat(facts,"原表空字串（不是零）",p.blank_string_rows);
      if(p.undated_rows)stat(facts,"無可用日期",p.undated_rows);
      if(p.not_displayable_rows)stat(facts,"不可展示列",p.not_displayable_rows);
      elem.append(facts, hint((p.start_date||"無日期")+" ～ "+(p.end_date||"無日期")+" · 觀測期不等於發布時刻。"));
      if(p.value_presence==="only_blank_strings")elem.append(hint("原表有報表列，但這個欄位未填；不能視為數值 0。"));
      if(p.first || p.last) elem.append(hint(p.first_last_order==="physical_row"?"首末依原檔列序，不代表最早與最晚公布。":"首末依來源觀察時間，同時點依原檔列序。"),tables(plainTable(["原始觀測","期間","值"],[["首筆",p.first?.time||p.first?.date,display(p.first?.value)],
        ["末筆",p.last?.time||p.last?.date,display(p.last?.value)]])));
      if(p.chart?.kind==="numeric_envelope") {
        const f=fig("全期間原值範圍"),b=p.chart.buckets||[];
        const svg=document.createElementNS("http://www.w3.org/2000/svg","svg"),ns=svg.namespaceURI;
        const numeric=v=>typeof v==="number"&&finite(v)?v:null;
        const valid=b.filter(x=>numeric(x.min)!==null && numeric(x.max)!==null);
        if(valid.length){const lo=valid.reduce((m,r)=>Math.min(m,r.min),Infinity),hi=valid.reduce((m,r)=>Math.max(m,r.max),-Infinity);
          const first=Date.parse(b[0].start),last=Date.parse(b.at(-1).end);
          const X=r=>last>first?8+584*((Date.parse(r.start)+Date.parse(r.end))/2-first)/(last-first):300;
          const Y=v=>hi>lo?132-120*(v-lo)/(hi-lo):72;
          svg.setAttribute("viewBox","0 0 600 148");svg.setAttribute("class","rw-band");svg.setAttribute("role","img");
          svg.setAttribute("aria-label","每格的實測最小值到最大值；無觀測不連線");
          for(const r of valid){
            const mark=document.createElementNS(ns,"line");const x=X(r),y=Y(r.max),y2=Y(r.min);
            for(const [k,v] of Object.entries({x1:x,x2:x,y1:y,y2:y===y2?y2+.7:y2}))mark.setAttribute(k,v);
            const title=document.createElementNS(ns,"title");title.textContent=r.start+" ～ "+r.end+"："+display(r.min)+" ～ "+display(r.max);mark.append(title);svg.append(mark);}
          f.append(svg,hint("縱軸 "+display(lo)+" ～ "+display(hi)+"；每格為同維度實際極值，不是平均或插值。"));
        }else f.append(hint("原值無法無損轉為繪圖數字；請查看精確原值表。"));
        const raw=node("details");ui.reading.bind(raw,"archive/profile/"+key);raw.append(node("summary","各期間精確原值與筆數"),tables(plainTable(["起","迄","筆數","有列的日／月／季數","最小","最大","首筆","末筆"],
          b.map(r=>[r.start,r.end,r.rows,r.observed_units+"／"+r.calendar_units,r.min??"—",r.max??"—",r.first??"—",r.last??"—"]))));f.append(raw);elem.append(f);
      }else if(p.chart?.reason) {
        const reason={mixed_dimensions:"有多個股票、契約或類別，不能連成同一條線。",unknown_dimension:"維度未能核對，不繪製混合序列。",
          mixed_clock_grain_or_basis:"時間基準或粒度不同，不合併繪圖。",no_observed_time:"來源沒有可核對的觀測日。"};
        elem.append(hint(reason[p.chart.reason]||"沒有單一可核對的時間數列。"));
      }
      if(p.chart?.kind!=="numeric_envelope"&&p.coverage_chart?.kind==="dated_row_counts")
        elem.append(timeChart({title:"全期間各期有值與原始列數",unit:"列",bars:true,
          rows:p.coverage_chart.buckets.map(b=>({date:b.start,period:b.start+" ～ "+b.end,value:b.rows}))}));
      if(p.categories?.exact && Array.isArray(p.categories.counts) && p.categories.counts.length)
        elem.append(bars(p.categories.counts.map(x=>({k:display(x.value),v:x.rows})),"全期間原生類別頻數","列",true));
      else if(p.categories && !p.categories.exact)elem.append(hint("類別至少 "+display(p.categories.min_distinct)+" 種；不以樣本排名冒充完整分布。"));
      return elem;
    }
    function observations(meta,rows) {
      const frame=node("div",null,"rs-record-figure");
      const dated=r=>r.date||r.period_start;
      const valid=rows.filter(r=>r.state==="observed"&&r.value!==null&&
        !(typeof r.value==="string"&&!r.value.trim())),timed=rows.filter(r=>iso(dated(r)));
      const dimensions=new Set(rows.map(r=>JSON.stringify(r.dimensions||{})));
      const oneClock=new Set(timed.map(r=>r.native_period?"period":r.source_time?"clock":"day")).size===1;
      const numeric=r=>r.chart_value??r.value;
      const occurrences=new Map();let conflict=false;
      for(const r of timed){const d=dated(r),prior=occurrences.get(d);
        // Rendering may fold only identical native periods/values, never a
        // conflicting correction, a different instant, or a null/value pair.
        if(prior&&(prior.source_time!==r.source_time||prior.native_period!==r.native_period||
           prior.state!==r.state||prior.value!==r.value))conflict=true;
        else occurrences.set(d,r);
      }
      const canPlot=(meta.value_kind==="number"||valid.some(r=>finite(r.chart_value)))&&!meta.identifier&&timed.length===rows.length&&oneClock&&!conflict&&dimensions.size===1&&
        !Object.values(rows[0]?.dimensions||{}).some(x=>x==null)&&valid.every(r=>finite(numeric(r)))&&valid.length;
      if(canPlot){
        const points=[...occurrences.values()].map(r=>({date:dated(r),period:r.native_period||r.source_time,value:r.state==="observed"?numeric(r):null}))
          .sort((a,b)=>a.date.localeCompare(b.date));
        frame.append(timeChart({title:meta.field+" · 本批原值",rows:points,bars:points.length===1,gaps:"observed_only"}),
          hint("同一維度的原觀測值；同日期的相同值只畫一次，原始列仍全保留。其餘期間往下讀。"));
      }else if(timed.length){
        const seen=new Map();for(const r of timed){const d=dated(r),prev=seen.get(d)||{date:d,period:r.native_period,value:0};prev.value++;seen.set(d,prev);}
        const points=[...seen.values()].sort((a,b)=>a.date.localeCompare(b.date));
        frame.append(timeChart({title:"本批各期觀測筆數",unit:"列",rows:points,bars:true}),
          hint("同一期可能有多個標的、維度或精度；此圖只計列，數值請看原表。"));
      }else if(valid.length&&(meta.value_kind==="text"||meta.value_kind==="flag")){
        const counts=new Map();for(const r of valid)counts.set(r.value,(counts.get(r.value)||0)+1);
        if(counts.size<=8)frame.append(bars([...counts].map(([k,v])=>({k:display(k),v})),"本批原生類別頻數（沒有日期軸）","列",true));
      }
      if(!frame.childElementCount)frame.append(hint("這批沒有可畫成時間圖的已核對原值；仍列出確切原值或缺值。"));
      return frame;
    }
    return {draw,profile,bars,observations};
  }
  return {create,sectorMatrix,tierRows,strikeSeries,signClass};
});
