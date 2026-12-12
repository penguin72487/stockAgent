"use strict";

/* Native StockAgent views. The decoder accepts only the dated projection for
 * the current selection. Charts never run a model or fetch a provider. */
(function installResearch(global) {
  const D = global.StockAgentDashboard;
  const doc = global.document;
  const page = doc?.body?.dataset.researchPage;
  if (!D || !["stock", "market"].includes(page)) return;
  const stock = page === "stock";
  const R = global.StockAgentResearchReading;
  const $ = D.byId;
  const selectedPeriod=()=>global.StockAgentResearchLibrary?.period();
  const number = (value) => typeof value === "number" && Number.isFinite(value);
  const fmt = (value) => number(value) ? D.formatNumber(value, {maximumFractionDigits: 2}) : "—";
  const pct = (v) => number(v) ? `${fmt(v * 100)}%` : "—";
  const signed = (v, suffix = "") => number(v) ? `${v > 0 ? "+" : ""}${fmt(v)}${suffix}` : "—";
  const code = (v) => typeof v === "string" && /^[0-9]{4,6}[A-Z]?$/.test(v);
  const iso = (v) => typeof v === "string" && /^\d{4}-\d{2}-\d{2}$/.test(v);
  const el = (tag, text, cls) => {
    const node = doc.createElement(tag);
    if (text != null) node.textContent = String(text);
    if (cls) node.className = cls;
    return node;
  };
  const note = (text) => el("p", text, "research-note");
  const stamp = new Intl.DateTimeFormat("zh-TW", {timeZone: "Asia/Taipei", year: "numeric", month: "2-digit",
    day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"});
  const clock = (v) => typeof v === "string" && Number.isFinite(Date.parse(v)) ? stamp.format(new Date(v)) : "時鐘未驗證";
  const phases = {opening: "現股開盤", preopen: "08:30 盤前參考", futures_preopen: "08:45 期貨參考",
    close: "盤後收盤參考", ledger: "已提交／回放", replay: "回放"};
  const phaseMeaning = {
    preopen: "盤前參考：沿用最近完成交易日的價格，在今日盤前來源驗收後重新計算。不是開盤執行訊號。",
    futures_preopen: "期貨參考：只用可核對的個股／ETF 期貨首筆更新開盤特徵。沒有可用切點時，本階段可能不發布。",
    opening: "正式現股流程：盤中可能多次修訂。分數、SHAP 和特徵排名只對應卡片所列的發布版本。",
    close: "收盤參考：當日官方收盤來源驗收後單獨計算。它能解釋收盤版，但不能回補開盤版的原始輸入。",
    ledger: "帳本已提交或明標的研究回放。不是盤前、期貨或收盤的參考發布。",
  };
  const basis = {
    session_open: "已觀測本交易日開盤", last_real_trade_carried_no_first_print: "已證實尚無首筆，使用前次成交參考",
    last_real_trade_provisional_source_unknown: "暫用前次成交參考，開盤資料仍未知", last_trade_reference_unavailable: "缺前次成交參考",
    unresolved_source: "開盤輸入未驗證", counterfactual_official_daily_open_no_intraday_clock: "官方日開盤回放，無當時首筆時鐘證據",
  };
  const featureStates = {withheld: "此模式的原始輸入及衍生代理不對外公開。", pair_unverified: "沒有同模型、同遮罩、同基底的開盤對照；不列推測的特徵排名。",
    decision_only: "這一版有權重證據，但沒有可驗證的逐股特徵歸因。"};

  function anchor(text, href, cls = "text-link") {
    if (!href) return el("span", text);
    const link = el("a", text, cls);
    link.href = href;
    return link;
  }

  function linkedSource(label, url) {
    const href = typeof url === "string" && /^https:\/\/data\.gov\.tw\/dataset\/\d+$/.test(url) ? url : "";
    return anchor(label, href);
  }

  function scalar(title, value) {
    const card = el("div", null, "research-stat");
    card.append(el("span", title, "research-note"), el("strong", value));
    return card;
  }

  function largeFact(title,value,unit) {
    if (!number(value)) return scalar(title,"—");
    const scale=Math.abs(value)>=1e8?[1e8,"億"]:Math.abs(value)>=1e4?[1e4,"萬"]:[1,""];
    const cell=scalar(title,`${fmt(value/scale[0])} ${scale[1]}${unit}`);
    cell.title=`${fmt(value)} ${unit}`;
    cell.querySelector("strong").setAttribute("aria-label",cell.title);
    return cell;
  }

  function plainTable(headings, contents) {
    const table = el("table", null, "research-records");
    const header = table.createTHead().insertRow();
    for (const heading of headings) {
      const item = el("th", heading);
      item.scope = "col";
      header.append(item);
    }
    const body = table.createTBody();
    for (const row of contents) {
      const tr = body.insertRow();
      for (const value of row) {
        const td = tr.insertCell();
        if (value && typeof value === "object") td.append(value);
        else td.textContent = String(value ?? "—");
      }
    }
    return table;
  }

  function timeChart({title, unit, rows, display = fmt, source, license, bars = false}) {
    const figure = el("figure", null, "research-chart");
    const valid = Array.isArray(rows) ? rows.filter(row => iso(row?.date) && Number.isFinite(Date.parse(row.date))) : [];
    const values = valid.filter(row => number(row.value));
    const latest = values.at(-1);
    const head = el("header");
    head.append(el("h3", title), el("strong", latest ? `${display(latest.value)} ${unit || ""}` : "—"));
    figure.append(head);
    if (!latest) {figure.append(note("所選日期沒有可核對的觀測。")); return figure;}
    const svg = D.svgElement("svg", {viewBox: "0 0 600 156", preserveAspectRatio: "none", "aria-hidden": "true"});
    const x0 = Date.parse(valid[0].date), x1 = Date.parse(valid.at(-1).date);
    const rawMin = values.reduce((m,r)=>Math.min(m,r.value),bars ? 0 : Infinity);
    const rawMax = values.reduce((m,r)=>Math.max(m,r.value),bars ? 0 : -Infinity);
    const spread = rawMax - rawMin || Math.max(Math.abs(rawMax) * 0.01, 0.1);
    const ymin = rawMin - (bars && rawMin===0 ? 0 : spread * 0.08);
    const ymax = rawMax + spread * 0.1;
    const tr = (row) => [x0 === x1 ? 300 : 6 + 588 * (Date.parse(row.date) - x0) / (x1 - x0),
      146 - 134 * (row.value - ymin) / (ymax - ymin)];
    [12, 79, 146].forEach(y => svg.append(D.svgElement("line", {x1: 0, x2: 600, y1: y, y2: y, class: "chart-guide"})));
    let svgPath = "", connected = false;
    const width = Math.min(16, 360 / valid.length);
    for (const row of valid) {
      if (!number(row.value)) {connected = false; continue;}
      const [x, y] = tr(row);
      if (bars) {const y0=tr({date:row.date,value:0})[1];svgPath+=`M${x.toFixed(2)},${y0.toFixed(2)}V${y.toFixed(2)}`;}
      else {svgPath += `${connected ? "L" : "M"}${x.toFixed(2)},${y.toFixed(2)}`; connected = true;}
    }
    svg.append(D.svgElement("path", {d: svgPath, class: bars?"chart-stick":"series",...(bars?{"stroke-width":Math.max(.45,width)}:{})}));
    const marker = D.svgElement("circle", {r: 4, class: "chart-mark"});
    svg.append(marker);
    figure.append(svg);
    const axis = el("div", null, "chart-axis");
    axis.append(el("span", valid[0].date), el("span", `縱軸 ${display(ymin)} ～ ${display(ymax)} ${unit || ""}`), el("span", valid.at(-1).date));
    figure.append(axis);
    const pickerLabel = el("label", null, "chart-picker");
    const readout = el("span");
    const picker = el("input");
    picker.type = "range"; picker.min = 0; picker.max = valid.length - 1; picker.value = valid.length - 1;
    picker.setAttribute("aria-label", `${title}：選擇觀測日`);
    function update(index) {
      const row = valid[index];
      if (!row) return;
      const value = number(row.value);
      marker.setAttribute("visibility", value ? "visible" : "hidden");
      if (value) {const [x, y] = tr(row); marker.setAttribute("cx", x); marker.setAttribute("cy", y);}
      readout.textContent = `${row.period || row.date} · ${value ? `${display(row.value)} ${unit || ""}` : "無可核對值"}`
        + (row.observed_at ? ` · 取得 ${clock(row.observed_at)}` : "");
      picker.setAttribute("aria-valuetext", readout.textContent);
    }
    picker.addEventListener("input", () => update(Number(picker.value)));
    pickerLabel.append(readout, picker);
    figure.append(pickerLabel);
    update(Number(picker.value));
    if (source) {const footer = el("figcaption", null, "research-note"); footer.append(linkedSource(source, license)); figure.append(footer);}
    return figure;
  }

  function diverge(left, right, max) {
    const box = el("div", null, "research-delta");
    box.setAttribute("aria-hidden", "true");
    const negative = el("meter", null, "research-short reverse"), positive = el("meter", null, "research-long");
    negative.max = positive.max = max || 1; negative.value = left; positive.value = right;
    box.append(negative, positive);
    return box;
  }

  let decisionName = "", officialName = "", profileName = "";
  function paintStockTitle(symbol) {
    const name = officialName || profileName || decisionName;
    $("research-title").textContent = `${symbol}${name ? ` ${name}` : ""}`;
  }

  function renderStock(data,other=null) {
    if(!other){decisionName = data.name || "";
    paintStockTitle(data.symbol);
    const asof = data.session_date || "交易日待核對";
    $("macro-link").href = `/tw-day-trade/market/${iso(data.session_date) ? `?date=${data.session_date}` : ""}`;
    $("research-caption").textContent = `${asof} · ${phases[data.view]} · 模擬與研究`;
    $("decision-phase-meaning").textContent = phaseMeaning[data.view] || "";}
    const status = {
      linked_revision_unavailable: "找不到連結指定的原版訊號；下方如有其他模型或較新版本，僅供比對，未替換原版。",
      linked_revision_no_target: "已核對指定版本：該模型已發布，但此版沒有這檔股票的非零目標。",
      observed: `${data.models.length} 個模型在此範圍有非零目標。`,
      unverified: "尚未取得可核對的此階段訊號或帳本。",
      no_nonzero_target_in_verified_publications: "已核對可讀的此階段發布，沒有這檔的非零目標。",
    }[data.decision_state] || "尚未取得可核對的訊號。";
    const span = data.view !== "ledger" && data.published_modes ? ` 已核對 ${data.published_modes} 個已發布模式。` : "";
    (other?.status||$("decision-status")).textContent = status + span;
    const coverage = other?.coverage||$("mode-coverage");
    const modes = Array.isArray(data.mode_coverage) ? data.mode_coverage : [];
    if (modes.length) {
      const detail = el("details", null, "research-coverage"), list = el("ul");
      detail.append(el("summary", `查看 ${modes.length} 個啟用模式：有目標、無目標或證據待核對`));
      for (const mode of modes) {
        const item = el("li");
        item.append(el("span", mode.label), el("strong", {target:"有非零目標",no_target:"此版無目標",unverified:"無此階段發布證據"}[mode.state] || "待核對"));
        list.append(item);
      }
      detail.append(list);R.bind(detail,"coverage/"+data.view); coverage.replaceChildren(detail);
    } else coverage.replaceChildren();
    const maxEffect = Math.max(0.0001, ...data.models.flatMap(model => (model.feature_effects || [])
      .filter(effect => number(effect.delta_weight)).map(effect => Math.abs(effect.delta_weight))));
    (other?.cards||$("decision-models")).replaceChildren(...data.models.map(model => {
      const card = el("article", null, "research-card");
      const pinned = Boolean(data.selected_key && model.key === data.selected_key);
      card.dataset.pinned = String(pinned);
      const header = el("header");
      const long = model.target_weight > 0;
      header.append(el("h3", model.label), el("span", long ? "多頭" : "空頭", `research-chip research-${long ? "long" : "short"}`));
      const facts = el("dl");
      [["目標權重", pct(model.target_weight)], ["模型原始權重", pct(model.model_weight)], ["模型分數", fmt(model.score)]].forEach(([k,v]) => {
        const item = el("div"); item.append(el("dt", k), el("dd", v)); facts.append(item);
      });
      card.append(header, note(`${pinned ? "連結指定版本 · " : ""}${phases[model.view] || "已提交"} · ${model.revision != null ? `第 ${model.revision} 版 · ` : ""}${clock(model.signal_at)}`), facts);
      global.StockAgentScoreAttribution?.attach(card, data, model);
      if (model.observed_input_basis && basis[model.observed_input_basis]) card.append(note(basis[model.observed_input_basis]
        + (iso(model.observed_input_date) ? ` · 來源交易日 ${model.observed_input_date}` : "")));
      if (model.feature_date && iso(model.feature_date)) card.append(note(`模型資料截點：${model.feature_date}`));
      if (model.tradable === false || model.can_buy === false || model.can_sell === false) {
        card.append(note([model.tradable === false && "不可交易", model.can_buy === false && "買入受限", model.can_sell === false && "賣出受限"].filter(Boolean).join(" · ")));
      }
      const impacts = Array.isArray(model.feature_effects) ? model.feature_effects : [];
      if (!impacts.length && !model.score_attribution) card.append(note(featureStates[model.feature_state] || featureStates.decision_only));
      for (const impact of impacts) {
        if (impact.contract !== "observed_opening_overlay_weight_delta_v1" || !number(impact.delta_weight)) continue;
        const label = el("div");
        label.append(el("strong", `開盤跳空更新 ${signed(impact.delta_weight * 100, " 個百分點")}`),
          diverge(Math.max(0, -impact.delta_weight), Math.max(0, impact.delta_weight), maxEffect),
          note(`第 ${impact.previous_revision} → ${impact.revision} 版：${pct(impact.before_model_weight)} → ${pct(impact.after_model_weight)}。全市場開盤跳空一起更新，不是單股因果或完整重要性排名。`));
        card.append(label);
      }
      return card;
    }));
  }

  let phaseScope="",phaseStops=[],phaseRefresh=[];
  function stages(data){
    const target=$("decision-stages");if(!target)return;
    const identity=[data.symbol,data.session_date,data.view].join("|");
    if(identity===phaseScope){for(const fn of phaseRefresh)fn();return;}
    for(const stop of phaseStops)stop();phaseStops=[];phaseRefresh=[];phaseScope=identity;target.replaceChildren();
    for(const phase of ["preopen","futures_preopen","opening","close","ledger"]){
      if(phase===data.view)continue;
      const g=R.group("phase/"+phase,phases[phase]),status=note("捲動至此會自動核對已發布的訊號。"),coverage=el("div"),cards=el("div",null,"research-models");
      g.el.dataset.phase=phase;g.body.append(note(phaseMeaning[phase]),status,coverage,cards);target.append(g.el);
      const slot=D.createLatestRequest();let lastAt=0,stamp="",loading=false;
      async function get(){if(!g.el.isConnected||loading)return;loading=true;lastAt=Date.now();const c=slot.begin();
        try{const q=new URLSearchParams({symbol:data.symbol,date:data.session_date,view:phase});
          const v=await D.fetchJson("/tw-day-trade/api/stock-research?"+q,{signal:c.signal,timeoutMs:25000});
          if(!c.isCurrent()||!g.el.isConnected)return;
          if(v.contract!=="tw_stock_research_v1"||v.read_only!==true||v.symbol!==data.symbol||v.session_date!==data.session_date||v.view!==phase||!Array.isArray(v.models))throw Error();
          const {observed_at,...rest}=v,tag=JSON.stringify(rest);
          if(tag!==stamp||status.dataset.failed){renderStock(v,{cards,status,coverage});stamp=tag;delete status.dataset.failed;}
        }catch{if(c.isCurrent()&&g.el.isConnected){status.dataset.failed="1";const b=el("button","重試 "+phases[phase]);b.type="button";b.onclick=get;
          status.replaceChildren(doc.createTextNode(stamp?"暫時無法更新；保留上次讀取。":"此階段暫時無法讀取。"),b);}}
        finally{loading=false;c.finish();}
      }
      R.near(g.body,get);phaseStops.push(()=>{slot.abort();R.drop(g.body);});
      phaseRefresh.push(()=>{const b=g.body.getBoundingClientRect();if(lastAt&&Date.now()-lastAt>=60000&&
        R.visible(g.body)&&b.bottom>=0&&b.top<innerHeight)void get();});
    }
  }

  function renderStockHistory(data) {
    officialName = data.name || "";
    paintStockTitle(data.symbol);
    const rows = data.rows;
    const last = rows.at(-1);
    $("stock-source-status").textContent = last ? `截至 ${last.date} · ${rows.length} 個交易日`
      : "找不到所選區間可公開的官方日行情。";
    $("stock-summary").replaceChildren(...(last ? [scalar("市場", last.venue === "TWSE" ? "上市" : "上櫃"),
      scalar(`正式收盤 · ${last.date}`, `${fmt(last.close)} 元`), scalar("正式開盤", `${fmt(last.open)} 元`),
      scalar("最高／最低", `${fmt(last.high)}／${fmt(last.low)}`), largeFact("成交量",last.volume_shares,"股"),
      largeFact("成交金額",last.turnover,"元"), largeFact("成交筆數",last.trade_count,"筆")] : []));
    const charts = el("div", null, "research-charts");
    if (last) {
      const provenance = {source: last.source, license: last.license};
      charts.append(timeChart({...provenance, title: "官方收盤走勢", unit: "元", rows: rows.map(r => ({...r, value: r.close}))}),
        timeChart({...provenance, title: "成交量", unit: "股", rows: rows.map(r => ({...r, value: r.volume_shares})), bars: true}));
    }
    $("stock-chart").replaceChildren(charts);
  }

  let consensus, marketDay, listed = 40;
  function renderConsensusList() {
    if (!consensus) {$("consensus-list").replaceChildren(); return;}
    const choice = $("consensus-filter").value, search = $("consensus-search").value.trim().toLowerCase();
    const rows = consensus.symbols.filter(s => (choice === "all" || (choice === "mixed" ? s.long > 0 && s.short > 0
      : choice === "long" ? s.long > 0 && !s.short : s.short > 0 && !s.long))
      && (!search || `${s.symbol} ${s.name || ""}`.toLowerCase().includes(search)));
    const table=plainTable(["標的","多頭模型","空頭模型"],[]),host=el("div");host.append(note(`符合 ${rows.length} 檔`),table);
    $("consensus-list").replaceChildren(...(rows.length?[host]:[note("沒有符合篩選的標的。")]));
    if(rows.length)R.chunks(host,rows,part=>{for(const s of part){const tr=table.tBodies[0].insertRow();
      tr.insertCell().append(anchor(`${s.symbol} ${s.name||""}`,D.stockResearchHref(s.symbol,{date:marketDay})));
      tr.insertCell().textContent=s.long;tr.insertCell().textContent=s.short;}});
  }

  function renderMarket(data) {
    $("research-caption").textContent = `${data.session_date || "交易日待核對"} · 市場日資料與模型目標`;
    if(!D.isOwnerView())$("market-trends").replaceChildren(...(data.series.length ? data.series.map(timeChart) : [note("交易日待核對。")]));
    consensus = data.consensus; marketDay = data.session_date;
    $("consensus-controls").hidden = !consensus?.published_modes;
    if (!consensus?.published_modes) {
      $("market-consensus").replaceChildren(note(consensus ? "該日尚無可驗證的開盤發布。" : "歷史日期只顯示可核對的市場資料；目前模式觀察限最新交易日。"));
      $("consensus-list").replaceChildren();
      return;
    }
    const facts = el("div", null, "research-facts");
    const c = consensus.distribution;
    const coverage = Number.isInteger(consensus.configured_modes)
      ? `${consensus.published_modes}／${consensus.configured_modes}` : consensus.published_modes;
    facts.append(scalar("已核對發布／配置", coverage), scalar("非零目標標的", consensus.targeted_symbols),
      scalar("僅多", c.long_only), scalar("僅空", c.short_only), scalar("方向分歧", c.mixed));
    const detail = el("details"), list = el("ul", null, "research-mode-list");
    const max = Math.max(...consensus.modes.flatMap(mode => [mode.long, mode.short]), 1);
    for (const mode of consensus.modes) {
      const row = el("li"), right = el("div");
      right.append(diverge(mode.short, mode.long, max), el("span", `空 ${mode.short} ／ 多 ${mode.long}`, "research-note"));
      row.append(el("span", mode.label), right); list.append(row);
    }
    detail.append(el("summary", "各模式方向比較"), list);R.bind(detail,"market/consensus");
    const gaps = [];
    if (consensus.unverified_modes > 0) gaps.push(`${consensus.unverified_modes} 個模式未驗證，不能當零訊號`);
    if (consensus.excluded_ambiguous_targets > 0) gaps.push(`排除 ${consensus.excluded_ambiguous_targets} 組方向相衝突的模式／標的`);
    $("market-consensus").replaceChildren(facts, ...(gaps.length ? [note(gaps.join("；") + "。")] : []), detail);
    renderConsensusList();
  }

  // Macro releases and security facts have independent provenance and may be
  // slower than a signal pointer. A failed or late optional request may not
  // erase a signal or display the previous stock's profile.
  function renderProfile(data) {
    const types = {listed_company:"上市公司",otc_company:"上櫃公司",listed_etf:"上市 ETF"};
    profileName = data.display_name || ""; paintStockTitle(data.symbol);
    const holder = $("native-facts"), status = $("native-status");
    const groups = new Map();
    const sources = new Map(data.sources.map(s => [s.source_id, s]));
    for (const field of data.fields) {
      if (field.value == null) continue;
      if (!groups.has(field.source_id)) groups.set(field.source_id, []);
      groups.get(field.source_id).push(field);
    }
    status.textContent = groups.size ? `${types[data.instrument_type] || "標的資料"} · ${data.fields.length} 項有來源欄位 · 截至 ${data.session_date}`
      : "所選日期未取得可核對的官方檔案；不代表這檔沒有交易。";
    const panels = [];
    for (const [id, fields] of groups) {
      const section = el("section", null, "research-fact-group"), grid = el("dl", null, "research-info-grid");
      const source = sources.get(id) || fields[0];
      section.append(el("h3", source.source_title));
      for (const f of fields) {
        const cell = el("div"), v = number(f.value) ? fmt(f.value) : String(f.value);
        cell.append(el("dt", f.label), el("dd", `${v}${f.unit ? " "+f.unit : ""}`)); grid.append(cell);
      }
      const period = fields.find(f => f.period)?.period;
      const line = note(`${period ? "資料期間 "+period+" · " : ""}官方資料日 ${source.source_date || "未知"} · 取得 ${clock(source.observed_at)} · `);
      line.append(linkedSource(source.source_title || "官方資料集", source.source_catalog_url));
      section.append(grid, line); panels.push(section);
    }
    if (data.missing?.length) {
      const detail = el("details", null, "research-coverage"), list = el("ul");
      detail.append(el("summary", `缺值與不適用欄位（${data.missing.length}）`));R.bind(detail,"stock/missing-fields");
      for (const f of data.missing) list.append(el("li", `${f.label} · ${({not_applicable:"不適用此標的",not_reported:"官方未填報",ambiguous:"原表紀錄有衝突"})[f.reason] || "未取得可核對的值"}`));
      detail.append(list); panels.push(detail);
    }
    holder.replaceChildren(...panels);
  }

  function renderEconomy(data) {
    const freq = {daily:"日",monthly:"月",quarterly:"季",day:"日",month:"月",quarter:"季"};
    const p=selectedPeriod(), upper=p?.last||data.session_date;
    function periodStart(r){
      const m=/^(\d{4})-Q([1-4])$/i.exec(r.period||"");
      if(m)return m[1]+"-"+String(1+(Number(m[2])-1)*3).padStart(2,"0")+"-01";
      return /^\d{4}-\d{2}$/.test(r.period||"")?r.period+"-01":r.date;
    }
    const all = data.observations.map(s=>({...s,series:(s.series||[]).filter(r=>(!p?.start||r.date>=p.start)&&(!upper||periodStart(r)<=upper))}));
    const known = all.filter(row => row.status === "verified" && row.series?.length);
    $("native-status").textContent = `證據截至 ${data.session_date || "待核對"} · 所選期間 ${known.length}／${all.length} 條序列有原生觀測。各列為原單位。`;
    const wrap = el("div", null, "research-macro-grid");
    for (const s of all) {
      const detail = el("details", null, "research-macro-card"), summary = el("summary");
      const last = s.status === "verified" ? s.series.at(-1) : null;
      const head = el("span"), numberLine = el("span", null, "research-macro-value");
      head.append(el("small", `${s.topic} · ${freq[s.frequency] || s.frequency}資料`), el("strong", s.label));
      const value = last && number(last.value) ? `${fmt(last.value)} ${s.unit}` : "—";
      const age = last && iso(data.session_date) && iso(last.date)
        ? Math.round((Date.parse(data.session_date)-Date.parse(last.date))/86400000) : null;
      numberLine.append(el("strong", value), el("small", last ? `${last.period}${age>0 ? " · 距查詢日 "+age+" 天" : ""}` : "無可驗證觀察"));
      summary.append(head, numberLine); detail.append(summary);
      const area = el("div"); detail.append(area);
      R.bind(detail,"economy/"+(s.key||s.label));area.append(note("進入視窗後顯示歷史走勢。"));R.near(area,()=>{
        area.replaceChildren();
        if (last) area.append(timeChart({title:s.label,unit:s.unit,rows:s.series,source:s.source_label,license:s.source_url}));
        else area.append(note(s.status === "unavailable" ? "官方資料暫未通過驗證。" : "所選期間未觀察到可用資料。"), linkedSource(s.source_label, s.source_url));
      }); wrap.append(detail);
    }
    $("native-facts").replaceChildren(wrap);
  }

  const browser = $("feature-browser");
  const featureRequests = D.createLatestRequest();
  let catalogueScope = "", featureScope = null;
  function databaseDirectory() {
    const box=el("details",null,"research-coverage"), area=el("div"), form=el("form",null,"research-controls");
    const category=el("select"), input=el("input"), submit=el("button","查清冊");
    const categories=stock ? [["taiwan_equity","台股"],["taiwan_public","臺灣公開資料"],["all","全部市場"]]
      : [["macro","總體經濟"],["forex","外匯"],["taiwan_public","臺灣公開資料"],["taiwan_derivatives","臺灣期權"],["all","全部市場"]];
    for (const [key,label] of categories) {const o=el("option",label);o.value=key;category.append(o);}
    const catLabel=el("label","資料集分類"), termLabel=el("label","原始欄位／資料來源");
    input.type="search";input.maxLength=100;input.placeholder="例如 營收、CPI";submit.type="submit";
    catLabel.append(category);termLabel.append(input);form.append(catLabel,termLabel,submit);
    category.value="all";
    const slot=D.createLatestRequest();let revision="",loaded=false,loading=false,count=0,table,summary,progress,tail;
    let generation=0,filters=null,rearm=null;
    async function fetchPage(next=0,reset=false) {
      if (!box.open||(!reset&&loading))return;
      if(reset){revision="";count=0;loaded=false;rearm=null;filters={category:category.value,q:input.value.trim(),source:"all"};table=plainTable(["來源／資料集","原始欄位"],[]);
        summary=note("正在核對來源清冊…");progress=note("");tail=el("div");area.replaceChildren(summary,table,progress,tail);}
      const current=slot.begin(),limit=32,id=++generation;loading=true;box.dataset.directoryState="reading";
      const params=new URLSearchParams({...filters,limit,offset:next});
      if(revision)params.set("revision",revision);
      try{
        const response=await D.fetchJson("/data-monitor/api/features/page?"+params,{signal:current.signal,timeoutMs:20000});
        if(!current.isCurrent()||!box.isConnected)return;
        const data=global.StockAgentFeaturePage.validateFeaturePage(response,next,limit);
        if(next&&(data.reset_required||revision!==data.revision)){box.dataset.directoryState="source_changed";rearm=null;
          const b=el("button","從新版清冊重新讀");b.type="button";b.onclick=()=>fetchPage(0,true);
          tail.replaceChildren(note("清冊已換版；保留已讀資料，不與新版混接。"),b);return;}
        box.dataset.directoryState="ready";loaded=true;revision=data.revision;summary.textContent="全清冊 "+fmt(data.summary.datasets_total)+" 個資料集、"+fmt(data.summary.fields)+" 欄 · "+clock(data.generated_at_utc)+
          (data.summary.state==="partial"?" · 有來源尚待核對":"");
        for(const r of data.rows){const tr=table.tBodies[0].insertRow();tr.insertCell().textContent=r.source_title||r.dataset_id;tr.insertCell().textContent=r.field;}
        count+=data.rows.length;progress.textContent=count+"／"+fmt(data.matching_total)+" 欄";tail.replaceChildren();rearm=null;
        if(data.has_more&&data.rows.length){const b=el("button","繼續讀取原始欄位");b.type="button";const onward=()=>fetchPage(next+data.rows.length);
          b.addEventListener("click",onward);tail.append(b);rearm=()=>R.near(b,onward);rearm();}
      }catch{if(current.isCurrent()&&box.isConnected){
        box.dataset.directoryState="error";const b=el("button","重試來源清冊");b.type="button";b.onclick=()=>fetchPage(next,!next);tail.replaceChildren(note("此批清冊暫未能核對。"),b);rearm=null;
      }}finally{if(id===generation)loading=false;current.finish();}
    }
    form.addEventListener("submit",e=>{e.preventDefault();void fetchPage(0,true);});
    category.addEventListener("change",()=>void fetchPage(0,true));
    box.append(el("summary","跨資料表：查看全庫已登錄的來源與原始欄位"),note("這是現在的來源清冊；欄位存在，不等於此股票或所選日有數值，也不等於模型使用它。"),form,area);
    R.bind(box,"database/field-directory");area.append(note("進入視窗後讀取欄位清冊。"));R.near(area,()=>fetchPage(0,true));
    box.addEventListener("toggle",()=>{if(!box.open){++generation;loading=false;slot.abort();}
      else if(!loaded)R.near(area,()=>fetchPage(0,true));else if(rearm)rearm();});
    return box;
  }
  let featureLoads=new Set();
  function mountFeatures(data) {
    const owner=data.research_values_available===true&&D.isOwnerView(),day=data.session_date,symbol=data.symbol;
    const period=selectedPeriod();
    const sig=[owner,symbol||"market",day,period?.start,period?.last,period?.clock].join("|");if(sig===catalogueScope)return;
    catalogueScope=sig;featureRequests.abort();for(const c of featureLoads)c.abort();featureLoads=new Set();
    const historical=$("reading-feature-history");historical.replaceChildren();
    if(!owner||!day){const msg=owner?"交易日尚未核對。":"私有特徵只在本人入口提供。";browser.replaceChildren(note(msg));historical.append(note(msg));return;}
    const scope={scope:stock?"stock":"market",date:day,...(stock?{symbol}:{})};
    const head=note("逐類列出已登錄的欄位、數值與有效日。"),content=el("div"),picker=databaseDirectory();
    historical.append(note("依同一份特徵清冊排列，每個欄位的歷史在捲動時自動讀取。"));
    browser.replaceChildren(head,content);
    $("raw-field-directory").replaceChildren(picker,anchor("獨立資料監控","/data-monitor/#feature-list"));
    let started=false;
    async function catalogue(){
      if(started||catalogueScope!==sig)return;started=true;const call=featureRequests.begin();
      try{
        const result=await D.fetchJson("/tw-day-trade/api/research-features?"+new URLSearchParams(scope),{signal:call.signal,timeoutMs:25000});
        if(!call.isCurrent()||catalogueScope!==sig)return;
        if(result.contract!=="tw_research_panel_values_v1"||result.scope!==scope.scope||result.session_date!==day||
          (stock&&result.symbol!==symbol)||!Array.isArray(result.groups)||!Array.isArray(result.catalogue))throw Error();
        if(!result.groups.length){content.replaceChildren(note("所選範圍無可核對的特徵清冊。"));return;}
        const finder=el("input"),lbl=el("label","搜尋所有特徵"),count=note(""),groups=[],order=new Map();
        finder.type="search";finder.placeholder="欄位名稱、代碼、分類";lbl.append(finder);
        head.textContent="已登錄 "+result.catalogue.length+" 個欄位。此處是資料數值，不是模型分數貢獻。";
        content.replaceChildren(lbl,count);
        for(const f of result.catalogue){if(!order.has(f.group))order.set(f.group,[]);order.get(f.group).push(f);}
        function apply(){
          const q=finder.value.trim().toLowerCase();let n=0;
          for(const x of groups){
            const allGroup=x.name.toLowerCase().includes(q);let matched=0;
            for(const f of x.fields){const yes=allGroup||f.text.includes(q);if(yes)matched++;
              if(f.row)f.row.hidden=!yes;f.hist.hidden=!yes;}
            x.el.hidden=x.hist.hidden=matched===0;n+=matched;
          }
          count.textContent="符合 "+n+"／"+result.catalogue.length+" 個欄位。";
        }
        function bindData(host,q,paint,fallback){
          const slot=D.createLatestRequest();featureLoads.add(slot);
          async function load(){if(catalogueScope!==sig||!host.isConnected)return;const c=slot.begin();
            try{const v=await D.fetchJson("/tw-day-trade/api/research-features?"+new URLSearchParams({...scope,...q}),{signal:c.signal,timeoutMs:30000});
              if(!c.isCurrent()||catalogueScope!==sig||!host.isConnected)return;
              if(v.contract!=="tw_research_panel_values_v1"||v.scope!==scope.scope||v.session_date!==(q.date||day)||v.group!==q.group||
                (stock&&v.symbol!==symbol)||!Array.isArray(v.features))throw Error();paint(v);
            }catch{if(c.isCurrent()&&host.isConnected){const b=el("button","重試");b.type="button";b.onclick=load;host.replaceChildren(note(fallback),b);}}
            finally{c.finish();}
          }R.near(host,load);
        }
        for(const group of result.groups){
          const g=R.group("feature-values/"+group.id,group.title+" · "+group.count+" 欄"),h=R.group("feature-history/"+group.id,group.title+" · 各欄歷史");
          g.el.dataset.featureGroup=group.id;content.append(g.el);historical.append(h.el);
          const x={el:g.el,hist:h.el,name:group.title,fields:[]};groups.push(x);
          for(const f of order.get(group.id)||[]){
            const fg=R.group("feature-line/"+f.id,f.title||f.id);fg.el.dataset.feature=f.id;fg.body.append(note("進入視窗後讀取此欄位的全期觀測。"));
            h.body.append(fg.el);const row={id:f.id,hist:fg.el,text:(f.title+" "+f.id).toLowerCase(),row:null};x.fields.push(row);
            if(period?.start&&period.start>period.last){fg.body.append(note("所選期間晚於可用觀察日期。"));continue;}
            bindData(fg.body,{group:group.id,feature:f.id,history:"all",...(period?.last?{date:period.last}:{}),...(period?.start?{start:period.start}:{})},v=>{
              const s=v.series;fg.body.replaceChildren(s?.id===f.id?timeChart({...s,unit:s.unit==="ratio"?"%":s.unit,
                display:s.unit==="ratio"?x=>fmt(x*100):fmt}):note("沒有此欄位的可核對觀測。"));
            },"特徵歷史暫時無法核對。");
          }
          g.body.append(note("正在等候讀取分類…"));
          bindData(g.body,{group:group.id},v=>{
            const map=new Map(v.features.map(f=>[f.id,f])),table=plainTable(["特徵","最近值","有效日"],[]);
            for(const entry of x.fields){const f=map.get(entry.id),tr=table.tBodies[0].insertRow(),td=tr.insertCell(),b=el("button",f?.title||entry.id);
              b.type="button";b.addEventListener("click",()=>R.reveal(entry.hist));td.append(b);if(f?.title!==entry.id)td.append(el("small",entry.id));
              tr.insertCell().textContent=f?.value==null?"無觀測":f.unit==="ratio"?pct(f.value):fmt(f.value)+" "+(f.unit||"");
              tr.insertCell().textContent=f?.effective_date||"—";entry.row=tr;
            }
            g.body.replaceChildren(table);apply();
          },"這個分類目前無法核對。");
        }
        finder.addEventListener("input",apply);apply();
      }catch{if(call.isCurrent()){started=false;const b=el("button","重新核對特徵清冊");b.type="button";b.onclick=catalogue;content.replaceChildren(note("目前無法核對特徵清冊。"),b);}}
      finally{call.finish();}
    }
    R.near(content,catalogue);R.near(historical,catalogue);
  }

  const requestSlot = D.createLatestRequest();
  const officialSlot = D.createLatestRequest();
  const factsSlot = D.createLatestRequest();
  let factsScope = "", lastFacts = "";
  let selection = new URLSearchParams(global.location.search), lastScope = "", lastBody = "";
  function initialSymbol(){if(stock&&!selection.has("symbol")){
    selection.set("symbol","2330");const u=new URL(location.href);u.search=selection.toString();history.replaceState(null,"",u);
  }}initialSymbol();
  let officialScope = "", lastOfficial = "";
  function paintFilters() {
    $("research-date").value = selection.get("date") || "";
    if (stock) {
      $("stock-code").value = selection.get("symbol") || "";
      $("decision-phase").value = phases[selection.get("view")] && selection.get("view") !== "replay" ? selection.get("view") : "opening";
      $("decision-phase-meaning").textContent = phaseMeaning[$("decision-phase").value] || "";
    }
  }

  async function refreshFacts() {
    const p=selectedPeriod(), owner=D.isOwnerView();
    const symbol = stock ? selection.get("symbol") : null, day = !stock&&owner&&p?.asof?p.asof:selection.get("date");
    const q = new URLSearchParams(); if (stock) q.set("symbol", symbol); if (day) q.set("date",day);
    if(!stock&&owner)q.set("history","all");
    const scope = `${page}:${q}:${stock?"":JSON.stringify([p?.start,p?.last,p?.clock])}`, status = $("native-status");
    if (scope !== factsScope) {
      factsScope=scope; lastFacts=""; profileName=""; $("native-facts").replaceChildren();
      status.textContent=stock?"正在讀取官方檔案…":"正在讀取各期官方指標…";
    }
    const request = factsSlot.begin();
    try {
      const r = await D.fetchJson(`/tw-day-trade/api/${stock?"stock-profile":"market-observations"}?${q}`,
        {signal:request.signal,timeoutMs:18000});
      if (!request.isCurrent()) return;
      if (r?.contract !== (stock?"tw_official_security_profile_v1":"tw_official_macro_v1") || r.read_only!==true
        || (day && r.session_date!==day) || (stock ? r.symbol!==symbol || !Array.isArray(r.fields) || !Array.isArray(r.sources)
          : !Array.isArray(r.observations))) throw new Error("unmatched facts");
      const sig=JSON.stringify(r);
      if (sig!==lastFacts || status.dataset.failed==="true") {
        (stock?renderProfile:renderEconomy)(r); lastFacts=sig;
      }
      status.dataset.failed="false";
    } catch (err) {
      if (request.isCurrent()) {status.dataset.failed="true";status.textContent=lastFacts?"更新未成功；保留同範圍上次的官方資料。":"暫時讀不到所選的官方檔案。訊號與行情仍會獨立更新。";}
    } finally {request.finish();}
  }

  async function refreshStockHistory() {
    const p=selectedPeriod(), symbol = selection.get("symbol"), day = p?.last || selection.get("date");
    if(!symbol)return;
    if(p?.start&&p.start>day){$("stock-source-status").textContent="所選期間晚於可用觀察日期。";
      $("stock-summary").replaceChildren();$("stock-chart").replaceChildren();officialScope=lastOfficial="";officialSlot.abort();return;}
    const query = new URLSearchParams({symbol,history:"all"});
    if(p?.start)query.set("start",p.start);
    if (day) query.set("date", day);
    const scope = query.toString();
    if (scope !== officialScope) {
      officialScope = scope; lastOfficial = ""; officialName = "";
      $("stock-source-status").textContent = "正在讀取官方價量…";
      ["stock-summary", "stock-chart"].forEach(id => $(id).replaceChildren());
    }
    const request = officialSlot.begin();
    try {
      const data = await D.fetchJson(`/tw-day-trade/api/stock-official-history?${scope}`,
        {signal: request.signal, timeoutMs: 35000});
      if (!request.isCurrent()) return;
      if (data?.contract !== "tw_stock_official_history_v1" || data.read_only !== true || data.symbol !== symbol
          || (day && data.session_date !== day) || !Array.isArray(data.rows) || data.status === "source_changed") {
        throw new Error("unverified official history");
      }
      const body = JSON.stringify(data);
      if (body !== lastOfficial || $("stock-source-status").dataset.failed === "true") {
        lastOfficial = body;
        renderStockHistory(data);
      }
      $("stock-source-status").dataset.failed = "false";
    } catch (error) {
      if (!request.isCurrent()) return;
      $("stock-source-status").textContent = lastOfficial ? "官方價量暫無法更新；保留上次成功讀取。"
        : "暫時無法讀取官方價量；不影響上方的訊號。";
      $("stock-source-status").dataset.failed = "true";
    } finally {request.finish();}
  }
  const dailySlot=D.createLatestRequest();let dailyKey="",siteData=null;
  async function refreshMarketPrices(){
    const p=selectedPeriod();if(stock||!D.isOwnerView()||!p?.asof||!p.last)return;
    const host=$("market-trends"),q={kind:"market_prices",asof:p.asof,end:p.last,...(p.start?{start:p.start}:{})};
    const key=JSON.stringify(q);
    if(p.start&&p.start>p.last){dailySlot.abort();dailyKey="";host.replaceChildren(note("所選期間晚於可用觀察日期。"));return;}
    if(dailyKey===key)return;dailyKey=key;host.replaceChildren(note("正在核對所選期間的指數與匯率…"));
    const c=dailySlot.begin();
    try{
      const dto=await D.fetchJson("/tw-day-trade/api/research-library?"+new URLSearchParams(q),{signal:c.signal,timeoutMs:35000});
      if(!c.isCurrent())return;
      if(dto.kind!==q.kind||dto.contract!=="tw_research_library_v1"||dto.asof!==q.asof||dto.end!==q.end||
         (dto.start||"")!==(p.start||"")||!Array.isArray(dto.series))throw Error("scope");
      host.replaceChildren(...dto.series.map(s=>s.rows?.length?timeChart(s):note(s.title+"："+
        (s.status==="unavailable"?"暫無法核對來源。":"所選期間沒有可核對的觀測。"))));
    }catch{if(c.isCurrent()){dailyKey="";host.replaceChildren(note("暫時無法核對指數與匯率。其他主題不受影響。"));}}
    finally{c.finish();}
  }
  function onPeriod(){
    if(stock)void refreshStockHistory();else {void refreshMarketPrices();void refreshFacts();}
    if(siteData)mountFeatures(siteData);
  }

  async function refresh() {
    if(stock&&phaseScope){const [s,d,p]=phaseScope.split("|");
      if(s!==selection.get("symbol")||(selection.has("date")&&d!==selection.get("date"))||p!==(selection.get("view")||"opening")){
        for(const stop of phaseStops)stop();phaseStops=[];phaseRefresh=[];phaseScope="";$("decision-stages")?.replaceChildren();}}
    global.StockAgentResearchLibrary?.context({page, day: selection.get("date") || $("research-date").value || null,
      symbol: selection.get("symbol"), phase: selection.get("view") || "opening", timeChart, plainTable, select,selection,setTopic,onPeriod});
    if (stock && !code(selection.get("symbol"))) {
      requestSlot.abort(); featureRequests.abort(); officialSlot.abort(); factsSlot.abort();
      lastScope = ""; lastBody = ""; catalogueScope = ""; officialScope = ""; lastOfficial = "";
      officialName = decisionName = profileName = factsScope = lastFacts = "";
      $("native-status").textContent = "選股後顯示官方檔案。";
      ["decision-models", "mode-coverage","native-facts","stock-summary", "stock-chart", "feature-browser"].forEach(id => $(id).replaceChildren());
      $("research-title").textContent = "個股研究";
      $("research-caption").textContent = "可用股票代號查詢，也可從當沖訊號直接進入。";
      $("decision-status").textContent = "請輸入有效股票代號，如 2330 或 0050。";
      $("stock-source-status").textContent = "選股後可查看近期收盤與成交量。";
      return;
    }
    const request = requestSlot.begin();
    // The workspace topic is a presentation choice, never a signal input.
    const dataQuery=new URLSearchParams(selection);dataQuery.delete("topic");
    const scope = dataQuery.toString();
    if (lastScope !== scope) {
      lastBody = ""; lastScope = scope; catalogueScope = "";
      featureRequests.abort(); browser.replaceChildren();$("reading-feature-history")?.replaceChildren();$("raw-field-directory")?.replaceChildren();
      if (stock) {
        decisionName = "";
        $("decision-status").textContent = "正在核對這檔股票與訊號版本…";
        $("decision-models").replaceChildren(); $("mode-coverage").replaceChildren();
      } else {
        ["market-trends", "market-consensus", "consensus-list"].forEach(id => $(id).replaceChildren());
        $("consensus-controls").hidden = true;
      }
      $("research-caption").textContent = "讀取中…";
    }
    void refreshFacts();
    if (stock) {
      void refreshStockHistory();
      if (!lastBody) paintStockTitle(selection.get("symbol"));
    }
    try {
      const data = await D.fetchJson(`/tw-day-trade/api/${stock ? "stock-research" : "market-research"}${scope ? `?${scope}` : ""}`,
        {signal: request.signal, timeoutMs: 12000});
      if (!request.isCurrent()) return;
      if (data?.contract !== (stock ? "tw_stock_research_v1" : "tw_market_research_v1") || data.read_only !== true
          || (selection.has("date") && data.session_date !== selection.get("date"))
          || (stock && (data.symbol !== selection.get("symbol") || data.view !== (selection.get("view") || "opening")
              || !Array.isArray(data.models)))
          || (!stock && (!Array.isArray(data.series) || (data.consensus && !Array.isArray(data.consensus.symbols))))) {
        throw new Error("unverified research response");
      }
      // Exclude only the envelope observation clock; link and dataset changes
      // still repaint, but a successful heartbeat does not reset chart pickers.
      const {observed_at, ...view} = data;
      siteData=data;
      global.StockAgentResearchLibrary?.context({page,day:data.session_date,symbol:data.symbol,
        phase:data.view||"opening",modes:data.mode_coverage,timeChart,plainTable,select,selection,setTopic,onPeriod});
      if(stock&&selectedPeriod()?.clock==="then")void refreshStockHistory();
      if(!stock){void refreshMarketPrices();if(selectedPeriod()?.clock==="then")void refreshFacts();}
      if(stock)stages(data);
      const body = JSON.stringify(view);
      if (body !== lastBody) {
        lastBody = body;
        if (stock) renderStock(data); else renderMarket(data);
        mountFeatures(data);
        if (!selection.has("date") && !$("research-date").matches(":focus")) $("research-date").value = data.session_date || "";
      } else if ($("research-caption").dataset.failed === "true") {
        $("research-caption").textContent = `${data.session_date || "交易日待核對"} · 已恢復更新`;
      }
      $("research-caption").dataset.failed = "false";
    } catch (error) {
      if (!request.isCurrent()) return;
      $("research-caption").textContent = lastBody ? "更新暫不可用；保留上次成功的同範圍資料。" : "暫時無法核對這個範圍，請重試。";
      $("research-caption").dataset.failed = "true";
    } finally {request.finish();}
  }

  function select(params) {
    selection = params;
    const query = selection.toString();
    global.history.pushState(null, "", `${global.location.pathname}${query ? `?${query}` : ""}`);
    paintFilters(); void refresh();
  }
  function setTopic(key){
    selection.set("topic",key);const u=new URL(global.location.href);u.search=selection.toString();
    global.history.replaceState(null,"",u);
  }
  $("research-query").addEventListener("submit", event => {
    event.preventDefault();
    const query = new URLSearchParams();
    if (stock) {
      query.set("symbol", $("stock-code").value.trim().toUpperCase());
      if ($("decision-phase").value !== "opening") query.set("view", $("decision-phase").value);
    }
    if ($("research-date").value) query.set("date", $("research-date").value);
    select(query);
  });
  $("decision-phase")?.addEventListener("change", event => {
    const query = new URLSearchParams(selection);
    query.set("view", event.target.value); query.delete("signal"); query.delete("mode"); select(query);
  });
  $("consensus-controls")?.addEventListener("submit", event => event.preventDefault());
  $("stock-examples")?.addEventListener("click", e => {
    const a=e.target.closest("a"); if(!a || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
    e.preventDefault();const target=new URL(a.href),params=new URLSearchParams(selection),symbol=target.searchParams.get("symbol");
    if(!code(symbol))return;
    params.set("symbol",symbol);params.delete("signal");params.delete("mode");
    if(target.searchParams.has("topic"))params.set("topic",target.searchParams.get("topic"));else params.delete("topic");
    select(params);
    if(target.hash==="#source-library")R.reveal($("source-library")?.firstElementChild);
  });
  ["consensus-filter", "consensus-search"].forEach(id => $(id)?.addEventListener("input", () => {listed = 40; renderConsensusList();}));
  global.addEventListener("popstate", () => {selection = new URLSearchParams(global.location.search);initialSymbol();paintFilters();void refresh();});
  paintFilters();
  D.scheduleRefresh(refresh, {intervalMs: 60_000, refreshOnVisible: "overdue"});
})(window);
