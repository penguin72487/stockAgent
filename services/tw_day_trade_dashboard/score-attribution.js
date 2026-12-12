"use strict";

(function installScoreAttribution(global) {
  const D = global.StockAgentDashboard;
  if (!D) return;
  const doc = global.document;
  const el = (tag, text, cls) => {
    const node = doc.createElement(tag);
    if (text != null) node.textContent = text;
    if (cls) node.className = cls;
    return node;
  };
  const note = text => el("p", text, "research-note");
  const fmt = v => D.formatNumber(v, {maximumFractionDigits: 2});
  const signed = v => v !== 0 && Math.abs(v) < .01 ? `${v < 0 ? "−" : "+"}<0.01`
    : `${v > 0 ? "+" : ""}${fmt(v)}`;
  const number = v => Number.isFinite(v);
  const groupNames = {"Opening gap":"開盤跳空","Price / Return":"價格與報酬","Price / Volume":"價量",
    Volume:"成交量", Technical:"技術面", Fundamental:"基本面", Other:"其他", Macro:"總體"};
  const title = key => groupNames[key] || key.replaceAll("_", " ");
  const messages = {
    no_target:"這版已發布，但沒有選入這檔；沒有目標不等於模型分數或貢獻為零。",
    publication_unverified:"找不到這個指定版本的發布證據；不以更新的版本替代。",
    missing_original:"缺原版輸入證據：找不到這一版可驗證的原始輸入。盤後或其他版本不能補作這一版的 SHAP。",
    waiting_baseline:"已重現原版分數；尚缺相同模型與欄位、且於當時已知的較早基準。",
    waiting_original_files:"等待原版模型、輸入來源或相容執行環境驗證。",
    score_code_mismatch:"原版評分程式與背景工作者版本不符；須用相符版本重跑，未發布歸因。",
    original_changed:"原版來源已變更，未發布歸因。",
    score_mismatch:"無法重現原版的完整分數，未發布歸因。",
    unsupported_score_head:"此版未提供可核對的模型分數。",
    calculation_failed:"背景歸因計算未完成；原訊號不受影響。",
    pending:"原版證據已保存；待背景歸因。",
    awaiting_capture_commit:"訊號已發布；尚未確認原版輸入寫入。開盤保護期間會延後落盤。",
    capture_not_admitted:"訊號已發布，但原版輸入未進入保存佇列。本版暫無法做 SHAP。",
    capture_capacity_deferred:"訊號已發布；原版保存因實體儲存空間或容量驗證未通過而未完成。",
    restricted:"逐股歸因僅限授權入口；未獲准公開的特徵不顯示。",
    source_changed:"讀不到與此版一致的歸因收據。",
  };
  const evidenceMessage = data => {
    if (data.status === "pending" && data.original_score_verified === true)
      return "原版全體合資格標的分數已重現；完整歸因仍待背景運算。";
    if (data.status === "waiting_baseline" && data.original_score_verified !== true) return messages.pending;
    return messages[data.status] || messages.source_changed;
  };
  const archived = new Map();
  const controls = new Map();
  const boundedSet = (map, key, value) => {
    map.delete(key); map.set(key, value);
    if (map.size > 16) map.delete(map.keys().next().value);
  };

  function scale(values) {
    let lo = 0, hi = 0;
    for (const v of values) {lo = Math.min(lo, v); hi = Math.max(hi, v);}
    const distance = hi - lo || 1;
    return v => 1 + 98 * ((v - lo) / distance);
  }
  function plotRow(label, from, to, value, x, annotation = "") {
    const row = el("div", null, "at-row");
    const l = el("span", label);
    const svg = D.svgElement("svg", {viewBox: "0 0 100 16", preserveAspectRatio: "none", "aria-hidden": "true"});
    svg.append(D.svgElement("line", {x1:x(0), x2:x(0), y1:0, y2:16, class:"at-zero"}));
    const side = to > from ? "at-positive" : to < from ? "at-negative" : "at-neutral";
    svg.append(D.svgElement("rect", {x:Math.min(x(from),x(to)), y:3, width:Math.abs(x(to)-x(from)), height:10, class:side}));
    const v = el("strong", value);
    if (annotation) v.title = annotation;
    row.append(l, svg, v);
    return row;
  }

  function waterfall(data, name, groups, residual = 0) {
    const figure = el("figure", null, "at-figure");
    const sorted = groups.map((value, index) => ({value, name:title(data.groups[index])}))
      .sort((a,b) => Math.abs(b.value) - Math.abs(a.value));
    let running = data.reference_score;
    const items = [{name:"基準分數", start:0, end:running, label:fmt(running), note:data.reference_day}];
    for (const item of sorted) {
      items.push({name:item.name, start:running, end:running+item.value, label:signed(item.value)});
      running += item.value;
    }
    // The computed numerical integration error is shown and is never insured
    // by smearing it over features. SHAP has no invented adjustment.
    if (name === "積分梯度" && residual !== 0) {
      items.push({name:"數值積分餘差", start:running, end:running+residual,
        label:Math.abs(residual) < .01 ? (residual < 0 ? "−<0.01" : "+<0.01") : signed(residual)});
    }
    items.push({name:"原版分數", start:0, end:data.score, label:fmt(data.score)});
    const x = scale(items.flatMap(row => [row.start, row.end]));
    figure.append(el("figcaption", `${name}・基準到原版分數`),
      ...items.map(row => plotRow(row.name, row.start, row.end, row.label, x, row.note)));
    return figure;
  }

  function replacement(data) {
    const figure = el("figure", null, "at-figure");
    const value = data.methods.replacement;
    const axis = scale(value.effects);
    const order = data.groups.map((g, i) => [g, value.effects[i], value.scores[i]])
      .sort((a,b) => Math.abs(b[1]) - Math.abs(a[1]));
    figure.append(el("figcaption", "分組替換重算・原分數減替換後分數"),
      note("每次只替換一組；差值不是可相加的貢獻。"));
    for (const [g,e,b] of order) figure.append(plotRow(title(g), 0, e, signed(e), axis, `替換後分數 ${fmt(b)}`));
    return figure;
  }

  function selectControl(label, options, selected, handler) {
    const layout = el("label");
    const select = el("select");
    for (const [val, text] of options) {
      const option = el("option", text);
      option.value = val; select.append(option);
    }
    select.value = selected;
    select.addEventListener("change", () => handler(select.value));
    layout.append(el("span", label), select);
    return layout;
  }

  // Rank the full ordered input axis for this target score, not portfolio
  // weights or group effects. Fix the denominator before any UI filter.
  function featureRanking(names, effects) {
    if (!Array.isArray(names) || names.length !== effects?.length || !effects.every(number))
      throw new TypeError("unequal or invalid attribution axes");
    const max = effects.reduce((m,v) => Math.max(m, Math.abs(v)), 0);
    const total = max && effects.reduce((sum,v) => sum + Math.abs(v) / max, 0);
    return names.map((feature,i) => ({feature,i,effect:effects[i],
      share:total ? Math.abs(effects[i]) / max / total : null}))
      .sort((a,b) => Math.abs(b.effect) - Math.abs(a.effect) || a.i - b.i)
      .map((item,i) => ({...item, rank:i+1}));
  }
  function heatmap(data, ig, state) {
    const area = el("div", null, "at-heat");
    const filters = el("div", null, "research-controls");
    const rows = el("div");
    const values = el("p", "", "research-note");
    values.setAttribute("aria-live", "polite");
    const items = featureRanking(data.features, ig.feature_effects);
    const labelFor = name => Object.hasOwn(data.feature_labels || {},name) && typeof data.feature_labels[name] === "string"
      ? data.feature_labels[name] : name;
    const search = el("input");
    search.type = "search"; search.maxLength = 160; search.value = state.search || ""; search.placeholder = "特徵名或欄位代碼";
    const searchLabel = el("label", "查找特徵"); searchLabel.append(search);
    search.addEventListener("input", () => {state.search = search.value; state.page = 0; draw();});
    const lookback = data.window_dates.length;
    let maximum = 0;
    for (const row of ig.signed_time_matrix) for (const v of row) maximum = Math.max(maximum, Math.abs(v));
    const pages=el("div",null,"at-page"),page=note("");pages.append(page);
    const selectedDate = el("input");
    selectedDate.type = "range"; selectedDate.min = 0; selectedDate.max = lookback-1;
    selectedDate.value = state.day ?? lookback-1;
    const range = el("label"); range.append(el("span", "檢視回看日"), selectedDate);
    selectedDate.addEventListener("input", () => {
      state.day = Number(selectedDate.value);showValue();
    });

    filters.append(selectControl("特徵分類", [["all","全部"], ...data.groups.map((g,i) => [String(i),title(g)])],
      state.group || "all", group => {state.group = group; state.page = 0; draw();}),
      selectControl("影響方向", [["all","所有方向"],["up","推高分數"],["down","拉低分數"],["zero","實測為零"]],
      state.sign || "all", sign => {state.sign = sign; state.page = 0; draw();}), searchLabel, range);
    function showValue() {
      const day = Number(selectedDate.value);
      const index = state.feature;
      const value = ig.signed_time_matrix[day]?.[index];
      const line = `${data.window_dates[day] || ""} · ${data.features[index] || "請選特徵"} ${number(value) ? signed(value) + " 分" : ""}`;
      values.textContent = line;
      selectedDate.setAttribute("aria-valuetext", line);
    }
    function draw() {
      const term = (state.search || "").trim().toLowerCase();
      const all = items.filter(item => (!state.group || state.group === "all" || String(data.feature_group[item.i]) === state.group)
        && (!state.sign || state.sign === "all" || (state.sign === "up" ? item.effect > 0 : state.sign === "down" ? item.effect < 0 : item.effect === 0))
        && (!term || item.feature.toLowerCase().includes(term) || labelFor(item.feature).toLowerCase().includes(term)
          || title(data.groups[data.feature_group[item.i]]).toLowerCase().includes(term)));
      if (!all.some(item => item.i === state.feature)) state.feature = all[0]?.i;
      page.textContent = all.length ? `符合 ${all.length}／全部 ${items.length} 項 · 向下連續閱讀`
        : `沒有符合篩選的特徵（完整軸 ${items.length} 項）`;
      const list=el("div");rows.replaceChildren(list);
      const renderRows=part=>list.append(...part.map(item => {
        const row = el("div", null, "at-row at-rank-row");
        row.dataset.rank = String(item.rank);
        const label = el("button", null, "at-feature");
        const name=labelFor(item.feature);
        label.append(el("span", `#${item.rank}`, "at-order"), doc.createTextNode(name),
          el("small", (name===item.feature ? "" : item.feature+" · ")+title(data.groups[data.feature_group[item.i]])));
        label.type = "button";
        label.setAttribute("aria-pressed", String(state.feature === item.i));
        function selectItem(){list.querySelector('[aria-pressed="true"]')?.setAttribute("aria-pressed","false");state.feature=item.i;label.setAttribute("aria-pressed","true");showValue();}
        label.addEventListener("click",selectItem);
        const svg = D.svgElement("svg", {viewBox:`0 0 ${lookback*10} 16`, preserveAspectRatio:"none",
          role:"img", "aria-label":`${item.feature}的日期歸因，點選特徵可逐日查值`});
        const bands=new Map();
        for (let d=0;d<lookback;d++) {
          const v = ig.signed_time_matrix[d][item.i];
          const bin = maximum === 0 || v === 0 ? 0 : Math.max(1,Math.ceil(4*Math.abs(v)/maximum));
          const cls = !bin ? "at-neutral" : `at-${v > 0 ? "positive" : "negative"} at-strength-${bin}`;
          if(!bands.has(cls))bands.set(cls,[]);bands.get(cls).push("M"+(d*10)+" 1h9v14h-9Z");
        }
        for(const [cls,segments] of bands)svg.append(D.svgElement("path",{d:segments.join(""),class:cls}));
        svg.addEventListener("pointerdown",e=>{const b=svg.getBoundingClientRect();if(!b.width)return;
          state.day=Math.max(0,Math.min(lookback-1,Math.floor((e.clientX-b.left)*lookback/b.width)));
          selectedDate.value=state.day;selectItem();});
        const net = el("strong", signed(item.effect));
        const share = item.share == null ? "—" : item.share > 0 && item.share*100 < .01 ? "<0.01%" : `${fmt(item.share*100)}%`;
        net.append(el("small", share, "at-share"));
        row.append(label, svg, net);
        return row;
      }));
      if(global.StockAgentResearchReading)global.StockAgentResearchReading.chunks(list,all,renderRows,24);else renderRows(all);
      showValue();
    }
    area.append(el("h4", `逐股完整特徵排名 · ${items.length} 項`),
      note("按本版各特徵的絕對貢獻排列；正負號是對模型分數的方向，不是報酬。占比＝該項絕對貢獻 ÷ 全部特徵絕對貢獻總和。篩選不改名次或分母。"),
      note(`熱圖：${data.window_dates[0]} → ${data.window_dates.at(-1)} · 橫向每格為一個輸入日期，逐日值可用下方日期控制查看。`),
      filters,values,pages,rows);
    draw();
    return area;
  }

  function render(detail, data, state) {
    const pane = el("div");
    const ig = data.methods.integrated_gradients;
    const grid = data.rank_precision;
    const checked = ig.status === "verified";
    const nativePath=data.methods.native_path?.status==="verified"?data.methods.native_path:null;
    function leaders(names,effects,grouped=false) {
      const list=featureRanking(names,effects),box=el("div",null,"rw-stats rw-leaders");
      for(const [sign,text] of [[1,"推高最多"],[-1,"拉低最多"]]){
        const v=list.find(x=>sign*x.effect>0),cell=el("div",null,"research-stat");
        cell.append(el("small",text+(grouped?"的特徵群":"的特徵"),"research-note"));
        if(v){const name=grouped?title(v.feature):Object.hasOwn(data.feature_labels||{},v.feature)?data.feature_labels[v.feature]:v.feature;
          cell.append(el("strong",name),el("span",signed(v.effect)+" 分 · 絕對貢獻排名 #"+v.rank));}
        else cell.append(el("strong","沒有此方向貢獻"));box.append(cell);
      }
      return box;
    }
    detail.replaceChildren(
      note(`已用原版輸入重現分數 ${fmt(data.score)} · 歷史基準 ${data.reference_day}：${fmt(data.reference_score)} 分`),
      pane);
    function draw(method,pane) {
      if (method === "replace") {pane.replaceChildren(replacement(data)); return;}
      if (method === "shap") {
        const shap = data.methods.group_shap;
        pane.replaceChildren(leaders(data.groups,shap.effects,true),note(`${shap.exact ? "全排列" : "固定種子抽樣"}・${shap.paths} 條路徑・${shap.coalitions} 個重算情境。以共同歷史基準分組，並非市場因果。`),
          waterfall(data, "分組 SHAP", shap.effects));
        return;
      }
      if (!checked) {pane.replaceChildren(note(ig.status === "residual_exceeds_tolerance"
        ? "積分梯度的餘差超過允許值，未發布 IG 排名；分組重算仍可查閱。"
        : grid?.node_cap_reached ? "已達本次積分節點上限，但逐格差異仍超過門檻；未發布 IG 排名。"
        : grid?.state === "grid_disagreement" ? "兩個積分網格的逐格貢獻差異過大，正等待更細網格；未發布 IG 排名。"
        : ig.status === "pending" ? "逐股積分梯度仍待背景計算或第二個網格確認；分組重算與 SHAP 已可查閱。"
          : "這版無法通過輸入梯度驗證；分組重算仍可查閱。")); return;}
      const grouped = Array(data.groups.length).fill(0);
      ig.feature_effects.forEach((v,i) => {grouped[data.feature_group[i]] += v;});
      pane.replaceChildren(leaders(data.features,ig.feature_effects),waterfall(data,"積分梯度",grouped,ig.residual),
        note(`原分數已核對；${ig.nodes} 個節點的數值積分通過加總檢查。加總一致不保證每一項貢獻或排名已收斂。`),
        note(grid?.state === "grid_agreement"
          ? `${grid.previous_nodes}／${grid.nodes} 節點在所有日期與特徵的有符號貢獻通過交叉比對；仍是數值估計。`
          : "這是舊版數值估計，尚無兩個網格的逐格驗收證據。"),
        note(`本股 ${signed(ig.scope_effects.stock)} · 市場共用 ${signed(ig.scope_effects.shared)} · 其他標的 ${signed(ig.scope_effects.peers)} 分`));
    }
    const names=[["ig","積分梯度 · 分組貢獻"],["replace","分組替換重算"],["shap","分組 SHAP"]];
    if(checked)names.push(["rank",grid?.state === "grid_agreement" ? "完整特徵排名與逐日熱圖（跨網格已核對）"
      : "完整特徵排名與逐日熱圖（舊版數值估計）"]);
    else if(nativePath)names.push(["native","原模型雙向逐項替換 · 完整特徵排名與逐日熱圖"]);
    for(const [method,name] of names){const g=el("details",null,"rs-group"),target=el("div",null,"rs-body");
      g.dataset.method=method;g.append(el("summary",name),target);pane.append(g);
      if(global.StockAgentResearchReading)global.StockAgentResearchReading.bind(g,"study/"+data.view+"/"+data.market+"/"+method);else g.open=true;
      const fn=()=>method==="native"?target.replaceChildren(
        note("以原模型按特徵、逐日替換歷史輸入，取正反兩種順序的平均。各格可加回分數差；互動效果受順序影響，不是積分梯度、完整 SHAP 或市場因果。"),
        leaders(data.features,nativePath.feature_effects),heatmap(data,nativePath,state)):
        method==="rank"?target.replaceChildren(note("依這次數值積分的絕對貢獻排名；不是已證明收斂的真值。"),heatmap(data,ig,state)):draw(method,target);
      // The received report is immutable. Ordinary waterfall groups are small;
      // only the full matrix needs viewport-driven row rendering.
      fn();}
  }

  function attach(card, page, model) {
    const status = model.score_attribution?.status;
    if (!status) return;
    if (!["ready","partial","group_ready"].includes(status)) {
      const info=el("details",null,"at-study-status");
      const rebuilt=model.score_attribution.reconstruction;
      if (rebuilt?.kind==="tw_opening_input_reconstruction_v1") {
        const format=new Intl.DateTimeFormat("zh-TW",{timeZone:"Asia/Taipei",dateStyle:"short",timeStyle:"medium"});
        const clock=raw=>{const d=new Date(raw);return Number.isNaN(d.getTime())?"—":format.format(d);};
        let comparison="已補建，待背景重跑模型並比對原分數。";
        if (rebuilt.score_verification==="matched_published_scores")
          comparison="補建輸入重跑後，全部可交易標的的分數與發布值一致；這仍不是當時保存的原始輸入。";
        if (rebuilt.score_verification==="differs_from_published_scores")
          comparison="已重跑補建輸入，但分數與發布值有差異；不當成原版歸因。";
        if (rebuilt.score_verification==="no_eligible_scores")
          comparison="原發布沒有符合資格的標的；這版不適用分數或歸因驗收。";
        info.append(el("summary","歷史輸入已補建（非當時保存）"),
          note(`補建：${clock(rebuilt.reconstructed_at)}｜原訊號發布：${clock(rebuilt.published_at)}｜特徵截點：${rebuilt.feature_cutoff}`),
          note(comparison));
        if (rebuilt.unresolved_reference_count>0) info.append(
          note(`${rebuilt.unresolved_reference_count} 個可交易標的未能核對前收盤參照，使用模型的中性編碼，不當成觀測價格。`));
      } else {
        info.append(el("summary","為什麼還沒有 SHAP 或完整排名？"),note(evidenceMessage(model.score_attribution)));
      }
      info.append(note("原版輸入、模型分數和比較基線核對後，才展示原版逐項歸因。補建與原版分開，未知貢獻不畫成零。"));
      if(global.StockAgentResearchReading)global.StockAgentResearchReading.bind(info,"evidence/"+page.view+"/"+model.market);else info.open=true;
      card.append(info);
      return;
    }
    const key = `${page.session_date}/${page.symbol}/${model.market}/${model.key}/${page.view}`;
    const state = controls.get(key) || {};
    boundedSet(controls,key,state);
    const box = el("details", null, "at-study");
    const body = el("div", null, "at-study-body");
    box.append(el("summary", status === "ready" ? "哪些特徵推高或拉低分數？"
      : status === "group_ready" ? "查看分組歸因（積分梯度計算中）" : "查看分組歸因（積分梯度未通過）"), body);
    let requested = false;
    async function request() {
      if (requested || !box.open || !box.isConnected) return;
      if (archived.has(key)) {render(body,archived.get(key),state); return;}
      requested = true;
      body.replaceChildren(note("讀取這版已驗證的歸因…"));
      try {
        const query = new URLSearchParams({symbol:page.symbol,date:page.session_date,
          view:page.view,mode:model.market,signal:model.key});
        const result = await D.fetchJson(`/tw-day-trade/api/stock-score-attribution?${query}`, {timeoutMs:18000});
        if(!box.isConnected)return;
        if (result.contract !== "tw_score_attribution_v1" || result.read_only !== true
            || result.key !== model.key || result.symbol !== page.symbol || result.market !== model.market
            || result.session_date !== page.session_date || result.view !== page.view) throw new Error("revision mismatch");
        if (!["ready","partial","group_ready"].includes(result.status)) {
          body.replaceChildren(note(evidenceMessage(result))); return;
        }
        if (!result.methods?.integrated_gradients || !result.methods.group_shap
            || !result.methods.replacement || !Array.isArray(result.groups)) throw new Error("missing attribution methods");
        // A shared group view can later acquire a verified heatmap.
        if (result.status === "ready" && page.view !== "close") boundedSet(archived,key,result);
        if(result.method_states?.native_path==="verified")box.firstElementChild.textContent="查看完整特徵排名與分組歸因（原模型逐項替換）";
        render(body,result,state);
      } catch (error) {
        const retry=el("button","重試歸因");retry.type="button";retry.addEventListener("click",request);
        body.replaceChildren(note("這版歸因暫時無法核對。"),retry);
      } finally {requested = false;}
    }
    card.append(box);
    if(global.StockAgentResearchReading){global.StockAgentResearchReading.bind(box,"study/"+page.view+"/"+model.market);
      body.append(note("此版的歸因將在進入視窗時顯示。"));global.StockAgentResearchReading.near(body,request);}
    else{box.open=true;box.addEventListener("toggle",()=>{if(box.open&&!body.childElementCount)void request();});queueMicrotask(request);}
  }
  global.StockAgentScoreAttribution = {attach, featureRanking};
})(window);
