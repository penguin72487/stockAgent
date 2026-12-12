"use strict";

(() => {
  const dashboard = window.StockAgentDashboard;
  const get = suffix => dashboard.byId(`final-folds-${suffix}`);
  const markets = {futures: "台灣期貨與選擇權", stocks: "台股與 ETF", crypto: "加密資產", us: "美股與 ETF", other: "其他／未分類", benchmark: "大台基準"};
  const categories = {"tw-day-trade": "台股當沖", "tw-overnight": "台股隔夜", "tw-cash": "台股／ETF（未細分）",
    "tw-futures": "台灣期貨（綜合／未細分）", "tw-single-stock-futures": "個股期貨", "tw-index-futures": "指數期貨",
    "tw-futures-options": "期貨與選擇權混合", "tw-options": "選擇權", "us-equity": "美股與 ETF", crypto: "加密資產",
    other: "其他／未分類", benchmark: markets.benchmark};
  const futures = new Set(["tw-futures", "tw-single-stock-futures", "tw-index-futures"]);
  const filters = [["all", "全部商品"], ["stocks-all", "台股與 ETF（全部）"],
    ...Object.entries(categories).flatMap(([key, label]) => {
      if (key === "benchmark") return [];
      return key === "tw-futures" ? [["futures-all", "期貨（全部）"], [key, label]] : [[key, label]];
    })];
  const metrics = {
    return: {label: "累積報酬", percent: true, tail: 3}, mdd: {label: "最大回撤 MDD", percent: true},
    sharpe: {label: "Sharpe", tail: 10}, sortino: {label: "Sortino", tail: 30},
    cagr: {label: "年化報酬 CAGR", percent: true, tail: 3}, calmar: {label: "Calmar", tail: 100},
  };
  const percent = new Intl.NumberFormat("zh-TW", {style: "percent", minimumFractionDigits: 2, maximumFractionDigits: 2});
  const ratio = new Intl.NumberFormat("zh-TW", {minimumFractionDigits: 3, maximumFractionDigits: 3});
  const ticks = new Intl.NumberFormat("zh-TW", {maximumFractionDigits: 1});
  const compact = new Intl.NumberFormat("zh-TW", {notation: "compact", maximumFractionDigits: 1});
  const clock = new Intl.DateTimeFormat("zh-TW", {timeZone: "Asia/Taipei", month: "2-digit", day: "2-digit",
    hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"});
  const windowSelect = get("window");
  const categorySelect = get("category");
  const xSelect = get("x");
  const ySelect = get("y");
  const experiment = get("run");
  const svg = get("chart");
  let snapshot = null;
  let etag = null;
  let visible = [];
  let positions = [];
  let ring = null;

  const bounds = row => row.start && row.end ? `${row.start}|${row.end}` : "unknown";
  const dateLabel = date => date.replace("T", " ").replace(/\.0+$/, "");
  const period = row => row.start && row.end ? `${dateLabel(row.start)} 至 ${dateLabel(row.end)}` : "測試日期未留存";
  const time = stamp => Number.isFinite(Date.parse(stamp)) ? clock.format(new Date(stamp)) : "—";
  const fmt = (key, value) => (metrics[key].percent ? percent : ratio).format(value);
  const currentMetrics = () => [...new Set([ySelect.value, xSelect.value])];
  const matches = (row, category) => category === "all" || row.category === category
    || (category === "stocks-all" && row.market === "stocks") || (category === "futures-all" && futures.has(row.category));
  const pointMetrics = row => currentMetrics().map(key => `${metrics[key].label} ${fmt(key, row[key])}`).join("　");

  for (const select of [xSelect, ySelect]) {
    for (const [key, metric] of Object.entries(metrics)) select.add(new Option(metric.label, key));
  }
  xSelect.value = "mdd";
  ySelect.value = "return";

  function status(label, tone, message = "") {
    dashboard.setText(get("status"), label);
    get("status").dataset.tone = tone;
    dashboard.setText(get("notice"), message);
    get("notice").hidden = !message;
  }

  function axesStep(span, count) {
    const target = span / count;
    const base = 10 ** Math.floor(Math.log10(target));
    return [1, 2, 2.5, 5, 10].find(part => base * part >= target) * base;
  }

  function scale(values, key, count) {
    const {tail, percent: isPercent} = metrics[key];
    const min = Math.min(0, ...values);
    const max = Math.max(isPercent ? .01 : .1, ...values);
    const lowCut = tail && min < -2 * tail ? -tail : null;
    const highCut = tail && max > 2 * tail ? tail : null;
    const step = axesStep((highCut ?? max) - (lowCut ?? min), count);
    const low = lowCut ?? Math.floor(min / step + 1e-12) * step;
    const high = highCut ?? Math.ceil(max / step - 1e-12) * step;
    const left = lowCut === null ? 0 : .23;
    const right = highCut === null ? 1 : .77;
    const leftLog = lowCut === null ? 0 : Math.ceil(Math.log10(min / lowCut));
    const rightLog = highCut === null ? 0 : Math.ceil(Math.log10(max / highCut));
    const position = n => {
      if (lowCut !== null && n < lowCut) return left * (1 - Math.log10(n / lowCut) / leftLog);
      if (highCut !== null && n > highCut) return right + (1 - right) * Math.log10(n / highCut) / rightLog;
      return left + (right - left) * (n - low) / (high - low);
    };
    const positions = new Set([low, high]);
    for (let i = Math.ceil(low / step + 1e-12); i <= Math.floor(high / step - 1e-12); i += 1) positions.add(i * step);
    for (const [cut, extent] of [[lowCut, leftLog], [highCut, rightLog]]) {
      const stride = Math.ceil(extent / 2);
      for (let k = extent; k > 0; k -= stride) positions.add(cut * 10 ** k);
    }
    return {position, ticks: [...positions].sort((a, b) => a - b), compressed: Boolean(lowCut || highCut),
      line: value => value === 0 ? " axis-zero" : value === lowCut || value === highCut ? " axis-break" : ""};
  }

  function labelTick(key, value) {
    const unit = metrics[key].percent ? "%" : "";
    const number = unit ? value * 100 : value;
    return (Math.abs(number) >= 10000 ? compact : ticks).format(number) + unit;
  }

  function mark(parent, tag, attrs, content) {
    const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
    if (content !== undefined) node.textContent = content;
    parent.append(node);
    return node;
  }

  function updateSelection() {
    const selected = positions.find(point => point.row.key === experiment.value);
    if (!selected || !ring) return;
    const {row, x, y} = selected;
    ring.setAttribute("cx", x);
    ring.setAttribute("cy", y);
    dashboard.setText(get("name"), row.name);
    dashboard.setText(get("period"), `第 ${row.fold} 折 · ${categories[row.category]} · ${period(row)}`);
    dashboard.setText(get("identity"), [row.study, row.dataset && `資料版本 ${row.dataset}`, !row.planned && "依留存的最後完成折",
      row.metric_source === "report" && "原報表指標"].filter(Boolean).join(" · "));
    dashboard.setText(get("metrics"), pointMetrics(row));
    get("open").href = `experiment/?${new URLSearchParams({run: row.id, fold: row.fold})}`;
  }

  function draw() {
    const width = svg.clientWidth;
    const height = svg.clientHeight;
    if (!width || !height || !visible.length) return;
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    const fragment = document.createDocumentFragment();
    const left = width < 450 ? 60 : 73;
    const right = width - 13;
    const top = 28;
    const bottom = height - 43;
    const xKey = xSelect.value;
    const yKey = ySelect.value;
    const horizontal = scale(visible.map(row => row[xKey]), xKey, width < 380 ? 3 : 6);
    const vertical = scale(visible.map(row => row[yKey]), yKey, 5);
    const px = value => left + (right - left) * horizontal.position(value);
    const py = value => bottom - (bottom - top) * vertical.position(value);
    let lastLabelEdge = -Infinity;
    for (const value of horizontal.ticks) {
      const x = px(value);
      mark(fragment, "line", {x1: x, x2: x, y1: top, y2: bottom, class: `axis-grid${horizontal.line(value)}`});
      const label = labelTick(xKey, value);
      const labelWidth = label.length * 8;
      const anchor = x - left < 5 ? "start" : right - x < 5 ? "end" : "middle";
      const labelStart = x - (anchor === "start" ? 0 : anchor === "end" ? labelWidth : labelWidth / 2);
      if (labelStart >= lastLabelEdge + 5) {
        mark(fragment, "text", {x, y: bottom + 17, "text-anchor": anchor}, label);
        lastLabelEdge = labelStart + labelWidth;
      }
    }
    let lastLabelY = Infinity;
    for (const value of vertical.ticks) {
      const y = py(value);
      mark(fragment, "line", {x1: left, x2: right, y1: y, y2: y, class: `axis-grid${vertical.line(value)}`});
      if (lastLabelY - y >= 15) {
        mark(fragment, "text", {x: left - 6, y: y + 4, "text-anchor": "end"}, labelTick(yKey, value));
        lastLabelY = y;
      }
    }
    mark(fragment, "text", {x: left, y: 15, class: "axis-label"}, metrics[yKey].label);
    mark(fragment, "text", {x: right, y: height - 7, class: "axis-label", "text-anchor": "end"}, metrics[xKey].label);
    svg.setAttribute("aria-label", `橫軸${metrics[xKey].label}，縱軸${metrics[yKey].label}。每點為一組實驗的末折回測。`);
    positions = visible.map(row => ({row, x: px(row[xKey]), y: py(row[yKey])}));
    for (const {row, x, y} of positions) {
      const attributes = {"data-market": row.market, "data-category": row.category, "data-key": row.key};
      const point = row.market === "benchmark"
        ? mark(fragment, "path", {...attributes, d: `M${x} ${y - 6}L${x + 6} ${y}L${x} ${y + 6}L${x - 6} ${y}Z`, class: "training-result-benchmark"})
        : mark(fragment, "circle", {...attributes, cx: x, cy: y, r: 3.25, fill: "var(--point-color)", class: "training-result-point"});
      mark(point, "title", {}, `${row.name} · 第 ${row.fold} 折 · ${categories[row.category]} · ${period(row)} · ${pointMetrics(row)}`);
    }
    ring = mark(fragment, "circle", {class: "training-result-selected", r: 8});
    svg.replaceChildren(fragment);
    const compressed = [horizontal.compressed && "橫軸", vertical.compressed && "縱軸"].filter(Boolean);
    dashboard.setText(get("scale"), compressed.length ? `${compressed.join("與")}以對數刻度呈現虛線外的極端值。` : "");
    get("scale").hidden = !compressed.length;
    updateSelection();
  }

  function renderSelection(active = experiment.value) {
    const sameWindow = row => windowSelect.value === "all" || bounds(row) === windowSelect.value;
    const candidates = snapshot.points.filter(row => sameWindow(row) && matches(row, categorySelect.value));
    const hasMetrics = row => Number.isFinite(row[xSelect.value]) && Number.isFinite(row[ySelect.value]);
    const strategies = candidates.filter(hasMetrics);
    const futuresWindows = new Set(strategies.filter(row => row.market === "futures").map(bounds));
    const comparisons = snapshot.benchmarks.filter(row => futuresWindows.has(bounds(row)) && hasMetrics(row));
    visible = [...strategies, ...comparisons];
    const controls = document.createDocumentFragment();
    const legend = document.createDocumentFragment();
    for (const [market, label] of Object.entries(markets)) {
      const group = visible.filter(row => row.market === market);
      if (!group.length) continue;
      const options = document.createElement("optgroup");
      options.label = label;
      for (const row of group) options.append(new Option(`${row.name} · 第 ${row.fold} 折${row.study === row.name || market === "benchmark" ? "" : ` · ${row.study}`}`, row.key));
      controls.append(options);
      const item = document.createElement("li");
      item.dataset.market = market;
      item.textContent = label;
      legend.append(item);
    }
    experiment.replaceChildren(controls);
    get("legend").replaceChildren(legend);
    const selected = visible.find(row => row.key === active) || visible.find(row => row.name === "08:45 完整期間對照") || visible[0];
    const omitted = candidates.length - strategies.length;
    const count = dashboard.formatNumber(strategies.length);
    const total = dashboard.formatNumber(snapshot.points.length);
    get("content").hidden = false;
    get("result").hidden = !selected;
    get("empty").hidden = Boolean(selected);
    experiment.disabled = !selected;
    dashboard.setText(get("count"), `${count} 組末折回測${strategies.length === snapshot.points.length ? "" : `／共 ${total} 組`}`
      + (omitted ? ` · ${dashboard.formatNumber(omitted)} 組缺所選指標` : ""));
    dashboard.setText(get("empty"), candidates.length ? "此篩選範圍的回測缺少所選的指標組合。" : "此商品與測試期間尚無已完成的末折回測。");
    if (!selected) {
      positions = [];
      return;
    }
    experiment.value = selected.key;
    draw();
  }

  function setRows(data) {
    const interval = windowSelect.value;
    const selectedCategory = categorySelect.value || "all";
    const active = experiment.value;
    snapshot = data;
    const periods = new Map();
    for (const row of data.points) {
      const key = bounds(row);
      if (!periods.has(key)) periods.set(key, {label: period(row), count: 0});
      periods.get(key).count += 1;
    }
    windowSelect.replaceChildren(new Option("全部期間", "all"));
    for (const [key, group] of [...periods].sort((a, b) => b[1].count - a[1].count || b[0].localeCompare(a[0]))) {
      windowSelect.add(new Option(`${group.label}（${dashboard.formatNumber(group.count)} 組）`, key));
    }
    categorySelect.replaceChildren();
    for (const [key, label] of filters) {
      const count = data.points.filter(row => matches(row, key)).length;
      if (count || key === selectedCategory || key === "all") {
        categorySelect.add(new Option(`${label}（${dashboard.formatNumber(count)} 組）`, key));
      }
    }
    windowSelect.value = periods.has(interval) ? interval : "all";
    categorySelect.value = selectedCategory;
    renderSelection(active);
  }

  function valid(result) {
    if (result.contract !== "stockagent_training_final_folds_v1" || !/^[0-9a-f]{64}$/.test(result.revision)
        || !Array.isArray(result.points) || !Array.isArray(result.benchmarks) || !result.coverage) return false;
    const keys = new Set();
    for (const row of [...result.points, ...result.benchmarks]) {
      if (!row || typeof row.key !== "string" || !row.key || keys.has(row.key) || !Object.hasOwn(markets, row.market)
          || !Object.hasOwn(categories, row.category)
          || !/^(?:[eh]-[0-9a-f]{32}|control-0(?:845|900)|(?:recovery-)?0(?:845|900)-[a-z0-9_]{1,64})$/.test(row.id)
          || typeof row.name !== "string" || !Number.isInteger(row.fold) || !Number.isFinite(row.return) || !Number.isFinite(row.mdd)
          || row.mdd < 0 || row.mdd > 1.00000001
          || Object.keys(metrics).some(key => row[key] !== null && !Number.isFinite(row[key]))) return false;
      keys.add(row.key);
    }
    return true;
  }

  function markChecked() {
    const stamp = new Date().toISOString();
    const checked = get("checked");
    checked.dateTime = stamp;
    dashboard.setText(checked, time(stamp));
    const {history_at, monitor_at, monitor_state, coverage} = snapshot;
    const info = [];
    if (coverage.incomplete) info.push(`${coverage.incomplete} 組末折待完成`);
    if (coverage.missing_metrics) info.push(`${coverage.missing_metrics} 組缺回測指標`);
    if (coverage.unreadable_records + coverage.unreadable_archives) info.push(`${coverage.unreadable_records + coverage.unreadable_archives} 個紀錄或封存來源讀取受限`);
    dashboard.setText(get("sources"), [`期貨明細 ${time(monitor_at)}`, `歷史目錄 ${time(history_at)}`, ...info].join(" · "));
    const delayed = !monitor_at || monitor_state !== "ok" || Date.now() - Date.parse(monitor_at) > 180000;
    status(delayed ? "部分來源等候回報" : "自動更新", delayed ? "waiting" : "good");
  }

  async function refresh() {
    try {
      const headers = etag ? {"If-None-Match": etag} : {};
      const response = await dashboard.fetchWithTimeout("api/final-folds", {timeoutMs: 7000, cache: "no-store", headers});
      if (response.status !== 304) {
        const next = await dashboard.readJsonResponse(response, {expectedRoot: "object"});
        if (!valid(next) || (snapshot?.history_at && !next.history_at) || (snapshot?.monitor_at && !next.monitor_at)) {
          throw new TypeError("incomplete training result feed");
        }
        if (snapshot?.revision !== next.revision) setRows(next);
        else snapshot = next;
        etag = response.headers.get("ETag");
      }
      markChecked();
    } catch {
      status("更新中斷", "bad", snapshot ? "顯示上次讀到的回測。" : "正在等候回測資料，網頁將自動重試。");
    }
  }

  for (const control of [xSelect, ySelect, categorySelect, windowSelect]) {
    control.addEventListener("change", () => renderSelection());
  }
  experiment.addEventListener("change", updateSelection);
  svg.addEventListener("click", event => {
    const bounds = svg.getBoundingClientRect();
    let nearest;
    let distance = 14 ** 2;
    for (const point of positions) {
      const squared = (point.x + bounds.left - event.clientX) ** 2 + (point.y + bounds.top - event.clientY) ** 2;
      if (squared < distance) { distance = squared; nearest = point; }
    }
    if (!nearest) return;
    const overlaps = positions.filter(point => point.x === nearest.x && point.y === nearest.y);
    const active = overlaps.findIndex(point => point.row.key === experiment.value);
    experiment.value = overlaps[(active + 1) % overlaps.length].row.key;
    updateSelection();
  });
  new ResizeObserver(draw).observe(svg);
  const poller = dashboard.scheduleRefresh(refresh, {intervalMs: 15000, refreshOnVisible: "overdue"});
  dashboard.byId("refresh-now").addEventListener("click", poller.run);
})();
