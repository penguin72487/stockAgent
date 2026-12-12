"use strict";

(() => {
  const dashboard = window.StockAgentDashboard;
  const {byId, escapeHtml, setText, setTrustedHtml} = dashboard;
  const params = new URLSearchParams(location.search);
  let run = params.get("run");
  const forwardCase = params.get("case");
  const liveJob = !run && params.get("node") && params.get("job") ? {node: params.get("node"), job: params.get("job")} : null;
  const foldSelect = byId("fold-select");
  const scopeSelect = byId("scope-select");
  const navScale = byId("nav-scale");
  const foldMetric = byId("fold-metric");
  const notice = byId("detail-notice");
  const stages = {pending: "待執行", running: "執行中", complete: "已完成", failed: "失敗",
    incomplete: "未完成", paused: "暫停", starting: "準備中", shared_output: "進度待確認"};
  const feeds = {
    archived: ["歷史紀錄", "neutral", ""],
    fresh: ["已同步", "good", ""],
    stale: ["快照已逾時", "waiting", "目前顯示最後一次成功擷取的實驗資料。"],
    unreachable: ["遠端更新中斷", "waiting", "目前顯示最後一次成功擷取的實驗資料。"],
    waiting: ["等待首次擷取", "waiting", "實驗資料準備中。"],
    unavailable: ["尚無可用快照", "bad", "目前尚未取得實驗資料。"],
  };
  const metrics = [
    ["cumulative_return", "總報酬"], ["cagr", "年化報酬"], ["sharpe", "Sharpe"],
    ["sortino", "Sortino"], ["calmar", "Calmar"], ["max_drawdown", "最大回撤"],
  ];
  const artifacts = {
    model: "模型權重", best_checkpoint: "最佳驗證 Checkpoint", resume_checkpoint: "續跑 Checkpoint",
    curve: "逐回合 Loss 紀錄", curve_plot: "原始 Loss 圖", continuous_report: "連續轉倉回測圖",
    report: "原始回測圖", annual_report: "原始年度報表", metrics: "原始回測指標", backtest: "回測資料檔",
  };
  const localTime = new Intl.DateTimeFormat("zh-TW", {timeZone: "Asia/Taipei", month: "2-digit",
    day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"});
  const percent = new Intl.NumberFormat("zh-TW", {style: "percent", minimumFractionDigits: 2, maximumFractionDigits: 2});
  const signedPercent = new Intl.NumberFormat("zh-TW", {style: "percent", minimumFractionDigits: 2,
    maximumFractionDigits: 2, signDisplay: "exceptZero"});
  const money = new Intl.NumberFormat("zh-TW", {style: "currency", currency: "TWD", maximumFractionDigits: 2,
    minimumFractionDigits: 0});
  const dateAxis = new Intl.DateTimeFormat("zh-TW", {timeZone: "UTC", month: "2-digit", day: "2-digit"});
  const monthAxis = new Intl.DateTimeFormat("zh-TW", {timeZone: "UTC", year: "numeric", month: "2-digit"});
  const charts = new Map();
  let requestedFold = params.get("fold");
  let snapshot = null;
  let lastRefresh = 0;
  let request;
  let dayScope = null;
  let activeDay = null;
  let pinnedDay = false;
  let dayRequest;
  let dayTimer;
  const dayCache = new Map();

  const format = (key, value) => !Number.isFinite(value) ? "—"
    : ["cumulative_return", "cagr", "max_drawdown"].includes(key) ? percent.format(value) : value.toFixed(3);
  const lossNumber = (value) => Number.isFinite(value) ? value.toPrecision(5) : "—";
  const stateName = (state) => Object.hasOwn(stages, state) ? stages[state] : "尚無回報";
  const period = (win) => win ? `${win.start} ～ ${win.end}` : "—";
  const selectionQuery = (fold) => {
    const query = new URLSearchParams(run ? {run} : liveJob);
    if (fold !== null) query.set("fold", fold);
    return query;
  };
  const foldHref = (fold) => `?${selectionQuery(fold)}`;
  const chartTimes = (dates) => dates.map((date) => Date.parse(date.length === 10 ? date : `${date}Z`) / 1000);
  const colours = ["#48d7ff", "#f7ba61", "#b39bff", "#f589b7"];

  function showMessage(message) {
    notice.hidden = !message;
    setText(notice, message);
  }

  function setFeed([text, tone, message], observed) {
    const badge = byId("detail-feed");
    badge.dataset.tone = tone;
    setText(badge, text);
    const time = byId("detail-observed");
    const stamp = new Date(observed || "invalid");
    time.dateTime = observed || "";
    setText(time, Number.isFinite(stamp.getTime()) ? localTime.format(stamp) : "—");
    showMessage(message);
  }

  function replaceTable(id, caption, headings, body) {
    const target = byId(id);
    const html = `<div class="table-wrap" tabindex="0" role="region" aria-label="${caption}">
      <table><thead><tr>${headings.map((text) => `<th scope="col">${text}</th>`).join("")}</tr></thead>
      <tbody>${body}</tbody></table></div>`;
    if (setTrustedHtml(target, html)) dashboard.enhanceResponsiveTables(target);
  }

  function calendarTicks(chart, _axis, low, high) {
    const day=86400;
    const slots=Math.max(2,Math.floor((chart.width-66)/90));
    if (high-low<=180*day) {
      const step=([1,2,3,5,7,14,21,28,56,90].find(n=>n*slots*day>=high-low) || 90)*day;
      const ticks=[];
      for (let t=Math.ceil(low/step)*step;t<=high;t+=step) ticks.push(t);
      return ticks;
    }
    const first=new Date(low*1000), end=new Date(high*1000);
    const month=d=>d.getUTCFullYear()*12+d.getUTCMonth();
    const stride=[1,2,3,4,6,12,24,36,60,120].find(n=>n*slots>=month(end)-month(first)) || 120;
    const ticks=[];
    for (let m=Math.ceil(month(first)/stride)*stride;m<=month(end);m+=stride) {
      const t=Date.UTC(Math.floor(m/12),m%12,1)/1000;
      if (t>=low) ticks.push(t);
    }
    return ticks;
  }

  function plot(id, key, data, labels, {date = false, foldLabels = null, percentAxis = false, inspect = null,
    showTestPoints = false, seriesColours = colours} = {}) {
    const target = byId(id);
    const previous = charts.get(id);
    const ready = data?.[0]?.length && data.slice(1).some((series) => series.some(Number.isFinite));
    if (ready && previous?.key === key) return;
    previous?.observer.disconnect();
    previous?.chart.destroy();
    charts.delete(id);
    target.hidden = !ready;
    if (!ready) return;
    const height = () => target.clientWidth < 520 ? 225 : 265;
    const axis = {stroke: "#9cb5c9", grid: {stroke: "#213b50"}, ticks: {stroke: "#304a61"}};
    const chart = new window.uPlot({
      width: target.clientWidth, height: height(),
      hooks: inspect ? {setCursor: [(u) => {
        if (Number.isInteger(u.cursor.idx)) inspect(u.cursor.idx, "hover");
      }]} : {},
      scales: {x: {time: date, range: (u, low, high) => low === high
        ? [low - (date ? 86400 : 0.5), high + (date ? 86400 : 0.5)] : [low, high]}},
      axes: [{...axis, ...(date ? {splits:calendarTicks} : {}),label: date ? undefined : foldLabels ? "折數" : "回合", gap: 6,
        values: (u, ticks) => ticks.map((x) => date
          ? ((u.scales.x.max - u.scales.x.min > 180 * 86400 ? monthAxis : dateAxis).format(x * 1000))
          : Number.isInteger(x) ? (foldLabels ? `F${foldLabels[x - 1] ?? ""}` : String(x)) : "")},
      {...axis, size: 66, values: (_u, ticks) => ticks.map((value) => percentAxis ? percent.format(value) : value.toPrecision(3))}],
      series: [{label: date ? "日期" : foldLabels ? "折數" : "回合", value: (_u, value) => value == null ? "—"
        : date ? new Date(value * 1000).toISOString().slice(0, 10) : foldLabels ? foldLabels[value - 1] : value},
      ...labels.map((label, index) => ({
        label, stroke: seriesColours[index], width: 1.7, spanGaps: false,
        value: (_u, value) => percentAxis ? format("max_drawdown", value) : lossNumber(value),
        points: {show: Boolean(foldLabels) || data[0].length <= 1 || index === 2 && showTestPoints},
      }))],
    }, data, target);
    if (inspect) {
      chart.over.tabIndex = 0;
      chart.over.setAttribute("aria-label", "回測日曲線，使用左右方向鍵切換日期");
      chart.over.addEventListener("click", (event) => {
        inspect(chart.posToIdx(event.clientX - chart.over.getBoundingClientRect().left), "pin");
      });
      chart.over.addEventListener("keydown", (event) => {
        if (["ArrowLeft", "ArrowRight", "Home", "End", "Escape"].includes(event.key)) {
          event.preventDefault();
          inspect(event.key, "key");
        }
      });
    }
    const observer = new ResizeObserver(() => {
      const width = target.clientWidth;
      if (width && width !== chart.width) chart.setSize({width, height: height()});
    });
    observer.observe(target);
    charts.set(id, {key, chart, observer});
  }

  function plotLoss(view, row) {
    const splits = [[row.train_years, "訓練"], [row.val_years, "驗證"]]
      .filter(([years]) => years?.length).map(([years, name]) => `${name} ${years.join("、")}`);
    byId("fold-splits").hidden = !splits.length;
    setText("fold-splits", splits.join(" · "), "");
    let data = null;
    if (view.loss) {
      const [epochs, training, validation, test = []] = view.loss;
      data = [[], [], [], []];
      epochs.forEach((epoch, i) => {
        if (i && epoch > epochs[i - 1] + 1) {
          data[0].push(epochs[i - 1] + 1);
          data[1].push(null);
          data[2].push(null);
          data[3].push(null);
        }
        data[0].push(epoch);
        data[1].push(training[i] ?? null);
        data[2].push(validation[i] ?? null);
        data[3].push(test[i] ?? null);
      });
    }
    const test = view.loss?.[3] || [];
    const sampled = (view.test_curve_scopes || []).find((entry) => entry.scope === "sampled_first_fold_first_test_year");
    const firstYear = (view.test_curve_scopes || []).some((entry) => entry.scope === "first_calendar_year_of_fold_test");
    const lastTest = test.findLastIndex(Number.isFinite);
    plot("loss-chart", view.revision, data, ["訓練 Loss", "驗證 Loss", "測試 Loss"],
      {showTestPoints: lastTest >= 0 && data[3].some((value) => value === null)});
    const sampling = sampled ? `測試曲線使用第 ${sampled.fold ?? row.fold} 折測試首年取樣。`
      : firstYear ? "測試曲線使用本折測試首年。" : "";
    const testSummary = lastTest >= 0
      ? `。最近一次記錄的測試 Loss ${lossNumber(test[lastTest])}（第 ${view.loss[0][lastTest]} 回合）。${sampling}`
      : "。來源未記錄逐回合測試 Loss。";
    setText("loss-caption", view.loss
      ? `第 ${row.fold} 折${row.state === "complete" ? "共" : "已記錄"} ${row.loss_rows} 回合。末回合訓練 ${lossNumber(view.loss[1].at(-1))}，驗證 ${lossNumber(view.loss[2].at(-1))}${testSummary}`
      : row.state === "complete" ? "這折未保留逐回合 Loss 數據。" : "等候這折寫入第一筆 Loss。");
  }

  function resetDay(scope) {
    dayScope = scope;
    activeDay = null;
    pinnedDay = false;
    clearTimeout(dayTimer);
    dayRequest?.abort();
    byId("backtest-day").hidden = true;
    byId("backtest-day-unpin").hidden = true;
  }

  function dayStatus(message) {
    const status = byId("backtest-day-status");
    status.hidden = !message;
    setText(status, message, "");
  }

  function portfolioMarkup(title, side) {
    const kind = side.position_kind;
    const holdings = side.positions;
    if (!Array.isArray(holdings)) return `<section><h4>${escapeHtml(title)}</h4>
      <p class="muted">沒有留存可對應當天的持倉。</p></section>`;
    const info = {
      futures: ["開盤及結算部位", ["合約", "開盤口數", "結算後口數"]],
      tx: ["日末部位", ["到期合約", "口數"]],
      pre_close: ["收盤前部位", ["標的", "權重", "股數"]],
      saved: ["回測留存部位", ["標的", "權重", "股數"]],
    }[kind];
    if (!info) return "";
    const [label, headings] = info;
    const displayQuantity = (value) => Number.isFinite(value) ? dashboard.formatNumber(value) : "—";
    function instrument(symbol, metadata) {
      const name = kind === "futures" ? metadata?.contract_name : kind === "tx" ? side.contract_name : "";
      const code = kind === "tx" && /^\d/.test(symbol) ? `TX ${symbol}` : symbol;
      const underlying = kind === "futures" && metadata?.underlying_symbol
        ? `<small>標的 ${escapeHtml([metadata.underlying_symbol, metadata.underlying_name].filter(Boolean).join(" "))}</small>` : "";
      return `${escapeHtml(code)}${name ? ` <span>${escapeHtml(name)}</span>` : ""}${underlying}`;
    }
    return `<section><h4>${escapeHtml(title)} · ${label}（${dashboard.formatNumber(holdings.length)}）</h4>
      ${holdings.length ? `<div class="table-wrap" tabindex="0" role="region" aria-label="${escapeHtml(title)}部位">
        <table><thead><tr>${headings.map((h) => `<th scope="col">${h}</th>`).join("")}</tr></thead>
        <tbody>${holdings.map(([symbol, value, closing, metadata]) => `<tr><td class="backtest-instrument">${instrument(symbol, metadata)}</td>
          <td>${kind === "saved" || kind === "pre_close" ? signedPercent.format(value) : displayQuantity(value)}</td>
          ${headings.length === 3 ? `<td>${displayQuantity(closing)}</td>` : ""}</tr>`).join("")}</tbody></table>
      </div>` : '<p class="muted">此持倉快照無部位。</p>'}</section>`;
  }

  function renderDay(data, benchmark, benchmarkOnly) {
    const fields = [
      ["simple_return", "單日報酬率", "percent"], ["pnl", "單日損益", "money"],
      ["equity", "日末帳戶權益", "money"], ["cost", "交易與結算成本", "money"],
      ["deposit", "外部補款", "money"], ["margin", "結算保證金／基準預留", "money"],
      ["free_collateral", "開盤可用擔保額", "money"], ["gross_exposure", "開盤名目曝險", "percent"],
      ["turnover", "換手率", "percent"], ["nav", "日末淨值（起始 1）", "ratio"],
      ["nav_change", "單日淨值變動", "ratio"],
    ];
    const {strategy, benchmark: reference} = data;
    const sides = benchmarkOnly ? [[benchmark, reference]] : [["策略", strategy], [benchmark, reference]];
    function value(side, key, kind) {
      const num = side[key];
      if (!Number.isFinite(num)) return "—";
      const text = kind === "money" && side.currency === "TWD" ? money.format(num)
        : kind === "percent" ? signedPercent.format(num) : num.toFixed(6);
      const sign = ["simple_return", "pnl", "nav_change"].includes(key) ? (num > 0 ? "positive" : num < 0 ? "negative" : "") : "";
      return `<span data-sign="${sign}">${escapeHtml(text)}</span>`;
    }
    const included = fields.filter(([key]) => sides.some(([, side]) => Number.isFinite(side[key])));
    if (included.length) replaceTable("backtest-day-metrics", benchmarkOnly ? "單日基準" : "單日策略與基準",
      ["指標", ...sides.map(([title]) => escapeHtml(title))],
      included.map(([key, label, kind]) => `<tr><td>${label}</td>${sides.map(([, side]) =>
        `<td>${value(side, key, kind)}</td>`).join("")}</tr>`).join(""));
    const target = byId("backtest-day-portfolios");
    const portfolios = sides.map(([title, side]) => portfolioMarkup(side === strategy ? "策略投資組合" : title, side)).join("");
    if (setTrustedHtml(target, portfolios)) {
      dashboard.enhanceResponsiveTables(target);
    }
    const messages = [];
    if (data.account_only) messages.push("帳務日");
    if (benchmarkOnly) messages.push("這折的策略單日帳務未留存");
    else if (strategy.default) messages.push("當日觸發回測帳務違約");
    if (!included.length) messages.push("此日期的完整日資料未留在目前的圖表投影。");
    dayStatus(messages.join(" · "));
  }

  function showDay(day, benchmark, view, pin, reference = null) {
    if (!day || (pinnedDay && !pin)) return;
    if (pin) {
      pinnedDay = true;
      byId("backtest-day-unpin").hidden = false;
    }
    if (activeDay === day) return;
    activeDay = day;
    const panel = byId("backtest-day");
    panel.hidden = false;
    const stamp = byId("backtest-day-date");
    stamp.dateTime = day;
    setText(stamp, day);
    clearTimeout(dayTimer);
    dayRequest?.abort();
    const scope = dayScope;
    const key = `${scope}:${day}`;
    if (dayCache.has(key)) {
      renderDay(dayCache.get(key), benchmark, Boolean(reference));
      return;
    }
    setTrustedHtml("backtest-day-metrics", "");
    setTrustedHtml("backtest-day-portfolios", "");
    dayStatus("讀取單日資料中。");
    const next = new AbortController();
    dayRequest = next;
    dayTimer = setTimeout(async () => {
      try {
        const source = reference?.run || view.backtest_run || run;
        const revision = reference?.revision || view.revision;
        const query = new URLSearchParams({run: source, fold: view.selected_fold, date: day, revision});
        const data = await dashboard.fetchJson(`../api/experiment?${query}`, {timeoutMs: 7000, signal: next.signal});
        if (next.signal.aborted || scope !== dayScope || activeDay !== day) return;
        if (data.contract !== "stockagent_training_backtest_day_v1" || data.run !== source || data.date !== day
            || data.fold !== view.selected_fold || data.revision !== revision) throw new TypeError("different backtest day");
        if (dayCache.size >= 48) dayCache.delete(dayCache.keys().next().value);
        dayCache.set(key, data);
        renderDay(data, benchmark, Boolean(reference));
      } catch {
        if (!next.signal.aborted) {
          dayStatus("目前無法讀取這天的回測明細。");
          if (activeDay === day) activeDay = null;
        }
      }
    }, pin ? 0 : 90);
  }

  const unpinDay = () => {
    pinnedDay = false;
    byId("backtest-day-unpin").hidden = true;
  };

  function reportedStrategy(row, scope) {
    const window = row.test_window;
    const sameYear = window?.start && window?.end && window.start.slice(0, 4) === window.end.slice(0, 4);
    return scope === "full" || sameYear ? row.reported_strategy : null;
  }

  function renderComparison(view, row, scope) {
    const recovery = view.curve_recovery;
    byId("curve-recovery").hidden = !recovery;
    if (recovery) {
      const link = byId("curve-recovery-link");
      link.href = `?${new URLSearchParams({run: recovery.run, fold: 14})}`;
      const labels = {queued: "等待 GPU", running: "訓練中", complete: "核對日帳務中", failed: "執行失敗"};
      setText(link, recovery.chart_ready ? "第 14 折重跑回測" : `查看第 14 折重跑進度（${labels[recovery.state] || "待確認"}）`);
    }
    const paired = view.nav && row.scopes?.[scope];
    const reference = paired ? null : view.benchmark_fallback;
    const result = paired || reference?.scopes?.[scope];
    const original = reportedStrategy(row, scope);
    const table = byId("comparison-result");
    const caption = byId("nav-caption");
    const shown = Boolean(result || original);
    const currentWindow = result || (original && row.test_window);
    const units = result?.end?.includes("T") ? "個記錄時點" : "個帳務日";
    setText("compare-period", currentWindow
      ? `${period(currentWindow)}${result ? ` · ${dashboard.formatNumber(result.rows)} ${units}` : ""}` : "", "");
    const benchmark = view.benchmark || "原報表基準";
    setText("benchmark-note", view.continuous_tx ? "大台一口無限轉倉，補滿原始保證金，補款不計交易獲利。" : `基準沿用留存序列（${benchmark}）。`);
    const log = navScale.value === "log";
    const source = (reference || view)[log ? "log_nav" : "nav"];
    caption.hidden = !result || !source;
    const plotRows = view.plot_rows?.[scope] ?? result?.rows;
    const series = result && source ? source.map((column) => column.slice(0, plotRows)) : null;
    const dates = series?.[0] || [];
    const selection = `${view.revision}:${reference?.revision || ""}:${view.selected_fold}:${scope}`;
    if (selection !== dayScope) resetDay(selection);
    const canInspect = dates.length > 0;
    byId("nav-inspect-help").hidden = !canInspect;
    const inspect = canInspect ? (index, event) => {
      if (event === "key") {
        if (index === "Escape") { unpinDay(); return; }
        const current = dates.findIndex((point) => point.startsWith(activeDay || "~"));
        if (index === "Home" || current < 0) index = 0;
        else if (index === "End") index = dates.length - 1;
        else {
          const step = index === "ArrowLeft" ? -1 : 1;
          index = current + step;
          while (dates[index]?.startsWith(activeDay)) index += step;
        }
      }
      showDay(dates[index]?.slice(0, 10), benchmark, view, event !== "hover", reference);
    } : null;
    if (series) series[0] = chartTimes(series[0]);
    plot("nav-chart", `${selection}:${navScale.value}`, series, reference ? [benchmark] : ["策略", benchmark],
      {date: true, inspect, seriesColours: reference ? [colours[1]] : colours});
    if (shown) {
      const strategy = result?.strategy || original;
      replaceTable("comparison-result", "策略與基準回測指標", ["指標", "策略", escapeHtml(benchmark)],
        metrics.map(([key, label]) => `<tr><td>${label}</td><td>${format(key, strategy?.[key])}</td>
          <td>${format(key, result?.tx?.[key])}</td></tr>`).join(""));
    } else setTrustedHtml(table, '<p class="muted">這個區間未取得可重建的同期間報酬資料。</p>');
    if (reference && result) {
      setText(caption, original
        ? "圖中為同期間的大台基準。這折缺少策略逐日報酬，表內保留原始策略指標。"
        : "圖中為同期間的大台基準。這個區間的策略逐日報酬未保留。");
    } else if (original && !result) {
      setText(caption, "目前顯示完整測試區間的原始策略指標。");
      caption.hidden = false;
    } else {
      const sampling = result?.rows > plotRows ? ` 圖表保留分段高低點，指標使用全部 ${dashboard.formatNumber(result.rows)} 個時點。` : "";
      setText(caption, (log ? "log10 累積淨值以 0 為起點，沿留存日期繪製。" : "累積淨值以 1 為起點，沿留存日期繪製。") + sampling);
    }
  }

  function renderFolds(view, scope) {
    const pair = (strategy, baseline, key) => `<span>${format(key, strategy?.[key])}</span><small>基準 ${format(key, baseline?.[key])}</small>`;
    replaceTable("fold-results", "各折回測結果", ["折數", "狀態", "測試期間", "總報酬", "Sharpe", "最大回撤"],
      view.folds.map((row) => {
        const selected = row.fold === view.selected_fold;
        const matched = row.scopes?.[scope] || (selected ? view.benchmark_fallback?.scopes?.[scope] : null);
        const strategy = matched?.strategy || reportedStrategy(row, scope);
        const cell = (key) => strategy || matched?.tx ? pair(strategy, matched?.tx, key) : "—";
        return `<tr data-active="${selected}">
        <td><a class="training-experiment-link" href="${escapeHtml(foldHref(row.fold))}"${row.fold === view.selected_fold ? ' aria-current="true"' : ""}>第 ${row.fold} 折</a></td>
        <td>${stateName(row.state)}</td><td>${escapeHtml(period(matched || (strategy && row.test_window)))}</td>
        <td class="metric-pair">${cell("cumulative_return")}</td><td class="metric-pair">${cell("sharpe")}</td>
        <td class="metric-pair">${cell("max_drawdown")}</td></tr>`;
      }).join(""));
  }

  function renderDataset(view) {
    const dataset = view.dataset;
    byId("experiment-dataset").hidden = !dataset;
    if (!dataset) return;
    const periodText = dataset.from && dataset.to ? `${dataset.from} ～ ${dataset.to}` : "";
    const descriptors = [[dataset.dates, "個時間點"], [dataset.symbols, "個標的"], [dataset.features, "項特徵"]]
      .filter(([n]) => Number.isSafeInteger(n)).map(([n, label]) => `${dashboard.formatNumber(n)} ${label}`);
    setTrustedHtml("dataset-version", `<code class="dataset-fingerprint">${escapeHtml(dataset.fingerprint || "來源未留存資料指紋")}</code>`
      + (periodText || descriptors.length ? `<p class="muted">${escapeHtml([periodText, ...descriptors].filter(Boolean).join(" · "))}</p>` : ""));
  }

  function renderWalkForward(view) {
    const benchmark = view.benchmark || "原報表基準";
    const review = view.year_review;
    const source = review?.log_nav;
    const points = review?.rows ?? source?.[0].length;
    const rows = view.folds.filter((row) => row.scopes?.first_year);
    byId("fold-metric-controls").hidden = rows.length === 0;
    setText("walkforward-note", source
      ? `以各折獨立回測的首個日曆年串接，共 ${review.folds.length} 折、${dashboard.formatNumber(points)} 個記錄時點。${points > source[0].length ? " 圖表保留分段高低點。" : ""}`
      : "尚無可重建各折測試首年的日報酬資料。");
    plot("walkforward-chart", JSON.stringify([view.name, review?.folds, source?.[0].at(-1)]),
      source ? [chartTimes(source[0]), source[1], source[2]] : null, ["策略", benchmark], {date: true});
    if (!rows.length) {
      plot("fold-metric-chart", null, null, []);
      setTrustedHtml("fold-metric-table", "");
      return;
    }
    const log = (row, j) => row.scopes.first_year.log_return?.[j] ?? null;
    const delta = (row) => Number.isFinite(log(row, 0)) && Number.isFinite(log(row, 1)) ? log(row, 0) - log(row, 1) : null;
    const headline = {
      log_return: [["策略", benchmark], [(row) => log(row, 0), (row) => log(row, 1)]],
      excess: [["策略減基準"], [delta]],
      adjusted: [["策略 Sharpe", "基準 Sharpe", "策略 Sortino", "基準 Sortino"],
        [(row) => row.scopes.first_year.strategy.sharpe, (row) => row.scopes.first_year.tx.sharpe,
         (row) => row.scopes.first_year.strategy.sortino, (row) => row.scopes.first_year.tx.sortino]],
      max_drawdown: [["策略", benchmark], [(row) => row.scopes.first_year.strategy.max_drawdown, (row) => row.scopes.first_year.tx.max_drawdown]],
    };
    const [labels, columns] = headline[foldMetric.value];
    const foldLabels = rows.map((row) => row.fold);
    plot("fold-metric-chart", `${view.name}:${review?.folds}:${view.revision}:${foldMetric.value}`,
      [rows.map((_row, i) => i + 1), ...columns.map((column) => rows.map(column))], labels,
      {foldLabels, percentAxis: foldMetric.value === "max_drawdown"});
    replaceTable("fold-metric-table", "各折測試首年比較", ["折數", ...labels.map(escapeHtml)],
      rows.map((row) => `<tr><td>第 ${row.fold} 折</td>${columns.map((column) => `<td>${foldMetric.value === "max_drawdown"
        ? format("max_drawdown", column(row)) : lossNumber(column(row))}</td>`).join("")}</tr>`).join(""));
  }

  function renderLocations(locations) {
    const panel = byId("artifact-panel");
    panel.hidden = !locations;
    if (!locations) return;
    setText("artifact-place", locations.source ? `來源為${locations.source}，路徑以 StockAgent 的 artifacts 根目錄為起點。`
      : "位置以遠端 StockAgent 工作目錄為起點。");
    const resolved = Object.entries(artifacts).filter(([key]) => locations.fold[key]);
    const items = [[resolved.length ? "實驗目錄" : "預定實驗目錄", locations.run],
      ...locations.reports.map(({kind, folds, location}) => [kind === "history"
        ? `完整期間連續轉倉報表（第 ${folds[0]}–${folds.at(-1)} 折）` : "第 14 折連續轉倉報表", location]),
      ...resolved.map(([key, label]) => [label, locations.fold[key]])];
    setTrustedHtml("artifact-list", `<dl class="artifact-list">${items.map(([label, path]) =>
      `<div><dt>${escapeHtml(label)}</dt><dd><code>${escapeHtml(path)}</code>
       <button type="button" aria-label="複製${escapeHtml(label)}位置">複製</button></dd></div>`).join("")}</dl>`);
  }

  const periodLabels = {"2025":"2025 驗證", "2026":"2026 已觀察測試", prospective:"前瞻驗證"};
  const peerLabels = {fourfold:"原四倍自由多空", TX:"大台一口持續轉倉", stock:"現股 Unit MGDA",
    path_collateral:"#148 路徑保證金", year_consensus:"#150 跨年一致加碼"};
  const forwardStages = {predecessors:"等候前序實驗", awaiting_market_sessions:"收集交易日",
    input_preparation:"核對金融資料", scoring:"計算前瞻績效", verified:"前瞻驗證完成", failed:"驗證失敗"};
  const forwardColours = ["#52d6f7","#d8a95c","#9baabb","#c099e8","#5fc39e","#e697a7"];
  let forwardState, forwardRevision, forwardObservedAt, downloadNav;
  function renderForwardPeriod() {
    if (!forwardState) return;
    const {case_key: key, periods, locations, name, forward_validation: validation} = forwardState;
    const selected = byId("forward-period").value;
    const source = periods?.[selected];
    const shortKey = key.split("/")[1];
    const summary = validation.historical_metrics?.[selected];
    const series = source?.series || (summary ? {[shortKey]:{metrics:summary}} : {});
    const entries = Object.entries(series);
    byId("forward-history-panel").hidden = !entries.length;
    const dateCount = source?.dates?.length;
    const up = source?.up_days ?? summary?.tx_up_days;
    const down = source?.down_days ?? summary?.tx_down_days;
    const datesText = dateCount ? `${source.dates[0]} 至 ${source.dates.at(-1)} · ${dateCount} 個交易日` : "";
    setText("forward-window", [datesText,Number.isInteger(up)&&Number.isInteger(down) ? `大台上漲 ${up} 日，下跌 ${down} 日` : ""].filter(Boolean).join(" · "));
    const market = byId("forward-measure").value === "market";
    const headings = market ? ["策略","上漲日相關 ↑","下跌日相關 ↓","上漲日平均報酬","下跌日平均報酬"] :
      ["策略","費後報酬","Sharpe","Sortino","MDD 深度"];
    const fields = market ? ["tx_up_correlation","tx_down_correlation","tx_up_mean","tx_down_mean"] :
      ["cumulative_return","sharpe","sortino","max_drawdown"];
    const label = k => k === shortKey ? `#${forwardState.position} ${name}` : (peerLabels[k] || k);
    const display = (k,v) => !Number.isFinite(v) ? "—" :
      k === "max_drawdown" ? percent.format(Math.abs(v)) :
      (k.endsWith("_mean") || k === "cumulative_return") ? signedPercent.format(v) : v.toFixed(3);
    const peerName = k => (k!==shortKey && ["path_collateral","year_consensus"].includes(k)) ?
      `<a class="training-experiment-link" href="?${new URLSearchParams({case:"dual/"+k})}">${escapeHtml(label(k))}</a>` : escapeHtml(label(k));
    const body = entries.map(([k,s]) => `<tr${k===shortKey ? ' class="selected-strategy"' : ""}><td>${peerName(k)}</td>${fields.map(f => `<td>${display(f,s.metrics[f])}</td>`).join("")}</tr>`).join("");
    const target = byId("forward-metrics");
    if (setTrustedHtml(target,`<div class="table-wrap"><table class="forward-table"><thead><tr>${headings.map(h=>`<th scope="col">${h}</th>`).join("")}</tr></thead><tbody>${body}</tbody></table></div>`)) dashboard.enhanceResponsiveTables(target);
    setText("forward-benchmark", market ? "按大台當日費後報酬正負分組。相關係數比較同組內每日報酬的變化，持平日只計入全期績效。" :
      "大台基準固定一口、持續轉倉，補款單獨記帳。"+(selected==="2025" ? "現股採同日重建序列。" : ""));
    downloadNav = null;
    if (dateCount && entries.every(([,s])=>Array.isArray(s.log_returns) && s.log_returns.length===dateCount)) {
      const paths = entries.map(([,s])=>{
        let logNav=0;
        return s.log_returns.map(value=>Math.exp(logNav+=value));
      });
      const labels=entries.map(([k])=>k===shortKey ? `#${forwardState.position}` : label(k));
      downloadNav = {days:source.dates,paths,labels,selected};
      plot("forward-nav",`${key}/${selected}/${forwardRevision}`,[chartTimes(source.dates),...paths],labels,
        {date:true,seriesColours:forwardColours});
    } else plot("forward-nav",null,null,[]);
    byId("forward-download").hidden=!downloadNav;
    byId("forward-nav-label").hidden=!downloadNav;
    const files = locations ? [["實驗規則",locations.protocol],["研究報告",locations.report],
      ["本期績效",locations[selected]?.metrics],["逐日報酬",locations[selected]?.daily],["上游訓練紀錄",locations.fit],
      ["08:45 上游權重",locations["0845"]],["09:00 上游權重",locations["0900"]]].filter(([,v])=>v) : [];
    byId("forward-artifacts").hidden=!files.length;
    setTrustedHtml("forward-files",`<dl class="artifact-list">${files.map(([k,v])=>`<div><dt>${k}</dt><dd><code>${escapeHtml(v)}</code><button type="button" aria-label="複製${k}位置">複製</button></dd></div>`).join("")}</dl>`);
  }

  function renderForward(data) {
    const v=data.view, progress=v.forward_validation;
    const previous=forwardState;
    forwardState=v;
    forwardObservedAt=data.observed_at || forwardObservedAt;
    forwardRevision=data.revision || data.observed_at || "";
    const title=`#${v.position} ${v.name}`;
    setText("experiment-title",title);
    document.title=`${title}｜訓練｜StockAgent`;
    const back=byId("experiment-back");
    back.href=`../?${new URLSearchParams({q:String(v.position),state:"all"})}#futures-schedule`;
    setText(back,"← 返回實驗佇列");
    setText("experiment-progress", [v.clock, progress.source_fold ? `第 ${progress.source_fold} 折` : ""].filter(Boolean).join(" · "));
    byId("experiment-content").hidden=true;
    byId("forward-progress-panel").hidden=false;
    setFeed(feeds[data.feed_state] || feeds.unavailable,forwardObservedAt);
    const stage=byId("forward-stage");
    stage.dataset.tone=progress.stage==="verified" ? "good" : progress.stage==="scoring" ? "running" : "waiting";
    setText(stage,forwardStages[progress.stage] || "等候回報");
    const num=v=>Number.isInteger(v) ? dashboard.formatNumber(v) : "—";
    setTrustedHtml("forward-progress",`<div><dt>已觀察</dt><dd>${num(progress.observed_days)} <small>日</small></dd></div><div><dt>已計分</dt><dd>${num(progress.scored_days)} <small>／ ${num(progress.target_days)} 日</small></dd></div>`);
    const select=byId("forward-period");
    const options=Object.keys(periodLabels).filter(k=>v.periods?.[k] || progress.historical_metrics?.[k]);
    const requestPeriod=new URLSearchParams(location.search).get("period");
    const last=options.includes(requestPeriod) ? requestPeriod : previous?.case_key===v.case_key ? select.value : null;
    setTrustedHtml(select,options.map(k=>`<option value="${k}">${periodLabels[k]}</option>`).join(""));
    select.value=options.includes(last) ? last : options.at(-1) || "";
    renderForwardPeriod();
  }

  async function refreshForward() {
    try {
      const status=await dashboard.fetchJson("../api/status",{timeoutMs:10000});
      const row=status.view?.queue?.find(r=>r.case_key===forwardCase && r.forward_validation);
      if (!row) {
        if (status.feed_state!=="fresh") throw new Error("no current queue");
        setFeed(["查無實驗","neutral","目前已登記的排程中查無這組實驗。"],status.observed_at);
        return;
      }
      const fallback={...status,view:{...row,periods:forwardState?.periods,locations:forwardState?.locations}};
      const id=row.forward_validation.report_run;
      if (id) {
        try {
          const detail=await dashboard.fetchJson(`../api/experiment?${new URLSearchParams({run:id,fold:"14"})}`,{timeoutMs:10000});
          if (detail.view?.kind!=="forward" || detail.view.case_key!==row.case_key) throw new Error("unpublished");
          renderForward({...detail,feed_state:status.feed_state,observed_at:status.observed_at,view:{...detail.view,...row}});
          if (status.feed_state==="fresh" && (detail.feed_state!=="fresh" || !Object.keys(detail.view.periods || {}).length)) {
            showMessage("排程已同步。回測明細顯示最近可讀的結果。");
          }
          return;
        } catch {
          renderForward(fallback);
          if (status.feed_state==="fresh") showMessage("已取得排程。逐日回測明細正在同步。");
          return;
        }
      }
      renderForward(fallback);
    } catch {
      setFeed(["更新中斷","waiting",forwardState ? "顯示上次取得的排程與績效。" : "目前無法取得遠端排程。"],forwardObservedAt);
    }
  }

  function render() {
    const {view} = snapshot;
    if (!view) return;
    const row = view.folds.find((item) => item.fold === view.selected_fold);
    const title = [view.clock, view.name].filter(Boolean).join(" ");
    setText("experiment-title", title);
    document.title = `${title}｜訓練｜StockAgent`;
    byId("experiment-back").href = view.history && !view.node ? "../history/" : "../";
    setText("experiment-back", view.history && !view.node ? "← 訓練紀錄" : "← 訓練");
    renderDataset(view);
    const completed = view.folds.filter((fold) => fold.state === "complete");
    const totalDone = view.completed_folds ?? completed.length;
    const progressText = view.planned_folds ? `${totalDone}／${view.planned_folds} 折完成` : `${totalDone} 個已完成折`;
    const current = row && row.state !== "complete" ? `第 ${row.fold} 折 · ${stateName(row.state)}` : "";
    const epoch = Number.isSafeInteger(view.live_epoch) ? `第 ${dashboard.formatNumber(view.live_epoch)} 回合` : "";
    setText("experiment-progress", [view.node, current, epoch, !view.node || view.planned_folds ? progressText : ""].filter(Boolean).join(" · "));
    byId("experiment-content").hidden = !row;
    if (!row) {
      showMessage("等候訓練回報折數與第一筆 Loss。");
      return;
    }
    setTrustedHtml(foldSelect, view.folds.map((item) =>
      `<option value="${item.fold}">第 ${item.fold} 折 · ${stateName(item.state)}</option>`).join(""));
    foldSelect.value = row.fold;
    const withComparison = row.state === "complete";
    byId("experiment-fields").hidden = false;
    byId("scope-field").hidden = !withComparison;
    byId("nav-scale-field").hidden = !withComparison;
    byId("compare-panel").hidden = !withComparison;
    byId("fold-list-panel").hidden = completed.length === 0;
    byId("walkforward-panel").hidden = completed.length === 0;
    if (view.unavailable_fold !== null && view.unavailable_fold !== undefined) {
      showMessage(`第 ${view.unavailable_fold} 折的明細尚未發布。`);
    } else if (!view.record_ready && snapshot.feed_state === "fresh") {
      showMessage("這折的明細正在同步。");
    }
    const scope = scopeSelect.value;
    plotLoss(view, row);
    if (withComparison) renderComparison(view, row, scope);
    if (completed.length) {
      const finished = {...view, folds: completed};
      renderFolds(finished, scope);
      renderWalkForward(finished);
    }
    renderLocations(view.locations);
  }

  async function refresh() {
    request?.abort();
    const next = new AbortController();
    request = next;
    try {
      const data = await dashboard.fetchJson(`../api/experiment?${selectionQuery(requestedFold)}`,
        {timeoutMs: 10000, signal: next.signal});
      if (next.signal.aborted) return;
      if (data.view?.kind === "forward") {
        renderForward(data);
        return;
      }
      if (data.contract !== "stockagent_training_experiment_v1" || !Object.hasOwn(feeds, data.feed_state)
          || (data.view && (!Array.isArray(data.view.folds)
            || (data.view.folds.length && !data.view.folds.some((row) => row.fold === data.view.selected_fold))))) {
        throw new TypeError("invalid experiment response");
      }
      if (data.run && data.run !== run) {
        run = data.run;
        history.replaceState(null, "", foldHref(requestedFold));
      }
      snapshot = data;
      lastRefresh = Date.now();
      setFeed(feeds[data.feed_state], data.observed_at);
      byId("experiment-content").hidden = !data.view;
      render();
    } catch (error) {
      if (!next.signal.aborted) {
        const message = !byId("experiment-content").hidden ? "目前顯示上次載入的實驗資料。"
          : error.message === "not_found" ? "這個網址沒有對應的實驗紀錄。請從訓練頁選擇實驗。"
            : "目前無法取得實驗資料。";
        setFeed(["讀取失敗", "bad", message], snapshot?.observed_at);
      }
    }
  }

  foldSelect.addEventListener("change", () => {
    resetDay(null);
    requestedFold = foldSelect.value;
    history.replaceState(null, "", foldHref(requestedFold));
    for (const id of ["loss-chart", "nav-chart", "walkforward-chart", "fold-metric-chart"]) plot(id, null, null, []);
    byId("experiment-content").hidden = true;
    showMessage(`讀取第 ${requestedFold} 折。`);
    refresh();
  });
  scopeSelect.addEventListener("change", render);
  navScale.addEventListener("change", render);
  foldMetric.addEventListener("change", render);
  byId("backtest-day-unpin").addEventListener("click", unpinDay);
  byId("artifact-list").addEventListener("click", async (event) => {
    const button = event.target.closest("button");
    if (!button) return;
    const status = byId("copy-status");
    try {
      await navigator.clipboard.writeText(button.previousElementSibling.textContent);
      setText(status, "已複製產物位置。");
    } catch {
      setText(status, "可直接選取上方路徑並複製。");
    }
    status.hidden = false;
  });
  const restoreForwardMetric=()=>{byId("forward-measure").value=new URLSearchParams(location.search).get("metric")==="market" ? "market" : "performance";};
  restoreForwardMetric();
  const chooseForwardView=()=>{
    const url=new URL(location.href);
    url.searchParams.set("period",byId("forward-period").value);
    if (byId("forward-measure").value==="market") url.searchParams.set("metric","market"); else url.searchParams.delete("metric");
    history.replaceState(null,"",url);
    renderForwardPeriod();
  };
  byId("forward-period").addEventListener("change",chooseForwardView);
  byId("forward-measure").addEventListener("change",chooseForwardView);
  byId("forward-files").addEventListener("click",async event=>{
    const btn=event.target.closest("button");
    if (!btn) return;
    try {await navigator.clipboard.writeText(btn.previousElementSibling.textContent);setText("forward-copied","位置已複製。");}
    catch {setText("forward-copied","可選取路徑文字並複製。");}
    byId("forward-copied").hidden=false;
  });
  byId("forward-download").addEventListener("click",()=>{
    if (!downloadNav) return;
    const {days,paths,labels,selected}=downloadNav;
    const csv=[["日期",...labels].join(","),...days.map((d,i)=>[d,...paths.map(values=>values[i])].join(","))].join("\r\n");
    const url=URL.createObjectURL(new Blob(["\uFEFF",csv],{type:"text/csv;charset=utf-8"}));
    const a=document.createElement("a");
    a.href=url;a.download=`fold14-${forwardState.case_key.split("/")[1]}-${selected}-nav.csv`;a.click();
    setTimeout(()=>URL.revokeObjectURL(url),1000);
  });
  if (forwardCase) dashboard.scheduleRefresh(refreshForward,{intervalMs:60000,refreshOnVisible:"overdue"});
  else if (run || liveJob) dashboard.scheduleRefresh(() => {
    const selected = snapshot?.view?.folds.find((row) => row.fold === snapshot.view.selected_fold);
    if (!selected || selected.state !== "complete" || Date.now() - lastRefresh >= 60000) return refresh();
  }, {intervalMs: 10000, refreshOnVisible: "overdue"});
  else setFeed(["尚未選擇實驗", "waiting", "請從訓練頁選擇一組實驗。"]);
})();
