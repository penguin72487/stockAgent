"use strict";

(() => {
  const dashboard = window.StockAgentDashboard;
  const {byId, escapeHtml, setText, setTrustedHtml} = dashboard;
  const statusLabels = {
    queued: ["待執行", "waiting"],
    running: ["執行中", "running"],
    paused: ["已暫停", "waiting"],
    complete: ["已完成", "good"],
    failed: ["失敗", "bad"],
    unavailable: ["尚無回報", "neutral"],
  };
  const phaseLabels = {
    setup: "準備", training: "訓練", validation: "驗證", testing: "測試",
    reporting: "產生報表", report_recovery: "從原模型重播報表", complete: "完成", failed: "失敗",
  };
  const stages = {
    waiting_full_history: "等待兩個完整期間對照完成後，依序執行下列實驗。",
    waiting_full_history_recovery: "完整期間對照有待恢復，後續實驗仍在等候。",
    upstream_verified: "完整期間對照已驗收，正在準備第 14 折。",
    trainer_running: "正在執行訓練排程。",
    case_finished: "已記錄上一組結果，正在處理後續排程。",
    completed: "所有排程實驗已完成。",
    case_failures: "排程已結束，表內標記失敗的組別。",
    earlier_report_recovery: "正在重跑原排程缺少報表的 Projection L1 組別。",
    earlier_report_recovery_finished: "原排程的報表恢復已執行，接著跑本金與最佳化器對照。",
    waiting_for_entmax_screen: "等候已排定的 Entmax 整折測速。",
    benchmarking_mgda: "正在比較第 14 折參數空間 MGDA 的完整回放耗時。",
    waiting_for_geometry: "等候前序第 14 折梯度與學習率實驗結束。",
    paused: "排程已暫停。",
  };
  const secondaryStages = {
    waiting_for_canonical_source_preparation: "等候資料準備",
    waiting_for_previous_canonical_queue: "等候前序排程",
    waiting_for_exclusive_gpu_lease: "等候 GPU",
    training: "執行中", completed: "已完成", failed: "失敗",
  };
  const feedLabels = {
    fresh: ["遠端已同步", "good", ""],
    stale: ["快照已逾時", "waiting", "目前顯示最後一次成功擷取的資料。"],
    unreachable: ["遠端更新中斷", "waiting", "目前顯示最後一次成功擷取的資料。"],
    unavailable: ["尚無可用快照", "bad", "尚未收到遠端的有效進度。"],
    waiting: ["等待首次擷取", "waiting", ""],
  };
  const studyGroups = [
    ["recovery", "第 14 折策略補跑"],
    ["architecture", "架構消融"],
    ["unit_mgda", "Unit MGDA × Projection L1 對照"],
    ["learning_diagnostics", "梯度、帳戶回饋與本金對照"],
    ["mgda_geometry", "參數空間與報酬空間對照"],
    ["market_independence", "市場相關性、淨曝險與跨期風險"],
    ["regime_growth", "大盤漲跌日成長與因果殘差"],
    ["inventory_alpha", "市場相對分數與參數空間 Unit MGDA"],
    ["gross_budget", "固定與學習型保證金預算"],
    ["issuer_transfer", "當沖選股訊號與期貨多空"],
    ["observed_open_gap", "期貨已知開盤與前一日成交收盤"],
    ["feature_hierarchy", "全球、市場、產業與個股特徵"],
    ["hierarchy_init", "分層特徵的初始梯度"],
    ["issuer_route_geometry", "現股訊號的期貨配置與梯度更新"],
    ["issuer_blend", "現股訊號集中比例與固定策略重播"],
    ["session_opportunity", "盤中與隔夜相對機會"],
    ["one_lot_value", "可成交單口價值策略"],
    ["margin_price", "單一保證金價格策略"],
    ["clock_forward", "盤中與隔夜相對機會的時間外驗證"],
    ["clock_laboratory", "盤中與隔夜七種策略的前瞻驗證"],
    ["clock_leverage", "雙時鐘槓桿的前瞻驗證"],
    ["walk_forward_append", "追加完整交易日的樣本外回放"],
    ["causal_frontier", "盤中與隔夜因果前沿"],
    ["opportunity_books", "盤中與隔夜自由多空 · 第 14 折與 60 日前瞻驗證"],
    ["consensus_collateral", "跨年一致加碼與持倉路徑保證金 · 第 14 折"],
    ["asymmetric_payoff", "大台漲跌分開評估 · 第 14 折與 60 日前瞻驗證"],
    ["adaptive", "自適應資訊表示 · 期貨第 14 折與現股當沖第 10 折"],
    ["decision_rate", "交易價值與資訊成本 · 期貨第 14 折與現股當沖第 10 折"],
    ["decision_envelope", "完整歷史、表示寬度與訓練速度 · 期貨第 14 折與現股當沖第 10 折"],
    ["market_jepa", "JEPA 市場狀態預測 · 期貨第 14 折與現股當沖第 10 折"],
    ["state_control", "市場狀態與持倉控制 · 期貨第 14 折與現股當沖第 10 折"],
    ["prior_risk", "風險預算與多空方向 · 期貨第 14 折"],
    ["rsi_composition", "自組策略 · 現股當沖第 10 折與期貨第 14 折"],
  ];
  const workUnits = {window: "樣本", batch: "批", session: "交易時段", day: "日", row: "筆", epoch: "回合"};
  const markets = {
    "tw-cash": "台股／ETF", "tw-day-trade": "台股當沖", "tw-overnight": "台股隔夜",
    "tw-futures": "台灣期貨", "tw-futures-options": "台灣期貨與選擇權", "tw-options": "台灣選擇權",
    "us-equity": "美股／ETF", crypto: "加密資產", other: "其他／待分類",
  };
  const nodeLabels = {
    fresh: ["在線", "good"], unavailable: ["尚無回報", "bad"],
    unreachable: ["本次未取得回報", "waiting"], stale: ["回報逾時", "waiting"],
  };
  const liveStates = {
    running: ["執行中", "running"], starting: ["等候首次回報", "waiting"],
    pending: ["程序在線，等候新進度", "waiting"], paused: ["暫停", "waiting"],
    shared_output: ["共用產物路徑・進度待確認", "waiting"],
    complete: ["完成回報・程序收尾", "good"], failed: ["失敗回報", "bad"],
  };
  const liveWorkUnits = {...workUnits, sample: "樣本", event: "事件", step: "步", bar: "根 K 線"};
  const formatter = new Intl.DateTimeFormat("zh-TW", {
    timeZone: "Asia/Taipei", month: "2-digit", day: "2-digit", hour: "2-digit",
    minute: "2-digit", second: "2-digit", hourCycle: "h23",
  });
  let view = null;

  const isCount = (value) => Number.isSafeInteger(value) && value >= 0;
  const number = (value) => isCount(value) ? dashboard.formatNumber(value) : "—";
  const dateText = (value) => {
    const date = new Date(typeof value === "string" ? value : "invalid");
    return Number.isFinite(date.getTime()) ? formatter.format(date) : "—";
  };
  const time = (value) => `<time datetime="${escapeHtml(value || "")}">${dateText(value)}</time>`;
  function labelFor(row) {
    if (row.state === "failed" && row.failure_phase === "final_fold_artifacts") return ["最終報表失敗", "bad"];
    if (row.phase === "report_recovery" && row.state === "queued") return ["待補報表", "waiting"];
    if (row.phase === "report_recovery" && row.state === "running") return ["報表重播中", "running"];
    return Object.hasOwn(statusLabels, row.state) ? statusLabels[row.state] : statusLabels.unavailable;
  }
  const experimentHref = (id, fold = null) => {
    const query = new URLSearchParams({run: id});
    if (fold !== null) query.set("fold", fold);
    return `experiment/?${query}`;
  };
  const rowHref = row => row.forward_validation
    ? `experiment/?${new URLSearchParams({case: row.case_key})}`
    : experimentHref(row.run || row.detail_run || row.case_key.replace("/", "-"), row.run ? 14 : null);

  let live = null;
  let liveRequestFailed = false;
  const marketLabel = (key) => Object.hasOwn(markets, key) ? markets[key] : markets.other;

  function updateOptions(id, caption, options) {
    const select = byId(id);
    const selected = select.value;
    if (setTrustedHtml(select, `<option value="all">${caption}</option>` + options.map(([value, label]) =>
      `<option value="${escapeHtml(value)}">${escapeHtml(label)}</option>`).join(""))) {
      select.value = options.some(([value]) => value === selected) ? selected : "all";
    }
  }

  const nodeName = id => /^vast-\d+$/.test(id) ? `Vast #${id.slice(5)}` : id === "penguin" ? "Penguin" : id;
  function liveCard({node, job, state, scheduled}) {
    const fresh = state === "fresh";
    const [label, tone] = fresh ? liveStates[job.state] || liveStates.starting : ["上次觀測", "waiting"];
    const {fold, epoch, work} = job;
    const phase = Object.hasOwn(phaseLabels, job.phase) ? phaseLabels[job.phase] : "—";
    const unit = Object.hasOwn(liveWorkUnits, work.unit) ? liveWorkUnits[work.unit] : null;
    const showWork = unit && work.unit !== "epoch" && isCount(work.done) && work.done > 0 && work.total >= work.done;
    const loss = Number.isFinite(job.validation_loss) ? job.validation_loss.toPrecision(5) : "—";
    const foldCounts = fold.total > 0 ? ` · ${number(fold.done)}／${number(fold.total)} 折${scheduled?.full_test_pending ? "訓練" : ""}完成` : "";
    const title = scheduled ? `#${scheduled.position} ${scheduled.clock} ${scheduled.name}` : job.name;
    const detailId = `live-detail-${node}-${job.id}`;
    return `<article class="training-control training-live-card" data-state="${tone}">
      <header>
        <div><p class="muted">${escapeHtml(nodeName(node))} · ${isCount(job.workers) ? number(job.workers) : "—"} 個訓練程序</p>
        <h3>${escapeHtml(title)}</h3></div>
        <span class="training-pill" data-tone="${tone}">${label}</span>
      </header>
      <p class="muted">${escapeHtml(job.model || "模型待回報")} · ${phase}</p>
      <dl class="training-meta">
        <div><dt>折數</dt><dd>${isCount(fold.id) ? `第 ${number(fold.id)} 折` : "—"}${foldCounts}</dd></div>
        <div><dt>回合</dt><dd>${number(epoch.current)}${epoch.total > 0 ? ` / ${number(epoch.total)}` : ""}</dd></div>
        <div><dt>驗證損失</dt><dd>${loss}</dd></div>
        ${isCount(job.no_improve) ? `<div><dt>連續驗證未改善</dt><dd>${number(job.no_improve)} 回合</dd></div>` : ""}
        <div><dt>訓練最後回報</dt><dd>${time(job.updated_at)}</dd></div>
      </dl>
      ${showWork ? `<div class="training-step"><small>目前步驟 ${number(work.done)} / ${number(work.total)} ${unit}</small>
        <progress aria-label="目前${phase}步驟" value="${work.done}" max="${work.total}"></progress></div>` : ""}
      <a id="${escapeHtml(detailId)}" class="training-experiment-link"
        href="${escapeHtml(job.experiment ? experimentHref(job.experiment) : `experiment/?${new URLSearchParams({node, job: job.id})}`)}">
        實驗明細 <span aria-hidden="true">→</span></a>
      </article>`;
  }

  function renderLive() {
    const nodes = live?.nodes || [];
    const nodeState = (node) => liveRequestFailed ? "stale" : node.state;
    const jobs = nodes.flatMap(node => node.jobs.map(job => {
      const scheduled = node.node===view?.remote_node && job.detail ?
        view.queue.find(row=>(row.detail_run || row.case_key.replace("/","-"))===job.detail) : null;
      return {node:node.node,state:nodeState(node),job,scheduled};
    }));
    const known = jobs.filter(({job, state}) => state === "fresh" && !["complete", "failed"].includes(job.state)).length;
    const fresh = nodes.filter((node) => nodeState(node) === "fresh").length;
    const status = byId("live-status");
    status.dataset.tone = fresh && fresh === nodes.length ? "good" : "waiting";
    setText(status, liveRequestFailed ? "網頁更新中斷" : !nodes.length ? "等候採集" :
      fresh === nodes.length ? "已同步" : fresh > 0 ? "部分節點待更新" : "等候節點回報");
    setText("live-count", nodes.length ? `已確認 ${number(known)} 組訓練工作 · ${number(fresh)}／${number(nodes.length)} 個節點已同步`
      : "目前沒有可用的節點快照。");
    setTrustedHtml("live-nodes", nodes.map((node) => {
      const [label, tone] = nodeLabels[nodeState(node)] || nodeLabels.unavailable;
      return `<div class="training-node"><span class="training-pill" data-tone="${tone}">${escapeHtml(nodeName(node.node))} · ${label}</span>
        <small>最後確認 ${time(node.observed_at)}</small></div>`;
    }).join(""));
    const categories = [...new Set(jobs.map(({job}) => job.market))].sort((a, b) =>
      marketLabel(a).localeCompare(marketLabel(b), "zh-TW"));
    updateOptions("live-market", "全部類別", categories.map((key) => [key, marketLabel(key)]));
    updateOptions("live-node", "全部節點", nodes.map(({node}) => [node, nodeName(node)]));
    const category = byId("live-market").value;
    const nodeId = byId("live-node").value;
    const query = byId("live-search").value.trim().toLocaleLowerCase();
    const visible = jobs.filter(({node, job, scheduled}) => (category === "all" || job.market === category)
      && (nodeId === "all" || node === nodeId)
      && [job.name, job.model, job.execution_mode, marketLabel(job.market),scheduled?.name,scheduled ? `#${scheduled.position}`:""].join(" ").toLocaleLowerCase().includes(query));
    const markup = categories.map((key) => {
      const group = visible.filter(({job}) => job.market === key);
      return group.length ? `<section class="training-live-group"><h3>${marketLabel(key)}</h3>
        <div class="training-live-grid">${group.map(liveCard).join("")}</div></section>` : "";
    }).join("");
    const target = byId("live-jobs");
    const focus = target.contains(document.activeElement) && document.activeElement.id;
    const empty = jobs.length ? "沒有符合篩選條件的工作。" : !nodes.length ? "等候首次採集。" :
      fresh === nodes.length ? "目前各節點沒有執行中的訓練。" : "在線節點沒有執行中的訓練。";
    if (setTrustedHtml(target, markup || `<p class="empty">${empty}</p>`) && focus) {
      byId(focus)?.focus({preventScroll: true});
    }
  }

  async function refreshLive() {
    try {
      const payload = await dashboard.fetchJson("api/live", {timeoutMs: 6000});
      if (payload.contract !== "stockagent_live_training_v1" || !Array.isArray(payload.nodes)
          || !payload.nodes.every((node) => Array.isArray(node.jobs))) throw new TypeError("invalid live training response");
      live = payload;
      liveRequestFailed = false;
    } catch {
      liveRequestFailed = true;
    }
    renderLive();
  }

  function setFeed([label, tone, note], observedAt) {
    const status = byId("feed-status");
    status.dataset.tone = tone;
    setText(status, label);
    const observed = byId("observed-at");
    observed.dateTime = observedAt || "";
    setText(observed, dateText(observedAt));
    byId("feed-notice").hidden = !note;
    setText("feed-notice", note);
  }

  function progressText(row) {
    const parts = [];
    if (row.full_test_pending) {
      if (isCount(row.fit_completed_folds) && isCount(row.fit_folds)) {
        parts.push(`已完成 ${number(row.fit_completed_folds)}／${number(row.fit_folds)} 折訓練`);
      }
      parts.push("完整期間回測待驗收");
    }
    if (isCount(row.fold)) parts.push(`第 ${row.fold} 折`);
    if (isCount(row.epoch)) parts.push(`第 ${number(row.epoch)} 回合`);
    if (row.state === "running" && Object.hasOwn(phaseLabels, row.phase)) parts.push(phaseLabels[row.phase]);
    return parts.join(" · ") || "—";
  }

  function renderControls(rows) {
    setTrustedHtml("control-runs", rows.map((row) => {
      const [label, tone] = labelFor(row);
      const bestLoss = typeof row.best_val_loss === "number" && Number.isFinite(row.best_val_loss)
        ? row.best_val_loss.toPrecision(5) : "—";
      const counts = isCount(row.completed_folds) && row.total_folds === 14;
      const work = isCount(row.work_done) && isCount(row.work_total) && Object.hasOwn(workUnits, row.work_unit)
        ? `<div><dt>本步驟</dt><dd>${number(row.work_done)} / ${number(row.work_total)} ${workUnits[row.work_unit]}</dd></div>` : "";
      return `<article class="training-control" data-state="${tone}">
        <header class="training-section-head"><h3>${escapeHtml(row.clock)}</h3>
          <span class="training-pill" data-tone="${tone}">${label}</span></header>
        <p class="fold-count"><strong>${number(row.completed_folds)}</strong> / 14 折完成</p>
        ${counts ? `<progress aria-label="${escapeHtml(row.clock)} 已完成折數" value="${row.completed_folds}" max="14"></progress>` : ""}
        <p class="muted">${progressText(row)}</p>
        <dl class="training-meta">
          <div><dt>連續驗證未改善</dt><dd>${number(row.no_improve)} / 100</dd></div>
          <div><dt>最佳驗證損失</dt><dd>${bestLoss}</dd></div>
          <div><dt>最後回報</dt><dd>${time(row.updated_at)}</dd></div>${work}
        </dl>
        <a class="training-experiment-link" href="${escapeHtml(experimentHref(`control-${row.clock.replace(":", "")}`))}"
           aria-label="${escapeHtml(row.clock)} 完整期間對照實驗明細">實驗明細 <span aria-hidden="true">→</span></a>
      </article>`;
    }).join(""));
  }

  function renderQueue() {
    const pending = view?.session_delivery;
    const notice = byId("queue-delivery");
    if (notice) {
      notice.hidden = !pending;
      const status = pending?.state === "remote_queue_verified" ? "遠端已收件，等待進度回報" :
        pending?.state === "pending_remote_activation" ? "已連線，等待遠端登記" :
        pending?.state === "pending_remote_readback" ? "等待遠端確認收件" : "本機已排程，等待遠端連線";
      notice.textContent = pending ? `預定第 118、119 組 · 盤中與隔夜相對機會 · 08:45、09:00 · ${status}` : "";
    }
    const requested = byId("queue-filter").value;
    const term = byId("queue-search").value.trim().toLowerCase();
    const recovery = (view?.recovery || []).map((row, i) => ({...row, study: "recovery", position: i + 1}));
    const rows = [...recovery, ...(view?.queue || [])];
    const terminal = (row) => row.state === "complete" || row.state === "failed";
    const matchesSearch = row => {
      const num = /^#?(\d+)$/.exec(term);
      return num ? row.position === Number(num[1]) :
        `${row.clock} ${row.name} ${row.case_key} ${row.study}`.toLowerCase().includes(term);
    };
    const selected = row => matchesSearch(row) && (requested === "all" || row.state === requested ||
      (requested === "open" && !terminal(row)) || (requested === "finished" && terminal(row)));
    const registered = view?.queue || [];
    const latest = byId("queue-latest");
    latest.hidden = !registered.length || !view?.queue_order_verified;
    if (!latest.hidden) {
      const tail = registered.at(-1);
      latest.href = rowHref(tail);
      setText(latest, `最新實驗 #${number(tail.position)} · ${tail.name} →`);
    }
    if (view?.queue_order_verified) {
      const count = state => registered.filter(row => row.state === state).length;
      const paused = count("paused");
      setText("queue-counts", `共 ${number(registered.length)} 組 · 執行中 ${count("running")} · 待執行 ${count("queued")}${paused ? ` · 暫停 ${paused}` : ""} · 已完成 ${count("complete")} · 失敗 ${count("failed")}`);
    } else setText("queue-counts", "");
    const queueStage = view?.queue_stage;
    const speed = view?.issuer_path_speed;
    const activeFit = rows.find((row) => (row.full_test_pending || ["adaptive", "decision_rate", "decision_envelope", "market_jepa", "state_control", "prior_risk", "rsi_composition"].includes(row.study)) && row.state === "running");
    if (activeFit) {
      setText("queue-stage", `第 ${number(activeFit.position)} 組 · ${activeFit.clock} ${activeFit.name} · ${progressText(activeFit)}`);
    } else if (speed && !speed.selected) {
      const [date, method] = speed.trial.split("-");
      const current = method === "exact" ? "每回合重算 MGDA" : "每四回合重算 MGDA";
      const epoch = Number.isInteger(speed.epoch) ? `，第 ${speed.epoch} / 4 回合` : "";
      setText("queue-stage", `第 102～109 組前的雙卡第 14 折測速，已驗收 ${speed.accepted} / ${speed.planned} 趟。當前排到 ${date.slice(0,2)}/${date.slice(2)} 版、${current}${epoch}。`);
    } else {
      setText("queue-stage", Object.hasOwn(stages, queueStage) ? stages[queueStage] : "尚無排程器回報。");
    }
    const content = studyGroups.map(([study, title]) => {
      const group = rows.filter((row) => row.study === study);
      const shown = group.filter(selected);
      if (!shown.length) return "";
      const training = !shown.every(row => row.forward_validation);
      return `<section class="training-group" aria-label="${title}">
        <h3>${title}<small>${group.filter(terminal).length} / ${group.length} 組已結束</small></h3>
        <div class="table-wrap" tabindex="0" role="region" aria-label="${title}排程">
          <table class="queue-table" aria-label="${title}排程">
            <thead><tr><th scope="col">順序</th><th scope="col">時鐘</th><th scope="col">實驗</th>
              <th scope="col">狀態</th><th scope="col">進度</th>${training ? '<th scope="col">未改善</th>' : ""}</tr></thead>
            <tbody>${shown.map((row) => {
              const [label, tone] = labelFor(row);
              return `<tr data-active="${row.state === "running"}">
                <td class="fit">${number(row.position)}</td><td class="fit">${escapeHtml(row.clock)}</td>
                <td class="case-name"><a class="training-experiment-link" href="${escapeHtml(rowHref(row))}"
                  aria-label="${escapeHtml(`第 ${row.position} 組 ${row.clock} ${row.name}實驗明細`)}">${escapeHtml(row.name)}</a></td>
                <td class="fit"><span class="training-pill" data-tone="${tone}">${label}</span></td>
                <td>${row.forward_validation ? forwardProgress(row.forward_validation, row.position) : (row.state === "queued" && !row.full_test_pending ? "—" : progressText(row))}</td>
                ${training ? `<td class="fit">${isCount(row.no_improve) ? `${number(row.no_improve)} / ${number(row.patience)}` : "—"}</td>` : ""}
              </tr>`;
            }).join("")}</tbody>
          </table>
        </div>
      </section>`;
    }).join("");
    const target = byId("queue-groups");
    const opened = new Set([...target.querySelectorAll("details[data-history][open]")].map((el) => el.dataset.history));
    if (setTrustedHtml(target, content)) {
      dashboard.enhanceResponsiveTables(target);
      target.querySelectorAll("details[data-history]").forEach((el) => { el.open = opened.has(el.dataset.history); });
    }
    const empty = byId("queue-empty");
    empty.hidden = Boolean(content);
    byId("queue-show-all").hidden=Boolean(content) || !term || requested==="all" || !rows.some(matchesSearch);
    setText(empty, view?.queue_order_verified ? "目前沒有符合篩選的實驗。" : "尚未取得可核對的排程順序。");
  }

  function forwardProgress(validation, position) {
    const stages = {predecessors: "等候前序實驗", input_preparation: "核對資料", awaiting_market_sessions: "等候新交易日",
      scoring: "逐日驗證", verified: "完成驗證", failed: "驗證失敗"};
    const label = stages[validation.stage] || "核對資料";
    const status = `<span class="forward-stage">${label}</span><small class="forward-count">已觀察 ${number(validation.observed_days)} 日 · 已計分 ${number(validation.scored_days)}／${number(validation.target_days)} 日</small>`;
    const history = validation.historical_metrics;
    if (!history || !isCount(position)) return status;
    const rows = [["2025", "2025 驗證"], ["2026", "2026 已觀察測試"]].flatMap(([year, period]) => {
      const m = history[year];
      if (!m || ![m.cumulative_return, m.sharpe, m.sortino, m.max_drawdown, m.tx_correlation].every(Number.isFinite)) return [];
      return [`<div><dt>${period}</dt><dd>費後 ${(100*m.cumulative_return).toFixed(2)}% · MDD ${(100*Math.abs(m.max_drawdown)).toFixed(2)}%</dd></div>`];
    });
    return rows.length ? `${status}<details class="queue-preview" data-history="${position}"><summary>歷史績效摘要</summary><dl>${rows.join("")}</dl></details>` : status;
  }

  function renderSecondary(row) {
    const visible = !!row && Object.hasOwn(secondaryStages, row.stage);
    byId("secondary-study").hidden = !visible;
    if (!visible) return;
    const status = byId("secondary-stage");
    status.dataset.tone = ({completed: "good", training: "running", failed: "bad"})[row.stage] || "waiting";
    setText(status, secondaryStages[row.stage]);
    const updated = byId("secondary-at");
    updated.dateTime = row.updated_at || "";
    setText(updated, dateText(row.updated_at));
  }

  let observedAt = null;
  async function refreshQueue() {
    try {
      const payload = await dashboard.fetchJson("api/status", {timeoutMs: 8000});
      if (payload.contract !== "stockagent_training_monitor_v1" || !Object.hasOwn(feedLabels, payload.feed_state)
          || (payload.view && (!Array.isArray(payload.view.controls) || !Array.isArray(payload.view.queue)))) {
        throw new TypeError("invalid training monitor response");
      }
      observedAt = payload.observed_at;
      setFeed(feedLabels[payload.feed_state], observedAt);
      view = payload.view;
      if (live) renderLive();
      if (view) renderControls(view.controls);
      else setTrustedHtml("control-runs", '<p class="empty">目前沒有可顯示的遠端進度。</p>');
      renderQueue();
      renderSecondary(view?.secondary);
    } catch {
      setFeed(["網頁更新失敗", "bad", view ? "目前顯示上次載入的資料。" : "目前沒有可顯示的遠端資料。"], observedAt);
    }
  }

  const queueSearch = byId("queue-search");
  const queueFilter = byId("queue-filter");
  const restoreQueueFilters = () => {
    const query = new URLSearchParams(location.search);
    const filter = query.get("state") || "open";
    queueFilter.value = [...queueFilter.options].some(option => option.value === filter) ? filter : "open";
    queueSearch.value = (query.get("q") || "").slice(0, 120);
    renderQueue();
  };
  const filterQueue = () => {
    const url = new URL(location.href);
    if (queueFilter.value === "open") url.searchParams.delete("state"); else url.searchParams.set("state",queueFilter.value);
    if (queueSearch.value) url.searchParams.set("q",queueSearch.value); else url.searchParams.delete("q");
    history.replaceState(null,"",url);
    renderQueue();
  };
  queueFilter.addEventListener("change", filterQueue);
  byId("queue-show-all").addEventListener("click",()=>{queueFilter.value="all";filterQueue();});
  queueSearch.addEventListener("input", filterQueue);
  window.addEventListener("popstate", restoreQueueFilters);
  restoreQueueFilters();
  byId("live-market").addEventListener("change", renderLive);
  byId("live-node").addEventListener("change", renderLive);
  byId("live-search").addEventListener("input", renderLive);
  const schedule = byId("futures-schedule");
  const legacy = dashboard.scheduleRefresh(refreshQueue, {intervalMs: 60000,refreshOnVisible:"overdue"});
  schedule.addEventListener("toggle", () => { if (schedule.open) legacy.run(); });
  const revealSchedule = event => {
    if (window.location.hash !== "#futures-schedule") return;
    if (dashboard.disclosures) dashboard.disclosures.reveal(schedule, {initial: !event});
    else schedule.open = true;
  };
  revealSchedule();
  if (schedule.open) legacy.run();
  window.addEventListener("hashchange", revealSchedule);
  const poller = dashboard.scheduleRefresh(refreshLive, {intervalMs: 10000, refreshOnVisible: "overdue"});
  const refreshButton = byId("refresh-now");
  refreshButton.addEventListener("click", async () => {
    refreshButton.disabled = true;
    try { await Promise.all([poller.run(), legacy.run()]); }
    finally { refreshButton.disabled = false; }
  });
})();
