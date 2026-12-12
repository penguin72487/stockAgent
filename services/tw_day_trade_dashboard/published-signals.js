"use strict";

/* The producer's model target is a different fact from a paper fill.  This
 * view never depends on the status/position APIs and never renders fills. */
(function installPublishedSignals(global) {
  // Share the already validated projection with the detail view without a
  // second request. This is a model target, never execution evidence.
  let sharedSnapshot = null, sharedError = "";
  function getSnapshot() { return {data: sharedSnapshot, error: sharedError}; }
  function notify(timing) {
    if (typeof global.dispatchEvent === "function" && typeof global.CustomEvent === "function") {
      global.dispatchEvent(new global.CustomEvent("stockagent:published-signals", {detail: timing}));
    }
  }
  function validate(data) {
    if (!data || data.schema_version !== 1 || data.simulation_only !== true
        || data.production_order_possible !== false
        || !(data.session_date === null || /^\d{4}-\d{2}-\d{2}$/.test(data.session_date || ""))
        || !Array.isArray(data.modes) || !Array.isArray(data.rows)) throw new Error("訊號格式不完整");
    const modes = new Map();
    for (const mode of data.modes) {
      if (!mode || typeof mode.market !== "string" || !mode.market || modes.has(mode.market)
          || typeof mode.label !== "string" || !["published", "waiting", "unavailable", "calendar_unverified"].includes(mode.status)
          || (data.session_date === null && mode.status !== "calendar_unverified")
          || (mode.completed_session_calculation !== undefined && typeof mode.completed_session_calculation !== "boolean")) {
        throw new Error("訊號模式格式錯誤");
      }
      if (mode.status === "published" && (!Number.isSafeInteger(mode.target_count) || mode.target_count < 0
          || !/^[a-f0-9]{32}$/.test(mode.public_signal_key || "") || !Number.isFinite(Date.parse(mode.signal_ready_at)))) {
        throw new Error("訊號版本不完整");
      }
      if (mode.completed_session_calculation === true || mode.publication_channel === "reference"
          || mode.reference_only === true || mode.opening_execution_eligible === false) {
        throw new Error("盤後參考不可混入開盤訊號");
      }
      modes.set(mode.market, mode);
    }
    const counts = new Map(), seen = new Set();
    if (data.session_date === null && data.rows.length) throw new Error("交易日尚未驗收");
    for (const row of data.rows) {
      const mode = modes.get(row?.market);
      const key = `${row?.market}\u0000${row?.symbol}`;
      if (!mode || mode.status !== "published" || row.public_signal_key !== mode.public_signal_key
          || typeof row.symbol !== "string" || !row.symbol || seen.has(key)
          || typeof row.target_weight !== "number" || !Number.isFinite(row.target_weight)
          || row.target_weight === 0 || row.side !== (row.target_weight > 0 ? "long" : "short")) {
        throw new Error("訊號資料不一致");
      }
      seen.add(key);
      counts.set(row.market, (counts.get(row.market) || 0) + 1);
    }
    for (const mode of data.modes) {
      if (mode.status === "published" && (counts.get(mode.market) || 0) !== mode.target_count) {
        throw new Error("訊號筆數不完整");
      }
    }
    function validateReference(reference, phase) {
    const preopen = phase === "preopen" || phase === "futures_preopen";
    if (!Array.isArray(reference.modes) || !Array.isArray(reference.rows)) throw new Error("盤前參考格式錯誤");
    const referenceModes = new Map(), referenceCounts = new Map(), referenceSeen = new Set();
    for (const mode of reference.modes) {
      const legacyPreopen = phase === "preopen" && !mode?.reference_phase && !data.reference_schedule;
      if (!mode || !modes.has(mode.market) || (legacyPreopen && modes.get(mode.market).status !== "waiting")
          || referenceModes.has(mode.market) || typeof mode.label !== "string"
          || !/^\d{4}-\d{2}-\d{2}$/.test(mode.price_data_date || "")
          || !Number.isSafeInteger(mode.target_count) || mode.target_count < 0
          || !/^[a-f0-9]{32}$/.test(mode.public_signal_key || "") || !Number.isFinite(Date.parse(mode.signal_ready_at))) {
        throw new Error("盤前參考版本錯誤");
      }
      if (!legacyPreopen && (mode.reference_only !== true || mode.opening_execution_eligible !== false
          || mode.publication_channel !== "reference" || mode.completed_session_calculation !== true
          || !Number.isFinite(Date.parse(mode.artifact_published_at))
          || Date.parse(mode.artifact_published_at) < Date.parse(mode.signal_ready_at))) {
        throw new Error("盤後參考不可視為開盤訊號");
      }
      if (!legacyPreopen && (preopen || mode.reference_phase) &&
          (mode.reference_phase !== phase
            || mode.reference_session_date !== (preopen ? data.session_date : mode.price_data_date)
            || (preopen && mode.price_data_date !== data.reference_schedule?.previous_price_date)
            || !Number.isFinite(Date.parse(mode.source_accepted_at))
            || !Number.isFinite(Date.parse(mode.reference_published_at))
            || Date.parse(mode.source_accepted_at) > Date.parse(mode.signal_ready_at)
            || Date.parse(mode.reference_published_at) < Date.parse(mode.artifact_published_at))) {
        throw new Error("參考訊號階段或資料版本不符");
      }
      if (phase === "futures_preopen" && (!Number.isSafeInteger(mode.futures_input_count)
          || mode.futures_input_count < 1 || mode.futures_input_count > 1024)) {
        throw new Error("個股期貨參考缺少成交證據");
      }
      referenceModes.set(mode.market, mode);
    }
    for (const row of reference.rows) {
      const mode = referenceModes.get(row?.market), key = `${row?.market}\u0000${row?.symbol}`;
      if (!mode || row.public_signal_key !== mode.public_signal_key || referenceSeen.has(key)
          || typeof row.symbol !== "string" || !row.symbol || typeof row.target_weight !== "number"
          || !Number.isFinite(row.target_weight) || row.target_weight === 0
          || row.side !== (row.target_weight > 0 ? "long" : "short")) throw new Error("盤前參考資料錯誤");
      referenceSeen.add(key);
      referenceCounts.set(row.market, (referenceCounts.get(row.market) || 0) + 1);
    }
    for (const mode of reference.modes) {
      if ((referenceCounts.get(mode.market) || 0) !== mode.target_count) throw new Error("盤前參考筆數不完整");
    }
    }
    validateReference(data.preopen_reference || {modes: [], rows: []}, "preopen");
    validateReference(data.completed_reference || {modes: [], rows: []}, "close");
    if (data.futures_preopen_reference) {
      try {
        validateReference(data.futures_preopen_reference, "futures_preopen");
      } catch {
        // A bad optional preview must not hide the real cash-opening version.
        return {...data, futures_preopen_reference: {modes: [], rows: []}};
      }
    }
    return data;
  }

  function merge(previous, incoming) {
    incoming = validate(incoming);
    const sameSession = previous?.session_date === incoming.session_date;
    const oldModes = new Map((sameSession ? previous.modes : []).map((mode) => [mode.market, mode]));
    const newRows = new Map(), oldRows = new Map();
    for (const row of incoming.rows) {
      if (!newRows.has(row.market)) newRows.set(row.market, []);
      newRows.get(row.market).push(row);
    }
    for (const row of sameSession ? previous.rows : []) {
      if (!oldRows.has(row.market)) oldRows.set(row.market, []);
      oldRows.get(row.market).push(row);
    }
    const modes = [], rows = [];
    for (const mode of incoming.modes) {
      if (mode.status === "published") {
        modes.push({...mode, stale: false});
        rows.push(...(newRows.get(mode.market) || []));
      } else {
        const old = oldModes.get(mode.market);
        const canRetain = old && (old.status === "published" || old.stale === true);
        modes.push(canRetain ? {...old, label: mode.label, status: mode.status, stale: true} : {...mode, stale: false});
        if (canRetain) rows.push(...(oldRows.get(mode.market) || []));
      }
    }
    rows.sort((a, b) => Math.abs(b.target_weight) - Math.abs(a.target_weight)
      || a.market.localeCompare(b.market) || a.symbol.localeCompare(b.symbol));
    return {session_date: incoming.session_date, modes, rows, reference_schedule: incoming.reference_schedule,
      intradayResearch: researchRecords(incoming),
      preopen_reference: incoming.preopen_reference || {modes: [], rows: []},
      futures_preopen_reference: incoming.futures_preopen_reference || {modes: [], rows: []},
      completed_reference: incoming.completed_reference || {modes: [], rows: []}};
  }

  function researchRecords(data) {
    // Never merge research weights into modes/rows, including when there are
    // no live targets. Invalid optional research cannot hide a live signal.
    if (data.simulation_only !== true || data.production_order_possible !== false || !Array.isArray(data.intraday_research)) return [];
    const known = new Set(data.modes.map(m => m.market)), seen = new Set();
    return data.intraday_research.filter(r => {
      if (!r || r.executable !== false || r.session_date !== data.session_date || !known.has(r.market) || seen.has(r.market)
          || !/^[0-9a-f]{64}$/.test(r.proof) || !Array.isArray(r.rows) || r.rows.length > 6000
          || !Number.isFinite(Date.parse(r.computed_at)) || !Number.isFinite(Date.parse(r.source_received_at))
          || Date.parse(r.source_received_at)>Date.parse(r.computed_at)
          || ![r.opening_count,r.prior_count,r.unknown_count,r.axis_count].every(n=>Number.isSafeInteger(n)&&n>=0)
          || r.opening_count+r.prior_count+r.unknown_count!==r.axis_count || r.opening_count<1
          || !r.rows.every(x=>x && typeof x.symbol==="string" && Number.isFinite(x.target_weight) && x.target_weight!==0)) return false;
      seen.add(r.market);return true;
    });
  }

  function emptyMessage(current, error) {
    if (error) return error;
    if (!current) return "正在讀取已發布訊號…";
    if (!current.session_date) return "交易日尚未驗收，暫無可顯示的訊號";
    if (!current.modes.length) return "目前沒有啟用的訊號模式";
    const published = current.modes.filter((mode) => mode.status === "published" && !mode.stale).length;
    if (published === current.modes.length) return "已發布的模式目前沒有非零目標";
    if (published) return "已發布的模式沒有非零目標；其餘模式尚未可用";
    return "本交易日的訊號尚未產生或無法核對，將自動重試";
  }

  const marketDate = new Intl.DateTimeFormat("sv-SE", {timeZone: "Asia/Taipei"});
  const marketTime = new Intl.DateTimeFormat("sv-SE", {timeZone: "Asia/Taipei",
    hour: "2-digit", minute: "2-digit", hourCycle: "h23"});
  const phaseLabels = {close: "盤後收盤參考", preopen: "08:30 盤前參考",
    futures_preopen: "08:45 個股期貨參考", opening: "開盤／盤中訊號"};
  const phaseStarts = ["08:30", "08:45", "09:00", "13:30"];

  function previewWindow(data, now) {
    const schedule = data?.reference_schedule;
    if (!data?.session_date || schedule?.expected_preopen_session !== data.session_date) return null;
    const today = marketDate.format(now), hhmm = marketTime.format(now);
    const sameDay = data.session_date === today;
    const phase = !sameDay || hhmm < "08:30" || hhmm >= "13:30" ? "close"
      : hhmm < "08:45" ? "preopen" : hhmm < "09:00" ? "futures_preopen" : "opening";
    const expectedDate = phase === "close" && !(sameDay && hhmm >= "13:30")
      ? schedule.expected_close_date : data.session_date;
    return {phase, expectedDate, today};
  }

  // This is a view only: no reference rows are added to the shared opening
  // projection. Mode-level handoff also treats a genuine zero target as ready.
  function selectPreview(data, now = new Date()) {
    const window = previewWindow(data, now);
    if (!window) return null;
    const {phase, expectedDate} = window;
    const opening = data.modes.filter(mode => mode.status === "published" || mode.stale);
    const preopen = data.preopen_reference.modes.filter(mode => mode.reference_phase === "preopen" && !mode.stale
      && mode.reference_session_date === data.session_date);
    const futures = data.futures_preopen_reference || {modes: [], rows: []};
    const futuresModes = futures.modes.filter(mode => mode.reference_phase === "futures_preopen" && !mode.stale
      && mode.reference_session_date === data.session_date
      && Date.parse(mode.reference_published_at) <= now.getTime());
    const close = data.completed_reference.modes.filter(mode => expectedDate
      && mode.price_data_date <= (phase === "close" ? expectedDate : data.reference_schedule.previous_price_date));
    const observations = (data.intradayResearch || []).filter(mode => Date.parse(mode.computed_at) <= now.getTime());
    const observedRows = observations.flatMap(mode => mode.rows.map(row => ({...row, market: mode.market})))
      .sort((a,b) => Math.abs(b.target_weight)-Math.abs(a.target_weight) || a.symbol.localeCompare(b.symbol));
    const sources = {opening: [opening, data.rows], calculated: [observations, observedRows], preopen: [preopen, data.preopen_reference.rows],
      futures_preopen: [futuresModes, futures.rows],
      close: [close, data.completed_reference.rows]};
    const order = phase === "opening" ? ["opening", "calculated", "preopen", "close"]
      : phase === "futures_preopen" ? ["futures_preopen", "preopen", "close"]
      : phase === "preopen" ? ["preopen", "close"] : ["close"];
    const selected = new Map(), readyRows = [], calculatedRows = [], fallbackRows = [];
    let referenceRows = 0;
    for (const channel of order) {
      const [modes, candidates] = sources[channel];
      for (const mode of modes) {
        if (!selected.has(mode.market)) {
          const ready = channel === phase && !mode.stale && (channel !== "close" || mode.price_data_date === expectedDate);
          selected.set(mode.market, {mode, channel, ready});
        }
      }
      for (const row of candidates) {
        const entry = selected.get(row.market);
        if (entry?.channel === channel) {
          (entry.ready ? readyRows : channel === "calculated" ? calculatedRows : fallbackRows).push(row);
          if (!entry.ready && channel !== "opening" && channel !== "calculated") referenceRows++;
        }
      }
    }
    // Each source already has weight ordering. Keep the selected phase first
    // without sorting every target again as the publication clock ticks.
    const readyCount = [...selected.values()].filter(entry => entry.ready).length;
    const calculatedCount = [...selected.values()].filter(entry => entry.channel === "calculated").length;
    const fallback = [...selected.values()].filter(entry => !entry.ready
      && entry.channel !== "opening" && entry.channel !== "calculated");
    const dates = [...new Set(fallback.map(({mode, channel}) =>
      `${mode.price_data_date} ${phaseLabels[channel]}`))].join("、");
    const referenceNote = fallback.length
      ? `暫顯 ${dates}：${fallback.length} 模式 · ${referenceRows} 筆參考，非本階段新訊號` : "";
    return {...window, selected, rows: readyRows.concat(calculatedRows, fallbackRows),
      readyCount, targetCount: readyRows.length, calculatedCount, referenceNote};
  }

  function freshPaperModes(session, snapshot, now) {
    const data = snapshot?.data;
    if (snapshot?.error || !session || data?.simulation_only !== true || data.production_order_possible !== false
        || !Array.isArray(data.modes) || typeof data.as_of !== "string") return [];
    const stamp = Date.parse(data.as_of), age = now.getTime() - stamp;
    if (!Number.isFinite(age) || age < 0 || age > 120000 || marketDate.format(stamp) !== session) return [];
    return data.modes;
  }

  const sessionKey = /^\d{4}-\d{2}-\d{2}$/;
  const signalKey = /^[a-f0-9]{32}$/;
  function priorHints(session, modes) {
    const out = new Map();
    for (const m of modes) {
      if (m && sessionKey.test(m.session_date || "") && m.session_date < session
          && Number.isSafeInteger(m.open_position_count) && m.open_position_count > 0) {
        out.set(m.market, `前期帳本 ${m.session_date} 未平 ${m.open_position_count} 筆，須另行核對`);
      }
    }
    return out;
  }

  function priorPositionHints(session, snapshot, now = new Date()) {
    return priorHints(session, freshPaperModes(session, snapshot, now));
  }

  function openingLedgerState(published, committed, session) {
    if (!published || published.status !== "published" || published.stale
        || !signalKey.test(published.public_signal_key || "")) return "not_applicable";
    if (!committed || committed.market !== published.market || !sessionKey.test(committed.session_date || "")) {
      return "unverified";
    }
    if (committed.session_date < session) return "different_commit";
    if (committed.session_date !== session || !signalKey.test(committed.public_signal_key || "")) return "unverified";
    return committed.public_signal_key === published.public_signal_key ? "confirmed" : "different_commit";
  }

  function nextPreviewBoundary(now) {
    const today = marketDate.format(now);
    for (const start of phaseStarts) {
      const boundary = Date.parse(`${today}T${start}:00+08:00`);
      if (boundary > now.getTime()) return boundary;
    }
    return Date.parse(`${today}T${phaseStarts[0]}:00+08:00`) + 86400000;
  }

  function init() {
    const panel = global.document?.getElementById("published-signals");
    const Dashboard = global.StockAgentDashboard;
    if (global.location?.pathname.startsWith("/tw-overnight/")) {
      global.document?.querySelector('a[href="#published-signals"]')?.classList.add("hidden");
      return;
    }
    if (!panel || !Dashboard) return;
    panel.classList.remove("hidden");
    global.document.getElementById("completed-reference")?.classList.remove("hidden");
    global.document.getElementById("preopen-reference")?.classList.remove("hidden");
    const $ = Dashboard.byId, esc = Dashboard.escapeHtml, setHtml = Dashboard.setTrustedHtml;
    const fetchSnapshot = Dashboard.createFetch({timeoutMs: 4000});
    let current = null, etag = "", error = "", visible = 100;
    let pendingNotification = null;
    const referenceVisible = {close: 100, preopen: 100};
    const dateFormatter = marketDate;
    function ticker(row, mode, channel) {
      const day = channel === "close" ? mode.price_data_date : mode.reference_session_date || current?.session_date;
      const href = Dashboard.stockResearchHref?.(row.symbol, {date: day, mode: row.market, key: row.public_signal_key, view: channel});
      return href ? `<a class="stock-research-link" href="${esc(href)}">${esc(row.symbol)}</a>` : `<strong>${esc(row.symbol)}</strong>`;
    }
    const timeFormatter = new Intl.DateTimeFormat("zh-TW", {timeZone: "Asia/Taipei", hour12: false,
      hour: "2-digit", minute: "2-digit", second: "2-digit"});
    let scheduler = null, retryTimer = null, retryAttempts = 0, boundaryTimer = null, renderedWindow = "";
    const windowKey = (window) => window ? `${window.today}:${window.phase}:${window.expectedDate}` : "";
    function armBoundary() {
      if (boundaryTimer !== null || !previewWindow(current, new Date()) || typeof global.setTimeout !== "function") return;
      const now = new Date();
      boundaryTimer = global.setTimeout(() => {
        boundaryTimer = null;
        if (windowKey(previewWindow(current, new Date())) !== renderedWindow) render();
        scheduler?.run();
        armBoundary();
      }, nextPreviewBoundary(now) - now.getTime());
    }
    function scheduleRecovery() {
      const incomplete = !!error || (current?.modes || []).some((mode) => mode.status === "unavailable");
      if (!incomplete) {
        retryAttempts = 0;
        if (retryTimer !== null && typeof global.clearTimeout === "function") global.clearTimeout(retryTimer);
        retryTimer = null;
        return;
      }
      if (retryTimer !== null || retryAttempts >= 3 || typeof global.setTimeout !== "function") return;
      retryTimer = global.setTimeout(() => {
        retryTimer = null;
        retryAttempts += 1;
        scheduler?.run();
      }, 2000);
    }
    const displayTime = (value) => {
      const parsed = new Date(value);
      return Number.isFinite(parsed.getTime()) ? timeFormatter.format(parsed) : "時間未確認";
    };
    const percent = (value) => {
      const magnitude = Math.abs(value) * 100;
      if (magnitude > 0 && magnitude < 0.01) return value < 0 ? "−<0.01%" : "+<0.01%";
      return `${value < 0 ? "−" : "+"}${magnitude.toFixed(2)}%`;
    };
    let lastLedgerView = "";
    function openingLedgerView(preview) {
      const modes = preview?.phase === "opening" ? freshPaperModes(current?.session_date,
        global.StockAgentTwLivePaper?.getSnapshot?.(), new Date()) : [];
      const hints = priorHints(current?.session_date, modes);
      const byMarket = new Map(modes.map(mode => [mode.market, mode]));
      const registrations = new Map();
      if (preview?.phase === "opening") {
        for (const mode of current.modes) {
          registrations.set(mode.market, openingLedgerState(mode, byMarket.get(mode.market), current.session_date));
        }
      }
      return {hints, registrations, stamp: JSON.stringify([[...hints], [...registrations]])};
    }
    function render() {
      const preview = selectPreview(current);
      const {hints, registrations, stamp} = openingLedgerView(preview);
      lastLedgerView = stamp;
      if (windowKey(preview) !== renderedWindow) visible = 100;
      renderedWindow = windowKey(preview);
      const modes = current?.modes || [], rows = preview?.rows || current?.rows || [];
      const byMarket = new Map(modes.map((mode) => [mode.market, mode]));
      const summary = modes.map((mode) => {
        if (preview) {
          const selected = preview.selected.get(mode.market);
          const ref = selected?.mode;
          const phase = phaseLabels[preview.phase];
          const registration = selected?.ready && selected.channel === "opening"
            ? registrations.get(mode.market) : "not_applicable";
          let text = `等待${phase}`;
          if (selected?.channel === "calculated") {
            text = `已計算 ${displayTime(ref.computed_at)} · 尚未送出模擬委託 · ${ref.rows.length} 筆`;
          } else if (selected) {
            const revision = ref.revision_index == null ? "" : `版本 ${ref.revision_index} · `;
            const source = selected.channel === "opening" ? revision
              : selected.channel === "futures_preopen" ? `期貨首筆參考 ${ref.futures_input_count} 檔 · `
              : `${ref.price_data_date} 收盤價 · `;
            const received = `${source}${displayTime(ref.signal_ready_at)} · ${ref.target_count} 筆`;
            text = selected.ready ? `已發布 · ${received}` : `${text}；暫列${phaseLabels[selected.channel]} · ${received}`;
          }
          if (registration === "confirmed") text += "；同版本已登帳，成交另見持倉與事件";
          if (registration === "different_commit") text += "；最新帳本尚未登記此版";
          if (registration === "unverified") text += "；登帳待核對";
          if (hints.has(mode.market)) text += `；${hints.get(mode.market)}`;
          return `<div data-preview-market="${esc(mode.market)}" data-paper-registration="${registration}"><span>${esc(mode.label)}</span><strong>${esc(text)}</strong></div>`;
        }
        const version = mode.revision_index == null ? "" : `版本 ${mode.revision_index} · `;
        const text = mode.status === "published" ? `已發布 · ${version}${displayTime(mode.signal_ready_at)} · ${mode.target_count} 筆`
          : mode.stale ? `更新失敗，延用上一版 · ${version}${displayTime(mode.signal_ready_at)}`
          : mode.status === "waiting" ? "等待今日訊號"
          : mode.status === "calendar_unverified" ? "交易日曆尚未驗收" : "訊號暫時無法核對";
        return `<div data-preview-market="${esc(mode.market)}" data-paper-registration="not_applicable"><span>${esc(mode.label)}</span><strong>${esc(text)}</strong></div>`;
      }).join("");
      setHtml("published-signal-status", (error ? `<div><span>訊號更新</span><strong>${esc(error)}</strong></div>` : "")
        + summary || "<div>等待訊號資料</div>");
      const phaseStatus = $("published-signal-phase");
      if (phaseStatus) {
        phaseStatus.setAttribute?.("data-preview-phase", preview?.phase || "");
        phaseStatus.textContent = preview
          ? `${phaseLabels[preview.phase]} · ${preview.expectedDate || "交易日待驗收"} · ${preview.readyCount}/${modes.length} 模式已發布 · ${preview.targetCount} 筆${preview.calculatedCount ? `；另 ${preview.calculatedCount} 模式已算出目標，執行待對帳` : ""}`
          : "";
      }
      $("published-signal-count").textContent = current
        ? `${preview?.referenceNote ? preview.referenceNote + "；顯示 " : (preview?.expectedDate || current.session_date || "交易日尚未驗收") + " · "}${Math.min(visible, rows.length)} / ${rows.length} 筆`
        : "尚未取得訊號";
      const button = $("published-signal-more");
      button.classList.toggle("hidden", rows.length <= visible);
      const html = rows.slice(0, visible).map((row) => {
        const selected = preview?.selected.get(row.market);
        const mode = selected?.mode || byMarket.get(row.market);
        if (selected?.channel === "calculated") {
          const label = byMarket.get(row.market)?.label || row.market;
          const note = `行情 ${displayTime(mode.source_received_at)} · 計算 ${displayTime(mode.computed_at)}`;
          return `<tr data-model-observation="true"><td><strong>${esc(label)}</strong><small>策略目標 · 尚未送出模擬委託</small><small>${esc(note)}</small></td><td><strong>${esc(row.symbol)}</strong><small>${row.target_weight > 0 ? "多" : "空"}</small></td><td><strong>${esc(percent(row.target_weight))}</strong></td></tr>`;
        }
        const currentPhase = selected?.ready ? ' data-preview-current="true"' : "";
        const target = `<td>${ticker(row, mode, selected?.channel || "opening")}<small>${esc(row.name || "")} · ${row.side === "long" ? "多" : "空"}</small></td><td><strong>${esc(percent(row.target_weight))}</strong></td>`;
        if (selected && selected.channel !== "opening") {
          const calculatedDay = dateFormatter.format(new Date(mode.signal_ready_at));
          const description = `${selected.ready ? "" : "暫列 · "}${phaseLabels[selected.channel]} · 僅供參考`;
          const inputs = selected.channel === "futures_preopen" ? `期貨首筆參考 ${mode.futures_input_count} 檔`
            : `${mode.price_data_date} 收盤價`;
          return `<tr data-reference-signal-key="${esc(row.public_signal_key)}"${currentPhase}><td><strong>${esc(mode.label)}</strong><small>${esc(description)}</small><small>${esc(inputs)} · ${esc(calculatedDay)} ${esc(displayTime(mode.signal_ready_at))} 計算</small></td>${target}</tr>`;
        }
        const revision = mode.revision_index == null ? "" : `版本 ${mode.revision_index} · `;
        return `<tr data-public-signal-key="${esc(row.public_signal_key)}"${currentPhase}><td><strong>${esc(mode.label)}</strong><small>${mode.stale ? "上一版 · " : ""}${esc(revision)}${esc(displayTime(mode.signal_ready_at))}</small></td>${target}</tr>`;
      }).join("");
      const empty = !preview ? emptyMessage(current, error) : error || (preview.readyCount && preview.readyCount === modes.length
        ? "本階段已發布，沒有非零目標。" : `等待${phaseLabels[preview.phase]}；不沿用其他階段的正式訊號。`);
      setHtml("published-signal-body", html || `<tr><td colspan="3">${esc(empty)}</td></tr>`);
      renderReference("close");
      renderReference("preopen");
    }
    function renderReference(phase) {
      const close = phase === "close", prefix = close ? "completed-reference" : "preopen-reference";
      if (!$(`${prefix}-body`)) return;
      const reference = (close ? current?.completed_reference : current?.preopen_reference) || {modes: [], rows: []};
      // During a rolling deployment the old API may still supply a close
      // calculation as a preopen alias. Never label it a fresh 08:30 result.
      const modes = new Map(reference.modes.filter(mode => close || mode.reference_phase === "preopen")
        .map(mode => [mode.market, mode]));
      const rows = close ? reference.rows : reference.rows.filter(row => modes.has(row.market));
      const total = current?.modes.length ?? 0;
      const expected = close ? current?.reference_schedule?.expected_close_date : current?.session_date;
      const ready = new Set([...modes.values()].filter(mode => expected && !mode.stale &&
        (close ? mode.price_data_date === expected : mode.reference_session_date === expected))
        .map(mode => mode.market));
      const readyRows = rows.filter(row => ready.has(row.market)).length;
      const retained = modes.size - ready.size;
      $(`${prefix}-count`).textContent = current
        ? `${expected || "待驗收日期"} · 已更新 ${ready.size}/${total} 模式 · ${readyRows} 筆`
          + (retained ? ` · 暫顯 ${retained} 模式 ${rows.length - readyRows} 筆舊參考` : "") : "讀取中";
      $(`${prefix}-more`).classList.toggle("hidden", rows.length <= referenceVisible[phase]);
      const html = rows.slice(0, referenceVisible[phase]).map(row => {
        const mode = modes.get(row.market);
        const calculatedDay = dateFormatter.format(new Date(mode.signal_ready_at));
        return `<tr data-reference-signal-key="${esc(row.public_signal_key)}"><td><strong>${esc(mode.label)}</strong><small>${ready.has(row.market) ? "" : "上一版 · "}${esc(mode.price_data_date)} 收盤價 · ${esc(calculatedDay)} ${esc(displayTime(mode.signal_ready_at))} 計算</small><small>${close ? "僅盤後參考，不是開盤訊號或成交" : `資料驗收 ${esc(displayTime(mode.source_accepted_at))} · 僅盤前參考`}</small></td><td>${ticker(row, mode, phase)}<small>${esc(row.name || "")} · ${row.side === "long" ? "多" : "空"}</small></td><td><strong>${esc(percent(row.target_weight))}</strong></td></tr>`;
      }).join("");
      const empty = total && ready.size === total ? "已發布的模式沒有非零目標。" : close
        ? "等待正式收盤資料或模型計算；不影響開盤訊號。"
        : "此交易日尚無通過驗收的 08:30 重算；盤後參考仍可單獨查看。";
      setHtml(`${prefix}-body`, html || `<tr><td colspan="3">${esc(error || empty)}</td></tr>`);
    }
    async function refresh() {
      const timing = {trigger: pendingNotification, requested_at: new Date().toISOString()};
      pendingNotification = null;
      try {
        const headers = etag ? {"If-None-Match": etag} : {};
        const response = await fetchSnapshot("api/published-signals", {cache: "no-store", headers});
        timing.status = response.status;
        timing.headers_at = new Date().toISOString();
        if (response.status === 304 && current) {
          if (error) {
            error = "";
            sharedError = "";
            render();
            notify(timing);
          } else if (windowKey(previewWindow(current, new Date())) !== renderedWindow) render();
          // An unchanged ETag is not a new model revision. Don't rebuild the
          // signal table or wake downstream views on polling/SSE overlap.
          scheduleRecovery();
          return;
        }
        const data = await Dashboard.readJsonResponse(response, {expectedRoot: "object"});
        timing.decoded_at = new Date().toISOString();
        const next = merge(current, data);
        if (!current && next.session_date && !previewWindow(next, new Date())) {
          const now = new Date();
          const today = dateFormatter.format(now) === next.session_date;
          const hhmm = displayTime(now).slice(0, 5);
          const id = today && hhmm >= "08:30" && hhmm < "09:00" ? "preopen-reference"
            : !today || hhmm >= "13:30" ? "completed-reference" : null;
          if (id && $(id) && Dashboard.disclosures?.get(id, null) == null) $(id).open = true;
        }
        if (current && current.session_date !== next.session_date) {
          visible = referenceVisible.close = referenceVisible.preopen = 100;
        }
        current = next;
        etag = response.headers.get("etag") || "";
        error = "";
      } catch (_error) {
        error = current ? "更新失敗，保留上次成功讀取的訊號（日期與版本如下）" : "訊號暫時無法取得，將自動重試";
      }
      sharedSnapshot = current; sharedError = error;
      render();
      notify(timing);
      scheduleRecovery();
      armBoundary();
    }
    $("published-signal-more").addEventListener("click", () => { visible += 100; render(); });
    $("completed-reference-more")?.addEventListener("click", () => { referenceVisible.close += 100; renderReference("close"); });
    $("preopen-reference-more")?.addEventListener("click", () => { referenceVisible.preopen += 100; renderReference("preopen"); });
    const updates = global.StockAgentTwExecutionUpdates;
    const requestLatest = updates?.latestTask(refresh) || refresh;
    scheduler = Dashboard.scheduleRefresh(requestLatest, {
      intervalMs: 60000, cadenceFromLastStart: true, refreshOnVisible: "overdue",
    });
    updates?.subscribe("signals", (notice, arrival) => {
      if (notice?.signal_revision) {
        pendingNotification = {...arrival, revision: notice.signal_revision};
        // A new publication deserves its own recovery budget. After an
        // earlier unavailable mode exhausted retries, do not wait another
        // minute if the new pointer is briefly ahead of its read projection.
        retryAttempts = 0;
        if (retryTimer !== null) global.clearTimeout?.(retryTimer);
        retryTimer = null;
      }
      return requestLatest();
    });
    // The live paper component already reads the committed ledger. Do not
    // add a status request or delay signal paint while its snapshot is cold.
    global.addEventListener?.("stockagent:live-paper", () => {
      if (openingLedgerView(previewWindow(current, new Date())).stamp !== lastLedgerView) render();
    });
    $("force-refresh")?.addEventListener("click", () => scheduler.run());
  }

  global.StockAgentPublishedSignals = Object.freeze({validate, merge, init, getSnapshot, emptyMessage, selectPreview, priorPositionHints, openingLedgerState, researchRecords});
  init();
})(globalThis);
