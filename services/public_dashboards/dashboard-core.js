"use strict";

/*
 * Shared, dependency-free primitives for every public StockAgent dashboard.
 *
 * The public pages deliberately keep their market-specific renderers separate:
 * a TAIFEX position and a data-pipeline row do not share a semantic contract.
 * Navigation, request cancellation, formatting, safe text interpolation and
 * refresh scheduling are cross-cutting concerns and belong here.
 */
(function installStockAgentDashboard(global) {
  const DEFAULT_TIMEOUT_MS = 15000;
  const LOCALE = "zh-TW";
  const BYTE_UNITS = Object.freeze(["B", "KiB", "MiB", "GiB", "TiB", "PiB"]);
  const NAV_ITEMS = Object.freeze([
    Object.freeze({id: "overview", label: "總覽", slug: ""}),
    Object.freeze({id: "taifex", label: "TAIFEX", slug: "taifex"}),
    Object.freeze({id: "tw-day-trade", label: "台股當沖", slug: "tw-day-trade"}),
    Object.freeze({id: "tw-overnight", label: "隔日沖", slug: "tw-overnight"}),
    Object.freeze({id: "shioaji", label: "永豐 API", slug: "shioaji"}),
    Object.freeze({id: "finlab", label: "FinLab", slug: "finlab"}),
    Object.freeze({id: "finmind", label: "FinMind", slug: "finmind"}),
    Object.freeze({id: "news", label: "新聞爬蟲", slug: "news"}),
    Object.freeze({id: "tej", label: "TEJ", slug: "tej"}),
    Object.freeze({id: "openbb", label: "OpenBB", slug: "openbb"}),
    Object.freeze({id: "data-monitor", label: "全資料", slug: "data-monitor"}),
    Object.freeze({id: "training", label: "訓練", slug: "training"}),
    Object.freeze({id: "traffic", label: "流量", slug: "traffic"}),
  ]);
  const HTML_ESCAPE = Object.freeze({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  });
  const formatterCache = new Map();
  const trustedHtmlCache = new WeakMap();
  const responseLifetimes = new WeakMap();
  const requestTimings = [];
  const PERFORMANCE_SCHEMA_VERSION = 1;
  const PERFORMANCE_STORAGE_KEY = "stockagent-dashboard-performance-v1";
  const PERFORMANCE_HISTORY_LIMIT = 256;
  const PERFORMANCE_SERIES_LIMIT = 32;
  const PERFORMANCE_STORAGE_MAX_BYTES = 256 * 1024;
  const INTERACTION_CONTEXT_MS = 750;
  const performanceHistory = [];
  const pendingInputMeasurements = new WeakMap();
  let performancePersistHandle = null;
  let activeInteraction = null;
  let interactionSequence = 0;
  const now = () => global.performance?.now?.() ?? Date.now();

  function currentRoute() {
    const pathname = String(global.location?.pathname || "/").split(/[?#]/, 1)[0];
    return pathname.startsWith("/") ? pathname.slice(0, 160) : "/";
  }

  function metricPath(value, fallback = "/") {
    const candidate = String(value ?? fallback).split(/[?#]/, 1)[0];
    return (candidate.startsWith("/") ? candidate : fallback).slice(0, 160);
  }

  function metricIdentifier(value, fallback = "unknown") {
    const text = String(value ?? "").trim();
    if (!text || !/^[A-Za-z0-9_.:/@\[\]-]+$/.test(text)) return fallback;
    return text.slice(0, 120);
  }

  function metricNumber(value, maximum = 600000) {
    if (value == null || !["number", "string"].includes(typeof value)
        || (typeof value === "string" && !value.trim())) return null;
    const parsed = Number(value);
    if (!Number.isFinite(parsed) || parsed < 0) return null;
    return Math.round(Math.min(parsed, maximum) * 1000) / 1000;
  }

  function sanitizePerformanceMetric(row) {
    if (!row || typeof row !== "object") return null;
    const kind = ["api", "interaction", "page_load", "render"].includes(row.kind)
      ? row.kind : null;
    if (!kind) return null;
    const observedAt = Number(row.observedAt);
    const metric = {
      schemaVersion: PERFORMANCE_SCHEMA_VERSION,
      observedAt: Number.isFinite(observedAt) && observedAt > 0
        ? Math.round(observedAt) : Date.now(),
      route: metricPath(row.route, "/"),
      kind,
      action: metricIdentifier(row.action),
    };
    const eventType = metricIdentifier(row.eventType, "");
    const requestPath = metricPath(row.requestPath, "");
    const outcome = metricIdentifier(row.outcome, "");
    if (eventType) metric.eventType = eventType;
    if (requestPath) metric.requestPath = requestPath;
    if (outcome) metric.outcome = outcome;
    const numericFields = [
      "durationMs", "inputDelayMs", "headersMs", "bodyMs", "parseMs",
      "serverMs", "paintMs", "domContentLoadedMs", "loadMs", "fcpMs",
      "lcpMs", "viewportWidth", "viewportHeight",
      "prepareMs", "drawMs", "pointCount", "seriesCount",
      "noticeToApplyMs", "applyToPaintMs",
    ];
    for (const field of numericFields) {
      const maximum = field === "pointCount" || field === "seriesCount"
        ? Number.MAX_SAFE_INTEGER : 600000;
      const parsed = metricNumber(row[field], maximum);
      if (parsed != null) metric[field] = parsed;
    }
    const status = Number(row.status);
    if (Number.isInteger(status) && status >= 100 && status <= 599) {
      metric.status = status;
    }
    const correlation = row.correlation;
    if (correlation && typeof correlation === "object") {
      const safe = {};
      for (const key of ["market", "revisionToken"]) {
        if (typeof correlation[key] === "string" && /^[A-Za-z0-9_.:-]{1,256}$/.test(correlation[key])) safe[key] = correlation[key];
      }
      for (const key of ["engineGeneration", "signalKey"]) {
        if (/^[a-f0-9]{32}$/.test(correlation[key] || "")) safe[key] = correlation[key];
      }
      if (/^\d{4}-\d{2}-\d{2}$/.test(correlation.sessionDate || "")) safe.sessionDate = correlation.sessionDate;
      if (Number.isSafeInteger(correlation.stateRevision) && correlation.stateRevision > 0) safe.stateRevision = correlation.stateRevision;
      if (["sse", "poll", "initial_or_unmatched"].includes(correlation.trigger)) safe.trigger = correlation.trigger;
      if (["status_mode_snapshot", "detail_signal_identity_only"].includes(correlation.viewEvidence)) safe.viewEvidence = correlation.viewEvidence;
      if (["initial", "revision_change"].includes(correlation.updatePhase)) safe.updatePhase = correlation.updatePhase;
      const countKeys = ["entryRequestedShares", "entryFilledShares", "entryUnfilledShares"];
      if (correlation.entryCountsVisible === true
          && countKeys.every(key => Number.isSafeInteger(correlation[key]) && correlation[key] >= 0)) {
        safe.entryCountsVisible = true;
        for (const key of countKeys) safe[key] = correlation[key];
      }
      safe.clockBasis = "browser_monotonic_foreground_double_raf_opportunity_not_physical_pixel";
      metric.correlation = Object.freeze(safe);
    }
    return Object.freeze(metric);
  }

  function performanceSeriesKey(row) {
    return [row.route, row.kind, row.action, row.eventType || "", row.requestPath || ""].join("|");
  }

  function appendPerformanceMetric(row, {notify = true, persist = true} = {}) {
    const metric = sanitizePerformanceMetric(row);
    if (!metric) return null;
    const seriesKey = performanceSeriesKey(metric);
    const matching = [];
    performanceHistory.forEach((candidate, index) => {
      if (performanceSeriesKey(candidate) === seriesKey) matching.push(index);
    });
    if (matching.length >= PERFORMANCE_SERIES_LIMIT) {
      performanceHistory.splice(matching[0], 1);
    }
    performanceHistory.push(metric);
    if (performanceHistory.length > PERFORMANCE_HISTORY_LIMIT) performanceHistory.shift();
    if (persist) schedulePerformancePersist();
    if (notify && global.document?.dispatchEvent && typeof global.CustomEvent === "function") {
      global.document.dispatchEvent(new global.CustomEvent(
        "stockagent-performance-recorded",
        {detail: {...metric}},
      ));
    }
    return metric;
  }

  function performanceStorage() {
    try { return global.localStorage || null; }
    catch (_error) { return null; }
  }

  function parseStoredPerformance(value) {
    if (typeof value !== "string" || value.length > PERFORMANCE_STORAGE_MAX_BYTES) return [];
    try {
      const decoded = JSON.parse(value);
      if (decoded?.schemaVersion !== PERFORMANCE_SCHEMA_VERSION || !Array.isArray(decoded.records)) return [];
      return decoded.records.slice(-PERFORMANCE_HISTORY_LIMIT);
    } catch (_error) {
      return [];
    }
  }

  function loadPerformanceHistory(value = null) {
    const storage = performanceStorage();
    let serialized = value;
    if (serialized === null && storage) {
      try { serialized = storage.getItem(PERFORMANCE_STORAGE_KEY); }
      catch (_error) { serialized = null; }
    }
    performanceHistory.length = 0;
    for (const row of parseStoredPerformance(serialized)) {
      appendPerformanceMetric(row, {notify: false, persist: false});
    }
  }

  function persistPerformanceHistory() {
    performancePersistHandle = null;
    const storage = performanceStorage();
    if (!storage) return;
    const envelope = {
      schemaVersion: PERFORMANCE_SCHEMA_VERSION,
      records: performanceHistory,
    };
    try {
      const serialized = JSON.stringify(envelope);
      if (serialized.length <= PERFORMANCE_STORAGE_MAX_BYTES) {
        storage.setItem(PERFORMANCE_STORAGE_KEY, serialized);
      }
    } catch (_error) {
      // Storage can be disabled or full. Measurements remain available in memory.
    }
  }

  function schedulePerformancePersist() {
    if (!performanceStorage() || performancePersistHandle !== null) return;
    if (typeof global.requestIdleCallback === "function") {
      performancePersistHandle = global.requestIdleCallback(
        persistPerformanceHistory,
        {timeout: 1000},
      );
      return;
    }
    performancePersistHandle = global.setTimeout(persistPerformanceHistory, 200);
  }

  function performanceHistorySnapshot() {
    return performanceHistory.map((row) => ({...row}));
  }

  function clearPerformanceHistory() {
    performanceHistory.length = 0;
    const storage = performanceStorage();
    try { storage?.removeItem(PERFORMANCE_STORAGE_KEY); }
    catch (_error) { /* Browser-local storage is optional. */ }
    if (global.document?.dispatchEvent && typeof global.CustomEvent === "function") {
      global.document.dispatchEvent(new global.CustomEvent("stockagent-performance-cleared"));
    }
  }

  function recordPerformanceMetric(row) {
    return appendPerformanceMetric({...row, route: row?.route || currentRoute()});
  }

  function afterNextPaint(callback) {
    if (typeof global.requestAnimationFrame !== "function" || global.document?.hidden) {
      global.setTimeout(callback, 0);
      return;
    }
    global.requestAnimationFrame(() => global.requestAnimationFrame(callback));
  }

  function createRevisionPaintObserver({getCurrentRevision}) {
    // Reuse browser-local bounded history; no public POST or market-data I/O.
    // Match the status that was actually APPLIED, not a newer SSE notification.
    const notices = new Map(), recorded = new Set(), pending = new Set();
    let visibilityGeneration = 0;
    global.document?.addEventListener("visibilitychange", () => { visibilityGeneration += 1; });
    const identity = revision => {
      const token = revision?.revision_token, generation = revision?.engine_generation, number = revision?.state_revision;
      if (typeof token !== "string" || !/^[A-Za-z0-9_.:-]{1,256}$/.test(token) || !/^[a-f0-9]{32}$/.test(generation || "")
          || !Number.isSafeInteger(number) || number <= 0) return null;
      return JSON.stringify([token, generation, number]);
    };
    const trim = (collection, maximum) => {
      while (collection.size > maximum) collection.delete(collection.keys().next().value);
    };
    return Object.freeze({
      notice(revision, trigger = "sse") {
        const key = identity(revision);
        if (!key || global.document?.hidden || notices.has(key)) return;
        notices.set(key, {at: now(), trigger: trigger === "poll" ? "poll" : "sse"});
        trim(notices, 16);
      },
      applied({revision, action, market, sessionDate, signalKey, viewEvidence = "status_mode_snapshot", updatePhase = "revision_change", entryCounts = null, stillCurrent = () => true}) {
        const key = identity(revision);
        if (!key || global.document?.hidden || typeof global.requestAnimationFrame !== "function"
            || !/^[a-f0-9]{32}$/.test(signalKey || "")) return false;
        const sampleKey = JSON.stringify([key, action, market, sessionDate, signalKey]);
        if (recorded.has(sampleKey) || pending.has(sampleKey) || pending.size >= 128) return false;
        pending.add(sampleKey);
        const appliedAt = now(), notice = notices.get(key), visible = visibilityGeneration;
        global.requestAnimationFrame(() => global.requestAnimationFrame(() => {
          pending.delete(sampleKey);
          if (global.document?.hidden || visible !== visibilityGeneration
              || identity(getCurrentRevision()) !== key || !stillCurrent()) return;
          recorded.add(sampleKey); trim(recorded, 128);
          const paintedAt = now();
          recordPerformanceMetric({kind: "render", action, eventType: "revision_applied",
            durationMs: paintedAt - (notice?.at ?? appliedAt), applyToPaintMs: paintedAt - appliedAt,
            noticeToApplyMs: notice ? appliedAt - notice.at : null,
            correlation: {market, sessionDate, signalKey, viewEvidence, updatePhase, revisionToken: revision.revision_token,
              engineGeneration: revision.engine_generation, stateRevision: revision.state_revision,
              trigger: notice?.trigger || "initial_or_unmatched", ...(entryCounts || {})}});
        }));
        return true;
      },
    });
  }

  function activeInteractionContext(at = now()) {
    if (!activeInteraction || at - activeInteraction.started > INTERACTION_CONTEXT_MS) return null;
    return {...activeInteraction};
  }

  function safeElementAction(target) {
    if (!target || typeof target.closest !== "function") return null;
    if (target.closest("[data-performance-ignore]")) return null;
    const element = target.closest(
      "[data-performance-action],button,a,input,select,textarea,summary,[role='button'],[role='tab']",
    );
    if (!element) return null;
    const tag = String(element.tagName || "control").toLowerCase();
    const explicit = metricIdentifier(element.dataset?.performanceAction, "");
    if (explicit) return explicit;
    const id = metricIdentifier(element.id, "");
    if (id) return `${tag}:${id}`;
    for (const key of ["range", "filter", "series"]) {
      const value = metricIdentifier(element.dataset?.[key], "");
      if (value) return `${tag}[${key}:${value}]`;
    }
    if (tag === "a") {
      try {
        const path = new global.URL(element.href, global.location?.href).pathname;
        return `navigate:${metricPath(path)}`;
      } catch (_error) { return "navigate"; }
    }
    const name = metricIdentifier(element.getAttribute?.("name"), "");
    return name ? `${tag}[name:${name}]` : tag;
  }

  function eventInputDelay(event, receivedAt) {
    const timestamp = Number(event?.timeStamp);
    if (!Number.isFinite(timestamp)) return null;
    if (Math.abs(timestamp - receivedAt) < 60000) {
      return metricNumber(Math.max(0, receivedAt - timestamp), 60000);
    }
    const timeOrigin = Number(global.performance?.timeOrigin);
    if (Number.isFinite(timeOrigin) && Math.abs(timestamp - timeOrigin - receivedAt) < 60000) {
      return metricNumber(Math.max(0, receivedAt - (timestamp - timeOrigin)), 60000);
    }
    return null;
  }

  function beginInteractionMeasurement(event, {debounced = false} = {}) {
    const action = safeElementAction(event?.target);
    if (!action) return;
    const started = now();
    const context = {
      id: ++interactionSequence,
      action,
      eventType: debounced ? "input_settle" : String(event.type || "interaction"),
      started,
      inputDelayMs: eventInputDelay(event, started),
    };
    activeInteraction = context;
    const finish = () => afterNextPaint(() => appendPerformanceMetric({
      observedAt: Date.now(),
      route: currentRoute(),
      kind: "interaction",
      action: context.action,
      eventType: context.eventType,
      durationMs: now() - context.started,
      inputDelayMs: context.inputDelayMs,
      viewportWidth: global.innerWidth,
      viewportHeight: global.innerHeight,
    }));
    if (!debounced) {
      finish();
      return;
    }
    const prior = pendingInputMeasurements.get(event.target);
    if (prior) global.clearTimeout(prior);
    const timer = global.setTimeout(() => {
      pendingInputMeasurements.delete(event.target);
      finish();
    }, 200);
    pendingInputMeasurements.set(event.target, timer);
  }

  function installInteractionMeasurements() {
    if (!global.document?.addEventListener) return;
    global.document.addEventListener("click", (event) => beginInteractionMeasurement(event), true);
    global.document.addEventListener("keydown", (event) => {
      if (["Enter", " ", "Escape"].includes(event.key)) beginInteractionMeasurement(event);
    }, true);
    global.document.addEventListener("change", (event) => {
      const prior = pendingInputMeasurements.get(event.target);
      if (prior) {
        global.clearTimeout(prior);
        pendingInputMeasurements.delete(event.target);
      }
      beginInteractionMeasurement(event);
    }, true);
    global.document.addEventListener("input", (event) => {
      beginInteractionMeasurement(event, {debounced: true});
    }, true);
  }

  function installPageLoadMeasurement() {
    if (!global.performance) return;
    let lastLcp = null;
    let observer = null;
    try {
      if (typeof global.PerformanceObserver === "function") {
        observer = new global.PerformanceObserver((list) => {
          const entries = list.getEntries();
          if (entries.length) lastLcp = entries.at(-1).startTime;
        });
        observer.observe({type: "largest-contentful-paint", buffered: true});
      }
    } catch (_error) { observer = null; }
    let recorded = false;
    const record = () => {
      if (recorded) return;
      recorded = true;
      afterNextPaint(() => {
        const navigation = global.performance.getEntriesByType?.("navigation")?.[0];
        const fcp = global.performance.getEntriesByName?.("first-contentful-paint")?.[0];
        const loadMs = metricNumber(navigation?.loadEventEnd || now());
        appendPerformanceMetric({
          observedAt: Date.now(),
          route: currentRoute(),
          kind: "page_load",
          action: "page_load",
          durationMs: loadMs,
          domContentLoadedMs: navigation?.domContentLoadedEventEnd,
          loadMs,
          fcpMs: fcp?.startTime,
          lcpMs: lastLcp,
          paintMs: lastLcp ?? fcp?.startTime ?? loadMs,
          viewportWidth: global.innerWidth,
          viewportHeight: global.innerHeight,
        });
        observer?.disconnect();
      });
    };
    if (global.document?.readyState === "complete") global.setTimeout(record, 0);
    else global.addEventListener?.("load", record, {once: true});
  }

  function byId(id) {
    return global.document?.getElementById(String(id)) || null;
  }

  function finiteNumber(value, fallback = null) {
    if (value == null || value === "") return fallback;
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : fallback;
  }

  function numberFormatter(options = {}) {
    const key = JSON.stringify(options);
    if (!formatterCache.has(key)) {
      formatterCache.set(key, new Intl.NumberFormat(LOCALE, options));
    }
    return formatterCache.get(key);
  }

  function formatNumber(value, options = {}) {
    const parsed = finiteNumber(value);
    if (parsed == null) return options.fallback ?? "—";
    const {fallback: _fallback, normalizeTiny = true, ...intlOptions} = options;
    const maximumFractionDigits = Math.min(2, Math.max(0, Number(
      intlOptions.maximumFractionDigits ?? 2,
    )));
    const normalized = normalizeTiny && Math.abs(parsed) < 0.005 ? 0 : parsed;
    return numberFormatter({...intlOptions, maximumFractionDigits}).format(normalized);
  }

  function formatBytes(value, options = {}) {
    const parsed = finiteNumber(value);
    if (parsed == null) return options.fallback ?? "—";
    const sign = parsed < 0 ? "−" : options.showPositive && parsed > 0 ? "+" : "";
    let amount = Math.abs(parsed);
    let unit = 0;
    while (amount >= 1024 && unit < BYTE_UNITS.length - 1) {
      amount /= 1024;
      unit += 1;
    }
    const maximumFractionDigits = options.maximumFractionDigits
      ?? (amount >= 100 ? 0 : amount >= 10 ? 1 : 2);
    return `${sign}${formatNumber(amount, {maximumFractionDigits})} ${BYTE_UNITS[unit]}`;
  }

  function formatAge(seconds, options = {}) {
    const value = finiteNumber(seconds);
    const emptyLabel = options.emptyLabel ?? "無更新時間";
    if (value == null) return emptyLabel;
    const normalized = Math.max(0, value);
    const suffix = options.suffix === false ? "" : "前";
    if (normalized < 60) return `${Math.round(normalized)} 秒${suffix}`;
    if (normalized < 3600) return `${Math.round(normalized / 60)} 分鐘${suffix}`;
    if (normalized < 86400) return `${formatNumber(normalized / 3600, {maximumFractionDigits: options.hourDigits ?? 1})} 小時${suffix}`;
    return `${formatNumber(normalized / 86400, {maximumFractionDigits: options.dayDigits ?? 1})} 天${suffix}`;
  }

  function escapeHtml(value, fallback = "—") {
    return String(value ?? fallback).replace(/[&<>"']/g, (character) => HTML_ESCAPE[character]);
  }

  function setText(target, value, fallback = "—") {
    const node = typeof target === "string" ? byId(target) : target;
    if (!node) return false;
    const next = value == null || value === "" ? fallback : String(value);
    if (node.textContent === next) return false;
    node.textContent = next;
    return true;
  }

  /* Callers must escape every user/source string before passing markup here. */
  function setTrustedHtml(target, markup) {
    const node = typeof target === "string" ? byId(target) : target;
    if (!node) return false;
    const next = String(markup ?? "");
    if (trustedHtmlCache.get(node) === next) return false;
    node.innerHTML = next;
    trustedHtmlCache.set(node, next);
    return true;
  }

  function sameOriginUrl(input) {
    if (!global.location || typeof global.URL !== "function") {
      return input;
    }
    const target = typeof input === "string" || input instanceof global.URL
      ? input : typeof global.Request === "function" && input instanceof global.Request ? input.url : null;
    if (target === null) throw new TypeError("Unsupported dashboard request URL");
    const resolved = new global.URL(target, global.location.href);
    if (resolved.origin !== global.location.origin || !["http:", "https:"].includes(resolved.protocol)) {
      throw new TypeError("Public dashboard requests must stay on the same origin");
    }
    return input;
  }

  async function fetchWithTimeout(input, options = {}) {
    const {
      timeoutMs = DEFAULT_TIMEOUT_MS,
      signal: upstreamSignal,
      ...requestOptions
    } = options;
    const resolvedTimeout = finiteNumber(timeoutMs, DEFAULT_TIMEOUT_MS);
    if (resolvedTimeout <= 0 || resolvedTimeout > 120000) {
      throw new RangeError("timeoutMs must be between 1 and 120000 milliseconds");
    }
    sameOriginUrl(input);
    const controller = new AbortController();
    const started = now();
    const route = currentRoute();
    const requestPath = global.location
      ? new global.URL(typeof input === "string" ? input : input.url || input.href, global.location.href).pathname
      : metricPath(input);
    const interaction = activeInteractionContext(started);
    let response = null, complete = false;
    let headersAt = null, bodyAt = null, parseMs = 0, serverMs = null;
    const finish = (outcome = "ok") => {
      if (complete) return;
      complete = true;
      global.clearTimeout(timer);
      upstreamSignal?.removeEventListener("abort", forwardAbort);
      if (response) responseLifetimes.delete(response);
      const ended = now();
      const requestTiming = Object.freeze({
        path: requestPath,
        status: response?.status ?? null, outcome,
        headersMs: headersAt == null ? null : headersAt - started,
        bodyMs: bodyAt == null || headersAt == null ? null : bodyAt - headersAt,
        parseMs, serverMs, totalMs: ended - started,
      });
      requestTimings.push(requestTiming);
      if (requestTimings.length > 128) requestTimings.shift();
      const persistentMetric = {
        observedAt: Date.now(), route, kind: "api",
        action: interaction?.action || "automatic",
        eventType: interaction?.eventType || "automatic",
        requestPath,
        status: response?.status ?? null,
        outcome,
        headersMs: requestTiming.headersMs,
        bodyMs: requestTiming.bodyMs,
        parseMs,
        serverMs,
        durationMs: requestTiming.totalMs,
        viewportWidth: global.innerWidth,
        viewportHeight: global.innerHeight,
      };
      if (outcome === "ok") {
        afterNextPaint(() => appendPerformanceMetric({
          ...persistentMetric,
          paintMs: now() - started,
        }));
      } else {
        appendPerformanceMetric(persistentMetric);
      }
    };
    const abort = (reason) => { controller.abort(reason); finish(reason?.name || "aborted"); };
    const forwardAbort = () => abort(upstreamSignal?.reason);
    const timer = global.setTimeout(
      () => abort(new DOMException("Request timed out", "TimeoutError")),
      resolvedTimeout,
    );
    if (upstreamSignal?.aborted) forwardAbort();
    else upstreamSignal?.addEventListener("abort", forwardAbort, {once: true});
    try {
      response = await global.fetch(input, {
        ...requestOptions,
        credentials: "same-origin",
        redirect: "error",
        signal: controller.signal,
      });
      headersAt = now();
      const serverTiming = String(response.headers?.get?.("Server-Timing") || "");
      const appDuration = serverTiming.match(/(?:^|,)\s*app;dur=([0-9.]+)/i);
      serverMs = appDuration ? finiteNumber(appDuration[1]) : null;
      // A 304 has no response body. Conditional readers correctly retain
      // their existing representation without calling readText/JsonResponse.
      // Finish here, otherwise every successful unchanged poll leaks its
      // cancellation listener and is later misreported as a timeout.
      if (response.status === 304) {
        bodyAt = headersAt;
        finish("ok");
        return response;
      }
      // fetch resolves at headers, not at the end of the body. Keep both the
      // timeout and caller cancellation alive through JSON/text consumption.
      responseLifetimes.set(response, {
        finish, abort, bodyRead() { bodyAt = now(); },
        parsed(ms) { parseMs = ms; },
      });
      return response;
    } catch (error) {
      finish(error?.name || "error");
      throw error;
    }
  }

  function cancelResponse(response) {
    responseLifetimes.get(response)?.abort(new DOMException("Response not needed", "AbortError"));
  }

  async function readTextResponse(response) {
    const lifetime = responseLifetimes.get(response);
    try {
      const text = await response.text();
      lifetime?.bodyRead();
      // A conditional GET has no JSON body to parse; its retained local
      // representation is a successful refresh, not an HTTP failure.
      lifetime?.finish(response.ok || response.status === 304 ? "ok" : "http_error");
      return text;
    } catch (error) {
      lifetime?.finish(error?.name || "error");
      throw error;
    }
  }

  function performanceSnapshot() {
    return requestTimings.map((row) => ({...row}));
  }

  function validateJsonRoot(payload, expectedRoot = null) {
    if (![null, "object", "array"].includes(expectedRoot)) {
      throw new TypeError("expectedRoot must be object, array, or null");
    }
    if (expectedRoot === "object" && (payload === null || typeof payload !== "object" || Array.isArray(payload))) {
      throw new TypeError("Dashboard API response root must be an object");
    }
    if (expectedRoot === "array" && !Array.isArray(payload)) {
      throw new TypeError("Dashboard API response root must be an array");
    }
    return payload;
  }

  async function readJsonResponse(response, {expectedRoot = null} = {}) {
    if (!response || typeof response.json !== "function") {
      throw new TypeError("Dashboard API response is not a Response-like object");
    }
    const lifetime = responseLifetimes.get(response);
    try {
      let payload;
      if (typeof response.text === "function") {
        const text = await response.text();
        lifetime?.bodyRead();
        const parseStarted = now();
        try { payload = JSON.parse(text); }
        finally { lifetime?.parsed(now() - parseStarted); }
      } else {
        payload = await response.json();
        lifetime?.bodyRead();
      }
      if (!response.ok) {
        const message = payload && typeof payload === "object" && !Array.isArray(payload)
          ? payload.error : null;
        throw new Error(message || `HTTP ${response.status}`);
      }
      const result = validateJsonRoot(payload, expectedRoot);
      lifetime?.finish();
      return result;
    } catch (error) {
      lifetime?.finish(response.ok ? error?.name || "error" : "http_error");
      throw error;
    }
  }

  async function fetchJson(input, options = {}) {
    const {expectedRoot = null, ...requestOptions} = options;
    const response = await fetchWithTimeout(input, requestOptions);
    return readJsonResponse(response, {expectedRoot});
  }

  function createFetch({timeoutMs = DEFAULT_TIMEOUT_MS} = {}) {
    return (input, options = {}) => fetchWithTimeout(input, {
      ...options,
      timeoutMs: options.timeoutMs ?? timeoutMs,
    });
  }

  function createJsonFetcher({timeoutMs = DEFAULT_TIMEOUT_MS, ...defaults} = {}) {
    return (input, options = {}) => fetchJson(input, {
      ...defaults,
      ...options,
      timeoutMs: options.timeoutMs ?? timeoutMs,
    });
  }

  function createLatestRequest() {
    let sequence = 0;
    let controller = null;
    return Object.freeze({
      begin() {
        controller?.abort();
        controller = new AbortController();
        const activeController = controller;
        const activeSequence = ++sequence;
        return Object.freeze({
          signal: activeController.signal,
          isCurrent: () => activeSequence === sequence && controller === activeController,
          finish() {
            if (controller === activeController) controller = null;
          },
        });
      },
      abort() {
        sequence += 1;
        controller?.abort();
        controller = null;
      },
    });
  }

  // Visibility is a rendering boundary, not a different data/progress model.
  // Share event handling; closed disclosures must not count as visible merely
  // because IntersectionObserver still has an old intersection entry.
  const visibilityChecks = new Set();
  let visibilityEventsInstalled = false;
  let visibilityCheckQueued = false;

  function isElementVisible(target, {marginPx = 0} = {}) {
    const node = typeof target === "string" ? byId(target) : target;
    if (!node || global.document?.hidden || global.document?.readyState === "loading"
        || node.closest?.("details:not([open]), [hidden]")
        || !node.getClientRects?.().length) return false;
    const rect = node.getBoundingClientRect();
    const height = global.innerHeight || global.document?.documentElement?.clientHeight || 0;
    const width = global.innerWidth || global.document?.documentElement?.clientWidth || 0;
    return rect.bottom > -marginPx && rect.top < height + marginPx
      && rect.right > -marginPx && rect.left < width + marginPx;
  }

  function queueVisibilityChecks() {
    if (visibilityCheckQueued) return;
    visibilityCheckQueued = true;
    let completed = false, frameId = null, fallbackId = null;
    const check = () => {
      if (completed) return;
      completed = true;
      if (fallbackId !== null) global.clearTimeout?.(fallbackId);
      if (frameId !== null) global.cancelAnimationFrame?.(frameId);
      visibilityCheckQueued = false;
      for (const update of visibilityChecks) {
        try { update(); }
        catch { global.console?.error?.("Dashboard visibility callback failed"); }
      }
    };
    if (global.requestAnimationFrame) {
      // A suspended compositor must not strand a revealed section forever.
      // This only rechecks real visibility; it is NOT a paint observation.
      fallbackId = global.setTimeout?.(check, 100) ?? null;
      frameId = global.requestAnimationFrame(check);
    }
    else Promise.resolve().then(check);
  }

  function observeVisibility(target, onChange, {marginPx = 0} = {}) {
    const node = typeof target === "string" ? byId(target) : target;
    if (!node || typeof onChange !== "function") throw new TypeError("Invalid visibility observer");
    let visible = null;
    const update = () => {
      const next = isElementVisible(node, {marginPx});
      if (next !== visible) { visible = next; onChange(next); }
    };
    visibilityChecks.add(update);
    if (!visibilityEventsInstalled) {
      visibilityEventsInstalled = true;
      for (const name of ["toggle", "acquisition:reveal", "visibilitychange", "DOMContentLoaded"]) {
        global.document?.addEventListener(name, queueVisibilityChecks, true);
      }
      global.addEventListener?.("resize", queueVisibilityChecks, {passive: true});
      // IntersectionObserver does not track a display:none ancestor in some
      // browsers. The cheap, frame-coalesced fallback also covers no-IO clients.
      global.addEventListener?.("scroll", queueVisibilityChecks, {passive: true});
    }
    const observer = typeof global.IntersectionObserver === "function"
      ? new global.IntersectionObserver(update, {rootMargin: `${marginPx}px`}) : null;
    observer?.observe(node);
    update();
    return Object.freeze({
      isVisible: () => isElementVisible(node, {marginPx}),
      dispose() { visibilityChecks.delete(update); observer?.disconnect(); },
    });
  }

  function createDeferredRenderer(target, render) {
    let pending = null;
    const flush = () => {
      if (!pending || !isElementVisible(target)) return;
      const args = pending;
      pending = null;
      render(...args);
    };
    const observer = observeVisibility(target, (visible) => { if (visible) flush(); });
    const deferred = (...args) => { pending = args; flush(); };
    deferred.dispose = () => { pending = null; observer.dispose(); };
    return deferred;
  }

  function svgElement(name, attributes = {}) {
    if (!global.document) return null;
    const node = global.document.createElementNS("http://www.w3.org/2000/svg", String(name));
    for (const [key, value] of Object.entries(attributes)) {
      node.setAttribute(key, String(value));
    }
    return node;
  }

  function dashboardHref(item) {
    return item.slug ? `/${item.slug}/` : "/";
  }

  function isOwnerView() {
    return global.document?.querySelector?.('meta[name="stockagent-audience"]')?.getAttribute("content") === "owner";
  }

  function canViewAllPages() {
    const audience = global.document?.querySelector?.('meta[name="stockagent-audience"]')?.getAttribute("content");
    return audience === "owner" || audience === "member";
  }

  function navigationItems() {
    return NAV_ITEMS.filter((item) => canViewAllPages()
      || ["overview", "tw-day-trade", "tw-overnight"].includes(item.id));
  }

  function stockResearchHref(symbol, {date, mode, key, view = "opening"} = {}) {
    if (global.document?.querySelector?.('meta[name="stockagent-stock-research"]')?.getAttribute("content") !== "v1") return "";
    const code = typeof symbol === "string" ? symbol.replace(/\.TW(?:O)?$/, "") : "";
    if (!/^\d{4,6}[A-Z]?$/.test(code)) return "";
    const query = new URLSearchParams({symbol: code});
    const dated = typeof date === "string" && /^\d{4}-\d{2}-\d{2}$/.test(date);
    if (dated) query.set("date", date);
    if (["close", "preopen", "futures_preopen", "ledger"].includes(view)) query.set("view", view);
    if (dated && typeof mode === "string" && /^[\w-]{1,100}$/.test(mode)) {
      query.set("mode", mode);
      if (typeof key === "string" && /^[a-f0-9]{32}$/.test(key)) query.set("signal", key);
    }
    return `/tw-day-trade/stock/?${query}`;
  }

  // Disclosure preferences belong to a page, not to its most recent
  // payload or to the DOM node it happened to render this time.
  const disclosures = (() => {
    const doc = global.document;
    const scope = (global.location?.pathname || "/").replace(/\/index\.html$/, "/")
      .replace(/^\/data-monitor\/providers\/[^/]+\/?$/, "/data-monitor/providers/")
      .replace(/\/+$/, "") || "/";
    const storageKey = "stockagent.disclosures.v1:" + scope;
    const selector = "details[data-disclosure-key],details[id]";
    const bound = new WeakMap();
    const subscribers = new Map();
    const maxEntries = 8192;
    const maxText = 512 * 1024;
    const validKey = key => typeof key === "string" && key.length > 0 && key.length <= 512 && !/[\u0000-\u001f\u007f]/.test(key);
    const validValue = value => typeof value === "boolean"
      || typeof value === "string" && /^[A-Za-z0-9_.:/=%+-]{1,192}$/.test(value);
    function read() {
      try {
        const raw = global.localStorage?.getItem(storageKey);
        if (!raw || raw.length > maxText) return new Map();
        const body = JSON.parse(raw);
        if (body?.version !== 1 || !Array.isArray(body.entries)) return new Map();
        return new Map(body.entries.slice(-maxEntries).filter(row => Array.isArray(row) && row.length === 2
          && validKey(row[0]) && validValue(row[1])));
      } catch { return null; }
    }
    let values = read() || new Map();
    let localFallback = false;
    const get = (key, fallback = false, from = values) => {
      const saved = from.get(key);
      if (saved !== undefined) return saved;
      const slash = key.indexOf("/");
      return slash > 0 ? from.get("@" + key.slice(0, slash)) ?? fallback : fallback;
    };
    function visit(root, fn) {
      if (root?.matches?.(selector)) fn(root);
      for (const el of root?.querySelectorAll?.(selector) || []) fn(el);
    }
    function sync(before, force = false) {
      visit(doc, el => {
        const value = bound.get(el);
        if (!value) return;
        const open = get(value.key, value.fallback) === true;
        if (force || open !== (get(value.key, value.fallback, before) === true)) el.open = open;
      });
      for (const [key, callbacks] of subscribers) {
        if (force || get(key, null) !== get(key, null, before)) {
          for (const fn of callbacks) fn(get(key, null));
        }
      }
    }
    function commit(change, synchronize = false) {
      const before = values;
      const next = (!localFallback && read()) || new Map(values);
      change(next);
      while (next.size > maxEntries) next.delete(next.keys().next().value);
      let raw = JSON.stringify({version: 1, entries: [...next]});
      // Prune in blocks only for unusually large local collections; don't
      // grow synchronous storage writes with every data row rendered.
      while (raw.length > maxText) {
        for (let i = 0; i < 128 && next.size; i++) next.delete(next.keys().next().value);
        raw = JSON.stringify({version: 1, entries: [...next]});
      }
      values = next;
      try {
        if (!global.localStorage) throw new Error("storage unavailable");
        global.localStorage.setItem(storageKey, raw);
        localFallback = false;
      } catch { localFallback = true; }
      if (synchronize) sync(before);
    }
    function set(key, value) {
      if (!validKey(key) || key.startsWith("@") || (value !== null && !validValue(value))) return;
      commit(next => {
        next.delete(key);
        if (value !== null) next.set(key, value);
      });
    }
    function bind(el, key, fallback) {
      if (el?.tagName !== "DETAILS") return el;
      key ??= el.dataset.disclosureKey || el.id;
      fallback ??= el.open;
      if (!validKey(key) || key.startsWith("@")) return el;
      const was = bound.get(el);
      if (was?.key === key && was.fallback === fallback) return el;
      el.dataset.disclosureKey = key;
      bound.set(el, {key, fallback: fallback === true});
      el.open = get(key, fallback) === true;
      return el;
    }
    function restore(root = doc) {
      visit(root, el => { if (!bound.has(el)) bind(el); });
    }
    function setGroup(group, open) {
      if (!/^[a-z][a-z0-9-]{0,31}$/.test(group) || typeof open !== "boolean") return;
      const prefix = group + "/";
      commit(next => {
        for (const key of next.keys()) if (key.startsWith(prefix)) next.delete(key);
        next.set("@" + group, open);
      }, true);
      // Bulk is explicit: undo any temporary reveals even if the saved
      // preferences already equalled the chosen group setting.
      visit(doc, el => { if (bound.get(el)?.key.startsWith(prefix)) el.open = open; });
    }
    function migrateResearch(legacyKey) {
      if ([...values.keys()].some(k => k === "@read" || k.startsWith("read/"))) return;
      try {
        const raw = global.sessionStorage?.getItem(legacyKey);
        if (!raw || raw.length > maxText) return;
        const old = JSON.parse(raw);
        if (typeof old?.base !== "boolean" || !Array.isArray(old.exceptions)) return;
        commit(next => {
          if ([...next.keys()].some(k => k === "@read" || k.startsWith("read/"))) return;
          next.set("@read", old.base);
          for (const row of old.exceptions.slice(-maxEntries + 1)) {
            const key = "read/" + (row?.[0] === "main/快速選股" ? "stock-examples" : row?.[0]);
            if (Array.isArray(row) && typeof row[0] === "string" && validKey(key) && typeof row[1] === "boolean") next.set(key, row[1]);
          }
        }, true);
      } catch { /* the new browser preference is independent of the old tab */ }
    }
    function reveal(target, {initial = false} = {}) {
      const el = typeof target === "string" ? doc?.getElementById(target.replace(/^#/, "")) : target;
      if (!el) return null;
      const restoring = initial && global.performance?.getEntriesByType?.("navigation")[0]?.type === "reload";
      const ancestors = [];
      for (let node = el; node; node = node.parentElement) {
        if (node.tagName === "DETAILS") {
          if (!bound.has(node)) bind(node);
          const record = bound.get(node);
          if (restoring && record && get(record.key, null) === false) return null;
          ancestors.push(node);
        }
      }
      for (const node of ancestors) node.open = true;
      return el;
    }
    function subscribe(key, callback) {
      if (!subscribers.has(key)) subscribers.set(key, new Set());
      const listeners = subscribers.get(key);
      listeners.add(callback);
      return () => {
        listeners.delete(callback);
        if (!listeners.size) subscribers.delete(key);
      };
    }
    // The native summary generates the same trusted click for touch, mouse
    // and keyboard activation. Save that choice synchronously: native "toggle"
    // is deferred, also fires during restoration, and is not user intent.
    doc?.addEventListener?.("click", event => {
      if (!event.isTrusted || event.defaultPrevented || event.button !== 0) return;
      const summary = event.target?.closest?.("summary");
      const el = summary?.parentElement;
      if (!el?.matches?.(selector) || el.querySelector(":scope > summary") !== summary) return;
      const interactive = event.target.closest("a[href], button, input, select, textarea, label, [contenteditable], [role='button'], [role='link']");
      if (interactive && interactive !== summary && summary.contains(interactive)) return;
      if (!bound.has(el)) bind(el);
      const key = bound.get(el)?.key;
      if (!key) return;
      event.preventDefault();
      el.open = !el.open;
      set(key, el.open);
    });
    function restoreExternal(force = false) {
      if (localFallback) return;
      const next = read();
      if (!next) return;
      const before = values;
      values = next;
      sync(before, force);
    }
    global.addEventListener?.("storage", event => {
      if (event.key === storageKey || event.key === null) restoreExternal();
    });
    global.addEventListener?.("pageshow", event => { if (event.persisted) restoreExternal(true); });
    return Object.freeze({bind, get, set, setGroup, restore, reveal, subscribe, migrateResearch});
  })();

  function mountNavigation(target) {
    if (!target || target.dataset.dashboardNavMounted === "true") return target;
    const current = global.location?.pathname?.startsWith("/tw-overnight/")
      ? "tw-overnight"
      : String(target.dataset.dashboardNav || "overview");
    if (!NAV_ITEMS.some((item) => item.id === current)) {
      throw new TypeError(`Unknown public dashboard id: ${current}`);
    }
    const fragment = global.document.createDocumentFragment();
    for (const item of navigationItems()) {
      const link = global.document.createElement("a");
      link.href = dashboardHref(item);
      link.textContent = item.label;
      if (item.id === current) link.setAttribute("aria-current", "page");
      fragment.append(link);
    }
    target.replaceChildren(fragment);
    target.dataset.dashboardNavMounted = "true";
    const menuKey = "navigation/menu";
    target.dataset.expanded = String(disclosures.get(menuKey) === true);
    if (global.document?.documentElement) {
      global.document.documentElement.dataset.dashboardPage = current;
    }
    const header = target.parentElement;
    if (header?.insertBefore && header?.querySelector) {
      const menuId = `dashboard-menu-${current}`;
      target.id ||= menuId;
      let toggle = header.querySelector(".dashboard-nav-toggle");
      if (!toggle) {
        toggle = global.document.createElement("button");
        toggle.type = "button";
        toggle.className = "dashboard-nav-toggle";
        toggle.textContent = "面板選單";
        toggle.setAttribute("aria-controls", target.id);
        toggle.setAttribute("aria-expanded", target.dataset.expanded);
        header.insertBefore(toggle, target);
        const setExpanded = (expanded, remember = false) => {
          target.dataset.expanded = String(Boolean(expanded));
          toggle.setAttribute("aria-expanded", String(Boolean(expanded)));
          if (remember) disclosures.set(menuKey, Boolean(expanded));
        };
        disclosures.subscribe(menuKey, value => setExpanded(value === true));
        toggle.addEventListener("click", () => {
          setExpanded(target.dataset.expanded !== "true", true);
        });
        target.addEventListener("click", (event) => {
          if (event.target?.closest?.("a")) setExpanded(false);
        });
        header.addEventListener("keydown", (event) => {
          if (event.key !== "Escape" || target.dataset.expanded !== "true") return;
          setExpanded(false, true);
          toggle.focus();
        });
      }
    }
    return target;
  }

  function mountNavigations(root = global.document) {
    if (!root?.querySelectorAll) return 0;
    const targets = [...root.querySelectorAll("nav[data-dashboard-nav]")];
    if (stockResearchHref("2330") && !global.location?.pathname?.startsWith("/tw-overnight/")) {
      for (const item of root.querySelectorAll("[data-stock-research-link]")) item.hidden = false;
    }
    targets.forEach(mountNavigation);
    if (global.document?.documentElement) {
      global.document.documentElement.dataset.dashboardCore = "ready";
    }
    return targets.length;
  }

  function responsiveTableEligible(table) {
    if (!table?.closest || !table?.classList) return false;
    if (table.dataset?.responsive === "scroll") return false;
    if (table.closest("#source-list") || table.classList.contains("strategy-table")) return false;
    return Boolean(table.closest(".table-scroll,.table-wrap"));
  }

  function enhanceResponsiveTable(table, affectedRows = null) {
    // A scrollable table needs a named keyboard focus target even when its
    // columns are not eligible for card reflow. Dynamic tables share this path.
    const region = table?.closest?.(".table-scroll,.table-wrap");
    if (region?.setAttribute) {
      if (!region.hasAttribute("tabindex")) region.setAttribute("tabindex", "0");
      if (!region.hasAttribute("role")) region.setAttribute("role", "region");
      if (!region.hasAttribute("aria-label") && !region.hasAttribute("aria-labelledby")) {
        const caption = table.querySelector("caption")?.textContent?.trim();
        region.setAttribute("aria-label", caption || "表格明細，可捲動");
      }
    }
    if (!responsiveTableEligible(table)) return false;
    const headers = [...table.querySelectorAll("thead th")]
      .map((cell) => String(cell.textContent || "").trim());
    if (!headers.length) return false;
    if (!table.classList.contains("dashboard-responsive-table")) {
      table.classList.add("dashboard-responsive-table");
    }
    for (const row of affectedRows ?? table.querySelectorAll("tbody tr")) {
      const cells = [...row.children].filter((cell) => cell.tagName === "TD");
      if (cells.length !== headers.length) continue;
      cells.forEach((cell, index) => {
        const label = headers[index] || `欄位 ${index + 1}`;
        if (cell.getAttribute("data-label") !== label) cell.setAttribute("data-label", label);
      });
    }
    return true;
  }

  function enhanceResponsiveTables(root = global.document) {
    if (!root?.querySelectorAll) return 0;
    const tables = root.matches?.("table") ? [root] : [...root.querySelectorAll("table")];
    return tables.reduce((count, table) => count + Number(enhanceResponsiveTable(table)), 0);
  }

  function observeResponsiveTables() {
    if (!global.MutationObserver || !global.document?.body) return null;
    const observer = new global.MutationObserver((records) => {
      const tables = new Map();
      const queue = (table, row = null) => {
        if (!table || row?.closest?.("thead,tfoot")) return;
        if (!row) tables.set(table, null);
        else if (!tables.has(table)) tables.set(table, new Set([row]));
        else tables.get(table)?.add(row);
      };
      for (const record of records) {
        const target = record.target?.nodeType === 3 ? record.target.parentElement : record.target;
        const owner = target?.closest?.("table");
        if (owner) {
          if (target === owner || target.closest?.("thead")) queue(owner);
          else {
            const row = target.closest?.("tr");
            if (row) queue(owner, row);
          }
        }
        for (const node of record.addedNodes || []) {
          if (node.nodeType !== 1) continue;
          if (node.isConnected) disclosures.restore(node);
          if (node.matches?.("table")) queue(node);
          const closest = node.closest?.("table");
          if (closest) {
            if (node.closest?.("thead")) queue(closest);
            else {
              const row = node.closest?.("tr");
              if (row) queue(closest, row);
              else for (const addedRow of node.querySelectorAll?.("tr") || []) queue(closest, addedRow);
            }
          }
          for (const table of node.querySelectorAll?.("table") || []) queue(table);
        }
      }
      tables.forEach((rows, table) => enhanceResponsiveTable(table, rows));
    });
    observer.observe(global.document.body, {childList: true, characterData: true, subtree: true});
    return observer;
  }

  function scheduleRefresh(callback, options = {}) {
    if (typeof callback !== "function") throw new TypeError("callback must be a function");
    const intervalMs = finiteNumber(options.intervalMs);
    if (intervalMs == null || intervalMs < 250) {
      throw new RangeError("intervalMs must be at least 250 milliseconds");
    }
    let disposed = false, pending = null, inFlight = false, visibleRefreshQueued = false;
    let timer = null, lastStartedAt = null;
    const cadenceFromLastStart = options.cadenceFromLastStart === true;
    const scheduleNext = () => {
      if (timer !== null) global.clearTimeout(timer);
      timer = global.setTimeout(() => {
        timer = null;
        if (disposed || (options.pauseWhenHidden !== false && global.document?.hidden)) return;
        if (inFlight) visibleRefreshQueued = true;
        else run();
      }, intervalMs);
    };
    const run = () => {
      if (disposed || (options.pauseWhenHidden !== false && global.document?.hidden)) return;
      if (inFlight) return pending;
      inFlight = true;
      lastStartedAt = now();
      if (cadenceFromLastStart) scheduleNext();
      let result;
      try { result = callback(); }
      catch (error) { result = Promise.reject(error); }
      pending = Promise.resolve(result).catch((error) => options.onError?.(error)).finally(() => {
        inFlight = false;
        pending = null;
        if (visibleRefreshQueued) {
          visibleRefreshQueued = false;
          run();
        }
      });
      return pending;
    };
    const visibilityHandler = () => {
      if (!global.document.hidden && options.refreshOnVisible !== false) {
        if (options.refreshOnVisible === "overdue" && lastStartedAt !== null
            && now() - lastStartedAt < intervalMs) return;
        if (inFlight) visibleRefreshQueued = true;
        else run();
      }
    };
    if (!cadenceFromLastStart) timer = global.setInterval(run, intervalMs);
    global.document?.addEventListener("visibilitychange", visibilityHandler);
    if (options.immediate !== false) run();
    if (cadenceFromLastStart && timer === null) scheduleNext();
    return Object.freeze({
      run,
      dispose() {
        if (disposed) return;
        disposed = true;
        visibleRefreshQueued = false;
        if (cadenceFromLastStart) global.clearTimeout(timer);
        else global.clearInterval(timer);
        global.document?.removeEventListener("visibilitychange", visibilityHandler);
      },
    });
  }

  function subscribeRevisions(input, onRevision, fallback, {
    fallbackMs = 1000, reconcileMs = 15000, onStatus = null, reconcileOnDisconnect = false,
  } = {}) {
    sameOriginUrl(input);
    let source = null;
    let opened = false;
    let disposed = false;
    let statusRequested = false;
    let lastReconcile = 0;
    let scheduler = null;
    const disconnect = () => {
      source?.close();
      source = null;
      opened = false;
    };
    const connect = () => {
      if (disposed || global.document?.hidden || source || typeof global.EventSource !== "function") return;
      try {
        const streamUrl = statusRequested ? new global.URL(input, global.location.href) : input;
        if (statusRequested) streamUrl.searchParams.set("status", "1");
        const active = new global.EventSource(statusRequested ? streamUrl.href : streamUrl);
        source = active;
        active.onopen = () => { if (source === active) opened = true; };
        const unavailable = () => {
          if (source !== active || disposed) return;
          const wasOpen = opened;
          opened = false;
          // A real disconnect need not wait for the next interval. Only the
          // transition triggers this; repeated errors retain the normal
          // poll cadence and use its existing single in-flight owner.
          if (reconcileOnDisconnect && wasOpen && !global.document?.hidden) scheduler?.run();
        };
        active.onerror = unavailable;
        active.addEventListener("revision", (event) => {
          if (source !== active || disposed) return;
          try {
            const payload = validateJsonRoot(JSON.parse(event.data), "object");
            onRevision(payload, {transport: "sse", statusExpected: statusRequested});
            // Negotiate before opting in. Older gateways keep their ordinary
            // revision+GET flow; a static-file update cannot break their SSE.
            if (!statusRequested && typeof onStatus === "function" &&
                payload.status_stream_contract === "verified_compact_status_v1") {
              disconnect();
              statusRequested = true;
              connect();
            }
          } catch (_error) { unavailable(); }
        });
        if (typeof onStatus === "function") active.addEventListener("status", (event) => {
          if (source !== active || disposed) return;
          try {
            const payload = validateJsonRoot(JSON.parse(event.data), "object");
            onStatus(payload, {transport: "sse", receivedAt: global.performance?.now?.()});
          } catch (_error) { unavailable(); }
        });
      } catch (_error) { disconnect(); }
    };
    const poll = () => {
      connect();
      if (opened && Date.now() - lastReconcile < reconcileMs) return;
      lastReconcile = Date.now();
      return fallback();
    };
    const visibility = () => {
      if (global.document?.hidden) disconnect();
      else { connect(); lastReconcile = 0; }
    };
    global.document?.addEventListener("visibilitychange", visibility);
    global.addEventListener?.("pagehide", disconnect);
    global.addEventListener?.("pageshow", visibility);
    connect();
    scheduler = scheduleRefresh(poll, {intervalMs: fallbackMs});
    return Object.freeze({
      dispose() {
        disposed = true;
        disconnect();
        scheduler.dispose();
        global.document?.removeEventListener("visibilitychange", visibility);
        global.removeEventListener?.("pagehide", disconnect);
        global.removeEventListener?.("pageshow", visibility);
      },
    });
  }

  loadPerformanceHistory();
  installInteractionMeasurements();
  installPageLoadMeasurement();
  global.addEventListener?.("pagehide", persistPerformanceHistory);
  global.addEventListener?.("storage", (event) => {
    if (event.key !== PERFORMANCE_STORAGE_KEY) return;
    loadPerformanceHistory(event.newValue);
    if (global.document?.dispatchEvent && typeof global.CustomEvent === "function") {
      global.document.dispatchEvent(new global.CustomEvent("stockagent-performance-recorded"));
    }
  });

  const api = Object.freeze({
    version: 5,
    DEFAULT_TIMEOUT_MS,
    PERFORMANCE_SCHEMA_VERSION,
    PERFORMANCE_HISTORY_LIMIT,
    NAV_ITEMS: Object.freeze(navigationItems()),
    isOwnerView,
    canViewAllPages,
    byId,
    finiteNumber,
    formatNumber,
    formatBytes,
    formatAge,
    escapeHtml,
    setText,
    setTrustedHtml,
    fetchWithTimeout,
    validateJsonRoot,
    readJsonResponse,
    fetchJson,
    readTextResponse,
    cancelResponse,
    performanceSnapshot,
    performanceHistorySnapshot,
    clearPerformanceHistory,
    recordPerformanceMetric,
    createRevisionPaintObserver,
    createFetch,
    createJsonFetcher,
    createLatestRequest,
    isElementVisible,
    observeVisibility,
    createDeferredRenderer,
    disclosures,
    svgElement,
    mountNavigation,
    stockResearchHref,
    mountNavigations,
    enhanceResponsiveTable,
    enhanceResponsiveTables,
    scheduleRefresh,
    subscribeRevisions,
  });

  Object.defineProperty(global, "StockAgentDashboard", {
    value: api,
    configurable: false,
    enumerable: true,
    writable: false,
  });
  mountNavigations();
  disclosures.restore();
  enhanceResponsiveTables();
  observeResponsiveTables();
})(globalThis);
