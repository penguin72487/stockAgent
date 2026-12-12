"use strict";

/* Price-free hints only. Each subscriber still validates its own public DTO. */
(function installExecutionUpdates(global) {
  const CONTRACT = "tw_signal_and_execution_notification_v1";
  function validate(value) {
    const token = (x) => typeof x === "string" && /^[a-f0-9]{64}$/.test(x);
    const valuation = value?.valuation_revision;
    if (!value || value.contract !== CONTRACT || value.simulation_only !== true
        || value.production_order_possible !== false || !token(value.signal_revision)
        || !(value.execution_revision === null || token(value.execution_revision))
        || (valuation != null && (!token(valuation)
          || !/^[a-f0-9]{32}$/.test(value.valuation_engine_generation || "")
          || !Number.isSafeInteger(value.valuation_state_revision) || value.valuation_state_revision <= 0
          || !/^[a-f0-9]{16}$/.test(value.history_revision || "")))
        || value.execution_available !== (value.execution_revision !== null)
        || typeof value.server_generation !== "string" || !/^[a-f0-9]{16}$/.test(value.server_generation)
        || !Number.isSafeInteger(value.observed_monotonic_ms) || value.observed_monotonic_ms < 0
        || !(value.session_date === null || /^\d{4}-\d{2}-\d{2}$/.test(value.session_date))) {
      throw new Error("即時通知格式無法核對");
    }
    return value;
  }

  function latestTask(callback) {
    let running = null, requested = false;
    return function requestLatest() {
      requested = true;
      if (running) return running;
      running = Promise.resolve().then(async () => {
        try {
          let failure = null;
          do {
            requested = false;
            try { await callback(); failure = null; }
            catch (error) { failure = error; }
          } while (requested);
          if (failure) throw failure;
        } finally { running = null; }
      });
      return running;
    };
  }

  function createController(Dashboard, environment = global) {
    const listeners = {signals: new Set(), execution: new Set(), valuation: new Set()};
    let current = null, arrival = null, signal = null, execution = null, valuation = null, transport = null;
    let received = 0;
    function health(text) {
      const target = environment.document?.getElementById("execution-update-status");
      if (target) target.textContent = text;
    }
    function invoke(callback, notice, observed) {
      try {
        Promise.resolve(callback(notice, observed)).catch(() => health("個別即時資料更新失敗，保留已確認資料並重試"));
      } catch (_error) { health("個別即時資料更新失敗，保留已確認資料並重試"); }
    }
    function accept(value, context) {
      const notice = validate(value);
      if (current?.server_generation === notice.server_generation
          && notice.observed_monotonic_ms < current.observed_monotonic_ms) return false;
      const changedOwner = current && current.server_generation !== notice.server_generation;
      const changedSession = current && current.session_date !== notice.session_date;
      current = notice;
      arrival = Object.freeze({transport: context?.transport === "sse" ? "sse"
        : context?.transport === "poll" ? "poll" : null, received_at: new Date().toISOString()});
      received += 1;
      const changed = [];
      if (changedOwner || signal !== notice.signal_revision) {
        signal = notice.signal_revision;
        changed.push("signals");
      }
      if (notice.execution_available && (changedOwner || execution !== notice.execution_revision)) {
        execution = notice.execution_revision;
        changed.push("execution");
      }
      if (notice.valuation_revision && (changedOwner || changedSession || valuation !== notice.valuation_revision)) {
        valuation = notice.valuation_revision;
        changed.push("valuation");
      }
      health(notice.execution_available
        ? (notice.valuation_revision ? "即時接收訊號、成交及已提交分鐘估值" : "訊號／成交通知已接收；行情／權益每分鐘補查")
        : "訊號通知已接收；等待可驗證的帳本提交");
      for (const kind of changed) for (const callback of listeners[kind]) invoke(callback, notice, arrival);
      return true;
    }
    function subscribe(kind, callback) {
      if (!listeners[kind] || typeof callback !== "function") throw new TypeError("unknown update subscription");
      listeners[kind].add(callback);
      if (current && (kind === "signals"
          || (kind === "execution" && current.execution_available)
          || (kind === "valuation" && current.valuation_revision))) invoke(callback, current, arrival);
      return () => listeners[kind].delete(callback);
    }
    function start() {
      if (transport) return;
      const fetchNotice = Dashboard.createFetch({timeoutMs: 4000});
      const reconcile = async () => {
        const before = received;
        try {
          const response = await fetchNotice("api/notifications", {cache:"no-store"});
          const notice = await Dashboard.readJsonResponse(response, {expectedRoot:"object"});
          // A queued older HTTP response cannot rewind a newer SSE notice.
          if (before === received) accept(notice, {transport: "poll"});
        } catch (_error) { health("即時通知補查失敗，保留已確認資料並自動重試"); }
      };
      transport = Dashboard.subscribeRevisions("api/updates?notifications=1", accept, reconcile,
        {fallbackMs: 1000, reconcileMs: 15000, reconcileOnDisconnect: true});
    }
    return Object.freeze({accept, subscribe, start, getSnapshot:() => current,
      dispose:() => { transport?.dispose(); transport = null; }});
  }

  const Dashboard = global.StockAgentDashboard;
  const active = global.document && !global.location?.pathname.startsWith("/tw-overnight/")
    && Dashboard?.subscribeRevisions ? createController(Dashboard) : null;
  // This defer script executes before the heavier account/chart renderer.
  // Use the same anonymous status request and give it to that renderer once.
  let initialStatus = active && !global.document.hidden
    ? Dashboard.createFetch({timeoutMs: 15000})("api/status", {cache:"no-store"})
      .then(response => Dashboard.readJsonResponse(response, {expectedRoot:"object"}))
      .catch(() => null)
    : null;
  global.StockAgentTwExecutionUpdates = Object.freeze({validate, latestTask, createController,
    subscribe:(...args) => active?.subscribe(...args), getSnapshot:() => active?.getSnapshot() || null,
    takeInitialStatus:() => {const first = initialStatus; initialStatus = null; return first;}});
  active?.start();
})(globalThis);
