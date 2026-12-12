"use strict";

/* Pure presentation contracts. Account keys are opaque ledger identities, not
 * strategy names. No model names, stock universes or deployment IDs live here. */
(function installPresentation(global) {
  function signalPositionKey(row = {}) {
    const identity = row.public_signal_key || row.signal_id;
    if (![row.session_date, row.market, row.symbol, identity].every(value => typeof value === "string" && value)) return "";
    return JSON.stringify([row.session_date, row.market, row.symbol, row.public_signal_key ? "public" : "private", identity]);
  }

  function uniqueSignalPositionMap(rows = []) {
    const result = new Map();
    for (const row of rows) {
      const key = signalPositionKey(row);
      if (key) result.set(key, result.has(key) ? null : row);
    }
    return result;
  }

  function strategyLabel(value, modes = []) {
    const market = typeof value === "object" ? value?.market : value;
    const mode = modes.find((item) => item.market === market);
    return mode?.label || (typeof value === "object" && value?.label) || "策略名稱未提供";
  }

  function modeOperationallyReady(mode, issues = []) {
    const engine = String(mode.engine_status || "");
    return mode.checkpoint_ready === true
      && mode.total_equity_twd != null && Number.isFinite(Number(mode.total_equity_twd))
      && Boolean(engine) && !/^(critical|blocked)/.test(engine)
      && !["historical_session_missed", "historical_signal_blocked", "historical_session_closed_with_residual"].includes(engine)
      && !["missed", "blocked"].includes(mode.today_execution_status)
      && !["no_fill", "partial", "blocked"].includes(mode.today_execution_outcome)
      && !issues.some((issue) => issue.market === mode.market && ["error", "warning"].includes(issue.severity));
  }

  function accountAdjustments(mode) {
    const account = mode.account_performance || {};
    const carryCost = Number(account.cumulative_carry_cost_twd ?? 0);
    const corporateNet = Number(account.cumulative_corporate_action_net_twd ?? 0);
    return {carryCost, corporateNet, net: corporateNet - carryCost};
  }

  function futuresPresentation(membership = {}) {
    const states = {
      listed: {label: "有期貨", kind: "good"},
      not_listed: {label: "無期貨（名單未列）", kind: ""},
      unknown: {label: "期貨未確認", kind: "warn"},
    };
    const reasons = {
      stale_catalog: "名單過期", future_catalog: "名單時間異常",
      missing_or_invalid_catalog: "缺少有效名單", invalid_symbol: "證券代號未確認",
    };
    const status = Object.hasOwn(states, membership?.status) ? membership.status : "unknown";
    const date = membership?.as_of ? String(membership.as_of).slice(0, 10) : "無日期";
    const products = Array.isArray(membership?.products) ? membership.products.join("、") : "";
    return {...states[status], status,
      detail: [products, `名單 ${date}`, reasons[membership?.reason]].filter(Boolean).join(" · "),
      title: "最新期交所名單；不是訊號當日的期貨資格，也不代表目前可下單或有流動性",
    };
  }

  // Each execution contract owns its current-policy and recorded-policy copy.
  // Unknown contracts are visible instead of silently described as Bid/Ask.
  const ENTRY_POLICIES = {
    official_open_signal_0900_execute_0901_vwap: {
      current: () => "官方 09:00 開盤價供推論／張數，右標記 09:01 首分鐘價供回補執行（VWAP，否則同根 K 棒 Close）；缺 tick 不阻擋，缺整根 K 棒才阻擋",
      recorded: (m, n) => `09:00 官方開盤推論／張數，09:01 首分鐘價執行 ${n(m.entry_0901_minute_price_fill_count || m.entry_0901_vwap_fill_count || m.entry_fill_count || 0)} 筆（VWAP ${n(m.entry_0901_vwap_fill_count || 0)}／K 棒 Close ${n(m.entry_0901_close_fill_count || 0)}；反事實紙上估值，非交易所成交）`,
    },
    official_open_at_09_01: {
      current: () => "09:01 以官方開盤價計算全部紙上買賣；缺價即阻擋，不使用 +1 Tick",
      recorded: (m, n) => `09:01 官方開盤價計價 ${n(m.entry_official_open_fill_count || m.entry_fill_count || 0)} 筆（反事實紙上估值，非交易所成交）`,
    },
    synthetic_open_tick: {
      current: (m, n) => `開盤價不利 ${n(m.configured_entry_price_offset_ticks || 1)} Tick 合成成交`,
      recorded: (m, n) => `開盤價不利 ${n(m.entry_price_offset_ticks || 1)} Tick 合成成交（不回寫成最佳報價）`,
    },
    market_at_best_quote_else_adverse_open_tick: {
      current: (m, n) => `紙上市價買進／回補取最佳 Ask、賣出／放空取最佳 Bid，完整模擬委託；缺報價才用開盤價不利 ${n(m.configured_entry_price_offset_ticks || 1)} Tick`,
      recorded: (m, n) => `紙上市價完整成交 ${n(m.entry_paper_market_fill_count || m.entry_fill_count || 0)} 筆；不宣稱交易所深度或排隊成交`,
    },
    causal_market_full_target_at_best_quote: {
      current: () => "09:00 訊號發布後，以永豐第一筆較晚正式最佳 Ask／Bid 作為紙上價格，完整建立模型目標量；不宣稱券商成交、交易所深度或排隊位置",
      recorded: (m, n) => `因果最佳 Bid／Ask 紙上完整目標 ${n(m.entry_paper_market_fill_count || m.entry_fill_count || 0)} 筆；非券商成交證明`,
    },
    causal_best_quote_else_adverse_open_tick: {
      current: (m, n) => `因果最佳 Bid／Ask；缺報價才用開盤價不利 ${n(m.configured_entry_price_offset_ticks || 1)} Tick`,
      recorded: (m, n) => `歷史最佳 Bid／Ask ${n(m.entry_best_quote_fill_count || 0)} 筆；缺報價才用開盤價不利 ${n(m.entry_price_offset_ticks || 1)} Tick ${n(m.entry_synthetic_fallback_fill_count || 0)} 筆`,
    },
    causal_best_quote: {
      current: () => "09:00 訊號原子發布後，市價買進／回補取第一筆較晚最佳 Ask；市價賣出／放空取第一筆較晚最佳 Bid，且只吃可驗證一檔量；若錯過開盤，另以 09:00 官方開盤推論，並用 09:01 首分鐘價執行（VWAP 優先，否則同根 K 棒 Close）",
      recorded: () => "因果最佳 Bid／Ask 與可驗證一檔量",
    },
  };

  function entryPolicy(mode, number = String) {
    const configured = mode.configured_entry_fill_policy || mode.entry_fill_policy;
    const describe = (id, phase) => Object.hasOwn(ENTRY_POLICIES, id)
      ? ENTRY_POLICIES[id][phase](mode, number) : `未辨識成交規則（${id || "未提供"}）`;
    const active = `目前規則：${describe(configured, "current")}`;
    return configured === mode.entry_fill_policy ? active
      : `${active}；所選交易日紀錄：${describe(mode.entry_fill_policy, "recorded")}`;
  }

const SIGNAL_REASON_LABELS = {
  original_published_targets_recovered_unexecuted: "原始模型訊號已補回；未執行，不補造成交",
  below_one_board_lot: "資金不足一張（完整訊號已保留）",
  zero_target_weight: "零權重，不下單",
  model_tradable_mask_false: "模型交易遮罩不允許",
  cannot_buy_open: "不可買進開倉",
  cannot_sell_open: "不可賣出開倉",
  exact_session_eligibility_missing: "當日當沖資格資料缺漏",
  not_day_trade_eligible: "不具當日當沖資格",
  sell_first_suspended: "暫停先賣後買",
  official_session_no_trade_print: "官方當日無成交價",
  official_open_price_unavailable: "官方開盤價不可用",
  observed_09_01_minute_vwap_unavailable: "09:01 首分鐘成交價不可用",
  observed_09_01_minute_price_unavailable: "09:01 首分鐘成交價不可用",
  price_limit_unavailable: "價格界線未提供或不適用，不進場",
  entry_bracket_unavailable: "TP／SL 不完整，不進場",
  entry_bracket_invalid: "TP／SL 區間無效，不進場",
  entry_price_at_or_beyond_stop_loss: "市價已觸及或超出 SL，不進場",
  entry_price_at_or_beyond_take_profit: "市價已觸及或超出 TP，不進場",
  no_executable_best_quote: "最佳一檔報價不可用",
  quote_not_after_signal: "報價未晚於訊號",
  quote_after_local_observation: "報價時間超前本機觀測",
  marketable_depth_unavailable: "可成交深度不足",
  marketable_depth_exhausted: "可成交深度僅部分足夠",
  paper_full_target_at_causal_best_quote_no_exchange_fill_claim: "永豐因果報價完成紙上目標量（非券商成交）",
  paper_entry_completed_after_initial_execution: "初始成交證據保留；紙上目標量已補齊（非券商成交）",
  decision_sizing_price_missing: "決策時計價不可用",
  signal_before_13_20_decision_gate: "訊號早於 13:20 決策閘門",
  outside_13_20_close_order_window: "未在 13:20 至 13:30 間完成模擬委託",
  waiting_valid_terminal_close_source: "等待有效收盤價後依不限容量假設平倉",
  counterfactual_official_open_price_fill_at_09_01: "09:01 開盤價重建",
  counterfactual_official_open_when_0901_unavailable: "首分鐘資料缺漏・開盤價假設進場",
  counterfactual_observed_09_01_minute_vwap_fill: "09:01 首分鐘價重建",
  counterfactual_observed_09_01_minute_price_fill: "09:01 首分鐘價重建",
};
const signalReasonLabel = (value) => SIGNAL_REASON_LABELS[String(value || "")] || String(value || "").replaceAll("_", " ") || "未提供原因";

  function sessionValuationText(value, day, money) {
    if (!day || value?.session_date !== day || value.valuation_only !== true) return "";
    if (value.state !== "verified") return `${day} 收盤估值待核，未發布當日損益`;
    return `${day} 收盤估值（非成交）· 權益 ${money(value.total_equity_twd)} · 未實現 ${money(value.open_net_liquidation_pnl_twd)}`;
  }
  global.StockAgentTwPresentation = Object.freeze({strategyLabel, modeOperationallyReady, accountAdjustments, futuresPresentation, entryPolicy, signalReasonLabel, sessionValuationText,
    signalPositionKey, uniqueSignalPositionMap});
})(globalThis);
