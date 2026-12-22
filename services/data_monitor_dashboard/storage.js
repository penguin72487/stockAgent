/* Metadata-only storage explorer. No browser or API action controls a machine. */
(() => {
  "use strict";
  const section = document.getElementById("storage-inventory");
  if (!section) return;
  const core = window.StockAgentDashboard;
  const preferences = core.disclosures;
  const volumePreference = "storage/selected-volume";
  const rememberDetails = (element, key) => { preferences?.bind(element, key, false); };
  const fetchJson = core.createJsonFetcher({timeoutMs: 12000, cache: "no-store", expectedRoot: "object"});
  const requests = core.createLatestRequest();
  const $ = id => section.querySelector(`#${id}`);
  function revealStorageAnchor(event) {
    if (!["#storage-inventory", "#storage-operations", "#acq-storage"].includes(window.location.hash)) return;
    const details = section.closest("details");
    if (details) {
      if (preferences) preferences.reveal(details, {initial: !event || event.type === "DOMContentLoaded"});
      else details.open = true;
    }
  }
  window.addEventListener("hashchange", revealStorageAnchor);
  document.addEventListener("DOMContentLoaded", revealStorageAnchor, {once: true});
  revealStorageAnchor();
  const make = (tag, className = "", text) => {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = String(text);
    return node;
  };
  const known = n => Number.isSafeInteger(n) && n >= 0;
  function bytes(n) {
    if (!known(n)) return "尚未量測";
    const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    const index = n ? Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024))) : 0;
    return `${new Intl.NumberFormat("zh-TW", {maximumFractionDigits: index ? 2 : 0}).format(n / 1024 ** index)} ${units[index]}`;
  }
  const measuredBytes = row => `${row.allocated_bytes_is_lower_bound ? "≥ " : ""}${bytes(row.allocated_bytes)}`;
  const clock = new Intl.DateTimeFormat("zh-TW", {timeZone: "Asia/Taipei", hour12: false,
    year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit"});
  // Two real samples can fall in the same calendar minute. Keep the
  // evidence clock distinct from the minute-resolution forecast.
  const sampleClock = new Intl.DateTimeFormat("zh-TW", {timeZone: "Asia/Taipei", hour12: false,
    year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit"});
  const sampleTime = value => Number.isFinite(Date.parse(value)) ? sampleClock.format(new Date(value)) : "尚未量測";
  const date = value => {
    const d = new Date(value || "");
    return Number.isNaN(d.getTime()) ? "尚未量測" : clock.format(d);
  };
  function priorPacking(metrics) {
    if (!known(metrics?.previous_packing_started_epoch)) return "";
    const details = [`上次開始封裝於 ${date(metrics.previous_packing_started_epoch * 1000)}`];
    if (known(metrics.previous_routed_files)) details.push(`已比對 ${number(metrics.previous_routed_files)} 檔`);
    if (known(metrics.previous_sealed_objects)) details.push(`已封存 ${number(metrics.previous_sealed_objects)} 個新物件`);
    if (known(metrics.previous_inventory_rows) && known(metrics.previous_inventory_seconds))
      details.push(`讀完 ${number(metrics.previous_inventory_rows)} 筆舊清冊，耗時 ${duration(metrics.previous_inventory_seconds)}`);
    if (known(metrics.previous_small_pack_done) && known(metrics.previous_small_pack_total))
      details.push(`該輪小檔封裝 ${number(metrics.previous_small_pack_done)}／${number(metrics.previous_small_pack_total)} 檔`);
    return details.join("，");
  }
  const states = {measured: "已實測", partial: "僅部分資訊", stale: "觀測已過期", unavailable: "本次無法讀取", unknown: "等待量測"};
  const kinds = {project: "專案", source: "來源資料", cache: "快取／工作副本", runtime: "執行服務",
    materialized: "還原副本", control: "控制與收據", cold: "封閉冷庫", results: "研究與訓練", other: "其他"};
  const state = {data: null, selected: preferences?.get(volumePreference, null) || null, path: [], visible: 12, loaded: false, inFlight: false};
  const operationList = {rows: [], visible: 100};
  const volumes = () => (state.data?.nodes || []).flatMap(node => node.volumes);
  const percentage = (a, b) => known(a) && known(b) && b > 0 ? Math.min(100, Math.max(0, a / b * 100)) : null;
  function bar(amount, total, label) {
    const node = make("div", "storage-bar");
    const pct = percentage(amount, total);
    node.setAttribute("role", "img");
    node.setAttribute("aria-label", pct === null ? `${label}：尚未量測` : `${label}：${pct.toFixed(1)}%`);
    if (pct !== null) {
      const fill = make("span", "storage-bar-fill");
      fill.style.width = `${pct}%`;
      node.append(fill);
    } else node.classList.add("storage-bar-unknown");
    return node;
  }
  function card(volume) {
    const cap = volume.capacity;
    const article = make("article", "storage-disk");
    article.dataset.volume = volume.id;
    const pct = percentage(cap.used_bytes, cap.total_bytes);
    const writable = volume.writable_headroom;
    const host = volume.host_storage_accounting;
    const physical = writable?.state === "measured" && known(writable.available_bytes);
    const low = cap.complete && known(cap.available_bytes) && cap.available_bytes / cap.total_bytes < .1
      || physical && writable.available_bytes < 25 * 1024 ** 3;
    if (low) article.classList.add("storage-pressure");
    const heading = make("div", "storage-disk-heading");
    heading.append(make("h4", "", volume.label), make("span", `storage-state storage-state-${cap.state}`, states[cap.state] || "等待量測"));
    const size = make("p", "storage-size", writable ? bytes(cap.available_bytes)
      : cap.complete ? bytes(cap.used_bytes) : bytes(cap.available_bytes));
    size.append(make("small", "", writable ? " WSL 檔案系統可用"
      : cap.complete ? ` 已用／${bytes(cap.total_bytes)}` : " 可用；總容量待量測"));
    const fact = make("p", "storage-copy", cap.complete
      ? `可用 ${bytes(cap.available_bytes)} · 使用率 ${pct.toFixed(1)}%${known(cap.reserved_free_bytes) && cap.reserved_free_bytes > 0 ? ` · 系統保留 ${bytes(cap.reserved_free_bytes)}` : ""}`
      : "缺少整體容量資訊，暫不計算使用率。");
    const measure = make("p", "storage-clock", `容量量測 ${date(cap.observed_at_utc)}（台北）`);
    const relation = make("p", "storage-copy", volume.role);
    if (volume.contained_in) relation.append(make("span", "storage-containment", `包含於 ${volumes().find(v => v.id === volume.contained_in)?.label || "Windows 磁碟"}，不可加總`));
    if (writable) relation.append(make("span", "storage-containment", physical
      ? `主機新增配置的保守寫入餘量 ${bytes(writable.available_bytes)}；與 WSL 內部可用空間分開計算，未扣服務保留。`
      : "缺少近期 WSL 或 Windows 所在磁碟量測，保守寫入餘量未知。"));
    if (host?.state === "measured") {
      relation.append(make("span", "storage-containment",
        `WSL 已占實體空間 ${bytes(host.current_wsl_allocated_bytes)} · 其他 WSL ${bytes(host.other_wsl_allocated_bytes)}`));
      relation.append(make("span", "storage-containment",
        `Windows／其他檔案 ${bytes(host.windows_and_other_used_bytes)} · 主機剩餘 ${bytes(host.physical_free_bytes)}`));
      relation.append(make("span", "storage-containment",
        `主機可分配給此 WSL 的總空間 ${bytes(host.current_wsl_capacity_ceiling_bytes)}（含目前占用；不是額外可用空間）`));
    }
    if (["stale", "unavailable"].includes(cap.state) && cap.observed_at_utc) {
      measure.append(make("span", "storage-stale-note", "保留上次實測值，非目前即時值"));
    }
    const group = volume.classification;
    const button = make("button", "storage-open", group.tree.length ? `查看資料分類 · ${measuredBytes(group)}`
      : group.state === "scanning" ? "背景清點中 · 查看狀態" : "查看分類與量測狀態");
    button.type = "button";
    button.dataset.storageSelect = volume.id;
    button.setAttribute("aria-controls", "storage-explorer");
    button.setAttribute("aria-expanded", String(state.selected === volume.id));
    button.addEventListener("click", () => {
      state.selected = state.selected === volume.id ? null : volume.id;
      preferences?.set(volumePreference, state.selected);
      state.path = [];
      state.visible = 12;
      syncSelection();
      renderExplorer();
      if (state.selected) $("storage-explorer").scrollIntoView({block: "nearest", behavior: "auto"});
    });
    article.append(heading, size, bar(cap.used_bytes, cap.total_bytes, "磁碟使用率"), fact, relation, measure, button);
    return article;
  }
  function syncSelection() {
    section.querySelectorAll("[data-storage-select]").forEach(button => {
      const selected = button.dataset.storageSelect === state.selected;
      button.setAttribute("aria-expanded", String(selected));
      button.closest(".storage-disk").classList.toggle("storage-selected", selected);
    });
  }
  const operationStates = {running: "執行中", waiting: "等待中", blocked: "前置條件待處理", completed: "本範圍已驗收", unknown: "等待收據"};
  function prerequisiteLabel(row) {
    const labels = {
      repack_D_capacity: "D 空間待釋放", repack_exclusive_space: "可回收空間不足",
      retirement_pinned: "保留引用中", relief_pinned: "保留引用中",
      source_duplicate_bloat: "去重排程中", source_handoff_root_changed: "來源待固定",
      handoff_index_compared: "資料待合併", handoff_index_binance_union_required: "資料待合併",
      staged_cold_unresolved: "來源待辨識",
      staged_source_lookup_pending: "等待 lab203 歷史來源查找",
      rescue_original_manifest_missing: "原始版本缺件", rescue_registered_manifest_missing: "原始版本缺件",
      receiver_readiness: "等待接收端", receiver_readiness_lock_diagnosis: "等待接收端",
    };
    return labels[row.reason_code] || operationStates.blocked;
  }
  const number = n => known(n) ? new Intl.NumberFormat("zh-TW").format(n) : "未知";
  const duration = seconds => seconds < 60 ? "不到 1 分鐘" : seconds < 3600
    ? `約 ${Math.ceil(seconds / 60)} 分鐘` : seconds < 86400
      ? `約 ${(seconds / 3600).toFixed(1)} 小時` : `約 ${(seconds / 86400).toFixed(1)} 天`;
  function renderRuntime(value, failed = false) {
    const valid = value?.contract === "stockagent.storage_runtime.v1" && value.read_only === true;
    const rows = valid && Array.isArray(value.nodes) ? value.nodes : [
      {id: "penguin", label: "Penguin"}, {id: "lab203", label: "lab203／NAS"}, {id: "vastai1T", label: "Vast"}];
    const focused = document.activeElement?.closest("[data-runtime-detail]")?.dataset.runtimeDetail;
    const percent = n => typeof n === "number" && Number.isFinite(n) && n >= 0 && n <= 100 ? `${n.toFixed(1)}%` : "待回報";
    const cards = rows.map(row => {
      const article = make("article", "storage-runtime-card");
      article.dataset.runtimeNode = row.id;
      const current = failed ? "unavailable" : row.state || "unknown";
      const labels = {measured: row.id === "lab203" ? "回執在線" : "已連線取樣", stale: "觀測已過期", unavailable: "本次無法讀取", unknown: "等待觀測"};
      const heading = make("div", "storage-disk-heading");
      heading.append(make("h4", "", row.label), make("span", `storage-state storage-state-${current}`, labels[current] || labels.unknown));
      const m = row.metrics || {};
      const facts = [`CPU ${percent(m.cpu_percent)}${known(m.cpu_count) ? ` · ${number(m.cpu_count)} 核` : ""}`,
        `RAM ${known(m.memory_used_bytes) && known(m.memory_total_bytes) ? `${bytes(m.memory_used_bytes)}／${bytes(m.memory_total_bytes)}` : "待接收端回報"}`];
      if (row.id === "vastai1T") {
        facts.push(`GPU ${percent(m.gpu_percent)}${known(m.gpu_count) ? ` · ${number(m.gpu_count)} 張` : ""}`);
        if (typeof m.gpu_memory_used_mb === "number" && typeof m.gpu_memory_total_mb === "number") facts.push(`GPU 記憶體 ${number(Math.round(m.gpu_memory_used_mb))}／${number(Math.round(m.gpu_memory_total_mb))} MB（來源單位）`);
        if (known(m.supervised_running)) facts.push(`Supervisor 已登錄 StockAgent 程序：${number(m.supervised_running)} 執行中${known(m.supervised_waiting) ? ` · ${number(m.supervised_waiting)} 轉換中` : ""}${m.supervised_failed ? ` · ${number(m.supervised_failed)} 異常` : ""}`);
      }
      const details = make("details", "storage-operation-receipt");
      details.dataset.runtimeDetail = row.id;
      rememberDetails(details, "storage/runtime/" + row.id);
      details.append(make("summary", "", row.id === "penguin" ? "服務與觀測範圍" : "觀測範圍"));
      for (const service of row.services || []) {
        const serviceLabels = {active: "執行中", activating: "啟動／本輪工作中", inactive: "本輪未執行", waiting: "暫緩；等待條件後重試", failed: "最近一輪失敗", deactivating: "停止中", unknown: "無法觀測"};
        details.append(make("p", "storage-copy", `${service.label}：${serviceLabels[service.state] || serviceLabels.unknown}`));
      }
      details.append(make("p", "storage-copy", row.scope || "尚未取得有效的背景觀測。"));
      const failures = (row.services || []).filter(service => service.state === "failed").length;
      article.append(heading, ...facts.map(fact => make("p", "storage-runtime-fact", fact)));
      if (failures) article.append(make("p", "storage-containment", `${number(failures)} 個服務最近一輪失敗，展開查看。`));
      article.append(make("p", "storage-clock", `觀測 ${date(row.observed_at_utc)}（台北）${current !== "measured" && row.observed_at_utc ? " · 保留上次量測，非目前即時值" : ""}`), details);
      return article;
    });
    $("storage-runtime").replaceChildren(...cards);
    if (focused) [...section.querySelectorAll("[data-runtime-detail]")].find(node => node.dataset.runtimeDetail === focused)
      ?.querySelector("summary")?.focus({preventScroll: true});
  }
  function operationCard(row) {
    const article = make("article", "storage-operation-card");
    article.dataset.operation = row.id;
    const heading = make("div", "storage-disk-heading");
    const label = row.complete_evidence ? operationStates.completed
      : row.stale ? "監測尚未更新"
        : row.historical_only === true ? "歷史維護待核對"
        : row.kind === "provider_originals" ? "待驗收回收"
          : !row.observed_at_utc ? "等待原始收據"
          : row.owner_state === "failed" ? "原執行者異常"
            : row.eta?.reason === "clock_ahead" ? "來源時鐘待核對"
            : row.state === "blocked" ? prerequisiteLabel(row)
              : row.owner_state === "inactive" ? "等待原排程"
                : row.progress_stale ? "等待新進度計數"
                  : operationStates[row.state] || operationStates.unknown;
    const oldSourcePacking = row.kind === "source_local_repack_queue" && row.reason_code === "source_head_advanced";
    const operationLabel = row.kind === "packed_archive_total" ? row.label.replace("已交接封存累計", "目前保存在 E 的封存")
        : oldSourcePacking ? `${row.label} · 舊來源封包` : row.label;
    heading.append(make("h4", "", operationLabel), make("span", `storage-state storage-operation-${row.state}`, label));
    article.append(heading, make("p", "storage-operation-phase", row.kind === "packed_archive_total"
      ? "目前仍在 E 的已交接封包；舊副本回收後數量可下降，D 歷來回收量另列。" : row.phase_label));
    if (oldSourcePacking) article.append(make("p", "storage-copy",
      "本列追蹤較舊世代的封包整理；原始版本與 E 封包繼續保留，等待原排程比對及交接。此來源的新發布進度另列。"));
    if (row.kind === "workspace_source_handoff" && row.phase === "source_handoff_unenrolled") {
      article.append(make("p", "storage-copy", "所列資料量是固定 E 複本的歷史工作量，可能包含已分批處理的子資料集；不等於目前 C 槽佔用或待回收量。"));
    }
    if (row.kind === "workspace_e_resize") {
      const limit = row.metrics?.guest_e_capacity_bytes;
      const target = row.metrics?.guest_e_target_bytes;
      if (known(limit)) article.append(make("p", "storage-copy",
        `已核對資料卷上限 ${(limit / 1e12).toLocaleString("zh-TW", {maximumFractionDigits: 3})} TB（${bytes(limit)}）${known(target) ? `，計畫目標 ${(target / 1e12).toLocaleString("zh-TW", {maximumFractionDigits: 3})} TB` : ""}。`));
      const current = volumes().find(volume => volume.id === "penguin-workspace")?.capacity;
      if (current?.state === "measured" && known(current.total_bytes) && known(current.available_bytes)) {
        article.append(make("p", "storage-copy",
          `目前 E 工作卷已掛載，檔案系統容量 ${bytes(current.total_bytes)}、可用 ${bytes(current.available_bytes)}；檔案系統容量與虛擬磁碟大小不同。這是 ${date(current.observed_at_utc)} 的獨立觀測。`));
      }
    }
    const binanceAfterClose = !row.stale && row.kind === "workspace_source_handoff"
      && row.state === "waiting" && row.next_attempt_at_utc
      && ["Binance 市場與衍生資料", "Binance 公開歷史"].some(label => row.label.endsWith(label));
    const displayedReason = row.reason && ["waiting", "blocked"].includes(row.state) && !row.complete_evidence;
    if (displayedReason) {
      article.append(make("p", "storage-copy storage-operation-reason", row.reason));
    } else if (binanceAfterClose) {
      article.append(make("p", "storage-copy storage-operation-reason", "大型來源核對配合當沖優先時段，盤後才開始。"));
    }
    if (row.failure_observed_at_utc && !row.complete_evidence) {
      article.append(make("p", "storage-clock", `例外狀態觀測 ${date(row.failure_observed_at_utc)}（台北）；不是新增工作進度或驗收。`));
    }
    if (!row.complete_evidence && row.previous_source_failure?.message) {
      article.append(make("p", "storage-copy storage-operation-reason", row.previous_source_failure.message));
      const previous = priorPacking(row.metrics);
      if (previous) article.append(make("p", "storage-copy", previous));
    }
    if (row.diagnosis_at_utc && !row.complete_evidence) {
      const description = row.kind === "lake_relay"
        ? `最近一次驗證失敗 ${date(row.diagnosis_at_utc)}（台北）；不代表已重新通過。`
        : `最近一次鎖診斷 ${date(row.diagnosis_at_utc)}（台北）；不代表此刻仍持鎖。`;
      article.append(make("p", "storage-clock", description));
    }
    const p = row.progress || {};
    const m = row.metrics || {};
    if (row.phase === "waiting_catalog_retirement_turn" && known(m.archive_E_candidate_bytes))
      article.append(make("p", "storage-copy", `等候原作業交接的 E 副本占 ${bytes(m.archive_E_candidate_bytes)}。實際回收量會在刪除完成後更新。`));
    if (row.phase === "archive_return_sdk_finished") {
      article.append(make("p", "storage-copy", `當時已回收 E 配置 ${bytes(m.archive_E_reclaimed_bytes)}。`));
    } else if (row.phase === "closed_control_cohort" && m.archive_E_history_groups > 0) {
      article.append(make("p", "storage-copy", `跨版本累計回收 ${number(m.archive_E_history_groups)} 批、${number(m.archive_E_history_files)} 個檔案，實際釋出 ${bytes(m.archive_E_history_allocated_bytes)}。`));
    } else if (row.phase === "frozen_headroom_target" && known(m.archive_headroom_guest_available_bytes)) {
      article.append(make("p", "storage-copy", `E 工作卷可用 ${bytes(m.archive_headroom_guest_available_bytes)}，Windows E 槽可用 ${bytes(m.archive_headroom_physical_available_bytes)}，共同目標 ${bytes(m.archive_headroom_required_bytes)}。`));
    } else if (["frozen_preparation_retirement", "expired_build_restore"].includes(row.kind) && m.archive_E_reclaimed_bytes > 0) {
      article.append(make("p", "storage-copy", `已核對 D 槽版本並回收 E 槽 ${bytes(m.archive_E_reclaimed_bytes)}。`));
    } else if (row.kind === "archive_workspace_headroom" || row.kind === "archive_workspace_reclaim") {
      if (known(m.archive_remaining_bytes)) {
        const count = known(p.total_items) && known(p.completed_items) ? number(p.total_items - p.completed_items) : "待觀測";
        article.append(make("p", "storage-copy",
          `D 保存一份帶版本的冷封存。E 待回存 ${bytes(m.archive_remaining_bytes)}，登錄封包數為 ${count}。按需解壓與每日增量使用 E。`));
      }
      article.append(make("p", "storage-copy", `E 工作卷可用 ${bytes(m.archive_headroom_available_bytes)}，目標 ${bytes(m.archive_headroom_required_bytes)}。已回收 E 配置 ${bytes(m.archive_E_reclaimed_bytes)}。`));
      if (known(m.archive_return_D_available_bytes)) article.append(make("p", "storage-copy",
        `D 槽可用 ${bytes(m.archive_return_D_available_bytes)}，保留 ${bytes(m.archive_return_D_reserve_bytes)}。本次最多可再寫入 ${bytes(m.archive_return_D_writable_bytes)}。`));
      if (m.archive_return_D_shortfall_bytes > 0) article.append(make("p", "storage-copy storage-operation-reason",
        `剩餘封包全部回存還需騰出 ${bytes(m.archive_return_D_shortfall_bytes)}。排程逐包釋放 D 空間，可容納下一包時便接續回存。`));
      if (known(m.archive_D_reclaimed_bytes)) article.append(make("p", "storage-copy",
        `D 冷庫無損壓縮已核對並釋出 ${bytes(m.archive_D_reclaimed_bytes)}，回存會逐步用回這些空間。`));
      if (known(m.archive_return_pack_bytes) && row.phase === "archive_return_copy") article.append(make("p", "storage-copy",
        `本包已寫入 ${bytes(m.archive_return_pack_copied_bytes)}／${bytes(m.archive_return_pack_bytes)}。`));
      const opensAt = Date.parse(row.continuation?.work_not_before_utc);
      const remaining = m.archive_remaining_bytes ?? (m.archive_headroom_required_bytes - m.archive_headroom_available_bytes);
      if (row.kind === "archive_workspace_reclaim" && row.state === "waiting" && !row.stale &&
          m.archive_return_D_shortfall_bytes === 0 &&
          Number.isFinite(opensAt) && Number.isFinite(m.archive_headroom_available_bytes) && remaining > 0 &&
          m.archive_return_low_bytes_per_second > 0 &&
          m.archive_return_high_bytes_per_second >= m.archive_return_low_bytes_per_second) {
        const fastest = new Date(opensAt + 1000 * remaining / m.archive_return_high_bytes_per_second);
        const slowest = new Date(opensAt + 1000 * remaining / m.archive_return_low_bytes_per_second);
        article.append(make("p", "storage-clock", `若盤後順利開始，依前批實速預估 ${date(fastest.toISOString())}～${date(slowest.toISOString())} 完成。開跑後改用本批實測。`));
      }
    }
    if (row.kind === "offline_sdk_acceptance") article.append(make("p", "storage-copy",
      `D 固定封包 ${m.sdk_readback_D_done ? "已逐件核對" : "核對待完成"}。E 原路徑 ${m.sdk_readback_E_done ? `已讀取 ${m.sdk_readback_E_samples} 個樣本` : "讀取待完成"}。`));
    if (row.kind === "offline_replay_pair" && m.candidate_window_override_active === 1) {
      article.append(make("p", "storage-copy", "依本次指示，本機遷移暫時略過當沖時段暫停，可立即接續；容量、固定版本及服務讀者檢查持續生效。"));
    }
    if (row.kind === "minute_reader_cache") article.append(make("p", "storage-copy",
      `SSD 工作快取影像 ${bytes(m.minute_SSD_image_bytes)}；D 保留正本，C 回收另列。`));
    if (row.kind === "offline_replay_pair" && m.candidate_compressed_minute_planned === 1) {
      article.append(make("p", "storage-copy", `分鐘快取使用壓縮讀取：不建立完整 E 原始副本，單批工作空間上界 ${bytes(m.candidate_image_maximum_growth_bytes)}（另保留原安全餘裕）。每批 D 發布並固定版本後回收 E 中介影像，後續寫入留在 E。`));
      if (known(m.candidate_image_batches_total)) {
        article.append(make("p", "storage-copy", `封裝交接 ${number(m.candidate_image_batches_completed || 0)}／${number(m.candidate_image_batches_total)} 批 · 獨立內容 ${bytes(m.candidate_image_unique_bytes)} · 硬連結別名 ${number(m.candidate_image_hardlink_aliases)} · 已發布壓縮量 ${bytes(m.candidate_image_encoded_bytes || 0)}。C 回收仍需原路徑 reader、完整 SHA 與服務引用檢查通過。`));
      }
    }
    if (row.kind === "offline_replay_pair" && m.candidate_forecast_pause_seconds > 0) {
      article.append(make("p", "storage-copy", "本階段完成預估已計入台股交易日的 08:00–13:30 維護暫停；鎖或容量等待及尚未量測的後續階段另計。"));
    }
    if (row.kind === "offline_replay_pair" && m.candidate_working_set === 1
        && m.candidate_E_clean === 1 && m.candidate_C_retired !== 1) {
      article.append(make("p", "storage-copy", "D 已接手封裝中介檔，先回收其 E 副本供後續工作使用；服務用 E 資料與未完成的 C 回收日誌繼續保留。"));
    }
    if (row.kind === "offline_replay_pair" && m.candidate_partial_source === 1) {
      article.append(make("p", "storage-copy", `本列只處理獨立舊檔；${number(m.candidate_retained_shared_files)} 個與服務共用的檔名繼續保留。按需還原保留原相對路徑，範圍是本批選取的檔案；原獨立救援封包另行保留。`));
    }
    if (row.kind === "offline_replay_pair" && m.candidate_retained_control_bytes > 0) {
      article.append(make("p", "storage-copy", `C 上保留 ${bytes(m.candidate_retained_control_bytes)} SDK 控制資訊；原資料路徑已交接，這些保留內容沒有計入已回收空間。`));
    }
    if (row.kind === "offline_replay_pair" && m.candidate_E_shortfall_bytes > 0) {
      article.append(make("p", "storage-copy", `上次容量檢查的 E 門檻尚差 ${bytes(m.candidate_E_shortfall_bytes)}；當時可用 ${bytes(m.candidate_E_available_bytes)}。門檻包含在途保留與最低餘裕；即時容量另見磁碟卡。容量改善後由原排程重新檢查，尚無法確定完成時間。`));
    }
    if (row.kind === "offline_replay_pair" && !row.complete_evidence
        && known(m.candidate_copy_remaining_files)) {
      article.append(make("p", "storage-copy", `原複製索引尚有 ${number(m.candidate_copy_remaining_files)} 個檔案待處理，已完成的 E 副本會沿原索引接續。這是上次容量計算的剩餘量，不代表 D 已發布或 C 已回收。`));
    }
    if (row.kind === "offline_replay_pair" && m.candidate_saved_sdk_versions > 0) {
      article.append(make("p", "storage-copy", `擷取期間變動的舊值已另存 ${number(m.candidate_saved_sdk_versions)} 批、${number(m.candidate_saved_sdk_beforeimages)} 個檔案，綁定私人 D 版本；這不代表完整 SDK 遷移完成。`));
    }
    const parts = [];
    if (row.kind === "foreign_head_handoff" && known(m.foreign_head_candidates)) {
      parts.push(`本輪候選 ${number(m.foreign_head_candidates)} 個（非全系統總數） · 累計 ${number(m.foreign_head_completed)} 個指標交接完成 · ${number(m.foreign_head_pending)} 個等待確認或復原`);
    }
    if (row.kind === "v3_reader_activation" && known(m.v3_candidates)) {
      parts.push(`本輪 ${number(m.v3_candidates)} 個 E 候選 · ${number(m.v3_activation_errors)} 個等待重試${known(m.v3_activated_last) ? ` · 最近一次啟用 ${number(m.v3_activated_last)} 個` : ""}`);
    }
    if (row.kind === "edge_reader_recovery" && known(m.edge_reader_last_recovered_epoch)) {
      parts.push(`最近一次程式恢復：${date(m.edge_reader_last_recovered_epoch * 1000)}`);
    }
    if (row.kind === "remote_archive_format") {
      parts.push(m.remote_format_policy_adopted === 1 ? "lab203 已回報採用同一政策；資料仍待逐批驗收" : "尚待 lab203 回報採用同一政策");
      for (const [source, label] of [["public", "公開冷庫"], ["private", "私有冷庫"]]) {
        const count = m[`remote_format_${source}_new_versions`];
        const deferred = m[`remote_format_${source}_deferred_versions`];
        const stamp = m[`remote_format_${source}_selection_epoch`];
        if (known(count)) parts.push(`${label}：${number(count)} 個新格式候選版本${known(deferred) ? `，${number(deferred)} 個舊格式版本不再重排` : ""}${known(stamp) ? `（送件清冊量測 ${date(stamp * 1000)}）` : ""}；候選不代表已傳送或 NAS 驗收`);
      }
      parts.push("lab203 舊封裝完整遷移驗收後才回收；Penguin 邊遷移邊回收照常");
    }
    if (row.kind === "cold_scan_notification") {
      const waiting = known(m.cold_scan_pending) ? `${number(m.cold_scan_pending)} 個通知待處理` : "待處理數尚未量測";
      const last = known(m.cold_scan_last_acks) ? ` · 最近一輪接受 ${number(m.cold_scan_last_acks)} 個通知` : "";
      const elapsed = known(m.cold_scan_last_elapsed_seconds) ? `，耗時 ${number(m.cold_scan_last_elapsed_seconds)} 秒` : "";
      parts.push(`${waiting}${last}${elapsed}；新增封裝會增加佇列`);
    }
    if (row.kind === "remote_return" && known(m.remote_observed) && known(m.remote_eligible)
        && known(m.remote_published) && known(m.remote_cycle_deferred)) {
      parts.push(`最近完成一輪${known(m.remote_summary_epoch) ? `（${date(m.remote_summary_epoch * 1000)}）` : ""}：掃描 ${number(m.remote_observed)} 個成果，${number(m.remote_eligible)} 個符合該輪條件，發布 ${number(m.remote_published)} 個，${number(m.remote_cycle_deferred)} 個當時未輪到`);
      if (known(m.remote_pending_confirmation) && known(m.remote_confirmation_limit)) {
        parts.push(`待傳輸確認 ${number(m.remote_pending_confirmation)}／${number(m.remote_confirmation_limit)}；遠端保留與 NAS 驗收另計`);
      }
      if (known(m.remote_deferred_recovery)) {
        parts.push(`已與計算節點同步、暫緩額外還原 ${number(m.remote_deferred_recovery)} 項；固定身分保留、未執行遠端刪除，尚未完成還原驗收`);
      }
      if (known(m.remote_cache_available_bytes) && known(m.remote_cache_threshold_bytes)
          && known(m.remote_cache_observed_epoch) && known(m.remote_cache_reclaimed_bytes)) {
        parts.push(`Vast 暫存清理 ${date(m.remote_cache_observed_epoch * 1000)}：可用 ${bytes(m.remote_cache_available_bytes)}，低於 ${bytes(m.remote_cache_threshold_bytes)} 時檢查可安全清理的下載快取；本次清理 ${bytes(m.remote_cache_reclaimed_bytes)}`);
        if (m.remote_cache_profile_issues > 0) parts.push(`${number(m.remote_cache_profile_issues)} 類快取忙碌或無法檢查，等待下次排程`);
      }
      if (known(m.remote_cache_failure_epoch)) parts.push(`Vast 暫存清理 ${date(m.remote_cache_failure_epoch * 1000)} 未完成檢查；原排程會重試`);
    }
    if (row.kind === "staged_cold_attribution" && known(p.completed_items)) {
      if (known(p.total_items)) {
        parts.push(known(m.staged_lookup_requested_objects) && known(m.staged_source_unresolved_objects)
          ? `本次待查 ${number(m.staged_lookup_requested_objects)} 個 · 已確認來源 ${number(m.staged_lookup_requested_objects - m.staged_source_unresolved_objects)} 個 · 尚待確認 ${number(m.staged_source_unresolved_objects)} 個（${bytes(m.staged_source_unresolved_bytes)}）`
          : `來源清冊已辨識 ${number(p.completed_items)}／${number(p.total_items)} 個物件 · 對應 ${bytes(p.completed_bytes)}／${bytes(p.total_bytes)}；不代表已還原或可刪除`);
      } else {
        parts.push(`既有清冊引用 ${number(p.completed_items)} 個物件 · 對應 ${bytes(p.completed_bytes)}；總數待清點，不代表已還原或可刪除`);
      }
    } else {
      if (known(p.completed_bytes) && known(p.total_bytes)) parts.push(`${bytes(p.completed_bytes)}／${bytes(p.total_bytes)}`);
      if (!known(p.completed_bytes) && known(p.total_bytes)) parts.push(`總量 ${bytes(p.total_bytes)}，等待進度計數`);
      if (known(p.completed_bytes) && !known(p.total_bytes)) parts.push(`${row.phase === "censusing_source" ? "已清點" : "已處理"} ${bytes(p.completed_bytes)}（總量待清點）`);
      if (known(p.completed_bytes) && known(p.total_bytes) && p.completed_bytes < p.total_bytes) parts.push(`剩 ${bytes(p.total_bytes - p.completed_bytes)}`);
      if (known(p.completed_items) && known(p.total_items)) parts.push(`${number(p.completed_items)}／${number(p.total_items)} ${row.phase === "snapshotting_sqlite_state" ? "SQLite 頁" : row.phase === "source_local_dedup_packing" ? "份唯一內容" : ["cooperative", "retained_verification", "vast_spool"].includes(row.kind) ? "packs" : "項"}`);
    }
    if (!known(p.completed_items) && known(p.total_items)) parts.push(`共 ${number(p.total_items)} 項`);
    if (row.phase === "small_pack_cycle" && known(m.source_pack_remaining_logical_bytes))
      parts.push(`待封裝原始資料 ${bytes(m.source_pack_remaining_logical_bytes)}`);
    if (row.kind !== "staged_cold_attribution" && known(p.completed_items) && !known(p.total_items)) parts.push(`已處理 ${number(p.completed_items)} 項（總數待清點）`);
    if (known(m.namespace_pass) && known(m.namespace_passes_total)) parts.push(
      `第 ${number(m.namespace_pass)}／${number(m.namespace_passes_total)} 輪來源與副本清冊核對；估時僅含本輪`);
    if (known(m.sqlite_state_index) && known(m.sqlite_states_total)) parts.push(`SQLite 狀態 ${number(m.sqlite_state_index)}／${number(m.sqlite_states_total)}`);
    if (row.kind === "migration" && known(m.catalog_daily_refreshes) && m.catalog_daily_refreshes > 0)
      parts.push(`當期已提交 ${number(m.catalog_current_accepted)} 個來源，另有 ${number(m.catalog_daily_refreshes)} 個已封存基線正追新`);
    if (row.phase === "source_local_dedup_packing") parts.push("依固定清冊的 SHA 與長度，每份內容讀取一次；尚未發布 D 版本");
    if (m.dedup_native_fallbacks > 0) parts.push(`原生選取讀取曾退回既有方式 ${number(m.dedup_native_fallbacks)} 次；來源與已完成分包保留`);
    if (known(m.E_legacy_reclaimed_allocated_bytes)) parts.push(`已回收 E 舊封裝配置 ${bytes(m.E_legacy_reclaimed_allocated_bytes)}；與 WSL 或 D 槽回收分開計算`);
    if (row.kind === "staged_cold_attribution" && m.staged_deferred_batches > 0) {
      parts.push(`已清點 ${number(m.staged_known_subset_objects)} 個物件；另有 ${number(m.staged_deferred_batches)} 批未完成清點`);
    }
    if (row.kind === "staged_cold_attribution" && known(m.staged_index_matched_objects)
        && known(m.staged_index_new_objects) && known(m.staged_index_observed_epoch)) {
      parts.push(`${date(m.staged_index_observed_epoch * 1000)} 固定歷史傳輸索引比對：${number(m.staged_index_matched_objects)} 個物件相符，其中 ${number(m.staged_index_new_objects)} 個原本未由本機清冊引用；這是來源線索，不代表目前 NAS 讀回或可刪除${m.staged_index_unavailable === 1 ? "，最新索引檢查暫不可用" : ""}。`);
    }
    if (row.kind === "staged_cold_attribution") {
      if (m.staged_local_lookup_only === 1) parts.push("目前只處理本機來源查找；本機已確認的物件由原排程自動封裝、遷移與回收。");
      if (known(m.staged_manifest_mapped_objects)) parts.push(`精確 manifest 歸屬 ${number(m.staged_manifest_mapped_objects)} 個，新增 ${number(m.staged_manifest_new_objects)} 個來源關聯；仍有 ${number(m.staged_source_unresolved_objects)} 個（${bytes(m.staged_source_unresolved_bytes)}）待追查。已讀 ${number(m.staged_manifest_checked)}／${number(m.staged_manifest_total)} 份來源 metadata；不代表 NAS 驗收。`);
      if (known(m.staged_evidence_journals_checked)) parts.push(`本機封閉交易查找 ${number(m.staged_evidence_journals_checked)}／${number(m.staged_evidence_journals_total)}；重用 ${number(m.staged_evidence_cache_hits || 0)} 份未變結果，本輪重讀 ${bytes(m.staged_evidence_bytes_read)}，耗時 ${(m.staged_evidence_elapsed_ms / 1000).toFixed(2)} 秒${m.staged_evidence_errors ? `，${number(m.staged_evidence_errors)} 份證據仍待核對` : ""}。這是本次查找進度，尚未確認的物件繼續保留。`);
      if (known(m.staged_local_scan_epoch)) parts.push(`本機 metadata 全查 ${date(m.staged_local_scan_epoch * 1000)}；每 10 分鐘重查無歸屬範圍。lab203 回執與封裝／回收狀態每分鐘重新核對。`);
      if (known(m.staged_lineage_objects)) parts.push(`封閉原 owner 紀錄確認資料集歸屬 ${number(m.staged_lineage_objects)} 個（${bytes(m.staged_lineage_bytes)}）；原始 manifest／原路徑仍待補件。`);
      if (m.staged_preserved_objects > 0) parts.push(`已按台股來源封裝並串流核對 ${number(m.staged_preserved_objects)} 個原件（${bytes(m.staged_preserved_bytes)}）；${number(m.staged_preservation_payload_objects)} 個新封包共 ${bytes(m.staged_preservation_stored_bytes)}，已回收 E 配置 ${bytes(m.staged_original_reclaimed_bytes)}。NAS 驗收另計。`);
      if (m.staged_preservation_deferred === 1) parts.push("已確認原件的封裝／回收本次暫緩；原件保留，原排程每分鐘重試。");
      if (m.staged_local_lookup_only !== 1 && m.staged_lookup_published === 1) parts.push(`已發布 ${number(m.staged_lookup_requested_objects)} 個物件的固定查找控制包；lab203 回執由原排程自動核對。外部查找尚無可靠完成時間。`);
      if (m.staged_local_lookup_only !== 1 && m.staged_peer_replies > 0) parts.push(`已自動核對 ${number(m.staged_peer_replies)} 份 lab203 回覆${known(m.staged_peer_reply_epoch) ? `（來源回覆時間 ${date(m.staged_peer_reply_epoch * 1000)}）` : ""}；最近一次仍有 ${number(m.staged_peer_unresolved)} 個來源未查明，每分鐘接收後續補件。這不是 NAS 還原 ACK。`);
      if (m.staged_local_lookup_only !== 1 && known(m.staged_peer_snapshot_candidates)) parts.push(`lab203 固定 snapshot 查找 ${number(m.staged_peer_snapshot_checked || 0)}／${number(m.staged_peer_snapshot_candidates)}；${m.staged_peer_retry_scheduled === 1 ? `下次遠端重試 ${date(m.staged_peer_next_retry_epoch * 1000)}` : "回執尚未提供遠端執行排程，完成時間待定"}${m.staged_peer_previous_lock_failure === 1 ? "。回執記錄先前 repository lock 預檢失敗，非本分鐘鎖觀測" : ""}。`);
    }
    if (m.history_anchor_rebuilt === 1) parts.push(`已用現行固定清冊重建逐成員 SHA、長度及屬性覆蓋證據；${number(m.history_unique_versions_retained || 0)} 個含不同值或獨有路徑的舊版本保留。未宣稱已恢復原來缺失的錨點。`);
    if (row.kind === "historical_source_repack") {
      if (known(m.history_old_only_files)) parts.push(`固定新版缺少的舊檔 ${number(m.history_old_only_files)} 個（${bytes(m.history_old_only_bytes)}）；同路徑內容不同 ${number(m.history_changed_payload)} 個、僅 metadata 不同 ${number(m.history_metadata_only)} 個。完整舊版保留於原資料集，現行主版本不變。`);
      if (row.complete_evidence) parts.push(m.history_old_retired === 1 ? "歷史版本已保護，舊編碼已由原 owner 回收" : "歷史版本已保護，舊編碼等待原交接／回收流程");
      if (known(m.history_shared_reused_files)) parts.push(`跨版本共用 ${number(m.history_shared_reused_files)} 個檔案（${bytes(m.history_shared_reused_bytes)} 邏輯資料）；獨有內容只新增 ${number(m.history_shared_new_files)} 個（${bytes(m.history_shared_new_bytes)}），新封裝與完整清冊 ${bytes(m.history_shared_new_stored_bytes)}。已串流核對 ${number(m.history_shared_verified_files)} 個原值，所有版本保留。`);
    }
    if (known(m.source_equal_items) && known(m.source_conflict_items)) {
      const status = row.phase === "handoff_index_public_latest_selected"
        ? "已選用較新來源，後續追新另行排程；舊世代數值尚未逐筆比較"
        : row.complete_evidence ? "公開世代已整合，本機限定來源另保留" : "差異尚未合併";
      const comparisonScope = row.phase === "handoff_index_public_integrated" && row.complete_evidence ? "合併前清冊" : "世代清冊";
      parts.push(`${comparisonScope}：相同 ${number(m.source_equal_items)} 項、現行獨有 ${number(m.source_public_only_items || 0)} 項、舊來源獨有 ${number(m.source_private_only_items || 0)} 項、內容不同 ${number(m.source_conflict_items)} 項、本機限定 ${number(m.source_excluded_items || 0)} 項；${status}`);
    }
    if (known(m.uncompared_changed_members)) parts.push(`原世代有 ${number(m.uncompared_changed_members)} 個不同檔案尚未逐筆比較；舊資料的歷史值覆蓋範圍未知`);
    if (m.duplicate_encoded_bytes_pending > 0) parts.push(`另有 ${bytes(m.duplicate_encoded_bytes_pending)} 同內容封包仍是兩份實體檔，等待去重`);
    if (row.kind === "staged_cold_attribution" && known(m.archive_prefix_candidates)
        && known(m.archive_mixed_or_unknown)) {
      parts.push(`ZIP 名稱清點：單一路徑前綴候選 ${number(m.archive_prefix_candidates)} 個、混合或未知 ${number(m.archive_mixed_or_unknown)} 個；前綴不是來源證明`);
    }
    if (known(m.D_required_bytes) && known(m.D_observed_free_bytes) && known(m.D_reserve_bytes)
        && known(m.D_shortfall_bytes) && known(m.D_capacity_observed_epoch)) {
      parts.push(`${date(m.D_capacity_observed_epoch * 1000)} ${m.D_capacity_live === 1 ? "容量量測" : "上次嘗試"}：需寫入 ${bytes(m.D_required_bytes)}、D 可用 ${bytes(m.D_observed_free_bytes)}、保留 ${bytes(m.D_reserve_bytes)}，尚缺 ${bytes(m.D_shortfall_bytes)}；實際寫入前會重新檢查`);
    }
    if (known(m.D_exclusive_allocated_bytes) && known(m.D_relief_shortfall_bytes) && known(m.relief_observed_at_epoch))
      parts.push(`${date(m.relief_observed_at_epoch * 1000)} 檢查：本批符合條件的舊物件約可釋放 ${bytes(m.D_exclusive_allocated_bytes)}，當時需釋放 ${bytes(m.D_relief_shortfall_bytes)}；這是當次估計，會重新檢查`);
    if (m.D_old_head_temporarily_unavailable === 1)
      parts.push("舊 D 版本的部分物件已移除；資料暫存在 E，D 新封裝提交前舊版本可能無法完整讀取");
    if (known(m.D_bulk_carriers_reclaimed) && known(m.D_bulk_carrier_reclaimed_allocated_bytes))
      parts.push(`${m.D_bulk_carrier_summary_incomplete === 1 ? "至少 " : ""}${number(m.D_bulk_carriers_reclaimed)} 份舊回傳整包已回收，估計釋出 D 配置 ${bytes(m.D_bulk_carrier_reclaimed_allocated_bytes)}；並非整個 D 的淨增量，也不是 NAS 驗收`);
    if (known(m.D_bulk_landing_parts_reclaimed) && known(m.D_bulk_landing_parts_reclaimed_allocated_bytes))
      parts.push(`${m.D_bulk_carrier_summary_incomplete === 1 ? "至少 " : ""}${number(m.D_bulk_landing_parts_reclaimed)} 個舊回傳分段已回收，估計釋出 D 配置 ${bytes(m.D_bulk_landing_parts_reclaimed_allocated_bytes)}；不代表 NAS 驗收`);
    if (known(m.staging_e_write_bytes)) parts.push(`搬移程序累計向 E 寫入 ${bytes(m.staging_e_write_bytes)}（可能包含其他資料，尚未逐檔驗證）`);
    if (known(m.guest_e_capacity_bytes) && known(m.guest_e_capacity_observed_epoch))
      parts.push(`${date(m.guest_e_capacity_observed_epoch * 1000)} 量測：E 區塊裝置 ${bytes(m.guest_e_capacity_bytes)}${known(m.guest_e_filesystem_capacity_bytes) ? `，檔案系統 ${bytes(m.guest_e_filesystem_capacity_bytes)}` : ""}；先前 Windows 維護與服務恢復另計`);
    if (known(m.validation_cache_rebound))
      parts.push(`自動作業已續用 ${number(m.validation_cache_rebound)} 筆快取；原驗證器仍檢查檔案世代，分鐘資料總進度另計`);
    if (known(m.seed_transferred_bytes)) parts.push(`本次 rsync 傳送 ${bytes(m.seed_transferred_bytes)}${known(m.seed_source_logical_bytes) ? `；固定來源邏輯量 ${bytes(m.seed_source_logical_bytes)}` : ""}（傳送量不等於已驗證量）`);
    if (known(m.seed_checkpoint_files) && known(m.seed_checkpoint_total_files) && known(m.seed_checkpoint_epoch)) {
      parts.push(`重啟前持久檢查點 ${number(m.seed_checkpoint_files)}／${number(m.seed_checkpoint_total_files)} 檔${known(m.seed_checkpoint_bytes) && known(m.seed_checkpoint_total_bytes) ? ` · ${bytes(m.seed_checkpoint_bytes)}／${bytes(m.seed_checkpoint_total_bytes)}` : ""}（${date(m.seed_checkpoint_epoch * 1000)} 讀取；仍需本輪重新核對，不是完成驗收）`);
    }
    if (known(m.inventory_exact_files)) parts.push(`固定清冊：相同 ${number(m.inventory_exact_files)} 檔、變更 ${number(m.inventory_changed_files || 0)} 檔、僅 E ${number(m.inventory_e_only_files || 0)} 檔、僅 D ${number(m.inventory_d_only_files || 0)} 檔；還原驗收另計`);
    if (known(m.inventory_exact_symlinks)) parts.push(`連結目標：相同 ${number(m.inventory_exact_symlinks)} 個、不同 ${number(m.inventory_changed_symlinks || 0)} 個、僅 E ${number(m.inventory_e_only_symlinks || 0)} 個、僅 D ${number(m.inventory_d_only_symlinks || 0)} 個`);
    if (known(m.inventory_exact_bytes) && known(m.inventory_changed_bytes) && known(m.inventory_e_only_bytes)) {
      parts.push(`整檔邏輯量：相同 ${bytes(m.inventory_exact_bytes)}、變更 ${bytes(m.inventory_changed_bytes)}、僅 E ${bytes(m.inventory_e_only_bytes)}；去重後實際容量待估`);
    }
    if (known(m.cftc_raw_restored_files) && known(m.cftc_raw_restored_bytes) && known(m.cftc_raw_restored_epoch)) parts.push(`D 固定版本的原始 ZIP 已於 ${date(m.cftc_raw_restored_epoch * 1000)} 讀回 E：${number(m.cftc_raw_restored_files)} 檔／${bytes(m.cftc_raw_restored_bytes)}；NAS 驗收另計`);
    if (known(m.reclaimed_allocated_bytes)) parts.push(row.kind === "workspace_c_compaction"
      ? `C 槽 VHDX 實體配置減少 ${bytes(m.reclaimed_allocated_bytes)}`
      : `估計回收 WSL 配置 ${bytes(m.reclaimed_allocated_bytes)}；淨可用量仍受其他寫入影響`);
    if (known(m.estimated_reclaimed_allocated_bytes)) parts.push(`估計釋放 D ${bytes(m.estimated_reclaimed_allocated_bytes)}；仍有其他 hardlink 的物件不計入`);
    if (known(m.drive_reclaimed_D_bytes) && known(m.drive_parked_versions))
      parts.push(`${number(m.drive_parked_versions)} 個版本已暫存 Drive，實際回收 D 配置 ${bytes(m.drive_reclaimed_D_bytes)}`);
    if (known(m.drive_verified_history_versions) && known(m.drive_reclaimable_history_bytes))
      parts.push(`上次清點核對 ${number(m.drive_verified_history_versions)} 個已驗證歷史版本，可排入回收的 D 配置 ${bytes(m.drive_reclaimable_history_bytes)}`);
    if (known(m.drive_review_count)) {
      const counts = [[m.drive_review_parked, "已暫存"], [m.drive_review_enrolled, "待交接"],
        [m.drive_review_verification_pending, "待原始檔案核對"], [m.drive_review_retained, "依引用保留"],
        [m.drive_review_identity_unavailable, "待核對版本身分"]];
      const breakdown = counts.filter(([value]) => value > 0).map(([value, label]) => `${number(value)} ${label}`);
      parts.push(`${number(m.drive_review_count)} 個固定歷史版本已清點 · ${breakdown.join(" · ")}`);
    }
    if (known(m.drive_job_versions)) parts.push(`本包涵蓋 ${number(m.drive_job_versions)} 個固定版本`);
    if (known(m.source_collector_check_epoch)) parts.push(`下載器下次檢查於 ${date(m.source_collector_check_epoch * 1000)}`);
    if (known(m.source_collector_eligible_epoch)) parts.push(`依來源排程，下個可用時段為 ${date(m.source_collector_eligible_epoch * 1000)}`);
    if (known(m.personal_copy_released_bytes)) {
      parts.push(`Drive 已取得 ${number(m.personal_copy_cloud_files)} 檔、${bytes(m.personal_copy_cloud_bytes)}`);
      parts.push(`D 槽已實際釋出 ${bytes(m.personal_copy_released_bytes)}`);
      if (m.personal_copy_held > 0) parts.push(`${number(m.personal_copy_held)} 檔保留，待核對`);
      if (m.personal_copy_retire_retries > 0) parts.push(`${number(m.personal_copy_retire_retries)} 檔已在雲端，本機回收待重試`);
      if (m.personal_copy_upload_retries > 0) parts.push(`${number(m.personal_copy_upload_retries)} 檔待重新傳輸`);
      if (known(m.personal_copy_last_closed_epoch)) parts.push(`最近確認回收於 ${date(m.personal_copy_last_closed_epoch * 1000)}`);
      if (m.personal_copy_pending_classes > 0) parts.push(`還有 ${number(m.personal_copy_pending_classes)} 類工作在量測完成速度`);
      if (m.personal_copy_uncounted > 0) parts.push(`${number(m.personal_copy_uncounted)} 檔於中斷後確認已移除，釋出量未計入`);
    }
    if (m.drive_provider_checksum === 1) parts.push("已核對 Drive 回報的 SHA-256、大小與檔案身分");
    if (known(m.drive_direct_latest_total)) {
      parts.push(`新版還原清冊 ${number(m.drive_direct_latest_completed)}／${number(m.drive_direct_latest_total)} 份已同步`);
      if (known(m.drive_direct_verified_bytes)) parts.push(`Drive 已核對 ${bytes(m.drive_direct_verified_bytes)}`);
      if (m.drive_direct_latest_pending > 0) parts.push(`${number(m.drive_direct_latest_pending)} 份新版待核對來源證據`);
      if (m.drive_direct_history_total > 0)
        parts.push(`固定歷史清冊 ${number(m.drive_direct_history_completed)}／${number(m.drive_direct_history_total)} 份已同步 · ${number(m.drive_direct_history_already_staged || 0)} 份原封包已暫存 · ${number(m.drive_direct_history_retired)} 份依原收據退役 · ${number(m.drive_direct_history_recovery_waived || 0)} 份舊缺件依既有處置保留紀錄 · ${number(m.drive_direct_history_identity_pending)} 份待核對`);
      if (m.drive_direct_history_deduplicated_bytes > 0)
        parts.push(`固定歷史清冊的共用內容為 ${bytes(m.drive_direct_history_deduplicated_bytes)}，依 SHA-256 一次上傳`);
    }
    if (known(m.catalog_seal_E_reclaimed_bytes)) parts.push(`E 槽封包已回收 ${bytes(m.catalog_seal_E_reclaimed_bytes)}`);
    if (m.catalog_seal_unbound_packs > 0) parts.push(`E 槽還有 ${number(m.catalog_seal_unbound_packs)} 包／${bytes(m.catalog_seal_unbound_bytes)} 待核對來源收據`);
    if (known(m.drive_oauth_verified_objects))
      parts.push(`已核對 ${number(m.drive_oauth_verified_objects)} 個既有檔案，讀回 ${number(m.drive_oauth_verified_indexes || 0)} 份還原索引`);
    if (known(m.history_cumulative_reclaimed_bytes) && known(m.history_cumulative_versions))
      parts.push(`歷史回收已完成 ${number(m.history_cumulative_versions)} 個版本，累計估計釋放 D ${bytes(m.history_cumulative_reclaimed_bytes)}；這是已完成批次，非目前執行進度`);
    if (m.history_anchor_missing === 1)
      parts.push("舊回收工作的中繼版本已不存在；本次只確認現行清冊沒有其他歷史版本，未證明世代後繼或舊資料可還原");
    if (known(m.discarded_allocated_bytes) && row.kind === "local_testing_cleanup") parts.push(`已刪除本機測試副本，回收 WSL 配置 ${bytes(m.discarded_allocated_bytes)}`);
    if (known(m.discarded_allocated_bytes) && row.kind === "d_testing_cleanup") parts.push(`已刪除舊測試副本，回收 D 配置 ${bytes(m.discarded_allocated_bytes)}`);
    if (known(m.discarded_allocated_bytes) && row.kind === "workspace_testing_cleanup") parts.push(`已回收 E 舊測試副本 ${bytes(m.discarded_allocated_bytes)}；小型驗收結果與原始資料保留`);
    if (known(m.discarded_allocated_bytes) && row.kind === "vast_testing_cleanup") parts.push(`已刪除指定舊測試副本，回收 Vast 配置 ${bytes(m.discarded_allocated_bytes)}；不代表 D 或 NAS 驗收`);
    if (row.kind === "training_rescue_capture" && known(m.D_observed_free_bytes) && known(m.D_reserve_bytes))
      parts.push(`上次保全排程觀察 D 可用 ${bytes(m.D_observed_free_bytes)}，保留門檻 ${bytes(m.D_reserve_bytes)}`);
    if (row.kind === "training_rescue_references" && known(m.rescue_protected_bindings))
      parts.push(`現有 ${number(m.rescue_protected_bindings)} 個固定來源身分受保護${known(m.rescue_last_reconciled_epoch) ? `；上次完成盤點 ${date(m.rescue_last_reconciled_epoch * 1000)}` : ""}`);
    if (row.kind === "workspace_transport_comparison") {
      if (known(m.same_files)) parts.push(`一致 ${number(m.same_files)} 檔`);
      if (known(m.different_files)) parts.push(`內容不同 ${number(m.different_files)} 檔`);
      if (known(m.missing_files)) parts.push(`E 未找到 ${number(m.missing_files)} 檔`);
      if (known(m.unstable_files) && m.unstable_files) parts.push(`讀取中變動 ${number(m.unstable_files)} 檔`);
      if (known(m.unavailable_files) && m.unavailable_files) parts.push(`無法確認 ${number(m.unavailable_files)} 檔`);
    }
    if (row.kind === "workspace_transport" && known(m.stale_mount_namespaces) && m.stale_mount_namespaces) parts.push(`尚有 ${number(m.stale_mount_namespaces)} 個舊掛載命名空間`);
    if (row.kind === "workspace_partial_cold_readback" && known(m.partial_exact_full_files)
        && known(m.partial_empty_files) && known(m.partial_cold_bytes)) {
      parts.push(`D 正本已完整讀回 ${bytes(m.partial_cold_bytes)}；${number(m.partial_exact_full_files)} 個暫存與完整物件相同、${number(m.partial_empty_files)} 個空檔；暫存回收與 NAS 驗收另計`);
    }
    if (known(m.files_held) && m.files_held) parts.push(`保留 ${number(m.files_held)} 檔待核對`);
    if (row.kind === "packed_archive_placement" || row.kind === "packed_archive_total") {
      if (m.archive_selected_historical === 1) parts.push("本輪優先搬移仍需保留的舊封裝，原版本與內容不變");
      if (known(m.archive_placed_bytes) && known(m.archive_head_bytes)) parts.push(`本輪開始時，E 已有 ${bytes(m.archive_placed_bytes)}／${bytes(m.archive_head_bytes)}`);
      if (known(m.archive_D_reclaimed_bytes) && m.archive_D_reclaimed_bytes) parts.push(`已回收 D 配置空間 ${bytes(m.archive_D_reclaimed_bytes)}`);
      if (known(m.archive_shared_D_objects) && m.archive_shared_D_objects) parts.push(`${number(m.archive_shared_D_objects)} 個共用物件保留 D`);
    }
    if (row.kind === "ordinary_archive") {
      if (known(m.ordinary_history_versions_removed)) parts.push(`已回收 ${number(m.ordinary_history_versions_removed)} 個非研究舊版本`);
      if (known(m.ordinary_history_reclaimed_bytes)) parts.push(`D 已釋放配置空間 ${bytes(m.ordinary_history_reclaimed_bytes)}`);
      if (known(m.ordinary_history_coverage_protected) && m.ordinary_history_coverage_protected) parts.push(`${number(m.ordinary_history_coverage_protected)} 個舊版本仍含獨有原始路徑，繼續保留`);
    }
    if (row.kind === "provider_originals") {
      if (known(m.retained_original_roots)) parts.push(`C 檔案系統仍有 ${number(m.retained_original_roots)}／${number(m.total_original_roots)} 個回復入口`);
      if (known(m.selected_copy_bytes)) parts.push(`本輪 E 已驗證邏輯量 ${bytes(m.selected_copy_bytes)}；不是 C 可回收量`);
    }
    if (known(m.planned_reclaim_allocated_bytes)) parts.push(`清冊預計回收 ${bytes(m.planned_reclaim_allocated_bytes)}；尚未釋放`);
    if (known(m.planned_source_files)) parts.push(`清冊 ${number(m.planned_source_files)} 個檔案`);
    if (known(m.penguin_packs) && known(m.vast_packs)) parts.push(`Penguin ${number(m.penguin_packs)} · Vast ${number(m.vast_packs)}`);
    if (known(m.retained_packs)) parts.push(`沿用 ${number(m.retained_packs)} 份固定驗證證據`);
    if (known(m.pending_batches)) parts.push(`待掃描 ${number(m.pending_batches)} 批`);
    if (row.kind === "whole_root_refresh" && known(m.whole_root_registered)
        && known(m.whole_root_eligible) && known(m.whole_root_due) && known(m.whole_root_ambiguous)) {
      const closed = known(m.whole_root_closed) ? ` · 已封存歷史 ${number(m.whole_root_closed)} 個` : "";
      parts.push(`登錄 ${number(m.whole_root_registered)} 個來源根目錄 · 本輪可排 ${number(m.whole_root_eligible)} 個 · 已到期 ${number(m.whole_root_due)} 個 · 待釐清 ${number(m.whole_root_ambiguous)} 個${closed}；數字為本次嘗試前的觀測`);
    }
    if (row.kind === "catalog_export" && known(m.attempt_number)) parts.push(`第 ${number(m.attempt_number)} 次嘗試`);
    if (row.kind === "lake_relay" && known(m.attempt_number)) parts.push(`接收端已嘗試 ${number(m.attempt_number)} 次`);
    if (known(m.pending_bytes)) parts.push(`接收端待傳 ${bytes(m.pending_bytes)}`);
    if (known(m.active_jobs)) parts.push(`${row.kind === "vast_spool" ? "Vast 預驗證" : "NAS 管線"}目前 ${number(m.active_jobs)} 個工作`);
    if (row.kind === "vast_spool" && known(m.blocked_items) && m.blocked_items) parts.push(`${number(m.blocked_items)} 個封包暫緩並由原排程重試`);
    if (known(m.queued_jobs)) parts.push(`上次回報待排 ${number(m.queued_jobs)} 筆`);
    if (known(m.last_cycle_accepted_jobs)) parts.push(`該輪已驗收 ${number(m.last_cycle_accepted_jobs)} 筆`);
    if (known(m.retry_jobs) && m.retry_jobs) parts.push(`待重試 ${number(m.retry_jobs)} 筆`);
    if (known(m.rejected_jobs) && m.rejected_jobs) parts.push(row.kind === "vast_spool"
      ? "前次暫存回收結果待對帳" : `未通過 ${number(m.rejected_jobs)} 筆`);
    article.append(make("p", "storage-operation-amount", parts.join(" · ") || "等待原程序提供工作量"));
    if (m.candidate_inventory_total_estimated === 1) {
      article.append(make("p", "storage-clock", "本階段分母採上次完整來源清冊估計；完成後會重核。此處是清冊檢查進度，尚未代表複製或回收完成。"));
    }
    if (row.kind === "vast_spool" && row.phase === "verify_primary_sources") {
      article.append(make("p", "storage-copy", "Vast 空間不足：正逐批完整核對已還原 D 固定版本的原始封包，通過後才檢查並回收對應的遠端可重建暫存。這不是刪除 D 原件或 NAS 驗收。"));
    }
    if (row.kind === "vast_spool" && row.phase === "unlink_verified_transport") {
      article.append(make("p", "storage-copy", "本批 D 原件已核對；正在檢查遠端物件鎖與程序引用，逐項回收符合條件的暫存。"));
    }
    if (row.kind === "vast_spool" && m.rejected_jobs) {
      article.append(make("p", "storage-copy storage-operation-capacity-wait", "上次遠端回收的結果未能完整確認，已停止自動回收並保留原紀錄，等待對帳。"));
    }
    if (row.kind === "vast_spool" && m.retry_jobs) {
      article.append(make("p", "storage-copy storage-operation-capacity-wait", "遠端同步狀態或掃描請求暫時無法確認，原排程會在空間允許時重試；掃描請求不代表資料已同步。"));
    }
    if (row.kind === "vast_spool" && known(m.discarded_allocated_bytes) && m.discarded_allocated_bytes > 0) {
      article.append(make("p", "storage-copy", `此佇列累計回收 ${bytes(m.discarded_allocated_bytes)} 的 Vast 可重建暫存；不等於目前淨空間，也不刪除 D 正本。`));
    }
    if (!row.complete_evidence && row.reason_code === "physical_capacity" && known(m.source_free_bytes) && known(m.source_reserve_bytes)) {
      article.append(make("p", "storage-copy storage-operation-capacity-wait",
        `${row.kind === "vast_spool" ? "Vast 暫存磁碟" : row.kind === "migration_publication" ? "D 槽" : "來源磁碟"}可用 ${bytes(m.source_free_bytes)}，此管線保留 ${bytes(m.source_reserve_bytes)}。空間達標後原排程接續。`));
    }
    const lease = row.receiver_readiness;
    if (!row.complete_evidence && row.reason_code === "receiver_readiness" && lease?.observed_at_utc) {
      article.append(make("p", "storage-copy storage-operation-receiver-wait",
        `接收許可${lease.state === "future" ? "的來源時間異常" : "已過期"}：原量測 ${date(lease.observed_at_utc)}（台北）${lease.valid_until_utc ? `，有效至 ${date(lease.valid_until_utc)}` : ""}；等待 lab203 原執行者重新檢查。每分鐘狀態更新不會延長許可。`));
    }
    if (row.kind === "migration_publication" && row.phase === "packing_changed_small_files" && known(m.processed_source_files)) {
      article.append(make("p", "storage-clock", `來源檔已處理 ${number(m.processed_source_files)}${known(m.total_source_files) ? `／${number(m.total_source_files)}` : ""} 個${known(m.processed_source_bytes) ? ` · 原始內容 ${bytes(m.processed_source_bytes)}${known(m.total_source_bytes) ? `／${bytes(m.total_source_bytes)}` : ""}` : ""}；與上方階段計數重疊，不代表 NAS 傳輸或還原完成。`));
    }
    if (row.kind === "migration_publication" && m.producer_seal_reused_files > 0) {
      article.append(make("p", "storage-clock", `沿用下載時的 SHA-256 ${number(m.producer_seal_reused_files)} 個檔案 · ${bytes(m.producer_seal_reused_bytes)}`));
    }
    if (row.kind === "migration_publication" && m.prepared_control_reused_files > 0) {
      article.append(make("p", "storage-clock", `沿用已核對的固定分片與控制檔 ${number(m.prepared_control_reused_files)} 個 · ${bytes(m.prepared_control_reused_bytes)}`));
    }
    if (row.kind === "migration_publication" && m.source_hash_reused_files > 0) {
      article.append(make("p", "storage-clock", `沿用原檔的 SHA-256 ${number(m.source_hash_reused_files)} 個 · ${bytes(m.source_hash_reused_bytes)}`));
    }
    if (row.kind === "finmind_history_handoff" && known(m.finmind_history_E_preflight_files)) {
      const afterCommit = ["checking_finmind_readers", "switching_finmind_readers", "verifying_finmind_readers",
        "retiring_finmind_history_C", "C_history_retired"].includes(row.phase);
      const liveReaders = row.phase === "retiring_finmind_history_C" || row.phase === "C_history_retired";
      const finished = row.phase === "C_history_retired" && row.complete_evidence;
      const schedule = make("details", "storage-operation-receipt");
      rememberDetails(schedule, "storage/task/schedule/" + row.id);
      schedule.append(make("summary", "", "FinMind 歷史讀取交接時程"));
      schedule.append(make("p", "storage-copy", `新版 D 清冊 · ${afterCommit ? "已提交" : "等 FinMind 發布器提交，完成時間待估"}`));
      schedule.append(make("p", "storage-copy", `下載器與網站改由 E 按需讀取 · ${liveReaders ? "已切換並核對" :
        afterCommit ? "核對部署與掛載中" : "D 提交後接續"}`));
      const end = liveReaders && row.eta?.state === "estimated" && row.eta.completion_at_utc
        ? `預估 ${date(row.eta.completion_at_utc)}（台北）` : "取得回收速率後估時";
      schedule.append(make("p", "storage-copy", `回收 C 副本 · ${finished ? "已完成" :
        liveReaders ? `已回收 ${number(m.finmind_history_C_reclaimed || 0)} 檔，${end}` : "正式讀取核對後接續"}`));
      article.append(schedule);
    }
    if (row.kind === "finmind_history_handoff" && known(m.finmind_history_D_verified_files)) {
      const details = [`D 已逐檔讀回 ${number(m.finmind_history_D_verified_files)} 檔`];
      if (known(m.finmind_history_D_verified_bytes)) details.push(bytes(m.finmind_history_D_verified_bytes));
      if (known(m.finmind_history_C_verified_files)) details.push(`C 三棵目錄已核對 ${number(m.finmind_history_C_verified_files)} 檔`);
      if (known(m.finmind_history_E_preflight_files)) details.push(`E 按需還原實測 ${number(m.finmind_history_E_preflight_files)} 檔`);
      if (m.finmind_history_C_workers) details.push(`C 核對使用 ${number(m.finmind_history_C_workers)} 個程序`);
      if (m.finmind_history_C_reused_files) details.push(`本次沿用已驗證檔案 ${number(m.finmind_history_C_reused_files)} 個`);
      if (known(m.finmind_history_C_reclaimed)) details.push(`C 已回收 ${number(m.finmind_history_C_reclaimed)} 檔`);
      article.append(make("p", "storage-clock", details.join(" · ")));
    } else if (row.kind === "migration_publication" && row.subject === "finmind-free" && known(m.finmind_previous_inventory_completed_epoch)) {
      article.append(make("p", "storage-clock", `上一版清冊實際讀完時間 ${date(new Date(m.finmind_previous_inventory_completed_epoch * 1000).toISOString())}`));
    } else if (row.kind === "finmind_workspace_reclaim" && known(m.finmind_history_E_reclaimed_copy_bytes)) {
      article.append(make("p", "storage-copy", `E 舊暫存已回收 ${bytes(m.finmind_history_E_reclaimed_copy_bytes)} · 保留未符合固定 D 清冊的成員或分區 ${number(m.finmind_history_E_unmatched_copies || 0)} 件。`));
    } else if (row.kind === "finmind_history_handoff" && known(m.finmind_history_readback_samples)) {
      const samples = m.finmind_history_readback_samples;
      const reclaimed = m.finmind_history_C_reclaimed;
      const staging = m.finmind_history_empty_staging;
      article.append(make("p", "storage-clock",
        `D 到 E 核對通過 ${number(samples)}／3 個子樹樣本 · C 已回收 ${number(reclaimed)} 檔` +
        (staging > 0 ? ` · ${number(staging)} 個空暫存檔未列入封存` : "")));
    }
    const amount = p.metric === "bytes" ? p.completed_bytes : p.completed_items;
    const total = p.metric === "bytes" ? p.total_bytes : p.total_items;
    const censusEstimate = row.eta?.scope === "finmind_source_census_estimate" && known(m.finmind_census_estimated_files);
    if (censusEstimate) {
      article.append(bar(p.completed_items, m.finmind_census_estimated_files, "已清點檔案占預估工作量"));
      article.append(make("p", "storage-clock", `已清點 ${number(p.completed_items)} 檔／預估 ${number(m.finmind_census_estimated_files)} 檔。上輪 ${number(m.finmind_census_previous_files)} 檔中，本輪沿用固定歷史 ${number(m.finmind_census_excluded_files)} 檔。實際檔數隨增量變動。`));
    } else if (row.phase !== "waiting_accepted_transport") article.append(bar(amount, total,
      row.phase === "workspace_seed_copy" && p.metric === "items" ? "rsync 清單檢查進度，尚未讀回驗收" : "本階段計量進度"));
    if (known(p.completed_bytes) && known(p.total_bytes) && p.total_bytes > 0
        && known(p.completed_items) && known(p.total_items) && p.total_items > 0) {
      article.append(make("p", "storage-clock storage-operation-two-counters",
        `資料量 ${bytes(p.completed_bytes)}／${bytes(p.total_bytes)}（${percentage(p.completed_bytes, p.total_bytes).toFixed(2)}%） · 項目 ${number(p.completed_items)}／${number(p.total_items)}（${percentage(p.completed_items, p.total_items).toFixed(2)}%）；兩者代表不同工作量。`));
    }
    if (typeof p.percent === "number") {
      let suffix = "";
      if (row.phase === "waiting_new_sealed_packs") suffix = " · 等候新封包";
      else if (!row.complete_evidence && p.percent >= 100) {
        suffix = ["source_local_E_prepared", "source_local_E_prepared_ready"].includes(row.phase)
          ? " · 等待寫入 D" : " · 等待正式驗收";
      }
      article.append(make("p", "storage-clock",
        `${row.phase === "waiting_new_sealed_packs" ? "目前候選" : "本階段"} ${p.percent.toFixed(2)}%${suffix}`));
    }
    const eta = row.eta || {};
    let estimate = row.complete_evidence && ["local_testing_cleanup", "d_testing_cleanup", "workspace_testing_cleanup"].includes(row.kind)
      ? `固定測試清單清理完成 ${date(row.observed_at_utc)}（台北）；這是直接刪除回執，並非冷庫或 NAS 還原證明。`
      : row.complete_evidence ? `本範圍完成 ${date(row.observed_at_utc)}（台北）；已通過原程序驗收。`
      : row.phase === "waiting_accepted_transport" ? "目前沒有待回收的已驗收副本；新批次驗收後由原排程接續。"
        : `完成時間：${displayedReason && eta.message === row.reason ? "尚無可用估計" : eta.message || "等待工作量與速度取樣"}`;
    if (binanceAfterClose) {
      estimate = "完成時間待估：盤後開始核對後，才有實際速度與進度可供估算。";
    }
    if (eta.state === "estimated" && known(eta.remaining_seconds) && eta.completion_at_utc) {
      estimate = `${censusEstimate ? "FinMind 來源清點粗估完成" : eta.scope === "remaining_source_content" ? "來源內容核對預估完成" : eta.scope === "rsync_filelist_estimate" ? "rsync 清單檢查粗估完成" : "本階段預估完成"} ${date(eta.completion_at_utc)}（台北；剩 ${duration(eta.remaining_seconds)}）`;
      if (censusEstimate) estimate += "。封裝、D 槽提交及讀取交接另計";
      if (known(eta.fastest_seconds)) estimate += ` · 最快 ${duration(eta.fastest_seconds)}`;
      if (known(eta.slowest_seconds)) estimate += `／較慢 ${duration(eta.slowest_seconds)}`;
      else if (known(eta.fastest_seconds)) estimate += "／較慢上界待估";
      if (typeof eta.rate_per_second === "number") estimate += ` · ${eta.unit === "bytes" ? bytes(Math.round(eta.rate_per_second)) : eta.rate_per_second.toFixed(2) + " 項"}/s`;
      if (eta.scope === "remaining_source_content") estimate += "；依組內逐檔進度估算，後續封存提交與還原另計。";
      if (eta.scope === "rsync_filelist_estimate") estimate += "；依近期檔案清單檢查速度粗估，不包含傳輸尾端、完整 SHA 讀回與路徑切換。";
    }
    if (row.phase === "censusing_source" && known(eta.rate_per_second) && !eta.completion_at_utc)
      estimate += ` · 近期每秒清點 ${number(Math.round(eta.rate_per_second))} 檔`;
    if (row.kind === "archive_workspace_reclaim" && state.data?.archive_return) {
      const live = state.data.archive_return;
      estimate = live.forecast && !live.stale
        ? `依已核對封包與 D 淨空間變化，整批預計 ${date(live.forecast.finish_at)} 完成（台北）。`
        : "回存與核對的最新工時請見上方 E 工作卷回存 D 冷庫。";
    }
    article.append(make("p", "storage-operation-estimate", estimate));
    const lifecycle = row.kind === "offline_replay_pair" && row.subject === "offline-workset-shioaji-sdk"
      ? row.lifecycle_forecast || {} : {};
    const lifecycleCurrent = !row.stale && (!row.progress_stale || row.complete_evidence);
    if (lifecycleCurrent && lifecycle.state === "estimated" && lifecycle.completion_at_utc) {
      article.append(make("p", "storage-operation-estimate storage-operation-lifecycle",
        `永豐 SDK 整體預估完成 ${date(lifecycle.completion_at_utc)}（台北；剩 ${duration(lifecycle.remaining_seconds)}）` +
        ` · 較快情境 ${duration(lifecycle.fastest_seconds)}／較慢情境 ${duration(lifecycle.slowest_seconds)}` +
        "。包含 D 發布、讀取交接及 C 副本回收；目前階段隨實際速度更新，後續階段依本機分段實測粗估，可信度低，會隨負載調整。"));
    }
    if (row.subject === "offline-workset-shioaji-sdk" && known(m.candidate_C_files_reclaimed)
        && known(m.candidate_C_files_total) && m.candidate_C_files_total > 0) {
      const reclaimed = m.candidate_C_files_reclaimed;
      const total = m.candidate_C_files_total;
      const allocation = known(m.candidate_C_allocated_bytes_reclaimed)
        ? ` · 日誌估計已釋出 ${bytes(m.candidate_C_allocated_bytes_reclaimed)}` : "";
      article.append(make("p", "storage-clock storage-operation-retirement-progress",
        `C 槽已回收 ${number(reclaimed)}／${number(total)} 檔（${percentage(reclaimed, total).toFixed(2)}%）${allocation}`));
    }
    if (row.subject === "offline-workset-shioaji-sdk" && row.phase === "offline_replay_pack"
        && m.candidate_sdk_cache_enabled === 1) {
      article.append(make("p", "storage-copy",
        `${number(m.candidate_sdk_read_workers)} 路預讀、單一循序封裝；本輪 E 內容核對命中 ${number(m.candidate_sdk_cache_hits)} 檔、回退 C 原件 ${number(m.candidate_sdk_cache_fallbacks)} 檔。每檔仍核對原始 SHA。`));
    }
    if (row.kind === "offline_replay_pair" && (row.subject?.startsWith("offline-candidate-") || m.candidate_working_set === 1)) {
      const stages = [...(row.subject === "offline-workset-shioaji-sdk" ? [["candidate_sdk_writer_ready", "C／E 完整核對與 SDK 寫入交接 E；C 基底保留"]] : []),
        ["candidate_source_indexed", "來源清冊與 SHA 核對"], ["candidate_E_sealed", "E 循序封裝"],
        ["candidate_D_published", "D 發布"], ["candidate_reader_ready", "固定版本讀取交接"],
        ...(m.candidate_working_set === 1 ? [["candidate_original_reader_ready", "E 工作副本、原路徑及執行命名空間交接"]] : []),
        ...(row.subject === "offline-workset-shioaji-sdk"
          ? [["candidate_E_clean", "E 暫存封包清理"], ["candidate_C_retired", "C 舊副本回收"]]
          : [["candidate_C_retired", "C 舊副本回收"], ["candidate_E_clean", "E 暫存封包清理"]])];
      const detail = make("details", "storage-operation-receipt");
      rememberDetails(detail, "storage/task/phases/" + row.id);
      detail.append(make("summary", "", `${stages.length} 階段排程與完成時間`));
      const forecastIds = {candidate_sdk_writer_ready: "e_copy", candidate_source_indexed: "index",
        candidate_E_sealed: "repack", candidate_D_published: "d_new", candidate_reader_ready: "reader",
        candidate_original_reader_ready: "e_handoff", candidate_E_clean: "old_gc", candidate_C_retired: "retire"};
      const forecasts = new Map(lifecycleCurrent && lifecycle.state === "estimated"
        ? (lifecycle.stages || []).map(stage => [stage.id, stage]) : []);
      const next = stages.findIndex(([key]) => m[key] !== 1);
      stages.forEach(([key, name], i) => {
        const state = m[key] === 1 ? "已完成" : i === next && row.state === "blocked" ? "等待條件解除"
          : i === next && row.state === "running" ? "進行中" : "依序接續";
        const projected = forecasts.get(forecastIds[key]);
        const end = m[key] !== 1 && projected?.completion_at_utc
          ? `；階段完成粗估 ${date(projected.completion_at_utc)}（台北）`
          : i === next && eta.state === "estimated" && eta.completion_at_utc
          ? `；本階段預估 ${date(eta.completion_at_utc)}（台北）`
          : m[key] === 1 ? "" : "；完成時間待該階段吞吐量取樣";
        detail.append(make("p", "storage-copy", `${i + 1}. ${name}：${state}${end}`));
      });
      detail.append(make("p", "storage-copy", "後續階段沿原排程自動接續；單階段預估不代表整份資料已遷移。按需還原使用 E，預設一天租約，使用中的檔案保留。"));
      if (m.candidate_working_set === 1) detail.append(make("p", "storage-copy",
        "原路徑保持可讀，執行命名空間交接沿用原掛載限制。SDK／研究工作副本位於 E；後續 E 新寫入不代表已進 D，工作副本不使用舊版不可變 READY 自動清除。"));
      article.append(detail);
    }
    if (row.owner_deadline_at_utc && row.reason_code === "handoff_archive_legacy_timeout") {
      const deadline = Date.parse(row.owner_deadline_at_utc);
      article.append(make("p", "storage-clock storage-operation-capacity-wait", Number.isFinite(deadline) && deadline <= Date.now()
        ? `舊版本輪時限 ${date(row.owner_deadline_at_utc)}（台北）已到；等待原排程確認並續跑。`
        : `舊版本輪時限 ${date(row.owner_deadline_at_utc)}（台北）；到期後由原排程續跑，這不是完成時間。`));
    }
    for (const [key, label] of [["completion_forecast", "目前批次預估完成"], ["queue_forecast", "目前可執行佇列預估完成"]]) {
      const forecast = row[key] || {};
      const current = !row.stale && (!row.progress_stale || row.complete_evidence);
      let text;
      if (current && forecast.state === "estimated" && forecast.completion_at_utc) {
        text = `${label} ${date(forecast.completion_at_utc)}（台北；剩 ${duration(forecast.remaining_seconds)}）`;
        if (known(forecast.fastest_seconds) && known(forecast.slowest_seconds)) text += ` · 最快 ${duration(forecast.fastest_seconds)}／較慢 ${duration(forecast.slowest_seconds)}`;
        text += ` · 依近期 ${number(forecast.sample_count)} 批完整流程估算${forecast.confidence === "low" ? "，樣本少、可信度低" : ""}`;
        if (known(forecast.estimated_jobs)) text += ` · ${number(forecast.estimated_jobs)} 批`;
      } else if (current && forecast.state === "overdue") {
        text = `${label}：原估 ${date(forecast.previous_completion_at_utc)} 已超時；保留原估計，等待新進度，不延後重置倒數。`;
      } else if (key === "queue_forecast" && current && ["sampling", "partial"].includes(forecast.state)) {
        text = `${label}：${number(forecast.unknown_jobs)} 批尚缺工作量或同類完整耗時樣本，取樣後自動更新。`;
      } else if (key === "queue_forecast" && current && forecast.state === "idle") {
        text = forecast.retry_jobs ? "目前沒有可立即執行的回收批次；等待原失敗條件修復及重試。" : "目前可執行回收佇列已空；後續新驗收批次仍由原排程接續。";
      }
      if (text) {
        if (forecast.retry_jobs && forecast.state !== "idle") text += ` 另有 ${number(forecast.retry_jobs)} 批等待重試，完成時間取決於原阻擋解除。`;
        article.append(make("p", `storage-operation-estimate storage-operation-${key.replaceAll("_", "-")}`, text));
      }
    }
    article.append(make("p", "storage-clock storage-operation-checked",
      `本次檢查 ${date(row.checked_at_utc)}（台北） · ${row.complete_evidence ? "驗收完成" : "進度回報"} ${date(row.observed_at_utc)}`));
    if (!row.complete_evidence) {
      const follow = row.stale ? {} : row.continuation || {};
      const headHandoffBlocked = row.state === "blocked" &&
        ["repack_foreign_head_wait", "retirement_current_head"].includes(row.reason_code);
      const text = row.stale ? "本次尚未取得新觀測，無法確認自動接續狀況"
        : row.kind === "remote_archive_format"
          ? "每分鐘核對政策採用回執；實際傳輸仍依原備份啟用狀態、接收條件及資料驗收接續"
        : headHandoffBlocked && follow.automatic
          ? row.reason_code === "retirement_current_head"
            ? "符合條件且已有新 D 版本的公開資料，需檢查遠端狀態與交接；交接排程狀態另行顯示，尚未完成的版本仍保留。"
            : "E 封裝已準備，仍需完成新 D 版本及跨節點交接；目前不會直接回收舊版。"
        : follow.owner_running ? "原排程本輪工作中；各項條件通過後接續"
        : follow.automatic && follow.next_check_at_utc ? `自動接續已啟用 · 下次排程檢查 ${date(follow.next_check_at_utc)}（台北）`
          : follow.automatic && follow.check_due ? "已到原排程檢查時間；等待最新執行回報"
            : follow.automatic ? "自動接續已啟用；下一次執行時間待原排程回報"
              : "尚未確認自動接續排程";
      article.append(make("p", "storage-clock storage-operation-continuation", text));
      if (follow.window_guard_reason === "tw_day_trade_priority_window" && follow.work_not_before_utc)
        article.append(make("p", "storage-clock storage-operation-priority-window",
          `當沖優先時段內僅檢查啟動條件；最早 ${date(follow.work_not_before_utc)}（台北）可嘗試工作，仍須其他條件通過。`));
      if (row.next_attempt_at_utc && !row.stale) {
        const binanceWindow = binanceAfterClose;
        article.append(make("p", "storage-clock", binanceWindow
          ? `台股保護時段結束後，最早 ${date(row.next_attempt_at_utc)}（台北）由原排程開始檢查；不是完成時間。`
          : `原程序預定重試 ${date(row.next_attempt_at_utc)}（台北）；每分鐘資訊檢查不會提前重跑驗證。`));
      }
      if (row.next_observation_at_utc && !row.stale) article.append(make("p", "storage-clock storage-operation-next-observation",
        `${Date.parse(row.next_observation_at_utc) < Date.now() ? "已到資訊檢查時間" : "下次資訊檢查"} ${date(row.next_observation_at_utc)}（台北）；每 60 秒更新，與開始／完成時間分開。`));
    }
    const details = make("details", "storage-operation-receipt");
    details.dataset.operationDetail = row.id;
    rememberDetails(details, "storage/task/receipt/" + row.id);
    const clockLabel = row.kind === "transport" && row.notification_observation === "retry"
      ? "通知重試觀測時間" : `原始${row.complete_evidence ? "驗收" : "進度"}時間`;
    details.append(make("summary", "", "量測時間與證據範圍"), make("p", "storage-copy", row.scope),
      make("p", "storage-clock", `${clockLabel} ${date(row.observed_at_utc)}（台北）${row.progress_stale && !row.complete_evidence ? " · 等待原工作回報新計數" : ""}`));
    if (row.kind === "transport" && row.notification_observation === "retry") details.append(make("p", "storage-clock",
      `上次實際同步通知${row.last_scan_observed_at_utc ? ` ${date(row.last_scan_observed_at_utc)}（台北）` : "時間未知"}；重試觀測不代表同步或 NAS 驗收。`));
    const ownerLabels = {active: "執行中", activating: "本輪工作中", inactive: "等待原排程", failed: "最近一輪失敗", deactivating: "停止中"};
    if (ownerLabels[row.owner_state] && !row.complete_evidence) details.append(make("p", "storage-clock", `本次原執行者觀測：${ownerLabels[row.owner_state]}；程序活動與進度計數分開顯示。`));
    if (row.activity_at_utc) details.append(make("p", "storage-clock", `程序活動 ${date(row.activity_at_utc)}（台北）；活動時間不替代進度收據。`));
    if (row.kind === "vast_spool") details.append(make("p", "storage-clock",
      `本輪候選清點${row.inventory_at_utc ? ` ${date(row.inventory_at_utc)}（台北）` : "時間尚未提供"}；來源持續新增封閉包，下輪清點會更新候選總量。`));
    if (row.reason && !row.complete_evidence) details.append(make("p", "storage-copy", row.reason));
    if (row.next_attempt_at_utc && row.kind !== "workspace_source_handoff") details.append(make("p", "storage-clock", `原佇列預定重試 ${date(row.next_attempt_at_utc)}（台北）；過期時間不代表正在執行。`));
    if (known(m.admission_available_bytes)) details.append(make("p", "storage-copy", `接收端可再接納 ${bytes(m.admission_available_bytes)}；不代表 NAS 已完成。`));
    if (known(m.lab_reclaimed_allocated_bytes)) details.append(make("p", "storage-copy", `lab203 累積回收 ${bytes(m.lab_reclaimed_allocated_bytes)}；與本機 WSL 分開計算。`));
    article.append(details);
    return article;
  }
  function renderOtherOperations() {
    const target = $("storage-operation-other-tasks");
    if (!$("storage-operations-more").open) { target.replaceChildren(); return; }
    const cards = operationList.rows.slice(0, operationList.visible).map(operationCard);
    if (operationList.rows.length > operationList.visible) {
      const button = make("button", "", `再顯示 100 項（還有 ${number(operationList.rows.length - operationList.visible)} 項）`);
      button.type = "button";
      button.addEventListener("click", () => {
        operationList.visible += 100;
        renderOtherOperations();
      });
      cards.push(button);
    }
    target.replaceChildren(...cards);
  }
  function renderArchivePolicy(policy, observerStale) {
    const target = $("storage-archive-policy");
    if (!policy || policy.contract !== "stockagent.storage_archive_plan.v1") {
      target.replaceChildren(make("p", "storage-copy", "等待原觀測器提供儲存分工與增量設定。"));
      return;
    }
    const window = policy.daily_merge_window;
    const period = `${String(window.start_hour).padStart(2, "0")}:00–${String(window.end_hour).padStart(2, "0")}:00`;
    const mode = policy.migration_window?.mode;
    const schedule = observerStale ? "設定快照已過期，等待本次觀測。"
      : mode === "continuous" ? "本機遷移全天執行，包含休市與開盤。各項交接驗收完成後，自動切回例行增量。"
      : `${mode === "incremental_only" ? "本機遷移已驗收，已切回例行增量。" : ""}每日 ${period}（台北）整理增量。`
        + (policy.daily_window_open ? "目前在例行合併時段。" : policy.next_daily_merge_start_at_utc
          ? `下次例行合併 ${date(policy.next_daily_merge_start_at_utc)}（台北）。` : "");
    const names = {catalog:"固定來源", D_residency:"D 回存", repacking:"封裝",
      old_generations:"舊封包", C_retirement:"C 交接", daily_baseline:"例行基底"};
    const pending = Object.entries(policy.migration_window?.pending || {}).filter(([key]) => names[key]);
    const queue = pending.map(([key, count]) => `${names[key]} ${known(count) ? number(count) : "等候核對"}`).join(" · ");
    const packingTarget = policy.dataset_pack_mode === "no_byte_split"
      ? "按資料集聚合，不按固定容量切包；保留資料夾邊界與有界記憶體緩衝。"
      : policy.dataset_pack_target_bytes > 0 ? `按資料集封裝，目標每包約 ${bytes(policy.dataset_pack_target_bytes)} 原始成員。`
        : "封裝大小設定待確認。";
    const transferTarget = policy.transfer_wave_mode === "available_capacity"
      ? "舊包交接依 E 槽實體與檔案系統可用空間，扣除工作預留量及其他寫入工作後自動分批，無固定 GiB 上限。"
      : policy.maximum_transfer_wave_bytes > 0 ? `舊包交接每批最多 ${bytes(policy.maximum_transfer_wave_bytes)}。`
        : "舊包交接容量設定待確認。";
    const packing = `${packingTarget}${transferTarget}`;
    const versioning = policy.ordinary_history_retention === "current-and-research-pins"
      && policy.physical_version === "reuse_immutable_parts_and_sha256_chunks"
      ? "冷庫完整清冊重用既有物件，新增或修訂內容才增加封存負載；研究固定版本共用未變內容。普通中間版本由原引用回收器清理，舊版獨有資料與服務依賴繼續保留。"
      : "普通版本保留政策尚未取得有效設定。";
    const gap = policy.general_raw_retirement_enabled === false
      ? "尚待完成：一般原始工作檔的自動回收未全面啟用；FinLab／FinMind／TEJ 等仍需逐來源接妥按需讀取。使用中的 raw 先保留，不把它標成遷移完成。"
      : policy.general_raw_retirement_enabled == null ? "原始工作檔回收設定尚未確認；各來源仍依自己的讀取能力與原回收條件處理。"
        : "已宣告一般來源回收設定；實際就緒與刪除仍依逐來源收據判定。";
    target.replaceChildren(make("h4", "", "封裝、版本與增量設定"),
      make("p", "storage-copy", versioning), make("p", "storage-copy", packing),
      make("p", "storage-copy", "來源合併：已登錄的資料按自然鍵採最新值，保留舊版獨有歷史與現行獨有路徑；尚未逐筆比較的來源另外標示，不把選用新版當成完整歷史驗收。"),
      make("p", "storage-clock", schedule),
      ...(!observerStale && mode === "continuous" && queue ? [make("p", "storage-copy", `待驗收 · ${queue}`)] : []),
      make("p", "storage-policy-gap", gap));
  }

  function renderLocalArchitecture(value, activity) {
    const target = $("storage-local-architecture");
    if (!target) return;
    const previousCensus = target.querySelector("[data-c-wsl-inventory]");
    const censusWasFocused = previousCensus?.querySelector("summary") === document.activeElement;
    if (!value || value.contract !== "stockagent.local_storage_architecture.v1") {
      target.replaceChildren(make("p", "storage-copy", "本機架構摘要等待量測。")); return;
    }
    const roles = make("div", "storage-archive-roles");
    for (const row of value.roles || []) {
      const item = make("div", "storage-archive-role");
      item.append(make("strong", "", row.label), make("p", "storage-copy", row.purpose),
        make("p", "storage-copy", `已用 ${bytes(row.used_bytes)} · 可新增量保守上限 ${bytes(row.available_bytes)}`),
        make("p", "storage-clock", `${date(row.capacity_observed_at_utc)} · 尚未扣服務與封裝預留空間`),
        make("p", "storage-clock", `已分類 ${row.classification_is_lower_bound ? "至少 " : ""}${bytes(row.classified_bytes)}${row.classification_state !== "complete" ? "，目錄清點尚未完整" : "（已登錄目錄）"}；${date(row.classification_observed_at_utc)}${row.classification_stale ? " · 舊觀測" : ""}`));
      roles.append(item);
    }
    const queue = value.queued_work || {};
    const progress = `本機遷移工作：${number(queue.running || 0)} 執行中、${number(queue.waiting || 0)} 排隊、${number(queue.blocked || 0)} 等待條件。不同來源與 E 整理可並行，D 提交及刪除依原引用鎖輪轉。`;
    const hold = known(value.unknown_objects) ? `未確認來源 ${number(value.unknown_objects)} 個（${bytes(value.unknown_bytes)}）留在 E，證據確認後自動接續。` : "未確認來源清冊等待更新。";
    const raw = value.general_raw_retirement_enabled ? "已登錄來源依各自交接收據回收。"
      : "一般 raw 工作檔的按需讀取尚未全部接妥，因此不會全面刪除；現行服務、研究引用與獨有資料保留。";
    const scratch = value.empty_metadata_maintenance || {};
    target.replaceChildren(make("h4", "", "本機架構現況與下一步"), roles,
      make("p", "storage-copy", progress), make("p", "storage-copy", hold), make("p", "storage-copy", raw),
      make("p", "storage-clock", `WSL 與 C、E 工作卷與 E 實體碟是包含關係，容量不相加。整體完成時間仍待來源與引用交接確認；各階段時間見下方。${value.local_only_lookup ? " 本輪來源查找限本機。" : ""}`));
    const latestFootprint = value.encoded_footprint;
    const footprint = latestFootprint?.previous_complete || latestFootprint;
    if (footprint?.contract === "stockagent.encoded_archive_footprint.v1") {
      const detail = make("div", "storage-archive-role");
      detail.dataset.encodedFootprint = "true";
      if (latestFootprint.previous_complete) {
        detail.append(make("p", "storage-clock", `顯示最近一次完整盤點。更新於 ${date(latestFootprint.observed_at_utc)} 的這一輪仍有 ${number(latestFootprint.incomplete_datasets)} 個命名空間待核對，已觀測部分共 ${bytes(latestFootprint.retained_encoded_bytes)}。`));
      }
      if (footprint.basis === "individual_namespace_receipts") {
        detail.append(make("p", "storage-clock", `個別清冊量測期間 ${date(footprint.earliest_observation_utc)} 至 ${date(footprint.observed_at_utc)}。${footprint.stale ? "這批量測已超過十二小時。" : ""}等待整批磁碟盤點更新。`));
      }
      detail.append(make("strong", "", "冷封存需要多少空間"),
        make("p", "storage-copy", `D 單份冷庫的編碼容量已依 SHA 去重。現行版本 ${bytes(footprint.current_encoded_bytes)}，另加歷史獨用 ${bytes(footprint.history_only_encoded_bytes)}，合計 ${bytes(footprint.retained_encoded_bytes)}。E 按需使用的空間另計。`),
        make("p", "storage-copy", `近七個完整台北曆日，留存封包首次出現在清冊的日均 ${bytes(footprint.last_seven_full_days_first_reference_bytes / 7)}，單日最高 ${bytes(footprint.last_seven_full_days_peak_first_reference_bytes)}。包含回補及重封裝；來源每日新增須另計。`),
        make("p", "storage-clock", `${date(footprint.observed_at_utc)} · ${number(footprint.namespace_count)} 個已觀測命名空間、${number(footprint.manifest_count)} 個版本。${footprint.incomplete_datasets ? `另有 ${number(footprint.incomplete_datasets)} 個命名空間待觀測。` : ""}容量含還原清冊，磁碟配置、熱工作集及可回收量另計。`));
      const delta = footprint.since_last_complete_census;
      const published = footprint.last_seven_full_days_observed_incremental;
      if (published) detail.append(make("p", "storage-copy",
        `近七日有新增計量的日常發布 ${number(published.publications)} 次，異動檔案 ${bytes(published.changed_file_logical_bytes)}，新增封存編碼 ${bytes(published.installed_encoded_bytes)}。`));
      detail.append(make("p", "storage-clock", delta
        ? `自 ${date(delta.from_utc)}，首次觀測到的新編碼 ${bytes(delta.first_observed_bytes)}；留存量淨變化 ${delta.net_retained_bytes < 0 ? "−" : "+"}${bytes(Math.abs(delta.net_retained_bytes))}。`
        : "兩次完整盤點後顯示期間新增編碼與留存量淨變化。"));
      target.append(detail);
    }
    if (scratch.state !== "unknown") target.append(make("p", "storage-copy",
      `閒置空索引維護：本輪已釋放 ${bytes(scratch.allocated_bytes_reclaimed)}${known(scratch.cumulative_allocated_bytes_reclaimed) ? `；歷來 ${number(scratch.retired_indexes_total || 0)} 個索引共釋放 ${bytes(scratch.cumulative_allocated_bytes_reclaimed)}` : ""}；${date(scratch.observed_at_utc)}。每小時沿既有維護排程核對，原始資料與冷庫物件不在此清理範圍。`));
    if (activity?.metrics) {
      const group = make("div", "storage-archive-role");
      group.append(make("strong", "", "每日資料量"), make("p", "storage-clock",
        `截至 ${activity.as_of_day} 的完整曆日（台北）${activity.stale ? " · 舊觀測" : ""}。各列的計量方式不同。`));
      for (const [id, label] of [
        ["observed_daily_merge_encoded_bytes", "原排程有完成收據的日常增量封存"],
        ["shioaji_last_modified_file_bytes", "永豐現存檔案修改量"],
        ["finmind_complement_current_task_bytes", "FinMind 一般與補充任務帳列量"],
        ["finmind_sponsor_current_task_bytes", "FinMind Sponsor 任務帳列量"],
        ["finlab_quota_window_peak_sample_bytes", "FinLab 官方流量取樣（日最高）"],
        ["C_WSL_net_volume_bytes", "C 上的 WSL 淨變化"], ["E_ext4_net_volume_bytes", "E 工作卷淨變化"],
        ["D_net_volume_bytes", "D 實體卷淨變化"]]) {
        const row = activity.metrics[id];
        if (row) group.append(make("p", "storage-copy", `${label}　${row.mean_bytes < 0 ? "−" : ""}${bytes(Math.abs(row.mean_bytes))}／日 · 近 ${row.calendar_days} 日，${row.days_with_records} 日有紀錄`));
      }
      target.append(group);
    }
    const census = value.c_wsl_inventory;
    if (census?.contract === "stockagent.c_wsl_inventory.v1") {
      const details = make("details", "storage-operation-details");
      details.dataset.cWslInventory = "true";
      rememberDetails(details, "storage/c-wsl-inventory");
      details.append(make("summary", "", "C／WSL 大份資料：用途、可移項目與保留原因"),
        make("p", "storage-clock", `盤點紀錄 ${date(census.observed_at_utc)}${census.stale ? " · 舊觀測" : ""}；${census.full_scan_complete ? "已完成本輪登錄目錄掃描" : "尚有未涵蓋或掃描中變動的目錄"}。不同列可能有父子或共用 inode 關係，容量不相加。`));
      if (census.source_roots?.rows?.length) {
        details.append(make("h5", "", "C 的 10 個資料目錄"),
          make("p", "storage-clock", `配置量取樣 ${date(census.source_roots.observed_at_utc)}${census.source_roots.stale ? " · 舊觀測" : ""}。工作狀態與工期每分鐘刷新。`));
        for (const row of census.source_roots.rows) {
          const line = make("div", "storage-archive-role");
          const size = row.scan_state === "complete" ? bytes(row.allocated_bytes)
            : known(row.allocated_bytes) ? `已量測至少 ${bytes(row.allocated_bytes)}` : "容量量測中";
          const counted = known(row.parts_total) && row.scan_state !== "complete"
            ? ` · 掃描 ${number(row.parts_measured || 0)}／${number(row.parts_total)} 部分` : "";
          line.append(make("strong", "", row.id), make("p", "storage-copy", size + counted));
          if (row.D_manifest_at_utc) line.append(make("p", "storage-clock", `D 已有封存清冊 ${date(row.D_manifest_at_utc)}`));
          if (row.previous_E_handoffs) line.append(make("p", "storage-clock", `已有 ${number(row.previous_E_handoffs)} 個子範圍交接至 E。`));
          if (row.retention_reason) line.append(make("p", "storage-copy", row.retention_reason));
          if (row.task) {
            const eta = row.task.eta?.completion_at_utc;
            line.append(make("p", "storage-copy", `${row.task.phase_label || "等待原排程"}${row.task.reason ? ` · ${row.task.reason}` : ""}${eta ? ` · 本階段預估 ${date(eta)}` : " · 等待本階段工期取樣"}`));
          }
          details.append(line);
        }
      }
      for (const row of census.rows || []) {
        let progress = "";
        if (known(row.enrolled_datasets)) progress = ` · ${number(row.completed_datasets)}／${number(row.enrolled_datasets)} 份完成，已回收 ${bytes(row.reclaimed_allocated_bytes)}${known(row.E_working_copies) ? `；E 工作副本 ${number(row.E_working_copies)} 份` : ""}`;
        details.append(make("p", "storage-copy", `${row.label}：盤點 ${bytes(row.allocated_bytes)}${progress}。${row.reason}`));
      }
      target.append(details);
      if (censusWasFocused) details.querySelector("summary")?.focus({preventScroll: true});
    }
  }
  function renderReturnPipeline(value) {
    const panel = $("storage-return-pipeline");
    panel.hidden = value?.contract !== "stockagent.archive_return_progress.v1";
    if (panel.hidden) return;
    const ref = value.reference;
    const summary = ref ? `自 ${date(ref.at)} 起，已完成 ${number(ref.returned_objects)}／${number(ref.objects)} 包，回存並回收 ${bytes(ref.returned_bytes)}／${bytes(ref.bytes)}。` : "";
    const small = known(ref?.small_objects) && known(value.small_objects)
      ? `小於 64 MiB 的封包已回收 ${number(ref.small_objects - value.small_objects)}／${number(ref.small_objects)} 包，尚餘 ${number(value.small_objects)} 包。`
      : known(value.small_objects) && value.small_objects ? `其中 ${number(value.small_objects)} 包小於 64 MiB。` : "";
    $("storage-return-summary").textContent = `${summary}尚餘 ${number(value.remaining_objects)} 包，共 ${bytes(value.remaining_bytes)}。` +
      small;
    const bar = $("storage-return-bar");
    bar.hidden = !ref;
    if (ref) { bar.max = ref.bytes || 1; bar.value = ref.returned_bytes; }
    const fc = value.forecast;
    const runway = value.migration_runway;
    let runwayStatus = "";
    if (runway) {
      runwayStatus = `D 槽遷移目標 ${bytes(runway.target_bytes)}。`;
      if (runway.shortfall_bytes === 0) {
        runwayStatus += "已達目前目標。";
      } else {
        runwayStatus += `還差 ${bytes(runway.shortfall_bytes)}。`;
        if (runway.finish_at) {
          runwayStatus += `依 D 槽實際可用空間的淨增加速度，預估 ${date(runway.finish_at)} 達標（台北）。`;
          if (runway.fast_at !== runway.slow_at) {
            runwayStatus += `較快至較慢的估計為 ${date(runway.fast_at)}～${date(runway.slow_at)}。`;
          }
        } else {
          runwayStatus += "正在量測可用空間的淨變化。";
        }
      }
    }
    const forecast = fc && fc.bytes_per_second > 0
      ? `預計整批 ${date(fc.finish_at)} 完成（台北）。取樣${duration(fc.sample_seconds)}，已完成速度 ${(fc.bytes_per_second * 3600 / 1024 ** 3).toFixed(1)} GiB／小時。` +
        (fc.fast_at !== fc.slow_at ? `較快與較慢觀測為 ${date(fc.fast_at)}～${date(fc.slow_at)}。` : "")
      : value.remaining_objects === 0 && fc ? `已於 ${date(fc.finish_at)} 核對 E 槽回存佇列已清空。`
      : value.stale ? "等待新的工作收據以更新工期。"
      : value.forecast_waiting_for_D_release ? "回存等待 D 槽釋出空間，預估時間將在新收據確認後更新。"
      : value.forecast_sampling_after_D_release ? "D 槽已釋出空間，正在用恢復後的收據重算完成時間。"
      : "正在量測已完成封包與 D 淨空間的變化，再更新整批完成時間。";
    let comparison = "";
    if (ref?.compare_finish_at && value.remaining_objects) {
      const goal = Date.parse(ref.compare_finish_at), observed = Date.parse(value.observed_at);
      const hours = (goal-observed)/3600000;
      if (hours <= 0) {
        comparison = ` 上次預估 ${date(ref.compare_finish_at)}，已逾時。`;
      } else if (fc?.finish_at) {
        const pace = (value.remaining_bytes / 1024**3 / hours).toFixed(1);
        comparison = ` 上次預估 ${date(ref.compare_finish_at)}，依本次估計${Date.parse(fc.finish_at) <= goal ? "可趕上" : "會延後"}，接下來至少需 ${pace} GiB／小時。`;
      }
    }
    const recent = Number.isFinite(fc?.recent_bytes_per_second) && fc.recent_bytes_per_second >= 0 && fc.recent_sample_seconds > 0 ?
      `最近 ${Math.round(fc.recent_sample_seconds/60)} 分鐘實際回收 ${(fc.recent_bytes_per_second*3600/1024**3).toFixed(1)} GiB／小時。` : "";
    const measured = fc?.measured_work_fraction > 0 ?
      `取樣期間，D 空間整理與封包回存的實測作業時間占 ${Math.round(fc.measured_work_fraction*100)}%。` : "";
    $("storage-return-eta").textContent = [forecast + comparison + recent + measured, runwayStatus].filter(Boolean).join(" ");
    const reasons = {D_capacity:"等待 D 可寫空間", E_reader:"等待 E 讀者釋放檔案", publication_lock:"等待發布鎖",
      dataset_versions:"等待版本程序釋鎖", source_replication:"等待複寫鎖", catalog:"等待目錄鎖",
      public_publisher:"等待公開庫釋鎖", private_publisher:"等待私有庫釋鎖",active_object_reader:"等待檔案讀者",
      windows_transport:"等待 Windows 磁碟通道重試",native_readback:"等待完整讀回",return_retry:"原排程已安排重試",
      stale_receipt:"等待原程序更新",capacity_wait:"等待暫存空間",no_candidate:"盤點可處理封包",
      backup_stream:"等待既有備份工作",D_installer:"等待 D 提交程序",
      retirement_intent:"等待 D 舊封包回收程序讓出下一批",retirement_turn:"等待 D 舊封包回收程序完成本批"};
    const holder = {E_return:"E 回存程序",D_funding:"D 釋放空間程序",versions:"資料版本程序",research:"研究版本程序",install:"D 提交程序",backup:"既有備份程序",retirement:"舊封包回收程序"};
    const held = key => holder[value[key]] ? `（${holder[value[key]]}持鎖）` : "";
    const current = value.phase;
    let next = (reasons[value.return_blocker] || "等待下一包") + held("return_blocker_holder");
    if (value.return_blocker === "D_capacity" && [value.D_free,value.D_reserve,value.D_prepared].every(known)) {
      const available = Math.max(0, value.D_free-value.D_reserve-value.D_prepared);
      next += `。D 可用 ${bytes(value.D_free)}，其中保留 ${bytes(value.D_reserve)}、待提交預留 ${bytes(value.D_prepared)}，本批可寫 ${bytes(available)}。`;
    }
    const activeSize = bytes(value.active_bytes);
    const details = {
      fund: `原排程累計核對 ${number(value.D_verified)} 包，釋出 ${bytes(value.D_saved)}。目前${value.funding_state === "encoding" ? "正在壓縮" : reasons[value.blocker] || (value.D_gap === 0 ? "可供回存" : "由排程接續")}${held("blocker_holder")}`,
      copy: current === "copy" ? `本包已寫入 ${bytes(value.active_copied_bytes)}／${activeSize}` : current ? "本包已寫入 D" : next,
      verify: current === "verify" ? `逐位元組核對 ${activeSize}` : current === "retire" ? "本包已通過完整讀回" : "待 D 寫入完成",
      retire: current === "retire" ? "核對 E 讀者與索引，回收本包" : `原排程累計已回收 ${bytes(value.E_reclaimed)}`
    };
    const titles = {fund:"D 釋出空間",copy:"E 寫入 D",verify:"D 獨立讀回",retire:"E 交接及回收"};
    const body = $("storage-return-stages");
    body.replaceChildren();
    for (const key of Object.keys(titles)) {
      const row = make("tr"), item = value.stages[key];
      const label = make("th", "", titles[key]); label.scope = "row"; row.append(label);
      const a = item.finish_from && date(item.finish_from), z = item.finish_to && date(item.finish_to);
      const migrationFunding = key === "fund" && runway?.shortfall_bytes > 0;
      const finish = migrationFunding ? (runway.finish_at ? date(runway.finish_at) : "量測 D 淨變化")
        : z ? a && a !== z ? `${a}～${z}` : z : value.forecast_waiting_for_D_release ? "等待 D 槽釋出" : "取樣中";
      row.append(make("td", "", details[key]), make("td", "", item.active_finish_at ? date(item.active_finish_at)
        : value.stale ? "等待新收據" : current === key || key === "fund" && value.funding_state === "encoding" ? "取樣中" : "—"),
        make("td", "", finish),
        make("td", "", migrationFunding ? `還差 ${bytes(runway.shortfall_bytes)}`
          : item.work_seconds === 0 ? "已足夠" : Number.isFinite(item.work_seconds) ? duration(item.work_seconds) : "取樣中"));
      body.append(row);
    }
    $("storage-return-clock").textContent = `容量及排程取樣 ${date(value.observed_at)} · 回存程序 ${date(value.return_at)} · 最近回存進展 ${date(value.progress_at || value.return_at)} · 釋放空間收據 ${date(value.funding_at)}。各階段逐包交接，整批預估包含等待時間。`;
  }
  function renderSqlite(value, operations) {
    const panel = $("storage-sqlite-delta");
    panel.hidden = value?.contract !== "stockagent.sqlite_compaction_progress.v1";
    if (panel.hidden) return;
    const rows = value.members;
    const old = rows.filter(r => r.old_verified).length, current = rows.filter(r => r.new_verified).length;
    const written = rows.reduce((n,r) => n + (r.new_encoded_bytes || 0),0);
    const measured = rows.filter(r => known(r.avoided_encoded_bytes));
    const avoided = measured.reduce((n,r) => n + r.avoided_encoded_bytes,0);
    const minute = seconds => `${number(Math.ceil(seconds / 60))} 分鐘`;
    const at = seconds => date(new Date(seconds * 1000).toISOString());
    $("storage-sqlite-bar").max = 2*rows.length;
    $("storage-sqlite-bar").value = old+current;
    $("storage-sqlite-progress").textContent = `原版本已還原 ${old}／${rows.length}，新版已提交且還原 ${current}／${rows.length}。取樣於 ${at(value.observed_at_epoch)}。`;
    const audited = value.retention_checked_at_epoch ? `已核對回收，這批舊包在 D 釋出 ${bytes(value.D_reclaimed_bytes)}。` : "新舊版全數驗收後核對這批舊包可回收的空間。";
    const savings = measured.length ? `${number(measured.length)} 個分塊增量版本比單獨編碼少寫 ${bytes(avoided)}。` : "";
    $("storage-sqlite-space").textContent = `已提交的新編碼 ${bytes(written)}。${savings}${audited}原版本仍引用 ${number(value.D_reference_protected_objects)} 個舊包。`
      + (known(value.D_all_measured_unlinks_bytes) ? `全冷庫自本輪起，經刪除最後硬連結實測共回收 ${bytes(value.D_all_measured_unlinks_bytes)}。` : "")
      + (known(value.benchmark_reclaimed_bytes) ? `測試封存另釋出 ${bytes(value.benchmark_reclaimed_bytes)}。` : "");
    const reasons = {D_capacity:"等 D 可寫空間",E_capacity:"等 E 工作空間",owner_busy:"等目前持鎖工作交接",reader_rollout:"等讀取端驗收",retry:"等原排程重試",source_identity:"等來源身分核對",protected:"原版本仍有引用",unobserved:"待取樣"};
    const phases = {checking_original:"正在還原原版",waiting:"已排程",encoding:"正在封裝或驗證新版",checking_successor:"正在還原新版",complete:"新舊版皆已還原",unobserved:"待取樣"};
    const writable = known(value.D_available) && known(value.D_reserve)
      ? Math.max(0, value.D_available - value.D_reserve - (value.D_priority_reserved || 0)) : null;
    const funded = known(writable) && known(value.E_remaining_bytes) && writable >= value.E_remaining_bytes;
    const returns = operations?.tasks?.find(r => r.kind === "archive_workspace_reclaim");
    const released = returns?.metrics?.archive_E_reclaimed_bytes;
    const nextGap = value.pending_returns === 0 && value.smallest_E_object_bytes > 0 && known(writable)
      ? Math.max(0, value.smallest_E_object_bytes - writable) : null;
    $("storage-sqlite-return").textContent = `E 待回 D 共 ${number(value.E_remaining_objects)} 個封包、${bytes(value.E_remaining_bytes)}。`
      + (known(writable) ? `D 可用 ${bytes(value.D_available)}，保留 ${bytes(value.D_reserve)}，本批可寫 ${bytes(writable)}。` : "")
      + (nextGap > 0 ? `最小一包 ${bytes(value.smallest_E_object_bytes)}，再釋出 ${bytes(nextGap)} 即有空間回存一包。` : "")
      + (known(released) ? `回存排程累計已釋出 E ${bytes(released)}（${date(returns.observed_at_utc)}）。` : "");
    const census = $("storage-sqlite-census");
    census.hidden = !Number.isFinite(value.D_census_epoch);
    census.textContent = census.hidden ? "" : `${at(value.D_census_epoch)} 的 D 本機盤點中，${number(value.D_census_candidates)} 個物件（${bytes(value.D_census_candidate_bytes)}）未列入現存清冊。回收須另核對準備紀錄與可還原的副本。`;
    const timeText = value.complete_eta_epoch ? `整體估計 ${at(value.complete_eta_epoch)}。`
      : `整體完成時間待估，${funded ? "等待封裝與交接的實測速度" : "D 可寫空間仍不足以回存整批"}。`;
    const transfer = known(value.E_transfer_min_seconds) && known(value.E_transfer_max_seconds)
      ? `空間就緒後，按已量得的回存速度，純傳輸約 ${minute(value.E_transfer_min_seconds)}～${minute(value.E_transfer_max_seconds)}。` : "";
    const verifyTime = current < rows.length && known(value.verification_work_seconds)
      ? `依原版還原實測，待驗新版的逐檔讀回工作量約 ${minute(value.verification_work_seconds)}，另計封裝和等待。` : "";
    $("storage-sqlite-eta").textContent = `${verifyTime}${timeText}${transfer}`;
    $("storage-sqlite-members").replaceChildren(...rows.map(r => make("p","storage-copy",
      `${r.label} · 原版${r.old_verified ? "已還原" : "待驗證"}，${phases[r.state]}`
      + (r.new_verified ? (r.codec === 4 ? ` · 分塊增量，新增 ${bytes(r.new_encoded_bytes)}，少寫 ${bytes(r.avoided_encoded_bytes)}` : ` · 沿用現有資料物件，新增 ${bytes(r.new_encoded_bytes)}`) : "")
      + (r.reason ? ` · ${reasons[r.reason]}` : "")
      + (r.stage_eta_epoch ? ` · 此階段預計 ${at(r.stage_eta_epoch)} 完成` : "")
      + (r.completed_at_epoch ? ` · 完成於 ${at(r.completed_at_epoch)}` : r.work_seconds > 0 ? ` · 原版還原實測 ${minute(r.work_seconds)}` : ""))));
  }

  function renderPreparedDispatch(plan, tasks, observerStale, funding, policy) {
    const budget = $("storage-dispatch-budget"), target = $("storage-dispatch-rows");
    const stale = observerStale || plan?.stale;
    const dailyWindow = policy?.daily_merge_window;
    const dailyHours = dailyWindow && [dailyWindow.start_hour, dailyWindow.end_hour]
      .map(hour => `${String(hour).padStart(2, "0")}:00`).join("–");
    $("storage-dispatch-sequence").textContent = "E 清點與封裝 → D 逐包寫入 → D 讀回核對 → E 回收。"
      + (observerStale ? "" : policy?.migration_window?.mode === "continuous" ? "本機遷移全天執行，開盤照常接續。"
        : dailyHours ? `例行增量整理 ${dailyHours}（台北）。` : "");
    const available = known(plan?.D_available_bytes) && known(plan.D_floor_bytes)
      ? Math.max(0, plan.D_available_bytes - plan.D_floor_bytes) : null;
    budget.textContent = !plan ? "等待原排程的容量核對結果。" : stale
      ? `上次派工觀測 ${date(plan.observed_at_utc)}，等待新一輪結果。`
      : `派工核對 ${date(plan.observed_at_utc)} · 目前可派工 ${number(plan.ranked_count)} 批 · D 可供新寫入 ${bytes(available)}（預留 ${bytes(plan.D_floor_bytes)}） · E 工作卷可用 ${bytes(plan.E_available_bytes)}、實體可用 ${bytes(plan.E_host_available_bytes)} · 歷史暫存已驗收 ${number(plan.completed_history_count)} 批`
        + (plan.next_check_at_utc ? ` · 下次排程檢查 ${date(plan.next_check_at_utc)}` : "");
    const phases = {queued: "已排隊", read_D: "核對 D 固定歷史版本", unlink_E: "依日誌回收 E 暫存",
      complete: "D 讀回及 E 回收完成", install_committed: "D 清冊已提交", install_cleaned: "D 已提交，E 工作副本已回收"};
    const states = {waiting: "等待派工", waiting_relief: "等待 D 回收", running: "執行中", running_relief: "回收 D 空間",
      waiting_capacity: "等待 D 寫入餘量", waiting_historical_proof: "等待舊版本或日誌核對", waiting_original_owner: "原程序執行中",
      waiting_head_transition: "等待來源交接", waiting_dedup: "驗證可共用內容", waiting_v3_activation: "等待本機讀取驗收",
      waiting_relief_head_owner: "等待原發布者交接", relief_completed: "舊封包已交接", completed: "已驗收", retrying: "待原排程重試"};
    const errors = {capacity: "重新核對 D 餘量", workspace_capacity: "重新核對 E 實體和工作卷容量",
      owner_busy: "原鎖使用中", retirement_turn: "等待原回收程序交棒", relief_reader_busy: "暫存有讀取引用",
      foreign_head_wait: "等待來源交接", trading_priority: "交易保護時段"};
    const dispatches = Array.isArray(plan?.rows) ? plan.rows : [];
    const rows = dispatches.map(row => {
      const entry = make("tr");
      const title = make("th", "", `${known(row.rank) ? `${row.rank}. ` : ""}${row.label || "已登錄資料集"}`);
      title.scope = "row";
      const phase = row.phase !== "queued" ? phases[row.phase] : errors[row.error] || states[row.state];
      let status = phase || "等待原程序";
      if (row.E_only_priority && row.state !== "completed") status = `E 保有完整副本，優先回存 · ${status}`;
      if (known(row.D_installed_objects) && known(row.D_install_total_objects))
        status += ` · D 已寫入 ${row.D_installed_objects}／${row.D_install_total_objects} 個物件（${bytes(row.D_installed_bytes)}）`;
      if (row.state !== "completed" && row.D_install_batch_bytes > 0) status += ` · 下一個物件需 ${bytes(row.D_install_batch_bytes)}`;
      if (row.phase === "read_D" && known(row.D_read_bytes) && known(row.D_checked_bytes))
        status += ` · ${bytes(row.D_checked_bytes)}／${bytes(row.D_read_bytes)}`;
      if (row.D_gap_bytes > 0) status += ` · D 還差 ${bytes(row.D_gap_bytes)}`;
      const time = row.completed_at_utc ? `完成 ${date(row.completed_at_utc)}`
        : !stale && row.eta_at_utc ? `讀回估計 ${date(row.eta_at_utc)}`
        : !stale && row.retry_at_utc ? `再查 ${date(row.retry_at_utc)}` : "等待可估時間";
      const recovery = known(row.E_reclaimed_bytes) ? `已回收 ${bytes(row.E_reclaimed_bytes)}`
        : known(row.E_removed_logical_bytes) ? `已移除檔案 ${bytes(row.E_removed_logical_bytes)}（邏輯大小）`
        : known(row.E_reclaimable_bytes) ? `待驗收 ${bytes(row.E_reclaimable_bytes)}` : "—";
      entry.append(title, make("td", "", status),
        make("td", "", `${bytes(row.D_growth_bytes)}／${bytes(row.E_growth_bytes)}`),
        make("td", "", recovery), make("td", "", time));
      return entry;
    });
    const regular = tasks.filter(row => row.kind === "source_local_repack_queue");
    const priority = {running: 0, waiting: 1, blocked: 2, completed: 3};
    const waves = ["local-taifex-public-history", "local-bybit", "finmind-free"];
    const waveTasks = waves.map(subject => tasks.find(row => row.subject === subject && !row.stale
      && row.state === "running" && ["migration", "migration_publication"].includes(row.kind))
      || tasks.find(row => row.subject === subject && row.kind === "migration_publication" && !row.stale)
      || tasks.find(row => row.subject === subject && row.kind === "migration_dependency"
        && !row.stale && known(row.metrics?.source_D_required_bytes))
      || tasks.find(row => row.subject === subject && row.kind === "migration_dependency" && !row.stale
        && row.reason_code !== "latest_successor_history_not_compared")
      || tasks.find(row => row.subject === subject && row.phase === "source_wave_completed" && row.complete_evidence));
    const scheduled = [...waveTasks.filter(Boolean), ...tasks.filter(row => row.kind === "private_subset_reuse"
      && !waveTasks.some(wave => wave?.subject === row.subject))];
    const dependencies = scheduled.sort((a, b) => (priority[a.state] ?? 2) - (priority[b.state] ?? 2)).map(task => {
      const entry = make("tr"), label = make("th", "", task.label);
      label.scope = "row";
      const ordinary = regular.find(row => row.subject === task.subject && !row.stale);
      const alternative = task.reason_code === "subset_not_covered" || ordinary?.complete_evidence ? ordinary : null;
      const qualified = !observerStale && (!task.stale || task.complete_evidence);
      const metrics = task.metrics || {};
      const display = alternative || task;
      let status = qualified ? (alternative || task.reason_code === "subset_not_covered"
        ? (alternative ? `原資料集封裝 · ${alternative.phase_label}` : "採原資料集封裝，保留獨有資料")
        : task.state === "running" ? task.phase_label : task.reason || task.phase_label) : "等待新一輪進度";
      if (qualified && !alternative && task.state === "running" && known(task.progress?.completed_items)) {
        status += known(task.progress.total_items)
          ? ` · ${number(task.progress.completed_items)}／${number(task.progress.total_items)} 項`
          : ` · 已處理 ${number(task.progress.completed_items)} 項`;
      }
      if (qualified && !alternative && task.state === "running" && known(task.progress?.completed_bytes) && known(task.progress?.total_bytes)
          && (known(metrics.source_batch_D_encoded_bytes) || known(metrics.source_batch_E_growth_bytes)))
        status += ` · ${bytes(task.progress.completed_bytes)}／${bytes(task.progress.total_bytes)}`;
      if (qualified && known(metrics.control_files_examined)) status += ` · 已查 ${number(metrics.control_files_examined)} 個檔案，固定 ${number(metrics.controls_frozen)} 個控制檔`;
      if (qualified && metrics.subset_D_gap_bytes > 0) status += ` · D 還差 ${bytes(metrics.subset_D_gap_bytes)}`;
      if (qualified && known(metrics.source_D_required_bytes) && known(metrics.source_D_observed_bytes)) {
        const gap = metrics.source_D_required_bytes - metrics.source_D_observed_bytes;
        status += gap > 0 ? ` · D 尚需釋出 ${bytes(gap)}` : " · D 已達本批門檻";
      }
      if (qualified && known(metrics.source_E_required_bytes) && known(metrics.source_E_observed_bytes)) {
        const gap = metrics.source_E_required_bytes - metrics.source_E_observed_bytes;
        status += gap > 0 ? ` · E 尚需釋出 ${bytes(gap)}` : " · E 已達本批門檻";
      }
      if (qualified && metrics.previous_attempt_files > 0 && metrics.previous_attempt_total > 0)
        status += ` · 上次核對 ${number(metrics.previous_attempt_files)}／${number(metrics.previous_attempt_total)} 檔（${bytes(metrics.previous_attempt_bytes)}）`;
      if (qualified && task.previous_source_failure?.message) status += ` · ${task.previous_source_failure.message}`;
      if (qualified && priorPacking(metrics)) status += ` · ${priorPacking(metrics)}`;
      const expected = display.eta?.completion_at_utc;
      const retry = display.next_attempt_at_utc || display.continuation?.next_check_at_utc;
      const sourceFunding = task.reason_code === "physical_capacity" && funding && !funding.stale
        && funding.source_publication?.dataset === task.subject ? funding.source_publication : null;
      let timing = "等待可估時間";
      if (qualified && known(metrics.subset_committed_epoch)) timing = `提交 ${date(new Date(metrics.subset_committed_epoch * 1000).toISOString())}`;
      else if (qualified && expected && Date.parse(expected) > Date.now()) timing = `本階段估計 ${date(expected)}`;
      else if (qualified && sourceFunding?.eta_at_utc && Date.parse(sourceFunding.eta_at_utc) > Date.now())
        timing = `D 寫入空間估計 ${date(sourceFunding.eta_at_utc)}`;
      else if (qualified && retry && Date.parse(retry) > Date.now()) timing = `再查 ${date(retry)}`;
      else if (qualified && display.complete_evidence) timing = `核對 ${date(display.observed_at_utc)}`;
      else if (qualified && task.phase === "censusing_source" && !known(task.progress?.total_items)) timing = "來源清單封閉後可估後續階段";
      const D = known(metrics.source_D_planned_bytes)
        ? `${bytes(metrics.source_D_planned_bytes)} ${metrics.source_D_exact_plan ? "封包實測" : "起始門檻"}（可用需 ${bytes(metrics.source_D_required_bytes)}）`
        : bytes(metrics.source_batch_D_encoded_bytes ?? metrics.subset_D_growth_bytes);
      const E = bytes(metrics.source_batch_E_growth_bytes ?? metrics.subset_E_peak_bytes);
      const reclaimed = known(metrics.archive_E_reclaimed_bytes) ? `已回收 ${bytes(metrics.archive_E_reclaimed_bytes)}` : "—";
      entry.append(label, make("td", "", status),
        make("td", "", `${D}／${E}`), make("td", "", reclaimed), make("td", "", timing));
      return entry;
    });
    const completed = dispatches.findIndex(row => row.state === "completed");
    rows.splice(completed < 0 ? rows.length : completed, 0, ...dependencies);
    if (!rows.length) {
      const entry = make("tr"), cell = make("td", "storage-copy", "本輪沒有待派工的已封閉批次。");
      cell.colSpan = 5;
      entry.append(cell);
      rows.push(entry);
    }
    target.replaceChildren(...rows);
  }

  function renderMigrationHealth(health) {
    const summary = $("storage-migration-health-title");
    const observed = $("storage-migration-health-observed");
    const results = $("storage-migration-health-results");
    const checks = Array.isArray(health?.checks) ? health.checks : [];
    const services = Array.isArray(health?.services) ? health.services : [];
    const available = health?.contract === "stockagent.storage_migration_health.v1" && checks.length > 0;
    const priority = {failed: 0, blocked: 1, unknown: 2, waiting: 3, running: 4, ready: 5};
    const labels = {failed: "失敗", blocked: "有阻礙", unknown: "待證據", waiting: "等待接續", running: "執行中", ready: "可用"};
    const hostFailures = Number.isInteger(health?.host_failed_service_count)
      ? ` · 全機 systemd 失敗 ${number(health.host_failed_service_count)} 項（含一次性工作）` : "";
    summary.textContent = available
      ? `遷移功能與服務檢查 · ${number(health.issues)} 項需處理 · ${number(health.waiting)} 項接續中${hostFailures}`
      : "遷移功能與服務檢查 · 等待新樣本";
    observed.textContent = available ? `最近檢查 ${sampleTime(health.observed_at_utc)}（台北） · 每 60 秒更新`
      : health?.observed_at_utc ? `上次檢查 ${sampleTime(health.observed_at_utc)}（台北），等待更新。` : "等待儲存監控收據。";
    const visible = [...checks, ...services.filter(row => row.state !== "ready")];
    visible.sort((a, b) => (priority[a.state] ?? 6) - (priority[b.state] ?? 6));
    results.replaceChildren(...visible.map(row => {
      const owner = row.owner ? ` · ${row.owner}` : "";
      const nextCheck = row.next_check_at_utc ? ` · 下次檢查 ${date(row.next_check_at_utc)}` : "";
      const remaining = known(row.remaining) && row.remaining > 0 ? ` · 剩 ${number(row.remaining)} 項` : "";
      let capacity = "";
      if (row.id === "E-headroom" || row.id === "D-headroom") {
        const volume = row.id[0];
        const free = health[`${volume}_available_bytes`];
        const reserve = health[`${volume}_target_bytes`];
        const batch = health[`${volume}_next_batch_target_bytes`];
        if (known(free) && known(reserve)) {
          const target = known(batch) && batch > reserve ? batch : reserve;
          const reserved = volume === "E" ? health.E_reserved_growth_bytes : 0;
          capacity = ` · 可用 ${bytes(free)}，保留線 ${bytes(reserve)}`;
          if (known(reserved) && reserved > 0) capacity += `，其他在途預約 ${bytes(reserved)}`;
          if (volume === "D") capacity += `，保留線以上 ${bytes(Math.max(0, free - reserve))}`;
          if (target > reserve) capacity += `，${volume === "D" ? "週轉目標" : "下一批需求"} ${bytes(target)}`;
          if (known(reserved) && target + reserved > free) {
            capacity += `，${volume === "E" ? "日常寫入" : "距週轉目標"}尚差 ${bytes(target + reserved - free)}`;
            if (volume === "D") capacity += "。單包能否提交依實際大小與寫入前量測決定";
          }
          if (volume === "E" && known(health.E_migration_floor_bytes)) {
            const floor = health.E_migration_floor_bytes;
            capacity += known(reserved)
              ? ` · 遷移週轉可用 ${bytes(Math.max(0, free - reserved - floor))}，週轉下限 ${bytes(floor)}`
              : " · 等待在途用量核對";
            if (known(health.funded_pack_bytes)) {
              capacity += ` · E 封裝、D 提交單批預算約 ${bytes(health.funded_pack_bytes)}，寫入前重新核對`;
            }
          }
          if (volume === "D" && known(health.D_codec_max_object_bytes)) {
            capacity += ` · 暫時壓縮單檔可處理 ${bytes(health.D_codec_max_object_bytes)}（含復原所需空間）`;
          }
          if (volume === "D" && known(health.D_benchmark_reclaimed_bytes)) {
            capacity += ` · 舊測試報表壓縮已回收 ${bytes(health.D_benchmark_reclaimed_bytes)}`;
          }
          if (volume === "D" && target > free) {
            const eta = health.D_next_batch_funding_epoch;
            capacity += known(eta) && eta * 1000 > Date.now()
              ? ` · 預估 ${date(new Date(eta * 1000).toISOString())} 達到週轉目標`
              : " · 備足時間等候本批淨可用空間的連續量測";
          }
        }
        if (volume === "D" && health.D_capacity_owner) capacity += ` · 等候${health.D_capacity_owner}交鎖`;
        if (volume === "E" && known(health.E_last_reclaimed_bytes) && health.E_last_reclaimed_at_utc) {
          capacity += ` · ${date(health.E_last_reclaimed_at_utc)} 回收 ${bytes(health.E_last_reclaimed_bytes)}`;
        }
      }
      return make("li", "storage-copy", `${row.label || row.id} · ${labels[row.state]} · ${row.reason}${capacity}${remaining}${owner}${nextCheck}`);
    }));
  }

  // One bounded projection per source, reused by the compact view and the details below.
  const fleet = {work: null, groups: null, snapshotAt: 0, groupsAt: 0, failed: false};
  const overview = id => document.getElementById("fleet-" + id);
  const workLabels = {
    routed: "Binance／OKX 歷史差異", cold: "E 槽其他規格歷史分片", frame: "獨立冷分片",
    reclaim: "D 槽重複副本回收", e_reclaim: "E 工作卷累計回收（WSL）", finmind_reclaim: "D 槽 FinMind 舊件回收",
    regenerated: "D 槽重生整檔回收", pack_review: "D 槽舊封裝換版與回收", head_review: "其他現行版本的保留核對",
    export_dedup: "D 槽匯出暫存去重",
    finmind: "FinMind 正式主版", inventory: "正式版本核對", reader: "指定版本取件",
    partition: "自然分片", drive: "Google Drive 每日備份", tw: "台股公開資料發布",
    cutover: "正式讀者切換", adopt: "主版交接", migration: "架構整合與監測",
  };
  const workUnits = {tables: "個目錄", batches: "批", files: "檔", objects: "個物件",
    datasets: "個資料集", rows: "列", bytes: ""};
  const workStates = {running: "執行中", verifying: "驗證中", waiting: "等待中", blocked: "受阻"};
  const waitReasons = {capacity: "等待足夠空間", reader: "等待讀者完成交接", source: "等待來源更新",
    worker: "等待執行者", authorization: "等待授權", verification: "等待驗證", schedule: "等待原排程",
    idle: "等待服務空檔", changed: "來源已變動，等待重新核對", publication: "等待主版發布",
    dependency: "等待前置批次驗收", transfer: "等待傳輸", evidence: "等待收據", private: "等待私有資料確認",
    locks: "尚未同時取得本批所需的鎖", owner: "原作業仍在使用本批資料", backup: "尚缺本批備份驗證",
    pins: "仍有訓練或服務指定舊版本", implementation: "尚需完成自動接手程式",
    identity: "需重核檔案身分與內容", approval: "需要授權", scan: "尚需核對本批範圍"};
  const reviewRow = row => row.id === "pack_review" || row.id === "head_review";
  const reviewReasons = {replace: "舊指標待切換", newpack: "新包驗證中",
    delta: "只保留差異", adopted: "原件已由新包接手"};
  const handoffLabels = {running: "自動執行中", armed: "已排程接手", blocked: "自動化受阻",
    manual: "需人工接手", unconfirmed: "接手待核"};
  function isPublisherSwitch(row) {
    return row.id === "adopt" && row.unit === "datasets" && row.total === 4;
  }
  function handoffLabel(row) {
    if (reviewRow(row) && row.state === "completed") return "相依已核";
    if (isPublisherSwitch(row)) {
      if (row.state === "waiting" && ["dependency", "idle"].includes(row.reason)) return "已排程接手";
      if (row.state === "verifying") return "自動核驗中";
      if (row.state === "blocked") return "自動化受阻";
    }
    if (row.id === "e_reclaim" && row.backup_state === "running" && !row.automation &&
        !outOfDate(row.backup_observed)) return "備份自動執行中";
    if (!Object.hasOwn(handoffLabels, row.automation)) return "";
    if (row.automation === "manual" && row.reason === "implementation") return "待開發";
    if (row.automation === "armed" && !row.next) return "條件式接手";
    if (row.automation === "running" && row.state === "verifying") return "自動核驗中";
    return handoffLabels[row.automation];
  }
  const workRank = {running: 0, verifying: 1, blocked: 2, waiting: 3, completed: 4};
  function latestRows(rows, keyOf, timeOf) {
    const latest = new Map();
    for (const row of rows) {
      const key = keyOf(row);
      if (!key) continue;
      const previous = latest.get(key);
      if (!previous || (Date.parse(timeOf(row)) || 0) >= (Date.parse(timeOf(previous)) || 0)) latest.set(key, row);
    }
    return [...latest.values()];
  }
  function latestTasks(rows) {
    // Deduplicate *before* summing reclaimed bytes, including completed receipts.
    // Separate datasets never suppress each other. Unscoped tasks keep their receipt identity.
    const key = row => row.subject ? JSON.stringify([row.node_id, row.kind, row.subject]) : row.id || row;
    return latestRows(rows, key, row => row.observed_at_utc);
  }
  function activeTasks(current) {
    const represented = new Map((fleet.work?.jobs || []).map(row => [row.id, row.observed]));
    const taifex = fleet.work?.jobs?.some(row => row.id === "adopt" && row.unit === "files");
    return current.filter(row => {
      if (row.complete_evidence || row.state === "completed" || row.historical_only) return false;
      if (row.kind === "migration_publication" || row.kind === "migration") {
        if (!scheduleOld() && fleet.automation?.activity?.archive_pause === true &&
            ["binance","binance-public-archive","okx"].includes(row.subject) && row.state !== "running") return false;
        const key = row.subject === "yahoo-market" ? "yahoo" : row.subject === "local-openbb" ? "openbb" : null;
        const work = key && migrationWork(key);
        if (work && work.state !== "unconfirmed" &&
            Date.parse(row.observed_at_utc) <= Date.parse(work.observed || fleet.automation.observed)) return false;
      }
      const same = row.kind === "migration_publication" && row.subject === "local-tw-public" ? "tw"
        : row.kind === "migration_publication" && row.subject === "finmind-free" ? "finmind"
        : row.kind === "migration_publication" && row.subject === "local-taifex-public-history" ? (taifex ? "adopt" : "taifex")
        : row.kind === "drive_history" || row.kind === "drive_history_job" ? "drive" : null;
      const authoritative = represented.get(same) || fleet.work?.observed;
      return !same || !authoritative || Date.parse(row.observed_at_utc) > Date.parse(authoritative);
    });
  }
  const storageAmount = n => n < 1000000 ? bytes(n) : (n / 1e9).toLocaleString("zh-TW", {maximumFractionDigits: 3}) + " GB";
  // Cumulative receipt boundary of the standard E batches, never a displayed progress value.
  const standardBatchBoundaryBytes = 905097887744;
  function jobWaitReason(row, measured) {
    if (row.id === "finmind" && row.reason === "capacity") return "工作區索引容量不足，待切換清冊讀取方式";
    if (["regenerated", "pack_review", "head_review", "finmind_reclaim"].includes(row.id) && row.reason === "evidence")
      return "缺少有效的最新收據，已暫停估算";
    if (reviewRow(row)) {
      if (row.automation === "unconfirmed") return "最新收據不一致，換版進度待核";
      if (Object.hasOwn(reviewReasons, row.reason)) return reviewReasons[row.reason];
      if (Object.hasOwn(waitReasons, row.reason)) return waitReasons[row.reason];
      if (measured && row.current === row.total) return "相依核對完成，釋放量依雙端紀錄計算";
      return row.id === "pack_review" ? "待比對封裝成員摘要與指定版本" : "待確認其餘正式指標、訓練與備份引用";
    }
    if (row.id === "regenerated") {
      if (row.reason === "publication") return "等待四個來源的發布程式換代，再核對原件與備份";
      if (row.reason === "reader") return "等正式讀者解除對整檔的引用，再核對兩端";
      if (row.state === "verifying") return "正在核對換代後的檔案身分與原件";
      return "待核對雙端處置條件及讀者相依";
    }
    if (row.id === "finmind_reclaim") {
      if (row.reason === "idle") return "四來源已換版，等原儲存工作結束後自動保護 300 份還原來源";
      if (row.reason === "worker") return "等原換版排程確認十二檔與正式讀者，接著核對 311 件";
      if (row.reason === "publication") return "六份備份已驗，等四個來源換代核實後接手";
      if (row.reason === "pins") return "已保護 300 份還原來源，仍須完成雙端處置";
      if (row.state === "verifying") return "正在核對 300 份還原來源、正式讀者及舊件身分";
    }
    if (isPublisherSwitch(row)) {
      if (row.state === "waiting" && row.reason === "dependency") return "等 D 槽雙端回收程序結束，再核對結案紀錄";
      if (row.state === "waiting" && row.reason === "idle") return "等儲存服務交出發布權";
      if (row.state === "verifying") return "正核對發布程式與正式讀取端";
      if (row.state === "blocked") return row.reason === "changed" ? "版本有變動，須重核受影響的資料源" : "缺少有效的換代收據，須核實目前版本";
    }
    if (row.automation === "unconfirmed") return "收據不一致，需重新核對執行狀態";
    if (row.id === "reclaim" && row.reason === "locks") return "29 把鎖尚未同時可用";
    if (row.id === "reclaim" && row.state === "blocked" && row.reason === "changed" && row.stopped)
      return "發布狀態已變動，須重核本批副本的相依關係";
    if (row.id === "frame" && row.total === 29 && row.unit === "objects") {
      if (row.reason === "owner") return "未確認備份程序仍在執行";
      if (row.reason === "worker") return "等候現有上傳作業交接";
      if (row.state === "running") return "按封裝逐包備份與核對";
    }
    if (row.id === "reclaim" && row.state === "blocked" && row.reason === "verification" && row.stopped)
      return "雙端核對未通過，已停止本批回收";
    if (row.id === "e_reclaim" && row.reason === "reader") {
      if (row.state === "waiting" && row.unit === "bytes" && measured &&
          row.released_bytes >= standardBatchBoundaryBytes && row.current < row.total) {
        return "其餘資料包含其他規格和受保護的分片，須逐批交接讀取端後再回收";
      }
      return "剩餘資料須分批切換讀取端，確認後再回收";
    }
    if (row.id === "reclaim" && row.state === "blocked" && row.reason === "dependency") {
      return "下一批須核對 Windows 和 WSL 的同一份副本及獨立紀錄";
    }
    if (row.id === "reclaim" && row.state === "waiting" && row.reason === "worker") {
      return "儲存或備份作業尚未交接。交接後從上次收據接續，只處理未完成的副本";
    }
    if (row.id === "reclaim" && row.reason === "worker") return "等待儲存與備份作業交接，再核對兩端副本";
    if (row.id === "finmind_reclaim" && row.state === "blocked") {
      if (row.reason === "dependency") return "待確認還原來源保留、正式讀取端與 Windows 同檔獨占檢查";
      if (row.reason === "changed") return "主版或舊件身分變動，需重核差異";
    }
    if (row.id === "finmind_reclaim" && row.reason === "reader") return "待查明哪些服務或訓練仍在讀取舊件";
    return waitReasons[row.reason] || (row.state === "blocked" ? "等待解除阻擋"
      : row.state === "waiting" ? "等待執行條件" : "等待可量測的速度");
  }
  // Always render the observed timer, worker and receipt independently.
  // A fresh monitoring timer is not evidence of a deletion job.
  function outOfDate(value, limit = 300000) {
    const at = Date.parse(value);
    const age = Date.now() - at;
    return !Number.isFinite(age) || age > limit || age < -30000;
  }
  function scheduleOld() {
    return fleet.scheduleFailed || !fleet.automation || outOfDate(fleet.automation.observed);
  }
  function handoff(row, stale) {
    const note = (label, detail, attention = false) => {
      const line = make("p", "fleet-handoff" + (attention ? " fleet-attention" : ""));
      line.append(make("strong", "", label), document.createTextNode(" " + detail));
      return line;
    };
    if (stale) return note("觀測過期", "需取得新收據才能確認進度。", true);
    if (reviewRow(row) && row.state === "completed") return null;
    if (isPublisherSwitch(row)) {
      if (row.state === "blocked") return note("需要接手", "請先核對 D 槽兩端的交易紀錄與版本。", true);
      if (row.state === "verifying" || (row.state === "waiting" && ["dependency", "idle"].includes(row.reason)))
        return note(row.state === "verifying" ? "正在核對" : "會自動接續", "涵蓋 Binance 行情、公開歷史、OKX 和 Bybit，避免重建退役整檔。");
    }
    if (row.id === "e_reclaim" && row.reason === "backup" && !row.automation) {
      return note("回收待核", "備份完成後仍須核對讀取端與保留版本，才會計入釋放量。", true);
    }
    if (row.automation === "armed") {
      const next = Date.parse(row.next);
      const when = Number.isFinite(next) ? (next > Date.now()
        ? "下次檢查 " + date(row.next) + "。" : "已到檢查時間，等待本次收據。") : "";
      return note("會自動接續", when + "符合條件後由原作業接手，無需重發。");
    }
    if (row.automation === "blocked" && row.id === "reclaim" && row.stopped)
      return note("停止於 " + sampleTime(row.stopped), "須核對 Windows 與 WSL 兩端的檔案與操作紀錄。", true);
    if (row.automation === "blocked") return note("自動化受阻", "須先解除上述阻擋，再核實接手狀態。", true);
    if (row.automation === "manual") return note("需接手", "尚未確認可自動繼續。", true);
    if (row.automation === "unconfirmed") return note("待確認", "暫停判讀自動化與完成時間。", true);
    if (["running", "verifying"].includes(row.state)) return note("正在執行", "由現有作業接續。");
    const observer = !scheduleOld() && fleet.automation.observer?.timer;
    if (row.id === "inventory" && row.reason === "evidence") {
      const count = known(row.total) && known(row.current) && row.total > row.current
        ? "本機索引仍有 " + number(row.total - row.current) + " 項待核。" : "";
      return observer ? note("自動核對", count + "同版本備份及美股首發進度另列。清冊更新後會自動複檢。")
        : note("排程待核", count + "需核對觀測服務並補齊原件對照。", true);
    }
    if (row.id === "reclaim" && ["worker", "dependency"].includes(row.reason)) {
      return note("待交接核對", "原作業交接後須核對 29 把鎖、兩端副本和獨立紀錄。這次核對不會自動刪檔。", true);
    }
    if (["pack_review", "head_review"].includes(row.id))
      return note("自動核對相依", "進度按具直接證據的項目計算。每次索引封口後核對，實際回收另計。");
    if (["regenerated", "finmind_reclaim"].includes(row.id) && row.automation === "armed")
      return note("會自動接續", "由原程序完成交接後觸發驗證，毋須重發。");
    if (row.id === "finmind_reclaim" && ["reader", "dependency", "changed"].includes(row.reason)) {
      return note("需人工接手", "完成舊件核對後，才能啟用回收。", true);
    }
    if (row.id === "e_reclaim" && row.reason === "reader") {
      return note("等讀取端交接", "每批核實指定版本與使用端後，才可釋放對應空間。", true);
    }
    if (row.reason === "authorization") return note("需人工接手", "取得授權後才可接續。", true);
    return null;
  }
  function automationCard(id, label, badge, detail, trigger, stamp, tone, progress) {
    const card = make("article", "storage-operation-card");
    card.dataset.automation = id;
    const title = make("div", "storage-disk-heading");
    title.append(make("h4", "", label), make("span", "storage-state storage-operation-" + tone, badge));
    card.append(title);
    if (progress && known(progress.current) && known(progress.total) &&
        progress.total > 0 && progress.current <= progress.total) {
      const {current, total, unit} = progress;
      const track = make("div", "mini-progress");
      const bar = make("progress");
      bar.setAttribute("aria-label", label + "本步進度");
      bar.max = total;
      bar.value = current;
      track.append(bar, make("span", "", (100 * current / total).toFixed(1) + "%"));
      card.append(make("p", "storage-operation-amount", unit === "bytes" ? bytes(current) + "／" + bytes(total) : number(current) + "／" + number(total) + " " + unit), track);
    }
    card.append(make("p", "storage-copy", detail));
    if (trigger) card.append(make("p", "storage-operation-estimate", trigger));
    if (stamp) card.append(make("p", "storage-clock", "上次收據 " + sampleTime(stamp)));
    return card;
  }
  function recurring(id, job, stale) {
    const drive = id === "drive";
    const name = drive ? "Google Drive 封裝備份" : "每日 Git";
    if (stale || !job) {
      return automationCard(id, name, "觀測待更新", "暫停判讀服務與下次排程。", "", job?.observed, "stale");
    }
    const next = Date.parse(job.next);
    const when = job.timer === true
      ? (next > Date.now() ? "下次自動檢查 " + date(job.next) : "計時器已啟用，下次時間待更新")
      : (job.timer === false ? "計時器未啟用，需核對排程" : "尚未確認計時器狀態");
    const trigger = when + (drive && job.path ? "。新封裝到位時也會檢查。" : "");
    const receiptOld = job.unavailable || !job.status ||
      outOfDate(job.observed, (drive ? 6 * 60 + 5 : 25 * 60) * 60000) ||
      (drive && Date.parse(job.check_due) + 300000 < Date.now());
    const active = job.active === true;
    const messages = drive ? {
      attention: "驗證證據有缺口，須確認備份清冊及原封裝。",
      pending: known(job.pending) ? "待處理 " + number(job.pending) + " 項。" : "尚有待處理封裝。",
      caught_up: "目前沒有待處理封裝。持續監看新增或更新的版本。",
    } : {
      missing_tools: "上次測試環境缺少 tools 模組" + (known(job.errors) ? "，收集測試時有 " + number(job.errors) + " 個錯誤" : "") +
        "。下次檢查須驗證同版工具及完整測試，通過後才能發布。",
      tests_failed: "測試未通過，須修正候選版本。排程仍會重新檢查。",
      failed: "上次執行失敗，須查明失敗步驟。",
      deferred: "上次發布延後，須核對發布條件。",
      review_pending: "需人工確認發布範圍。",
      pushed: "下次檢查程式異動，測試通過後才可發布。",
      up_to_date: "等待新的程式異動。",
    };
    const detail = active ? "原服務正在執行，等本次結果。" : receiptOld
      ? (job.unavailable || !job.status ? "未取得可核對的結果。" : "結果已過期，需取得新收據。")
      : (Object.hasOwn(messages, job.status) ? messages[job.status] : "上次結果待確認。");
    const blocked = !active && !receiptOld &&
      ["attention", "tests_failed", "missing_tools", "deferred", "failed", "review_pending"].includes(job.status);
    const recheck = !drive && job.timer && ["missing_tools", "tests_failed", "deferred"].includes(job.status);
    const badge = active ? "自動執行中" : blocked ? (recheck ? "上次受阻，排程複檢" : "需人工處理") : receiptOld ? "收據待更新"
      : !job.timer ? "排程待核" : drive && job.path ? "定時及事件觸發" : "定時檢查";
    return automationCard(id, name, badge, detail, trigger, job.observed,
      active ? "running" : blocked || !job.timer || receiptOld ? "blocked" : "running");
  }
  function tickCard(job, stale) {
    const label = "台指期逐筆" + (known(job.attempt) && job.attempt > 0 ? " · 第 " + number(job.attempt) + " 次" : "");
    if (stale || job.unavailable || (job.observed && outOfDate(job.observed))) {
      return automationCard("taifex", label, "觀測待更新",
        job.unavailable ? "尚無可配對的工作與收據。" : "觀測已過期，進度與預估暫停。", "", job.observed, "stale");
    }
    const phases = {routing: "分流與計算內容摘要", packing: "封裝異動項目", install: "安裝已封裝的批次",
      verifying: "驗證來源與封裝", inventory: "核對及提交清冊", processing: "處理逐筆資料"};
    const waits = {capacity: "等待 D 槽空間", turn: "等待 D 槽發布權", owner: "等待來源寫入者交接",
      queued: "等待原工作佇列", retry: "前次未完成，等待重試條件", readback: "需核對還原證據", scratch: "等待暫存空間歸還"};
    const running = job.state === "running";
    const automatic = ["capacity", "turn"].includes(job.state) ||
      (job.owner && ["owner", "queued", "retry"].includes(job.state));
    const phase = Object.hasOwn(phases, job.phase) ? phases[job.phase] : "處理逐筆資料";
    const detail = running ? "正在" + phase + "。進度只涵蓋本步，正式發布須另驗。"
      : (Object.hasOwn(waits, job.state) ? waits[job.state] : "需核對作業狀態");
    const next = running ? "原服務接續，完成時間待估。" : automatic
      ? (Date.parse(job.retry_after) > Date.now() ? "最早重試 " + date(job.retry_after) : "由原服務在條件滿足後接續。")
      : "需確認原作業與接手條件。";
    return automationCard("taifex", label, running ? "自動執行中" : automatic ? "自動等候" : "待核對",
      detail, next, job.observed, running || automatic ? "running" : "blocked",
      running && {current: job.current, total: job.total, unit: job.unit === "files" ? "檔" : "項"});
  }
  function verifyCard(job, stale) {
    const title = "冷分片指定版本核驗";
    const progress = {current: job.done, total: job.total, unit: "個版本"};
    if (stale || job.unavailable || outOfDate(job.observed) || job.state === "unconfirmed") {
      return automationCard("cold_verify", title, "觀測待更新", job.state === "unconfirmed"
        ? "未確認執行者，須核對原工作。" : "收據過期或無法核對，預估暫停。", "", job.observed, "stale", progress);
    }
    const active = job.state === "running";
    const failed = {worker_failed: "工作失敗", stopped: "工作已停止", timed_out: "執行逾時",
      invalid_progress: "進度與收據不符", changed_input: "待驗內容已變動"};
    const detail = number(job.groups_done) + "／" + number(job.groups_total) + " 組" +
      (job.batch ? " · " + job.batch : "") + "。另沿用 " + number(job.reused) +
      " 個已驗版本。僅核對內容，釋放量見 E 工作卷。";
    const end = Date.parse(job.observed) + 1000 * job.eta_seconds;
    const reason = Object.hasOwn(failed, job.reason) ? failed[job.reason] : "核驗受阻";
    const next = !active ? reason + "，需檢查原工作。" : known(job.eta_seconds) && end > Date.now()
      ? "本次核驗預估完成 " + date(end) : "本次核驗完成時間待估。";
    return automationCard("cold_verify", title, active ? "自動執行中" : "需人工處理",
      detail, next, job.observed, active ? "running" : "blocked", progress);
  }
  const evidenceGroups = [
    ["taifex_public", "期交所公開歷史"],
    ["training_recipes", "訓練資料配方"],
    ["tw_minute_source", "台股分鐘來源冷封存"],
    ["tw_minute_training", "台股分鐘訓練資料"],
    ["tw_public", "台股公開資料"],
  ];
  const evidenceUS = [["us_committed", "正式發布版本"], ["us_current", "現行版本"]];
  function nextEvidenceCheck(job, stale) {
    if (stale || !job) return "下次檢查時間待核";
    if (job.active === true) return "原排程正在執行";
    if (job.timer !== true) return "尚未確認原計時器生效";
    return Date.parse(job.next) > Date.now() ? "下次檢查 " + date(job.next) : "原計時器已啟用，下次時間待更新";
  }
  function evidenceRows(card, rows, keys, stale, missingLabel, observed, archived = {}) {
    const list = make("ul", "storage-copy");
    for (const [key, name] of keys) {
      const backup = archived[key];
      const status = !stale && backup
        ? "同版本備份已核對 " + number(backup.members) + "／" + number(backup.expected) + "，未還原"
        : stale || !["missing", "indexed"].includes(rows?.[key]) ? "觀測待核"
        : rows[key] === "indexed" ? "索引已核對，還原另驗" : missingLabel;
      const line = make("li", "", name + " · ");
      line.append(make("span", "storage-clock", status));
      list.append(line);
    }
    card.append(list);
    if (observed) card.append(make("p", "storage-clock", "索引觀測 " + sampleTime(observed)));
  }
  function evidenceCards(data, stale) {
    const proof = data?.evidence_checks;
    if (!proof) return [];
    const rows = proof.rows;
    const h = proof.hourly;
    const due = !stale && h?.enabled === true && Date.parse(h.next) > Date.now() ? " · 下次 " + date(h.next) : "";
    const cadence = stale || h?.enabled === undefined ? "每小時複檢啟用狀態待核"
      : !h.enabled ? "每小時複檢已停用" : "沿用原每小時複檢" + due;
    // A stale US head cannot invalidate exact archived historical versions.
    const archived = {};
    for (const [key] of evidenceGroups) {
      const item = proof.archive_rows?.[key];
      const age = Date.now() - Date.parse(item?.observed_at_utc);
      if (!stale && item?.state === "archive_verified" && item.restore_performed === false
          && Number.isSafeInteger(item.members) && item.members > 0 && item.members === item.expected
          && age >= -10000 && age <= 7 * 3600000) archived[key] = item;
    }
    const verified = Object.values(archived);
    const progress = verified.length
      ? {current: verified.length, total: evidenceGroups.length, unit: "項同版本備份已核對"}
      : null;
    const history = automationCard("evidence-hourly", "歷史版本 · 同版本備份",
      stale ? "收據待更新" : h?.enabled === true ? "沿用原排程" : "排程待核",
      verified.length ? "備份已對上 " + number(verified.reduce((n, item) => n + item.members, 0))
        + " 個引用，尚未還原。本機版本核對進度另計。" : "同版本備份證據待核。本機版本核對進度另計。",
      cadence + "。", h?.last_check, stale || h?.enabled !== true ? "stale" : "running", progress);
    evidenceRows(history, rows, evidenceGroups, stale, "本機缺歷史清冊，備份待核", proof.index_observed?.committed, archived);
    if (verified.length) history.append(make("p", "storage-clock",
      "備份核對 " + sampleTime(verified[0].observed_at_utc)));
    const ref = automationCard("evidence-reference", "反向索引與進度更新",
      stale ? "收據待更新" : data.reference_index?.timer && data.observer?.timer ? "沿用原計時器" : "排程待核",
      "正式反向索引核對實際引用。進度觀測只更新頁面，不會重跑、補造或刪除資料。",
      "反向索引：" + nextEvidenceCheck(data.reference_index, stale) + "。進度觀測：" +
      nextEvidenceCheck(data.observer, stale) + "。", null,
      stale || !data.reference_index?.timer || !data.observer?.timer ? "stale" : "running");
    const access = proof.us_receipt;
    const conditions = {
      authentication_rejected: "身分驗證遭拒，未驗證行情權限",
      marketdata_query_entitlement_denied: "正式唯讀行情查詢明確遭拒",
      legacy_validation_unconfirmed: "舊驗證結果不足以確認行情權限",
    };
    const age = Date.now() - Date.parse(access?.observed);
    const recent = !stale && age >= -10000 && age <= 7200000;
    const policy = recent && access?.validation === "production_route_not_authorized" && access.policy_only === true;
    const reason = recent && evidenceUS.some(([key]) => rows?.[key] === "missing") && access?.validation;
    const reported = Object.hasOwn(conditions, reason) ? conditions[reason] : "";
    const badge = policy ? "未首發，依設定暫緩" : reported || (data.us_history?.active ? "排程執行中" : "執行結果待核");
    const us = automationCard("evidence-us-history", policy ? "美股行情 · 本機政策檢查" : "美股行情 · 排程狀態",
      stale ? "收據待更新" : badge,
      policy ? "測試站沒有美股資料。這次只檢查本機設定，未登入或查詢，其他來源照常更新。"
        : "分別核對正式提交與現行版本，行情取得情況依實際收據顯示。",
      nextEvidenceCheck(data.us_history, stale) + (policy ? "。下載啟用時間待定。" : "。完成時間待估。"),
      access?.observed, stale || !data.us_history?.timer ? "stale" : policy ? "waiting" : reported ? "blocked" : "running");
    for (const item of evidenceUS) {
      const feed = item[0] === "us_current" ? "head" : "committed";
      evidenceRows(us, rows, [item], stale, "缺對應版本", proof.index_observed?.[feed]);
    }
    return [history, ref, us];
  }

  function migrationWork(key) {
    if (scheduleOld()) return null;
    const task = fleet.automation?.activity?.[key];
    if (!task) return null;
    const lifetime = task.evidence === "heartbeat" ? 120000 : 300000;
    return task.observed && outOfDate(task.observed, lifetime) ? {state: "unconfirmed"} : task;
  }
  function integratedSource(row) {
    if (row.id !== "migration" || row.unit !== "files") return false;
    return ["yahoo", "openbb", "finmind"].some(key => {
      const task = migrationWork(key);
      return task?.observed && Math.abs(Date.parse(task.observed) - Date.parse(row.observed)) < 90000
        && task.sourceTotal === row.total;
    });
  }
  let sqliteWindow;
  function sqliteEstimate(task) {
    if (task?.state !== "running" || task.unit !== "bytes" || !known(task.attempt) || !known(task.database)
        || !known(task.current) || !known(task.total) || task.current >= task.total) {
      sqliteWindow = undefined;
      return "";
    }
    const stamp = Date.parse(task.observed);
    if (!Number.isFinite(stamp) || Date.now() - stamp > 300000 || stamp > Date.now()+3000) return "";
    const id = [task.attempt, task.database, task.step, task.total].join("/");
    const prev = sqliteWindow;
    if (!prev || prev.id !== id || stamp < prev.stamp || stamp - prev.stamp > 300000
        || task.current < prev.current || (stamp === prev.stamp && task.current !== prev.current)) {
      sqliteWindow = {id, stamp, current:task.current};
      return "";
    }
    if (stamp > prev.stamp && stamp - prev.stamp >= 5000) {
      const rate = (task.current-prev.current) / (stamp-prev.stamp);
      const end = rate > 0 ? stamp + (task.total-task.current) / rate : null;
      sqliteWindow = {id, stamp, current:task.current, end};
    }
    const finish = sqliteWindow.end;
    return Number.isFinite(finish) && finish > Date.now() && finish < 8640000000000000
      ? "依本頁最近兩筆進度，預估本階段於 " + date(finish) + " 完成。" : "";
  }
  const phaseSamples = new Map();
  function sourceEstimate(key, task) {
    const when = Date.parse(task?.observed);
    if (task?.state !== "running" || !known(task.attempt) || !task.phase || !task.unit
        || !known(task.current) || !known(task.total) || task.current >= task.total
        || !Number.isFinite(when) || when < Date.now()-300000 || when > Date.now()+3000) {
      phaseSamples.delete(key);
      return "";
    }
    const run = [task.attempt, task.phase, task.unit, task.total].join("/");
    const prev = phaseSamples.get(key);
    const fresh = {run, when, n:task.current};
    if (!prev || prev.run !== run || task.current < prev.n || when < prev.when
        || when-prev.when > 300000 || (when === prev.when && task.current !== prev.n)) {
      phaseSamples.set(key, fresh);
      return "";
    }
    if (when - prev.when >= 5000) {
      if (task.current > prev.n) fresh.finish = when+(task.total-task.current)*(when-prev.when)/(task.current-prev.n);
      phaseSamples.set(key, fresh);
    }
    const finish = phaseSamples.get(key)?.finish;
    return Number.isFinite(finish) && finish > Date.now() && finish < 8640000000000000
      ? "依本頁最近兩筆進度，預估本階段於 " + date(finish) + " 完成。" : "";
  }
  function migrationCards(cards, data, stale) {
    if (stale || !data?.activity) phaseSamples.clear();
    if (stale || !data?.activity?.openbb) sqliteWindow = undefined;
    if (stale || !data?.activity) return;
    const phases = {controls:"固定本批控制檔",discover:"尋找資料庫",load:"載入前版清冊",validate:"核對前版清冊",sqlite_encode:"SQLite 差異編碼", sqlite_verify:"核對 SQLite 差異", sqlite_pages: "建立 SQLite 快照", sqlite_check: "檢查 SQLite 快照",
      census: "來源清點", routing: "分流與摘要", packing: "差異封裝", install: "安裝新版",
      binding:"核對封裝對應", fingerprint:"計算版本指紋", stability:"核對來源穩定性", verifying: "核對資料", inventory: "提交清冊", processing: "處理中"};
    const states = {consumed:"上版有已使用的下載檢查點", queued: "等待原程序接手", retry: "上次未完成，待原程序重試", capacity: "工作區空間不足",
      turn: "等待發布交接", owner: "等待來源交接", unconfirmed: "進度待核", running: "自動執行中"};
    for (const [key, name] of [["yahoo","Yahoo 行情"],["openbb","OpenBB"],["finmind","FinMind"]]) {
      const task = migrationWork(key);
      const sqlEta = key === "openbb" ? sqliteEstimate(task) : "";
      const estimate = sqlEta || sourceEstimate(key, task?.unit === "bytes" ? undefined : task);
      if (!task) continue;
      const running = task.state === "running";
      const stage = Object.hasOwn(phases, task.phase) ? " · " + phases[task.phase] : "";
      const description = task.state === "consumed" ? "需核對請求已完成及正式檔案的內容，原版本仍保留。"
        : task.phase === "controls" && known(task.frozen) && known(task.examined)
          ? "第 " + number(task.attempt) + " 次，已檢查 " + number(task.examined) + " 份檔案，固定 " + number(task.frozen) + " 份控制檔。原工作持有帳本，這個階段尚未提供總數。"
        : key === "finmind" && known(task.database) && known(task.databases) ? "第 " + number(task.database) + "／" + number(task.databases) + " 個資料庫。" +
          (task.phase === "sqlite_check" ? "正在檢查快照，尚無檢查百分比。" : "頁數進度只涵蓋本次快照。")
        : key === "finmind" ? (known(task.examined) ? "已檢查 " + number(task.examined) + " 個檔案。尚無這一階段的確切總數。" : "由原儲存程序接續。進度限於目前階段。")
        : key === "yahoo" ? "817 份退役檔已對到 1,634 份替換成員。檔數為整批來源進度，項數為當前階段。"
        : task.state === "unconfirmed" ? "等待可核對的原程序收據，暫停顯示進度。"
        : task.phase === "sqlite_pages" ? "按 SQLite 頁數估算 WAL 快照所需空間。進度只計本次快照。"
        : task.phase === "sqlite_check" ? "正在核對快照結構，這一步未回報檢查進度。"
        : "新版按 SQLite 頁數估算 WAL 快照所需空間。";
      const note = running && key === "openbb" && task.evidence === "heartbeat"
        ? "依原程序心跳顯示。 " + description : description;
      const unit = task.unit === "files" ? "檔" : task.unit === "pages" ? "頁" : task.unit === "bytes" ? "bytes" : "項";
      const progress = running && task.phase !== "sqlite_check" && known(task.current) && known(task.total) ?
        {current: task.current, total: task.total, unit} : null;
      const shared = fleet.work?.jobs?.find(row => integratedSource(row) && row.total === task.total
        && row.current === task.current && task.unit === "files" && !row.stale);
      const [low, high] = shared?.eta_seconds || [];
      const since = Date.parse(shared?.observed);
      const eta = known(low) && known(high) && high >= low && since + high*1000 > Date.now()
        ? "本階段預估完成 " + date(since + low*1000) + " 至 " + date(since + high*1000)
        : running ? "本階段尚無有效估時樣本。" : "待取得新的工作收據再估時。";
      cards.push(automationCard("migration-"+key, name+stage,
        Object.hasOwn(states, task.state) ? states[task.state] : "進度待核", note, estimate || eta, task.observed,
        task.state === "unconfirmed" ? "stale" : ["consumed","capacity","retry"].includes(task.state) ? "blocked" : "running", progress));
    }
    const joinLabels = {unassigned:"尚未登記", assigned:"已由原程序接手", installing:"寫入端換版中",
      incomplete:"有安裝意圖，尚缺完成收據", listener:"等待 Windows 端接手", grants:"等待發布與回收共用鎖",
      locking:"兩端正在核對檔案身分", detach:"交接四份控制檔", pins:"交接兩份版本鎖",
      index:"核對反向引用與讀者", pair:"等待雙端回收意圖", consent:"已登記意圖，等待兩端確認",
      closing:"核對雙端結案收據", blocked:"協調程序已停止指派", preflight:"交接前檢查未通過",
      issued:"交接中斷，需核對控制檔", intent:"已有未結意圖，須沿用原日誌",
      native_failure:"Windows 端未完成，需核對雙端紀錄", unconfirmed:"持有人或收據待核"};
    const joinTone = key => ["unconfirmed","unassigned"].includes(key) ? "stale" :
      ["incomplete","blocked","issued","preflight","intent","native_failure"].includes(key) ? "blocked" : "running";
    const producer = data.activity.finlab_source;
    if (producer && Object.hasOwn(joinLabels, producer.stage)) {
      cards.push(automationCard("finlab-source", "FinLab 盤中下載器 · 寫入摘要",
        joinLabels[producer.stage], "兩個下載器腳本共用分區摘要。安裝完成後由下次原排程載入。",
        producer.stage === "assigned" ? "等待下載器交回寫入權，暫無可靠完成時間。" :
          "尚未取得完整安裝收據，暫不估時。", producer.observed, joinTone(producer.stage)));
    }
    const extra = data.activity.partial_archives;
    if (extra?.bound === 842 && extra.verified === 606 && extra.retained === 39 && extra.provider === 3) {
      const job = extra.handover;
      const ready = job && Object.hasOwn(joinLabels, job.stage);
      const stages = ["locking","detach","pins","index","pair","consent","closing"];
      const position = stages.indexOf(job?.stage);
      cards.push(automationCard("partial-archives", "Binance 與 OKX 歷史差異",
        ready ? joinLabels[job.stage] : extra.wait === "forex" ? "等待外匯 584 交回舊讀者" : "待核對反向索引和雙端交易",
        "已驗 606 項差異、842 條路由，目標由 41 包縮至 39 包。私人 Drive 已驗 3／3 份，尚未還原。",
        "兩個舊包實占 7.093 GB，雙端閉帳後才計入釋放量。" +
          (position >= 0 ? "各步所需時間不同，尚無可靠完成時間。" : "取得交接進度後再估時。"),
        ready ? job.observed : extra.observed, ready ? joinTone(job.stage) : "blocked",
        position >= 0 ? {current:position,total:stages.length,unit:"步已完成"} : null));
    } else if (extra) {
      const ready = extra.verified === 606;
      const good = [4,602,606].includes(extra.verified) && known(extra.stored);
      cards.push(automationCard("partial-archives", "Binance 與 OKX 歷史差異",
        good ? (ready ? (extra.provider === 3 ? "差異與備份已驗，待切換正式讀者" : "差異已驗，等待讀者與備份接手") : "部分差異已驗，等待其餘收據") : "封裝身分待核",
        good ? "以指定主版保留共同內容。已驗差異 " + number(extra.stored) + " B。舊包尚未回收。" : "需核對原封裝與指定版本。",
        ready ? (extra.provider === 3 ? "私人 Drive 已驗 3／3 份，尚未還原。版本鎖和正式讀者仍指向舊包，回收時間待定。" : "下一步核對正式讀者、版本鎖與備份。尚無回收時間。") : "按獨立內容計數，檔案大小不同，暫不推估完成時間。",
        extra.observed || null, good ? (ready ? "blocked" : "running") : "stale",
        good ? {current:extra.verified,total:606,unit:"項"} : null));
    }
    const sql = data.activity.sql_turn;
    const queues = {checkpoint:"已登記，等待本次交接封口", queued:"自動排隊，等待原作業交出帳本",
      installing:"原作業已交棒，正在驗證服務與讀者", blocked:"自動換版受阻，需核對換版收據", unconfirmed:"換版心跳逾時或收據不符"};
    if (Object.hasOwn(queues, sql)) cards.push(automationCard("sql-turn", "SQLite 差異封裝換版", queues[sql],
      "沿用原排程及已封口的資料。新版將差異準備移出共用活動鎖。", "需等現有作業完成，無固定完成時間。", null,
      sql === "blocked" ? "blocked" : sql === "unconfirmed" ? "stale" : "running"));
    const holder = ["finmind", "openbb"].find(key => migrationWork(key)?.state === "running");
    const waiting = holder ? "目前觀測到 " + (holder === "finmind" ? "FinMind" : "OpenBB") + " 執行「" + (phases[migrationWork(holder).phase] || "資料處理") + "」。外匯交棒另看雙端收據。" : "";
    const journal = data.activity.journal_turn;
    if (journal === "predecessor" || Object.hasOwn(queues, journal)) {
      cards.push(automationCard("journal-turn", "FinMind 合併清點與帳本交接",
        journal === "predecessor" ? "自動排隊，等外匯與 OpenBB 原程序結案" : queues[journal],
        "在同一次列舉中尋找資料庫與控制檔，準備期間只讓無關資料集接手短交易。",
        "等候前置作業，不重發。換版後由下一次自然執行量測。", null,
        journal === "blocked" ? "blocked" : journal === "unconfirmed" ? "stale" : "running"));
    }
    const openbb = data.activity.openbb_turn;
    if (Object.hasOwn(queues, openbb)) cards.push(automationCard("openbb-turn", "OpenBB 檢查點換版", queues[openbb],
      (openbb === "queued" && waiting) || "已核對 18 筆下載紀錄與來源檔。待原作業完成後，核對服務與讀者。", "收到接手收據才確認換版。", null,
      openbb === "blocked" ? "blocked" : openbb === "unconfirmed" ? "stale" : "running"));
    const steps = {journal:"已自動排隊，等候帳本交棒",no_window:"自動回收受阻，交接窗口已結束",adopted:"讀者已接入，尚待切換及雙端回收",
      offer:"已登記交接，等待切換收據", switched:"已收到切換紀錄，等待雙端回收",
      intent:"已有回收意圖，待雙端核對", pair:"已有原生回收紀錄，待雙端閉帳",unconfirmed:"回收收據待核"};
    const route = data.activity.forex;
    if (Object.hasOwn(steps, route)) cards.push(automationCard("forex-584","外匯差異封裝 · 584",steps[route],
      route === "journal" ? waiting || "已核對 1,781 個地址與備份。等原作業交棒後再取得全部保護，尚未進入回收交易。" :
      route === "no_window" ? "原作業持有帳本，雙端未進入回收。已保留舊包，未移動控制檔。" :
      route === "unconfirmed" ? "尚無可核對的結案收據。" : "已接入 5 個指定版本，備份已核對，尚未完整還原。",
      route === "journal" ? "候選 199.68 MB。尚未釋放，交棒時間取決於原作業。" :
      route === "no_window" ? "本次釋放 0 B。需由下一個有效交接窗口接手。" :
      "尚無可核對的釋放量，完成時間待估。", null, route === "no_window" ? "blocked" : route === "unconfirmed" ? "stale" : "running"));
    if (data.activity.archive_pause === true) {
      const ref = cards.find(card => card.dataset.automation === "evidence-reference");
      if (ref) ref.append(make("p","storage-copy","Binance 行情、Binance 公開歷史與 OKX 依封存政策暫停更新。"));
    }
  }
  function paperInputsCard(job, stale) {
    const valid = Number.isInteger(job.done) && job.done >= 0 && job.done <= 99;
    const active = !stale && valid && (job.state === "source" || job.state === "running");
    const waiting = active && job.state === "source";
    return automationCard("paper-inputs", "當沖模擬 · 缺日訊號補算",
      waiting ? "等來源交棒" : active ? "自動補算中" : "待核對",
      "先補 17 個交易日，按策略與日期計數。12 月 21 日另核對，補算結果不送單。",
      waiting ? "已有來源寫入者，釋放後自動接手。等待時間未定。" :
      active ? "分批驗收後更新進度，完成時間待估。" : "尚未確認運行中的程序，需核對原收據。",
      job.observed, active ? "running" : "blocked", valid ? {current:job.done, total:99, unit:"個策略日"} : null);
  }
  function replayCard(job, stale) {
    const label = "當沖模擬 · 2026 年帳本重算";
    const stamp = job.observed;
    const valid = Number.isInteger(job.days) && job.days >= 1 && job.days <= 234 && job.total === 234 &&
      (job.days <= 190 ? job.batch === 190 : job.batch === 234) &&
      /^2026-\d{2}-\d{2}$/.test(job.asof) && Number.isFinite(Date.parse(stamp));
    if (!valid) return automationCard("paper-replay", label, "待核對", "尚無可核對的收盤進度。", "", "", "stale");
    const late = job.days >= 190;
    const active = !stale && job.state === "running" && Date.now() - Date.parse(stamp) <= (late ? 1800000 : 300000);
    const eta = active && Number.isInteger(job.eta_minutes) && job.eta_minutes > 0;
    const notes = {
      restoring: "新訊號封存已讀回。原帳復原驗證中，尚待正式讀者接手。",
      handover: "原帳獨立復原已過。待核對切換前新增事件、正式服務與讀者。",
      recovery_review: "原帳復原程序已退出或進度逾時，須核對最後收據。暫停估時。",
      blocked_delta: "收盤驗收已完成，440 筆原持倉或期間新增紀錄仍待核對。",
      stopped: "自動續算或獨立核帳中止。保留最後封口，待核對。",
      price_wait: "等待 12 月官方限價證據。補件核可後由原程序接續，等待時間另計。",

      checking: "44 日已封口，正在核對八組帳戶從年初至期末的收支。",
      review: "收盤或獨立對帳有待確認，暫停估時。",
      next: "前段已封口，後段等待相依核對或接續。",
      final: "八組均待最後對帳和讀者驗收。",
      reconciled: "八組收支與 44 個後段封包已核對。待核對正式帳本切換日、持倉及服務讀者。",
      inactive: "原重算程序已退出，需檢查最後收盤收據。",
      audit: "獨立核帳未接上，核對後才能採用。"
    };
    const note = active ? (eta ? "依剩餘訊號量和每日固定耗時估計，" + (late ? "後段" : "前 190 日") + "約再 " + number(job.eta_minutes) + " 分鐘。"
                                : "樣本累積中，暫無估時。") : notes[job.state] || "進度觀測逾時，暫停估時。";
    const rebuilding = !stale && job.state === "restoring";
    const step = {verify_fixed_live_signal:"核對原帳訊號", packing:"封裝復原檔", independent_readback:"還原核對", independent_signal_restore:"驗證還原訊號", publish_fixed_carrier_to_D:"寫入 D 槽", copy_captured_member:"建立原帳副本", copy_captured_members:"建立原帳副本", waiting_for_D_sealed_object_capacity:"等待 D 槽容量"}[job.recovery_step];
    const recovery = rebuilding && step ? step + (Number.isFinite(job.phase_pct) ? " " + job.phase_pct.toFixed(1) + "%" : "") + (Number.isInteger(job.phase_minutes) ? "，本步估計尚需 " + number(job.phase_minutes) + " 分鐘。" : "，本步完成時間待估。") : "";
    const issue = job.year_closed ? "已核對舊帳 440 筆委託。12/22 訊號產生失敗，僅以現金推導 2,160 個估值點，未計交易日。" : job.delta ? "沿用前 221 日。分批穿價全平已核實。成交和收盤費用共用同版限價。已補 12 月的 2,256 筆價格規則。舊帳的 440 筆委託已初核，仍待全年對帳及 12/22 估值。" : "沿用前 100 日對帳。已修正 ETF 級距、6 筆過期限價及無漲跌幅限制 ETF 的收盤核對。後 44 日按發布時序重放。";
    const audit = Number.isSafeInteger(job.audited) && job.audited > 0 && job.audited <= job.days &&
      Number.isSafeInteger(job.fills) && job.fills >= 0
      ? job.delta ? " 已封口 " + number(job.fills) + " 筆模擬成交，獨立核帳至第 " + number(job.audited) + (job.audited === 196 ? " 日。第 203、215、216、219、222 日另已獨立核帳。" : " 日。") + "" :
        " 已核對收支 " + number(job.audited) + " 日、" + number(job.fills) + " 筆模擬成交。" : "";
    return automationCard("paper-replay", label, job.year_closed ? (rebuilding ? "自動驗證原帳" : job.state === "handover" ? "待正式交接" : "驗證待核對") : active ? "自動重算中" : job.state === "checking" ? "獨立核帳中" : ["stopped","blocked_delta","price_wait"].includes(job.state) ? "自動化受阻" : job.state === "next" ? "待接續" : job.state === "reconciled" ? "待讀者切換" : "待核對",
      "8 組策略已計算至 " + job.asof + " 收盤。穿價全平，碰價按量，當日不再進場。" + audit + " " + issue, recovery + note + " 正式帳本尚未替換。",
      stamp, rebuilding || active || job.state === "checking" ? "running" : "blocked", {current: job.days, total: job.total, unit: "個交易日"});
  }

  function inferenceCard(job, stale) {
    const label = "本機推論 · 模擬訊號";
    const stamp = job.observed;
    if (!stale && job.state === "idle" && job.warmed === 0 && Number.isSafeInteger(job.total) && job.total > 0 &&
        Number.isFinite(Date.parse(stamp)) && Math.abs(Date.now() - Date.parse(stamp)) < 90000) {
      return automationCard("local-inference", label, "待預熱", number(job.total) + " 組策略已排程，服務目前沒有常駐模型。",
        "下次預熱完成後顯示顯存用量。", stamp, "stale");
    }
    if (stale || !["ready", "warming", "review"].includes(job.state) ||
        !Number.isFinite(Date.parse(stamp)) || Date.now() - Date.parse(stamp) > 90000 ||
        Date.parse(stamp) - Date.now() > 10000 ||
        ![job.warmed, job.total, job.prior, job.writer].every(x => Number.isSafeInteger(x) && x >= 0) ||
        !job.total || job.warmed > job.total || job.writer + job.prior > job.total) {
      return automationCard("local-inference", label, "觀測待更新",
        "暫停判讀模型與修訂狀態。", "", stamp, "stale");
    }
    const progress = {current: job.warmed, total: job.total, unit: "個市場已預熱"};
    const prior = job.prior > 0;
    const closeHeld = Number.isFinite(Date.parse(job.close_deferred_at))
      && Math.abs(Date.now() - Date.parse(job.close_deferred_at)) <= 86400000;
    const busy = job.writer > 0;
    const detail = [];
    if (Number.isSafeInteger(job.capacity_shortfall) && job.capacity_shortfall > 0)
      detail.push("當沖資格發布上次容量檢查仍缺 " + bytes(job.capacity_shortfall));
    if (closeHeld) detail.push("上次收盤發布因 C 槽實體餘量低於 64 GiB 延後，預熱不代表已有訊號");
    if (prior) detail.push(number(job.prior) + " 組修訂等前期執行紀錄確認");
    if (busy) detail.push(number(job.writer) + " 組修訂等來源寫入完成");
    if (Number.isFinite(Date.parse(job.close_pending_at)) && Math.abs(Date.now()-Date.parse(job.close_pending_at)) <= 3600000)
      detail.push("收盤待上游發布，原排程自動接續");
    if (!detail.length) detail.push("實際訊號以發布收據為準");
    const gpu = job.gpu;
    if (known(gpu?.allocated) && known(gpu.reserved) && gpu.allocated <= gpu.reserved) {
      detail.push("推論程序顯存已分配 " + bytes(gpu.allocated) + "，含快取共保留 " + bytes(gpu.reserved));
    }
    const ready = job.state === "ready" && job.warmed === job.total;
    const badge = closeHeld ? "收盤資料受阻" : job.state === "review" ? "預熱待核對" : prior ? "部分修訂受阻" :
      busy ? "自動等候" : ready ? "預熱完成" : "自動預熱中";
    return automationCard("local-inference", label, badge,
      detail.join(" · "),
      closeHeld ? "待主機空間及公司行動資料通過檢查，時間待估。" : prior ? "原紀錄核對後自動再判定，完成時間待估。" :
      busy ? "寫入結束後自動再判定，完成時間待估。" : "",
      stamp, closeHeld || prior || job.state === "review" ? "blocked" : busy ? "stale" : "running", progress);
  }

  function renderAutomation() {
    const target = overview("automation");
    if (!target) return;
    const data = fleet.automation;
    const stale = scheduleOld();
    overview("automation-clock").textContent = !data ? "尚無有效排程收據。"
      : (stale ? "觀測過期或更新失敗，保留最近收據 " : "排程觀測 ") + sampleTime(data.observed) +
        " · 台北時間。下次檢查時間不代表完成時間。";
    const cards = evidenceCards(data, stale);
    if (data?.inference) cards.unshift(inferenceCard(data.inference, stale));
    if (data?.paper_replay) cards.unshift(replayCard(data.paper_replay, stale));
    const acq = data?.continuous;
    if (acq?.state === "collecting" && !stale && Number.isSafeInteger(acq.accepted) &&
        Number.isSafeInteger(acq.rows) && Number.isFinite(Date.parse(acq.batch_observed))) {
      const quota = Number.isSafeInteger(acq.usage) && Number.isSafeInteger(acq.capacity) &&
                    acq.capacity > 0 && acq.usage <= acq.capacity && Math.abs(Date.now() - Date.parse(acq.quota_at)) <= 300000;
      const summary = Number.isSafeInteger(acq.group_commits) && Number.isSafeInteger(acq.grouped_results)
        ? "上批 " + number(acq.grouped_results) + " 件分組結算，含領取工作共提交 " + number(acq.group_commits) + " 次。" : "";
      const fix = Number.isSafeInteger(acq.wakeup_turns) && acq.wakeup_turns >= 0
        ? "回應喚醒修正已接手，上批有 " + number(acq.wakeup_turns) + " 次在等待前發現新回應。" : "";
      const reused = Number.isSafeInteger(acq.reused_reads) ? "上批重用連線核額 " + number(acq.reused_reads) + " 次。" + (Number.isFinite(acq.preflight_ms) ? "送前登記 P95 " + acq.preflight_ms.toFixed(1) + " 毫秒。" : "") : "";
      const phase = acq.transition === "staging" ? " · 原批次結清後自動換版" : acq.transition === "staged" ? " · 等待完整小時收據與原作業清空" :
        acq.transition === "switching" ? " · 喚醒修正接手中" :
        acq.transition === "draining" ? " · 交接封裝後由原批次自動換版" :
        acq.transition === "review" ? " · 換版待核對" : "";
      const pace = Number.isSafeInteger(acq.recent_starts) && Number.isSafeInteger(acq.five_minute_starts)
        && acq.recent_starts >= 0 && acq.recent_starts <= acq.five_minute_starts ?
        "本機全帳號近 1 分／5 分每秒登記 " + (acq.recent_starts / 60).toFixed(2) + "／" +
        (acq.five_minute_starts / 300).toFixed(2) + " 次。" +
        (acq.dispatch_ms === 180 ? "帳號每 180 毫秒一個名額，目標每秒 5.56 次。" : "") : "";
      const hour = Number.isSafeInteger(acq.account_hour_starts) && acq.account_hour_starts >= 0
        ? "近 60 分登記 " + number(acq.account_hour_starts) + " 次，平均每秒 " + (acq.account_hour_starts / 3600).toFixed(3) + " 次。" : "";
      const rate = Number.isFinite(acq.batch_rps) && acq.batch_rps >= 0 ?
        "補件上批每秒驗收 " + acq.batch_rps.toFixed(2) + " 次。" : "";
      const report = [acq.report_starts,acq.report_refills,acq.report_peak].every(n => Number.isSafeInteger(n) && n >= 0)
        && acq.report_peak > 0 && acq.report_peak <= 8 && acq.report_refills <= acq.report_starts
        && Math.abs(Date.now() - Date.parse(acq.report_at)) <= 900000
        ? "財報上批 " + number(acq.report_starts) + " 次，補位 " + number(acq.report_refills) + " 次，最多 " + number(acq.report_peak) + " 件同時在途。" : "";
      cards.unshift(automationCard("continuous", "FinMind · 持續補件", "自動執行中" + phase,
        "補件 v" + number(acq.worker_version) + " 上批於 " + date(acq.batch_observed) + " 完成 " + number(acq.accepted) + " 項，共 " + number(acq.rows) + " 列。",
        pace + hour + rate + report + summary + fix + reused + "優先追新，美股分鐘線最後補歷史。開盤不停。" + (quota ? "進度條顯示供應商本期帳戶用量。" : "用量待更新。"),
        acq.observed, "running", quota ? {current: acq.usage, total: acq.capacity, unit: "次請求"} : null));
    } else if (acq?.state) {
      const live = !stale && ["draining","observing"].includes(acq.state);
      cards.unshift(automationCard("continuous", "FinMind · 補件讀者換版",
        live ? acq.state === "observing" ? "新版接手中" : "原批次執行中" : "交接待核對",
        "先追新，美股分鐘線最後補歷史。沿用帳號共用額度，開盤不停。",
        !live ? "需核對原持有者及交棒收據，暫停估時。" : acq.state === "observing"
          ? "新版等待第一批實際收據，不重發。" : "原請求和認領清空後自動交接。時間依來源回應而定。",
        acq.observed, live ? "running" : "blocked"));
    }
    if (data?.paper_last?.state) {
      const job = data.paper_last;
      const queued = !stale && job.state === "queued";
      const running = !stale && job.state === "running";
      cards.unshift(automationCard("paper-last", "當沖模擬 · 12 月 21 日 100m 補算",
        queued ? "已排程" : running ? "自動補算中" : "待核對",
        "上市、上櫃開盤資料已核對 2,377 筆，98 筆缺限價。只產生模擬訊號。",
        queued ? "沿用同一批次鎖，前批釋放後自動接手。等待時間未定。" :
        running ? "已接手，驗收後移除此項。" : "未取得結案收據，需核對補算程序。",
        job.observed, queued || running ? "running" : "blocked"));
    }
    if (data?.paper_inputs && data.paper_inputs.state) cards.unshift(paperInputsCard(data.paper_inputs, stale));
    migrationCards(cards, data, stale);
    if (data?.cold_verify) cards.push(verifyCard(data.cold_verify, stale));
    if (data?.taifex) cards.push(tickCard(data.taifex, stale));
    cards.push(recurring("drive", data?.drive, stale), recurring("git", data?.git, stale));
    target.replaceChildren(...cards);
  }

  function reviewDetails(card, row) {
    const fields = ["candidate_objects", "candidate_bytes", "released_objects", "released_bytes",
      "verified_objects", "verify_total"];
    if (!fields.every(k => known(row[k])) || row.released_objects > row.candidate_objects ||
        row.released_bytes > row.candidate_bytes || row.verified_objects > row.verify_total) return;
    const add = (name, title, n, total, suffix) => {
      const id = "migration-" + row.id + "-" + name;
      const amount = make("p", "storage-operation-amount",
        title + " " + number(n) + "／" + number(total) + " 件" + suffix);
      amount.id = id + "-amount";
      card.append(amount);
      if (!total) return;
      const track = make("div", "mini-progress");
      const bar = make("progress");
      bar.id = id + "-progress";
      bar.setAttribute("aria-labelledby", amount.id);
      bar.max = total; bar.value = n;
      track.append(bar, make("span", "", (100 * n / total).toFixed(1) + "%"));
      card.append(track);
    };
    if (row.verify_total) add("verify", "新版已驗", row.verified_objects, row.verify_total, "");
    if (row.candidate_objects) {
      add("release", "雙端配對已釋放", row.released_objects, row.candidate_objects, " · " + storageAmount(row.released_bytes));
      card.append(make("p", "storage-copy", "換版候選 " + storageAmount(row.candidate_bytes) +
        " · 待釋放 " + storageAmount(row.candidate_bytes - row.released_bytes)));
    } else {
      card.append(make("p", "storage-copy", "目前沒有可替換的舊件，已釋放 " + storageAmount(row.released_bytes)));
    }
  }
  function jobCard(row, stale) {
    const eWorkspace = row.id === "e_reclaim" && row.unit === "bytes";
    const finlabFiles = row.id === "migration" && row.unit === "files";
    const historyTables = row.id === "reader" && row.unit === "tables";
    const card = make("article", "storage-operation-card");
    card.dataset.job = row.id;
    const title = make("div", "storage-disk-heading");
    const transferBatch = historyTables && row.reason === "transfer";
    const prefixBackup = row.id === "frame" && row.total === 29 && row.unit === "objects";
    const label = prefixBackup ? "E 歷史前段備份至 Google Drive"
      : finlabFiles ? "資料分流與內容核對"
      : transferBatch ? "E 工作卷本批回收"
      : historyTables ? "歷史指定版本抽驗"
      : isPublisherSwitch(row) ? "加密資料發布換代"
      : row.id === "adopt" && row.unit === "datasets" ? "主版交接"
      : row.id === "adopt" && row.unit === "files" ? "台指期主版交接" : workLabels[row.id];
    title.append(make("h4", "", label), make("span", "storage-state storage-operation-" +
      (stale ? "stale" : row.state), stale ? "上次觀測" : handoffLabel(row) || workStates[row.state]));
    const metric = row.unit === "bytes" ? bytes : number;
    const amount = known(row.current) ? metric(row.current) : "未回報";
    const total = known(row.total) && row.total > 0 ? metric(row.total) : "總量待核";
    const measured = known(row.current) && known(row.total) && row.total > 0 && row.current <= row.total
      && (!eWorkspace || (row.released_bytes === row.current && row.bytes === row.total));
    const track = make("div", "mini-progress");
    const progress = make("progress");
    progress.id = "migration-" + row.id + "-progress";
    progress.setAttribute("aria-label", label + (reviewRow(row) ? "相依核對進度" : "進度"));
    const percent = make("span", "", measured ? (100 * row.current / row.total).toFixed(1) + "%" : "待估");
    percent.id = "migration-" + row.id + "-percent";
    if (measured) { progress.max = row.total; progress.value = row.current; }
    track.append(progress, percent);
    const unit = historyTables ? "張表" : row.id === "inventory" ? "項版本核對" : workUnits[row.unit];
    let amountText = measured ? amount + "／" + total + " " + unit
      : amount + " " + unit + " · " + total;
    if (eWorkspace) {
      amountText = measured
        ? "已釋放 " + storageAmount(row.released_bytes) + " · 尚餘 " + storageAmount(row.total - row.released_bytes)
        : "釋放量待核對";
    }
    if (reviewRow(row)) amountText = "相依已核 " + amountText;
    card.append(title, make("p", "storage-operation-amount", amountText), track);
    const facts = [];
    if (row.id === "cold") {
      if (known(row.bytes)) facts.push("已核實原件範圍 " + storageAmount(row.bytes));
      if (measured) facts.push("尚餘 " + number(row.total - row.current) + " 批，待覆核與等待相依項目未分列");
    } else if (["pack_review", "head_review"].includes(row.id) && known(row.bytes)) {
      facts.push("清冊基線 " + storageAmount(row.bytes) + "，範圍可能重疊，回收另計");
    } else if (known(row.bytes)) facts.push("回收候選總量 " + storageAmount(row.bytes));
    if (eWorkspace) {
      if (known(row.backup_done) && known(row.backup_total) && row.backup_total > 0 &&
          row.backup_done <= row.backup_total) {
        const last = stale || row.backup_state === "stale" ||
          (row.backup_observed && outOfDate(row.backup_observed, known(row.reader_tables) && row.backup_state === "completed" ? 2100000 : 300000));
        facts.push((last ? "上次備份觀測 " : "歷史封裝備份 ") +
          number(row.backup_done) + "／" + number(row.backup_total) + " 包");
      }
      if (!stale && known(row.protected_bytes) && known(row.reader_bytes) && known(row.reader_tables)) {
        facts.push("受保護 " + storageAmount(row.protected_bytes),
          "待交接 " + number(row.reader_tables) + " 張表（" + storageAmount(row.reader_bytes) + "）");
      }
      facts.push("僅計 WSL 內實際釋放的空間。Windows E 槽映像檔是否縮小仍需另行確認。");
    } else if (!reviewRow(row) && known(row.released_bytes)) facts.push("實際釋放 " + storageAmount(row.released_bytes));
    if (row.id === "reclaim" && row.unit === "files" && measured) {
      const left = known(row.bytes) && known(row.released_bytes) && row.bytes >= row.released_bytes
        ? "，候選 " + storageAmount(row.bytes - row.released_bytes) : "";
      facts.push("尚餘 " + number(row.total - row.current) + " 檔" + left);
    }
    if (row.id === "export_dedup") facts.push("按本批核對的檔名計數，含保留的母檔。釋放量與 D 槽副本回收分列。");
    if (prefixBackup) facts.push("每個物件為一個封裝。核對雲端內容後另驗實際回收量。");
    if (transferBatch) facts.push("本批按表數計算，釋放容量見 E 工作卷累計。");
    if (facts.length) card.append(make("p", "storage-copy", facts.join(" · ")));
    if (reviewRow(row)) reviewDetails(card, row);
    let estimate = jobWaitReason(row, measured);
    const [low, high] = row.eta_seconds || [];
    const start = Date.parse(row.observed);
    if (stale) estimate = "觀測逾時或更新失敗，預估暫停";
    else if (row.automation === "unconfirmed") estimate += "，暫停估算";
    else if (reviewRow(row) && row.state === "completed") estimate += "。";
    else if (eWorkspace && row.state === "running") {
      estimate = measured ? "正在逐表回收。本批以外的資料仍須分批核對，整體完成時間待估。"
        : "本次釋放量待核對，暫停估算";
    } else if (transferBatch && row.state === "blocked") estimate = "本批回收受阻，完成時間待估";
    else if (["running", "verifying"].includes(row.state) && known(low) && known(high) && high >= low) {
      const left = start + low * 1000, right = start + high * 1000;
      const windowText = Date.now() > right ? "已過預估時間，等待新收據"
        : "預估完成 " + date(left) + (date(left) === date(right) ? "" : " 至 " + date(right));
      estimate = reviewRow(row) && row.reason ? estimate + " · " + windowText : windowText;
    } else if (transferBatch && row.state === "running") estimate = "逐表回收中，完成時間待估";
    else estimate += "，完成時間待估";
    if (transferBatch && row.state === "running" && !stale) estimate = "僅限本批 · " + estimate;
    if (finlabFiles) estimate = "僅限分流與雜湊這一步 · " + estimate;
    const eta = make("p", "storage-operation-estimate", estimate);
    eta.id = "migration-" + row.id + "-eta";
    const next = handoff(row, stale);
    card.append(eta);
    if (next) card.append(next);
    card.append(make("p", "storage-clock", "觀測 " + sampleTime(row.observed)));
    return card;
  }
  function renderJobs() {
    const view = fleet.work;
    const at = view && Date.parse(view.observed);
    const expired = clock => !Number.isFinite(clock) || Date.now() - clock > 300000 || clock - Date.now() > 30000;
    const stale = fleet.failed || view?.stale || expired(at);
    const jobs = (view?.jobs || []).filter(row => Object.hasOwn(workLabels, row.id) && !integratedSource(row));
    const live = latestRows(jobs, row => row.id, row => row.observed)
      .filter(row => Object.hasOwn(workStates, row.state) ||
        (reviewRow(row) && row.state === "completed" && known(row.total) && row.total > 0 && row.current === row.total))
      .sort((a, b) => workRank[a.state] - workRank[b.state]);
    const marker = fleet.failed ? "更新失敗，保留最近收據" : stale ? "觀測已過期" : "最近觀測";
    const old = row => stale || row.stale || outOfDate(row.observed, ["pack_review", "head_review"].includes(row.id) ? 2100000 : 300000);
    const counts = new Map();
    for (const row of live) {
      const mode = old(row) ? "" : handoffLabel(row);
      if (mode) counts.set(mode, (counts.get(mode) || 0) + 1);
    }
    const totals = [...counts].map(([mode, n]) => " · " + mode + " " + number(n)).join("");
    const unfinished = live.filter(row => row.state !== "completed").length;
    overview("work-clock").textContent = !view ? "未取得工作收據，進度與完成時間未知。"
      : marker + " " + sampleTime(view.observed) + " · " + number(unfinished) + " 項未完成" + totals;
    overview("work").replaceChildren(...live.map(row => jobCard(row, old(row))));
    if (fleet.recovery) renderRecoveryBadge(...fleet.recovery);
    const backup = view?.backup;
    overview("backup-drive").textContent = backup
      ? "Google Drive · " + (stale ? "上次收據 " : "") + date(backup.observed) + " · 已驗編碼物件 " +
        number(backup.objects) + " 個 · 含歷史去重 " + bytes(backup.bytes) + "。完整還原另驗。"
      : "Google Drive · 目前缺少可核對的編碼物件與容量收據。";
  }
  function renderReadable() {
    const rows = (fleet.groups || []).filter(({record_stats: s}) => s?.state === "verified" && known(s.count)
      && s.files_total > 0 && s.files_total === s.files_inspected && s.invalid_files === 0);
    overview("dataset-count").textContent = "可讀主表清冊 · 已核實 " + number(rows.length) + "／" +
      number(fleet.groups.length) + " 群組";
    overview("dataset-clock").textContent = "檔案統計觀測 " + date(fleet.groupsAt);
    overview("dataset-list").replaceChildren(...rows.map(row => {
      const s = row.record_stats;
      const card = make("article", "storage-operation-schedule");
      card.append(make("strong", "", row.title),
        make("span", "storage-copy", number(s.files_inspected) + " 檔 · " + number(s.count) + " 筆"),
        make("small", "storage-clock", s.first && s.last && s.bounds_state === "verified"
          ? String(s.first) + " 至 " + String(s.last) : "時間範圍待核"));
      return card;
    }));
  }
  const storageFeed = {preview: null, failed: false, pending: false, lastRead: 0, detailError: false};
  const expanded = () => section.closest("details")?.open === true || !section.closest("details");
  const versionTimes = data => [data?.generated_at_utc, data?.operations?.observed_at_utc,
    data?.d_pack_layout?.observed_at_utc, data?.d_backup_inventory?.observed_at_utc].map(t => Date.parse(t) || 0);
  function newerStorage(a, b) {
    const prior = versionTimes(b);
    return versionTimes(a).some((time, i) => time > prior[i]);
  }
  function renderRecoveryBadge(reclaimed, stale) {
    const heading = section.closest("details")?.querySelector(":scope > summary");
    if (!heading) return;
    let badge = heading.querySelector("[data-storage-progress-badge]");
    if (!badge) {
      badge = make("span", "storage-archive-badge");
      badge.dataset.storageProgressBadge = "true";
      heading.append(badge);
    }
    fleet.recovery = [reclaimed, stale];
    const active = fleet.work?.jobs?.find(row => row.id === "reclaim" && row.state !== "completed");
    if (known(active?.released_bytes)) {
      const old = fleet.failed || active.stale || Date.now() - Date.parse(active.observed) > 300000;
      badge.textContent = (old ? "上次確認 " : "") + "D 本批實際釋放 " + storageAmount(active.released_bytes);
    } else {
      badge.textContent = known(reclaimed) && reclaimed > 0
        ? (stale ? "上次確認 " : "") + "D 歷次封存回收 " + bytes(reclaimed) : "本批回收進度請見工作清單";
    }
  }
  function acceptStoragePreview(info) {
    const preview = info.storage;
    const valid = preview?.version === 1 && Number.isFinite(Date.parse(preview.generated_at_utc))
      && Date.now() - Date.parse(info.observed) < 120000 && Array.isArray(preview.nodes) && preview.nodes.length === 4
      && preview.nodes.every(n => Array.isArray(n.volumes) && n.volumes.every(v => v.capacity))
      && Array.isArray(preview.operations?.schedules);
    if (!valid) {
      storageFeed.failed = true;
      if (storageFeed.preview) {
        renderFleet(storageFeed.preview, true);
        renderCurrentSchedule(storageFeed.preview.operations, true);
      }
      // Keep old deployments and transient snapshot failures functional. Never
      // promote an invalid summary to an empty success or retry on every poll.
      if (!storageFeed.lastRead) void refresh();
      return;
    }
    if (Date.parse(preview.generated_at_utc) < Date.parse(storageFeed.preview?.generated_at_utc)) return;
    const changed = storageFeed.failed || JSON.stringify(preview) !== JSON.stringify(storageFeed.preview);
    storageFeed.failed = false;
    storageFeed.preview = preview;
    if (changed && !(Date.parse(preview.generated_at_utc) < Date.parse(state.data?.generated_at_utc))) {
      renderFleet(preview);
      const ops = preview.operations;
      const stale = !ops.observed_at_utc || ops.state === "stale";
      renderCurrentSchedule(ops, stale);
      renderRecoveryBadge(ops.reclaimed, stale);
    }
    if (expanded()) void refresh();
  }
  function requestStorage() {
    if (document.hidden || !expanded()) return;
    if (storageFeed.pending && state.data?.operations) {
      renderOperations(state.data.operations, state.data.cold_tiers?.return_capacity_recovery);
      storageFeed.pending = false;
    }
    void refresh();
  }
  document.addEventListener("data-monitor-overview", event => {
    const info = event.detail;
    const at = Date.parse(info.observed);
    if (Number.isFinite(at) && at < fleet.snapshotAt) return;
    if (Number.isFinite(at)) fleet.snapshotAt = at;
    acceptStoragePreview(info);
    if (Array.isArray(info.groups) && at > fleet.groupsAt) {
      fleet.groupsAt = at;
      fleet.groups = info.groups;
      renderReadable();
    } else if (info.failed && fleet.groups) {
      overview("dataset-clock").textContent = "更新失敗，保留檔案統計觀測 " + date(fleet.groupsAt);
    }
    const next = info.work;
    const valid = next?.version === 1 && Number.isFinite(Date.parse(next.observed)) && Array.isArray(next.jobs);
    if (valid && fleet.work && Date.parse(next.observed) < Date.parse(fleet.work.observed)) return;
    const changed = valid && fleet.work?.observed !== next.observed;
    fleet.failed = !valid;
    if (valid) fleet.work = next;
    const schedule = info.automation;
    const clock = Date.parse(schedule?.observed);
    const usable = schedule?.version === 1 && Number.isFinite(clock) && !schedule.unavailable && !info.failed;
    fleet.scheduleFailed = !usable || clock < Date.parse(fleet.automation?.observed);
    if (!fleet.scheduleFailed) fleet.automation = schedule;
    renderAutomation();
    renderJobs();
    if (changed && state.data?.operations) {
      storageFeed.pending = !expanded();
      if (!storageFeed.pending) renderOperations(state.data.operations, state.data.cold_tiers?.return_capacity_recovery);
    }
  });
  const allocationLabels = {
    primary: "正式主版", training: "訓練另鎖", protected: "其他受保護", backup: "獨立備份目錄",
    other_current: "其他現行引用", history: "歷史引用", staging: "暫存與在建", unclassified: "尚未分類",
  };
  function renderAllocation(data, failed) {
    const target = overview("d-allocation");
    if (!target) return;
    const preview = storageFeed.preview;
    const frame = data?.nodes?.find(node => node.id === "penguin")?.volumes?.find(v => v.id === "penguin-d");
    const capacity = frame?.capacity;
    const amount = capacity?.available_bytes;
    const capOld = failed || !capacity?.complete || capacity.state !== "measured";
    const when = capacity?.observed_at_utc;
    const capacityLine = make("p", "storage-clock",
      (capOld ? "上次容量觀測" : "全槽可用") + " · " + (known(amount) ? storageAmount(amount) : "待核對") +
      (when ? " · " + sampleTime(when) : ""));
    const line = make("div", "storage-disk-heading");
    const title = make("h4", "", "Penguin D 槽 · StockAgent 實占");
    line.append(title, capacityLine);
    const current = preview?.d_allocation;
    const valid = a => a && ["project", "packed"].includes(a.scope) && typeof a.complete === "boolean" &&
      Number.isFinite(Date.parse(a.observed_at_utc)) && known(a.allocated_bytes) &&
      a.categories && Object.keys(a.categories).length &&
      Object.entries(a.categories).every(([k,v]) => Object.hasOwn(allocationLabels,k) && known(v)) &&
      Object.values(a.categories).reduce((sum,b) => sum+b,0) === a.allocated_bytes;
    const fresh = valid(current) && !(Date.parse(current.observed_at_utc) < Date.parse(storageFeed.allocation?.observed_at_utc));
    if (fresh) storageFeed.allocation = current;
    const receipt = storageFeed.allocation;
    if (!receipt) {
      const layout = data?.d_pack_layout;
      const packed = layout?.present_allocated_bytes_hardlinks_once;
      const note = known(packed) ? "上次封裝清點 " + storageAmount(packed) + " · " + sampleTime(layout.observed_at_utc) +
        "。僅含已登錄的 D 槽封裝，互斥分類尚待核對。"
        : "尚未取得可對帳的實占清冊。分類與可回收量暫不估算。";
      target.replaceChildren(line,make("p","storage-clock",note));
      return;
    }
    const old = failed || storageFeed.failed || !fresh || receipt.stale || outOfDate(receipt.observed_at_utc, 43200000);
    const scope = receipt.scope === "packed" ? "已登錄封裝" : "專案檔案";
    const caption = make("p", "storage-copy");
    caption.append(make("strong", "", storageAmount(receipt.allocated_bytes)),
      document.createTextNode(" · " + scope + (receipt.complete ? "已盤點" : "部分盤點") +
        " · " + (old ? "上次清冊" : "盤點於") + " " + sampleTime(receipt.observed_at_utc)));
    if (old) caption.classList.add("allocation-old");
    const list = make("dl", "allocation-grid");
    for (const [key,label] of Object.entries(allocationLabels)) {
      const value = receipt.categories[key];
      const cell = make("div", "allocation-cell");
      cell.dataset.role = key;
      const term = make("dt", "", label);
      const definition = make("dd", "", known(value) ? storageAmount(value) : "未分列");
      if (known(value) && receipt.allocated_bytes > 0) {
        definition.append(bar(value, receipt.allocated_bytes, label + "占清冊"));
      } else if (!known(value)) cell.classList.add("allocation-unknown");
      cell.append(term, definition);
      list.append(cell);
    }
    const note = make("p","storage-clock","依 NTFS 實際配置計算，硬連結只計一次。共用檔案只歸入一類，其他用途的備份也可能計在主版或保護項目。獨立備份目錄僅涵蓋該目錄。未分列不等同於零。暫存和未知項仍需驗證才可回收。");
    target.replaceChildren(line, caption, list, note);
  }
  function renderFleet(data, failed = false) {
    renderAllocation(data, failed);
    const nodes = data?.nodes || [];
    overview("storage-clock").textContent = (failed ? "更新失敗，保留上次快照 · " : "") +
      number(nodes.length) + " 個節點 · " + sampleTime(data?.generated_at_utc) +
      " · WSL 內部與 Windows 實體容量分列，不可加總。";
    overview("volumes").replaceChildren(...nodes.map(node => {
      const item = make("article", "fleet-node");
      const heading = make("h4", "", node.label);
      const backup = node.id === "penguin" && data?.d_backup_inventory
        ? "D 備份清冊" + (failed || data.d_backup_inventory.stale ? "已過期" : "已登錄") + "，完整還原待核"
        : "未取得此節點的備份與還原收據";
      heading.append(make("small", "storage-clock fleet-node-backup", " · " + backup));
      item.append(heading);
      for (const vol of node.volumes) {
        const cap = vol.capacity;
        const line = make("div", "fleet-drive");
        line.dataset.drive = vol.id;
        const status = failed ? "上次觀測" : states[cap.state] || "待量測";
        line.append(make("strong", "", vol.label),
          make("span", "", "可用 " + bytes(cap.available_bytes) + (cap.complete ? "／" + bytes(cap.total_bytes) : "")),
          bar(cap.used_bytes, cap.total_bytes, vol.label + "已用"),
          make("small", "storage-clock", status + " · " + date(cap.observed_at_utc)));
        if (cap.state !== "measured" || failed) line.classList.add("fleet-old");
        item.append(line);
      }
      return item;
    }));
    const archive = data?.d_backup_inventory;
    const layout = data?.d_pack_layout;
    const copy = [];
    if (layout) copy.push("D／E 封裝 " + (layout.stale || failed ? "上次 " : "") + date(layout.observed_at_utc)
      + " · " + number(layout.dataset_count) + " 個資料集，" + number(layout.incomplete_datasets) + " 個未完整盤點");
    if (archive) copy.push("D 備份清冊 " + (archive.stale || failed ? "已過期 " : "") + date(archive.observed_at_utc)
      + " · " + number(archive.total_files) + " 檔 · 參照長度 " + bytes(archive.total_bytes));
    overview("backup-local").textContent = copy.length ? copy.join("。") + "。參照可共用物件，實占與還原另驗。"
      : "本機備份 · 等待清冊，未知範圍無法估算。";
  }

  const currentScheduleGroups = [
    ["下載、來源觀測", ["shioaji_storage", "cold_metadata_observation"]],
    ["D 槽正式發布", ["lakehouse", "public_cold_publish", "source_local_repack_queue"]],
    ["讀者與版本交接", ["workspace_source_handoff", "v3_reader_activation"]],
    ["容量、備份與回收", ["storage_pressure", "source_repack_retirement", "packed_transport"]],
  ];
  const currentScheduleIds = new Set(currentScheduleGroups.flatMap(([, ids]) => ids));
  const currentPhaseIds = new Set(["publish", "finmind_history", "repack", "d_new", "head_handoff", "old_gc", "daily_merge"]);
  function isCurrentSchedule(row) {
    return currentScheduleIds.has(row?.id) && row.registered === true
      && (row.mode === "continuous" || row.timer_active === true);
  }
  function renderCurrentSchedule(value, stale) {
    const node = document.getElementById("current-data-schedule-live");
    const clockNode = document.getElementById("current-data-schedule-clock");
    if (!node || !clockNode) return;
    const items = new Map((Array.isArray(value?.schedules) ? value.schedules : [])
      .filter(isCurrentSchedule).map(row => [row.id, row]));
    clockNode.textContent = stale || !items.size ? "暫無可用的即時排程觀測；不推算下次時間。"
      : "依已安裝的正式排程及最近觀測更新；未生效與舊架構排程不列入。";
    node.replaceChildren(...currentScheduleGroups.flatMap(([label, ids]) => {
      const rows = ids.map(id => items.get(id)).filter(Boolean);
      if (!rows.length) return [];
      const card = make("article", "storage-operation-schedule");
      card.append(make("strong", "", label));
      for (const row of rows) {
        const status = stale || row.stale ? "觀測已過期"
          : row.owner_state === "failed" ? "需查執行結果"
            : row.owner_running ? "執行中"
              : row.mode === "continuous" ? "等待執行者"
                : row.next_check_at_utc ? "下次檢查 " + date(row.next_check_at_utc)
                  : "等待下一次條件檢查";
        card.append(make("span", "storage-copy", row.label + " · " + status));
      }
      return [card];
    }));
  }

  function renderOperations(value, funding) {
    if (Array.isArray(value?.tasks)) value = {...value, tasks: latestTasks(value.tasks)};
    const valid = value?.contract === "stockagent.storage_operations.v1" && value.read_only === true && !!value.observed_at_utc;
    const observerStale = !valid || value.state === "stale";
    const ownsOverview = storageFeed.failed || !newerStorage(storageFeed.preview, state.data);
    if (ownsOverview) renderCurrentSchedule(value, observerStale);
    renderMigrationHealth(value?.migration_health);
    renderArchivePolicy(value?.archive_policy, observerStale);
    renderPreparedDispatch(value?.prepared_dispatch, Array.isArray(value?.tasks) ? value.tasks : [], observerStale, funding,
      value?.archive_policy);
    if (ownsOverview) {
      const reclaimed = valid && Array.isArray(value.tasks)
        ? value.tasks.filter(row => row.kind === "packed_archive_total")
          .reduce((sum, row) => sum + (row.metrics?.archive_D_reclaimed_bytes || 0), 0) : null;
      renderRecoveryBadge(reclaimed, observerStale);
    }
    $("storage-operations-observed").textContent = valid
      ? `備份與驗證收據核對 ${date(value.observed_at_utc)}（台北）${value.state === "stale" ? " · 觀測已過期，保留上次收據" : ""} · 頁面、容量及節點每 60 秒更新；較慢的收據核對保留各自原時間`
      : "備份與驗證進度尚未取得；磁碟容量仍獨立顯示。";
    const summary = valid ? value.summary || {} : {};
    const discarded = valid && Array.isArray(value.tasks) ? value.tasks
      .filter(row => row.kind === "local_testing_cleanup"
        && row.complete_evidence && known(row.metrics?.discarded_allocated_bytes))
      .reduce((total, row) => total + row.metrics.discarded_allocated_bytes, 0) : 0;
    const dDiscarded = valid && Array.isArray(value.tasks) ? value.tasks
      .filter(row => row.kind === "d_testing_cleanup" && known(row.metrics?.discarded_allocated_bytes))
      .reduce((total, row) => total + row.metrics.discarded_allocated_bytes, 0) : 0;
    const eDiscarded = valid && Array.isArray(value.tasks) ? value.tasks
      .filter(row => row.kind === "workspace_testing_cleanup" && row.complete_evidence
        && known(row.metrics?.discarded_allocated_bytes))
      .reduce((total, row) => total + row.metrics.discarded_allocated_bytes, 0) : 0;
    const operationStats = [
      ["執行中", summary.running], ["等待／前置待處理", known(summary.waiting) && known(summary.blocked) ? summary.waiting + summary.blocked : null],
      ["本範圍已驗收", summary.completed], ["累計回收 WSL 配置", bytes(known(summary.penguin_reclaimed_allocated_bytes)
        ? summary.penguin_reclaimed_allocated_bytes + discarded : null)],
      ["已釋放 D 舊測試", bytes(valid ? dDiscarded : null)],
      ["已釋放 E 舊測試", bytes(valid ? eDiscarded : null)]
    ];
    const driveOverview = valid && Array.isArray(value.tasks)
      ? value.tasks.find(row => row.kind === "drive_history") : null;
    if (known(driveOverview?.metrics?.drive_reclaimed_D_bytes)) {
      operationStats.push(["Drive 暫存已釋放 D", bytes(driveOverview.metrics.drive_reclaimed_D_bytes)]);
    }
    const candidateRows = valid && Array.isArray(value.tasks) ? value.tasks.filter(row =>
      row.kind === "minute_reader_cache" || row.kind === "offline_replay_pair"
        && (row.subject?.startsWith("offline-candidate-") || row.metrics?.candidate_working_set === 1)) : [];
    if (candidateRows.length) operationStats.push(["C 舊候選與快取已回收", bytes(candidateRows
      .filter(row => row.complete_evidence)
      .reduce((sum, row) => sum + (row.metrics?.reclaimed_allocated_bytes || 0), 0))]);
    if (summary.historical_unresolved > 0) operationStats.push(["歷史紀錄待核對", summary.historical_unresolved]);
    $("storage-operations-summary").replaceChildren(...operationStats.map(([label, amount]) => {
      const card = make("div", "storage-operation-stat");
      card.append(make("span", "storage-copy", label), make("strong", "", typeof amount === "string" ? amount : number(amount)));
      return card;
    }));
    const overall = value?.local_migration_eta || value?.overall_eta || {};
    $("storage-operations-eta").textContent = !observerStale && overall.known_completion_at_utc
      ? `本機遷移可估步驟最晚 ${date(overall.known_completion_at_utc)}（台北；${number(overall.estimated_tasks)} 項已有估計、${number(overall.unestimated_tasks)} 項待估${overall.blocked_tasks ? `，其中 ${number(overall.blocked_tasks)} 項有阻擋` : ""}）。這不是全庫完成時間；NAS 與獨立還原另列，後續未知步驟繼續取樣。`
      : `預估完成時間：${observerStale ? "觀測中斷，暫停估算" : overall.message || "等待原程序提供完整工作量與速度"}。各卡片會顯示速度、剩餘時間及阻擋；取樣後每分鐘自動更新。`;
    const attention = observerStale ? [{level: "blocked", label: "目前無法更新運行與排程觀測",
      message: "保留上次收據與原時間；下次仍會重試讀取。以下舊排程及活動不能當作即時狀態。"}]
      : Array.isArray(value.attention) ? value.attention : [];
    $("storage-operation-attention").replaceChildren(...attention.map(row => {
      const entry = make("div", `storage-operation-notice ${row.level === "blocked" ? "storage-operation-notice-blocked" : ""}`);
      entry.append(make("strong", "", row.label), make("p", "storage-copy", row.message));
      const clocks = [];
      if (row.last_report_at_utc) clocks.push(`原工作回報 ${date(row.last_report_at_utc)}`);
      if (row.next_attempt_at_utc) clocks.push(`原排程重試 ${date(row.next_attempt_at_utc)}`);
      if (clocks.length) entry.append(make("small", "storage-clock", `${clocks.join(" · ")}（台北）`));
      return entry;
    }));
    if (!attention.length) $("storage-operation-attention").append(make("p", "storage-copy",
      valid && value.state !== "stale" ? "本次沒有已回報的阻擋；未提供的遠端排程仍維持未知。" : "等待有效的阻擋與排程觀測。"));
    const focused = document.activeElement?.closest("[data-operation-detail]")?.dataset.operationDetail;
    const priority = {running: 0, blocked: 1, waiting: 2, unknown: 3, completed: 5};
    const taskPriority = row => row.historical_only === true ? 4 : (priority[row.state] ?? 3);
    const rows = valid && Array.isArray(value.tasks) ? activeTasks(value.tasks).sort((a, b) =>
      taskPriority(a) - taskPriority(b)
      || Number(b.kind === "local_testing_cleanup") - Number(a.kind === "local_testing_cleanup")
      || Number(b.kind === "retirement") - Number(a.kind === "retirement")
      || Number(b.kind === "provider_originals") - Number(a.kind === "provider_originals")) : [];
    const publication = !observerStale && rows.find(row => row.kind === "migration_publication"
      && row.state === "running" && !row.stale);
    const focus = [];
    if (publication) {
      const metrics = publication.metrics || {};
      focus.push(publication.label);
      if (Number.isSafeInteger(metrics.attempt_number) && metrics.attempt_number > 0) {
        focus.push(`第 ${number(metrics.attempt_number)} 次`);
      }
      focus.push(publication.phase_label);
      const p = publication.progress || {};
      const census = publication.subject === "finmind-free" && publication.phase === "censusing_source"
        && !known(p.total_items) && publication.eta?.scope === "finmind_source_census_estimate"
        && known(metrics.finmind_census_estimated_files) && metrics.finmind_census_estimated_files > p.completed_items;
      const units = {loading_sealed_pack_hints: "份續跑清冊", loading_previous_inventory: "筆清冊紀錄",
        validating_frozen_controls: "個控制檔", routing_and_hashing: "個已分類來源檔", censusing_source: "個來源檔"};
      if (known(p.completed_items) && (units[publication.phase] || p.metric === "items")) {
        const total = known(p.total_items) ? `／${number(p.total_items)}`
          : census ? `／預估 ${number(metrics.finmind_census_estimated_files)}` : "";
        focus.push(`${number(p.completed_items)}${total} ${units[publication.phase] || "項"}`);
      } else if (known(p.completed_bytes)) {
        focus.push(known(p.total_bytes) ? `${bytes(p.completed_bytes)}／${bytes(p.total_bytes)}` : bytes(p.completed_bytes));
      }
      if (publication.phase === "routing_and_hashing" && known(metrics.processed_source_files)
          && known(p.completed_items) && p.completed_items > metrics.processed_source_files) {
        focus.push(`其中 ${number(p.completed_items - metrics.processed_source_files)} 檔將在封裝時一併計算雜湊`);
      }
      if (publication.eta?.state === "estimated" && publication.eta.completion_at_utc) {
        const {completion_at_utc, remaining_seconds, fastest_seconds, slowest_seconds} = publication.eta;
        const end = Date.parse(completion_at_utc);
        focus.push(`${census ? "清點預估" : "本階段預估"} ${date(completion_at_utc)}（台北）完成`);
        // Anchor the range to the producer's observation, not the browser's
        // refresh time. Never extend a stale ETA by another polling interval.
        if ([remaining_seconds, fastest_seconds, slowest_seconds].every(known) &&
            fastest_seconds <= remaining_seconds && remaining_seconds <= slowest_seconds &&
            slowest_seconds <= 366 * 86400 && Number.isFinite(end)) {
          const origin = end - remaining_seconds * 1000;
          focus.push(`本階段估計範圍 ${date(origin + fastest_seconds * 1000)} 至 ${date(origin + slowest_seconds * 1000)}`);
        }
      }
    }
    // Keep a live rollout dependency beside the phase estimate. It has
    // its own clock, so never use a publisher's ETA as the handoff ETA.
    const handoff = !observerStale && rows.find(row => row.kind === "workspace_worker_handoff"
      && !row.historical_only && !row.stale && ["waiting", "blocked"].includes(row.state));
    if (handoff) {
      focus.push(publication && handoff.phase === "workspace_worker_wait" ? "下次封存程式交接" : "封存程式交接",
        handoff.phase_label || "等待驗收");
      if (handoff.reason) focus.push(handoff.reason);
    }
    $("storage-operations-focus").textContent = focus.join(" · ");
    // Detailed source blockers belong after the six pipeline summaries.
    const activeCache = row => !row.complete_evidence && (row.metrics?.candidate_compressed_minute_planned === 1
      || ["offline-workset-finlab-sdk", "offline-workset-shioaji-sdk"].includes(row.subject));
    const primaryCache = row => row.kind === "offline_replay_pair"
      && ["offline-workset-minute-parity", "offline-workset-finlab-sdk", "offline-workset-shioaji-sdk"].includes(row.subject);
    const candidateFocus = candidateRows.some(row => !row.complete_evidence) ? [...candidateRows].sort((a, b) =>
      Number(primaryCache(b)) - Number(primaryCache(a))
      || Number(b.kind === "minute_reader_cache") - Number(a.kind === "minute_reader_cache")
      || Number(activeCache(b)) - Number(activeCache(a))
      || taskPriority(a) - taskPriority(b) || Number(a.complete_evidence) - Number(b.complete_evidence)) : [];
    const reclaim = rows.find(row => row.kind === "archive_workspace_reclaim");
    const preparationReclaim = rows.find(row => row.kind === "frozen_preparation_retirement");
    const sdkCheck = rows.find(row => row.kind === "offline_sdk_acceptance");
    const recentWork = row => !!row && !row.complete_evidence;
    const showSDK = recentWork(sdkCheck);
    const driveJob = rows.filter(row => row.kind === "drive_history_job" && recentWork(row)
      && (row.state === "running" || row.metrics?.drive_job_versions > 0))
      .sort((a, b) => taskPriority(a) - taskPriority(b)
        || Date.parse(b.observed_at_utc) - Date.parse(a.observed_at_utc))[0];
    const currentDrive = driveJob && driveOverview
      ? {...driveJob, metrics:{...driveOverview.metrics, ...driveJob.metrics}} : driveJob || rows.find(row => row.kind === "drive_history");
    const directDrive = rows.find(row => row.kind === "drive_direct_packs");
    const personalDrive = rows.find(row => row.kind === "personal_drive_offload" && recentWork(row));
    const directVersion = rows.find(row => row.kind === "drive_direct_version" && recentWork(row));
    const driveOAuth = rows.find(row => row.kind === "drive_oauth_cutover" && recentWork(row));
    const sealedInstall = rows.find(row => row.kind === "migration_sealed_install" && recentWork(row));
    const taifexPublication = rows.find(row => row.kind === "migration_publication"
      && row.subject === "local-taifex-public-history" && recentWork(row));
    const finmindHistory = rows.find(row => row.kind === "finmind_history_handoff" && recentWork(row));
    const finmindPublication = rows.find(row => row.kind === "migration_publication"
      && row.subject === "finmind-free" && recentWork(row));
    const finmindWorkspace = rows.find(row => row.kind === "finmind_workspace_reclaim" && recentWork(row));
    const currentStorage = [publication, finmindPublication?.id !== publication?.id ? finmindPublication : null,
      personalDrive, finmindHistory, finmindWorkspace, recentWork(preparationReclaim) ? preparationReclaim : null,
      directDrive, directVersion, driveOAuth, sealedInstall, taifexPublication, currentDrive,
      recentWork(reclaim) ? reclaim : null,
      showSDK ? sdkCheck : null,
      showSDK ? rows.find(row => row.kind === "offline_replay_pair" && row.subject === "offline-workset-shioaji-sdk") : null]
      .filter(Boolean);
    const activeIds = new Set(rows.map(row => row.id));
    const focusedIds = new Set(currentStorage.map(row => row.id));
    const candidates = candidateFocus.filter(row => activeIds.has(row.id) && !focusedIds.has(row.id));
    const candidateIds = new Set([...focusedIds, ...candidates.map(row => row.id)]);
    const primary = latestRows([...currentStorage, ...candidates, ...rows.filter(row => row.kind !== "migration_dependency"
      && !candidateIds.has(row.id))], row => row.id, row => row.observed_at_utc).slice(0, 6);
    const primaryIds = new Set(primary.map(row => row.id));
    operationList.rows = rows.filter(row => !primaryIds.has(row.id));
    $("storage-operation-tasks").replaceChildren(...primary.map(operationCard));
    renderOtherOperations();
    if (focused) [...section.querySelectorAll("[data-operation-detail]")].find(node => node.dataset.operationDetail === focused)
      ?.querySelector("summary")?.focus({preventScroll: true});
    $("storage-operations-more").hidden = !operationList.rows.length;
    const omitted = Number(value.summary?.omitted_task_count) || 0;
    $("storage-operations-more-label").textContent = `其他未完成工作（${number(operationList.rows.length)}）${omitted > 0 ? `；另有 ${number(omitted)} 項超過清單上限` : ""}`;
    const schedule = valid && Array.isArray(value.schedules) ? value.schedules.filter(isCurrentSchedule) : [];
    const flow = valid && Array.isArray(value.flow) ? value.flow.filter(row => currentPhaseIds.has(row.id) && row.state !== "completed") : [];
    const migrationFlow = flow.filter(row => !row.branch || row.branch === "local_migration");
    $("storage-phase-timeline").replaceChildren(...migrationFlow.map(row => {
      const entry = make("tr");
      const heading = make("th", "", row.label);
      heading.scope = "row";
      let estimate;
      if (observerStale) estimate = "觀測已過期，暫停估算";
      else if (row.unassessed_source_count > 0) {
        const current = row.known_current_step_completion_at_utc
          ? `目前可估步驟最晚 ${date(row.known_current_step_completion_at_utc)}；` : "";
        estimate = `${current}另有 ${number(row.unassessed_source_count)} 個來源待確認交接；整階段待估`;
      }
      else if (row.state === "completed") estimate = "已完成此階段的已登錄範圍";
      else if (row.work_not_before_utc) estimate = `當沖優先，最早 ${date(row.work_not_before_utc)} 可再嘗試；完成時間待估`;
      else if (row.known_current_step_completion_at_utc) estimate = `目前可估步驟最晚 ${date(row.known_current_step_completion_at_utc)}；整階段及後續步驟待估`;
      else if (row.state === "blocked") estimate = "待解除阻擋；完成時間待估";
      else estimate = "等待本階段工作量與速度；完成時間待估";
      const time = make("td", "", estimate);
      if (!observerStale && row.next_check_at_utc) time.append(make("small", "storage-clock",
        `下次檢查 ${date(row.next_check_at_utc)}；不是完成時間`));
      entry.append(heading, make("td", "", observerStale ? "已過期" : operationStates[row.state] || "待觀測"), time);
      return entry;
    }));
    const stageLabels = new Map(flow.map(row => [row.id, row.label]));
    const coverageFocused = document.activeElement?.closest("[data-stage-coverage]")?.dataset.stageCoverage;
    $("storage-operation-flow").replaceChildren(...flow.map(row => {
      const entry = make("div", "storage-operation-stage");
      if (row.required_for_local_migration === false) entry.append(make("small", "storage-clock", "獨立流程，不阻擋本次本機遷移"));
      entry.append(make("strong", "", row.label), make("span", "storage-copy", observerStale ? "流程觀測已過期" : operationStates[row.state] || "等待觀測"),
        make("p", "storage-copy", row.condition));
      if (Array.isArray(row.depends_on) && row.depends_on.length) entry.append(make("small", "storage-clock",
        `逐固定版本接續：${row.depends_on.map(id => stageLabels.get(id) || "前一階段").join("、")}。其他版本可並行。`));
      if (!observerStale) {
        const pending = Number(row.pending_tasks) || 0;
        const done = Number(row.completed_tasks) || 0;
        const estimated = Number(row.estimated_current_steps) || 0;
        const missing = Number(row.unestimated_tasks) || 0;
        const parts = [`${row.id === "e_handoff" ? "交接器列管" : "已登錄"} ${number(done + pending)} 項 · 完成 ${number(done)} · 待處理 ${number(pending)}`];
        if (row.id === "e_handoff" && row.unassessed_source_count > 0) parts.push(
          `另有 ${number(row.unassessed_source_count)} 個已登錄來源未由此交接器列管；須逐一確認是否以其他方式切換，全部交接時間待估`);
        if (row.id === "retire" && row.unassessed_source_count > 0) parts.push(
          `另有 ${number(row.unassessed_source_count)} 個來源尚未完成交接審核，回收範圍待確認`);
        if (row.blocked_tasks) parts.push(`其中 ${number(row.blocked_tasks)} 項阻擋`);
        if (row.known_current_step_completion_at_utc) parts.push(`目前 ${number(estimated)} 項可估步驟最晚 ${date(row.known_current_step_completion_at_utc)}（台北）；${number(missing)} 項及後續步驟待估`);
        else if (pending || row.unassessed_source_count > 0) parts.push("完成時間待估：等待實際工作量、速度或前置條件");
        if (row.next_check_at_utc) parts.push(`下次排程檢查 ${date(row.next_check_at_utc)}（台北）`);
        entry.append(make("small", "storage-clock storage-stage-estimate", parts.join("；")));
        if (row.id === "e_handoff" && Array.isArray(row.unassessed_source_labels) && row.unassessed_source_labels.length) {
          const details = make("details", "storage-operation-details");
          details.dataset.stageCoverage = row.id;
          rememberDetails(details, "storage/stage/coverage/" + row.id);
          details.append(make("summary", "", `查看未由此交接器列管的來源（${number(row.unassessed_source_labels.length)}）`),
            make("p", "storage-copy", "以下數量來自 E 已複製的固定世代；尚未確認服務交接，不代表 C 原件已可回收。"));
          const staging = Array.isArray(value.tasks) ? value.tasks.filter(item => item.kind === "workspace_source_staging") : [];
          const list = make("ul", "storage-handoff-sources");
          for (const label of row.unassessed_source_labels) {
            const copy = staging.find(item => item.label === `WSL → E · 已登錄原始資料複製 · ${label}`);
            const progress = copy?.progress || {};
            const copied = copy?.complete_evidence && known(progress.total_bytes) ? bytes(progress.total_bytes) : "尚未確認";
            const files = copy?.complete_evidence && known(progress.total_items) ? `${number(progress.total_items)} 檔` : "檔數待確認";
            list.append(make("li", "", `${label}：E 固定副本 ${copied}，${files}；來源交接待核對，完成時間待估。`));
          }
          details.append(list);
          entry.append(details);
        }
      }
      return entry;
    }));
    if (coverageFocused) [...section.querySelectorAll("[data-stage-coverage]")]
      .find(node => node.dataset.stageCoverage === coverageFocused)?.querySelector("summary")?.focus({preventScroll: true});
    $("storage-operation-schedule-list").replaceChildren(...schedule.map(row => {
      const entry = make("div", "storage-operation-schedule");
      entry.append(make("strong", "", row.label), make("span", "storage-copy", observerStale || row.stale ? "排程快照已過期"
        : !row.registered ? "目前無法讀取已安裝排程"
          : row.owner_state === "failed" ? "原服務失敗；需核對失敗收據及重試時間"
          : row.mode === "continuous" ? (row.owner_running ? "原生命週期常駐執行，依工作及相依條件接續" : "原常駐執行者未運行")
          : row.timer_active === false ? "排程目前未生效"
          : row.next_check_at_utc ? `下次檢查 ${date(row.next_check_at_utc)}（台北）`
            : row.check_due && row.scheduled_check_at_utc ? `已到預定檢查 ${date(row.scheduled_check_at_utc)}（台北）；等待最新執行回報`
            : row.owner_running === true ? "本輪正在執行；下次時間未排定" : "尚未提供下次檢查時間"));
      if (!observerStale && !row.stale && row.owner_state && row.owner_state !== "unknown") entry.append(make("small", "storage-clock",
        `執行者：${({active: "運行中", activating: "本輪執行中", inactive: "目前未執行", deactivating: "正在結束", failed: "失敗"})[row.owner_state] || "未知"}${known(row.exit_code) && row.exit_code !== 0 ? ` · 上次退出碼 ${row.exit_code}` : ""}`));
      if (!observerStale && !row.stale && row.window_guard_reason === "tw_day_trade_priority_window" && row.work_not_before_utc)
        entry.append(make("small", "storage-clock", `當沖優先：下次為條件檢查；最早 ${date(row.work_not_before_utc)}（台北）可嘗試工作，並非完成時間。`));
      else if (!observerStale && !row.stale && row.owner_result === "exec-condition")
        entry.append(make("small", "storage-clock", "上次啟動條件未通過；下次觸發會重新檢查，不保證開始工作。"));
      if (row.last_check_at_utc) entry.append(make("small", "storage-clock", `上次觸發 ${date(row.last_check_at_utc)}（台北）`));
      const window = state.data?.cold_tiers?.schedule;
      if (row.id === "cold_tiers" && window) entry.append(make("small", "storage-clock",
        `實際整理時段每日 ${String(window.start_hour).padStart(2, "0")}:00–${String(window.end_hour).padStart(2, "0")}:00（台北），其餘時間只檢查。`));
      return entry;
    }));
    $("storage-operation-remote-schedule").hidden = true;
  }
  function renderCards() {
    const focused = document.activeElement?.dataset.storageSelect;
    const nodes = state.data.nodes.map(node => {
      const group = make("div", "storage-node");
      group.append(make("h3", "", node.label));
      const grid = make("div", "storage-disk-grid");
      grid.append(...node.volumes.map(card));
      group.append(grid);
      return group;
    });
    $("storage-capacities").replaceChildren(...nodes);
    syncSelection();
    if (focused) [...section.querySelectorAll("[data-storage-select]")].find(b => b.dataset.storageSelect === focused)?.focus({preventScroll: true});
  }
  function treeNode(row, parentKey) {
    const head = make("span", "storage-tree-line");
    head.append(make("span", "", `${row.label} · ${kinds[row.kind] || "其他"}`), make("strong", "", measuredBytes(row)));
    if (!row.children.length) {
      const leaf = make("div", "storage-tree-leaf");
      leaf.append(head);
      return leaf;
    }
    const details = make("details");
    details.dataset.storageNode = row.id;
    const key = parentKey + "/" + encodeURIComponent(row.id);
    const summary = make("summary");
    summary.append(head);
    const children = make("div", "storage-tree-children");
    details.addEventListener("toggle", () => {
      if (details.open && !children.childNodes.length) children.append(...row.children.map(child => treeNode(child, key)));
    });
    details.append(summary, children);
    rememberDetails(details, key);
    return details;
  }
  function renderExplorer() {
    const volume = volumes().find(v => v.id === state.selected);
    $("storage-explorer").hidden = !volume;
    if (!volume) return;
    $("storage-selected-title").textContent = `${volume.label} · 資料分類`;
    const group = volume.classification;
    const basis = group.observed_at_utc ? `量測於 ${date(group.observed_at_utc)}（台北）` : "尚無完成的分類清點";
    const phases = {complete: "已登錄目錄已清點", partial: "部分目錄已量測，其餘目錄待清點", scanning: `背景清點中，開始 ${date(group.started_at_utc)}`,
      unavailable: "本次清點失敗；保留上次結果", not_scanned: "未取得分類，等待觀測端"};
    const coverage = known(group.roots_total) && known(group.roots_completed)
      ? `已完成 ${group.roots_completed}／${group.roots_total} 個根目錄。` : "";
    const deferred = {retirement_wave_active: "清點暫讓路給資料回收。", retirement_wave_pending: "清點暫讓路給資料回收。",
      retirement_wave_lock_unobservable: "清點暫緩，等待回收狀態可觀測。", dataset_version_owner_active: "清點暫讓路給冷庫寫入與驗證。",
      dataset_version_owner_unobservable: "清點暫緩，等待冷庫工作狀態可觀測。",
      transport_relocation_owner_active: "清點暫讓路給 D → E 驗證與空間回收；容量與節點狀態仍每分鐘更新。",
      source_local_migration_active: "目錄分類清點暫讓路給封裝與遷移，避免競爭磁碟 I/O；容量及工作進度仍每分鐘更新。",
      provider_workspace_owner_active: "目錄分類清點暫讓路給來源搬移與驗證，避免競爭 C／E 小檔 I/O；容量、節點及工作進度仍每分鐘更新。",
      provider_workspace_observation_unavailable: "來源搬移狀態暫不可讀，目錄分類清點稍後再試；容量與節點觀測照常。",
      tw_opening_guard_active: "目錄清點暫讓路給台股開盤準備。",
      tw_trading_guard_active: "當沖優先，遞迴目錄清點暫停至交易保護時段結束；容量與工作進度仍每分鐘更新。",
      tw_trading_guard_unknown: "交易時段日曆暫無法確認，遞迴目錄清點暫緩；容量與工作進度仍每分鐘更新。",
      tw_opening_guard_unknown: "開盤時段交易守護狀態無法確認，目錄清點暫緩。"};
    $("storage-classification-state").textContent = `${phases[group.state] || "等待清點"}。${basis}${group.stale ? "；此分類已過期" : ""}。${group.layout_changed ? "服務路徑已調整；以下為搬移前清冊，等待背景重新清點。" : ""}${deferred[group.deferred_reason] || ""}${coverage}${group.allocated_bytes_is_lower_bound ? "≥ 表示已完成子目錄的實測下限；比例僅比較已量測內容，尚未掃描不當作零。" : ""}只含已登錄專案目錄；總磁碟其餘用量包含系統及其他檔案。`;
    let rows = group.tree;
    let parentBytes = group.allocated_bytes;
    let direct = null;
    const crumb = (text, depth) => {
      const button = make("button", "", text);
      button.type = "button";
      button.addEventListener("click", () => { state.path = state.path.slice(0, depth); state.visible = 12; renderExplorer(); });
      return button;
    };
    const crumbs = [crumb("所有已登錄目錄", 0)];
    const validPath = [];
    for (const id of state.path) {
      const row = rows.find(r => r.id === id);
      if (!row) break;
      validPath.push(id);
      crumbs.push(make("span", "", "／"), crumb(row.label, validPath.length));
      rows = row.children;
      parentBytes = row.allocated_bytes;
      direct = row.direct_or_unexpanded_bytes;
    }
    state.path = validPath;
    $("storage-breadcrumbs").replaceChildren(...crumbs);
    const hexagons = rows.slice(0, state.visible).map(row => {
      const button = make("button", `storage-hex storage-kind-${row.kind}`);
      button.type = "button";
      const pct = percentage(row.allocated_bytes, parentBytes);
      const inside = make("span", "storage-hex-inner");
      inside.append(make("span", "storage-hex-kind", kinds[row.kind] || "其他"),
        make("strong", "storage-hex-title", row.label), make("span", "storage-hex-bytes", measuredBytes(row)),
        bar(row.allocated_bytes, parentBytes, "占本層比例"),
        make("span", "storage-hex-detail", `${pct === null ? "比例未知" : `${pct.toFixed(1)}%`}${row.children.length ? " · 點開" : " · 本層最深"}`));
      button.append(inside);
      button.disabled = !row.children.length;
      button.setAttribute("aria-label", `${row.label}，${measuredBytes(row)}${row.children.length ? "，展開分類" : "，目前清點最深層"}`);
      button.addEventListener("click", () => { state.path.push(row.id); state.visible = 12; renderExplorer(); $("storage-breadcrumbs button:last-child")?.focus({preventScroll: true}); });
      return button;
    });
    $("storage-honeycomb").replaceChildren(...hexagons);
    $("storage-more").hidden = rows.length <= state.visible;
    $("storage-more").textContent = `顯示更多分類（還有 ${Math.max(0, rows.length - state.visible)} 個）`;
    $("storage-direct").textContent = !group.tree.length
      ? "尚未取得目錄分類。NAS／lab203 需要接上觀測回執；Windows C 槽只量容量，不掃描個人檔案。"
      : known(direct) && direct > 0 ? `本層直接檔案、目錄本身或尚未展開：${bytes(direct)}。` : "空間以實際配置位元組計算；分類占用不等於可刪除空間。";
    if ($("storage-tree").parentElement.open) renderTree(volume);
  }
  function renderTree(volume) {
    const group = volume.classification, tree = $("storage-tree");
    const revision = JSON.stringify([volume.id, group.observed_at_utc ?? null]);
    if (group.observed_at_utc && tree.dataset.revision === revision) return;
    tree.replaceChildren(...group.tree.map(row => treeNode(row, "storage/tree/" + encodeURIComponent(volume.id))));
    tree.dataset.revision = revision;
  }
  function validate(data) {
    if (data.contract !== "stockagent.storage_monitor.v1" || data.read_only !== true || data.production_control_possible !== false
      || !Array.isArray(data.nodes) || data.nodes.length !== 4 || data.nodes.some(n => !Array.isArray(n.volumes))) throw new Error("Invalid storage metadata");
    const rows = data.nodes.flatMap(n => n.volumes);
    if (!rows.length || rows.length > 64 || new Set(rows.map(v => v.id)).size !== rows.length
      || rows.some(v => typeof v.id !== "string" || !v.id || !v.capacity || !v.classification
        || !Array.isArray(v.classification.tree)
        || v.contained_in && (v.contained_in === v.id || !rows.some(parent => parent.id === v.contained_in)))) throw new Error("Invalid storage volumes");
  }
  function renderDBackup(inventory, progress) {
    const details = $("storage-d-backup-details");
    if (!inventory || !Array.isArray(inventory.groups)) {
      details.hidden = true;
      const scanning = progress?.state === "scanning" && known(progress.processed_bytes) && known(progress.total_bytes);
      const pct = scanning ? percentage(progress.processed_bytes, progress.total_bytes) : null;
      $("storage-d-backup-summary").textContent = scanning
        ? `正在分類既有清冊${pct === null ? "" : ` · ${pct.toFixed(1)}%`}${progress.completion_at_utc ? ` · 此步驟預估 ${date(progress.completion_at_utc)} 完成` : ""}；此估時只包含清冊分類。`
        : progress?.state === "waiting_priority"
          ? `當沖優先，清冊分類暫停${progress.work_not_before_utc ? `；最早 ${date(progress.work_not_before_utc)}（台北）可再嘗試` : ""}。`
        : progress?.state === "failed" || progress?.state === "stale"
          ? "清冊分類暫未完成，等待下次重試；磁碟容量與其他進度仍照常更新。"
          : "等待備份清冊分類；不會為顯示資訊重掃 D 槽原件。";
      return;
    }
    details.hidden = false;
    const source = progress?.state === "current" && progress.catalog_observed_at_utc
      ? progress.catalog_observed_at_utc : inventory.catalog_observed_at_utc;
    const sourceAge = source ? Date.now() - new Date(source).getTime() : null;
    const stale = !Number.isFinite(sourceAge) || sourceAge > 12 * 60 * 60 * 1000 || sourceAge < -300000;
    const scanPct = progress?.state === "scanning" ? percentage(progress.processed_bytes, progress.total_bytes) : null;
    const pending = progress?.state === "scanning"
      ? ` 新版本清冊分類中${scanPct === null ? "" : ` ${scanPct.toFixed(1)}%`}${progress.completion_at_utc ? `，此步驟預估 ${date(progress.completion_at_utc)} 完成` : ""}。`
      : progress?.state === "waiting_priority" ? ` 當沖優先，清冊分類暫停${progress.work_not_before_utc ? `；最早 ${date(progress.work_not_before_utc)}（台北）可再嘗試` : ""}。` : "";
    const unreferenced = inventory.roles?.unreferenced_cold_object;
    $("storage-d-backup-summary").textContent = `已登錄 ${number(inventory.total_files)} 個封存物件／${bytes(inventory.total_bytes)}；清冊觀測 ${date(source)}（台北）${stale ? "，觀測已過期或未知" : ""}。${known(unreferenced?.files) ? `其中 ${number(unreferenced.files)} 個物件在此清冊未被版本引用（${bytes(unreferenced.bytes)}），不可據此判定可刪。` : ""}${pending}`;
    const container = $("storage-d-backup-groups");
    if (container.dataset.revision === inventory.observed_at_utc) return;
    const groups = inventory.groups.filter(group => Array.isArray(group.datasets) && group.datasets.length).map(group => {
      const entry = make("details", "storage-tree-details");
      entry.dataset.group = group.id;
      const summary = make("summary", "", `${group.label} · ${number(group.datasets.length)} 個資料集 · ${number(group.retained_versions)} 個歷史版本 · 相關物件 ${bytes(group.referenced_bytes)}`);
      const list = make("ul", "storage-copy");
      const populate = () => {
        if (entry.open && !list.childNodes.length) {
          list.append(...group.datasets.map(item => make("li", "", `${item.name} · ${number(item.versions)} 個版本`)));
        }
      };
      entry.addEventListener("toggle", populate);
      entry.append(summary, list);
      rememberDetails(entry, "storage/d-backup/group/" + group.id);
      if (entry.open) populate();
      return entry;
    });
    container.replaceChildren(...groups);
    container.dataset.revision = inventory.observed_at_utc || "unknown";
  }
  function renderLayoutDatasets(layout) {
    const detail = $("storage-pack-datasets");
    const rows = Array.isArray(layout?.dataset_groups) ? layout.dataset_groups : [];
    detail.hidden = !rows.length;
    if (!rows.length) return;
    const body = $("storage-pack-dataset-rows");
    if (body.dataset.revision === layout.observed_at_utc) return;
    const total = key => rows.reduce((sum, row) => sum + (row[key] || 0), 0);
    $("storage-pack-datasets-summary").textContent = `依來源查看封裝：主版本新 ${number(total("current_new_datasets"))}、舊 ${number(total("current_old_datasets"))}、待確認 ${number(total("current_pending_datasets"))}；未盤點 ${number(total("unobserved_datasets"))}`;
    body.replaceChildren(...rows.map(row => {
      const tr = make("tr");
      const name = make("th", "", `${row.label}（${number(row.datasets)}）`);
      name.scope = "row";
      const current = make("td", "", `${number(row.current_new_datasets)}／${number(row.current_old_datasets)}／${number(row.current_pending_datasets)}`);
      if (row.unobserved_datasets) current.append(make("small", "storage-clock", `尚未盤點 ${number(row.unobserved_datasets)}`));
      const retained = make("td", "", `${number(row.new_versions)}／${number(row.old_versions)}／${number(row.unconfirmed_versions)}`);
      const placement = make("td", "", `D ${bytes(row.D_reference_bytes)} · E ${bytes(row.E_reference_bytes)}`);
      if (row.missing_names || row.unavailable_names) placement.append(make("small", "storage-clock", `未定位 ${number(row.missing_names)}；狀態待核對 ${number(row.unavailable_names)}`));
      if (row.current_missing_names) placement.append(make("small", "storage-policy-gap", `現行引用未定位 ${number(row.current_missing_names)}；需原 owner 核對`));
      tr.append(name, current, retained, placement);
      return tr;
    }));
    body.dataset.revision = layout.observed_at_utc;
  }

  function renderDPackTrial(trial) {
    const first = trial?.files?.[0];
    if (!first || !Array.isArray(first.candidates) || !first.candidates.length) {
      return;
    }
    const rows = first.candidates.map(c => `Zstd ${c.level}：${bytes(c.bytes)}、寫入 ${c.write_fsync_seconds.toFixed(2)} 秒`);
    $("storage-d-pack-trial").textContent = `E 槽樣本已完成欄位、數值與空值往返檢查：${first.name} 原始 ${bytes(first.source_bytes)}；${rows.join("；")}。這是單一小檔、熱快取與單次量測，未改動正式檔案，不能代表 D 槽效能或整批最佳格式。`;
  }
  async function refresh() {
    if (state.inFlight || document.hidden) return;
    if (!storageFeed.failed && storageFeed.preview) {
      if (!expanded()) return;
      if (state.loaded && !storageFeed.detailError && !newerStorage(storageFeed.preview, state.data)) return;
      // The shared gateway has an eight-second cache. Retry an older
      // response only after expiry, without reloading on immediate reopen.
      if (Date.now() - storageFeed.lastRead < 8500) return;
    }
    storageFeed.lastRead = Date.now();
    state.inFlight = true;
    const request = requests.begin();
    try {
      const data = await fetchJson("/data-monitor/api/storage", {signal: request.signal});
      if (!request.isCurrent()) return;
      validate(data);
      if (Date.parse(data.generated_at_utc) < Date.parse(state.data?.generated_at_utc)) return;
      state.data = data;
      state.loaded = true;
      storageFeed.pending = storageFeed.detailError = false;
      const rows = volumes();
      const fresh = rows.filter(v => v.capacity.state === "measured").length;
      const partial = rows.filter(v => v.capacity.state === "partial").length;
      $("storage-observed").textContent = `${rows.length} 個磁碟位置 · ${fresh} 個有近期完整容量、${partial} 個只有部分容量資訊。快照 ${date(data.generated_at_utc)}（台北）；容量每分鐘更新，分類每六小時清點。`;
      $("storage-efficiency").hidden = !data.efficiency;
      if (data.efficiency) {
        const proof = data.efficiency;
        $("storage-efficiency").textContent = `空間維護 ${date(proof.observed_at_utc)}：本次已驗證回收 ${bytes(proof.reclaimed_allocated_bytes)}，保留使用中的 ${bytes(proof.protected_active_bytes)}；${known(proof.compression_sample_files) ? proof.compression_sample_files : "—"} 個壓縮樣本已核對原值${proof.production_codec_changed ? "" : "，正式資料維持現行壓縮設定"}。`;
      }
      const tiers = data.cold_tiers;
      $("storage-tiers").hidden = !tiers;
      if (tiers) {
        const labels = {outside_daily_window: "等待每日冷區整理時段", waiting_d_capacity: "等待 D 槽容量",
          waiting_publication_window: "等待原發布鎖", waiting_migration_priority: "優先處理 D 空間回收與資料遷移；之後自動繼續冷區整理", bounded_cycle_complete: "本輪冷區整理完成",
          partial_failures_preserved: "部分批次失敗，原檔保留", existing_tier_owner_busy: "冷區整理執行中",
          waiting_local_objects: "等待原封包出現在 D 槽，再接續整理"};
        const schedule = tiers.schedule;
        const window = schedule ? `；每日 ${String(schedule.start_hour).padStart(2, "0")}:00–${String(schedule.end_hour).padStart(2, "0")}:00（台北）處理穩定超過 ${schedule.stable_after_hours} 小時的增量` : "";
        const d = rows.find(row => row.id === "penguin-d")?.capacity;
        // The prior gateway generation omits this newly published policy field.
        // Show only a time-limited, explicitly dated observation until the
        // normal gateway reload; never silently treat it as a current policy.
        const policyClock = Date.parse("2026-11-05T02:50:14Z");
        const policyAge = Date.now() - policyClock;
        const directReserve = schedule && known(schedule.reserve_bytes);
        const reserveBytes = directReserve ? schedule.reserve_bytes : policyAge >= 0 && policyAge < 12 * 3600000 ? 64 * 1024 ** 3 : null;
        const reserve = known(reserveBytes) && d?.state === "measured" && known(d.available_bytes)
          ? `。${directReserve ? "原程序回報" : "11 月 5 日 10:50 設定快照"}：此冷區整理流程保留 ${bytes(reserveBytes)}，D 可用 ${bytes(d.available_bytes)}${d.available_bytes < reserveBytes ? "，依該設定尚不足，恢復時刻待估" : ""}；其他備份流程各用自己的准入條件` : "";
        const work = tiers.last_work_cycle;
        const missing = work?.deferred_missing_members > 0
          ? `，${number(work.intents_with_missing_members)} 批中有 ${number(work.deferred_missing_members)} 筆待 D 槽原檔` : "";
        const last = work ? `。上輪於 ${date(work.observed_at_utc)} 處理 ${known(work.objects_completed) ? work.objects_completed : "—"} 個物件，原始大小 ${bytes(work.logical_bytes_processed)}，釋出 ${bytes(work.allocation_bytes_saved)}${missing}。此為單輪成果，非全庫壓縮率。` : "。尚無整理收據。";
        $("storage-tiers").textContent = `D 增量→穩定冷區：${tiers.stale ? "觀測已過期 · " : ""}${labels[tiers.state] || "等待狀態"}${window}${reserve}${last}`;
        const funding = tiers.return_capacity_recovery;
        const prepared = funding?.prepared_install;
        const source = funding?.source_publication;
        if (funding && (!data.archive_return || prepared || source)) {
          const phases = {inventory_scanning:"盤點可壓縮封包", awaiting_eligible_object:"等待符合條件的封包",
            waiting_owner:"等待使用中的資料交接", encoding:"整包核對與壓縮中", verified:"整包核對完成",
            retry_scheduled:"已排程重試", temporary_space_in_use:"等待暫存空間", queue_drained:"已完成回存",
            runway_funded:"目前空間可供本批回存", waiting_return_observation:"等待原回存排程的新收據",
            changed:"重新核對來源", excluded:"已保留使用中的物件", intent_reconciled:"已核對前次中斷狀態",
            stable_skipped:"略過已壓縮封包，繼續找可釋出空間的封包"};
          const owners = {dataset_versions:"資料集版本程序",source_replication:"來源複寫程序",catalog:"冷庫目錄程序",
            public_publisher:"公開庫的發布或讀取程序",private_publisher:"私有庫的發布或讀取程序",
            active_object_reader:"檔案仍有讀者",windows_transport:"Windows 磁碟通道",native_readback:"完整讀回",
            prepared_writer:"D 寫入交接"};
          const detail = Object.hasOwn(owners, funding.blocker) ? `（${owners[funding.blocker]}）` : "";
          const eta = funding.stale ? "等待新的實測" : source && source.shortfall_bytes === 0 ? "已達本批門檻"
            : source ? (source.eta_at_utc && Date.parse(source.eta_at_utc) > Date.now() ? date(source.eta_at_utc) : "等待連續的可用空間實測")
            : prepared ? "待實測可用空間的淨增加速度"
            : funding.state === "queue_drained" ? "已完成" : funding.eta
            ? `${date(funding.eta.overlap_at_utc)}～${date(funding.eta.serial_at_utc)}（依釋出及回存實速）`
            : "等待連續的空間釋出與回存實測";
          const sourceLabels = {"finmind-free":"FinMind", "local-bybit":"Bybit", "local-taifex-public-history":"期交所"};
          const fundingTitle = source ? `${sourceLabels[source.dataset]} · D 本批寫入空間` : prepared ? "D 新封包提交空間" : "D 回存空間";
          const gap = source || prepared ? `下一批提交還差 ${bytes((source || prepared).shortfall_bytes)} 可用空間。` : "";
          const skipped = funding.already_encoded_objects > 0 ? `已略過 ${number(funding.already_encoded_objects)} 個已有壓縮的封包。` : "";
          $("storage-tiers").prepend(make("span", "storage-capacity-recovery",
            `${fundingTitle} · ${funding.stale ? "上次觀測" : ""}${phases[funding.state] || "等待觀測"}${detail}。${gap}已核對 ${number(funding.verified_objects)} 包，實際釋出 ${bytes(funding.reclaimed_D_allocated_bytes)}。${skipped}預估完成時間 ${eta}。更新於 ${date(funding.observed_at_utc)}。`));
        }
      }
      renderCards();
      if (storageFeed.failed || !newerStorage(storageFeed.preview, data)) renderFleet(data);
      renderOperations(data.operations, data.cold_tiers?.return_capacity_recovery);
      renderReturnPipeline(data.archive_return);
      renderSqlite(data.frozen_sqlite, data.operations);
      renderLocalArchitecture(data.local_architecture, data.source_daily_activity);
      renderRuntime(data.runtime);
      renderDBackup(data.d_backup_inventory, data.d_backup_inventory_progress);
      const layout = data.d_pack_layout;
      renderLayoutDatasets(layout);
      $("storage-pack-layout").hidden = !layout;
      const remaining = Array.isArray(layout?.remaining_summary) ? layout.remaining_summary : [];
      $("storage-pack-remaining").hidden = !remaining.length;
      $("storage-pack-remaining").replaceChildren(...remaining.map(row => {
        const item = make("p", "storage-copy");
        item.append(make("strong", "", `${row.label}：${number(row.datasets)} 個。`),
          document.createTextNode(` ${row.next_action}。${row.eta_state === "not_applicable"
            ? "這是保留紀錄，不列為等待下載的工作。" : "完成時間待前置條件解除後，由實際處理進度估算；下次檢查時間見對應排程。"}`));
        return item;
      }));
      if (layout) {
        const groups = layout.groups || [];
        const totals = groups.map(row => `${row.label} ${number(row.present_names)} 個、${bytes(row.present_name_bytes)}`).join("；");
        const placed = groups.reduce((sum, row) => sum + (row.placed_on_E_name_bytes || 0), 0);
        const missing = groups.reduce((sum, row) => sum + (row.missing_names || 0), 0);
        const uncertain = groups.reduce((sum, row) => sum + (row.other_names || 0), 0);
        const anomalies = `${missing ? `另有 ${number(missing)} 個參照名稱當時未定位，不等於相同數量的原始資料遺失。` : ""}${uncertain ? `${number(uncertain)} 個名稱的狀態仍待核對。` : ""}`;
        const observation = data.d_pack_layout_progress;
        const stages = {metadata:"正在核對資料集清冊",presence:"正在查驗物件名稱",completed:"最近一輪格式盤點已提交",
          waiting_priority:"當沖優先，盤點暫停",waiting_owner:"優先讓原回收執行者完成，盤點保留進度等待重試",waiting_retry:"等待原盤點排程接續",failed:"本輪盤點未完成，原結果保留",stale:"本輪盤點心跳未更新，等待原排程接續"};
        const counts = observation && known(observation.completed_items) && known(observation.total_items)
          ? ` ${number(observation.completed_items)}／${number(observation.total_items)}` : "";
        const current = observation ? ` ${stages[observation.state] || "等待本輪盤點狀態"}${counts}${observation.work_not_before_utc ? `；最早 ${date(observation.work_not_before_utc)}（台北）可再嘗試` : ""}${observation.metadata_cache_hits ? `，已重用 ${number(observation.metadata_cache_hits)} 份未變清冊` : ""}。` : "";
        $("storage-pack-layout").textContent = `${layout.stale ? "舊觀測 · " : ""}${date(layout.observed_at_utc)} 新舊格式清點：${totals}；另有 ${bytes(placed)} 已定位 E。${anomalies}${layout.incomplete_datasets ? `${number(layout.incomplete_datasets)} 個資料集當時未能納入。` : ""}名稱長度含共用別名，不能相加作磁碟用量；完整盤點約每 6 小時更新，未完成工作沿原排程重試，網站每分鐘讀快照。${current}`;
      }
      renderDPackTrial(data.d_pack_trial);
      renderExplorer();
      $("storage-error").hidden = true;
    } catch (error) {
      if (error.name === "AbortError" || !request.isCurrent()) return;
      $("storage-error").hidden = false;
      $("storage-error").textContent = state.loaded ? "本次儲存快照讀取失敗，保留上次結果；請留意各項量測時間。" : "儲存快照暫時無法讀取，稍後自動重試。";
      renderRuntime(state.data?.runtime, true);
      storageFeed.detailError = true;
      if (storageFeed.failed || !storageFeed.preview) renderFleet(state.data, true);
      if (state.data?.operations) renderOperations({...state.data.operations, state: "stale",
        tasks: (state.data.operations.tasks || []).map(row => row.complete_evidence ? row : {...row, stale: true,
          eta: {state: "stale", message: "本次快照無法讀取，保留上次進度；完成時間暫停估算。"}})});
    } finally {
      if (request.isCurrent()) { state.inFlight = false; request.finish(); }
    }
  }
  $("storage-close").addEventListener("click", () => {
    const previous = state.selected;
    state.selected = null;
    preferences?.set(volumePreference, null);
    state.path = [];
    syncSelection();
    renderExplorer();
    [...section.querySelectorAll("[data-storage-select]")].find(b => b.dataset.storageSelect === previous)?.focus();
  });
  $("storage-more").addEventListener("click", () => { state.visible += 12; renderExplorer(); });
  $("storage-operations-more").addEventListener("toggle", () => {
    renderOtherOperations();
  });
  $("storage-tree").parentElement.addEventListener("toggle", () => {
    if ($("storage-tree").parentElement.open) {
      const volume = volumes().find(v => v.id === state.selected);
      if (volume) renderTree(volume);
    }
  });
  preferences?.subscribe(volumePreference, value => {
    state.selected = typeof value === "string" ? value : null;
    state.path = []; state.visible = 12;
    syncSelection();
    renderExplorer();
  });
  core.observeVisibility(section, visible => { if (visible) requestStorage(); });
  document.addEventListener("acquisition:reveal", event => {
    if (event.detail?.id === "acq-storage") requestStorage();
  });
  document.addEventListener("visibilitychange", () => {
    if (storageFeed.failed) void refresh();
    else requestStorage();
  });
  async function pollStorage(allowCatchup = true) {
    const started = performance.now();
    const previous = state.data?.operations?.observed_at_utc;
    const available = !document.hidden && !state.inFlight && (storageFeed.failed || !storageFeed.preview);
    if (available) await refresh();
    const current = state.data?.operations?.observed_at_utc;
    const age = Date.now() - Date.parse(current);
    // The observer and browser have independent minute clocks. If a regular
    // poll just missed a publication, check once after the local API cache
    // expires, then anchor the next minute to that later observation.
    const catchup = allowCatchup && available && current && current === previous && age >= 60000 && age < 150000;
    const delay = catchup ? 12000 : 60000;
    setTimeout(() => { void pollStorage(!catchup); }, Math.max(1000, delay - (performance.now() - started)));
  }
  setTimeout(() => { void pollStorage(); }, 60000);
  if (section.closest("details")?.open) requestStorage();
})();
