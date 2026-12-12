"use strict";

(() => {
  const dashboard = window.StockAgentDashboard;
  const {byId, escapeHtml, setText, setTrustedHtml} = dashboard;
  const search = byId("history-search");
  const version = byId("history-version");
  const pageSize = 36;
  let index = null;
  let page = 0;

  const versionKey = (row) => row.dataset?.fingerprint || "unknown";
  const range = (dataset) => dataset?.from && dataset?.to ? `${dataset.from} ～ ${dataset.to}` : "";

  function folds(ids) {
    const runs = [];
    for (const id of ids) {
      const last = runs.at(-1);
      if (last && last[1] + 1 === id) last[1] = id;
      else runs.push([id, id]);
    }
    return runs.map(([start, end]) => start === end ? start : `${start}–${end}`).join("、");
  }

  function listVersions() {
    const selected = version.value;
    const versions = new Map();
    for (const row of index.rows) {
      const key = versionKey(row);
      const known = versions.get(key);
      if (known) known.count += 1;
      else versions.set(key, {dataset: row.dataset, count: 1});
    }
    setTrustedHtml(version, '<option value="all">全部版本</option>' + [...versions].map(([key, value]) => {
      const label = key === "unknown" ? "版本未留存" : `${key.slice(0, 12)} ${range(value.dataset)}`.trim();
      return `<option value="${escapeHtml(key)}">${escapeHtml(label)}（${value.count} 組）</option>`;
    }).join(""));
    version.value = versions.has(selected) ? selected : "all";
    const totalFolds = index.rows.reduce((sum, row) => sum + row.fold_ids.length, 0);
    setText("history-totals", `${dashboard.formatNumber(index.rows.length)} 組實驗 · ${dashboard.formatNumber(totalFolds)} 個已完成折 · ${versions.size - Number(versions.has("unknown"))} 個已識別資料版本`);
  }

  function sourceText() {
    const cold = index.sources?.cold;
    const vast = index.sources?.vast;
    const bulk = index.sources?.bulk;
    const messages = [];
    if (cold?.state === "scanning") messages.push(`冷庫清點中 ${cold.inspected}／${cold.total}`);
    else if (cold?.state === "ready" || cold?.state === "partial") messages.push(`冷庫已查 ${cold.inspected} 個封存登錄`);
    else if (cold?.state === "unreachable") messages.push("本次未連上冷庫");
    else messages.push("等候冷庫清點");
    if (cold?.unreadable) messages.push(`${cold.unreadable} 個封存登錄無法讀取`);
    if (bulk?.state === "scanning") messages.push(`大宗封存核對中 ${bulk.checked}／${bulk.total}`);
    else if (bulk?.state === "ready") messages.push(`已核對 ${bulk.total} 個大宗封存`);
    if (bulk?.unreadable) messages.push(`${bulk.unreadable} 個大宗封存讀取受限`);
    if (vast?.state === "unreachable") messages.push("Vast 顯示上次讀回");
    setText("history-source", messages.join(" · "));
  }

  function render() {
    if (!index) return;
    const terms = search.value.toLowerCase().trim().split(/\s+/).filter(Boolean);
    const rows = index.rows.filter((row) => {
      if (version.value !== "all" && version.value !== versionKey(row)) return false;
      const text = [row.name, row.study, row.clock, row.model, row.family, row.dataset?.fingerprint, row.sources.join(" ")]
        .filter(Boolean).join(" ").toLowerCase();
      return terms.every((term) => text.includes(term));
    });
    const count = Math.ceil(rows.length / pageSize);
    page = Math.min(page, Math.max(0, count - 1));
    const start = page * pageSize;
    const shown = rows.slice(start, start + pageSize);
    setText("history-window", rows.length ? `顯示 ${start + 1}–${start + shown.length}／${rows.length} 組` : "沒有符合條件的已完成實驗。");
    byId("history-pages").hidden = count < 2;
    byId("history-previous").disabled = page === 0;
    byId("history-next").disabled = page + 1 >= count;
    setText("history-page-number", `第 ${page + 1}／${count} 頁`);
    const target = byId("history-rows");
    const html = !shown.length ? "" : `<div class="table-wrap" tabindex="0" role="region" aria-label="已完成實驗與資料版本">
      <table><thead><tr><th scope="col">實驗</th><th scope="col">資料版本</th><th scope="col">已完成折</th>
      <th scope="col">曲線／回測</th><th scope="col">來源</th></tr></thead><tbody>${shown.map((row) => {
        const href = `../experiment/?${new URLSearchParams({run: row.experiment || row.id})}`;
        const data = row.dataset?.fingerprint;
        return `<tr><td class="history-run"><a class="training-experiment-link" href="${escapeHtml(href)}">${escapeHtml(row.name)}</a>
          ${row.study === row.name ? "" : `<small>${escapeHtml(row.study)}</small>`}</td>
          <td>${data ? `<code title="${escapeHtml(data)}">${escapeHtml(data.slice(0, 12))}</code>` : "版本未留存"}
            ${range(row.dataset) ? `<small>${escapeHtml(range(row.dataset))}</small>` : ""}</td>
          <td>${folds(row.fold_ids)}<small>${row.fold_ids.length} 折</small></td>
          <td>${row.loss_folds} 折 Loss<small>${row.return_folds} 折報酬序列</small></td>
          <td>${escapeHtml(row.sources.join("、"))}</td></tr>`;
      }).join("")}</tbody></table></div>`;
    if (setTrustedHtml(target, html)) dashboard.enhanceResponsiveTables(target);
  }

  async function refresh() {
    try {
      const next = await dashboard.fetchJson("../api/history", {timeoutMs: 10000});
      if (next.contract !== "stockagent_training_history_v1" || !Array.isArray(next.rows)) throw new TypeError("invalid catalog");
      index = next;
      listVersions();
      sourceText();
      render();
    } catch {
      setText("history-source", index ? "更新中斷，顯示上次載入的紀錄。" : "目前無法讀取訓練紀錄。");
    }
  }

  const applyFilters = () => { page = 0; render(); };
  search.addEventListener("input", applyFilters);
  version.addEventListener("change", applyFilters);
  byId("history-previous").addEventListener("click", () => { page -= 1; render(); });
  byId("history-next").addEventListener("click", () => { page += 1; render(); });
  dashboard.scheduleRefresh(refresh, {intervalMs: 60000, refreshOnVisible: "overdue"});
})();
