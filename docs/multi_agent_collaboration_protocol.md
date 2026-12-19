# StockAgent 共用寫入與交接

多位代理共用同一任務時，驗收以寫入域、活躍持有者、版本和證據為準。代理名稱與模型可替換。唯讀研究不需要寫入租約。獨立任務不因本文件而被要求另開代理。

實作入口：[`tools/agent_collab_protocol.py`](../tools/agent_collab_protocol.py)
測試套件：[`test/test_agent_collab_protocol.py`](../test/test_agent_collab_protocol.py)

---

## 一、可驗證條件

1. **共享基底單一真相（SSOT on Shared Substrate）**
   - 對話視窗、ChatGPT 沙盒輸出（如 `outputs/StockAgent-Codex-Plan.md`）或 Antigravity 私有腦區僅為**呈現視圖**，不具權威性。
   - 唯一權威真相位於本機共用檔案系統：`artifacts/operations/agent-workflow/tasks/<task_id>/task.json`、封口收據（`one-cut/single-ops-*/handoff.json`）、協作交接鏈（`artifacts/operations/agent-workflow/collab/<task_id>/`）與即時系統狀態（`systemd` / 掛載 / 內容摘要）。
2. **寫入域互斥與樂觀併發控制（Partitioned Write-Domain Leases + CAS）**
   - 雙代理**平行唯讀**永遠安全；對同一寫入域（檔案、systemd unit、儲存鎖、任務里程碑）同時寫入會造成腦裂。
   - 任何修改前必須對目標寫入域申請互斥租約（`flock` + `(pid, start_ticks)` 存活驗證 + TTL）；僅在證實程序死亡或逾時時才允許回收過期租約，絕不搶奪存活租約。
   - 封口交接前以 `task.json` 的 SHA-256 進行樂觀 CAS 檢查；若對方代理期間已推進任務，必須先重讀差異再合併。
3. **能力互補與正交分工（Orthogonal Tracks & Independent Verification）**
   - **長時 I/O 與輪詢交給常駐 systemd 服務**（如 `storage-lifecycle`、`history-138-*-routed`、`history-follow`、`reference-index-143`、`finmind-relay-142`、`drive-daily-index`），兩位代理皆不重發既有工作、不在前景空轉輪詢。
   - **正交軌道平行推進**：同一時段將任務切為無交集的寫入域（例如一位代理負責儲存生命週期／鎖定切換，另一位負責隔離程式碼效能優化、前端快照或獨立測試驗證）。
   - **跨模型獨立驗收（Adversarial Cross-Verification）**：代理 A 產出帶 SHA-256 證據的 `0400` 封口交接後，接手者可用 `verify` 檢查雜湊鏈和檔案身分。功能驗收仍要看測試收據或重跑受影響入口。
4. **零信任證據與不可破壞不變量（Zero-Trust Evidence）**
   - `active`、HTTP 200 或對話宣稱皆非完成證據；必須由實際 `pid/start_ticks`、SHA-256 摘要與讀回測試證實。
   - 強制四項不變量：`no_duplicate_dispatch`、`no_source_deleted`、`training_pins_untouched`、`no_unverified_release`。
5. **交接範圍**
   - 需要移交時封存含前一版摘要的 0400 封包。摘要長度與檢查耗時由實測報告。只有真正發生的更動與未解項目需要交接。

## 二、StockAgent 標準寫入域劃分

| 寫入域（`--domain`） | 涵蓋範圍 | 互斥規則 |
| --- | --- | --- |
| `storage:finmind-relay` | FinMind 發布觀察、`finmind-relay-*`、3 下載器交接 | 單一持有者；禁重發 `#69` |
| `storage:d-reclaim` | D 槽重複物件回收（含剩餘 769 件 29 鎖空檔承接） | 單一持有者；須待原工作放鎖 |
| `storage:e-history` | E 槽歷史差異封裝、`history-follow`、`review_tick`、正式讀者切換 | 單一持有者；保留原 SHA 針腳 |
| `storage:reference-index` | `stockagent-reference-index-*`、77 筆回收提示與 4 個冷來源核對 | 單一持有者；查無引用不可放行刪除 |
| `code:web-snapshot` | `services/*_dashboard/*`、`public_daily_quotes.py`、共用快照與前端增量更新 | 可與儲存域平行開發（隔離驗證） |
| `code:training-recipe` | 訓練資料投影、自然分片與完整配方驗證 | 可與儲存域平行；不動正式訓練鎖 |
| `collab:protocol` | 跨代理協作工具、文件與交接索引 | 輕量短租約 |
| `git:commit` | Git 暫存與提交（預設保留給 23:30 `stockagent-daily-git.timer`） | 兩代理皆不手動提交推送 |

---

## 三、具體交接範例

```bash
source scripts/runtime_env.sh
TASK=architecture-migration-20261212

# 1. 唯讀檢查目前租約、最新交接與 task.json CAS 摘要
run_fintech_python tools/agent_collab_protocol.py status --task-id "$TASK"

# 2. 申請本次目標寫入域租約（帶入預期 task_sha256）
run_fintech_python tools/agent_collab_protocol.py acquire \
  --task-id "$TASK" --domain storage:e-history \
  --agent-id antigravity-gemini --session-id "$SESSION_ID" \
  --intent "修復 review-state 暫時性 open-batch 誤鎖並推進讀者索引"

# 3. 執行實作、隔離驗證與證據落盤（不修改未承租寫入域）

# 4. 封裝不可變 0400 交接封包並產生給對方代理的精簡交接指令
run_fintech_python tools/agent_collab_protocol.py seal \
  --task-id "$TASK" --seq 144 \
  --agent-id antigravity-gemini --model "Gemini 4 Neon" \
  --surface antigravity --session-id "$SESSION_ID" \
  --domain storage:e-history \
  --summary "..." --facts-json facts.json --evidence path/to/receipt.json \
  --peer gpt-6.3-astra --peer-domain storage:d-reclaim \
  --peer-brief "..." --attest-invariants

# 5. 釋放租約並印出給對方代理（GPT6.3 ASTRA 或 Antigravity）的接續指令
run_fintech_python tools/agent_collab_protocol.py release \
  --task-id "$TASK" --domain storage:e-history \
  --agent-id antigravity-gemini --session-id "$SESSION_ID"
run_fintech_python tools/agent_collab_protocol.py render-prompt --task-id "$TASK"

# 6. 對方代理接手時先獨立驗收前任交接
run_fintech_python tools/agent_collab_protocol.py verify \
  --task-id "$TASK" --seq 144 \
  --reviewer-id gpt-6.3-astra --reviewer-model "GPT-6.3 ASTRA" \
  --verdict pass --check "sha256+regression"
```
