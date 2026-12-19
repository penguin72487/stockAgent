---
name: stockagent-storage-operations
description: "操作 StockAgent 四節點架構：penguin authority、D immutable lake、DuckLake 版本、Temporal lifecycle、rclone 按需複寫、Syncthing ingress、lab203／NAS archive 與 Restic 備份、Vast 訓練回傳、恢復與回收。用於這些流程的查詢、接手、修復與優化；一般 SQL、策略、模型架構或網站開發不觸發。"
---

# StockAgent 四節點儲存維運

角色以 `configs/data_sync/node_storage_roles.json`、已部署 unit、程序、mount 及收據互證。lab203 固定副本未必是 Git checkout。進度查詢限唯讀。查閱 `docs/agents/storage.md` 相關段落，開機恢復另查 `docs/agents/runtime.md`。一個角色或同名路徑不足以放行刪除。

| 節點／位置 | 保存與工作責任 |
| --- | --- |
| penguin C WSL ext4／SSD | 程式、正式服務、PostgreSQL／下單 ledger、控制索引、網站必要 projection／模型；舊 raw 在正式切換及還原驗收前仍保護，不代表已遷移 |
| penguin E NVMe 原生 ext4 工作卷 | 下載增量、封裝與備份中轉、按需解碼讀取；已登錄暫留封存由原 owner 回存 D。核對 volume GUID、VHD 登錄、ext4 UUID 與實體／guest 空間 |
| penguin D HDD，packed 及 guarded immutable lake | 唯一本機永久冷庫；保留完整版本、獨有資料與原來源身分，等價封裝共用內容。核對固定邏輯清冊、原值讀回和實際配置空間 |
| lab203 | Receive Only 封閉 ingress、中繼 NAS、獨立驗證及回傳機器收據；不承接網站或訓練 |
| NAS | immutable archive 保存 lake/source 版本；Restic 保存 code/config/SQL 與原歷史；保留／prune 是獨立政策 |
| Vastai1T | 非持久訓練節點；cold index、當期 exact source、遠端生成的工作集／cache、尚未驗證回傳的結果 |

2026-11-18 的本機配置取代 11-10 的 E 長期暖封存安排。先查 `docs/agents/storage.md`
開頭的配置與容量條件，再由原收據核對已回存、仍在 E、未知清冊與空間水位。
E 名稱回收需要固定 D 封裝、resolver 交接與來源引用重查。獨立讀回遵循
儲存契約的常規驗收，僅在原遷移申請有使用者授權的暫時略過設定時採封裝提交收據。
離機備份與本機 placement 各依自己的責任與收據驗收。

排程、來源合併、封裝規格及納入範圍查儲存契約的適用段落與原 owner 設定。
保留現行與舊版獨有鍵、所有指定版本與未知物件。來源版本／發布時間沿原收據，
封裝時間另記。偶發空間或鎖等待先查哪個原 owner 能釋出下一批容量；以固定清冊
跟進已完成量及阻礙，仍有容量或引用未知的部分維持待查。

接手既有儲存任務時，若本庫有 `scripts/agent_task_progress.py`，先用
`stockagent-agent task progress "$task_id" --include-next --evidence 2 --paths`
取得下一步與收據位置。用 `--if-known "$revision"` 省略未變的任務內容。
背景批次會在任務版本未變時繼續前進，每次仍應核對最新封口、實際持有者與
目的槽餘量。若發現進度落差，用 `--verify` 核對任務原文，勿重發已有持有者的工作。

## 按任務載入

| 要做的事 | 讀取與使用 |
| --- | --- |
| 查進度、確認同步、補傳、lab203／NAS 維運、開機恢復 | [日常操作與唯一 owner](references/operations.md) |
| 準備當期訓練資料、遠端建置實測、完成成果回傳 | [訓練資料生命週期](references/training-data.md) |
| 清理空間、處理共用鎖、獨立還原、故障接手 | [恢復與回收判準](references/recovery-and-retirement.md) |

從 checkout 執行的唯讀起點：

```bash
source scripts/runtime_env.sh
stockagent-data automation-status --human --live
stockagent-data status --human

# penguin：固定角色及 namespace，查真正的持久 workflows
bash scripts/run_lakehouse_control.sh status
```

評估回收候選時另用 `stockagent-data gc --dry-run`。它不刪除資料，但 Vast 的
edge 路徑會取得操作鎖並寫收據，不屬完全唯讀的進度查詢。

沒有安裝 `stockagent-data` 時使用 `bash scripts/run_data_cache.sh` 加相同參數。
這個 wrapper 會把 penguin 的 `status`／`automation-status` 整段觀測放在正式
PID 1 mount namespace，並把 Vast 的 `use`／`gc`／`evict` 路由至 index-only edge，不能繞過它
直接以 full-replica 的 GC 清理 Vast。`--live` 查目前冷索引傳輸，不會證明全歷史已備份。

## 資料流與操作界線

- **來源到備份：** canonical collector／build／strict audit → catalog-backed 原子發布
  到 D → DuckLake 固定 registry／原 manifest bytes → Temporal 封閉增量波次 →
  Syncthing ingress → lab203 固定 relay → rclone immutable NAS archive、獨立還原
  與全檔 SHA → paired ACK。Restic 接原始 manifest/head、code/config/SQL 傳統備份，原歷史保留；
  packed／PG 語義收據另驗，兩套覆蓋不能直接相加。
- **來源到研究：** 在 Vast 取固定 source release，核對 Git／config／ABI／runtime，
  已登錄 rclone SFTP payload 與 Syncthing index 分工；完整 SHA、demand fence、
  fetch／READY 通過後，才用原 builder 建 panel／tensor／split／cache。冷檔送達不自動
  解封，不跟隨 moving latest，不在 penguin 永久保存訓練工作集。
- **成果回傳：** 沿用 completed-return owner；lifecycle 完整、全檔身分、D 原值
  重建、當前傳輸與新鮮 ACK 全部通過後，才回收該次允許的遠端精確來源名稱。
  模型部署／下單服務啟用另走正式 promotion，不因回傳自動切換。
- **回收：** 先清冊／dry run，核對 exact recovery、程序／服務／FD／mmap、pins／
  leases、來源穩定、同步與 quarantine。`cache`／`features` 檔名不代表可重建；
  原值可能在 `*_features.parquet`。不依目錄名稱批次刪除，D 缺盤不退回 C。
  NAS ACK 先持久化，傳輸 GC 另走有界 timer 與每批鎖；背景 HDD 清理不能
  阻塞下一批 replication。只清暫存 ingress，不清 D authority 或 NAS archive。
- **效能：** 取當前 CPU affinity／cgroup quota／NUMA／RAM headroom／I/O／GPU owner，
  測使用者等待的完整流程並保留 parity／驗證。歷史 threads、雙 socket、codec、
  timings 只作候選；新租用節點、boot 或 workload 身分變動後重測。

日常排程由既有服務持續運作，agent 用來查證與修復；不需要常駐 Codex 對話。
penguin 的固定 code-release admission 已有 PostgreSQL／systemd owner；新版本
由 canonical builder 固定後用同一 enrollment 登錄，依
`docs/control_plane_workflow.md` 操作。它只驗已登錄 code，不接管 collector、
GPU、publisher 或下單，NAS 新 logical state 的獨立還原仍沿原備份管線。
保留 Miniforge／Mamba 的角色環境與 runtime lock，Python 使用
`scripts/runtime_env.sh`／`run_fintech_python`，不硬編碼某台機器的 interpreter。
沿用已有授權來源與 `publish: false` 限制，不把同步流程當作權限擴張。

## 驗收與移交

交付節點、資料版本、時間、已驗 bytes 或檔數、pending 原因與下一個 owner。連線、傳輸、備份、語義還原、可回收與業務恢復各憑本身證據。保留完整技能目錄與固定版本契約，技能送達不代表遠端啟用。個別 NAS ACK 失敗由原 owner 補傳，不恢復歷史四批 ACK 視窗。USB 金鑰異機保管已確認，Windows 登出驗收已取消。
