# stockAgent

台灣市場為主的多資產資料、研究、訓練、回測與即時訊號工作區。

本 README 是日常操作入口。正確性契約以 [AGENTS.md](AGENTS.md) 與
[訓練規格](docs/training_spec.md) 為準；完整文件分類見
[文件索引](docs/README.md)。原始資料與訓練產物不進 Git，實際路徑由市場 YAML、
資料集 catalog 與本機 storage root 決定。

每個 `data_*` 的用途、欄位與讀取入口見 [資料集導覽](docs/data_datasets.md)；
所有資料集共用「完整邏輯版本、只保存新增／異動 payload」的
[增量版本架構](docs/dataset_incremental_storage.md)。33 個來源根目錄及外部來源共 60 個處理項
已登錄原 Temporal worker 的持久遷移，逐項發布、完整還原後才回收可刪副本；
處理／等待不代表已完成。可執行 `run_fintech_python scripts/dataset_migration_status.py`
查看原日誌；原件與唯一歷史不因登錄而自動刪除。
查 penguin 目前的容量、持鎖程序、服務異常與遷移進度，依
[WSL 遷移檢查與估時](docs/wsl_service_health_and_storage_2026-12-09.md#2026-12-13-遷移檢查與估時)
取得新收據。2026-10-20 的[寫入容量預算、七日 GC 與精確回收紀錄](docs/storage_capacity_recovery_2026-10-20.md)
保留當時的實測與阻塞原因。

## 目錄

- [第一性架構](#第一性架構)
- [penguin 資料源本與遠端訓練分工](#penguin-資料源本與遠端訓練分工)
- [五分鐘開始](#五分鐘開始)
- [資料冷庫與多機同步](#資料冷庫與多機同步)
- [penguin D 槽單份冷庫](#penguin-d-槽單份冷庫)
- [資料冷庫完整指令](#資料冷庫完整指令)
- [發布新資料](#發布新資料)
- [Syncthing 驗收](#syncthing-驗收)
- [Artifacts 同步與去重](#artifacts-同步與去重)
- [磁碟壓力與可重建快取](#磁碟壓力與可重建快取)
- [Windows 與 WSL 暫存清理](#windows-與-wsl-暫存清理)
- [資料下載與更新](#資料下載與更新)
- [訓練、GPU 與解釋](#訓練gpu-與解釋)
- [即時訊號與服務](#即時訊號與服務)
- [故障排查](#故障排查)
- [文件分類](#文件分類)

## 第一性架構

整個研究與線上系統的模組、組件、策略入口和服務責任，見
[專案架構與修改導航](docs/project_architecture.md)。該頁也提供從現行 registry、
configs、Git refs 與 systemd 產生 AI 可讀清單的唯讀命令。

Agent 的狀態查詢、任務紀錄與長命令操作使用
[Agent 工作流程](docs/agent_workflow.md)。已知任務 ID 時，可查原始收據或使用
支援單一任務查詢的啟動器執行 `stockagent-agent task progress "$task_id"`。
需要全機概況時再用 `stockagent-agent status`。

其他 agent 操作四節點儲存架構可使用
[`stockagent-storage-operations` skill](.agents/skills/stockagent-storage-operations/SKILL.md)。
它整理節點分工、同步／NAS 備份、Vast 按需建置與成果回傳、恢復和安全回收入口。
在此 checkout 的 Codex 輸入 `$stockagent-storage-operations` 加本次需求；
skill 隨專案放在 `.agents/skills`，其他節點取得此目錄後可沿用同一份規範。

[架構現代化分析與開發證據](docs/architecture_modernization_2026-10-03.md) 記錄
實際比較與採用界線；[程式發布與節點環境](docs/packaging_and_runtime_releases.md)
說明角色依賴、固定 code/runtime 身分、GPU admission 和型別契約驗證。
[正式採用方案與服務驗收](docs/architecture_production_completion_2026-10-05.md)
保留前階段決策；最新已部署的 DuckLake、Temporal、Parquet/ZSTD、rclone 與
自動 NAS 驗收，見[四節點 lakehouse 部署／操作／證據](docs/ducklake_temporal_replication_2026-10-05.md)。

### 要解決的限制

1. Git 適合程式與小型設定，不適合數十 GB 資料或模型產物。
2. Syncthing 的主要固定成本之一是路徑與小檔索引；只做 hard link 去重不會減少路徑數。
3. 單一巨型壓縮檔雖然路徑少，但改一個檔案就可能重傳整包，損毀半徑也最大。
4. 訓練需要可直接隨機讀取的目錄；傳輸層則需要少量、可驗證、可增量重用的大物件。
5. penguin 是目前唯一資料權威；來源產生者可不同，但較晚的時鐘不能讓舊資料覆蓋新資料。

因此資料生命週期固定為：

```text
可續傳下載工作區
      │ build + strict audit 成功
      ▼
canonical 可讀資料
      │ publish：逐檔 SHA-256、固定 hash 分桶、重用未變 pack member
      ▼
/srv/stockagent-packed                 長期冷庫、Syncthing 唯一同步資料層
      │ Syncthing watcher 在 release 發布後即時增量複寫
      ▼
接收端預設停在 COLD_ONLY              不自動 fetch/use/materialize
      │ 僅在人工執行 use 時完整驗證並解封
      ▼
/srv/stockagent-packed-materialized    可重建的臨時熱工作集；七日安全 GC
```

核心規則：

- Git 同步程式；Syncthing 不同步 Git working tree，也不直接同步可變訓練資料夾。
- Syncthing 持續監看並同步 packed manifests、heads、packs/blobs；來源資料只有在 build 與
  strict audit 成功、原子發布 release 後才進入同步，不同步下載中的半成品。
- 接收節點預設只保留冷庫，沒有任何 timer、cron 或 service 自動執行 `fetch`、`use` 或
  materialize。解封只能是使用者明確要求的本機動作。
- 冷庫 release 不可變。現役節點使用永久名稱 `penguin`、`vastai1T`；
  `lab203` 僅保留歷史 producer provenance，不再配對或接收新資料。
- 儲存格式仍保留各產生者的 head，以 HLC/LWW 決定候選最新版；來源 freshness receipt 仍必須
  不舊於現有 release，否則 fail closed。
- penguin 唯一實體冷庫位於 D 槽，透過 `/srv/stockagent-packed` 受保護掛載
  參與 Syncthing；C 槽不再保留冷副本。D 不自動解封，也不跟著來源刪除，
  同一 D 槽的其他路徑不是獨立備份；詳見下方單份冷庫指令。
- 小檔依固定路徑 hash 分桶；大型或已壓縮檔使用 content-addressed blob。未變內容直接
  重用，所以增量發布只產生並傳送真正改變的物件。
- `use` 只有在 manifest、inventory、pack/blob 與 materialized 檔案驗證成功後才切換
  symlink。熱工作集是快取，不是第二份權威資料。
- 七日回收使用明確 lease，不依賴不可靠的 `atime`。每五分鐘的 GC monitor 會透過
  `/proc` 偵測 fd、mmap、cwd 等程序引用並自動從當下續租；遇到 pin、缺少 cold object
  或 READY proof 不符時也會拒絕刪除。

不同資料層不可混用：

| 層 | 預設位置 | 是否長期保留 | 是否由 Syncthing 同步 |
|---|---|---:|---:|
| 程式與設定 | repository | 是，Git | 否 |
| 下載／修復工作區 | `data_*` | 依 catalog | 否 |
| immutable packed 冷庫 | `/srv/stockagent-packed` | 是 | 是，Folder ID `stockagent-packed` |
| materialized 熱工作集 | `/srv/stockagent-packed-materialized` | 否 | 否 |
| 舊 artifacts hot transport | `/srv/stockagent-artifacts-hot` | 保留待稽核 | 否，folder 已退役 |

### Canonical 多機拓撲

「架構一致」是指每一層有相同責任與驗收契約，不是要求每台機器盲目接受相同 folder。
目前的標準拓撲為：

| Folder ID | penguin | lab203 | vastai1T | 用途 |
|---|---|---|---|---|
| `stockagent-packed` | active，`/srv/stockagent-packed` | 已退役；歷史資料留在 penguin 冷庫 | active，同一路徑 | canonical 資料與完成 artifacts 的 immutable 冷 release |
| `stockagent-artifacts-hot` | 已退役；磁碟內容保留待稽核 | 已退役 | 不加入 | 不再同步 |

舊 `stockagent`、`stockagent-desync`、`stockagent-artifacts-live` 與
`stockagent-artifacts-hot` Folder ID 已退役；
penguin 與 vastai1T 的舊 store/materialization 已在 packed release 完整驗證後刪除。
不要重新接受或建立這些 Folder ID。程式一律使用 Git，不同步 working tree。
lab203 退役時的 C 冷庫驗證、兩端配對變更與 D 備份未完成事項記錄於
[退役紀錄](docs/lab203_retirement_2026-09-16.md)；不要把「已解除配對」誤當作
「所有歷史資料都已備份」。

Vast 的 `artifacts` 是大量訓練／ablation 輸出，不可直接加入
`stockagent-artifacts-hot`：這會把各節點的完整訓練工作集做聯集，增加數百 GB 流量、
索引與其他節點磁碟需求。Vast 的完成產物應先通過 lifecycle gate，再選擇性發布成 packed
cold release；執行中的 run 保持 node-local。

平台服務管理可以不同，但資料契約不可不同：

| 節點 | Syncthing 管理方式 | GUI | 備註 |
|---|---|---|---|
| penguin | `syncthing@root.service` | `127.0.0.1:8384` | systemd；舊 hot bridge 已停用 |
| lab203 | 不再是 penguin 的 peer | — | 已退役；不從 penguin 重新配對 |
| vastai1T | Vast supervisor 的 `syncthing` | `127.0.0.1:18384` | 無 systemd；使用平台配置的 self-mapped TCP/UDP port |

所有節點必須保留自己的 Syncthing cert/Device ID 與 packed `.local-state/node-id`；只能同步
folder 內容，禁止複製另一台機器的 Syncthing config、cert、database 或 `.local-state`。

## 五分鐘開始

所有 repository Python 指令先使用同一個 runtime resolver：

```bash
cd /path/to/stockAgent
source scripts/runtime_env.sh
run_fintech_python scripts/check_environment.py --require-cuda --strict
```

沒有 GPU 的純資料節點可拿掉 `--require-cuda`；訓練設定要求 CUDA 時不可默默退回 CPU。
若環境位置特殊，使用 `FINTECH_ENV_PATH=/path/to/fintech` 或
`PYTHON_BIN=/path/to/python`，不要把某台機器的 Conda 絕對路徑寫進腳本。

使用跨資產圖分析的 cuGraph 後端時，先確認 NVIDIA 驅動支援所選 CUDA
主版本。驅動 575 應使用 CUDA 12 套件組；
[`requirements-cugraph-cu12.txt`](requirements-cugraph-cu12.txt) 記錄已測試的
cuGraph、cuDF、CuPy、`numba-cuda` 與 CUDA Python 版本。請在**新的**環境中安裝
這組依賴；不要把它疊裝到含 CUDA 13 RAPIDS 的環境，也不要在訓練程序運行時
更換共用環境套件。在已安裝本專案基本依賴的全新環境中，維持 pytest 原有的
嚴格警告設定執行：

```bash
export FINTECH_ENV_PATH=/path/to/fintech-cu12
source scripts/runtime_env.sh
run_fintech_python -m pip install -r requirements-cugraph-cu12.txt
run_fintech_python -m pytest -q test/test_explainability_cross_asset.py
```

查看冷庫與同步狀態；預設不解封：

```bash
stockagent-data status --human
stockagent-data layout --layout-output /var/tmp/stockagent-data-layout.json
```

`layout` 唯讀核對所有 `data_*` 的增量版本入口、保存位置及遷移狀態，
沿正式 release wrapper 使用冷庫掛載；不發布、下載或解封資料。
版本共用未變內容，來源逐期分區與空間回收各有獨立驗收，見
[增量儲存方案](docs/filesystem_incremental_plan_2026-10-25.md)。

只有真的要訓練或查詢時，才人工執行
`stockagent-data use DATASET [--link PATH]`；它不是部署或同步的必要步驟。

在遠端訓練節點開始一般訓練（penguin 不常態生成或保存訓練工作集）：

```bash
source scripts/runtime_env.sh
run_fintech_python train.py --config configs/markets/tw.yaml
```

所有入口均可用 `--help` 查目前程式實際支援的參數：

```bash
stockagent-data --help
./scripts/run_packed_snapshot.sh --help
source scripts/runtime_env.sh
run_fintech_python train.py --help
```

## penguin 資料源本與遠端訓練分工

**現役 Vast.ai 是主要運算機**，已授權的研究可用這台實例的全部可用資源。
**Penguin（Windows／WSL）負責下載、模擬與下單服務**。研究通過驗收後，
只把測試需要的模型、最小輸入與版本證據交給 Penguin 的獨立模擬模式。
實盤權限獨立管理。詳見[運算分工與模擬驗收](docs/agents/runtime.md#node-roles-and-paper-admission)。

2026-10-01 起，penguin 的常態保留目標是**整理過、去重的權威來源與來源憑證**。
訓練需要的特徵、label、panel、fold、tensor、tape 與編譯 cache，在遠端依固定來源版本
用既有工具按需生成，不因冷庫收到新版本就在 penguin 解封或生成。

網站、資料收集、Discord 與模擬交易仍需的最小投影／模型是具名服務依賴，不能連同
訓練 cache 刪除。`*_features.parquet` 可能含唯一原始行情，也不能按檔名整個刪除。
FinLab／FinMind 等 catalog 授權限制不因遠端訓練而解除。

[完整分工與清點結果](docs/penguin_source_only_storage_2026-10-01.md)；
[所有 agent 適用的儲存契約](docs/agents/storage.md#penguin-source-host-and-remote-training-ownership)。
遠端既有 `artifacts/markets`／`artifacts/ablations` 另有
[逐項回傳 D 冷庫及安全回收指令](docs/vast_all_artifacts_cold_return_2026-10-04.md)。
期貨 preparation 的原始資料改放 `data_tw_index_futures/preparation_sources/`，
不再把 raw originals 當成 `artifacts/markets` 的訓練產物。
[目錄分工、誤刪恢復與相容連結](docs/vast_futures_preparation_recovery_2026-10-04.md)。
封存不代表模型完成或可部署；未解決的服務依賴、使用中資料和恢復未通過的項目不回收。
清點不會下載、解封、訓練或刪除資料；檔案大小不含原始附件與 D 槽壓縮副本：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/audit_training_source_inventory.py \
  --output-dir artifacts/data_quality/training_inventory_CURRENT
# 公開資訊／財報／營收／籌碼／總經原始發布，以及 provider 來源庫容量：
run_fintech_python scripts/audit_training_source_inventory.py \
  --public-information \
  --output-dir artifacts/data_quality/public_information_inventory_CURRENT
# 只複查某一資料族群；其他族群不屬於這次報告：
run_fintech_python scripts/audit_training_source_inventory.py \
  --dataset bybit-1m --output-dir artifacts/data_quality/bybit_inventory_CURRENT
```

一般清點輸出 `datasets.csv`、`files.csv`、`source_registry.csv` 與 `summary.json`；
`--public-information` 輸出 `public_tables.csv`、`public_source_registry.csv`、
`public_categories.csv`、`provider_storage.csv` 與 `public_summary.json`。
報告把原始列數、已驗證去重鍵列數和實際可訓練樣本分開；多個研究版本、日表與分鐘表
不相加當獨立來源。舊訓練產物移除仍需恢復／重建、服務引用、pin／lease 與冷庫安全證明，
新分工本身不是刪除許可。

未使用訓練 panel 的無損去重、精確重建檢查及本次清理收據，見
[源本保留紀錄的安全清理章節](docs/penguin_source_only_storage_2026-10-01.md#10-本次後續安全清理)。

最新本機磁碟盤點、已驗證回收量與尚在驗證的候選，見
[2026-10-15 penguin 儲存清理](docs/penguin_storage_cleanup_2026-10-15.md)。

## 資料冷庫與多機同步

penguin 是 authority，D 保存不可變主冷庫；DuckLake 用 SSD PostgreSQL catalog
管版本，Temporal 管增量生命週期。lab203 自動接收封閉批次、rclone 複寫至 NAS，
獨立還原後回 ACK。Vast 按需取固定版本並在遠端建訓練視圖；索引用 Syncthing，
已登錄的 payload 由唯一 rclone SFTP owner 傳送。Restic 接傳統 code/config/SQL
加密備份並保留原歷史，兩套覆蓋分開列出。

```bash
bash scripts/run_lakehouse_control.sh status
bash scripts/run_data_cache.sh automation-status --human --live
```

操作與驗收見[部署 runbook](docs/ducklake_temporal_replication_2026-10-05.md)及
[agent skill](.agents/skills/stockagent-storage-operations/SKILL.md)。

### 新機器一次性部署

先同步程式碼，再建立該機器自己的永久 node ID。以下使用 `NEW_NODE_ID` 佔位；
不得沿用已退役的 `lab203` 身分，也不可複製另一台機器的 `.local-state/node-id`。

```bash
cd /path/to/stockAgent
git pull --ff-only origin twRule

sudo install -d -m 0755 /srv/stockagent-packed
sudo install -d -m 0755 /srv/stockagent-packed-materialized

./scripts/run_packed_snapshot.sh init \
  --sync-root /srv/stockagent-packed \
  --node-id NEW_NODE_ID

sudo ./scripts/install_data_cache_gc_service.sh
```

安裝器會建立 `/usr/local/bin/stockagent-data`。有 systemd 時安裝每五分鐘 timer；沒有
systemd 的 container 會安裝 `/etc/cron.d/stockagent-data-cache-gc` fallback。

Vast container 不建立假的 `syncthing@root.service`，使用平台 supervisor：

```bash
supervisorctl status syncthing
supervisorctl restart syncthing
tail -f /var/log/portal/syncthing.log
```

Vast recycle 會重建 container filesystem；若 `/workspace` 不是 persistent volume，
`/opt/syncthing`、repository、冷庫與本機 node identity 都不會保留。每次新 instance 必須
重新確認 Device ID、重新 pair、執行 `init --node-id vastai1T`，並重新安裝 cache cron；
不可把舊機器 cert 複製到新 instance 冒充同一個 Syncthing device。

Syncthing 接受：

```text
Folder ID:   stockagent-packed
Folder Path: /srv/stockagent-packed
Folder Type: Send & Receive
```

等 Syncthing 通過[驗收條件](#syncthing-驗收)後，只驗證冷庫狀態，不解封：

```bash
stockagent-data status tw-public
./scripts/run_packed_snapshot.sh verify tw-public \
  --sync-root /srv/stockagent-packed
```

正常部署到此完成；不要建立 `data_tw_public` 等 materialized symlink。只有本機工作負載
確實需要展開資料時，才人工執行 `stockagent-data use`。

### 自訂 root 與預設值

預設值：

```text
STOCKAGENT_PACKED_SYNC_ROOT=/srv/stockagent-packed
STOCKAGENT_MATERIALIZED_ROOT=/srv/stockagent-packed-materialized
STOCKAGENT_DATA_CACHE_TTL_DAYS=7
```

可用環境變數覆寫：

```bash
STOCKAGENT_PACKED_SYNC_ROOT=/mnt/cold/stockagent-packed \
STOCKAGENT_MATERIALIZED_ROOT=/mnt/hot/stockagent-materialized \
STOCKAGENT_DATA_CACHE_TTL_DAYS=14 \
stockagent-data use tw-public
```

或把全域參數放在 subcommand 前：

```bash
stockagent-data \
  --sync-root /mnt/cold/stockagent-packed \
  --materialized-root /mnt/hot/stockagent-materialized \
  status --human
```

## penguin D 槽單份冷庫

penguin 的 `/srv/stockagent-packed` 是 `D:\stockagent-cold-primary\packed` 的受保護掛載，
不是 C 槽副本。這是使用者同意的**單一實體磁碟**設計：Syncthing 的 vastai1T
副本不能替代獨立異地備份；D 槽故障可能導致資料遺失。release／manifest 只描述
原子版本，物件按內容雜湊增量去重，不是每版複製一整份資料。
C 舊冷庫已刪除並在 WSL ext4 內釋出約 419.76 GB；這不保證 Windows C:
立即增加同量可用空間。現場 `fstrim` 後 Windows C: 仍未觀察到 VHDX 縮減；
若要縮小 VHDX，需另排可停止 WSL 與其中交易／資料服務的維護窗口，
不可在服務運行時直接關閉 WSL。詳見遷移驗收文件。

```bash
# 掛載與身分：D 未掛載時必須失敗，禁止退回 C 槽寫入
sudo systemctl status stockagent-d-cold-mount.service --no-pager
./scripts/mount_packed_d_cold.sh --check
findmnt /srv/stockagent-packed /srv/stockagent-d-volume

# 檢查 Syncthing 和實際資料集狀態
sudo systemctl status syncthing@root.service --no-pager
stockagent-data status --human
./scripts/run_packed_snapshot.sh status tw-public --sync-root /srv/stockagent-packed

# 舊 C→D 備份和 C rolling-retention 已退役，勿重新安裝或執行 apply
./scripts/run_packed_backup.sh status
systemctl is-enabled stockagent-packed-backup.service stockagent-packed-retention.timer
```

DrvFs 沒有可靠的 inotify。每次通過稽核的原子發布會要求 Syncthing 先掃物件、
再掃 manifest/head；另有 300 秒週期全量掃描兜底。`active` 或掃描請求成功
不等於兩端已收斂；仍須查 `needBytes=0`、各類 need 件數為零、錯誤為零、
vastai1T 100% 與 `remoteState=valid`，再驗證指定 release 的完整物件。
已退役的備份操作僅供歷史稽核，詳見 [D 槽遷移與驗收](docs/d_cold_store_migration_2026-09-25.md)
及 [packed 冷庫 Runbook](docs/packed_dataset_storage.md)。

## 資料冷庫完整指令

### `status`：查冷／熱狀態

語法：

```text
stockagent-data status [DATASET] [--human]
```

```bash
# 全部資料集，機器可讀 JSON
stockagent-data status

# 單一資料集
stockagent-data status tw-public

# 適合人看的表格
stockagent-data status --human
```

狀態含義：

| `STATE` | 含義 | 動作 |
|---|---|---|
| `cold-only` | 冷庫完整，尚未解封或已安全回收 | 需要時執行 `use` |
| `hot-current` | current link 指向最新且 lease 有效 | 可直接使用；`use` 可續租 |
| `hot-outdated` | 熱資料仍完整，但冷庫有更新版本 | 重新 `use DATASET` |
| `hot-expired` | lease 已過期，等待安全 GC | 正在使用就 `use` 續租 |
| `hot-unmanaged` | 有目錄但沒有本工具 lease | 先查來源，不要手動刪除 |
| `invalid-link` / `broken-link` | current link 不合法或目標不存在 | 先查磁碟與 link，再重新 `use` |

`COLD_PAYLOAD_GB` 是壓縮／packed 冷庫物件大小；`HOT_LOGICAL_GB` 是解封後邏輯
大小，兩者不可相加當成必然實際占用量，因 sparse file、hard link 與 filesystem
allocation 可能不同。

### `use`：解封、驗證、切換並續租

語法：

```text
stockagent-data use DATASET
  [--snapshot-id ID]
  [--ttl-days DAYS]
  [--link PATH ...]
  [--verify]
  [--path-only]
```

```bash
# 解封 deterministic latest；預設 lease 七天
stockagent-data use tw-public

# 原子切換既有資料 symlink
stockagent-data use tw-public \
  --link /path/to/stockAgent/data_tw_public

# 精確重現指定 release
stockagent-data use tw-public \
  --snapshot-id tw-public-YYYYMMDDTHHMMSSZ-l0-NODE-HASH

# 自訂 lease
stockagent-data use tw-public --ttl-days 14

# 即使已有 READY proof，仍重新逐檔 SHA-256
stockagent-data use tw-public --verify

# 供 shell command substitution；stdout 只輸出路徑
data_path="$(stockagent-data use tw-public --path-only)"
printf 'dataset=%s\n' "$data_path"
```

工具永遠維護：

```text
/srv/stockagent-packed-materialized/current/<dataset>
```

`--link` 只會原子更新 symlink；若目標是實體目錄，工具會拒絕覆蓋。訓練期間不要編輯
materialized tree；要產生新資料應在 canonical 工作區完成 audit 後重新發布。

### `capacity`：看容量預算，不刪資料

```bash
stockagent-data capacity
stockagent-data capacity --panel-cache artifacts/cache/live_signal_panels/panel_cache_v2
```

目前只登錄 **penguin**：新解封（含 subtree）及原生 Panel 寫入會先預留容量；既有有效快取仍可讀。
預設保留 **25 GiB** 檔案系統空間，managed 解封區上限 **256 GiB**，每個
Panel namespace **64 GiB**；政策在
[`cache_capacity.json`](configs/data_sync/cache_capacity.json)。這是寫入准入，不是自動刪檔，
也不是所有 `artifacts/cache` 都已具備七日回收。公開資料旁的相容 Panel 路徑也受控；
自訂未登錄根目錄不會因此取得任何回收權。
遠端訓練機不會僅因拉取同一份程式碼而套用服務機的容量預算；另行登錄時須依該機工作集配置。

多程序用同一檔案系統上的 kernel lease 協調容量，不把 crash 遺留紀錄當成使用中。
WSL 新寫入也必須通過既有 recovery 工具對實際 VHDX backing volume 的容量核對，
不能只看 ext4 的虛擬可用空間；無法查證時同樣延期。
盤點以實際 blocks、同 inode 只計一次，包含未分類內容；預設最多 20 萬項／5 秒。
`inventory_complete=false` 是尚未完成盤點，**不是 0 bytes**。空間、預算或盤點不足時
延期新寫入，保留來源、冷庫及舊有效快取；不降低安全保留量或先刪舊資料硬擠。
目前控制只涵蓋這些合作寫入端，不是作業系統所有程序的硬配額。

### `gc`：清除所有已到期且安全的熱快取

語法：

```text
stockagent-data gc [--dry-run]
```

```bash
stockagent-data gc --dry-run
stockagent-data gc
```

GC 每次都檢查 managed hot lease。若 `/proc` 顯示程序的 fd、mmap、cwd、root 或
executable 指向資料樹，就把 `last_used_at` 更新為當下，並依原 lease TTL 自動延長；沒有
程序引用時才處理已到期版本。刪除候選仍須 cold release 可完整重建、READY proof 相符且
沒有 pin。冷庫 `/srv/stockagent-packed` 不會被這個命令刪除。

回收前會完整核對冷物件、逐檔重建與熱資料內容；熱目錄多出獨有檔或內容被改過時保留。
慢速冷驗證結束後再查 pin、程序引用及完整熱目錄世代，無法看清 `/proc` 或 pin 損壞時延期。
這些 gate 同樣適用手動 `evict`，不因磁碟快滿而省略。

這個偵測不掃描每個資料檔，也不使用可能被 `noatime/relatime` 關閉或延遲的 access time。
每五分鐘取樣適合長時間訓練、mmap 與持續讀取；短於取樣間隔的單次工具仍應先執行
`stockagent-data use DATASET`，該命令會立即續租。

### `evict`：立即要求回收一個熱快取

語法：

```text
stockagent-data evict DATASET [--snapshot-id ID] [--dry-run]
```

```bash
# 一律先預覽
stockagent-data evict tw-public --dry-run

# 回收該資料集的安全、未 pin 熱版本
stockagent-data evict tw-public

# 只選指定 release
stockagent-data evict tw-public \
  --snapshot-id tw-public-YYYYMMDDTHHMMSSZ-l0-NODE-HASH
```

`evict` 會忽略 lease 尚未到期這一項，但不繞過 cold completeness、READY、pin 與
process-reference 安全檢查。

### `prune-partial`：安全回收中斷解壓的暫存副本

只處理精確指定的 `.<release-id>.partial.<32 位小寫 hex>` 目錄，不接受完整熱版本或
任意目錄；**預設只稽核，必須加 `--apply` 才刪除**。把下列佔位符換成實際 ID 與 basename：

```bash
stockagent-data prune-partial DATASET \
  --snapshot-id RELEASE_ID --partial-name EXACT_PARTIAL_BASENAME

# 看過本次 audit 收據後，以相同目標正式執行；工具仍會重新完整校驗
stockagent-data prune-partial DATASET \
  --snapshot-id RELEASE_ID --partial-name EXACT_PARTIAL_BASENAME --apply
```

冷 release 的所有物件都必須通過 SHA-256／ZIP 校驗；每個刪除候選還必須從冷庫獨立解碼，
與 inventory 的大小、SHA-256 及本機檔案完全一致。工具持有既有 fetch／cache lock，
拒絕 pin、程序引用與重新導向；只回收超過七天的相同副本。未知、變動、較新或不符的
檔案留在原地，不刪來源、冷物件或未知證據目錄。完整 audit／apply 收據預設位於
`artifacts/operations/partial-cache-cleanup/`；可用 `--receipt-dir PATH` 指定。
這不是新的自動清理排程，既有七日 lease GC 不變。

### `publish-status`：發布前檢查

語法：

```text
stockagent-data publish-status [DATASET]
```

```bash
stockagent-data publish-status
stockagent-data publish-status tw-public
```

輸出會列出 catalog source、是否允許發布、active downloader blocker 與 freshness
狀態。它不修改 head。

### `publish`：發布 audited canonical 資料

語法：

```text
stockagent-data publish [DATASET] [--all-ready]
```

```bash
# 發布單一資料集
stockagent-data publish tw-public

# 發布 catalog 中所有 present、publishable、inactive 的資料集
stockagent-data publish --all-ready
```

`DATASET` 與 `--all-ready` 必須二選一。發布者會讀取 `init` 時保存的永久 node ID；
若尚未初始化會拒絕發布，不要用環境變數臨時冒用別台機器名稱。

可發布資料集與排除子樹以
[`configs/data_sync/packed_datasets.json`](configs/data_sync/packed_datasets.json)
為準。`publish` 不會繞過 active writer、來源穩定性、排除規則或 freshness receipt。

### packed 冷庫底層命令

日常優先使用 `stockagent-data`；需要稽核、精確 pin 或 subtree fetch 時才使用底層入口：

```text
./scripts/run_packed_snapshot.sh init
./scripts/run_packed_snapshot.sh publish DATASET SOURCE
./scripts/run_packed_snapshot.sh resolve DATASET
./scripts/run_packed_snapshot.sh status DATASET
./scripts/run_packed_snapshot.sh verify DATASET
./scripts/run_packed_snapshot.sh fetch DATASET
./scripts/run_packed_snapshot.sh fetch-subtree DATASET SUBTREE
./scripts/run_packed_snapshot.sh objects
```

常用完整範例：

```bash
# 初始化節點
./scripts/run_packed_snapshot.sh init \
  --sync-root /srv/stockagent-packed \
  --node-id penguin

# 解析 deterministic latest，並寫入精確 pin
./scripts/run_packed_snapshot.sh resolve tw-public \
  --sync-root /srv/stockagent-packed \
  --pin /srv/stockagent-packed-materialized/tw-public.pin.json

# 顯示 winner 與大小；--snapshot-id 可指定歷史版本
./scripts/run_packed_snapshot.sh status tw-public \
  --sync-root /srv/stockagent-packed

# 驗 manifest、inventory 與全部 cold objects
./scripts/run_packed_snapshot.sh verify tw-public \
  --sync-root /srv/stockagent-packed

# 原子解封整份 release
./scripts/run_packed_snapshot.sh fetch tw-public \
  --sync-root /srv/stockagent-packed \
  --materialized-root /srv/stockagent-packed-materialized \
  --pin /srv/stockagent-packed-materialized/tw-public.pin.json

# 只解封 release 中一個相對子樹
./scripts/run_packed_snapshot.sh fetch-subtree tw-public stocks \
  --sync-root /srv/stockagent-packed \
  --materialized-root /srv/stockagent-packed-materialized

# 統計 stored、referenced、unreferenced objects；永不刪除
./scripts/run_packed_snapshot.sh objects \
  --sync-root /srv/stockagent-packed
```

底層 `publish` 可調 `--pack-buckets`、`--loose-threshold-mib`、
`--compression-level`、`--exclude-subtree`、`--maximum-file-bytes`、`--metadata`
與 `--max-clock-skew-seconds`。正式資料仍應經 catalog 入口，避免漏掉資料集專屬 audit：

```bash
./scripts/run_packed_snapshot.sh publish DATASET SOURCE \
  --sync-root /srv/stockagent-packed \
  --node-id penguin \
  --metadata audit=strict
```

每個 subcommand 的權威參數表：

```bash
./scripts/run_packed_snapshot.sh init --help
./scripts/run_packed_snapshot.sh publish --help
./scripts/run_packed_snapshot.sh resolve --help
./scripts/run_packed_snapshot.sh status --help
./scripts/run_packed_snapshot.sh verify --help
./scripts/run_packed_snapshot.sh fetch --help
./scripts/run_packed_snapshot.sh fetch-subtree --help
./scripts/run_packed_snapshot.sh objects --help
```

## 發布新資料

### 手動發布

```bash
stockagent-data publish-status tw-public
stockagent-data publish tw-public
./scripts/run_packed_snapshot.sh verify tw-public \
  --sync-root /srv/stockagent-packed
```

### 下載成功後才發布

把完整 downloader、build、audit 放在 `--` 後；前段任何命令失敗或被中斷，都不會推進
head：

```bash
STOCKAGENT_SYNC_NODE_ID=penguin \
./scripts/run_downloader_with_release.sh \
  tw-public /srv/stockagent-packed -- \
  ./downloader/run_daily_all_markets.sh
```

penguin 的官方 TW 驗收 service 使用同一原則：主工作成功後才由 `ExecStartPost` 發布
`tw-public`。若 receipt 的 `end_date` 比冷庫現有版本舊，即使本機 HLC 較新仍拒絕發布。

不要手動刪 cold objects。舊 C rolling retention 已退役；目前沒有核准的 D
冷庫自動 GC。需要 D 孤兒／歷史保留政策時，須先做引用圖、完整性與 peer
稽核，不能直接套用舊的 C→D 刪除計畫。熱快取 GC 是另一套生命週期。

## Syncthing 驗收

設定存在或 service 顯示 `active` 都不代表同步成功。每個 peer 必須同時滿足：

```text
folder state       = idle / Up to Date
needBytes          = 0
needTotalItems     = 0
errors             = 0
pullErrors         = 0
remoteState        = valid
```

這些值不能只在 penguin 查：peer 自己的 folder `errors`、`pullErrors`、
`watchError`、system errors 也必須為零。vastai1T 是 index-only edge，
100% 指 metadata 已收斂，不代表它有本機 pack/blob payload；需要使用資料時
仍須按指定 release hydrate/verify。2026-09-25 遷移時曾因其 supervisor 使用者
無法對 root-owned metadata `chmod` 產生 482 筆 pull errors，已將該 folder
設為 `ignorePerms=true`；詳見 [D 槽遷移稽核](docs/d_cold_store_migration_2026-09-25.md)。

連線層另看實際 transport，而不是只看設定：

- 優先 `quic-client` / `quic-server`；QUIC 與 TCP 都由 Syncthing TLS 驗證與加密。
- 多通道必須看實際 connection count；只設 `numConnections` 不代表每條都已建立。
- 若落到 relay，資料仍加密，但通常吞吐較低。檢查 UDP 22000、防火牆、路由器 port
  forward；WSL NAT 的 Windows `portproxy` 只處理 TCP，UDP 要用 mirrored networking、
  Windows 原生 Syncthing，或正確的 UDP forwarding。
- 公網 IP 會變時保留 `addresses=["dynamic"]`；不要把短期 IP 當永久機器名稱。

Syncthing 顯示完成後仍做內容層驗證：

```bash
./scripts/run_packed_snapshot.sh verify tw-public \
  --sync-root /srv/stockagent-packed
stockagent-data status tw-public
```

舊 desync store 與 materialized snapshots 已退役並刪除。若要重建資料，只能從
`/srv/stockagent-packed` 的 manifest/object 驗證後 materialize；不要重新建立
`/srv/stockagent-sync` 或 `/srv/stockagent-snapshots`。舊流程文件只保留歷史稽核用途。

## Artifacts 同步與去重

資料集與 artifacts 的生命週期不同：資料集是 canonical release；訓練中 artifacts 可能
持續寫入。可變／大型 artifacts 走 hot transport，已完成 run 的穩定小檔才封成 packed
cold release。

Vast 要發布完整可部署 run 時，先在 `configs/data_sync/cold_artifacts.json` 登錄唯一
dataset，並以 `maximum_file_bytes: null` 明確要求包含所有檔案；仍須通過 lifecycle、
穩定時間、inventory 與 packed-object 驗證。

`artifacts/ablations` 另有自動生命週期維護。它只發現具有完整 lifecycle envelope 的
完成 run，使用穩定 path-hash dataset ID 逐一發布完整內容。七日租期到期後，仍須再次
驗證 exact packed release、確認來源未在驗證期間改變、沒有程序引用，並確認指定 peer 的
`stockagent-packed` 完整收斂，才會刪除本機熱副本。安裝方式：
`sudo ./scripts/install_cold_artifact_maintenance.sh`。預設每五分鐘執行、一次最多發布一個
run；發布與刪除至少跨兩次執行，所有 gate 都 fail closed。

### cold artifact 完整命令

```text
scripts/manage_cold_artifacts.py [全域路徑參數] status [DATASET]
scripts/manage_cold_artifacts.py [全域路徑參數] publish DATASET [--node-id NODE]
scripts/manage_cold_artifacts.py [全域路徑參數] activate DATASET
  [--conflict-policy fail|local-wins|packed-wins]
scripts/manage_cold_artifacts.py [全域路徑參數] retire DATASET
  [--apply --plan-fingerprint SHA256]
scripts/manage_cold_artifacts.py [全域路徑參數] use DATASET [--path-only] [--verify]
scripts/manage_cold_artifacts.py [全域路徑參數] rebuild-ignore
```

```bash
source scripts/runtime_env.sh

run_fintech_python scripts/manage_cold_artifacts.py status
run_fintech_python scripts/manage_cold_artifacts.py publish \
  ARTIFACT_DATASET --node-id penguin
run_fintech_python scripts/manage_cold_artifacts.py activate \
  ARTIFACT_DATASET --conflict-policy fail
run_fintech_python scripts/manage_cold_artifacts.py rebuild-ignore
```

penguin 的 `artifacts` 與 hot transport 已以 hard link 共用大部分實體檔案；刪掉其中
一個路徑不會回收那份內容。舊 bridge 已停用；完整 run 若要轉成冷儲存，
必須使用下列兩階段流程；只接受 `maximum_file_bytes: null` 的完整 release，會驗證 D
主冷庫、本機 Syncthing 健康、`artifact_retirement.json` 指定的 peer、
兩個熱路徑、pin、程序引用和七日租期。penguin 的 hot 退役不要求已退役的 lab203；
已退役的 C 冷物件保留規則不可再執行。唯讀計畫
提供穩定 fingerprint；未通過任何 gate 就不能套用。

`artifacts/cache` 不是完成產物；panel、tape 與 dashboard cache 在各節點本地
重建，不進 hot Syncthing。舊 hot transport 中的 `cache/` 必須先確認每個檔案
都與工作樹同 inode 才能移除其第二個名稱；這不會直接回收 block。真正的本機
快取重複內容，可在精確的 cache root 用 SHA-256 去重，保留全部 generation 路徑：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/prune_hot_cache_mirror.py
# 確認沒有獨有檔、symlink 或 process reference 後，使用報告中的 fingerprint：
sudo bash scripts/run_hot_cache_mirror_prune.sh PLAN_FINGERPRINT

run_fintech_python scripts/deduplicate_artifacts.py \
  --root artifacts/cache/EXACT_DATASET/stocks/panel_cache_v2 \
  --min-age-hours 24
# 核對報告後才加 --apply；不可對整個 artifacts/cache 盲目執行。
```

### 服務分鐘快取：保留路徑、共用相同內容

canonical writer 現在直接重用既有資料，不需另外執行去重才生效：

- 分鐘資料按 session 的完整來源／有序股票軸／價格與政策建立輸入 key；日更只
  重算新增或實際改變的 session。原始 partition 仍逐檔驗 SHA，不以快取取代來源驗收。
- 相同的不可變 session 直接共用既有檔案，不先寫另一份 NPZ。舊 manifest 沒有
  session key 時，首次仍需計算，但可在記憶體序列化後按完整 SHA 重用原檔。
- Panel 不同 backend 的相同陣列直接共用；大型追加歷史進一步以 8 MiB 不變 byte
  chunks 重用，新增一天不再重寫完整陣列，Linux reader 保持連續 NumPy mmap。
  小陣列及滑動 live tail 仍用 NPY；不刪 backend、不裁短輸入或降精度。完整真實
  panel append 新寫量 1,257.33 → 15.86 MB，含全量讀回平均 10.389 → 8.324 秒；
  冷建置略慢。Discord／postclose 已啟用，舊檔不強制重建，詳見
  [分塊產生端驗收及部署邊界](docs/penguin_service_storage_layout_2026-10-15.md#1016-續修panel-追加只寫變動塊共用歷史而不另組整份副本)。
- Completed forward 不同輸入仍各自計算、驗收及保留 receipt；若完整輸出 bytes
  相同，寫入端直接共用既有唯讀 payload，不再落地另一份大型 tensor 檔。
- 盤後訊號在 CPU 複製／序列化**之前**選出實際消費的權重、分數與風險診斷，
  以 `completed_tw_signal_values_v1` 納入 input key。完整模型／訓練／解釋 ABI 不變；
  `output_projection.source_aux_fields` 保留原欄位名稱，`retained_aux_fields` 明列真正
  保存的值，不把欄位名稱當作完整診斷 payload。五個現行模式實測合計
  1.285 GB → 1.664 MB；舊 payload／receipt 保留，這不是已回收的硬碟空間。
- Completed-session 模型內進一步按需產生診斷：保留原數值路徑，只略過未消費的
  candle／basis 額外拼接、遮罩副本與反事實診斷。原訓練、開盤及完整解釋仍預設
  保存完整輸出。年度模式有界模型峰值顯存 1.856 → 0.188 GB；五模式完整模型／
  非省略值／訊號 byte oracle、652 項回歸及正式冷 owner 已驗收。這不是所有模式
  或完整流程均加速，詳見[產生端驗收與限制](docs/penguin_service_storage_layout_2026-10-15.md#1016-0200模型診斷按需生成不再先算再丟)。
- 在分鐘 `manifest.json` 查看 `storage_contract`／`storage_build`，Panel
  `panel_cache_v2/meta.json` 也有 `storage_build`，可分辨真正新寫與避免寫入的 bytes。
  Forward 的回傳收據也有 `storage_build`；舊有效快取不會為補欄位被強制重建。

### 共用 Panel：先重用，不先產生再丟棄

完整、即時尾段和稽核入口共用欄位解析；`include/exclude`、wildcard、原值欄位及
開盤 gap 都先按原契約驗證，再讀取必要欄位。交易規則獨立保留，來源與模型維度
不縮減。市場／個股陣列直接切成共用視圖，不另複製整份 stock subset。

原快取鍵及有效舊檔繼續使用；稽核也能讀取明確的 `--panel-cache-root` 或設定中的
`data.panel_cache_root`，缺少時才用原設定寫入同一位置，不另造「投影版」快取。
來源變更仍失效，舊 projected key 只作相容讀取。新 generation 保留每個檔案的
資料 fsync，將未發布目錄的同步集中於提交前；失敗不發布，舊版本可讀。
這是原產生端的行為，**不需要新增 timer 或清理 daemon**，也不會自動刪冷庫。

```bash
source scripts/runtime_env.sh
# 查參數，不會下載、建置或重啟服務：
run_fintech_python scripts/audit_tw_public_data_layer.py --help
run_fintech_python scripts/benchmark_panel_producer_projection.py --help
# 原預設 source/cache 位置；自訂 root 則讀該 root 的 panel_cache_v2/meta.json：
jq '.storage_build' data_tw_public/stocks/panel_cache_v2/meta.json
```

固定輸入完整 ABBA、重跑指令、原生採用與未完成邊界見
[共用產生端驗收](docs/penguin_service_storage_layout_2026-10-15.md#shared-panel-producer-20261016)。
單一有界測速不代表全歷史速度或已回收硬碟 GB。

### Factorized 準備：失敗重試不再寫第二份

原 `update_tw_day_trade_factorized_live.py` 的盤前／盤後 hook 會自動使用此機制，
不需新增排程或手動搬檔。完整上一代及同一來源／設定／程式世代的失敗 attempt，
只有完成輸入 bits 與全檔 SHA 驗證的唯讀區塊才可重用；有變的區塊照常重新產生。
每個 attempt 只有一份原子更新的 `storage_progress.json`，不是每個區塊一個小檔。

```bash
# 查看最新完整準備的實際新寫／避免寫入／中斷續用 bytes：
jq '.storage_build' \
  artifacts/data_preparation/tw_factorized_scale_cash_live_v1/current/projection_receipt.json
# 原準備器與排程入口的參數；--help 不會啟動準備或模型：
source scripts/runtime_env.sh
run_fintech_python scripts/prepare_tw_day_trade_factorized_live.py --help
run_fintech_python scripts/update_tw_day_trade_factorized_live.py --help
```

失敗進度不代表資料已部署或已進冷庫，不能據此刪除舊世代／暫存。盤中不強制
重建現役 projection；下一次原生準備才會產生新收據。範圍、實測與待辦見
[factorized 產生端與重試驗收](docs/penguin_service_storage_layout_2026-10-15.md#1016-續修factorized-失敗重試重用已完成區塊)。

### 歷史服務快取壓實：另行盤點再套用

既有歷史副本另有 ABI-aware 壓實入口，不套用上方 generic dedup。它核對
manifest／READY、完整 SHA、程序引用和外部 hardlink，在原 writer locks 下共用
相同內容；所有 logical paths、唯一內容及 manifest 原 bytes 都保留。忙碌／未知／
損壞者保留，不是七日回收或冷庫 GC。新 payload 唯讀，writer 只 atomic replace；
不建立第二個 CAS、永久索引或同步服務。

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/deduplicate_artifacts.py \
  --service-cache-policy configs/data_sync/service_cache_compaction.json \
  --report-dir artifacts/operations/service-cache-compaction
# 查看輸出的 result／plan；確認 scope 後使用該次 fingerprint：
run_fintech_python scripts/deduplicate_artifacts.py \
  --service-cache-policy configs/data_sync/service_cache_compaction.json \
  --report-dir artifacts/operations/service-cache-compaction \
  --apply --expected-plan-fingerprint PLAN_FINGERPRINT
```

Completed-forward 的已提交 v3 payload 也有獨立入口，保留每個 key／receipt。
它只接受 canonical `artifacts/cache/completed_live_inference`，不處理未知／缺收據
項目；不能拿其他 key 的 input identity 略過模型計算：

```bash
run_fintech_python scripts/deduplicate_artifacts.py \
  --completed-forward-cache-policy configs/data_sync/completed_forward_compaction.json \
  --report-dir artifacts/operations/service-cache-compaction
# 套用同樣另加 --apply --expected-plan-fingerprint 該次計畫的指紋。
```

預設為完整 SHA 稽核。日常只找副本時可加 `--sharing-candidates-only`：仍完整驗證
實際重複候選，但唯一 payload 不重讀；沒有副本時為 0 payload I/O。這不是全量
完整性稽核，也不改變原生讀取端驗證。

Forward 成功讀取／提交後會沿原 key lock 取樣使用時間；每 key 每分鐘最多寫一次
小型 `.usage.json`，不改 immutable payload／receipt。失敗取樣不觸發 GPU 重算，
紀錄次數也不是總 hit 次數。原日常維護結果新增 `working_set`：按 inode 計算實體
配置量、列出未知／忙碌／被引用者及需先證明可恢復的最舊群組。不遞迴掃來源、不為
此清冊重讀整份 payload；`--forward-capacity-bytes BYTES` 可做容量壓力規劃，但只是
soft target，**不會依年齡或超額直接刪檔**。全量 consumer pins 與 cold recovery 是
後續退休的獨立門檻；沒有 usage 的舊 key 保留，不偽造歷史使用時間。
同一日常入口會沿 canonical 市場／模型選擇與最新訊號，自動保護當前 TW day-trade
forward keys；控制檔缺失、格式不明或前後變動就保留整份清冊。這是有界現役引用，
不是全 fleet ownership，也不授權容量超額自動淘汰；不新增常駐掃描器或呼叫模型。

每日自動化沿用 `stockagent-artifact-dedup.timer`；只有另外登錄 root-owned 本機設定
`/etc/stockagent/service-cache-compaction.json` 才啟用，不因 repo 收到新設定自行啟用。
首次啟用時，先完成上述套用與一次不帶 `--apply` 的獨立回讀，再登錄設定；已有設定
時先比較，不直接覆蓋不同的 scope：

```bash
if sudo test -e /etc/stockagent/service-cache-compaction.json || sudo test -L /etc/stockagent/service-cache-compaction.json; then
  sudo cmp configs/data_sync/service_cache_compaction.json /etc/stockagent/service-cache-compaction.json
else
  sudo install -o root -g root -m 0600 configs/data_sync/service_cache_compaction.json /etc/stockagent/service-cache-compaction.json
fi
```

Forward 另明確登錄 `/etc/stockagent/completed-forward-compaction.json`，範本為
`configs/data_sync/completed_forward_compaction.json`；同樣先比較既有設定，不覆蓋
不同 scope，以 root:root／0600 安裝。兩者沿用同一 wrapper／flock，日常自動化
採 candidate-only；不新增 timer，也不放寬 generic artifact 去重範圍。

查排程用 `systemctl status stockagent-artifact-dedup.timer`；查結果與進度用
`jq . /var/lib/stockagent-artifact-dedup/receipts/physical-minute/*/latest.json` 及同層
`progress.json`；forward 收據位於同一 receipts 根下的 `completed-forward/`。
完整原理、限制與實測見
[服務儲存瘦身](docs/penguin_service_storage_layout_2026-10-15.md)。

完整 artifact run 的冷藏與七日退役則使用：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/manage_cold_artifacts.py retire ARTIFACT_DATASET
# 首次計畫顯示 seven-day-use-lease-not-enrolled 時，複製 plan_fingerprint：
run_fintech_python scripts/manage_cold_artifacts.py retire ARTIFACT_DATASET \
  --apply --plan-fingerprint PLAN_FINGERPRINT
# 這次只登錄七日租期，不刪檔；七日後重新產生計畫並取得新 fingerprint。
```

使用者明確要求不等七天時，可對**這一次手動操作**加 `--manual-immediate`。
計畫和套用都必須帶相同選項；它只略過使用租期年齡，不略過完整冷庫／來源／舊
mirror 驗證、服務／程序引用、pin、Syncthing 與 quarantine 守門，不倒填使用時間。
自動排程仍使用七日規則。
共用 hard link 的 inode/ctime 可能因其它已驗證副本被移除而改變；這不會重寫冷
manifest。工具仍核對完整原始 SHA-256、mtime／權限與當前讀取前後的穩定 signature。

```bash
run_fintech_python scripts/manage_cold_artifacts.py retire ARTIFACT_DATASET --manual-immediate
run_fintech_python scripts/manage_cold_artifacts.py retire ARTIFACT_DATASET \
  --manual-immediate --apply --plan-fingerprint MANUAL_PLAN_FINGERPRINT
```

不符合完整訓練生命週期的舊 `artifacts/markets` 資料，不能偽裝成可部署
checkpoint。唯一例外是登錄於 `configs/data_sync/legacy_artifact_archives.json`
的「僅保全位元組」封存：大型 CSV 逐檔壓縮、其餘逐檔保留，原始與編碼後
SHA-256 均記錄。它同步的是 D 主冷庫的不可變 release；不再有 C→D 獨立
備份服務。工作暫存位置以 catalog 的 `stage_root` 為準；原有 D 槽
`stockagent-legacy-archive-stage` 可透過 `/srv/stockagent-d-volume/stockagent-legacy-archive-stage` 的
受保護 8 KiB DrvFs 掛載存取；不再直接使用 `/mnt/d` 的大請求掛載。
在熱資料退役前不可清除，因為退役還要逐檔比對原始與壓縮內容。
查詢與恢復指令如下；`restore` 只寫新的目標路徑，不覆蓋服務目錄：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/manage_legacy_artifact_archives.py plan legacy-artifact-markets-crypto
run_fintech_python scripts/manage_legacy_artifact_archives.py prepare legacy-artifact-markets-crypto
run_fintech_python scripts/manage_legacy_artifact_archives.py publish legacy-artifact-markets-crypto
run_fintech_python scripts/manage_legacy_artifact_archives.py verify legacy-artifact-markets-crypto
run_fintech_python scripts/manage_legacy_artifact_archives.py enroll legacy-artifact-markets-us
run_fintech_python scripts/manage_legacy_artifact_archives.py restore legacy-artifact-markets-crypto \
  --destination /srv/stockagent-legacy-restore/crypto
run_fintech_python scripts/manage_legacy_artifact_archives.py retire-plan legacy-artifact-markets-crypto
# 僅在完整檢查後，使用 retire-plan 回傳的 plan_fingerprint：
run_fintech_python scripts/manage_legacy_artifact_archives.py retire-apply legacy-artifact-markets-crypto \
  --plan-fingerprint PLAN_FINGERPRINT
# 執行時間短於定期程序掃描的人工工作，先明確延長七日使用租期：
run_fintech_python scripts/manage_legacy_artifact_archives.py renew legacy-artifact-markets-crypto
```

`enroll` 可在大型封存發布前先開始七日使用觀察，只記錄當下時間，
不代表冷庫已驗證、不刪檔，重複執行也不重設租期。若已完成冷庫驗證，
第一次 `retire-apply` 同樣只開始七日租期，不刪資料。到期後仍須重新取得計畫
並確認無服務／程序引用、D 主冷庫完整、Syncthing 及現役 peer 收斂，才會一起
退役 repository 與舊 hot bridge 的兩個名稱。`legacy-artifact-markets-us` 的
Discord 市場目前已停用，但仍不得跳過完整封存及空間預算；預設七日退役門檻
只可由使用者明確授權的單次 `--manual-immediate` 操作略過。
舊封存始終標示
`deployable=false`，恢復的檔案也不能直接當已驗證訓練結果部署。penguin 的
`stockagent-enrolled-artifact-retirement.timer` 僅對
`artifact_retirement.json` 內已登錄的 legacy dataset 定期重查；不會自行開始
租期，任何檢查未通過都不會刪除。

legacy 同樣支援一次性立即回收；恢復仍用前述 `restore`，不會把未驗收成果升格為模型：

```bash
run_fintech_python scripts/manage_legacy_artifact_archives.py retire-plan LEGACY_DATASET --manual-immediate
run_fintech_python scripts/manage_legacy_artifact_archives.py retire-apply LEGACY_DATASET \
  --manual-immediate --plan-fingerprint MANUAL_PLAN_FINGERPRINT
# 批次僅可選已 enrolled 且在既有退役 allowlist 的項目；每項先完整 dry run，再重新驗證套用。
run_fintech_python scripts/retire_enrolled_artifacts.py --manual-immediate --apply \
  --dataset LEGACY_DATASET --receipt-dir artifacts/operations/EXACT_MANUAL_CLEANUP
```

舊成果最近只有報表重寫、但需要本次立即冷保存時，僅允許 catalog 中明確登錄
`manual_capture_min_stable_hours` 的根目錄使用 `--manual-capture`（至少 12 小時
未修改）。這不會改變任何七日自動政策：全樹簽章與路徑、無服務／程序引用、
原始及壓縮後雜湊、獨立解碼和 D 冷庫驗證仍要通過；過程有任何變動即停止。
回收須同時指定兩個手動旗標，計畫指紋會綁定它們。只有 `--manual-immediate`
不能略過原本的來源穩定門檻；timer 永遠不帶 `--manual-capture`。

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/manage_legacy_artifact_archives.py plan legacy-markets-forex --manual-capture
run_fintech_python scripts/manage_legacy_artifact_archives.py publish legacy-markets-forex --manual-capture
run_fintech_python scripts/manage_legacy_artifact_archives.py verify legacy-markets-forex --manual-capture
run_fintech_python scripts/manage_legacy_artifact_archives.py retire-plan legacy-markets-forex \
  --manual-capture --manual-immediate
# 先閱讀 plan，只有 apply_ready=true 才套用該次輸出的完整指紋。
run_fintech_python scripts/manage_legacy_artifact_archives.py retire-apply legacy-markets-forex \
  --manual-capture --manual-immediate --plan-fingerprint MANUAL_PLAN_FINGERPRINT
# 已回收後校驗／恢復：不會重建熱資料，除非明確執行 restore。
run_fintech_python scripts/manage_legacy_artifact_archives.py verify legacy-markets-forex --cold-only
run_fintech_python scripts/manage_legacy_artifact_archives.py restore legacy-markets-forex \
  --destination /srv/stockagent-legacy-restore/forex
```

2026-10-03 的四個手動目錄改用 `/var/lib/stockagent-legacy-archive-stage` 作
**C 槽限量壓縮工作暫存**，不是第二份冷庫：準備前仍驗 D 掛載，預留原始資料
大小加 32 GiB；封存時只有大包寫入 D。熱資料已透過完整退役回收後，再清理
這個 dataset 的暫存，避免常態 C 存一份編碼副本：

```bash
run_fintech_python scripts/manage_legacy_artifact_archives.py prune-stage-plan legacy-markets-forex
run_fintech_python scripts/manage_legacy_artifact_archives.py prune-stage-apply legacy-markets-forex \
  --plan-fingerprint STAGE_PLAN_FINGERPRINT
run_fintech_python scripts/manage_legacy_artifact_archives.py verify legacy-markets-forex --cold-only
```

暫存回收會獨立驗證 D 中所有原始解碼結果、控制收據和簽章；有未知檔案、pin、
程序引用、D 缺失或 dry-run 變動即停止。不能用來刪 D 工作暫存、冷物件或來源。
暫存已回收時 `verify --cold-only` 會用私有、有空間上限的短期驗證目錄從冷庫
重建、核對後回收，不會展開到 `artifacts`；失敗會保留現場並指出路徑。

2026-10-01 的 US 封存補發布安排在 14:05 非交易時段；這是一次性工作，
不代表已完成冷庫發布或已回收來源。查看進度與正式冷庫驗證：

```bash
systemctl status stockagent-legacy-us-cold-publication-20261001.timer
journalctl -u stockagent-legacy-us-cold-publication-20261001.service -n 30 --no-pager
source scripts/runtime_env.sh
run_fintech_python scripts/manage_legacy_artifact_archives.py verify legacy-artifact-markets-us
```

實際退役時使用包裝指令；舊 hot bridge 若已停用，指令不會啟動它：

```bash
run_fintech_python scripts/manage_cold_artifacts.py retire ARTIFACT_DATASET
sudo bash scripts/run_cold_artifact_retirement.sh ARTIFACT_DATASET PLAN_FINGERPRINT
```

指令會把這一個 run 的工作路徑及傳輸路徑一起轉為 cold-only，不刪 packed
release 或 D 主冷庫。若驗證失敗或中斷，會保留 quarantine 並拒絕下一次退役，不可手動
清空。解除 lab203 配對不會刪除其本機資料；penguin 不再依賴該機的 hot 副本。
當前仍有服務使用的策略要保留 pin，不能只看七日到期。

penguin 上已登錄、且列在 `configs/data_sync/artifact_retirement.json` 的
`scheduled_datasets` 的完整 run，可由每小時排程到期後再次執行相同的 D 主庫雜湊、
來源/舊 hot mirror、程序引用、pin、Syncthing 與計畫指紋檢查。排程不會自動登錄新 run，
也不會把未通過的訓練輸出誤認為冷庫完成資料：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/retire_enrolled_artifacts.py  # 唯讀計畫
sudo bash scripts/install_enrolled_artifact_retirement.sh
systemctl list-timers stockagent-enrolled-artifact-retirement.timer
```

先清點本機所有 market 成果（只寫報告，不代表准許刪除）：

```bash
run_fintech_python scripts/audit_market_artifact_cleanup.py \
  --output-dir artifacts/operations/market_artifact_inventory_CURRENT
```

清冊包含檔數、邏輯容量、去除相同 inode 的配置容量、服務／程序引用、修改時間與
既有冷庫登錄。無引用不等於可刪：仍需逐項 allowlist、完整封存及解碼驗證、pin 與七日 lease。
有唯一來源證據或持續寫入的期貨準備目錄不能整包退役。相關處理紀錄見
[penguin 源本與 market 成果清理](docs/penguin_source_only_storage_2026-10-01.md)。

退役後按需還原並取得七日熱快取租期；既有每五分鐘的 `stockagent-data-cache-gc.timer`
會在確定無引用、無 pin、冷庫完整後移除熱快取與受管理 symlink：

```bash
run_fintech_python scripts/manage_cold_artifacts.py use ARTIFACT_DATASET --path-only
./scripts/run_data_cache.sh gc --dry-run
```

期貨規則準備版本的 `sources/` 是不可變來源證據，而不是另一份市場資料庫。
新版本以 SHA-256 共用同一準備目錄下 `.rule-source-objects/` 的唯讀物件，
各版本仍保留原本的來源路徑與 manifest；不會 hard-link 可寫的官方下載來源。
這是 node-local 去重，不是冷庫發布或訓練完成證明。不得修改這些共用檔案，
也不得以資料夾名稱直接刪除舊版本；封存／退役仍須通過上述完整恢復與租約門檻。

2026-10-01 的舊規則來源去重使用已完整雜湊的固定清冊，逐批保留套用收據。
僅處理清冊內 53 個穩定舊版本的 `sources/`，不碰新版本、模型或冷庫。
下列 `--apply` 是續跑該次清冊，不是重新搜尋或允許任意目錄刪除；執行前先看
唯讀結果。若發現引用、內容改變、路徑重導或未入帳收據，必須先查明，不可清空證據：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/resume_preparation_evidence_dedup.py \
  artifacts/operations/wsl_cleanup_20261001
# 僅續跑仍未完成的已核准清冊；同時只能有一個套用程序：
run_fintech_python scripts/resume_preparation_evidence_dedup.py \
  artifacts/operations/wsl_cleanup_20261001 --apply
```

衝突策略：`fail` 最安全；`local-wins` 保留本機；`packed-wins` 以已驗證 release 覆蓋。
跨機器首次啟用不可猜測衝突策略，必須依該機器的權威角色選擇。

全域路徑參數為 `--registry`、`--artifact-root`、`--sync-root`、
`--live-sync-root`、`--state-root`；用 `--help` 查實際預設：

```bash
run_fintech_python scripts/manage_cold_artifacts.py --help
run_fintech_python scripts/manage_cold_artifacts.py activate --help
```

舊 hot bridge 已退役；只檢查它未被重新啟用：

```bash
systemctl is-active stockagent-hot-artifact-sync.service   # inactive
systemctl is-enabled stockagent-hot-artifact-sync.service  # disabled
```

穩定檔案內容去重先 audit，再套用 hard link；它節省 block，不減少 Syncthing 路徑數：

```bash
source scripts/runtime_env.sh

# 唯讀報告
run_fintech_python scripts/deduplicate_artifacts.py \
  --root artifacts \
  --min-age-hours 24 \
  --complete-runs-only

# 套用前再次確認報告，再原子 hard-link byte-identical 檔案
run_fintech_python scripts/deduplicate_artifacts.py \
  --root artifacts \
  --min-age-hours 24 \
  --complete-runs-only \
  --apply

sudo ./scripts/install_artifact_dedup_service.sh
```

完整遷移、ignore 與 penguin 衝突權威規則見
[即時 artifacts 同步](docs/live_artifact_sync.md)。

## 自動增量冷儲存與安全回收

penguin 的 D 是唯一冷資料權威；Vast 不發布 cold head，也不常駐整份冷 payload。
新完成的 `markets`／`ablations` 由 `stockagent-remote-cold-artifact-ingress.timer`
排程，前次服務結束 5 分鐘後再檢查。通過 lifecycle、
穩定與容量門檻後增量回傳；完整 D 解碼核 SHA、前後同步檢查與新鮮 ACK 都通過，
才允許回收遠端熱原值。使用中的資料、唯一來源、未完成工作與失敗證據保留。
這不是「所有 artifacts 按年齡刪除」，也不是又複製一份完整 snapshot。

冷版到達不自動解壓；自己使用 `use` 取固定版本。七日熱 lease 由原 GC 排程監控、
引用續租並安全回收；編譯快取另依 14 日／磁碟壓力規則處理，不混用生命週期。

```bash
# 兩台皆可：排程、在途根與收據摘要；唯讀，不解壓、不清理
stockagent-data automation-status --human

# 加上當前 Syncthing packed index 的完整健康檢查
stockagent-data automation-status --human --live

# 舊入口保留：詳細資料／租約狀態與不刪資料的 GC 預演
stockagent-data status --human
stockagent-data gc --dry-run
```

尚未安裝 CLI 可改用 `bash scripts/run_data_cache.sh`。排程 active／索引 100%
不代表所有在途資料已冷恢復；詳細責任、限制、安裝／停用、恢復指令見
[自動冷儲存與安全回收](docs/automatic_cold_storage.md)。

2026-10-04 的 Vast 全量回傳是一次性保存，`stockagent-vast-bulk-return.timer`
[已於 2026-11-09 移除](docs/vast_verification_decommission_2026-11-09.md)。
查舊批次進度可用 `run_fintech_python scripts/status_vast_bulk_return.py`。
收到壓縮檔仍須另外核對 D 冷驗證與來源回收。舊批次的精確 prefix 續傳與新路徑恢復見
[全量壓縮回傳與安全回收](docs/vast_bulk_compressed_return_2026-10-04.md)。
四節點角色、硬體完整流程實測、D pack 還原與五分鐘回收排程見
[2026-10-05 儲存架構優化](docs/four_node_storage_optimization_2026-10-05.md)。

## 磁碟壓力與可重建快取

資料、checkpoint、artifact 與 cold release 不能因為磁碟不足而直接刪除。這個壓力維護器只回收
allowlist 內、已超過 14 日的 TorchInductor、Triton 與 CUDA 編譯快取；預設磁碟
達 89% 才清到 88%（可由環境參數調整）。只要有 `train.py`、`torchrun`、distributed launcher 或 compiler
worker，整次清理會延後，不只依賴當下 fd/mmap。

```bash
source scripts/runtime_env.sh

# 唯讀盤點並產生 receipt
run_fintech_python scripts/maintain_storage_pressure.py

# 使用相同 fail-closed 規則套用
run_fintech_python scripts/maintain_storage_pressure.py --apply

# Vast 的 PyTorch 預設可能寫 /tmp，而非 ~/.cache；先單獨盤點此明確範圍
# 僅 root 可用，不接受其他 --cache-root，不會清整個 /tmp 或修改排程
run_fintech_python scripts/maintain_storage_pressure.py --tmp-torchinductor-only
run_fintech_python scripts/maintain_storage_pressure.py --tmp-torchinductor-only --apply

# 安裝 hourly systemd timer；無 systemd 的 Vast container 安裝 cron fallback
sudo ./scripts/install_storage_pressure_service.sh

# Vast 的明確本機 profile：先驗證，不掃 cache／不刪資料
run_fintech_python scripts/maintain_storage_pressure.py \
  --policy "$PWD/configs/data_sync/vastai_storage_pressure.json" --check-policy

# 尚未安裝維護排程時才用此安裝器；已有 cron 可只 --enroll-policy
# 仍沿用同名 owner，含 ~/.cache 與 /tmp/torchinductor_root，不含其他 /tmp
sudo ./scripts/install_storage_pressure_service.sh \
  --policy "$PWD/configs/data_sync/vastai_storage_pressure.json"
```

Receipt 位於 `/var/lib/stockagent-storage-pressure/receipts/`。`--force` 只供人工測試，會
明確繞過程序級保護，禁止放進排程。完整邊界與常態環境變數見
[磁碟壓力維護](docs/storage_pressure_maintenance.md)。
上述 `/tmp` 回收仍要求 14 日未讀寫、無 fd/mmap／訓練程序引用、單一 inode link 與
unlink 前一致性檢查。只刪可重建編譯結果，不動資料或模型；之後首次使用可能需要重新編譯。

沒有持久卷的 Vast 計算節點不應常駐整份 packed payload。完成 durable peer 全量 checksum
與 Syncthing 收斂驗證後，可切為 index-only edge：heads、manifests、inventories 繼續即時
同步，blob/pack 只在 `use` 時下載、逐物件驗證、materialize，之後移除本機冗餘 payload。

```bash
source scripts/runtime_env.sh
set -a; source /etc/environment; set +a

# 唯讀容量與安全門檻
run_fintech_python scripts/manage_packed_edge.py audit

# 在 durable full replica 上逐一驗證所有物件；只產 receipt、不刪檔
./scripts/run_packed_snapshot.sh full-audit

# 分兩階段啟用；enable 只寫 ignore/state，prune 才回收 payload
run_fintech_python scripts/manage_packed_edge.py enable --apply
run_fintech_python scripts/manage_packed_edge.py prune --apply

# 按需取得、驗證、materialize；完成後自動再清掉本機 packed payload
run_fintech_python scripts/manage_packed_edge.py use DATASET

# edge 的五分鐘排程走同一組 durable-peer safety gates；可先看 dry run
stockagent-data gc --dry-run
stockagent-data gc
```

Edge hot cache 的 TTL 上限為七天；仍在使用會自動續租，刻意長期保留請使用 pin。

此模式禁止在 edge 節點直接發布 cold release；完整使用與回復方式見
[packed 冷庫文件](docs/packed_dataset_storage.md)。

## Windows 與 WSL 暫存清理

### WSL 容量與 VHDX 回收

Linux `df` 可用量、VHD 虛擬容量上限、Windows VHDX 實體用量是三件事。
刪檔後 ext4 可立即重用空間；hourly `fstrim.timer` 通知 VHD 丟棄不用的區塊，
但不保證 Windows 檔案立刻縮小。Windows 的 `StockAgent WSL Offline Compaction`
每小時只在 WSL **已停止且 VHD 未掛載**時做 read-only／Quick compaction；
服務運行時只記錄 `skipped-running`，不替你關機。24 小時常駐服務因此仍需另排
維護窗口才能離線壓縮。現行 WSL 2.7.13 的 sparse 啟用被官方標為資料毀損風險，
未強制啟用，不能宣稱已達到在線即時縮檔。

擴容／離線壓縮使用同一個 Windows worker。先在 **Windows PowerShell** 複製並
核對 SHA，不能讓即將關閉的 WSL UNC 路徑承載 worker：

```powershell
$wslStorageDistro = 'Ubuntu-26.04'
$wslStorageSource = "\\wsl.localhost\$wslStorageDistro\root\stockAgent\scripts\maintain_windows_wsl_storage.ps1"
$wslStorageHash = (Get-FileHash -LiteralPath $wslStorageSource).Hash.ToLowerInvariant()
$wslStorageRoot = Join-Path $env:LOCALAPPDATA 'StockAgent\WslStorage'
New-Item -ItemType Directory -Force $wslStorageRoot | Out-Null
$wslStorageWorker = Join-Path $wslStorageRoot "worker-$wslStorageHash.ps1"
Copy-Item -LiteralPath $wslStorageSource -Destination $wslStorageWorker
if ((Get-FileHash -LiteralPath $wslStorageWorker).Hash.ToLowerInvariant() -ne $wslStorageHash) { throw 'SHA mismatch' }
$wslStorageRegistration = Get-ChildItem 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss' |
    Get-ItemProperty | Where-Object DistributionName -eq $wslStorageDistro
$wslStorageVhd = Join-Path $wslStorageRegistration.BasePath 'ext4.vhdx'
$wslStorageTarget = 3221225472000L # 3000 GiB；先選定明確 bytes，不混用 TB/TiB。

# 預設唯讀 Plan；先核對 distro、精確 VHD、容量及 Windows 排程。
& $wslStorageWorker -Mode Plan -DistroName $wslStorageDistro -ExpectedVhdPath $wslStorageVhd -TargetSizeBytes $wslStorageTarget
# 不啟停 WSL；若目前正在使用，只留下 skipped-running 收據。
& $wslStorageWorker -Mode CompactIfStopped -DistroName $wslStorageDistro -ExpectedVhdPath $wslStorageVhd -Apply
# 明確允許停機後，在原生 Windows 的系統管理員終端執行：
& $wslStorageWorker -Mode Expand -DistroName $wslStorageDistro -ExpectedVhdPath $wslStorageVhd -TargetSizeBytes $wslStorageTarget -Apply
```

`Expand` 可明確指定至 3 TiB（3,298,534,883,328 bytes），要求 MiB 對齊，
不縮小虛擬容量。未指定時仍沿用原 2,499,999,170,560-byte 預設。
停機後先沿原唯讀 Quick 壓縮，再以 Windows 實際可用量核對完整新增容量加
32 GiB reserve；虛擬上限不能當作已取得的實體空間。
它保存三個已知 Windows 自動啟動排程，正常 systemd 關機後沿官方 `wsl --manage`
擴容、離線壓縮，最後恢復原排程。需要系統管理員權限；IDE／Codex 會短暫斷線。
其他正在執行的 distro 預設會阻擋停機；只有明確允許一併維護的名稱才能用
`-CompanionDistroNames 'Wazuh-Security'` 納入正常關機及重啟驗證。
開機讀回同時驗裝置 bytes、ext4 block count × block size、原 UUID 及原服務稽核。
收據在 `%LOCALAPPDATA%\StockAgent\WslStorage\receipts\<time>-<mode>\status.json`，
`needs-attention` 需查同目錄 `wsl.log`；不能把排程啟動視為擴容或業務恢復完成。
E 資料卷可在同一個 `Compact` 維護流程使用已登錄的 data 參數擴容；2026-11-17
明確選定十進位 3.7 TB 時，`DataTargetSizeBytes=3699998982144`（向下 MiB 對齊）。
E 仍需承擔完整未來實體增長及 64 GiB reserve；C 不縮小、不變更虛擬容量。
維護程序中斷時用同目錄 task XML／`tasks` 原狀態恢復排程，勿啟用舊 filesystem-repair
或原本 disabled 的備份任務。詳見 [本次清理與維護紀錄](docs/penguin_storage_cleanup_2026-10-15.md)。

若 Windows 顯示 `vmmemWSL` 佔用高，先看
`/usr/bin/python3 scripts/reclaim_wsl_backfill_memory.py` 的唯讀報告與
`free -h` 的 `available`；不要把 Linux 檔案快取全算成不可回收記憶體。
註冊的歷史回補若留下大量 `LazyFree`，
`stockagent-wsl-backfill-memory-reclaim.timer` 會在 Windows 可用 RAM
低於 32 GiB 時，只對該回補 cgroup 定量回收。詳細量測與保護界線見
`docs/shared_host_resource_optimization_2026-09-20.md`。

`%LOCALAPPDATA%\Temp` 是 Windows 每位使用者的暫存區，可能同時包含安裝程式、瀏覽器、
VS Code、診斷工具與 WSL VM 正在使用的檔案，禁止整個目錄遞迴刪除。WSL 異常重啟有時會
留下 `<GUID>\swap.vhdx`；只有已不屬於任何 `wslhost.exe --vm-id`、超過最短保留時間、
目錄內僅有該檔且可取得 exclusive lock 的 swap 才可回收。

從 WSL 執行安全盤點；預設只產生 receipt，不刪除：

```bash
powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass \
  -File "$(wslpath -w scripts/cleanup_windows_wsl_temp_swap.ps1)"
```

確認 `candidates` 後才套用；腳本會在刪除前再次驗證檔案形狀、大小、mtime 與 exclusive
lock，現行 WSL swap 一律跳過：

```bash
powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass \
  -File "$(wslpath -w scripts/cleanup_windows_wsl_temp_swap.ps1)" \
  -Apply
```

Windows receipt 位於
`%LOCALAPPDATA%\StockAgent\maintenance\receipts\wsl-temp-swap-{audit,apply}-*.json`。
刪除的是可重建的虛擬記憶體頁，不是 packed 冷庫、dataset、artifact 或 checkpoint。

## 資料下載與更新

### 每日總入口

```bash
# 前景執行一次所有啟用市場
bash downloader/run_daily_all_markets.sh

# 背景排程；不要用無參數呼叫
bash downloader/daily_downloader_daemon.sh start
bash downloader/daily_downloader_daemon.sh status
bash downloader/daily_downloader_daemon.sh restart
bash downloader/daily_downloader_daemon.sh stop
```

常用開關：

```bash
DAILY_PARALLEL_GROUPS=0 bash downloader/run_daily_all_markets.sh
RUN_TW_PUBLIC_DATA=0 bash downloader/run_daily_all_markets.sh
RUN_TW_PUBLIC_FEATURES=0 bash downloader/run_daily_all_markets.sh
RUN_FRANKFURTER=0 bash downloader/run_daily_all_markets.sh
RUN_CEX_PERP=0 bash downloader/run_daily_all_markets.sh
RUN_DATA_QUALITY_AUDIT=1 bash downloader/run_daily_all_markets.sh
```

### TEJ Smart Wizard

[TEJ 完整清冊與下載操作](docs/tej_smart_wizard_acquisition_2026-10-02.md)包括
30 類、255 張表、45,826 個表內欄位，以及[公開唯讀進度頁](https://penguin72487.ddnsgeek.com/tej/)。
目前使用已登入、精確指定的桌面查詢，直接保存完整來源資料格的顯示字串，
不依賴故障的 Excel ActiveX 匯出；原始資料不送瀏覽器。
v4 另驗證公司／日期介面可用、來源事件已完成且沒有錯誤視窗；
因記憶體錯誤而可能沿用的舊選單範圍保留並重驗，不計入本版進度。
目錄完整不等於全歷史已下載或底層數值精度／發布日已驗證；桌面每日配額未知。

```bash
source scripts/runtime_env.sh
run_fintech_python -m downloader.download_tej_history run --max-tasks 100
```

已沿用原服務加入[完整操作加速與開機恢復](docs/tej_chain_boot_2026-10-09.md)：
本機 Windows 開機任務已註冊並驗證派送 WSL 原下載服務／API timer；Windows
登入後每分鐘核對專用桌面與互動通道，不設定自動登入或在 Session 0 操作 GUI。
未確認的視窗啟動可在精確缺席、正常命令與有界授權下恢復。遇到資料結果不明先按 runbook 收回原結果，
只有符合既有授權與精確證據的工作才有界重排，原 UNKNOWN 紀錄保留。
桌面登入不等於獨立 TEJ API 授權；本次沒有新增遠端訓練注入或宣稱全歷史完整。

完整操作、大表讀回的候選比較、真實來源交錯計時及部署驗收見
[10/09 真實來源 AB／BA 與開機驗收](docs/tej_chain_boot_2026-10-09.md)，
以及 [10/05 大表唯讀併行候選比較](docs/tej_chain_fast_paths_2026-10-05.md)。
保留單一 Wizard 條件寫入者，只對大表做有界唯讀併行；不減少欄位或略過驗證。
速度結論限於實測範圍，不代表官方理論最高速。

10/10 已加入[目錄故障自動恢復與下載驗收](docs/tej_metadata_self_healing_2026-10-10.md)：
精確未送出證據、逐表持久退避、成功釋放窗口及唯讀網站狀態連動；
目錄檢查逾時不再讓整個佇列永久停抓，未知 Preview 的原結果與授權邊界仍保留。
SQLite 忙碌使失敗分類回滾時，會保留原 worker 身分並對帳原負證據；
同週期接續既有介面恢復，不清佇列、不延長查詢期限或無條件重送。
10/12 另統一 Windows／WSL 的操作時鐘：固定本機窗口內接受最多 5 秒來源偏差，
保留原時鐘、scope、SHA 與 deadline；只重新核對舊版本機驗證失敗，來源退避不歸零。

### 台灣官方資料

```bash
source scripts/runtime_env.sh

# 新機器建立 verified baseline
run_fintech_python downloader/download_tw_official_data.py \
  --mode rebuild \
  --stage-root artifacts/data_rebuild/tw_2000_bootstrap \
  --promote

# 修復與每日增量
run_fintech_python downloader/download_tw_official_data.py --mode repair
run_fintech_python downloader/download_tw_official_data.py --mode daily

# 顯示低階資料集 manifest
run_fintech_python downloader/download_tw_public_data.py \
  --mode list --datasets all

# 建立訓練 feature parquet
run_fintech_python scripts/build_tw_public_training_features.py \
  --input-dir data_tw_public \
  --output-path data_tw_public/features/tw_public_stock_daily.parquet \
  --symbols-root data_tw_public/stocks
```

完整 rebuild、repair、rate limit 與 receipt 規則見
[台灣公開資料續傳文件](docs/tw_public_download_resume_and_rate_limits.md)。
逐商品、逐欄位的實際覆蓋與發布版本限制見
[台灣資料歷史完整度與可用性](docs/tw_data_history_status.md)。可用
`run_fintech_python scripts/audit_symbol_history_coverage.py` 重建清冊，
並用 `run_fintech_python scripts/reconcile_tw_public_training_features.py --dry-run`
檢查訓練特徵是否落後於官方來源；正式對帳省略 `--dry-run`。
[FinLab 歷史補充來源設定與免費範圍盤點](docs/finlab_history_setup_2026-09-23.md)
整理官方台股主表之外的候選舊史；原始帳號資料仍只留本機，私人非商業研究的合併特徵須待全目錄最近 24 小時強制來源查詢及 SHA-256 驗證完成才打包新版，不能當成嚴格 PIT 或正式模型。沿用永豐資訊架構的[FinLab 面板](https://penguin72487.ddnsgeek.com/finlab/)顯示帳號額度、逐鍵實測估時、全目錄守門、儲存及分發驗證；樣本不足或受共用配額影響時不虛構完工倒數。

[FinMind 免費歷史下載與排程](docs/finmind_free_history.md)涵蓋 52 類官方 Free／Free(w/ data_id) 非新聞資料集：原本 4 類盤中／日曆／主檔，加上 48 類台股、期選、總經、海外股票來源。新聞依目前要求停用；原始資料與 FinLab 分開留本機，不自動當成 PIT 訓練特徵。逐檔尚未清點的代號及空回不冒充完整歷史。

FinMind 獨立追蹤頁：`/finmind/`。顯示逐資料集進度、最早／最新資料、筆數、容量、官方每小時上限與本站兩支下載器的滾動請求用量；用量不代表帳號其他程式的請求。

[成交量單位與本機驗證](docs/tw_stock_volume_unit_contract_2026-09-26.md)：股票可用數量統一為股，原始提供者欄位另行保留；張、千股、元、筆數與期貨／加密貨幣的數量不可混用。文件列出永豐、FinLab、FinMind 的單位證據、未知值處理、既有資料修正結果與可重跑稽核指令。
台股多基底的原始 OHLCV／官方成交原值輸入另見
[獨立 raw-input 實驗](docs/tw_raw_feature_input.md)；既有模型與 checkpoint 不會自動切換。
官方資料與 ToAlpha 的分工、新增基金/ETF 開放資料、單次 MCP 查詢及歷史版本驗收見
[台灣公開資料取得計畫](docs/tw_public_toalpha_acquisition.md)。
官方逐日歷史、原始新聞稿、可續傳回補與每日排程的分界見
[臺灣官方歷史資料回補](docs/tw_official_history_backfill.md)。
取得進度見[全資料監控頁](https://penguin72487.ddnsgeek.com/data-monitor/)的「臺灣公開資料擴充進度」。

經濟部商工開放資料與金管會公開統計另以背景來源接入同一下載器，不增加開盤／收盤關鍵路徑的 159 項來源數。首次執行會盤點商工目錄中所有可見 CSV 與金管會 API 目錄；之後每日讀目錄，僅下載未存或官方目錄更新標記已變的資源，並僅保存尚未保存的原檔版本。`raw/gcis_open_data_catalog/`、`raw/fsc_open_data_catalog/` 保留原始 CSV，`state/*_catalog.json` 與 `metadata/*_versions.jsonl` 記錄每個資源的雜湊和首次觀測。背景批次的執行報告放在 `artifacts/data_refresh/tw_public/catalogs/latest/`，不覆寫核心 159 項來源的正式報告；有新原檔時會呼叫既有冷封存發布器，發布結果另見 `artifacts/data_refresh/tw_public/cold_publish/latest.json`。新來源先進入原始資料庫；未經逐欄日期映射，不會自動改動正式或寬覆蓋模型的特徵 ABI。

```bash
bash scripts/run_tw_public_official_catalogs.sh
sudo bash scripts/install_tw_public_official_catalogs_service.sh
systemctl list-timers 'stockagent-tw-public-official-catalogs.timer'
```

商工與金管會來源的值版本、官方公告日及推定公告日的接受次序見[原始特徵盤點](docs/tw_public_raw_feature_inventory_2026-09-18.md)。金管會匯出端點沒有增量日期參數；目錄筆數變化時需重新讀取該 CSV 比對 SHA-256，但相同內容不會另存。若官方在目錄日期或筆數都不變時悄悄修正內容，每日增量模式無法發現；需要時可執行 `bash scripts/run_tw_public_official_catalogs.sh --refresh` 校對全部現有資源。商工舊日期查詢和現行登記狀態不可當作舊時版本。
固定版 33 欄研究訓練設定見 [tw_public_verified_features_20260917.yaml](configs/markets/tw_public_verified_features_20260917.yaml)；嚴格稽核結果見 `artifacts/data_quality/tw_public_verified_features_20260917/report.md`，仍須遵守同日收盤近似限制。

目前台股日當沖、隔夜與公開資料主線配置的**所有逐欄訓練特徵**、來源首末日、有限值筆數、更新節奏、前處理及品質阻礙直接列在[台股訓練特徵現況](docs/tw_stock_training_feature_status_2026-09-18.md)，由 `scripts/summarize_tw_stock_training_features.py` 重建 Markdown 清單。[去重特徵與 2014 歷史缺口](docs/tw_stock_unique_feature_history_2014.md)每個名稱只列一次，並對應官方回補入口與限制；由 `scripts/summarize_tw_stock_unique_feature_history.py` 重建。[免費來源下載與訓練接入稽核](docs/tw_free_feature_download_training_audit_2026-09-19.md)另列已落地的免費來源、未補的舊期與官方付費選項。

逐日價格歷史與「當年真正發布的總經版本」是不同資料。查詢完整來源與缺口：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/audit_tw_public_source_catalog.py \
  --root data_tw_public --format markdown
run_fintech_python scripts/audit_tw_official_release_archives.py \
  --root data_tw_public

# 僅在 data_tw_public 指向 catalog 註冊的可寫 live source 時執行；
# 不可寫入 packed/materialized 冷庫。
run_fintech_python downloader/download_tw_dgbas_release_archive.py \
  --output-dir data_tw_public --sources cpi unemployment gdp --attachments primary
run_fintech_python downloader/download_tw_cbc_fx_release_archive.py \
  --output-dir data_tw_public
run_fintech_python downloader/download_tw_cbc_money_release_archive.py \
  --output-dir data_tw_public
run_fintech_python downloader/download_tw_mof_release_archive.py \
  --output-dir data_tw_public

# 註冊原始公告庫及 MOF 新聞稿的增量排程；DGBAS 與 CBC 平行，兩個 CBC 庫共用站點而依序跑。
bash scripts/install_tw_public_release_archives_service.sh
systemctl list-timers 'stockagent-tw-public-release-archives.timer'
```

三個公告封存器保留逐期原始頁／附件與校驗碼；有原稿時刻就用原稿，主計總處無逐篇時刻的舊公告則依當年官方 08:30／16:00 改制規則判定是否能在同日開盤前使用，其他無時刻公告才映射到其後首個已驗證交易日。不可把現在的整包統計值倒填到舊公告日。稽核輸出分開報告原檔完整性、公告覆蓋及原稿數值連續性；如需原檔與公告均完整才回傳成功，另加 `--require-complete`。央行 M1B/M2 年增率原稿目前仍缺 2000-06，故 `value_history_complete=false`，不能因公告封存完成就宣稱所有月份有值。下載器的 `state/*release_vintages.json` 記錄失敗、缺期與進度；`degraded` 不得解讀為完成。來源拒絕自動存取時遵守阻擋並稍後續跑，不要繞過官方限制。詳見[台股公開資料發布時鐘與歷史覆蓋](docs/tw_public_release_timing.md)。

嚴格 09:00 前模型輸入請使用 `configs/markets/tw_public_preopen_pit.yaml`，先按上述文件執行 `--strict --require-live-selected-features --build-panel` 全量稽核及 `train.py --check-data-only`。它與原本 `tw_public.yaml` 的同日收盤研究近似使用不同實驗目錄；尚無原始歷史版本的欄位不會假裝已可訓練，且 `naive` 收盤成交代理仍不是可執行的開盤成交證明。

偏好未經 log/asinh/比率轉換的來源數值，且主力訓練 2014–2026 時，使用 `configs/markets/tw_public_preopen_raw_2014_v1.yaml`（27 個原始輸入，含央行及主計總處逐期原稿）；先執行 `run_fintech_python train.py --config configs/markets/tw_public_preopen_raw_2014_v1.yaml --check-data-only`。舊版 2013 起 22 欄配置與 2005 起 15 欄配置仍保留，三者 checkpoint ABI 不可混用。[原始特徵與逐欄歷史盤點](docs/tw_public_raw_feature_inventory_2026-09-18.md)區分來源日期覆蓋、數值版本與實際可用日；`scripts/inventory_tw_public_feature_table.py --output-dir artifacts/data_quality/tw_public_raw_2014_v1` 會輸出全部特徵的非空筆數與首末日，`scripts/classify_tw_public_2014_features.py --inventory-dir artifacts/data_quality/tw_public_raw_2014_v1` 再列出每欄可用性與原因。它不把目前整包宏觀數值或快照產品倒填為舊訓練資料，也不宣稱 naive 收盤代理可實際成交。

若研究目標改為「2014–2026 盡量多用可取得的歷史值」，允許已標記的目前修訂版與理論發布日，並保留比率但移除 log/asinh，改用 `configs/markets/tw_public_preopen_wide_research_2014_v1.yaml`。先執行 `run_fintech_python scripts/build_tw_public_research_features.py`，再跑該配置的 `train.py --check-data-only`。此配置納入 XBRL 逐季財報、M2 等週期總體值與缺值旗標；注意／處置事件不沿用，2026 前尚無完整歷史的快照也不假裝已補齊。數值版本、發布推估、來源覆蓋、冷庫界線與重跑方式見[2014 台股寬覆蓋研究特徵](docs/tw_public_wide_research_2014.md)。這是獨立研究實驗，不能拿既有嚴格 PIT checkpoint 續訓。

期交所年度免費歷史在本機另有 2014 年 TX 日盤合約、TX 月契約最後結算價與臺指選擇權 Put/Call 比；`run_fintech_python scripts/build_tw_public_research_taifex.py` 會把 10 個原值依來源盤後、下一交易日可用的規則接到獨立本機 v2 表。使用 `configs/markets/tw_public_preopen_wide_research_taifex_2014_v2.yaml` 預檢或研究訓練，欄位與仍未補齊的付費／授權缺口見[免費來源稽核](docs/tw_free_feature_download_training_audit_2026-09-19.md)。

期交所來源盤點與新下載器見[公開資料清冊／回補操作](docs/taifex_public_acquisition_2026-09-27.md)：涵蓋官方 135 個 OpenAPI、全市場大額交易人季度 CSV，以及公告／保證金／限額／契約調整附件。`bash scripts/run_taifex_public_history.sh --phase large-trader-range` 續補全商品歷史；`stockagent-taifex-rules.timer` 在休市日也續補公告。各端點最早／最新日期、筆數與缺口可用 `run_fintech_python -m scripts.audit_taifex_public_inventory --output-dir artifacts/data_quality/taifex_public_inventory_2026-09-27` 更新，網頁沿用 `/data-monitor/providers/TAIFEX/`。文件已保存不等於歷史規則／PIT 已核對，尚未完整者不發布成完成的冷庫版本。

若研究要把**所有已觀測的去重特徵**納入同一個台股日資料 ABI，請在遠端訓練節點固定來源版本，先依序更新正式表、寬研究表與期交所 v2 表，再執行 `run_fintech_python scripts/build_tw_public_research_all_features.py`。v3 以研究表為主，從原值重算 15 個早期衍生欄，並補入正式表獨有欄及同鍵研究空值；輸入未變則重用雜湊驗證的成品。`run_fintech_python scripts/report_tw_public_research_all_features.py` 會更新[全部去重特徵與 2014 覆蓋](docs/tw_stock_all_observed_training_features_2014_v3.md)，訓練前以 `run_fintech_python train.py --config configs/markets/tw_public_preopen_all_observed_research_2014_v3.yaml --check-data-only` 預檢。penguin 的每日來源 reconcile 只維護服務必要的正式表，不再連帶重建研究 v1/v2/v3；研究版本改由遠端按需生成。此表只供接受現修值、推估公告日與晚起始欄的研究實驗，不代表嚴格歷史 PIT 或可執行成交。

### Yahoo、外匯與加密市場

```bash
source scripts/runtime_env.sh

run_fintech_python downloader/download_yahoo_ohlcv.py --mode incremental --asset all
run_fintech_python downloader/download_yahoo_ohlcv.py --mode repair --asset all
run_fintech_python downloader/download_forex_frankfurter.py \
  --mode daily-update --output-dir data_yahoo/forex

run_fintech_python downloader/download_okx_perp_1m.py --mode incremental
run_fintech_python downloader/download_bybit_perp_1m.py --mode incremental
run_fintech_python downloader/download_binance_perp_1m.py --help
```

首次全量、日期範圍、worker 與 provider-specific 選項請直接看各 downloader `--help`；
不要從其他 provider 猜相同旗標。

Bybit 日頻策略固定每日 00:00 UTC 決策／零延遲研究執行，可跨日留倉。
資料已備妥時不要重新下載或建立 snapshot；目前研究候選為
`configs/markets/bybit_perpetual_daily_0000_historical_public_pit_score_cash_trajectory_v8.yaml`，
使用者批准公告生效日全額減倉、僅公告退出豁免成交量上限；正常交易依最新更正，
上限為前一個已完成日成交額的 50%（`max_volume_participation: 0.5`）。
直接重用 v7 固定本地派生資料與 panel cache；新輸出在獨立 `artifacts/markets` 根，
保留 v7 與舊 00:05 v6，不能接續它們的 optimizer。沒有保證所有 fold 報酬提升。
規則、驗證及使用者自行執行命令見 [Bybit v8 公告退出](docs/bybit_v8_announced_exit.md)；
歷史全折診斷與時鐘／funding 假設見 [Bybit v6 診斷](docs/bybit_v6_training_audit.md)。

另有獨立的 00:05 UTC **Bybit 單交易所**歷史訓練研究配置
`configs/markets/bybit_perpetual_daily_0005_historical_pit_v1.yaml`；
OKX、Binance 各有獨立 1m 價量研究配置
`configs/markets/okx_1m_venue_only_v1.yaml`、
`configs/markets/binance_1m_venue_only_v1.yaml`。新配置不會讀取其他交易所或
共用公開特徵；逐交易所 feature、來源首末日、缺口與訓練限制見
[加密貨幣訓練資料盤點](docs/crypto_training_dataset_2026-09-20.md)。
原始 1m、funding、可訓練日表及公開特徵有不同完成狀態，勿以 1m
下載摘要的日期代替日表完成日期。

### 一分鐘與衍生品資料

```bash
source scripts/runtime_env.sh
run_fintech_python downloader/download_shioaji_tw_minute_kbars.py --help
run_fintech_python scripts/build_shioaji_tw_minute_dataset.py --help
run_fintech_python downloader/stream_shioaji_tw_microstructure.py --help
run_fintech_python downloader/stream_shioaji_taifex_bidask.py --help
```

資料粒度、即時 Tick/BidAsk 與歷史 KBar 的邊界見
[TW minute 研究](docs/tw_minute_kbar_research.md) 與
[Shioaji HFT 資料](docs/shioaji_hft_dataset.md)。

## 訓練、GPU 與解釋

### 單一訓練

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/check_environment.py --require-cuda --strict

run_fintech_python train.py --config configs/markets/tw.yaml
run_fintech_python train.py --config configs/markets/tw_public.yaml

# 帶環境檢查的 runner
./coda_runner.sh -c configs/markets/tw.yaml
./coda_runner.sh --help
```

市場、資料範圍、execution mode、模型、loss、checkpoint 與 output root 都以該次 YAML
為準，不要只看 README 的範例推測實驗契約。

v8 台股當沖 OFAT 原 12 組 fold-11 比較、RMS 續跑修正與新對照指令見
[消融分析與續跑一致性](docs/tw_day_trade_v8_ofat_analysis_2026-09-23.md)。
後續的資金規模、整張梯度與「只能做多／只能做空」實驗，見
[訓練機制診斷與執行指令](docs/tw_day_trade_v8_training_mechanisms_2026-09-23.md)。
只多與只空已併入原 `tw_day_trade_last_last_only_v8_twpublic_248d0869_ofat`
目錄及主消融設定，現在共 14 組，各自保留 checkpoint。年度本金與梯度候選仍使用
獨立 artifact root。全部保留 1,000 epochs 上限；目前尚未證明新方法改善策略報酬。

### 08:45 個股期貨當沖

2026-09-09 後續指示改為 **13:30 未成交部位留倉，隔日依目標口數差額調整**。
使用 `configs/markets/tw_stock_futures_day_trade_0845_carry_v15.yaml`，保留 50% 分鐘容量向上取整；
目前繼承 v8 檔案的 1,000 epochs 上限，命令列可用 `--epochs 10000` 調整，early stopping 仍適用。
v15 使用獨立輸出目錄與來源指紋，從新 optimizer 開始；保留先前 checkpoint 供重現，
不可跨不同來源版本直接續接 optimizer。跨日損益與正式到期規則見
[剩餘部位留倉](docs/FUTURES_RESIDUAL_CARRY_2026-09-09.md)。
已核准的三個隔離合約日保留多空口數、禁止該合約成交，按核實的同日官方結算價記帳，
次日恢復原規則。v15 合併 PL1、CL1、JF1、RF1、KG1、MK1 調整合約來源，
並核實 2026-08-12 至 2026-09-04 的 8,425 個近期官方合約日；完整結算價值不冒充成交。
MKF → MK1 另按公告對舊多空持倉加減每口 8,297 元一次。2024-08-30 的 exact KBar
及 Tick 均觀測 314 口，官方為 315 口；差額 1 口仍未知，依既有 KBar 規則只用觀測量，
不補造分鐘或放大容量。另有 206 個潛在公司行動事件仍缺受支援的持倉轉換證據，實際持倉碰到仍會拒絕更新與報告，
沒有新增隔離或刪減日曆。修復範圍與實機驗證見
[第 5 折美律修復](docs/FUTURES_MKF_TRANSITION_REPAIR_2026-09-10.md)。

```bash
source scripts/runtime_env.sh
run_fintech_python train.py --config configs/markets/tw_stock_futures_day_trade_0845_carry_v15.yaml
```

較早的嚴格當日歸零對照使用
`configs/markets/tw_stock_futures_day_trade_0845_capacity_ceil_v5.yaml`：每分鐘進出場
容量為 `ceil(0.5 × 該分鐘成交口數)`，零成交量仍為零；資金可負擔口數仍向下取整。
沿用 v4 特徵正規化、FinancialTransformer、v3 相鄰整口梯度、每日 13:30 清倉、
費稅；使用者最新指定 v5 的 `training.epochs: 10000`，既有 early stopping 仍適用。
新 output root 不續接舊容量契約的 checkpoint。
使用者已同意將缺來源的 `2023-07-13 / PZF:202308`、`2024-01-10 / LIF:202401`
加入原有的 `2021-06-21 / LVF:202107` 契約日隔離。V5 已接到新的
`futures_minutes_capacity_ceil_quarantine_v2_20260909` 資料版本，保留全部
1,573 個決策日及同日其他候選；原始分鐘與缺口證據保留。
詳見 [50% 無條件進位驗證](docs/FUTURES_CAPACITY_CEIL_2026-09-09.md)。

舊 v4 的第一 fold 對照、成交與測試結果見
[空手模型診斷與 v4 修正](docs/FUTURES_CASH_POLICY_AUDIT_2026-09-09.md)。
**v4 仍是診斷實驗，尚未通過策略驗收。** 最新實際執行仍有測試清倉失敗，
第二 fold 最新紀錄也多數零損失；詳見 [後續稽核](docs/FUTURES_V4_FOLLOWUP_2026-09-09.md)。
完成的分鐘期貨 fold 另輸出 `execution_status.json`，區分有效空手、有效交易與
帳戶失敗後停止交易；不能把失敗後的零部位當作模型主動空手。

```bash
source scripts/runtime_env.sh
run_fintech_python train.py --config configs/markets/tw_stock_futures_day_trade_0845_capacity_ceil_v5.yaml --check-data-only
run_fintech_python scripts/check_environment.py --require-cuda --strict
# 上述分鐘資料預檢通過後，再使用同一設定訓練。
run_fintech_python train.py --config configs/markets/tw_stock_futures_day_trade_0845_capacity_ceil_v5.yaml
```

此設定引用私人分鐘準備快照，由同一 `train.py` 管理新容量契約的預檢、DDP、訓練與報表。
以下是原始 **2014 起嚴格分鐘資料模板**的啟動器與建置流程，保留供重現；
它的日期範圍及資料來源與上述 v5 不同。

此模式直接使用實體契約的 1 分鐘 K 棒與來源 manifest，不需要 tick。
Git 更新不會下載資料；正式設定從 2014 年開始，近期幾十日的分鐘棒無法滿足跨年 walk-forward。

統一使用原本的 `scripts/run_tw_stock_futures_day_trade_0845_minute.sh`，正式設定
位於 `configs/markets/tw_stock_futures_day_trade_0845_minute.yaml`。它保留完整股票
特徵、每日一次 FinancialTransformer 決策、BF16、1000 epochs、年度 folds 與既有
`train.py` 生命週期。資料路徑固定在 YAML 宣告的 release，啟動器沿用
`run_data_cache.sh use` 驗證／續租，訓練期間保留資料目錄引用；本機面板快取寫在
`artifacts/cache`。不需要操作目錄的額外 runtime YAML 或 `train_carry.sh`。

```bash
# 只檢查已存在的資料；不解包、下載或啟動訓練
bash scripts/run_tw_stock_futures_day_trade_0845_minute.sh --check-data-only

# 正式訓練；由 train.py 自動選擇單卡／DDP
bash scripts/run_tw_stock_futures_day_trade_0845_minute.sh
```

目前固定的 2026-09-06 release 只有 50 個分鐘交易日，原年度範圍仍會被預檢擋下。
`train_carry.sh` 使用全期貨留倉模式，輸入及會計契約不同，不是此當沖策略的替代入口。
補資料仍沿用既有建置器：

```bash
source scripts/runtime_env.sh
# 唯讀驗證既有 KBar chunk、實體契約、日期覆蓋與 SHA；不讀取 tick
run_fintech_python scripts/build_tw_stock_futures_0900_entries.py \
  --config configs/markets/tw_stock_futures_day_trade_0845_minute.yaml \
  --minute-root data_tw_shioaji_history --check-only

# 補齊所有歷史來源後，沿用同一正式設定建置並驗收分鐘成品
run_fintech_python scripts/build_tw_stock_futures_0900_entries.py \
  --config configs/markets/tw_stock_futures_day_trade_0845_minute.yaml \
  --minute-root data_tw_shioaji_history \
  --output-dir data_tw_futures/taifex_stock_futures_minute_v1
```

若使用 Shioaji，既有 `downloader/download_shioaji_historical_market_data.py`
支援 `--collections exact_futures --kbars-only`；只取得目前可查詢實體契約的分鐘棒，
不排程、不讀取 tick，也不把分鐘完成狀態寫成 tick 完成。此選項不能補出已不可查詢的
到期契約或 2014～2019 年資料。其他分鐘來源須提供實體月份與時間／量能單位，才能接入。

成品必須寫入 catalog 的可寫來源，發布新 release 後更新正式 YAML 的固定來源及
output root，再做資料驗收。不能覆寫 `/srv/stockagent-packed-materialized` 的舊版本。

`--check-data-only` 驗證資料 SHA、來源收據與實際股票面板每個日期的覆蓋，
不啟動訓練或 DDP；可能建立可重建的本機 panel cache。一般訓練也會在面板建置前
檢查分鐘來源，缺檔時印出修復指令。取得歷史來源與分鐘成交契約見
[08:45 個股期貨分鐘資料](docs/tw_stock_futures_day_trade_minute.md)。

### 多 GPU job manager

先編輯 `configs/gpu_jobs.yaml`，再使用：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/manage_gpu_jobs.py validate
run_fintech_python scripts/manage_gpu_jobs.py start
run_fintech_python scripts/manage_gpu_jobs.py status
run_fintech_python scripts/manage_gpu_jobs.py restart crypto
run_fintech_python scripts/manage_gpu_jobs.py stop us crypto
```

單一 job 直接使用多 GPU 時，可由市場 config 的
`training.multi_gpu_strategy: auto` 配合可見 GPU 數自動選單卡或 DDP。不要另外建立第二套
loss/backtest executor。

### Vast 私有換機模板

[新機模板與操作步驟](docs/vast_worker_template.md)提供固定的官方 PyTorch 映像、
可貼進 Vast 的 On-start Script 和 CUDA 實算驗證。模板只驗機，不需先搬資料、
安裝舊環境或開訓。通過後再依本次任務交付固定程式、資料與 checkpoint。

### Vast 故障後換機續訓

先保存固定程式／runtime、完整 optimizer checkpoint 與固定冷資料依賴；
故障後由你指定新 SSH 並確認，才檢驗新機 CUDA、重建訓練視圖及 `--resume`。
不自動租機、停止整台 Vast 或 Destroy；不搬網站／服務，也不複製整份資料 snapshot。

```bash
# 平常查保全狀態；不會啟動訓練
bash scripts/run_training_rescue.sh status

# 故障後、已選好新機時才發出臨時公鑰；私鑰不外傳
bash scripts/run_training_rescue.sh key --hours 24
```

只有登錄的 run 受保護；本次為 `tw-v6-embedding-d128` 的 epoch 121。
新機真正續訓須等其新完整 checkpoint 回傳 D 才驗收。完整 `capture`、
`seal-bootstrap`、`verify-sources`、`register`、`plan`、`fence-provider`、
`fence-guardian`、`recover`、`cycle`、`revoke-key` 的用法和 agent 接手契約，見
[Vast 訓練救援](docs/vast_training_rescue_2026-10-13.md)。

### 解釋性分析

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/check_environment.py --require-cuda --strict

# 先看當前完整參數，避免沿用舊機器 scratchpad
run_fintech_python scripts/screen_explainability_features.py --help
run_fintech_python explain_model.py --help

# 最小入口範例
run_fintech_python explain_model.py \
  --config configs/markets/tw_public.yaml \
  --device cuda \
  --amp-dtype bf16 \
  --plots
```

分散式 explainability 必須依實際 GPU、VRAM 與 config 重新決定
`--nproc-per-node`、chunk size、IG/SHAP 參數，不把單台機器的舊數字當固定基線。

## 即時訊號與服務

本機產生訊號：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/live_signal.py \
  --market-config services/discord_bot/markets/tw.yaml \
  --price-source panel
```

Discord bot 入口：

```bash
source scripts/runtime_env.sh
run_fintech_python services/discord_bot/bot.py
```

需要 `DISCORD_BOT_TOKEN`、`DISCORD_CHANNEL_ID`、`STOCKAGENT_MARKETS_DIR` 與
`STOCKAGENT_DEFAULT_MARKET`。市場 YAML 決定 checkpoint discovery、資料更新器與
`live_output_dir`。

台股當沖盤後採雙軌：13:20 起預熱面板/checkpoint/GPU 模型，13:30:00 立即以
同交易日最後行情建立記憶體快取；`/signal_now` 預設先回傳明確標示為「非官方收盤版」
的暫定訊號，且不更新 `latest_signal.json` 或正式績效歷史。官方 close receipt 通過後，
可恢復背景工作再以官方 panel 覆核並 DM。盤後快取進度與每個模型的
`cash_close_to_cache_ms` 位於
`artifacts/discord_bot/postclose_fast_cache.json`；預設同日報價覆蓋門檻為 90%，
未通過時 fail closed，不用前收價偽造結果。

台股當沖歷史容量缺口的隔離全量紙上回放、逐筆來源與 270 點分鐘曲線驗證見
[`docs/tw_day_trade_historical_full_fill.md`](docs/tw_day_trade_historical_full_fill.md)。
這是反事實候選，不會修改正在執行的帳本；現行本地紙上成交不能當作 Shioaji
模擬委託 API 的成交回報。

systemd 服務一律用同一組操作方式；以下以 Shioaji top-200 為例：

```bash
systemctl status stockagent-shioaji-top200.service --no-pager
journalctl -u stockagent-shioaji-top200.service -f
systemctl restart stockagent-shioaji-top200.service
systemctl stop stockagent-shioaji-top200.service
systemctl disable --now stockagent-shioaji-top200.service
```

`active` 只代表程序存在。仍須檢查 restart count、最新 receipt／status JSON、資料時間、
錯誤 log 與實際 API/檔案輸出。

## 故障排查

### 收到冷庫但看不到 `data_tw_public`

Syncthing 只同步冷庫，不會自動建立使用者可見資料夾：

```bash
stockagent-data status tw-public
stockagent-data use tw-public \
  --link /path/to/stockAgent/data_tw_public
readlink -f /path/to/stockAgent/data_tw_public
test -d /path/to/stockAgent/data_tw_public && echo ready
```

### `publish` 被拒絕

```bash
stockagent-data publish-status DATASET
ps aux | rg 'download|build|repair'
```

常見原因是 active writer、來源 receipt 不完整、來源比 cold winner 舊、catalog 標示
`publish: false`，或來源根本不存在。不要用底層 publish 繞過資料集契約。

### GC 沒刪到期資料

先讀 JSON 中每個候選的 `reason`：

```bash
stockagent-data gc --dry-run
systemctl status stockagent-data-cache-gc.timer --no-pager
journalctl -u stockagent-data-cache-gc.service --since today --no-pager
```

正常阻擋包括 active lease、pin、程序仍引用、cold release 不完整或 READY proof 不符。

### Syncthing 完成但 verify 失敗

```bash
./scripts/run_packed_snapshot.sh status DATASET \
  --sync-root /srv/stockagent-packed
./scripts/run_packed_snapshot.sh verify DATASET \
  --sync-root /srv/stockagent-packed
./scripts/run_packed_snapshot.sh objects \
  --sync-root /srv/stockagent-packed
```

先讓 Syncthing 回到 `needBytes=0`、`needTotalItems=0`；不要在 object 尚未收齊時手動改
head 或複製 manifest。

### 取得精確版本以重現訓練

```bash
./scripts/run_packed_snapshot.sh resolve DATASET \
  --sync-root /srv/stockagent-packed \
  --pin /path/to/run/data.pin.json

stockagent-data use DATASET --snapshot-id SNAPSHOT_ID
```

把 pin 與實驗 artifacts 一起保存；不要在 resume 時重新解析 `latest`。

## API 與全來源資料清冊

`.env` 只放機密值；`.env.example` 與 `configs/data_api_credentials.json` 列出設定位置。
下列清點只讀本機收據，不會為了顯示面板重新抓原始資料：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/audit_data_credentials.py
run_fintech_python scripts/export_data_acquisition_inventory.py \
  --bundle-dir artifacts/data_quality/api_data_inventory_2026-09-27
```

清冊將來源宣稱的歷史範圍、本機首末筆、收據筆數、查詢下界、發布時間與下載排程分開。
空白是尚未量測；憑證存在不是權限驗證；目錄或最新快照不是全史完成。

新公共 API 先做有界目錄／目前快照探測，全球明細先估容量與配額：

```bash
run_fintech_python -m downloader.download_keyed_public_catalogs --plan
run_fintech_python -m downloader.download_keyed_public_catalogs \
  --execute --max-requests 12 --max-response-mb 16 --min-free-gb 20
# 只安裝此低流量工作，不重啟金融、行情或交易服務：
sudo bash scripts/install_registered_data_refresh_services.sh keyed-public-catalogs-only
```

每小時檢查、目錄快取 24 小時；CWA／MOENV 目前快照按小時更新。原始證據留在
`data_keyed_public_catalogs`，本機研究 `publish:false`；不會自動同步或啟動全球衛星影像下載。
容量、官方歷史入口、配額單位與尚未驗證項見
[全球公開資料容量與配額](docs/global_public_data_capacity_2026-09-27.md)。

## 文件分類

台灣市場原始報價與歷史 tick 稽核：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/audit_tw_price_precision.py --full --strict
run_fintech_python scripts/audit_tw_capture_price_grid.py
run_fintech_python scripts/audit_tw_emerging_stock_admission.py --strict
```

結果與已知未驗證範圍見 [價格精度契約](docs/tw_price_precision_tick_contract.md)；未查明的歷史商品規則、擷取來源歧義或興櫃訓練資格異常會各自回傳非零。報價格點、資料是否完整、當時是否可成交及特徵有效位數是不同檢查。

| 類別 | 入口 | 用途 |
|---|---|---|
| 現行正確性契約 | [AGENTS.md](AGENTS.md) | point-in-time、backtest、checkpoint、reproducibility |
| 文件總索引 | [docs/README.md](docs/README.md) | 區分現行契約、runbook、研究與歷史文件 |
| 訓練架構 | [training_spec.md](docs/training_spec.md) | 訓練、評估、artifact 驗收 |
| 公開面板 | [public_dashboards_architecture.md](docs/public_dashboards_architecture.md) | 唯讀資料流、快取、前端競態、安全與上線驗收 |
| 網站 review／重測速 | [WEB_PROJECT_REVIEW_2026-09-12.md](docs/WEB_PROJECT_REVIEW_2026-09-12.md) | 八頁驗收、HTTP／瀏覽器／SSE 測速、原始樣本與未解限制 |
| 跨服務延遲／持續測速 | [services_latency_2026-09-23.md](docs/services_latency_2026-09-23.md) | 清冊共用、監控 I/O 並行、systemd 資源與分階段 journal、固定輸入 A/B |
| packed 冷庫 | [packed_dataset_storage.md](docs/packed_dataset_storage.md) | pack/blob、manifest、lease 與 smoke 證據 |
| 舊 desync | [desync_multiwriter_sync.md](docs/desync_multiwriter_sync.md) | 舊版本遷移與救援 |
| artifacts | [live_artifact_sync.md](docs/live_artifact_sync.md) | hot/cold artifact 分層、衝突與去重 |
| 台灣資料 | [tw_public_download_resume_and_rate_limits.md](docs/tw_public_download_resume_and_rate_limits.md) | rebuild、repair、daily、receipt |
| 台股歷史可用性 | [tw_public_release_timing.md](docs/tw_public_release_timing.md) | 官方公告版本、交易日映射與未完成缺口 |
| 執行模式 | [tw_execution_modes.md](docs/tw_execution_modes.md) | day/cash/overnight 與交易語意 |
| 13:25 隔日沖研究 | [tw_overnight_1325_training.md](docs/tw_overnight_1325_training.md) | 遠端 22 基底、缺價用收盤替代、次日開盤退出與訓練驗收 |
| 分鐘資料 | [tw_minute_kbar_research.md](docs/tw_minute_kbar_research.md) | causal minute dataset 與訓練 |
| 個股期貨分鐘訓練 | [tw_stock_futures_day_trade_minute.md](docs/tw_stock_futures_day_trade_minute.md) | 08:45 決策、分鐘執行、早期日線近似與來源缺口 |
| TX/TXO | [tw_index_derivatives_tick_strategy.md](docs/tw_index_derivatives_tick_strategy.md) | 期貨選擇權 tick 策略 |
| OpenBB | [openbb_archive_downloader.md](docs/openbb_archive_downloader.md) | archive ingestion 與 compaction |
| 操作補充 | [RUN_GUIDE.md](docs/RUN_GUIDE.md) | 特定 operator 工作流；執行前核對當前 config/path |

README 只保留可重現、跨機器成立的入口。套件全面升級、文字編輯器操作、單台機器 GPU
數字與臨時修復命令不屬於標準部署流程；需要時先用 `--help`、現行 config 與對應 runbook
確認，再執行可回復的變更。



sudo apt update && sudo apt full-upgrade -y && sudo apt autoremove -y && sudo snap refresh
mamba activate fintech
mamba update --all -y
mamba clean --all -y
