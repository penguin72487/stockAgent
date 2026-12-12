# Monitor／FinMind／OpenBB 增量更新實作與完整流程測速

本輪依照[先前計畫](incremental_runtime_plan_2026-11-14.md)，先建立反例、隔離實作與差分測速，再接回原服務。沒有增加 CPU、RAM、I/O 佔用上限、降低程序優先級或清除系統快取。來源資料、原收據及舊索引備份保留。

證據根目錄：[`artifacts/operations/incremental_runtime_20261114T145823Z`](../artifacts/operations/incremental_runtime_20261114T145823Z/)。以下簡稱 `OUT`。完整數據及樣本位於 [`verified_measurement_summary.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/verified_measurement_summary.json)，不能將不同輪、不同輸入或冷啟動數字混為一個 A/B。

## 第一性原理與實際改動

日常更新應處理變動的 `k` 個來源及其貢獻，而非重新物化全部 `N` 個成員。能沿用舊結果的前提是來源、writer、schema、事件序列、檔案身分與發布交易都有可校驗的連續性。完整公開匯出的輸出 bytes，以及成員變動時現有 SQL ABI 必須輸出的 URI 清單，仍是必要的線性工作。

| 原成本 | 已實作的更新方式 | 失效／正確性邊界 |
| --- | --- | --- |
| 每輪完整 header／schema／唯一 stats 物化 | v4 record store 增加 lazy、分批的 file/schema/stat 讀取；owner 保存認證貢獻及有序引用計數，只扣除舊值、加入新值 | 主庫與相鄰 `.events.sqlite3` 同交易提交；保留原 flock、footer codec、NULL、超大整數及 schema 語意 |
| owner 重新 seed、重讀全部 schema blocks | 使用已認證 block root；相同 owner root 可跨 observer epoch 重綁；feature 同時消費 source journal 與 accepted-record journal | 相同檔案身分下完成 stats/schema 讀取也會產生 accepted-record 事件；不會漏掉這類更新 |
| FinMind queue 變動就重列所有日期成員 | 原 queue writer 同交易捕捉相關欄位／PK 的 mutation，保存 task 舊貢獻；receipt、payload、日期引用計數分層更新 | receipt 重複引用、payload 去重、缺檔 pending、來源檔獨立變動、日期政策及 SQL NULL/overflow 均保留；無隱藏全 SQL fallback |
| 新 task 索引反覆改寫 proof 祖先 | 首次登錄先分批寫入普通 task/reference 列，再按認證路徑一次建立每個 proof node；正常 journal 更新維持增量 | 完整私有表、節點與後續 mutation 差分通過；一次登錄的來源列讀取仍需 `O(N)` |
| 來源讀交易長時間阻擋 WAL 回收 | 取齊本次 journal／PK 列或冷啟動輸入後，立刻結束來源唯讀交易，再建立私有 proof | 並發 writer 可提交並完成 checkpoint；本次固定資料與下輪 delta 的交界有測試 |
| observer 重複 watch、身分／process 工作 | 事件合併、inode/watch 重用、普通葉檔減少重複依賴、釋放已關閉 read frame 的 proof graph；無新 opens/writers/mappings 時沿用 process 證明 | hardlink、alias、mount、queue loss、read-only shared mmap 後續 mprotect 仍需正確失效，不用時間間隔冒充證明 |
| barrier 回覆後立刻被訂閱事件改變 head | 新增同連線 snapshot pin 握手：reader 先固定並核對 SQLite read transaction，actor 收到 pin 確認才處理下一個訂閱 | 真實排隊 subscriber、固定舊 frame 與新 head 失效並發測試通過；舊 barrier 操作仍相容 |
| OpenBB 每輪完整 segment SQL／footer 證明遍歷 | 原 segment writer 同交易 journal；保存 aggregate、dirty/pending 集合及明確宣告的衍生檔範圍；footer 只選變動／pending／缺證明的 segment | 未知 capture/SQL/schema/runtime、事件遺失明確失敗；顯式 deep audit 仍保留完整 payload 語意 |
| 身分變動就重建全部 view | 分開完整輸入 root 與真正影響 SQL 的 semantic root；重用已認證 physical-schema/view receipt，必要時分批讀取；相同 SQL inputs 不重寫 catalog | 新增／移除成員仍輸出必要的新 URI SQL；發布前再核對來源 fence、catalog DB/WAL 身分及 aggregate |

主要來源為 `stockagent/live/data_monitor_record_events.py`、`downloader/finmind_monitor_contributions.py`、`stockagent/live/finmind_date_events.py`、`scripts/openbb_l1_segment_events.py` 及原 canonical publisher／compactor 的整合。沒有另建平行下載器或更換金融資料語意。

## 工程 A/B：完整工作流，包含常駐 actor

每個正常變更模式各跑 2 次，使用平衡 A/B/B/A 順序。樣本數有限，數字描述本輪工程 fixture，不是硬體無關的保證。wall 包含真實 writer 子程序、新 producer 的啟動／imports、更新、發布與完整指定讀回；CPU 為 writer + producer 子程序 CPU + 同一工作視窗的 resident actor CPU。actor 啟動、閒置與關閉另外列出，不能再次加進每輪數字而重複計算。

### Monitor 最後一版

[`final_monitor_warm/full_workflow_results.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/final_monitor_warm/full_workflow_results.json)：1,804 個真實生成 Parquet、每個 50 個特徵，sponsor/complement 各 1,202 個 receipt/payload；輸出約 90,201 個欄位、55.8 MB 完整公開 JSON。完整匯出、durable write、完整讀取、嚴格 JSON 解析及 oracle 比對均計時。這是 record/date/feature 核心流程；正式服務其他 provider/public projections 另列於原生觀察。

| 模式 | 舊 wall → 新 wall 秒 | 舊總 CPU → 新總 CPU 秒 | wall／CPU 降幅 |
| --- | ---: | ---: | ---: |
| 無變更 | 12.509 → 9.322 | 11.732 → 8.846 | 25.5%／24.6% |
| 少量變更 | 12.579 → 11.308 | 11.829 → 10.705 | 10.1%／9.5% |
| 既有索引重啟後首讀，單次 | 13.998 → 11.418 | 11.920 → 10.264 | 18.4%／13.9% |

10 個流程全部指定公開值相等。少量變更的新路徑實際只讀 1 個 file、1 個 schema、51 個 schema fields、1 個 stats；完整 file/schema key 遍歷均為 0。FinMind 各 provider 只讀 1 個 journal/task，檢查 1 個變動 payload，receipt 重讀為 0；無變更的 source/private task、receipt/payload 檢查均為 0。

無變更 record 階段平均 0.775 → 0.033 秒；bar 1.033 → 0.285 秒。少量變更 record 1.316 → 1.043 秒、bar 1.051 → 0.488 秒。完整 JSON 讀回／比對仍約 7–9 秒；不能只報前面較快的子階段。

### OpenBB

真實生成約 12,000 組來源／衍生 Parquet，canonical SEC segment 命名；包含 writer、常駐 actor、audit、view/status 發布、DuckDB 對全部輸入的 `COUNT/SUM/MIN/MAX` 查詢及完整 status Parquet 讀回。各輪指定 logical oracle 全部相等。

| 模式／證據輪次 | 舊 wall → 新 wall 秒 | 舊總 CPU → 新總 CPU 秒 |
| --- | ---: | ---: |
| 無變更，`openbb_semantic_final` | 9.096 → 7.951 | 11.867 → 10.337 |
| 單檔身分變動、SQL schema 相同，`openbb_semantic_final` | 12.579 → 6.968 | 15.042 → 10.076 |
| 新增成員，最後 `openbb_scope_final` | 11.623 → 10.344 | 14.586 → 14.055 |

兩輪分列；最後一輪在相同 semantic implementation 上加入已認證 declaration base 重用，減少新增成員的 barrier，並通過獨立測試。前一輪新增成員 **13.209 → 14.408 秒、15.786 → 16.976 CPU 秒，仍是退步**；沒有刪除此結果。兩輪原始結果分別為 [`openbb_semantic_final/results.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/openbb_semantic_final/results.json)、[`openbb_scope_final/results.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/openbb_scope_final/results.json)。

無變更 view 階段 1.659 → 0.031 秒；單檔 touch 的 view 階段 4.982 → 0.468 秒。單檔 touch 不再觸發完整 URI/view 發布。新增／刪除成員的 URI 輸出成本仍存在。

### 常駐程序不能藏在計時外

| 工程觀察 | 舊 → 新 |
| --- | ---: |
| Monitor actor 啟動 wall | 2.857 → 9.676 秒 |
| Monitor actor 啟動 CPU | 2.690 → 8.190 秒 |
| Monitor 無變更每輪 actor CPU | 0.700 → 0.020 秒 |
| Monitor 少量變更每輪 actor CPU | 0.590 → 0.705 秒，增加 |
| Monitor actor 完整生命週期 CPU，含關閉 | 5.736 → 9.739 秒，增加 |
| Monitor actor 結束前 RSS | 46.5 → 59.3 MB |
| OpenBB 最後一輪新增成員每輪 actor CPU | 0.025 → 1.130 秒，增加，已含於總 CPU |
| OpenBB actor 完整生命週期 CPU | 1.133 → 19.932 秒，增加 |

兩個最後工程跑次的 10 秒閒置視窗，actor CPU/I/O 計數增量均為 0，解析度受 `/proc` CPU tick 限制。**有 writer／consumer 的正式環境不是這個閒置狀態。** 詳見各跑次 `*_actor_lifetime.json`、`idle_10_seconds` 與 `preparation.actor_startup`。量測父程序與 readiness 探測本身不是正式常駐 actor；早期失敗 readiness 子程序 CPU 未逐次保存，不能宣稱整個 benchmark harness 生命週期 CPU 已完整相加。

## 負向結果與冷啟動

| 測量 | 舊 → 新 | 判讀 |
| --- | --- | --- |
| Monitor 合格冷啟動完整核心流程，`cold_qualified_benchmark` | wall 51.691 → 85.956 秒；CPU 44.360 → 71.548 秒 | 原型冷啟動明顯退步，包含 actor |
| date proof 批次化後冷啟動，`monitor_batched_cold` | wall 41.590 → 57.391 秒；CPU 34.196 → 51.449 秒 | 仍退步，不能以子階段改善宣稱冷啟動已勝出 |
| FinMind 10 萬 task 完整私有索引登錄＋全部表／node 讀回，最後 bulk 修正 | wall 48.898 → 14.045 秒；CPU 46.241 → 12.779 秒 | 此項是冷啟動子流程，沒有 resident actor，不能代替完整 Monitor 冷啟動 |
| OpenBB 最後一輪既有索引重啟後首讀 | wall 8.519 → 18.760 秒；CPU 11.638 → 21.651 秒 | 較慢，正常 warm/growth 變快不消除此成本 |
| OpenBB 早期 SEC 冷啟動，`openbb_sec_final` | wall 25.770 → 102.254 秒；CPU 27.547 → 89.636 秒 | 保留原型負向結果 |
| FinMind 2,000 次相關完成欄位寫入，原生 table/index schema 的生成資料 | wall 0.372 → 0.932 秒；CPU 0.078 → 0.169 秒 | 同交易 capture 增加 writer 成本，尚未消除 |
| FinMind 2,000 次 reschedule | wall 0.377 → 0.593 秒；CPU 0.073 → 0.106 秒 | 即使沒有日期 journal，仍有 trigger dispatch 成本 |

10 萬 task bulk 的全部私有值／proof nodes SHA 相同：`8aa1a41a645a967d07d547c092ed0a3a3ff54326cad6ca72c71ed279aeb41eb2`；兩個版本各 2 次。它對照的是本輪 bulk 修正前後，不是把舊完整 Monitor 算法當作此私有索引的 baseline。task writer 原始結果位於 [`finmind_writer_results.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/finmind_writer_results.json)。

早期不合格 fixture、非 canonical SEC 路徑、readiness socket 尚未 listen、一次 namespace 唯讀寫入錯誤及 public listener 的預期 403 均保留原 log；不計為成功加速樣本。早期 pool/lookups 改寫仍有負向結果，詳見 `openbb_sec_batched`、`continuity_benchmark` 及其他 frozen 跑次，未以後續較快數字覆寫。

## 原生服務採用與完整讀取

原生來源持續變動；以下是實際服務觀察，**不是固定輸入的因果 A/B**。43 個本輪程式／測試／unit 檔案與最後凍結版本 SHA 完全相符，見 [`native_final_code_attestation.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_final_code_attestation.json)。其他人的 dirty work 與重疊無關修改保留。

### Monitor

- 部署前最後完整 unit：wall **232.616 秒**、cgroup CPU **96.426 秒**、memory peak **2,397,667,328 bytes**。這個舊服務數字不含 resident actor 的同步視窗，不能與「新 unit + actor」直接相除。
- 首次原型部署出現 barrier 回覆到 SQLite pin 之間的 race，provider 私有登錄回滾。失敗輪完整 unit **2,534.309 秒、1,299.377 CPU 秒**，peak 3.6 GiB；後續新 Monitor publisher 在已用 **398.737 CPU 秒**時暫停／終止，修好 pin 後再啟用。原取得、訓練及交易 worker 沒有因此停止；並非「所有程序都未重啟」。
- 修正後完整原生冷登錄成功：sponsor **151,307** tasks，complement **3,511,685** tasks。完整 unit **860.064 秒、551.851 CPU 秒**，peak 約 3 GiB；事件內 producer 為 857.324 秒／547.291 CPU 秒，兩個時計範圍不同。這是首次 task/date/header 索引與公開發布成本，沒有藏到暖機外。此輪沒有同步完整 actor CPU 視窗，不把 unit CPU 說成全系統總成本。
- 此後多輪正常服務完成，常見約 16–30 秒；仍保留約 57–75 秒的變動／等待尖峰。來源變動的一輪可以只讀 complement **113** 個 task/journal、sponsor 0，兩邊 receipt/payload 日期檢查皆 0，未回到數百萬 task 重列。
- 固定 94.610 秒原生觀察視窗：source actor **29.305 CPU 秒**，平均 **0.310 顆 CPU 核心**；cgroup memory current 約 845.5–852.5 MB。其後一個獨立取樣的實際 actor RSS 約 396 MB，cgroup 另含檔案快取及 kernel/watch 記憶體，不能等同程序 RAM。
- 該視窗內一個完整 Monitor unit **19.905 秒／15.672 CPU 秒**，加上覆蓋它的 actor 視窗 **2.153 CPU 秒**後為 **17.825 CPU 秒**。actor 對齊視窗長 20.906 秒，包含最多前後各一個約 1 秒取樣間隔，且可能服務其他 consumer。見 [`native_resident_summary.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_resident_summary.json)。
- 部署前另有一個不同工作狀態的 15.060 秒視窗，舊 actor 只用 0.023 CPU 秒。它與新視窗輸入／consumer 時點不同；不能據此宣稱原生 actor 降載，亦不能拿工程 idle=0 代表正式成本。`native_before_actor_v2.json` 保留原觀察。

`dates`、`record`、`features` 均有 durable commit 後 ACK 並實際 prune 的紀錄；feature 無變更的輪次只需 ACK 本輪真的產生工作的 consumer，不應把較短 ACK 清單誤判成漏資料。成功冷登錄後的三 consumer 證明見 `native_cold_success_journal.jsonl`；持續服務的完整 timing／ACK 見 `native_timing_journal.jsonl` 及 `native_snapshot_final_journal.jsonl`。

原本常駐 gateway 的舊版 pinned reader 與新 reader，在相同 generation **639** 完整讀回 **89,797** 欄、**56,573,723 bytes**：body SHA 均為 `3286aa7e92421125046f5cd58dcdf8829d8bc782e3943086e7ea0b766f536e3e`，logical SHA 均為 `c7007194ac89d657052bbf2587a40b1d89e071d017ee154fd9a6dee407bffb60`。兩側讀取期間 descriptor 均保持一致，詳見 [`native_independent_readback.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_independent_readback.json)。

實際 loopback owner listener `8771/data-monitor/api/features` 也已完整 HTTP 讀回、durable 保存及嚴格 JSON 解析：同樣 89,797 欄／56,573,723 bytes，client 完整流程 11.414 秒／5.339 CPU 秒。來源繼續更新，其內容雜湊與前次 generation 639 可不同，不跨世代宣稱數值相等。`read_only=true`、`production_control_possible=false`，見 [`native_http_acceptance.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_http_acceptance.json)。public listener 8770 對此 owner 路由的 403 是原權限設定，未放寬。

### OpenBB 原生啟動參數覆寫修復

驗證有效 `ExecStart` 才發現：雖然 canonical unit 已加入 `--incremental-segment-events`，舊的 `/etc/systemd/system/stockagent-openbb-l1-compaction.service.d/zz-unrestricted-runtime.conf` 仍以完整舊命令覆寫它。因此此前原生完成輪的 **186,227** metadata proof hits 仍需完整列舉：最近一輪 footer identity phase 25.546 秒、view 10.482 秒，完整 unit 43.328 秒／30.461 CPU 秒。

已備份並刪除這個 drop-in 的過時 `ExecStart`，保留 Nice/CPUWeight/IOWeight 等原設定，改用 canonical unit，防止下次演算法部署再次被遮蔽。有效參數及前後 SHA 見 [`native_openbb_override_fixed.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_openbb_override_fixed.json)、`native_openbb_effective_command.txt`。沒有藉此停掉 archive owner 或取消來源安全條件。

原生第一次 segment/scope 登錄已成功，下一輪 canonical warm unit 也完成：

| 原生觀察，輸入持續變動 | 舊完整路徑 | 新 warm 增量路徑 |
| --- | ---: | ---: |
| 完整 unit wall，含 ExecCondition／關閉 | 43.328 秒 | 14.889 秒 |
| unit cgroup CPU | 30.461 秒 | 1.567 秒 |
| 新一輪共享 source actor CPU | 舊輪無同步視窗 | 10.645 秒，含於下列總 CPU |
| unit + 共享 actor 的 enclosing window CPU | 舊輪未完整量到 | 12.212 秒，視窗 15.113 秒 |
| footer identity/proof 遍歷 | 186,227 筆、25.546 秒 | 0 筆、0.000 秒 |
| view 發布階段 | 10.482 秒 | 0.341 秒 |
| memory peak | 823.4 MiB | 71,274,496 bytes，約 68 MiB |

完整 unit wall 取自 systemd 的 `Consumed` 紀錄；warm 的 ExecMain 自身為 14.540 秒，producer 計時 13.359 秒，不把它們混成完整 unit wall。actor 視窗包含它同時服務的其他 consumer，因此是 enclosing window 的總成本，不能全歸因於 OpenBB，也不能漏掉不報。

warm 的 segment/task source rows、segment journal、scope names sent、selected segment、metadata proof entries、footer opens 均為 **0**，source task contribution 為 `unchanged`，view witness 為 `reused_incremental_inputs`；沒有再次做 186,227 筆身分校驗。67 endpoints、186,227 active segments、7,336,594 compacted files、338,362,548 rows 的狀態保持一致。原始收據與 cgroup／actor 對齊視窗見 [`native_openbb_final_acceptance_summary.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_openbb_final_acceptance_summary.json)、[`native_openbb_warm_observation.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_openbb_warm_observation.json)。這些原生前後觀察仍不是固定輸入 A/B。

一次性登錄的負向成本也已完成實測：完整 unit **1,451.300 秒、773.388 CPU 秒**，memory peak 約 **2.5 GiB**，沒有新建原始資料 segment。前段包括全體成員的初始貢獻／宣告索引與 watch 建立；首次 footer 證明遍歷 104.889 秒，view 79.649 秒。此輪 actor 只保留後半段同步視窗，沒有完整起點，故不能將 773.388 秒稱為完整「unit + actor」CPU。這是一次登錄的成本，不能冒充 warm 增量速度；大型首次宣告仍有逐筆祖先更新等可改善成本，尚未達到冷啟動極限。

發布後另做獨立完整讀回：原生 catalog 的 **13 欄／67 列**、全部 **66 個 persisted view SQL** 的 SHA，以及完整 status Parquet 均通過；狀態彙總對上 186,227 segments／7,336,594 files／338,362,548 rows，耗時 **2.060 秒／2.079 CPU 秒**。見 [`native_openbb_independent_readback.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_openbb_independent_readback.json)。這項查核讀取完整 SQL 與 status，沒有把原生 3.38 億個 payload rows 全部再掃一次；真實 payload SQL 查詢的固定 fixture 驗證另見工程 A/B。

## 空間、資源設定與舊資料範圍

原生私有狀態在 E 的 coherent 備份為 **1,415,483,392 bytes**，包含 record、bar、source observer、feature math/public DB；每份有 SHA，來源見 `native_adoption.json`。沒有刪除原始金融資料或舊一代索引。

增量索引有真實空間代價：bar SQLite **419,684,352 → 2,432,970,752 bytes**，新增 record events DB 約 **186,355,712 bytes**；source observer DB 由 **119,197,696** 增至一次取樣的 **289,923,072 bytes**，後續 OpenBB 首次登錄仍可能增加。這些是有時間戳的實際檔案大小，不是去重後 payload bytes。其他舊 record generations 仍保留，沒有以刪檔掩蓋空間成本。詳見 `native_incremental_state_final.json`。

OpenBB 登錄完成後的另一次取樣：source DB 已為 **670,199,808 bytes**，bar DB **2,434,633,728 bytes**；actor cgroup memory **1,614,524,416 bytes**，其中 anon 約 582 MB、file cache 約 590 MB、kernel 約 441 MB，程序 RSS 約 600 MB。這些新增 watch／索引的常駐成本尚未消除。OpenBB manifest 本身為 **20,511,277,056 bytes**，包含原本 task/member 與此次索引；沒有同時刻的原 manifest 大小可供單獨歸因，不能全算成本輪新增。詳見 `native_post_adoption_state.json`。

effective cgroup/service 取樣顯示三個服務與祖先的 CPU quota、memory high/max/swap、tasks 均為 unlimited，`io.max` 空白、root cpuset 0–15；原有 Monitor `OMP_NUM_THREADS=1` 保留，沒有新增 thread ceiling。沒有以收窄 affinity、nice 或 I/O 限速製造測速結果。見 [`native_effective_policy_final.json`](../artifacts/operations/incremental_runtime_20261114T145823Z/native_effective_policy_final.json)。

本輪升級的是**正在使用的 Monitor/FinMind 私有索引與 OpenBB 增量維護契約**。D/E 的其他舊 archive、跨節點／NAS 交付、payload SHA 與實體回收是不同驗收；本輪不能宣稱「全部舊資料已升級」或刪除它們。Windows 管理員 WPR 核心堆疊尚無完成的 ETL 回傳，亦不能宣稱 Windows 核心滿載原因已根治。

## 測試、可重現性與剩餘工作

- 先 red 再 green：完整 oracle 差分、加入／刪除／PK/owner/schema 變動、NULL/overflow、corruption、rollback、lost journal、mmap/mprotect/hardlink/alias、source fence、重啟恢復、並發 snapshot pin 與 WAL checkpoint。各階段 red log 均保留。
- 共用契約回歸：`openbb_semantic_regression.log` **177 passed**；原生採用前共用 gate `final_native_gate.log` **49 passed**；最後 scope base **8 passed**；最後來源 read-mark 釋放 **10 passed**。這些集合互有重疊，不相加冒充獨立測試數，沒有執行龐大的全部 repository suite。
- 最後凍結來源為 `final_lock_code`；最後 Monitor 跑次另保存自己的兩套來源及 `code_sha256.json`，OpenBB 每輪也保存 SHA。所有舊／新 timing、CPU、RSS、I/O、輸出 oracle、完整 actor lifetime、失敗與負向樣本留在 `OUT`。
- 原生採用後 source head `valid=true`，observer 身分／implementation 保持一致；Monitor 仍有三 consumer 完整提交，FinMind collection `source_errors=0`。另保留一次 ACK 因當下 head 改變而 `retained` 的紀錄，隨後成功推進並 prune；保留事件而非提前丟棄。見 `native_source_head_after_adoption.json`、`native_monitor_after_openbb_journal.jsonl`。
- systemd unit verify、43 個部署檔 SHA、限定本輪檔案的 `git diff --check` 及兩份報告連結檢查通過；21 個真正新增的檔案逐項有必要性紀錄，生成資料／私有讀回留在 ignored artifacts，沒有 staging 或提交其他 dirty work。

仍存在的成本與限制：

1. 其他公開投影仍常用 13–20 秒，bar 約 6–10 秒，FinLab、Shioaji、logical source 仍有各自的 receipt/status 工作；部分來源 burst 使 inventory/source barrier 有數十秒尖峰。這不是 header/schema 重物化已消除就自動消失的工作。
2. 來源 process qualification 仍可能讀取 `/proc/*/maps` 與 fdinfo。實際 actor stack 已取樣在此處；不能在存在 shared mmap／新 opens 時直接省略而保留「來源未變」宣稱。
3. 全 JSON 匯出與讀回、真實新增／刪除成員的 SQL URI 輸出仍是線性成本。若要進一步降低，需要調整消費端／發布 ABI；目前保留公開相容性。
4. cold/recovery、writer capture CPU、私有索引與 watch/kernel 空間成本仍為負向項目；最後 bulk 子流程改善不代表完整冷流程或所有實際負載已達極限。OpenBB 大型首次宣告仍可合併逐筆認證樹祖先寫入，這次沒有把已量到的冷啟動退步隱藏掉。

本輪可驗收的是指定增量路徑的實作、固定 fixture 的完整工作流與指定值差分、Monitor／OpenBB 原生增量發布，以及既有 Monitor 讀取端與 OpenBB catalog/status 的相容性。不能宣稱整機 CPU、全部舊資料、所有 SQL／日期 audit 或計算極限均已完成。
