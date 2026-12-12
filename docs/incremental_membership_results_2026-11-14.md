# 持續新增檔案的增量發布實作與測速

本次已消除 Monitor 特徵統計對「成員完全相同」及「剛好相鄰的快取世代」的依賴，並把正式背景特徵發布改為欄位差分 SQL 與小型 descriptor。FinLab 新增、刪除、替換檔案及 owner 轉移，均由共用實作處理。沒有新增 CPU、記憶體或 I/O 佔用上限。

**這不是所有工作流都已增量化的宣告。** 完整來源身分遍歷、日期 census、部分 OpenBB task SQL 與其他公開 JSON 仍存在。背景發布各組均有改善；包含完整舊格式匯出的工作流，先前組別變慢、最終四輪改善，尚未證明跨組穩定加速。正負結果均保留於下表。

## 第一性原理與實作

令每個 owner 對 schema／stats 區塊的 multiplicity 為 `n[k]`，欄位充分統計為 `S`，則更新為 `S' = S + Σ (n'[k] - n[k]) × contribution[k]`。成員集合改變並不需要重做所有欄位歸約。相同區塊仍保存實際 multiplicity，不能把重複檔案誤算成一份。

1. `FeatureMathStore` 持久化 owner、區塊多重集合、欄位充分統計及其校驗根。Python 整數、bool／int、未知 null、型別與 bounds 均保留原語意。等價 count／non-null contribution 先合併，再進入欄位運算；bounds／clock 單獨變更可抵消。
2. 數學輸入根綁定實際 schema／stats 內容，與檔案身分根分開。即使檔案身分根相同，footer 值改變也不能重用舊欄位。
3. 數學交易內保存待發布欄位。公開 SQL 提交後才確認差分；中斷後再修改、刪欄或重試，仍能接續。待發索引損壞只恢復該 owner 的索引投影；不重新歸約所有來源向量。
4. 公開格式 v2 將 `files_total`、bounds、來源標籤等共用 context 與欄位事實分離。SQL MVCC 固定讀取世代，最後原子切換約 0.26 KB 的 descriptor（本次重播 257 bytes，正式 generation 23 為 258 bytes）。完整 v1 JSON 只在明確要求匯出時產生。
5. record 與 feature 共用 record 歸約時已驗證的同一份有限觀察，移除額外的 feature 檔案身分掃描。來源隨後改變不會把舊觀察標示成新值；收據保留實際 `source_verified_at_utc`。尚未刷新 footer、缺檔與 alias 在先前 owner 消費後變動，仍拒絕形成有效 frame。
6. 正常 Monitor 的投影失敗會保留上一份有效公開世代並回報修復需求，不自動選擇全庫重算。明確的隔離 oracle／相容匯出仍保留。
7. OpenBB 正常 compactor 的來源 journal 改為持續增量：不因每日到期或變動數量而退回完整來源 SQL；journal gap、未知 schema 或契約改變回報 `repair_required`。首次來源 baseline／明確修復仍需要真實來源資訊。
8. 已知 member-count／pending-workset 私有 DDL 安裝，只在先前 schema 定義完全不變且新增物件精確符合契約時，接續原證明；不放寬未知 DDL 的失效條件。

## 舊快取相容與部署

正式環境讀回發現，早期統計快取把 schema 直接存進每個區塊，新版原本僅測試了欄位表的舊版布局，導致 `no such column: schema_key` 而延後發布。已先保留重現失敗，再補上 v1／v3 inline-schema fixture 和按需相容讀取。私有數學索引現在為 physical version 4：metadata 登錄不複製全庫區塊，欄位表只移動被消費的 owner，舊 inline 區塊隨變更／retirement 局部遷移與回收。這不代表舊 SQLite 檔案已縮小或所有舊區塊均完成實體遷移。

公開 SQL 使用 physical layout 3；舊 layout 1／2 的 reader 仍保留。原 gateway 為唯讀 hardened mount，writer 關閉時保留 WAL／SHM sidecars，維持 FULL 同步與自動 checkpoint。已用實際唯讀 systemd namespace 驗證。SQLite 的唯讀 WAL 條件見 [官方 WAL 文件](https://www.sqlite.org/wal.html)。先前部分 syscall 取樣支持 statement-journal 寫入放大的可能性，移除了逐欄位 size trigger，改在同交易按 owner 更新基數；取樣本身有明顯干擾，不能作測速證據。[SQLite 暫存檔案文件](https://www.sqlite.org/tempfiles.html)說明此機制。

先凍結、測試並採用相容 gateway，再安裝原 Monitor unit 的 `STOCKAGENT_FEATURE_PUBLICATION_FORMAT=sqlite_v2`。原 Monitor timer／worker 持續執行，只重新載入唯讀 gateway。保留既有排程、來源、鎖、交易與服務資源政策。

部署證據保存於 `artifacts/operations/incremental_membership_20261114T0357/`。`native_factored_readback.json` 已驗證實際 SQL 世代、237 個 owner、89,847 個欄位、API 分頁／搜尋／換版重設及完整 v1 匯出。`native_after_shared_timing.json` 中兩輪來源持續寫入的發布，各寫 119 個欄位、重用 234 個 owner；這些輪次的輸入量不同，不作因果速度比較。

## 固定輸入測速

使用原始實作、凍結的真實兩代 record cache，以及已存在的私有數學索引。選取檔案由 85,447 增至 85,457，公開輸出共 89,847 欄位。每輪以獨立程序執行；量測涵蓋讀取、差分、發布、收據及完整邏輯 JSON 讀回／解碼。來源身分採已保存觀察重播，不是重新量測現場來源掃描，也不是新節點首次建索引。沒有來源寫入或 provider 呼叫；OS cache 與其他背景負載未受控制。

| 工作與輪次 | 原始 | 增量 | 判讀 |
| --- | ---: | ---: | --- |
| v6 背景發布 wall，中位數，8 輪 ABBA＋BAAB | 6.522 s | 4.005 s | 減少 38.6% |
| v6 背景發布 CPU | 6.415 s | 3.827 s | 減少 40.3% |
| v6 背景發布 physical write bytes | 113,602,560 | 54,306,816 | 減少 52.2%；不是硬碟使用空間 |
| v6 背景發布 logical write chars | 113,577,930 | 50,923,012 | 減少 55.2% |
| v6 完整匯出工作流 wall | 18.103 s | 21.043 s | **變慢 16.2%** |
| v6 完整匯出工作流 CPU | 17.693 s | 20.539 s | **變慢 16.1%** |
| v7 舊 schema 相容修正後背景發布 wall，4 輪 ABBA | 7.022 s | 3.940 s | 暖索引發布改善 |
| v7 完整匯出工作流 wall | 16.597 s | 20.425 s | **仍變慢 23.1%** |
| v8 最終程式背景發布 wall，4 輪 ABBA | 8.568 s | 3.437 s | 本組減少 59.9% |
| v8 最終程式背景發布 CPU | 8.086 s | 3.321 s | 本組減少 58.9% |
| v8 最終程式完整匯出工作流 wall | 22.918 s | 16.248 s | 本組減少 29.1%；先前負向組別仍保留 |
| v8 最終程式完整匯出工作流 CPU | 21.932 s | 16.010 s | 本組減少 27.0% |
| 凍結真實 FinLab 80 列分頁，本機 reader，8 輪 | 1.994 s | 0.0369 s | 約 54 倍；不含 producer／HTTP |

v6／v7／v8 均逐 byte 驗證完整公開輸出相同，程式與 seed 前後 hash 未變。v7 在共用 record／feature 觀察的後續修正之前完成，v8 綁定最終程式；這些固定輸入試次重播已驗證的來源身分，沒有量測現場掃描改善。各組有獨立程式 hash，不能混稱同一版本或把正向結果外推成穩定全流程改善。最新程式另有正式世代的完整 oracle 與 namespace 測試。

首次初始化、早期 full-JSON 候選、layout／native 編碼調整與較慢版本均保留；8 組摘要見 `benchmark_summary.json`，各組原始試次位於 `/srv/stockagent-workspace/benchmarks/incremental_membership_20261114T0357/`。`verified` 表示該組輸出及程式 pin 通過，不表示速度勝出。完整匯出仍需讀取／組裝所有欄位；背景差分發布與網站分頁的效益較一致，完整匯出仍有組裝成本與跨組變異。

## 正確性驗證

- 最終 13 組相關回歸共 **550 項通過，90.48 秒**。先前 inline-schema 相容組 104 項、shard 組 57 項的結果也保留，這些有重疊，不能相加。新增 fixture 曾把全 null Arrow 欄位的未知計數誤設為零，已改成具有確定舊／新計數的數值案例；失敗紀錄保留，沒有改動原 unknown／null 語意。
- 最終凍結 namespace：261 項相關測試通過、220 項不相關項目未選取。測試包括新增／刪除／替換、owner 轉移、跨世代、schema／型別、未知 null、超大整數、損壞、交易中斷與讀寫共存。
- OpenBB 6 組相關回歸共 252 項通過。這是工程驗證；正式 compactor 的下一輪採用與結果另列於 acceptance，不能由測試推論已完成正式來源 audit。
- `native_full_oracle.json`：實際完成的正式世代共 85,634 來源檔案、89,847 欄位。從不可變 capture 重播原身分觀察，以修改前完整算法重新歸約，完整語意 SHA-256 與正式投影相同：`21ecb3c0a014b287cef58fe2f4c57e11c92160799b8cf69098440ebfde2e390d`。這證明該完成世代，不宣稱之後來源沒有改變。
- 現場 HTTP 的 FinLab 80 列分頁一次讀回為 8.8 ms、搜尋為 301 ms、完整 56.6 MB 匯出為 4.97 s。這些是單次現場觀察，沒有對照組，不是 p95／冷啟動或完整工作流加速證明。

原 OpenBB timer 已在 15:42 啟動新一輪，原 archive guard 因 `archive_scheduler_running` 回報 `deferred / archive_busy`，尚未進入來源 audit。未強制停止原 owner、繞過鎖或將 exit 0 解讀為完成；實際 attempt 保存於 `native_openbb_cycle.json`。

## 尚未移除的工作與後續順序

機器可讀清單為同目錄的 `coverage.json`／`coverage.csv`。先完成變更覆蓋與恢復證明，再移除對應工作；不以取消檢查、延長 TTL 或把舊資料標示成新資料達成速度數字。

| 剩餘工作 | 增量設計與必須通過的證明 |
| --- | --- |
| 檔案 discovery／身分遍歷、完整 header／唯一 stats／schema 讀取 | 所有 canonical writer 的持久化 add／replace／delete 事件，綁定 immutable generation 與連續 cursor；覆蓋外部同步、rename、owner 轉移及遺失事件。缺口只恢復受影響分區。不能僅以 mtime／沒有收到事件推論沒有變更。 |
| 新唯一 stats 編碼、數學輸入根準備 | 沿用內容定址區塊，讓 writer 發布 schema／stats digest 與變更邊；新向量的實際變動資訊仍須讀取。 |
| 變動 owner 的完整充分統計讀取／校驗 | `_prior` 仍讀取該 owner 的全部欄位狀態與區塊 multiplicity，雖然只更新差分。下一步需持久化欄位／區塊 Merkle 節點及基數，按變動欄位驗證舊值與 root path；測試未訪問 leaf 損壞、刪除、分支損壞與交易回滾，避免只省略既有完整校驗。 |
| 日期 census／bar／tick 快取 | 每來源成員保存日期 contribution，每日期 reference count；刪檔扣回舊 contribution，不能對 OR bitmap 直接相減。unknown／null 日期分開。測試重疊日期、來源回補、刪除與中斷。 |
| OpenBB task count 在實際變動／24 小時到期時的完整 SQL | 在同一來源交易記錄完整 OLD／NEW contribution，按 endpoint 更新 count／sum／已知值數量。先驗證 NULL、整數溢位、REPLACE、plan-only 更新、trigger／schema 漂移與寫入端整段 CPU，不能只測 reader。 |
| OpenBB 全檔身分、metadata proof pool、定期 footer audit、view 全群組遍歷 | 以來源／群組的完整事件及不可變物件收據更新局部 root；在覆蓋充分之前，現有物理來源檢查仍然存在。 |
| 其他完整公開 JSON | 依實際使用者讀取單位分離共用 context／facts，版本化 consumer；每份 DTO 各自建立差分與恢復證明，不能由 feature 的成功推論全部完成。 |
| FinLab SDK full response／歷史 Parquet 整份寫出 | 上游 `.recent`、content hash 與發布憑據必須能證明完整差分；上游只提供完整回應時不能憑空產生缺失變動。base＋delta 的儲存改造須重新測試讀取／合併／恢復全流程，既有較慢實驗不直接推廣。 |
| 其他舊資料升級與實體回收 | 沿原 migration owner 接續既有收據、容量、恢復與 reference gate；本次私有快取布局升級不代表所有原始舊資料已升級、NAS 已接收或空間已回收。 |

原工程任務維持 active。以上未完成項目沒有以成功測試、有效 descriptor 或服務存活代替完成證據，也不宣稱達到計算極限。
