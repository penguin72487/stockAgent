# 封存遷移剩餘工作與修復結果（2026-11-14）

後續三項阻塞的處理，請見
[執行與驗收結果](storage_remaining_three_execution_results_2026-11-14.md)。本文件保留
上午觀測的原始時間與範圍。

接續 [本輪計畫](storage_migration_remaining_plan_2026-11-14.md) 與原
`storage-single-authority-20261025`。以下時間均為台北時間。清冊、發布、
實際回收與 NAS 驗收各自保留證據，不以主版本數當作全歷史回收率。

## 目前資料與真正剩餘條件

**09:43:36** 的完整盤點有 1,303 個資料集，未觀測與格式待確認均為零。

| 現行主版本 | 數量 | 意義 |
| --- | ---: | --- |
| 新封裝 | 1,297 | 已確認來源資料集封裝；仍可能保留被研究或服務引用的舊歷史 |
| 舊格式測試紀錄 | 4 | 符合既有明確處置政策；保留清冊，不重抓已授權丟棄的測試內容 |
| 隔離歷史、無正式 head | 1 | 原本就是 `legacy-quarantine-archive`，不自動升格為正式來源 |
| 新舊現行 head 並存 | 1 | `tw-futures` 的兩個來源版本尚不能直接互相取代 |

處置政策固定 identity 為
`9ca7717dbc33ca7d5c09d32260385b2225b1563e5c39ff76509f8ec99c0fac1b`。
交叉核對後，先前兩份缺件的 `legacy-vast-return` 也屬於這份明確測試處置；
原缺件清冊仍保留，沒有改寫成已恢復。另有一份已是新格式的測試封存，所以
網站的「測試紀錄」彙總為五份，與上述四份舊格式並不矛盾。

`tw-futures` 的固定原／新清冊比較用了 85.79 秒，只串流 inventory metadata：
14,705 個舊成員中，**5,798 個新版沒有，合計 5,392,920,606 bytes，約 5.02 GiB**；
另 8,907 個同路徑成員的內容或 portable metadata 不同。舊版獨有檔案位於兩個
既有期貨研究目錄。現在不能把這個 head 當作重複垃圾移除，也不能用較新的
publication 時間當作內容完全覆蓋的證明。原 head、完整版本與 reader gate 保留。

其他仍需處理、但不阻塞獨立資料集的工作：

- E 暫存清冊 525 個物件中，原來源歸屬器辨識了 249 個；**276 個仍未歸屬**。
  原歷史 recovery index 另有候選交集，不等於完整來源恢復或可刪除證明。
  沿用使用者既有決定保留於 E，等待固定來源／NAS 索引證據。
- `training-dataset-recipes` 已有新主版本，但另有一次較早世代的 E 封裝尚未安裝。
  原 queue 記錄 `source_head_advanced`；保留它，不能蓋回較新的來源。這與當前
  資料集格式已完成是不同階段，尚未宣稱該暫存已回收。
- 原控制備份 timer 目前停用，來源複寫仍是已確認的使用者暫停狀態。
  worker／workflow／reader 一致不代表整體備份 readiness 或 NAS 驗收完成；
  本輪沒有啟用該備份 timer、恢復來源複寫或恢復 Vast 驗證服務。

## 已實作並由原排程採用

1. **凍結 SQLite 不再被父引用阻止封裝。** discovery v14 讓明確的 local-only
   `private_consistent_sqlite_state` 經原串流 owner 產生物理新版本；舊父版本綁定
   和退休 pin 不變。新的正面探索會喚醒過時的十五分鐘排程 hint。
   `taifex-rule-history-state-e9e204e31aa0` 已在 **09:21:08** 發布新版本
   `261243a43e5eb74871a178fc9e8713b45086bcb6a8739864ae4a5b747ef142fb`；
   原 E cleanup 回收了三個暫存檔案、25,334,149 logical bytes。舊父版本仍引用
   的 D encoding 沒有刪除。後續的 crypto ETF 增量亦由同一排程重新封裝完成。
2. **有限重試 busy dataset。** 原 metadata observer 將尚未進入的 busy dataset
   延後到本輪後面再試；已完成資料集不重掃，仍有交易與容量 guard。
   最後 busy 資料集保留 partial 錯誤，不拿不到資料當零。
3. **E 重掛載造成的假性 generation error。** 固定救援封包已完成 C 回收，
   E 裝置編號由 2112 變成 2128；inode、mode、大小、mtime、ctime、nlink、
   UID、GID 均未變。原 owner 對 24 檔、13,457,639,649 bytes 循序 SHA 核對通過，
   新增 UUID／原 journals／完整檔案世代綁定的 remount attestation。
   原 copy 與 handoff journals 不改寫，未完成的 C 退休不能使用這條路徑。
   後續相同世代只查 metadata；不再每分鐘重算 payload SHA。
   **這次沒有新增刪除 C 檔案，不能把原 12.53 GiB 的歷史回收量算成新釋放。**
4. **原生容量查詢。** 啟用已有、固定 C# source／executable SHA 的 native probe，
   通過 E volume、registration、容量身分 parity 後才登錄。此次完整查詢量測為
   6.372 秒與 1.490 秒；每次仍查即時空間，程式不符或 unavailable 回原 PowerShell。
   31 項相關測試通過，沒有新增 provider 呼叫或資料刪除；單次查詢量測不外推
   為全機搬移倍速或硬體上限。
5. **worker／reader 與網站。** 原自動安全交接已接受目前 worker；worker 與
   reader 各自符合所載入的來源指紋，沒有強停 publisher、清鎖或重啟 PostgreSQL／Temporal。
   網站沿原 private frozen-source overlay、正式 process namespace 與唯讀 API
   採用本輪監控；不把工作目錄的其他修改一起部署。
6. **預估與原因一致。** 來源歸屬、來源／reader 指標交接均加入階段圖和本機
   ETA 分母；相同來源交接佇列零候選，不能掩蓋其他格式的現行 head。
   測試紀錄、隔離來源、真正缺件與觀測競態分開呈現。
7. **已暫停來源的舊 catalog。** 原控制健康檢查只在精確暫停 marker、較晚的
   新鮮 pause 回報和有效的原固定 catalog 同時存在時，才不要求重新註冊來源。
   catalog 原時間、`catalog_status_fresh=false` 與完整 coverage 不變；新鮮 relay、
   peer pairing、所有必要 owner、實際 workflow 與 loaded code 仍須通過。
   停用的控制備份 owner 仍使總 readiness 為 false，網站另列原因。

## 網站與時間預估

[全資料監控面板](https://penguin72487.ddnsgeek.com/data-monitor/#storage-inventory)
沿原觀測器每分鐘更新運行、進度與容量；完整資料清冊保留自己的盤點時鐘，
不改標成現在。每階段顯示工作量、實際原因、下次條件檢查、可執行時段與已量測 ETA。
依賴來源歸屬、舊版獨有資料或尚未核對的 reader 時，整體完成時間維持待估；
下次檢查不是承諾開工或完成，不再把這些項目排除後宣稱短時間全部完成。

下一步應沿原 owner 固定保留兩份期貨研究來源，再加入不改 moving winner 的
歷史版本封裝／reader 交接，完成後才退休舊 head；目前原協議只支援同來源的
精確物理 successor，尚未把這條新路徑宣稱已實作或已交接。E 未歸屬物件則繼續
查原來源與 NAS 索引，不能只因本機沒找到參照就刪除。

## 驗收範圍

本輪相關語義測試取 XML case key 聯集為 **1,001 項，全數通過**；桌面／手機
Chromium 已通過 111 筆紀錄，零 provider 呼叫。早期新增 fixture 使用了錯誤的
fetch 介面、內部 helper 參數，以及微秒 round-trip 邊界；失敗收據保留，修正後
相關完整集合重新通過。這些工程驗收不是全庫 raw 還原或 NAS ACK。

固定證據在 `artifacts/data_quality/storage_migration_20261114_remaining/`：
`dataset_inventory.csv`、`semantic_acceptance.json`、`runtime_adoption.json`、
`tw_futures_head_coverage.json`、`control_readiness.json`、原 queue／回收快照與
瀏覽器證據。最後公開讀回、source bindings 及未解條件記於 `acceptance.json`。
原目標保持 active；尚有上述真正未完成工作，沒有標成全遷移完成。
